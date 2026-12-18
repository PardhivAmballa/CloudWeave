"""Controller projection and fencing tests for committed Raft commands."""
import pytest

from client.client import CloudWeaveClient
from app.db.models import (
    AppliedRaftEntry,
    Chunk,
    ChunkReplica,
    ControlPlaneCursor,
    StoredObject,
    Worker,
)
from raft.protocol import RaftLogEntry
from shared.exceptions import ControlPlaneFencedError
from app.scheduler.replication import ReplicationManager
from app.services.worker_client import WorkerClient


def test_stale_term_rejects_upload_before_metadata_is_applied(api_env):
    test_client, factory, store = api_env
    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    client.login("admin", "admin123")

    command_log = test_client.app.state.control_plane.command_log
    command_log.advance_term_before_next_proposal = True
    response = test_client.post(
        "/api/v1/objects",
        headers=client._http.headers,
        files={"file": ("fenced.txt", b"staged bytes", "text/plain")},
    )

    assert response.status_code == 409
    assert "term changed" in response.json()["detail"].lower()
    assert store == {}
    with factory() as db:
        assert db.query(StoredObject).count() == 0
        assert db.query(ChunkReplica).count() == 0


def test_reapplying_committed_entries_keeps_projection_idempotent(api_env, tmp_path):
    test_client, factory, _ = api_env
    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    client.login("admin", "admin123")

    source = tmp_path / "replay.bin"
    source.write_bytes(b"replayable payload")
    uploaded = client.upload(source)

    with factory() as db:
        cursor_before = db.get(ControlPlaneCursor, 1).last_applied_index
        usage_before = {
            worker.id: worker.used_bytes for worker in db.query(Worker).all()
        }
        test_client.app.state.control_plane.apply_committed(db)

        assert db.get(ControlPlaneCursor, 1).last_applied_index == cursor_before
        assert db.query(StoredObject).filter_by(id=uploaded["id"]).count() == 1
        assert db.query(ChunkReplica).count() == 2
        assert {
            worker.id: worker.used_bytes for worker in db.query(Worker).all()
        } == usage_before


def test_duplicate_committed_command_id_does_not_repeat_worker_side_effects(
    api_env, tmp_path
):
    test_client, factory, _ = api_env
    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    client.login("admin", "admin123")

    original_dir = tmp_path / "original"
    replacement_dir = tmp_path / "replacement"
    original_dir.mkdir()
    replacement_dir.mkdir()
    original = original_dir / "replace.txt"
    replacement = replacement_dir / "replace.txt"
    original.write_bytes(b"old")
    replacement.write_bytes(b"new")
    stored = client.upload(original)
    client.upload(replacement, name_conflict_action="replace")

    command_log = test_client.app.state.control_plane.command_log
    replace_entry = next(
        entry for entry in command_log.entries if entry.kind == "object.replace"
    )
    command_log.entries.append(
        RaftLogEntry(
            index=len(command_log.entries) + 1,
            term=replace_entry.term,
            command_id=replace_entry.command_id,
            kind=replace_entry.kind,
            payload=replace_entry.payload,
        )
    )
    with factory() as db:
        test_client.app.state.control_plane.apply_committed(db)

    assert client.download(stored["id"]) == b"new"


def test_restart_replays_pending_delete_then_preserves_newer_patch(api_env, tmp_path):
    test_client, factory, _ = api_env
    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    client.login("admin", "admin123")

    deleted_path = tmp_path / "deleted.txt"
    retained_path = tmp_path / "retained.txt"
    deleted_path.write_bytes(b"will be deleted")
    retained_path.write_bytes(b"will remain")
    deleted = client.upload(deleted_path)
    retained = client.upload(retained_path)

    app_control_plane = test_client.app.state.control_plane
    command_log = app_control_plane.command_log
    with factory() as db:
        cursor_before = db.get(ControlPlaneCursor, 1).last_applied_index

    pending_delete = command_log.propose(
        command_id=f"restart-delete:{deleted['id']}",
        kind="object.delete",
        payload={"object_id": deleted["id"]},
        expected_term=app_control_plane.current_term(),
    )
    with factory() as db:
        assert db.get(ControlPlaneCursor, 1).last_applied_index == cursor_before
        restarted = type(app_control_plane)(
            command_log,
            worker_client=app_control_plane.worker_client,
        )
        assert restarted.apply_committed(db) == 1
        assert db.get(ControlPlaneCursor, 1).last_applied_index == pending_delete.index
        assert db.get(StoredObject, deleted["id"]) is None

    client.patch_metadata(retained["id"], {"version": "newer"})
    with factory() as db:
        cursor_after_patch = db.get(ControlPlaneCursor, 1).last_applied_index
        entries_before_restart = db.query(AppliedRaftEntry).count()
        restarted = type(app_control_plane)(
            command_log,
            worker_client=app_control_plane.worker_client,
        )
        assert restarted.apply_committed(db) == 0
        assert db.get(ControlPlaneCursor, 1).last_applied_index == cursor_after_patch
        assert db.query(AppliedRaftEntry).count() == entries_before_restart
        assert db.get(StoredObject, deleted["id"]) is None
        assert db.get(StoredObject, retained["id"]).custom_metadata == {
            "version": "newer"
        }


def test_old_term_command_is_rejected_without_database_mutation(api_env, tmp_path):
    test_client, factory, _ = api_env
    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    client.login("admin", "admin123")
    source = tmp_path / "fenced-patch.txt"
    source.write_bytes(b"fencing target")
    uploaded = client.upload(source)

    control_plane = test_client.app.state.control_plane
    command_log = control_plane.command_log
    with factory() as db:
        cursor_before = db.get(ControlPlaneCursor, 1).last_applied_index
        entry_count_before = db.query(AppliedRaftEntry).count()
        metadata_before = dict(db.get(StoredObject, uploaded["id"]).custom_metadata)
        proposal_count_before = len(command_log.entries)

        command_log.term += 1
        with pytest.raises(ControlPlaneFencedError):
            control_plane.commit_and_apply(
                db,
                "object.metadata",
                {
                    "object_id": uploaded["id"],
                    "custom_metadata": {"stale": True},
                },
                command_id="stale-patch",
                expected_term=1,
            )

        db.expire_all()
        assert db.get(ControlPlaneCursor, 1).last_applied_index == cursor_before
        assert db.query(AppliedRaftEntry).count() == entry_count_before
        assert db.get(StoredObject, uploaded["id"]).custom_metadata == metadata_before
        assert len(command_log.entries) == proposal_count_before


def test_delayed_reconciliation_tick_cannot_repair_after_term_changes(
    api_env, tmp_path, monkeypatch
):
    test_client, factory, store = api_env
    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    client.login("admin", "admin123")
    source = tmp_path / "reconcile-fence.txt"
    source.write_bytes(b"reconciliation source")
    uploaded = client.upload(source)

    with factory() as db:
        chunk = db.query(Chunk).filter_by(object_id=uploaded["id"]).one()
        replica = db.query(ChunkReplica).filter_by(chunk_id=chunk.id).first()
        db.delete(replica)
        db.commit()
        chunk_id = chunk.id
        replicas_before = db.query(ChunkReplica).filter_by(chunk_id=chunk_id).count()

    writes = []
    original_put = WorkerClient.put_chunk

    def tracked_put(worker_client, base_url, replica_chunk_id, data):
        writes.append((base_url, replica_chunk_id))
        return original_put(worker_client, base_url, replica_chunk_id, data)

    monkeypatch.setattr(WorkerClient, "put_chunk", tracked_put)
    control_plane = test_client.app.state.control_plane
    control_plane.command_log.advance_term_after_kind = "control_plane.lease"
    manager = ReplicationManager(
        session_factory=factory,
        control_plane=control_plane,
    )

    result = manager.reconcile_once()

    assert result.failed == 1
    assert writes == []
    with factory() as db:
        assert db.query(ChunkReplica).filter_by(chunk_id=chunk_id).count() == replicas_before
    assert sum(1 for _, stored_chunk_id in store if stored_chunk_id == chunk_id) == 2


def test_replacement_command_retry_is_idempotent_and_new_term_gets_new_id(
    api_env, tmp_path
):
    test_client, factory, _ = api_env
    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    client.login("admin", "admin123")

    original_dir = tmp_path / "original"
    first_replacement_dir = tmp_path / "first-replacement"
    next_replacement_dir = tmp_path / "next-replacement"
    original_dir.mkdir()
    first_replacement_dir.mkdir()
    next_replacement_dir.mkdir()
    original = original_dir / "replace.txt"
    first_replacement = first_replacement_dir / "replace.txt"
    next_replacement = next_replacement_dir / "replace.txt"
    original.write_bytes(b"initial")
    first_replacement.write_bytes(b"first replacement")
    next_replacement.write_bytes(b"next replacement")
    stored = client.upload(original)
    client.upload(first_replacement, name_conflict_action="replace")

    control_plane = test_client.app.state.control_plane
    command_log = control_plane.command_log
    first_entry = next(
        entry for entry in command_log.entries if entry.kind == "object.replace"
    )
    entry_count_before_retry = len(command_log.entries)
    with factory() as db:
        retried = control_plane.commit_and_apply(
            db,
            first_entry.kind,
            first_entry.payload,
            command_id=first_entry.command_id,
            expected_term=first_entry.term,
        )
    assert retried == first_entry
    assert len(command_log.entries) == entry_count_before_retry
    assert client.download(stored["id"]) == b"first replacement"

    command_log.term = first_entry.term + 1
    client.upload(next_replacement, name_conflict_action="replace")
    replacements = [
        entry for entry in command_log.entries if entry.kind == "object.replace"
    ]
    second_entry = replacements[-1]
    assert second_entry.command_id != first_entry.command_id
    assert second_entry.term == command_log.current_term()
    assert second_entry.term > first_entry.term
    assert client.download(stored["id"]) == b"next replacement"
