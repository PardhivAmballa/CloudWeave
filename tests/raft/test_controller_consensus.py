"""Controller projection and fencing tests for committed Raft commands."""
from client.client import CloudWeaveClient
from app.db.models import ChunkReplica, ControlPlaneCursor, StoredObject, Worker
from raft.protocol import RaftLogEntry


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
