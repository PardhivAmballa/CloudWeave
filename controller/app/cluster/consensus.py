"""Raft peer client and replayable controller metadata state machine."""
from __future__ import annotations

from datetime import datetime, timezone
import logging
import time
import uuid
from typing import Any, Protocol

import httpx
from sqlalchemy.orm import Session

from app.core.config import Settings, get_settings
from app.db.models import (
    AppliedRaftEntry,
    Chunk,
    ChunkReplica,
    ControlPlaneCursor,
    StoredObject,
    Worker,
)
from app.services.worker_client import WorkerClient
from raft.protocol import ProposeRequest, ProposeResponse, RaftLogEntry
from shared.constants import (
    OBJECT_STATUS_AVAILABLE,
    REPLICA_STATUS_STORED,
    WORKER_STATUS_ACTIVE,
)
from shared.exceptions import ControlPlaneFencedError, ControlPlaneUnavailableError

logger = logging.getLogger(__name__)


class RaftCommandLog(Protocol):
    def current_term(self) -> int: ...

    def assert_current_term(self, expected_term: int) -> None: ...

    def propose(
        self,
        command_id: str,
        kind: str,
        payload: dict[str, Any],
        expected_term: int,
    ) -> RaftLogEntry: ...

    def committed_entries(self, after_index: int) -> tuple[int, list[RaftLogEntry]]: ...

    def close(self) -> None: ...


class RaftPeerClient:
    """Find a quorum-backed leader and submit/read committed Raft entries."""

    def __init__(
        self,
        settings: Settings | None = None,
        client: httpx.Client | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.peers = self._parse_peers(self.settings.raft_peers)
        if len(self.peers) < 3 or len(self.peers) % 2 == 0:
            raise ValueError("RAFT_PEERS must contain an odd number of at least three peers")
        self.quorum = len(self.peers) // 2 + 1
        self._owns_client = client is None
        self._client = client or httpx.Client(
            timeout=self.settings.raft_request_timeout_seconds,
            headers={"X-Raft-Token": self.settings.raft_shared_token},
        )

    @staticmethod
    def _parse_peers(value: str) -> dict[str, str]:
        peers: dict[str, str] = {}
        for item in value.split(","):
            node_id, separator, url = item.strip().partition("=")
            if not separator or not node_id or not url or node_id in peers:
                raise ValueError(f"Invalid or duplicate Raft peer entry: {item!r}")
            peers[node_id] = url.rstrip("/")
        return peers

    def current_term(self) -> int:
        _, term = self._find_leader()
        return term

    def propose(
        self,
        command_id: str,
        kind: str,
        payload: dict[str, Any],
        expected_term: int,
    ) -> RaftLogEntry:
        deadline = time.monotonic() + self.settings.raft_operation_timeout_seconds
        last_error = "No Raft leader available"
        request = ProposeRequest(
            expected_term=expected_term,
            command_id=command_id,
            kind=kind,
            payload=payload,
        )
        while time.monotonic() < deadline:
            try:
                leader_id, term = self._find_leader()
                if term != expected_term:
                    raise ControlPlaneFencedError(
                        f"Raft term changed from {expected_term} to {term}"
                    )
                response = self._client.post(
                    f"{self.peers[leader_id]}/raft/propose",
                    json=request.model_dump(mode="json"),
                )
                if response.status_code == 200:
                    return ProposeResponse.model_validate(response.json()).entry
                if response.status_code == 409:
                    detail = response.json().get("detail", {})
                    if isinstance(detail, dict) and detail.get("code") == "stale_term":
                        raise ControlPlaneFencedError(str(detail.get("message", "Raft term changed")))
                    last_error = str(detail)
                elif response.status_code == 503:
                    last_error = response.text
                else:
                    response.raise_for_status()
                    last_error = response.text
            except ControlPlaneFencedError:
                raise
            except (httpx.HTTPError, ValueError, ControlPlaneUnavailableError) as exc:
                last_error = str(exc)
            time.sleep(0.1)
        raise ControlPlaneUnavailableError(f"Could not commit {kind!r}: {last_error}")

    def committed_entries(self, after_index: int) -> tuple[int, list[RaftLogEntry]]:
        deadline = time.monotonic() + self.settings.raft_operation_timeout_seconds
        last_error = "No Raft leader available"
        while time.monotonic() < deadline:
            try:
                leader_id, _ = self._find_leader()
                response = self._client.get(
                    f"{self.peers[leader_id]}/raft/entries",
                    params={"after_index": after_index},
                )
                response.raise_for_status()
                body = response.json()
                return (
                    int(body["commit_index"]),
                    [RaftLogEntry.model_validate(item) for item in body["entries"]],
                )
            except (httpx.HTTPError, KeyError, TypeError, ValueError, ControlPlaneUnavailableError) as exc:
                last_error = str(exc)
                time.sleep(0.1)
        raise ControlPlaneUnavailableError(
            f"Could not read committed Raft entries: {last_error}"
        )

    def assert_current_term(self, expected_term: int) -> None:
        current = self.current_term()
        if current != expected_term:
            raise ControlPlaneFencedError(
                f"Raft term changed from {expected_term} to {current}"
            )

    def _find_leader(self) -> tuple[str, int]:
        statuses: list[tuple[str, dict[str, Any]]] = []
        for node_id, base_url in self.peers.items():
            try:
                response = self._client.get(f"{base_url}/raft/status")
                response.raise_for_status()
                status = response.json()
            except (httpx.HTTPError, ValueError):
                continue
            if isinstance(status, dict) and isinstance(status.get("term"), int):
                statuses.append((node_id, status))

        if len(statuses) < self.quorum:
            raise ControlPlaneUnavailableError(
                f"Raft quorum unavailable: reached {len(statuses)} of {self.quorum} required peers"
            )

        highest_term = max(int(status["term"]) for _, status in statuses)
        leaders = [
            node_id
            for node_id, status in statuses
            if int(status["term"]) == highest_term and status.get("role") == "leader"
        ]
        if len(leaders) != 1:
            raise ControlPlaneUnavailableError(
                f"Expected one leader in term {highest_term}; found {len(leaders)}"
            )
        return leaders[0], highest_term

    def close(self) -> None:
        if self._owns_client:
            self._client.close()


class ControlPlaneCoordinator:
    """Commit controller commands before applying them to the PostgreSQL projection."""

    def __init__(
        self,
        command_log: RaftCommandLog,
        worker_client: WorkerClient | None = None,
    ) -> None:
        self.command_log = command_log
        self.worker_client = worker_client or WorkerClient()

    def current_term(self) -> int:
        return self.command_log.current_term()

    def assert_current_term(self, expected_term: int) -> None:
        self.command_log.assert_current_term(expected_term)

    def commit_and_apply(
        self,
        db: Session,
        kind: str,
        payload: dict[str, Any],
        command_id: str | None = None,
        expected_term: int | None = None,
    ) -> RaftLogEntry:
        term = expected_term if expected_term is not None else self.current_term()
        entry = self.command_log.propose(
            command_id=command_id or str(uuid.uuid4()),
            kind=kind,
            payload=payload,
            expected_term=term,
        )
        self.apply_committed(db)
        cursor = db.query(ControlPlaneCursor).filter_by(id=1).first()
        if cursor is None or cursor.last_applied_index < entry.index:
            raise ControlPlaneUnavailableError(
                f"Committed Raft entry {entry.index} was not applied to controller metadata"
            )
        return entry

    def apply_committed(self, db: Session) -> int:
        applied = 0
        while True:
            cursor = db.query(ControlPlaneCursor).filter_by(id=1).first()
            if cursor is None:
                cursor = ControlPlaneCursor(id=1, current_term=0, last_applied_index=0)
                db.add(cursor)
                db.commit()
            after_index = cursor.last_applied_index
            commit_index, entries = self.command_log.committed_entries(after_index)
            if not entries:
                if after_index < commit_index:
                    raise ControlPlaneUnavailableError(
                        f"Committed log gap after index {after_index}; leader commit index is {commit_index}"
                    )
                return applied

            for entry in entries:
                db.rollback()
                cursor = (
                    db.query(ControlPlaneCursor)
                    .filter_by(id=1)
                    .with_for_update()
                    .first()
                )
                if cursor is None:
                    cursor = ControlPlaneCursor(id=1, current_term=0, last_applied_index=0)
                    db.add(cursor)
                    db.flush()
                if entry.index <= cursor.last_applied_index:
                    db.rollback()
                    continue
                if entry.index != cursor.last_applied_index + 1:
                    db.rollback()
                    raise ControlPlaneUnavailableError(
                        f"Expected log index {cursor.last_applied_index + 1}, got {entry.index}"
                    )
                if entry.term < cursor.current_term:
                    db.rollback()
                    raise ControlPlaneFencedError(
                        f"Entry term {entry.term} is behind applied term {cursor.current_term}"
                    )
                previous = (
                    db.query(AppliedRaftEntry)
                    .filter_by(command_id=entry.command_id)
                    .first()
                )
                if previous is not None:
                    cursor.current_term = max(cursor.current_term, entry.term)
                    cursor.last_applied_index = entry.index
                    db.commit()
                    applied += 1
                    continue

                self._apply_entry(db, entry)
                db.add(
                    AppliedRaftEntry(
                        log_index=entry.index,
                        term=entry.term,
                        command_id=entry.command_id,
                        kind=entry.kind,
                        payload=entry.payload,
                    )
                )
                cursor.current_term = max(cursor.current_term, entry.term)
                cursor.last_applied_index = entry.index
                db.commit()
                applied += 1

    def _apply_entry(self, db: Session, entry: RaftLogEntry) -> None:
        payload = entry.payload
        if entry.kind == "worker.register":
            worker = db.get(Worker, str(payload["worker_id"]))
            if worker is None:
                worker = Worker(id=str(payload["worker_id"]), base_url=str(payload["base_url"]))
                db.add(worker)
            worker.base_url = str(payload["base_url"]).rstrip("/")
            worker.status = WORKER_STATUS_ACTIVE
            worker.capacity_bytes = payload.get("capacity_bytes")
            worker.used_bytes = int(payload.get("used_bytes", 0))
            worker.last_heartbeat = self._timestamp(payload.get("last_heartbeat"))
            for report in payload.get("chunks", []):
                chunk_id = str(report["chunk_id"])
                if db.get(Chunk, chunk_id) is not None:
                    self._upsert_replica(db, chunk_id, worker.id)
            return

        if entry.kind == "worker.heartbeat":
            worker = db.get(Worker, str(payload["worker_id"]))
            if worker is not None:
                worker.used_bytes = int(payload.get("used_bytes", 0))
                worker.status = WORKER_STATUS_ACTIVE
                worker.last_heartbeat = self._timestamp(payload.get("sent_at"))
            return

        if entry.kind == "worker.status":
            worker = db.get(Worker, str(payload["worker_id"]))
            if worker is not None:
                worker.status = str(payload["status"])
            return

        if entry.kind == "object.upload":
            self._apply_object_upload(db, payload)
            return

        if entry.kind == "object.replace":
            self._apply_object_upload(db, payload, replace_existing=True)
            return

        if entry.kind == "object.metadata":
            obj = db.get(StoredObject, str(payload["object_id"]))
            if obj is None:
                raise ControlPlaneUnavailableError(
                    f"Cannot apply metadata update for missing object {payload['object_id']}"
                )
            obj.custom_metadata = dict(payload["custom_metadata"])
            obj.updated_at = self._timestamp(payload.get("updated_at"))
            return

        if entry.kind == "object.delete":
            obj = db.get(StoredObject, str(payload["object_id"]))
            if obj is None:
                return
            for chunk in obj.chunks:
                for replica in chunk.replicas:
                    if replica.worker is None:
                        continue
                    if not self.worker_client.delete_chunk(replica.worker.base_url, chunk.id):
                        raise ControlPlaneUnavailableError(
                            f"Could not delete chunk {chunk.id} from {replica.worker_id}"
                        )
                    replica.worker.used_bytes = max(
                        0, int(replica.worker.used_bytes or 0) - chunk.size_bytes
                    )
            db.delete(obj)
            return

        if entry.kind == "replica.add":
            chunk_id = str(payload["chunk_id"])
            worker_id = str(payload["worker_id"])
            existing = db.get(ChunkReplica, {"chunk_id": chunk_id, "worker_id": worker_id})
            self._upsert_replica(
                db,
                chunk_id,
                worker_id,
                str(payload.get("status", REPLICA_STATUS_STORED)),
            )
            if existing is None:
                worker = db.get(Worker, worker_id)
                if worker is not None:
                    worker.used_bytes = int(worker.used_bytes or 0) + int(
                        payload.get("size_bytes", 0)
                    )
            return

        if entry.kind == "replica.status":
            replica = db.get(
                ChunkReplica,
                {
                    "chunk_id": str(payload["chunk_id"]),
                    "worker_id": str(payload["worker_id"]),
                },
            )
            if replica is not None:
                replica.status = str(payload["status"])
            return

        if entry.kind == "replica.remove":
            chunk_id = str(payload["chunk_id"])
            worker_id = str(payload["worker_id"])
            replica = db.get(ChunkReplica, {"chunk_id": chunk_id, "worker_id": worker_id})
            if replica is not None:
                worker = replica.worker
                chunk = replica.chunk
                if worker is not None and not self.worker_client.delete_chunk(
                    worker.base_url, chunk_id
                ):
                    raise ControlPlaneUnavailableError(
                        f"Could not delete chunk {chunk_id} from {worker_id}"
                    )
                if worker is not None:
                    size_bytes = chunk.size_bytes if chunk is not None else int(
                        payload.get("size_bytes", 0)
                    )
                    worker.used_bytes = max(
                        0, int(worker.used_bytes or 0) - size_bytes
                    )
                db.delete(replica)
            return

        if entry.kind == "control_plane.lease":
            return

        raise ControlPlaneUnavailableError(f"Unsupported committed Raft command: {entry.kind}")

    def _apply_object_upload(
        self,
        db: Session,
        payload: dict[str, Any],
        replace_existing: bool = False,
    ) -> None:
        object_id = str(payload["id"])
        obj = db.get(StoredObject, object_id)
        created = obj is None
        if replace_existing and created:
            raise ControlPlaneUnavailableError(
                f"Cannot replace missing object {object_id}"
            )
        if obj is None:
            obj = StoredObject(id=object_id, name=str(payload["name"]))
            db.add(obj)
        if replace_existing:
            for old_chunk in list(obj.chunks):
                for replica in old_chunk.replicas:
                    worker = replica.worker
                    if worker is None:
                        continue
                    if not self.worker_client.delete_chunk(worker.base_url, old_chunk.id):
                        raise ControlPlaneUnavailableError(
                            f"Could not remove previous chunk {old_chunk.id} from {worker.id}"
                        )
                    worker.used_bytes = max(
                        0, int(worker.used_bytes or 0) - old_chunk.size_bytes
                    )
                db.delete(old_chunk)
            db.flush()
        obj.name = str(payload["name"])
        obj.content_type = payload.get("content_type")
        obj.size_bytes = int(payload["size_bytes"])
        obj.checksum = str(payload["checksum"])
        obj.chunk_count = int(payload["chunk_count"])
        obj.status = OBJECT_STATUS_AVAILABLE
        obj.owner_id = payload.get("owner_id")
        obj.custom_metadata = dict(payload.get("custom_metadata", {}))
        obj.created_at = self._timestamp(payload.get("created_at"))
        for item in payload.get("chunks", []):
            chunk_id = str(item["id"])
            chunk = db.get(Chunk, chunk_id)
            if chunk is None:
                chunk = Chunk(
                    id=chunk_id,
                    object_id=object_id,
                    chunk_index=int(item["chunk_index"]),
                    size_bytes=int(item["size_bytes"]),
                    checksum=str(item["checksum"]),
                    status="stored",
                )
                db.add(chunk)
            for worker_id in item.get("replica_worker_ids", []):
                self._upsert_replica(db, chunk_id, str(worker_id))
        if created or replace_existing:
            for worker_id, byte_count in payload.get("worker_usage", {}).items():
                worker = db.get(Worker, str(worker_id))
                if worker is not None:
                    worker.used_bytes = int(worker.used_bytes or 0) + int(byte_count)
        if replace_existing:
            db.flush()
            db.expire(obj, ["chunks"])

    @staticmethod
    def _upsert_replica(
        db: Session,
        chunk_id: str,
        worker_id: str,
        status: str = REPLICA_STATUS_STORED,
    ) -> None:
        replica = db.get(ChunkReplica, {"chunk_id": chunk_id, "worker_id": worker_id})
        if replica is None:
            replica = ChunkReplica(chunk_id=chunk_id, worker_id=worker_id, status=status)
            db.add(replica)
        else:
            replica.status = status

    @staticmethod
    def _timestamp(value: object) -> datetime:
        if value is None:
            return datetime.now(timezone.utc)
        if isinstance(value, datetime):
            return value
        if isinstance(value, str):
            return datetime.fromisoformat(value.replace("Z", "+00:00"))
        raise ValueError("Raft command timestamp must be an ISO datetime")

    def close(self) -> None:
        self.command_log.close()
        self.worker_client.close()
