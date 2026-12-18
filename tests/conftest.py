"""
Pytest Test Suite Configuration, Path Setup, and Shared API Test Fixtures.
"""
from datetime import datetime, timezone
import hashlib
import sys
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker

# Add project root and controller directory to python search path
root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(root))
sys.path.insert(0, str(root / "controller"))

from app.db import models as M  # noqa: E402
from app.db.session import get_db, init_db  # noqa: E402
from app.cluster.consensus import ControlPlaneCoordinator  # noqa: E402
from app.main import create_app  # noqa: E402
from app.services.worker_client import WorkerClient  # noqa: E402
from shared.constants import WORKER_STATUS_ACTIVE  # noqa: E402
from shared.exceptions import ChunkNotFoundError  # noqa: E402
from shared.models import ChunkVerifyResult  # noqa: E402
from raft.protocol import RaftLogEntry  # noqa: E402
from shared.exceptions import ControlPlaneFencedError  # noqa: E402


class _InMemoryCommandLog:
    def __init__(self) -> None:
        self.term = 1
        self.entries: list[RaftLogEntry] = []
        self.advance_term_before_next_proposal = False
        self.advance_term_after_kind: str | None = None

    def current_term(self) -> int:
        return self.term

    def assert_current_term(self, expected_term: int) -> None:
        if expected_term != self.term:
            raise ControlPlaneFencedError(
                f"Raft term changed from {expected_term} to {self.term}"
            )

    def propose(
        self,
        command_id: str,
        kind: str,
        payload: dict[str, Any],
        expected_term: int,
    ) -> RaftLogEntry:
        if self.advance_term_before_next_proposal:
            self.term += 1
            self.advance_term_before_next_proposal = False
        self.assert_current_term(expected_term)
        for entry in self.entries:
            if entry.command_id == command_id:
                return entry
        entry = RaftLogEntry(
            index=len(self.entries) + 1,
            term=self.term,
            command_id=command_id,
            kind=kind,
            payload=payload,
        )
        self.entries.append(entry)
        if kind == self.advance_term_after_kind:
            self.term += 1
            self.advance_term_after_kind = None
        return entry

    def committed_entries(
        self, after_index: int
    ) -> tuple[int, list[RaftLogEntry]]:
        return len(self.entries), [
            entry for entry in self.entries if entry.index > after_index
        ]

    def close(self) -> None:
        pass


@pytest.fixture
def api_env(tmp_path, monkeypatch):
    """Isolated FastAPI TestClient with SQLite DB, seeded admin, and in-memory workers."""
    engine = create_engine(
        f"sqlite:///{tmp_path / 'api.db'}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def _fk(dbapi_conn, _):
        dbapi_conn.execute("PRAGMA foreign_keys=ON")

    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    init_db(target_engine=engine, session_factory=factory)

    with factory() as db:
        for wid in ("worker1", "worker2", "worker3", "worker4"):
            db.add(
                M.Worker(
                    id=wid,
                    base_url=f"http://{wid}:8001",
                    status=WORKER_STATUS_ACTIVE,
                    used_bytes=0,
                    last_heartbeat=datetime.now(timezone.utc),
                )
            )
        db.commit()

    store: dict[tuple[str, str], bytes] = {}

    def _put_chunk(_self, base_url: str, chunk_id: str, data: bytes) -> None:
        store[(base_url, chunk_id)] = bytes(data)

    def _get_chunk(_self, base_url: str, chunk_id: str) -> bytes:
        if (base_url, chunk_id) not in store:
            raise ChunkNotFoundError(chunk_id)
        return store[(base_url, chunk_id)]

    def _delete_chunk(
        _self, base_url: str, chunk_id: str, timeout: float | None = None
    ) -> bool:
        del timeout
        store.pop((base_url, chunk_id), None)
        return True

    def _verify_chunk(_self, base_url: str, chunk_id: str) -> ChunkVerifyResult:
        raw = store.get((base_url, chunk_id))
        if raw is None:
            return ChunkVerifyResult(chunk_id=chunk_id, exists=False)
        return ChunkVerifyResult(
            chunk_id=chunk_id,
            exists=True,
            checksum=hashlib.sha256(raw).hexdigest(),
            size_bytes=len(raw),
        )

    monkeypatch.setattr(WorkerClient, "put_chunk", _put_chunk)
    monkeypatch.setattr(WorkerClient, "get_chunk", _get_chunk)
    monkeypatch.setattr(WorkerClient, "delete_chunk", _delete_chunk)
    monkeypatch.setattr(WorkerClient, "verify_chunk", _verify_chunk)

    app = create_app(
        ControlPlaneCoordinator(
            _InMemoryCommandLog(),
            worker_client=WorkerClient(),
        )
    )

    def _override_get_db():
        db = factory()
        try:
            yield db
        finally:
            db.close()

    app.dependency_overrides[get_db] = _override_get_db
    test_client = TestClient(app)

    try:
        yield test_client, factory, store
    finally:
        test_client.close()
        app.dependency_overrides.clear()
        engine.dispose()
