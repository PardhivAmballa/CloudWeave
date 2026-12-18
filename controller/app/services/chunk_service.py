"""Chunk-level operations: splitting data, placing and fetching chunks."""
from collections.abc import Iterator
import hashlib
import logging
from dataclasses import dataclass
from typing import IO
import uuid

from sqlalchemy.orm import Session

from app.cluster.consensus import ControlPlaneCoordinator
from app.core.config import get_settings
from app.db.models import ChunkReplica
from app.repositories.chunk_repository import ChunkRepository
from app.repositories.worker_repository import WorkerRepository
from app.scheduler.placement import LeastLoadedPlacement, PlacementStrategy
from app.services.worker_client import WorkerClient
from shared.constants import (
    REPLICA_STATUS_CORRUPT,
    REPLICA_STATUS_STORED,
    WORKER_STATUS_ACTIVE,
)
from shared.exceptions import ChunkNotFoundError, WorkerUnavailableError
from shared.models import WorkerInfo

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class StagedChunk:
    """Verified worker copies awaiting consensus-backed metadata application."""

    chunk_id: str
    chunk_index: int
    size_bytes: int
    checksum: str
    replicas: tuple[WorkerInfo, ...]


def _failure_reason(err: BaseException) -> str:
    """Short, URL-free description of a worker call failure (e.g. 'ReadTimeout')."""
    cause = err.__cause__ or err
    return type(cause).__name__


def split_into_chunks(stream: IO[bytes], chunk_size: int) -> Iterator[bytes]:
    """Yield successive chunk_size blocks from a binary stream (last may be shorter)."""
    while block := stream.read(chunk_size):
        yield block


class ChunkService:
    def __init__(
        self,
        db: Session,
        worker_client: WorkerClient | None = None,
        placement: PlacementStrategy | None = None,
        control_plane: ControlPlaneCoordinator | None = None,
    ) -> None:
        self.db = db
        self.control_plane = control_plane
        self.settings = get_settings()
        self.chunks = ChunkRepository(db)
        self.workers = WorkerRepository(db)
        self.worker_client = worker_client or WorkerClient(self.settings)
        self.placement = placement or LeastLoadedPlacement()

    def store_chunk(
        self,
        object_id: str,
        chunk_index: int,
        data: bytes,
        candidates: list[WorkerInfo],
        failed_workers: set[str] | None = None,
    ) -> str:
        """Write verified replicas and persist the chunk-to-worker metadata locally."""
        staged = self.stage_chunk(
            object_id,
            chunk_index,
            data,
            candidates,
            failed_workers,
        )
        self.chunks.add_chunk(
            chunk_id=staged.chunk_id,
            object_id=object_id,
            chunk_index=chunk_index,
            size_bytes=staged.size_bytes,
            checksum=staged.checksum,
        )
        for worker in staged.replicas:
            self.chunks.add_replica(
                staged.chunk_id, worker.worker_id, status=REPLICA_STATUS_STORED
            )
            worker_row = self.workers.get(worker.worker_id)
            if worker_row:
                worker_row.used_bytes = (worker_row.used_bytes or 0) + staged.size_bytes
        self.db.commit()
        return staged.chunk_id

    def stage_chunk(
        self,
        object_id: str,
        chunk_index: int,
        data: bytes,
        candidates: list[WorkerInfo],
        failed_workers: set[str] | None = None,
    ) -> StagedChunk:
        """Write and verify replicas without committing their metadata to PostgreSQL.

        Candidates are tried in placement-preference order; workers that already failed
        earlier in the same upload (``failed_workers``, updated in place) are tried last.
        If a write fails, times out, or the stored copy does not verify, the next eligible
        worker is tried; each worker is tried at most once per chunk. A replica counts only
        after the PUT succeeded and the worker reports the expected SHA-256. Copies that
        may exist but cannot be recorded are deleted best-effort. Metadata is written only
        once enough verified copies exist; otherwise WorkerUnavailableError is raised and
        nothing is recorded for this chunk.
        """
        rf = self.settings.replication_factor
        chunk_id = f"{object_id}_{chunk_index}"
        checksum = hashlib.sha256(data).hexdigest()
        failed_workers = failed_workers if failed_workers is not None else set()

        ranked = self.placement.select_workers(
            chunk_index=chunk_index,
            candidates=candidates,
            count=len(candidates),
        )
        ordered = [w for w in ranked if w.worker_id not in failed_workers] + [
            w for w in ranked if w.worker_id in failed_workers
        ]

        selected_workers: list[WorkerInfo] = []
        errors: list[str] = []
        for worker in ordered:
            if len(selected_workers) >= rf:
                break
            reason = self._write_verified_replica(worker, chunk_id, data, checksum)
            if reason is None:
                selected_workers.append(worker)
            else:
                failed_workers.add(worker.worker_id)
                errors.append(f"{worker.worker_id}: {reason}")
                logger.warning(
                    "Chunk %s: replica on %s failed (%s); trying next eligible worker", chunk_id, worker.worker_id, reason
                )

        if len(selected_workers) < rf:
            # Not enough verified copies: remove the ones we wrote (nothing is recorded).
            for worker in selected_workers:
                self._discard_copy(worker, chunk_id, timeout=None)
            raise WorkerUnavailableError(
                f"Could not store chunk {chunk_id} on {rf} workers: {len(selected_workers)} succeeded"
                f" ({'; '.join(errors) if errors else 'no eligible workers'})"
            )
        if errors:
            logger.info(
                "Chunk %s stored on %s after %d failed attempt(s)",
                chunk_id, ", ".join(w.worker_id for w in selected_workers), len(errors),
            )

        for worker in selected_workers:
            worker.used_bytes += len(data)
        return StagedChunk(
            chunk_id=chunk_id,
            chunk_index=chunk_index,
            size_bytes=len(data),
            checksum=checksum,
            replicas=tuple(selected_workers),
        )

    def _write_verified_replica(self, worker: WorkerInfo, chunk_id: str, data: bytes, checksum: str) -> str | None:
        """PUT one replica and verify it. Returns None on success, else a short reason."""
        try:
            self.worker_client.put_chunk(worker.base_url, chunk_id, data)
        except Exception as e:
            # A timeout does not prove nothing was written: remove any copy best-effort.
            self._discard_copy(worker, chunk_id, timeout=self.settings.worker_cleanup_timeout_seconds)
            return _failure_reason(e)
        try:
            result = self.worker_client.verify_chunk(worker.base_url, chunk_id)
        except Exception as e:
            result = None
            logger.warning("Chunk %s: verification on %s failed: %s", chunk_id, worker.worker_id, _failure_reason(e))
        if result is None or not result.exists or result.checksum != checksum:
            self._discard_copy(worker, chunk_id, timeout=self.settings.worker_cleanup_timeout_seconds)
            return "stored copy failed checksum verification"
        return None

    def _discard_copy(self, worker: WorkerInfo, chunk_id: str, timeout: float | None) -> None:
        """Best-effort removal of an unrecorded copy; failures are logged, never raised."""
        try:
            self.worker_client.delete_chunk(worker.base_url, chunk_id, timeout=timeout)
        except Exception as e:
            logger.warning(
                "Chunk %s: could not remove unrecorded copy from %s: %s", chunk_id, worker.worker_id, _failure_reason(e)
            )

    def read_chunk(self, chunk_id: str) -> bytes:
        """Fetch from a healthy replica, verify checksum, fall back to another replica."""
        chunk = self.chunks.get_chunk(chunk_id)
        if not chunk:
            raise ChunkNotFoundError(chunk_id)

        # Order replicas to prioritize active workers, then sort deterministically by worker_id
        sorted_replicas = sorted(
            chunk.replicas,
            key=lambda r: (
                0 if (r.worker and r.worker.status == WORKER_STATUS_ACTIVE) else 1,
                r.worker_id,
            ),
        )

        valid_data: bytes | None = None
        corrupted_replicas = []

        for replica in sorted_replicas:
            if not replica.worker:
                continue
            try:
                raw = self.worker_client.get_chunk(replica.worker.base_url, chunk_id)
                computed = hashlib.sha256(raw).hexdigest()
                if computed == chunk.checksum:
                    valid_data = raw
                    break
                else:
                    logger.warning(
                        "Data corruption detected on worker %s for chunk %s (checksum mismatch)",
                        replica.worker_id,
                        chunk_id,
                    )
                    self._set_replica_status(
                        chunk_id, replica.worker_id, REPLICA_STATUS_CORRUPT
                    )
                    corrupted_replicas.append(replica)
            except Exception as e:
                logger.warning("Failed to fetch chunk %s from %s: %s", chunk_id, replica.worker_id, e)

        if valid_data is None:
            raise WorkerUnavailableError(f"No accessible and uncorrupted replica for chunk {chunk_id}")

        # If any replica was corrupted, auto-repair it in background/inline using valid_data!
        for corrupt_rep in corrupted_replicas:
            if corrupt_rep.worker and corrupt_rep.worker.status == WORKER_STATUS_ACTIVE:
                try:
                    logger.info("Auto-repairing corrupted replica on %s...", corrupt_rep.worker_id)
                    term = None
                    if self.control_plane is not None:
                        term = self.control_plane.current_term()
                        self.control_plane.assert_current_term(term)
                    self.worker_client.put_chunk(corrupt_rep.worker.base_url, chunk_id, valid_data)
                    self._set_replica_status(
                        chunk_id,
                        corrupt_rep.worker_id,
                        REPLICA_STATUS_STORED,
                        expected_term=term,
                    )
                    logger.info("Successfully repaired replica on %s", corrupt_rep.worker_id)
                except Exception as ex:
                    logger.warning("Failed to auto-repair corrupt replica on %s: %s", corrupt_rep.worker_id, ex)

        return valid_data

    def _set_replica_status(
        self,
        chunk_id: str,
        worker_id: str,
        status: str,
        expected_term: int | None = None,
    ) -> None:
        if self.control_plane is not None:
            term = (
                expected_term
                if expected_term is not None
                else self.control_plane.current_term()
            )
            self.control_plane.commit_and_apply(
                self.db,
                "replica.status",
                {
                    "chunk_id": chunk_id,
                    "worker_id": worker_id,
                    "status": status,
                },
                command_id=f"replica.status:{chunk_id}:{worker_id}:{status}:{uuid.uuid4()}",
                expected_term=term,
            )
            return
        replica = self.db.get(
            ChunkReplica, {"chunk_id": chunk_id, "worker_id": worker_id}
        )
        if replica is not None:
            replica.status = status
            self.db.commit()

    def delete_chunk(self, chunk_id: str) -> None:
        """Remove every replica of the chunk from workers."""
        chunk = self.chunks.get_chunk(chunk_id)
        if not chunk:
            return
        for replica in chunk.replicas:
            if replica.worker:
                try:
                    self.worker_client.delete_chunk(replica.worker.base_url, chunk_id)
                except Exception as e:
                    logger.warning("Failed to delete chunk %s on %s: %s", chunk_id, replica.worker_id, e)
