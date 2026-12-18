"""Object-level operations used by the client-facing API."""
from collections.abc import Iterator
from datetime import datetime, timezone
import hashlib
import logging
import os
import tempfile
import threading
from typing import BinaryIO, IO
import uuid

from sqlalchemy.orm import Session

from app.cluster.consensus import ControlPlaneCoordinator
from app.cluster.registry import WorkerRegistry
from app.core.config import get_settings
from app.db.models import StoredObject
from app.repositories.object_repository import ObjectRepository
from app.services.chunk_service import ChunkService, StagedChunk, split_into_chunks
from shared.constants import (
    OBJECT_STATUS_AVAILABLE,
    OBJECT_STATUS_DELETING,
    OBJECT_STATUS_UPLOADING,
)
from shared.exceptions import (
    ChecksumMismatchError,
    ControlPlaneFencedError,
    InvalidRequestError,
    NoHealthyWorkersError,
    ObjectIntegrityError,
    ObjectNotFoundError,
    UploadConflictError,
)

logger = logging.getLogger(__name__)

EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
_STREAM_BLOCK = 256 * 1024  # 256 KiB read blocks for response streaming
_UPLOAD_LOCKS: dict[str, threading.Lock] = {}
_UPLOAD_LOCKS_GUARD = threading.Lock()


class ObjectService:
    def __init__(
        self,
        db: Session,
        control_plane: ControlPlaneCoordinator | None = None,
    ) -> None:
        self.db = db
        self.control_plane = control_plane
        self.settings = get_settings()
        self.objects = ObjectRepository(db)
        self.chunk_service = ChunkService(db, control_plane=control_plane)
        self.registry = WorkerRegistry(db)
        self.upload_skipped = False

    def upload(
        self,
        name: str,
        content_type: str | None,
        stream: BinaryIO,
        custom_metadata: dict | None = None,
        owner_id: str | None = None,
        duplicate_action: str | None = None,
        name_conflict_action: str | None = None,
    ) -> StoredObject:
        """Chunk the stream, store replicas across workers, then mark the object available."""
        self.upload_skipped = False
        if duplicate_action not in (None, "skip", "keep_renamed"):
            raise InvalidRequestError("duplicate_action must be 'skip' or 'keep_renamed'")
        if name_conflict_action not in (None, "replace", "rename"):
            raise InvalidRequestError("name_conflict_action must be 'replace' or 'rename'")

        spool = tempfile.SpooledTemporaryFile(max_size=10 * 1024 * 1024, mode="w+b")
        hasher = hashlib.sha256()
        try:
            while block := stream.read(_STREAM_BLOCK):
                spool.write(block)
                hasher.update(block)
            spool.seek(0)
            with self._owner_upload_lock(owner_id):
                return self._upload_spooled(
                    name,
                    content_type,
                    spool,
                    checksum=hasher.hexdigest(),
                    custom_metadata=custom_metadata,
                    owner_id=owner_id,
                    duplicate_action=duplicate_action,
                    name_conflict_action=name_conflict_action,
                )
        finally:
            spool.close()

    def _upload_spooled(
        self,
        name: str,
        content_type: str | None,
        stream: IO[bytes],
        checksum: str,
        custom_metadata: dict | None,
        owner_id: str | None,
        duplicate_action: str | None,
        name_conflict_action: str | None,
    ) -> StoredObject:
        duplicate = self._find_content_duplicate(owner_id, checksum)
        replace_object_id = None
        if duplicate is not None:
            if duplicate_action is None:
                raise UploadConflictError(
                    "duplicate_content", duplicate.id, duplicate.name
                )
            if duplicate_action == "skip":
                self.upload_skipped = True
                return duplicate
            name = self._next_indexed_name(name, owner_id)

        name_collision = self._find_name_collision(owner_id, name)
        if name_collision is not None:
            if name_conflict_action is None:
                raise UploadConflictError(
                    "filename_conflict", name_collision.id, name_collision.name
                )
            if name_conflict_action == "rename":
                name = self._next_indexed_name(name, owner_id)
            else:
                replace_object_id = name_collision.id

        if replace_object_id is not None and self.control_plane is None:
            raise InvalidRequestError(
                "Replacing an existing object requires the consensus-backed controller"
            )
        if self.control_plane is not None:
            return self._upload_with_consensus(
                name,
                content_type,
                stream,
                custom_metadata or {},
                owner_id,
                replace_object_id=replace_object_id,
            )
        return self._upload_direct(name, content_type, stream, custom_metadata, owner_id)

    @staticmethod
    def _owner_upload_lock(owner_id: str | None) -> threading.Lock:
        key = owner_id or "__unowned__"
        with _UPLOAD_LOCKS_GUARD:
            lock = _UPLOAD_LOCKS.get(key)
            if lock is None:
                lock = threading.Lock()
                _UPLOAD_LOCKS[key] = lock
            return lock

    def _find_content_duplicate(
        self, owner_id: str | None, checksum: str
    ) -> StoredObject | None:
        if owner_id is None:
            return None
        return (
            self.db.query(StoredObject)
            .filter(
                StoredObject.owner_id == owner_id,
                StoredObject.checksum == checksum,
                StoredObject.status == OBJECT_STATUS_AVAILABLE,
            )
            .order_by(StoredObject.created_at.asc())
            .first()
        )

    def _find_name_collision(
        self, owner_id: str | None, name: str
    ) -> StoredObject | None:
        if owner_id is None:
            return None
        return (
            self.db.query(StoredObject)
            .filter(StoredObject.owner_id == owner_id, StoredObject.name == name)
            .order_by(StoredObject.created_at.asc())
            .first()
        )

    def _next_indexed_name(self, name: str, owner_id: str | None) -> str:
        stem, suffix = os.path.splitext(name)
        index = 1
        while True:
            candidate = f"{stem} ({index}){suffix}"
            if self._find_name_collision(owner_id, candidate) is None:
                return candidate
            index += 1

    def _upload_direct(
        self,
        name: str,
        content_type: str | None,
        stream: IO[bytes],
        custom_metadata: dict | None,
        owner_id: str | None,
    ) -> StoredObject:
        healthy_workers = self.registry.get_healthy_workers()
        if len(healthy_workers) < self.settings.replication_factor:
            raise NoHealthyWorkersError(
                f"Cannot upload: only {len(healthy_workers)} healthy worker(s) online, "
                f"minimum required replication factor is {self.settings.replication_factor}"
            )

        # Create the initial record in UPLOADING state
        obj = self.objects.create(
            name=name,
            content_type=content_type or "application/octet-stream",
            status=OBJECT_STATUS_UPLOADING,
            custom_metadata=custom_metadata or {},
            owner_id=owner_id,
        )

        stored_chunk_ids: list[str] = []
        failed_workers: set[str] = set()  # workers that failed during this upload are tried last
        file_hasher = hashlib.sha256()
        total_size = 0
        chunk_index = 0

        try:
            for block in split_into_chunks(stream, self.settings.chunk_size_bytes):
                file_hasher.update(block)
                total_size += len(block)
                chunk_id = self.chunk_service.store_chunk(
                    object_id=obj.id,
                    chunk_index=chunk_index,
                    data=block,
                    candidates=healthy_workers,
                    failed_workers=failed_workers,
                )
                stored_chunk_ids.append(chunk_id)
                chunk_index += 1

            # Complete upload record
            obj.size_bytes = total_size
            obj.checksum = file_hasher.hexdigest() if chunk_index > 0 else EMPTY_SHA256
            obj.chunk_count = chunk_index
            obj.status = OBJECT_STATUS_AVAILABLE
            self.db.commit()
            self.db.refresh(obj)
            logger.info("Uploaded object %s (%s, %d bytes, %d chunks)", obj.id, obj.name, total_size, chunk_index)
            return obj

        except Exception as e:
            logger.exception("Upload failed for object %s: %s; cleaning up chunks...", obj.id, e)
            self._cleanup_failed_upload(obj.id, stored_chunk_ids)
            raise  # always the original error; cleanup problems are only logged

    def _upload_with_consensus(
        self,
        name: str,
        content_type: str | None,
        stream: IO[bytes],
        custom_metadata: dict,
        owner_id: str | None,
        replace_object_id: str | None = None,
    ) -> StoredObject:
        if self.control_plane is None:
            raise RuntimeError("Consensus-backed upload requires a control-plane coordinator")
        healthy_workers = self.registry.get_healthy_workers()
        if len(healthy_workers) < self.settings.replication_factor:
            raise NoHealthyWorkersError(
                f"Cannot upload: only {len(healthy_workers)} healthy worker(s) online, "
                f"minimum required replication factor is {self.settings.replication_factor}"
            )

        object_id = replace_object_id or str(uuid.uuid4())
        chunk_namespace = object_id if replace_object_id is None else str(uuid.uuid4())
        term = self.control_plane.current_term()
        file_hasher = hashlib.sha256()
        staged_chunks: list[StagedChunk] = []
        total_size = 0
        try:
            for chunk_index, block in enumerate(
                split_into_chunks(stream, self.settings.chunk_size_bytes)
            ):
                file_hasher.update(block)
                total_size += len(block)
                staged_chunks.append(
                    self.chunk_service.stage_chunk(
                        object_id=chunk_namespace,
                        chunk_index=chunk_index,
                        data=block,
                        candidates=healthy_workers,
                    )
                )
        except Exception:
            self._discard_staged_chunks(staged_chunks)
            raise

        worker_usage: dict[str, int] = {}
        chunks_payload = []
        for staged in staged_chunks:
            replica_ids = [worker.worker_id for worker in staged.replicas]
            chunks_payload.append(
                {
                    "id": staged.chunk_id,
                    "chunk_index": staged.chunk_index,
                    "size_bytes": staged.size_bytes,
                    "checksum": staged.checksum,
                    "replica_worker_ids": replica_ids,
                }
            )
            for worker_id in replica_ids:
                worker_usage[worker_id] = worker_usage.get(worker_id, 0) + staged.size_bytes

        checksum = file_hasher.hexdigest() if staged_chunks else EMPTY_SHA256
        payload = {
            "id": object_id,
            "name": name,
            "content_type": content_type or "application/octet-stream",
            "size_bytes": total_size,
            "checksum": checksum,
            "chunk_count": len(staged_chunks),
            "status": OBJECT_STATUS_AVAILABLE,
            "owner_id": owner_id,
            "custom_metadata": custom_metadata,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "chunks": chunks_payload,
            "worker_usage": worker_usage,
        }
        try:
            self.control_plane.commit_and_apply(
                self.db,
                "object.replace" if replace_object_id is not None else "object.upload",
                payload,
                command_id=(
                    f"object.replace:{object_id}:{uuid.uuid4()}"
                    if replace_object_id is not None
                    else object_id
                ),
                expected_term=term,
            )
        except ControlPlaneFencedError:
            self._discard_staged_chunks(staged_chunks)
            raise

        self.db.expire_all()
        obj = self.get(object_id)
        logger.info(
            "Consensus-applied upload %s (%s, %d bytes, %d chunks)",
            obj.id,
            obj.name,
            total_size,
            len(staged_chunks),
        )
        return obj

    def _discard_staged_chunks(self, staged_chunks: list[StagedChunk]) -> None:
        for staged in staged_chunks:
            for worker in staged.replicas:
                self.chunk_service._discard_copy(
                    worker,
                    staged.chunk_id,
                    timeout=self.settings.worker_cleanup_timeout_seconds,
                )

    def _cleanup_failed_upload(self, object_id: str, chunk_ids: list[str]) -> None:
        """Remove what a failed upload stored. Never raises."""
        try:
            self.db.rollback()  # the failure may have left the session needing a rollback
        except Exception as e:
            logger.warning("Cleanup of failed upload %s: rollback failed: %s", object_id, type(e).__name__)
        for cid in chunk_ids:
            try:
                self.chunk_service.delete_chunk(cid)
            except Exception as e:
                logger.warning("Cleanup of failed upload %s: could not delete chunk %s: %s", object_id, cid, type(e).__name__)
        try:
            self.objects.delete(object_id)
        except Exception as e:
            try:
                self.db.rollback()
            except Exception:
                pass
            logger.warning(
                "Cleanup of failed upload %s: could not remove its metadata (%s); it remains in 'uploading' state",
                object_id, type(e).__name__,
            )

    def download(self, object_id: str) -> tuple[StoredObject, Iterator[bytes]]:
        """Retrieve the complete object into a spooled temp file, validate it, then return a streaming iterator.

        All retrieval and validation is completed BEFORE returning. If anything fails,
        an exception is raised here — before any HTTP response headers are sent.
        """
        obj = self.get(object_id)

        if obj.chunk_count == 0:
            # Empty object: nothing to retrieve or validate.
            return obj, iter([b""])

        # Retrieve all chunks into a spooled temporary file.
        # SpooledTemporaryFile stays in memory up to max_size, then spills to disk.
        tmp = tempfile.SpooledTemporaryFile(max_size=10 * 1024 * 1024)
        try:
            reconstructed_size = 0
            obj_hasher = hashlib.sha256()

            chunks = sorted(obj.chunks, key=lambda c: c.chunk_index)
            if len(chunks) != obj.chunk_count:
                raise ObjectIntegrityError(
                    f"Object {object_id}: expected {obj.chunk_count} chunk(s), "
                    f"found {len(chunks)} in metadata"
                )

            for chunk_meta in chunks:
                chunk_data = self.chunk_service.read_chunk(chunk_meta.id)
                # read_chunk already verifies per-chunk checksum and falls back to alternates.
                # Double-check here as a defence against bugs in read_chunk.
                computed = hashlib.sha256(chunk_data).hexdigest()
                if computed != chunk_meta.checksum:
                    raise ChecksumMismatchError(
                        f"Chunk {chunk_meta.id} checksum mismatch after retrieval"
                    )
                tmp.write(chunk_data)
                reconstructed_size += len(chunk_data)
                obj_hasher.update(chunk_data)

            # Validate reconstructed size.
            if reconstructed_size != obj.size_bytes:
                raise ObjectIntegrityError(
                    f"Object {object_id}: reconstructed size {reconstructed_size} "
                    f"does not match stored size {obj.size_bytes}"
                )

            # Validate final object checksum if present.
            if obj.checksum and obj.checksum != EMPTY_SHA256:
                final_checksum = obj_hasher.hexdigest()
                if final_checksum != obj.checksum:
                    raise ObjectIntegrityError(
                        f"Object {object_id}: final checksum mismatch"
                    )

            # All checks passed. Seek to beginning and return a streaming generator.
            tmp.seek(0)

        except Exception:
            tmp.close()
            raise

        def _stream(spooled: tempfile.SpooledTemporaryFile) -> Iterator[bytes]:  # type: ignore[type-arg]
            try:
                while True:
                    block = spooled.read(_STREAM_BLOCK)
                    if not block:
                        break
                    yield block
            finally:
                spooled.close()

        return obj, _stream(tmp)

    def get(self, object_id: str) -> StoredObject:
        obj = self.objects.get(object_id)
        if not obj:
            raise ObjectNotFoundError(object_id)
        return obj

    def list(
        self,
        offset: int = 0,
        limit: int = 100,
        owner_id: str | None = None,
    ) -> tuple[list[StoredObject], int]:
        return self.objects.list(offset, limit, owner_id=owner_id)

    def delete(self, object_id: str) -> None:
        """Delete chunks from workers, then remove metadata."""
        obj = self.get(object_id)
        if self.control_plane is not None:
            term = self.control_plane.current_term()
            self.control_plane.commit_and_apply(
                self.db,
                "object.delete",
                {"object_id": object_id},
                command_id=f"object.delete:{object_id}",
                expected_term=term,
            )
            logger.info("Consensus-applied delete of object %s", object_id)
            return
        self.objects.update_status(object_id, OBJECT_STATUS_DELETING)

        for chunk in obj.chunks:
            self.chunk_service.delete_chunk(chunk.id)

        self.objects.delete(object_id)
        logger.info("Deleted object %s and its chunks", object_id)
