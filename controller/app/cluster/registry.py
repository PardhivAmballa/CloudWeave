"""
Worker Registry.

Provides higher-level cluster membership management:
- Registering workers and reconciling their local chunk inventory on startup.
- Processing periodic heartbeat updates.
- Querying all workers or only healthy active workers for scheduler placement.
"""
from datetime import datetime, timezone
import uuid

from sqlalchemy.orm import Session

from app.cluster.consensus import ControlPlaneCoordinator
from app.db.models import Chunk, Worker
from app.repositories.chunk_repository import ChunkRepository
from app.repositories.worker_repository import WorkerRepository
from shared.constants import REPLICA_STATUS_STORED, WORKER_STATUS_ACTIVE
from shared.models import WorkerHeartbeat, WorkerInfo, WorkerRegistration


class WorkerRegistry:
    """Manages worker registration, heartbeats, and cluster membership queries."""

    def __init__(
        self,
        db: Session,
        control_plane: ControlPlaneCoordinator | None = None,
    ) -> None:
        self.db = db
        self.control_plane = control_plane
        self.workers = WorkerRepository(db)
        self.chunks = ChunkRepository(db)

    def register(self, registration: WorkerRegistration) -> WorkerInfo:
        """
        Add or refresh a worker and reconcile its locally stored chunks with the database.
        
        Updates worker base URL, marks it active, and verifies existing chunk replicas.
        """
        if self.control_plane is not None:
            payload = registration.model_dump(mode="json")
            payload["last_heartbeat"] = datetime.now(timezone.utc).isoformat()
            term = self.control_plane.current_term()
            self.control_plane.commit_and_apply(
                self.db,
                "worker.register",
                payload,
                command_id=f"worker.register:{registration.worker_id}:{uuid.uuid4()}",
                expected_term=term,
            )
            worker = self.workers.get(registration.worker_id)
            if worker is None:
                raise RuntimeError(
                    f"Committed registration did not create worker {registration.worker_id}"
                )
            return self._to_info(worker)

        # Save or update worker record in database
        worker = self.workers.upsert(registration)

        # Reconcile reported chunks with chunk replicas in database
        for report in registration.chunks:
            # Check if this chunk is known in our database
            chunk = self.db.query(Chunk).filter(Chunk.id == report.chunk_id).first()
            if chunk:
                self.chunks.add_replica(report.chunk_id, worker.id, status=REPLICA_STATUS_STORED)

        return self._to_info(worker)

    def heartbeat(self, heartbeat: WorkerHeartbeat) -> None:
        """Process a heartbeat ping from a worker, updating disk usage and last seen time."""
        if self.control_plane is not None:
            sent_at = heartbeat.sent_at or datetime.now(timezone.utc)
            term = self.control_plane.current_term()
            self.control_plane.commit_and_apply(
                self.db,
                "worker.heartbeat",
                {
                    "worker_id": heartbeat.worker_id,
                    "used_bytes": heartbeat.used_bytes,
                    "chunk_count": heartbeat.chunk_count,
                    "sent_at": sent_at.isoformat(),
                },
                command_id=f"worker.heartbeat:{heartbeat.worker_id}:{uuid.uuid4()}",
                expected_term=term,
            )
            return
        self.workers.record_heartbeat(heartbeat.worker_id, heartbeat.used_bytes)

    @staticmethod
    def _to_info(worker: Worker) -> WorkerInfo:
        return WorkerInfo(
            worker_id=worker.id,
            base_url=worker.base_url,
            status=worker.status,
            capacity_bytes=worker.capacity_bytes,
            used_bytes=worker.used_bytes,
            last_heartbeat=worker.last_heartbeat,
        )

    def list_workers(self) -> list[WorkerInfo]:
        """List all registered workers in the cluster regardless of status."""
        workers = self.workers.list_all()
        return [
            WorkerInfo(
                worker_id=w.id,
                base_url=w.base_url,
                status=w.status,
                capacity_bytes=w.capacity_bytes,
                used_bytes=w.used_bytes,
                last_heartbeat=w.last_heartbeat,
            )
            for w in workers
        ]

    def get_healthy_workers(self) -> list[WorkerInfo]:
        """Retrieve only active workers suitable for storing or reading chunks."""
        workers = self.workers.list_by_status(WORKER_STATUS_ACTIVE)
        return [
            WorkerInfo(
                worker_id=w.id,
                base_url=w.base_url,
                status=w.status,
                capacity_bytes=w.capacity_bytes,
                used_bytes=w.used_bytes,
                last_heartbeat=w.last_heartbeat,
            )
            for w in workers
        ]
