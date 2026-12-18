"""
Metadata Service.

Provides business logic for querying object and cluster metadata,
and updating custom metadata in-place without altering chunk data.
"""
from datetime import datetime, timezone
import uuid

from sqlalchemy.orm import Session

from app.cluster.consensus import ControlPlaneCoordinator
from app.cluster.registry import WorkerRegistry
from app.core.config import get_settings
from app.db.models import StoredObject
from app.repositories.object_repository import ObjectRepository
from app.repositories.worker_repository import WorkerRepository
from shared.exceptions import ObjectNotFoundError
from shared.models import WorkerInfo


class MetadataService:
    """Handles object and cluster metadata operations."""

    def __init__(
        self,
        db: Session,
        control_plane: ControlPlaneCoordinator | None = None,
    ) -> None:
        self.db = db
        self.control_plane = control_plane
        self.settings = get_settings()
        self.objects = ObjectRepository(db)
        self.workers = WorkerRepository(db)
        self.registry = WorkerRegistry(db)

    def get_object_metadata(self, object_id: str) -> StoredObject:
        """
        Fetch complete metadata for an object including chunks and replica locations.
        
        Raises ObjectNotFoundError if the object does not exist.
        """
        obj = self.objects.get(object_id)
        if not obj:
            raise ObjectNotFoundError(object_id)
        return obj

    def patch_custom_metadata(self, object_id: str, custom_metadata: dict) -> StoredObject:
        """
        Update custom metadata key-values in-place without touching worker chunk files.
        
        Merges provided key-values; removes keys assigned a null value.
        """
        if self.control_plane is not None:
            obj = self.objects.get(object_id)
            if obj is None:
                raise ObjectNotFoundError(object_id)
            updated = dict(obj.custom_metadata or {})
            for key, value in custom_metadata.items():
                if value is None:
                    updated.pop(key, None)
                else:
                    updated[key] = value
            term = self.control_plane.current_term()
            self.control_plane.commit_and_apply(
                self.db,
                "object.metadata",
                {
                    "object_id": object_id,
                    "custom_metadata": updated,
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                },
                command_id=f"object.metadata:{object_id}:{uuid.uuid4()}",
                expected_term=term,
            )
            obj = self.objects.get(object_id)
        else:
            obj = self.objects.update_custom_metadata(object_id, custom_metadata)
        if not obj:
            raise ObjectNotFoundError(object_id)
        return obj

    def get_cluster_workers(self) -> list[WorkerInfo]:
        """Retrieve list of all registered workers with their statuses and disk usage."""
        return self.registry.list_workers()
