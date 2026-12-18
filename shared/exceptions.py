"""Domain exceptions shared by all CloudWeave components."""


class CloudWeaveError(Exception):
    """Base class for all CloudWeave errors."""


class ObjectNotFoundError(CloudWeaveError):
    """The requested object does not exist."""

    def __init__(self, object_id: str | None = None) -> None:
        self.object_id = object_id
        if object_id:
            msg = object_id if object_id.startswith("Object ") else f"Object {object_id} not found"
        else:
            msg = "Object not found"
        super().__init__(msg)


class ChunkNotFoundError(CloudWeaveError):
    """The requested chunk does not exist on the worker / in metadata."""


class WorkerNotFoundError(CloudWeaveError):
    """The referenced worker is not registered."""


class WorkerUnavailableError(CloudWeaveError):
    """A worker could not be reached."""


class NoHealthyWorkersError(CloudWeaveError):
    """Not enough healthy workers to satisfy the replication factor."""


class ChecksumMismatchError(CloudWeaveError):
    """Chunk or object data does not match its recorded checksum."""


class ConflictError(CloudWeaveError):
    """The request conflicts with current state."""


class UploadConflictError(ConflictError):
    """An upload duplicates existing content or collides with an existing filename."""

    def __init__(
        self,
        conflict_type: str,
        existing_object_id: str,
        existing_name: str,
    ) -> None:
        self.conflict_type = conflict_type
        self.existing_object_id = existing_object_id
        self.existing_name = existing_name
        super().__init__(
            f"Upload {conflict_type.replace('_', ' ')}: "
            f"'{existing_name}' already exists as object {existing_object_id}"
        )


class InvalidRequestError(CloudWeaveError):
    """The request is invalid or malformed."""


class ObjectIntegrityError(CloudWeaveError):
    """Reconstructed object fails size or checksum validation."""


class ControlPlaneUnavailableError(CloudWeaveError):
    """The Raft majority is unavailable or a committed entry cannot be applied."""


class ControlPlaneFencedError(CloudWeaveError):
    """A control-plane operation carries a stale Raft term."""


class AuthenticationError(CloudWeaveError):
    """Authentication failed or credentials/token are invalid."""


class PermissionDeniedError(CloudWeaveError):
    """Authenticated user lacks permission for the requested resource."""
