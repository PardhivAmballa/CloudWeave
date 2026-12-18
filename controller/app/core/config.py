"""
Controller Configuration Module.

Loads and caches configuration settings from environment variables
using pydantic-settings.
"""
from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict

from shared.constants import CHUNK_SIZE_BYTES, REPLICATION_FACTOR


class Settings(BaseSettings):
    """Configuration parameters for the CloudWeave controller."""
    model_config = SettingsConfigDict(env_file=None, extra="ignore")

    app_name: str = "CloudWeave Controller"
    log_level: str = "INFO"

    # Metadata database (PostgreSQL connection string)
    database_url: str = "postgresql+psycopg2://cloudweave:change-me@localhost:5432/cloudweave"

    # Storage parameters (1 MB chunk size, replication factor of 2)
    chunk_size_bytes: int = CHUNK_SIZE_BYTES
    replication_factor: int = REPLICATION_FACTOR

    # Cluster health & failure detection timeouts (in seconds)
    heartbeat_timeout_seconds: int = 15
    health_check_interval_seconds: int = 5
    worker_request_timeout_seconds: float = 10.0
    # Connecting to a worker should be quick; a slow connect means it is unreachable.
    worker_connect_timeout_seconds: float = 3.0
    # Best-effort removal of an unrecorded copy after a failed/uncertain write.
    worker_cleanup_timeout_seconds: float = 2.0

    # Replication reconciliation (level-triggered restoration of the replication factor)
    replication_reconcile_interval_seconds: float = 20.0
    replication_retry_base_seconds: float = 5.0
    replication_retry_max_seconds: float = 120.0

    # Shared secret header token for internal controller <-> worker communication
    internal_api_token: str = "change-me"

    # Three fixed Raft voters remain separate from storage workers.
    raft_peers: str = (
        "raft1=http://localhost:9001,"
        "raft2=http://localhost:9002,"
        "raft3=http://localhost:9003"
    )
    raft_shared_token: str = "local-raft-demo-token"
    raft_request_timeout_seconds: float = 1.0
    raft_operation_timeout_seconds: float = 10.0

    # Authentication & RBAC settings
    auth_secret_key: str = "change-me-auth-secret-key"
    auth_token_expire_minutes: int = 1440
    default_admin_username: str = "admin"
    default_admin_password: str = "admin123"
    allow_self_registration: bool = True


@lru_cache
def get_settings() -> Settings:
    """
    Get cached singleton instance of controller Settings.
    
    Uses lru_cache to prevent re-reading environment variables on every call.
    """
    return Settings()
