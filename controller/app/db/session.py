"""
Database Engine and Session Management.

Sets up the SQLAlchemy connection pool, session factory, request-scoped DB dependency,
and database table initialization / lightweight schema upgrades.
"""
from collections.abc import Iterator

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import get_settings
from app.db.base import Base

# Engine with connection health checking enabled (pool_pre_ping=True)
engine = create_engine(get_settings().database_url, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def get_db() -> Iterator[Session]:
    """
    Provide a request-scoped database session for FastAPI dependencies.

    Opens a new session per request and ensures it is safely closed upon completion.
    """
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def _ensure_objects_owner_column(target_engine: Engine) -> None:
    """Add owner_id column to an existing objects table when upgrading an existing DB."""
    inspector = inspect(target_engine)
    if "objects" not in inspector.get_table_names():
        return
    cols = {col["name"] for col in inspector.get_columns("objects")}
    if "owner_id" in cols:
        return

    with target_engine.begin() as conn:
        if target_engine.dialect.name == "postgresql":
            conn.execute(
                text(
                    "ALTER TABLE objects ADD COLUMN IF NOT EXISTS owner_id VARCHAR(36) "
                    "REFERENCES users(id) ON DELETE SET NULL"
                )
            )
            conn.execute(text("CREATE INDEX IF NOT EXISTS ix_objects_owner_id ON objects (owner_id)"))
        else:
            conn.execute(text("ALTER TABLE objects ADD COLUMN owner_id VARCHAR(36)"))


def init_db(target_engine: Engine | None = None, session_factory: sessionmaker | None = None) -> None:
    """
    Initialize database schema, apply safe additive migrations, and ensure default admin exists.
    """
    from app.db import models  # noqa: F401 (registers models on Base.metadata)
    from app.services.auth_service import AuthService

    db_engine = target_engine or engine
    Base.metadata.create_all(bind=db_engine)
    _ensure_objects_owner_column(db_engine)

    factory = session_factory or SessionLocal
    with factory() as db:
        if db.query(models.ControlPlaneCursor).filter_by(id=1).first() is None:
            db.add(models.ControlPlaneCursor(id=1, current_term=0, last_applied_index=0))
            db.commit()
        AuthService(db).ensure_default_admin()
