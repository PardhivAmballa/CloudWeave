"""Data access repository for CloudWeave user accounts."""
import uuid
from sqlalchemy.orm import Session

from app.db.models import User
from shared.constants import ROLE_USER


class UserRepository:
    """Database operations for user accounts."""

    def __init__(self, db: Session) -> None:
        self.db = db

    def get_by_id(self, user_id: str) -> User | None:
        return self.db.query(User).filter(User.id == user_id).first()

    def get_by_username(self, username: str) -> User | None:
        return self.db.query(User).filter(User.username == username).first()

    def list_all(self) -> list[User]:
        return self.db.query(User).order_by(User.created_at.asc(), User.username.asc()).all()

    def create(
        self,
        username: str,
        password_hash: str,
        role: str = ROLE_USER,
        is_active: bool = True,
    ) -> User:
        user = User(
            id=str(uuid.uuid4()),
            username=username,
            password_hash=password_hash,
            role=role,
            is_active=is_active,
        )
        self.db.add(user)
        self.db.commit()
        self.db.refresh(user)
        return user
