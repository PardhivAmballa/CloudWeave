"""Authentication, user management, and RBAC authorization service."""
import logging
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.core.security import create_access_token, decode_access_token, hash_password, verify_password
from app.db.models import StoredObject, User
from app.repositories.user_repository import UserRepository
from shared.constants import ROLE_ADMIN, ROLE_USER, VALID_ROLES
from shared.exceptions import (
    AuthenticationError,
    ConflictError,
    InvalidRequestError,
    PermissionDeniedError,
)

logger = logging.getLogger(__name__)


class AuthService:
    """Handles login, registration, token validation, and object/role authorization."""

    def __init__(self, db: Session) -> None:
        self.db = db
        self.settings = get_settings()
        self.users = UserRepository(db)

    def ensure_default_admin(self) -> User:
        """Create the bootstrap admin account if it does not already exist."""
        username = self.settings.default_admin_username.strip()
        existing = self.users.get_by_username(username)
        if existing:
            return existing
        admin = self.users.create(
            username=username,
            password_hash=hash_password(self.settings.default_admin_password),
            role=ROLE_ADMIN,
            is_active=True,
        )
        logger.info("Seeded default admin user '%s'", username)
        return admin

    def register_user(self, username: str, password: str) -> User:
        """Self-register a standard user account."""
        if not self.settings.allow_self_registration:
            raise PermissionDeniedError("Self-registration is disabled")
        return self._create_user(username=username, password=password, role=ROLE_USER)

    def create_user(self, username: str, password: str, role: str = ROLE_USER) -> User:
        """Create a user with an explicit role (admin operation)."""
        if role not in VALID_ROLES:
            raise InvalidRequestError(f"Invalid role '{role}'. Must be one of: {', '.join(VALID_ROLES)}")
        return self._create_user(username=username, password=password, role=role)

    def _create_user(self, username: str, password: str, role: str) -> User:
        cleaned = username.strip()
        if not cleaned:
            raise InvalidRequestError("Username cannot be blank")
        if self.users.get_by_username(cleaned):
            raise ConflictError(f"Username '{cleaned}' already exists")
        return self.users.create(
            username=cleaned,
            password_hash=hash_password(password),
            role=role,
            is_active=True,
        )

    def login(self, username: str, password: str) -> tuple[User, str, int]:
        """Authenticate credentials and issue an access token."""
        user = self.users.get_by_username(username.strip())
        if not user or not verify_password(password, user.password_hash):
            raise AuthenticationError("Invalid username or password")
        if not user.is_active:
            raise AuthenticationError("User account is inactive")

        token, expires_in = create_access_token(
            user_id=user.id,
            username=user.username,
            role=user.role,
            secret_key=self.settings.auth_secret_key,
            expires_minutes=self.settings.auth_token_expire_minutes,
        )
        return user, token, expires_in

    def get_user_from_token(self, token: str) -> User:
        """Decode token and load the corresponding active user from the database."""
        payload = decode_access_token(token, self.settings.auth_secret_key)
        user = self.users.get_by_id(str(payload["sub"]))
        if not user or not user.is_active:
            raise AuthenticationError("Invalid or inactive user session")
        return user

    def list_users(self) -> list[User]:
        return self.users.list_all()

    @staticmethod
    def ensure_object_access(user: User, obj: StoredObject) -> None:
        """Ensure user owns the object or has admin privileges."""
        if user.role == ROLE_ADMIN:
            return
        if obj.owner_id != user.id:
            raise PermissionDeniedError("You do not have permission to access this object")
