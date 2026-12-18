"""Shared FastAPI dependencies for auth, roles, and the control-plane coordinator."""
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.orm import Session

from app.db.models import User
from app.cluster.consensus import ControlPlaneCoordinator
from app.db.session import get_db
from app.services.auth_service import AuthService
from shared.constants import ROLE_ADMIN
from shared.exceptions import AuthenticationError, PermissionDeniedError

_bearer = HTTPBearer(auto_error=False)


def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
    db: Session = Depends(get_db),
) -> User:
    """Validate Bearer token and return the authenticated User."""
    if not credentials or credentials.scheme.lower() != "bearer" or not credentials.credentials:
        raise AuthenticationError("Authentication required")
    return AuthService(db).get_user_from_token(credentials.credentials)


def require_admin(current_user: User = Depends(get_current_user)) -> User:
    """Ensure the authenticated user has the admin role."""
    if current_user.role != ROLE_ADMIN:
        raise PermissionDeniedError("Admin privileges required")
    return current_user


def get_control_plane(request: Request) -> ControlPlaneCoordinator:
    """Return the app-scoped Raft coordinator used to fence controller writes."""
    return request.app.state.control_plane
