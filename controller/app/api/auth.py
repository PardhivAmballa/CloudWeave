"""Authentication and admin user management endpoints."""
from fastapi import APIRouter, Depends
from sqlalchemy.orm import Session

from app.api.deps import get_current_user, require_admin
from app.db.models import User
from app.db.session import get_db
from app.schemas.auth import (
    LoginRequest,
    RegisterRequest,
    TokenOut,
    UserCreateRequest,
    UserOut,
)
from app.services.auth_service import AuthService

router = APIRouter(tags=["auth"])


@router.post("/api/v1/auth/register", response_model=UserOut, status_code=201)
def register(body: RegisterRequest, db: Session = Depends(get_db)):
    """Register a new standard user account."""
    return AuthService(db).register_user(body.username, body.password)


@router.post("/api/v1/auth/login", response_model=TokenOut)
def login(body: LoginRequest, db: Session = Depends(get_db)):
    """Authenticate with username and password to receive a Bearer token."""
    user, token, expires_in = AuthService(db).login(body.username, body.password)
    return TokenOut(access_token=token, expires_in=expires_in, user=UserOut.model_validate(user))


@router.get("/api/v1/auth/me", response_model=UserOut)
def me(current_user: User = Depends(get_current_user)):
    """Return the profile of the currently authenticated user."""
    return current_user


@router.get("/api/v1/admin/users", response_model=list[UserOut])
def list_users(
    _: User = Depends(require_admin),
    db: Session = Depends(get_db),
):
    """List all registered user accounts (admin only)."""
    return AuthService(db).list_users()


@router.post("/api/v1/admin/users", response_model=UserOut, status_code=201)
def create_user(
    body: UserCreateRequest,
    _: User = Depends(require_admin),
    db: Session = Depends(get_db),
):
    """Create a user or admin account (admin only)."""
    return AuthService(db).create_user(body.username, body.password, role=body.role)
