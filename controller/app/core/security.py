"""Password hashing and HMAC-SHA256 bearer token utilities."""
import base64
import hashlib
import hmac
import json
import secrets
import time
from typing import Any

from shared.exceptions import AuthenticationError

_PBKDF2_ITERATIONS = 100_000


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(data: str) -> bytes:
    padding = "=" * (-len(data) % 4)
    return base64.urlsafe_b64decode(data + padding)


def hash_password(password: str) -> str:
    """Hash a plaintext password using salted PBKDF2-HMAC-SHA256."""
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, _PBKDF2_ITERATIONS)
    return f"pbkdf2_sha256${_PBKDF2_ITERATIONS}${_b64url_encode(salt)}${_b64url_encode(digest)}"


def verify_password(password: str, stored_hash: str) -> bool:
    """Verify a plaintext password against a stored PBKDF2-HMAC-SHA256 hash."""
    try:
        scheme, iter_str, salt_b64, digest_b64 = stored_hash.split("$", 3)
        if scheme != "pbkdf2_sha256":
            return False
        iterations = int(iter_str)
        salt = _b64url_decode(salt_b64)
        expected = _b64url_decode(digest_b64)
    except (ValueError, TypeError):
        return False

    actual = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)
    return hmac.compare_digest(actual, expected)


def create_access_token(
    user_id: str,
    username: str,
    role: str,
    secret_key: str,
    expires_minutes: int = 1440,
) -> tuple[str, int]:
    """Create an HS256 signed JWT access token and return (token, expires_in_seconds)."""
    now = int(time.time())
    expires_in = max(60, expires_minutes * 60)
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "sub": user_id,
        "username": username,
        "role": role,
        "iat": now,
        "exp": now + expires_in,
    }
    signing_input = (
        f"{_b64url_encode(json.dumps(header, separators=(',', ':')).encode('utf-8'))}."
        f"{_b64url_encode(json.dumps(payload, separators=(',', ':')).encode('utf-8'))}"
    )
    signature = hmac.new(
        secret_key.encode("utf-8"),
        signing_input.encode("ascii"),
        hashlib.sha256,
    ).digest()
    return f"{signing_input}.{_b64url_encode(signature)}", expires_in


def decode_access_token(token: str, secret_key: str) -> dict[str, Any]:
    """Validate an HS256 JWT token and return its decoded payload."""
    try:
        header_b64, payload_b64, sig_b64 = token.split(".", 2)
    except ValueError as exc:
        raise AuthenticationError("Invalid authentication token") from exc

    signing_input = f"{header_b64}.{payload_b64}"
    expected_sig = hmac.new(
        secret_key.encode("utf-8"),
        signing_input.encode("ascii"),
        hashlib.sha256,
    ).digest()
    try:
        provided_sig = _b64url_decode(sig_b64)
    except Exception as exc:
        raise AuthenticationError("Invalid authentication token") from exc

    if not hmac.compare_digest(expected_sig, provided_sig):
        raise AuthenticationError("Invalid authentication token")

    try:
        payload = json.loads(_b64url_decode(payload_b64).decode("utf-8"))
    except Exception as exc:
        raise AuthenticationError("Malformed authentication token") from exc

    if not isinstance(payload, dict) or "sub" not in payload or "exp" not in payload:
        raise AuthenticationError("Malformed authentication token")

    if int(payload["exp"]) < int(time.time()):
        raise AuthenticationError("Authentication token has expired")

    return payload
