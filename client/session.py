"""Local CLI session persistence helper."""
import json
import os
from pathlib import Path
from typing import Any


def get_session_path(path: Path | None = None) -> Path:
    """Resolve the session file path."""
    if path is not None:
        return path
    env_path = os.environ.get("CLOUDWEAVE_SESSION_FILE")
    if env_path:
        return Path(env_path)
    return Path.home() / ".cloudweave" / "session.json"


def load_session(path: Path | None = None) -> dict[str, Any] | None:
    """Load saved login session data if present and valid JSON."""
    session_file = get_session_path(path)
    if not session_file.is_file():
        return None
    try:
        data = json.loads(session_file.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, json.JSONDecodeError):
        return None


def save_session(data: dict[str, Any], path: Path | None = None) -> Path:
    """Persist login session data locally."""
    session_file = get_session_path(path)
    session_file.parent.mkdir(parents=True, exist_ok=True)
    session_file.write_text(json.dumps(data, indent=2), encoding="utf-8")
    try:
        os.chmod(session_file, 0o600)
    except OSError:
        pass
    return session_file


def clear_session(path: Path | None = None) -> bool:
    """Delete the saved session file if it exists."""
    session_file = get_session_path(path)
    if session_file.exists():
        session_file.unlink()
        return True
    return False
