"""Python client for the CloudWeave controller REST API."""
import json
import mimetypes
import urllib.parse
from pathlib import Path
from typing import Any
import httpx


class CloudWeaveClient:
    def __init__(
        self,
        base_url: str = "http://localhost:8000",
        timeout: float = 60.0,
        token: str | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._owns_http = http_client is None
        self._http = http_client or httpx.Client(base_url=self.base_url, timeout=timeout)
        self.token: str | None = None
        if token:
            self.set_token(token)

    def set_token(self, token: str | None) -> None:
        """Attach or clear the Bearer authentication token."""
        self.token = token
        if token:
            self._http.headers["Authorization"] = f"Bearer {token}"
        else:
            self._http.headers.pop("Authorization", None)

    def clear_token(self) -> None:
        """Remove any configured Bearer token."""
        self.set_token(None)

    def register(self, username: str, password: str) -> dict:
        resp = self._http.post(
            "/api/v1/auth/register",
            json={"username": username, "password": password},
        )
        resp.raise_for_status()
        return resp.json()

    def login(self, username: str, password: str) -> dict:
        resp = self._http.post(
            "/api/v1/auth/login",
            json={"username": username, "password": password},
        )
        resp.raise_for_status()
        data = resp.json()
        self.set_token(data["access_token"])
        return data

    def me(self) -> dict:
        resp = self._http.get("/api/v1/auth/me")
        resp.raise_for_status()
        return resp.json()

    def list_users(self) -> list[dict]:
        resp = self._http.get("/api/v1/admin/users")
        resp.raise_for_status()
        return resp.json()

    def create_user(self, username: str, password: str, role: str = "user") -> dict:
        resp = self._http.post(
            "/api/v1/admin/users",
            json={"username": username, "password": password, "role": role},
        )
        resp.raise_for_status()
        return resp.json()

    def upload(
        self,
        path: Path | str,
        metadata: dict[str, Any] | None = None,
        *,
        duplicate_action: str | None = None,
        name_conflict_action: str | None = None,
    ) -> dict:
        path = Path(path)
        if not path.is_file():
            raise FileNotFoundError(f"File not found: {path}")

        data = {}
        if metadata:
            data["metadata"] = json.dumps(metadata)
        if duplicate_action:
            data["duplicate_action"] = duplicate_action
        if name_conflict_action:
            data["name_conflict_action"] = name_conflict_action

        content_type, _ = mimetypes.guess_type(path.name)
        if not content_type:
            content_type = "application/octet-stream"

        with open(path, "rb") as f:
            files = {"file": (path.name, f, content_type)}
            resp = self._http.post("/api/v1/objects", files=files, data=data)
            resp.raise_for_status()
            result = resp.json()
            if resp.headers.get("X-Upload-Skipped"):
                result["_upload_skipped"] = True
            return result

    def download(self, object_id: str, destination: Path | str | None = None) -> bytes:
        resp = self._http.get(f"/api/v1/objects/{object_id}")
        resp.raise_for_status()
        content = resp.content
        if destination:
            dest_path = Path(destination)
            if dest_path.is_dir():
                filename = "downloaded_file"
                cd = resp.headers.get("content-disposition", "")
                if "filename*=" in cd:
                    part = cd.split("filename*=", 1)[1].split(";")[0].strip().strip('"')
                    if "''" in part:
                        encoding, encoded = part.split("''", 1)
                        try:
                            filename = urllib.parse.unquote(encoded, encoding=encoding or "utf-8")
                        except Exception:
                            filename = urllib.parse.unquote(encoded)
                    else:
                        filename = urllib.parse.unquote(part)
                elif 'filename="' in cd:
                    filename = cd.split('filename="')[1].split('"')[0]
                dest_path = dest_path / filename
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            dest_path.write_bytes(content)
        return content

    def list_objects(self, offset: int = 0, limit: int = 100, mine: bool = False) -> dict:
        params: dict[str, Any] = {"offset": offset, "limit": limit}
        if mine:
            params["mine"] = "true"
        resp = self._http.get("/api/v1/objects", params=params)
        resp.raise_for_status()
        return resp.json()

    def metadata(self, object_id: str) -> dict:
        resp = self._http.get(f"/api/v1/objects/{object_id}/metadata")
        resp.raise_for_status()
        return resp.json()

    def patch_metadata(self, object_id: str, custom_metadata: dict[str, Any]) -> dict:
        resp = self._http.patch(
            f"/api/v1/objects/{object_id}/metadata",
            json={"custom_metadata": custom_metadata},
        )
        resp.raise_for_status()
        return resp.json()

    def delete(self, object_id: str) -> bool:
        resp = self._http.delete(f"/api/v1/objects/{object_id}")
        if resp.status_code == 204:
            return True
        resp.raise_for_status()
        return True

    def cluster_status(self) -> dict:
        resp = self._http.get("/api/v1/cluster")
        if resp.status_code == 404:
            resp = self._http.get("/metadata/cluster")
        resp.raise_for_status()
        return resp.json()

    def close(self) -> None:
        if self._owns_http:
            self._http.close()
