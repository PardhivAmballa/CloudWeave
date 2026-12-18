"""Tests for API compliance: JSON error responses, pagination, MIME detection, Unicode headers."""
from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from app.core.exceptions import install_exception_handlers
from client.client import CloudWeaveClient


def _auth_headers(test_client: TestClient) -> dict[str, str]:
    resp = test_client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": "admin123"},
    )
    assert resp.status_code == 200
    token = resp.json()["access_token"]
    return {"Authorization": f"Bearer {token}"}


def test_unhandled_internal_error_returns_json():
    """Unexpected 500 error returns structured JSON."""
    test_app = FastAPI()
    install_exception_handlers(test_app)

    @test_app.get("/trigger-500")
    def trigger_500():
        raise RuntimeError("Unexpected simulated internal crash")

    client = TestClient(test_app, raise_server_exceptions=False)
    resp = client.get("/trigger-500")
    assert resp.status_code == 500
    assert resp.headers["content-type"].startswith("application/json")
    assert resp.json() == {"detail": "Internal server error"}


@pytest.mark.parametrize(
    ("query", "expected_detail"),
    [
        ("offset=-1", "offset must be greater than or equal to 0"),
        ("limit=0", "limit must be between 1 and 1000"),
        ("limit=1001", "limit must be between 1 and 1000"),
    ],
)
def test_invalid_pagination_params_return_400_json(api_env, query, expected_detail):
    """Invalid pagination parameters return 400 JSON error."""
    test_client, _, _ = api_env
    headers = _auth_headers(test_client)
    resp = test_client.get(f"/api/v1/objects?{query}", headers=headers)
    assert resp.status_code == 400
    assert resp.headers["content-type"].startswith("application/json")
    assert resp.json() == {"detail": expected_detail}


def test_missing_object_404_message(api_env):
    """Missing object returns 404 with 'Object {id} not found' message."""
    test_client, _, _ = api_env
    headers = _auth_headers(test_client)
    test_id = "nonexistent-test-uuid-9999"
    resp = test_client.get(f"/api/v1/objects/{test_id}", headers=headers)
    assert resp.status_code == 404
    assert resp.headers["content-type"].startswith("application/json")
    assert resp.json() == {"detail": f"Object {test_id} not found"}


def test_mime_type_detection_txt_and_unknown(api_env, tmp_path):
    """Test .txt detection as text/plain and unknown extension fallback to octet-stream."""
    test_client, _, _ = api_env
    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    client.login("admin", "admin123")

    txt_file = tmp_path / "sample_compliance.txt"
    txt_file.write_text("Plain text content", encoding="utf-8")
    txt_id = client.upload(txt_file)["id"]
    try:
        assert client.metadata(txt_id)["content_type"] == "text/plain"
        resp = test_client.get(f"/api/v1/objects/{txt_id}", headers=client._http.headers)
        assert resp.headers["content-type"].startswith("text/plain")
    finally:
        client.delete(txt_id)

    unk_file = tmp_path / "sample_data.custombinaryxyz"
    unk_file.write_bytes(b"\x00\x01\x02\x03\x04")
    unk_id = client.upload(unk_file)["id"]
    try:
        assert client.metadata(unk_id)["content_type"] == "application/octet-stream"
        resp2 = test_client.get(f"/api/v1/objects/{unk_id}", headers=client._http.headers)
        assert resp2.headers["content-type"].startswith("application/octet-stream")
    finally:
        client.delete(unk_id)


def test_ascii_and_unicode_filename_downloads(api_env, tmp_path):
    """Test ASCII and Unicode filename downloads with RFC 6266 Content-Disposition."""
    test_client, _, _ = api_env
    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    client.login("admin", "admin123")

    unicode_name = "rapport_résumé_తెలుగు_你好.txt"
    unicode_file = tmp_path / unicode_name
    unicode_bytes = "Unicode file content: வணக்கம், Здравствуйте, Hello!".encode("utf-8")
    unicode_file.write_bytes(unicode_bytes)
    unicode_id = client.upload(unicode_file)["id"]

    try:
        dest_dir = tmp_path / "downloads"
        dest_dir.mkdir()
        downloaded = client.download(unicode_id, destination=dest_dir)
        assert downloaded == unicode_bytes
        assert (dest_dir / unicode_name).read_bytes() == unicode_bytes

        resp = test_client.get(f"/api/v1/objects/{unicode_id}", headers=client._http.headers)
        assert resp.status_code == 200
        cd = resp.headers["content-disposition"]
        assert 'filename="' in cd
        assert "filename*=UTF-8''" in cd
    finally:
        client.delete(unicode_id)
