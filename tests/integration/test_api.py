"""
End-to-End API Integration Tests.
Executes full authenticated client-controller workflow against the FastAPI app
using an isolated SQLite metadata store and in-memory worker storage.
"""
from client.client import CloudWeaveClient


def test_cluster_status(api_env):
    """Verify authenticated cluster query returns seeded workers and replication config."""
    test_client, _, _ = api_env
    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    client.login("admin", "admin123")

    status = client.cluster_status()
    assert len(status["workers"]) == 4
    assert status["replication_factor"] == 2


def test_upload_download_metadata_delete_roundtrip(api_env, tmp_path):
    """Test full object lifecycle: upload, download, metadata patch, and delete."""
    test_client, _, _ = api_env
    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    client.login("admin", "admin123")

    src = tmp_path / "roundtrip.bin"
    payload = b"Hello, CloudWeave Distributed Object Store!\x00\xff\xfe"
    src.write_bytes(payload)

    uploaded = client.upload(src, metadata={"test_key": "test_val"})
    object_id = uploaded["id"]
    assert uploaded["size_bytes"] == len(payload)
    assert uploaded["status"] == "available"
    assert uploaded["owner_username"] == "admin"

    dest = tmp_path / "downloaded.bin"
    downloaded = client.download(object_id, destination=dest)
    assert downloaded == payload
    assert dest.read_bytes() == payload

    meta = client.metadata(object_id)
    assert meta["custom_metadata"]["test_key"] == "test_val"
    assert len(meta["chunks"]) == 1
    assert len(meta["chunks"][0]["replicas"]) == 2

    patched = client.patch_metadata(object_id, {"test_key": "updated_val", "new_key": "123"})
    assert patched["custom_metadata"] == {"test_key": "updated_val", "new_key": "123"}

    assert client.delete(object_id) is True
    resp = test_client.get(f"/api/v1/objects/{object_id}", headers=client._http.headers)
    assert resp.status_code == 404
