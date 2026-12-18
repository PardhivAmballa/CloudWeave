"""Tests for the safe end-to-end demo runner."""
import hashlib
from pathlib import Path

import pytest

from scripts.demo import run_demo


class FakeClient:
    def __init__(self, corrupt_download: bool = False):
        self.payload = b""
        self.custom_metadata = {"purpose": "demo"}
        self.deleted: list[str] = []
        self.corrupt_download = corrupt_download

    def cluster_status(self) -> dict:
        return {"chunk_size_bytes": 64, "replication_factor": 2}

    def upload(self, path: Path, metadata: dict) -> dict:
        self.payload = path.read_bytes()
        assert metadata == self.custom_metadata
        return {"id": "demo-object", "chunk_count": 2}

    def metadata(self, object_id: str) -> dict:
        assert object_id == "demo-object"
        return {
            "chunk_count": 2,
            "chunks": [
                {
                    "id": f"chunk-{index}",
                    "replicas": [
                        {"worker_id": "worker1", "status": "stored"},
                        {"worker_id": "worker2", "status": "stored"},
                    ],
                }
                for index in range(2)
            ],
        }

    def patch_metadata(self, object_id: str, custom_metadata: dict) -> dict:
        assert object_id == "demo-object"
        self.custom_metadata.update(custom_metadata)
        return {"custom_metadata": self.custom_metadata}

    def download(self, object_id: str, destination: Path) -> bytes:
        assert object_id == "demo-object"
        downloaded = b"corrupted" if self.corrupt_download else self.payload
        destination.write_bytes(downloaded)
        return downloaded

    def delete(self, object_id: str) -> bool:
        self.deleted.append(object_id)
        return True


def test_demo_verifies_upload_metadata_replication_and_download(capsys):
    client = FakeClient()

    run_demo(client)

    output = capsys.readouterr().out
    assert "Verified chunk replication factor: 2" in output
    assert hashlib.sha256(client.payload).hexdigest() in output
    assert client.custom_metadata["demo_status"] == "verified"
    assert client.deleted == ["demo-object"]


def test_demo_cleans_up_object_when_download_verification_fails():
    client = FakeClient(corrupt_download=True)

    with pytest.raises(RuntimeError, match="Downloaded bytes do not match"):
        run_demo(client)

    assert client.deleted == ["demo-object"]
