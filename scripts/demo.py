"""Run a small authenticated upload, metadata, replication, and download demo."""
from __future__ import annotations

import argparse
import getpass
import hashlib
import os
import sys
import tempfile
from pathlib import Path

import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from client.client import CloudWeaveClient


def run_demo(client: CloudWeaveClient) -> None:
    """Exercise common object operations and always delete the temporary object."""
    object_id: str | None = None
    try:
        cluster = client.cluster_status()
        chunk_size = int(cluster["chunk_size_bytes"])
        replication_factor = int(cluster["replication_factor"])
        payload = b"CloudWeave demo payload\n" * (
            (chunk_size + 1) // len(b"CloudWeave demo payload\n") + 1
        )

        with tempfile.TemporaryDirectory(prefix="cloudweave-demo-") as temp_dir:
            source = Path(temp_dir) / "demo-payload.bin"
            destination = Path(temp_dir) / "downloaded-payload.bin"
            source.write_bytes(payload)

            uploaded = client.upload(source, metadata={"purpose": "demo"})
            object_id = uploaded["id"]
            print(f"Uploaded object: {object_id} ({uploaded['chunk_count']} chunks)")

            metadata = client.metadata(object_id)
            if metadata["chunk_count"] < 2:
                raise RuntimeError("The uploaded demo object was not split into multiple chunks")
            for chunk in metadata["chunks"]:
                stored_workers = {
                    replica["worker_id"]
                    for replica in chunk["replicas"]
                    if replica["status"] == "stored"
                }
                if len(stored_workers) < replication_factor:
                    raise RuntimeError(
                        f"Chunk {chunk['id']} has fewer than {replication_factor} stored replicas"
                    )

            updated = client.patch_metadata(object_id, {"demo_status": "verified"})
            if updated["custom_metadata"].get("demo_status") != "verified":
                raise RuntimeError("The demo metadata patch was not returned by the API")
            client.download(object_id, destination)
            downloaded = destination.read_bytes()
            if hashlib.sha256(downloaded).digest() != hashlib.sha256(payload).digest():
                raise RuntimeError("Downloaded bytes do not match the uploaded file")

            print(f"Verified chunk replication factor: {replication_factor}")
            print(f"Verified download SHA-256: {hashlib.sha256(downloaded).hexdigest()}")
    finally:
        if object_id is not None:
            client.delete(object_id)
            print(f"Deleted demo object: {object_id}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the CloudWeave API demo")
    parser.add_argument(
        "--url",
        default=os.environ.get("CLOUDWEAVE_URL", "http://localhost:8000"),
        help="Controller URL",
    )
    parser.add_argument(
        "--username",
        default=os.environ.get("CLOUDWEAVE_USERNAME", "admin"),
        help="CloudWeave account username",
    )
    args = parser.parse_args(argv)
    password = getpass.getpass("CloudWeave password: ")

    client = CloudWeaveClient(args.url)
    try:
        client.login(args.username, password)
        run_demo(client)
        return 0
    except (httpx.HTTPError, OSError, RuntimeError) as exc:
        parser.exit(1, f"Demo failed: {exc}\n")
    finally:
        client.close()


if __name__ == "__main__":
    raise SystemExit(main())
