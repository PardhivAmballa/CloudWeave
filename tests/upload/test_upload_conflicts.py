"""Duplicate-content and filename collision behavior for uploads."""
import httpx

from client.client import CloudWeaveClient


def _client(test_client):
    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    client.login("admin", "admin123")
    return client


def test_duplicate_content_requires_choice_and_can_be_skipped(api_env, tmp_path):
    test_client, _, _ = api_env
    client = _client(test_client)
    first = tmp_path / "first.txt"
    second = tmp_path / "copy.txt"
    first.write_bytes(b"identical content")
    second.write_bytes(b"identical content")
    stored = client.upload(first)

    try:
        client.upload(second)
    except httpx.HTTPStatusError as exc:
        assert exc.response.status_code == 409
        assert exc.response.json()["code"] == "duplicate_content"
    else:
        raise AssertionError("Expected duplicate-content conflict")

    skipped = client.upload(second, duplicate_action="skip")
    assert skipped["_upload_skipped"] is True
    assert skipped["id"] == stored["id"]

    retained = client.upload(second, duplicate_action="keep_renamed")
    assert retained["name"] == "copy (1).txt"
    assert client.list_objects()["total"] == 2


def test_filename_collision_can_be_renamed_with_incremented_suffix(api_env, tmp_path):
    test_client, _, _ = api_env
    client = _client(test_client)
    first = tmp_path / "report.txt"
    second_dir = tmp_path / "other"
    second_dir.mkdir()
    second = second_dir / "report.txt"
    first.write_bytes(b"original")
    second.write_bytes(b"different")
    client.upload(first)

    try:
        client.upload(second)
    except httpx.HTTPStatusError as exc:
        assert exc.response.status_code == 409
        assert exc.response.json()["code"] == "filename_conflict"
    else:
        raise AssertionError("Expected filename conflict")

    renamed = client.upload(
        second,
        name_conflict_action="rename",
    )
    assert renamed["name"] == "report (1).txt"
    assert client.list_objects()["total"] == 2


def test_filename_collision_can_atomically_replace_object(api_env, tmp_path):
    test_client, _, _ = api_env
    client = _client(test_client)
    original = tmp_path / "replace.txt"
    replacement_dir = tmp_path / "replacement"
    replacement_dir.mkdir()
    replacement = replacement_dir / "replace.txt"
    original.write_bytes(b"before")
    replacement.write_bytes(b"after")
    stored = client.upload(original)

    replaced = client.upload(
        replacement,
        name_conflict_action="replace",
    )

    assert replaced["id"] == stored["id"]
    assert replaced["name"] == "replace.txt"
    assert client.download(stored["id"]) == b"after"
    assert client.list_objects()["total"] == 1
