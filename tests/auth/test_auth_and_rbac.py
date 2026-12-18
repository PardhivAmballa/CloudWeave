"""Tests for authentication, user registration, object ownership isolation, and admin RBAC."""
from client.client import CloudWeaveClient


def test_unauthenticated_requests_rejected_with_401(api_env):
    test_client, _, _ = api_env
    for method, path in (
        ("GET", "/api/v1/auth/me"),
        ("GET", "/api/v1/objects"),
        ("GET", "/api/v1/cluster"),
        ("GET", "/api/v1/admin/users"),
    ):
        resp = test_client.request(method, path)
        assert resp.status_code == 401


def test_default_admin_login_and_invalid_credentials(api_env):
    test_client, _, _ = api_env
    bad = test_client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": "wrong-password"},
    )
    assert bad.status_code == 401

    ok = test_client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": "admin123"},
    )
    assert ok.status_code == 200
    body = ok.json()
    assert body["token_type"] == "bearer"
    assert body["user"]["username"] == "admin"
    assert body["user"]["role"] == "admin"


def test_register_standard_user_and_duplicate_conflict(api_env):
    test_client, _, _ = api_env
    created = test_client.post(
        "/api/v1/auth/register",
        json={"username": "alice", "password": "secret123"},
    )
    assert created.status_code == 201
    assert created.json()["role"] == "user"

    dup = test_client.post(
        "/api/v1/auth/register",
        json={"username": "alice", "password": "secret123"},
    )
    assert dup.status_code == 409


def test_user_object_isolation_and_403_enforcement(api_env, tmp_path):
    test_client, _, _ = api_env
    alice = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    alice.register("alice", "alice123")
    alice.login("alice", "alice123")

    sample = tmp_path / "alice_note.txt"
    sample.write_text("alice private content", encoding="utf-8")
    obj = alice.upload(sample, metadata={"owner": "alice"})
    oid = obj["id"]

    # Bob registers and logs in using a separate client header set
    bob_headers = {}
    test_client.post("/api/v1/auth/register", json={"username": "bob", "password": "bob123"})
    bob_token = test_client.post(
        "/api/v1/auth/login",
        json={"username": "bob", "password": "bob123"},
    ).json()["access_token"]
    bob_headers["Authorization"] = f"Bearer {bob_token}"

    # Bob sees zero files in his listing
    bob_list = test_client.get("/api/v1/objects", headers=bob_headers)
    assert bob_list.status_code == 200
    assert bob_list.json()["total"] == 0

    # Bob cannot view, download, patch, or delete Alice's object
    assert test_client.get(f"/api/v1/objects/{oid}/metadata", headers=bob_headers).status_code == 403
    assert test_client.get(f"/api/v1/objects/{oid}", headers=bob_headers).status_code == 403
    assert test_client.patch(
        f"/api/v1/objects/{oid}/metadata",
        json={"custom_metadata": {"tamper": True}},
        headers=bob_headers,
    ).status_code == 403
    assert test_client.delete(f"/api/v1/objects/{oid}", headers=bob_headers).status_code == 403

    # Standard user cannot access admin endpoints
    assert test_client.get("/api/v1/admin/users", headers=bob_headers).status_code == 403


def test_admin_privileges_access_all_objects_and_manage_users(api_env, tmp_path):
    test_client, _, _ = api_env

    # Standard user uploads a file
    user_client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    user_client.register("charlie", "charlie123")
    user_client.login("charlie", "charlie123")
    fpath = tmp_path / "charlie.txt"
    fpath.write_bytes(b"charlie bytes")
    obj = user_client.upload(fpath)
    oid = obj["id"]

    # Admin logs in and exercises admin privileges
    admin_client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    admin_client.login("admin", "admin123")

    listed = admin_client.list_objects()
    assert any(item["id"] == oid and item["owner_username"] == "charlie" for item in listed["items"])
    assert admin_client.list_objects(mine=True)["total"] == 0

    # Admin can create new user/admin accounts and list users
    new_admin = admin_client.create_user("ops_admin", "ops1234", role="admin")
    assert new_admin["role"] == "admin"
    users = admin_client.list_users()
    assert {u["username"] for u in users} >= {"admin", "charlie", "ops_admin"}

    # Admin can download and delete user objects
    assert admin_client.download(oid) == b"charlie bytes"
    assert admin_client.delete(oid) is True
