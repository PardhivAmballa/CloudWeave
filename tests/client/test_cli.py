"""Tests for CloudWeave CLI subcommands, session persistence, and interactive menu."""
import json

from client import cli
from client.client import CloudWeaveClient


def test_cli_subcommands_auth_and_object_lifecycle(api_env, tmp_path, monkeypatch, capsys):
    test_client, _, _ = api_env
    session_file = tmp_path / "session.json"
    monkeypatch.setenv("CLOUDWEAVE_SESSION_FILE", str(session_file))

    def _client():
        return CloudWeaveClient(base_url="http://testserver", http_client=test_client)

    assert cli.main(["--url", "http://testserver", "register", "-u", "cliuser", "-p", "pass123"], client=_client()) == 0
    capsys.readouterr()

    assert cli.main(["--url", "http://testserver", "login", "-u", "cliuser", "-p", "pass123"], client=_client()) == 0
    assert session_file.exists()
    capsys.readouterr()

    assert cli.main(["--url", "http://testserver", "whoami"], client=_client()) == 0
    who = json.loads(capsys.readouterr().out)
    assert who["username"] == "cliuser"
    assert who["role"] == "user"

    src = tmp_path / "hello.txt"
    src.write_text("cli upload payload", encoding="utf-8")
    assert cli.main(["--url", "http://testserver", "upload", str(src), "--metadata", '{"env":"dev"}'], client=_client()) == 0
    uploaded = json.loads(capsys.readouterr().out)
    oid = uploaded["id"]

    assert cli.main(["--url", "http://testserver", "list"], client=_client()) == 0
    listed = json.loads(capsys.readouterr().out)
    assert listed["total"] == 1

    assert cli.main(["--url", "http://testserver", "view", oid], client=_client()) == 0
    assert "cliuser" in capsys.readouterr().out

    assert cli.main(["--url", "http://testserver", "patch-metadata", oid, '{"env":"prod"}'], client=_client()) == 0
    patched = json.loads(capsys.readouterr().out)
    assert patched["custom_metadata"]["env"] == "prod"

    dest = tmp_path / "out.txt"
    assert cli.main(["--url", "http://testserver", "download", oid, str(dest)], client=_client()) == 0
    assert dest.read_text(encoding="utf-8") == "cli upload payload"
    capsys.readouterr()

    assert cli.main(["--url", "http://testserver", "cluster"], client=_client()) == 0
    assert len(json.loads(capsys.readouterr().out)["workers"]) == 4

    assert cli.main(["--url", "http://testserver", "delete", oid], client=_client()) == 0
    capsys.readouterr()

    assert cli.main(["--url", "http://testserver", "logout"], client=_client()) == 0
    assert not session_file.exists()


def test_cli_upload_prompts_to_skip_duplicate_content(api_env, tmp_path, monkeypatch, capsys):
    test_client, _, _ = api_env
    source = tmp_path / "duplicate.txt"
    source.write_text("same bytes", encoding="utf-8")
    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    client.login("admin", "admin123")
    client.upload(source)

    monkeypatch.setattr("builtins.input", lambda _prompt="": "s")
    assert cli.main(
        ["--url", "http://testserver", "upload", str(source)],
        client=client,
    ) == 0

    assert "Upload skipped." in capsys.readouterr().out
    assert client.list_objects()["total"] == 1


def test_cli_upload_prompts_for_indexed_filename(api_env, tmp_path, monkeypatch, capsys):
    test_client, _, _ = api_env
    original = tmp_path / "same.txt"
    incoming_dir = tmp_path / "incoming"
    incoming_dir.mkdir()
    incoming = incoming_dir / "same.txt"
    original.write_text("old", encoding="utf-8")
    incoming.write_text("new", encoding="utf-8")
    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    client.login("admin", "admin123")
    client.upload(original)

    monkeypatch.setattr("builtins.input", lambda _prompt="": "n")
    assert cli.main(
        ["--url", "http://testserver", "upload", str(incoming)],
        client=client,
    ) == 0

    output = capsys.readouterr().out
    result = json.loads(output[output.index("{"):])
    assert result["name"] == "same (1).txt"


def test_cli_interactive_user_flow(api_env, tmp_path, monkeypatch, capsys):
    test_client, _, _ = api_env
    monkeypatch.setenv("CLOUDWEAVE_SESSION_FILE", str(tmp_path / "session.json"))

    sample = tmp_path / "menu_upload.txt"
    sample.write_text("interactive file data", encoding="utf-8")

    # Register user, login, upload, list, view #1, logout, exit
    inputs = iter([
        "2", "menuuser",               # Register -> username
        "1", "menuuser",               # Login -> username
        "2", str(sample), "",          # Upload -> path, no metadata
        "1",                           # View My Files
        "3", "1",                      # View File Details -> pick row #1
        "l",                           # Logout
        "0",                           # Exit
    ])
    passwords = iter(["pass1234", "pass1234", "pass1234"])
    monkeypatch.setattr("builtins.input", lambda _prompt="": next(inputs))
    monkeypatch.setattr("getpass.getpass", lambda _prompt="": next(passwords))

    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    rc = cli.main(["--url", "http://testserver", "interactive"], client=client)
    out = capsys.readouterr().out

    assert rc == 0
    assert "User: menuuser [USER]" in out
    assert "Admin Privileges" not in out
    assert "menu_upload.txt" in out


def test_cli_interactive_admin_flow(api_env, tmp_path, monkeypatch, capsys):
    test_client, _, _ = api_env
    monkeypatch.setenv("CLOUDWEAVE_SESSION_FILE", str(tmp_path / "session.json"))

    # Login as admin, open Admin User Management, create user, list users, back, exit
    inputs = iter([
        "1", "admin",                  # Login -> username
        "8",                           # Admin: Manage Users
        "2", "managed_user", "user",   # Create user -> username, role
        "1",                           # List all users
        "0",                           # Back to main menu
        "0",                           # Exit
    ])
    passwords = iter(["admin123", "secret123"])
    monkeypatch.setattr("builtins.input", lambda _prompt="": next(inputs))
    monkeypatch.setattr("getpass.getpass", lambda _prompt="": next(passwords))

    client = CloudWeaveClient(base_url="http://testserver", http_client=test_client)
    rc = cli.main(["--url", "http://testserver", "interactive"], client=client)
    out = capsys.readouterr().out

    assert rc == 0
    assert "User: admin [ADMIN]" in out
    assert "Admin Privileges" in out
    assert "managed_user" in out
