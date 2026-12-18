"""
Command-Line Interface (CLI) for CloudWeave Object Store.

Supports both an interactive login-driven menu dashboard (default when run
without subcommands) and direct scriptable subcommands:
  login, register, logout, whoami, upload, list, view, metadata,
  patch-metadata, download, delete, cluster, users, interactive.

Usage:
  python -m client.cli
  python -m client.cli --help
"""
import argparse
import getpass
import json
import os
from pathlib import Path
import sys
from typing import Any

import httpx

from client.client import CloudWeaveClient
from client.session import clear_session, load_session, save_session


def _format_bytes(num_bytes: int) -> str:
    """Format byte counts in human-readable units."""
    size = float(max(0, num_bytes))
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024.0 or unit == "TB":
            return f"{int(size)} B" if unit == "B" else f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{num_bytes} B"


def _format_http_error(exc: Exception) -> str:
    """Extract clean error detail from HTTP responses when available."""
    if isinstance(exc, httpx.HTTPStatusError):
        try:
            body = exc.response.json()
            detail = body.get("detail") if isinstance(body, dict) else None
            if detail:
                return f"HTTP {exc.response.status_code}: {detail}"
        except Exception:
            pass
        return f"HTTP {exc.response.status_code}: {exc.response.text or exc.response.reason_phrase}"
    return str(exc)


def _print_table(headers: list[str], rows: list[list[str]]) -> None:
    """Render a clean ASCII table to stdout."""
    widths = [len(h) for h in headers]
    for row in rows:
        for idx, cell in enumerate(row):
            widths[idx] = max(widths[idx], len(cell))

    sep = "+-" + "-+-".join("-" * w for w in widths) + "-+"
    header_line = "| " + " | ".join(h.ljust(widths[i]) for i, h in enumerate(headers)) + " |"
    print(sep)
    print(header_line)
    print(sep)
    for row in rows:
        print("| " + " | ".join(cell.ljust(widths[i]) for i, cell in enumerate(row)) + " |")
    print(sep)


def _print_objects_table(items: list[dict[str, Any]], show_owner: bool = False) -> None:
    """Display stored objects in a clean table."""
    if not items:
        print("\n  (No files found.)")
        return

    headers = ["#", "Object ID", "Name", "Size", "Chunks", "Status"]
    if show_owner:
        headers.append("Owner")

    rows: list[list[str]] = []
    for idx, item in enumerate(items, start=1):
        row = [
            str(idx),
            str(item.get("id", "")),
            str(item.get("name", ""))[:32],
            _format_bytes(int(item.get("size_bytes", 0))),
            str(item.get("chunk_count", 0)),
            str(item.get("status", "")),
        ]
        if show_owner:
            row.append(str(item.get("owner_username") or item.get("owner_id") or "-"))
        rows.append(row)

    print()
    _print_table(headers, rows)


def _print_object_details(meta: dict[str, Any]) -> None:
    """Display detailed metadata and chunk/replica layout for an object."""
    print("\n--- File Details ---")
    print(f"  ID          : {meta.get('id')}")
    print(f"  Name        : {meta.get('name')}")
    print(f"  Owner       : {meta.get('owner_username') or meta.get('owner_id') or '-'}")
    print(f"  Type        : {meta.get('content_type') or 'application/octet-stream'}")
    print(f"  Size        : {_format_bytes(int(meta.get('size_bytes', 0)))} ({meta.get('size_bytes', 0)} bytes)")
    print(f"  Checksum    : {meta.get('checksum')}")
    print(f"  Status      : {meta.get('status')}")
    print(f"  Chunks      : {meta.get('chunk_count', 0)}")
    print(f"  Created     : {meta.get('created_at')}")
    print(f"  Updated     : {meta.get('updated_at')}")
    print(f"  Metadata    : {json.dumps(meta.get('custom_metadata') or {})}")

    chunks = meta.get("chunks") or []
    if chunks:
        rows = []
        for ch in chunks:
            reps = ", ".join(
                f"{r.get('worker_id')}({r.get('status')})" for r in (ch.get("replicas") or [])
            )
            rows.append([
                str(ch.get("chunk_index", "")),
                str(ch.get("id", "")),
                _format_bytes(int(ch.get("size_bytes", 0))),
                str(ch.get("checksum", ""))[:16] + "...",
                reps or "-",
            ])
        print("\n  Chunk Replicas:")
        _print_table(["Idx", "Chunk ID", "Size", "SHA-256", "Replicas"], rows)


def _print_cluster_status(status: dict[str, Any]) -> None:
    """Display cluster replication settings and worker table."""
    print("\n--- Cluster Status ---")
    print(f"  Replication Factor : {status.get('replication_factor')}")
    print(f"  Chunk Size         : {_format_bytes(int(status.get('chunk_size_bytes', 0)))}")
    workers = status.get("workers") or []
    if not workers:
        print("  (No workers registered.)")
        return
    rows = [
        [
            str(w.get("worker_id", "")),
            str(w.get("status", "")),
            str(w.get("base_url", "")),
            _format_bytes(int(w.get("used_bytes", 0))),
            str(w.get("last_heartbeat") or "-"),
        ]
        for w in workers
    ]
    print()
    _print_table(["Worker ID", "Status", "URL", "Used", "Last Heartbeat"], rows)


def _save_login_session(client: CloudWeaveClient, login_data: dict[str, Any]) -> dict[str, Any]:
    """Persist token and user profile from login response."""
    session_data = {
        "base_url": client.base_url,
        "access_token": login_data["access_token"],
        "user": login_data["user"],
    }
    save_session(session_data)
    return session_data


def _resolve_object_id(raw: str, cached_items: list[dict[str, Any]]) -> str:
    """Allow selecting an object by 1-based table row number or direct Object ID."""
    choice = raw.strip()
    if choice.isdigit() and cached_items:
        idx = int(choice)
        if 1 <= idx <= len(cached_items):
            return str(cached_items[idx - 1]["id"])
    return choice


def _upload_with_prompts(
    client: CloudWeaveClient,
    path: Path,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Resolve server-reported duplicate and filename conflicts interactively."""
    duplicate_action = None
    name_conflict_action = None
    while True:
        try:
            result = client.upload(
                path,
                metadata=metadata,
                duplicate_action=duplicate_action,
                name_conflict_action=name_conflict_action,
            )
            if result.pop("_upload_skipped", False):
                print(f"Upload skipped; '{result['name']}' already exists.")
                return None
            return result
        except httpx.HTTPStatusError as exc:
            try:
                body = exc.response.json()
            except ValueError:
                raise
            if not isinstance(body, dict):
                raise
            conflict = body.get("code")
            if conflict == "duplicate_content":
                print(
                    f"This content already exists as '{body.get('existing_name')}' "
                    f"(object {body.get('existing_object_id')})."
                )
                while True:
                    choice = input("Skip or keep a renamed copy? [s/k]: ").strip().lower()
                    if choice in ("", "s", "skip"):
                        print("Upload skipped.")
                        return None
                    if choice in ("k", "keep", "rename"):
                        duplicate_action = "keep_renamed"
                        break
                    print("Choose 's' to skip or 'k' to keep a renamed copy.")
                continue
            if conflict == "filename_conflict":
                print(
                    f"A file named '{body.get('existing_name')}' already exists "
                    f"(object {body.get('existing_object_id')})."
                )
                while True:
                    choice = input(
                        "Replace it or save with an indexed name? [r/n]: "
                    ).strip().lower()
                    if choice in ("r", "replace"):
                        name_conflict_action = "replace"
                        break
                    if choice in ("", "n", "rename"):
                        name_conflict_action = "rename"
                        break
                    print("Choose 'r' to replace or 'n' to save with an indexed name.")
                continue
            raise


def _prompt_login(client: CloudWeaveClient) -> dict[str, Any]:
    """Prompt for username and password and authenticate."""
    username = input("Username: ").strip()
    password = getpass.getpass("Password: ")
    data = client.login(username, password)
    _save_login_session(client, data)
    return data["user"]


def _prompt_register(client: CloudWeaveClient) -> dict[str, Any]:
    """Prompt for registration details and create a standard user account."""
    username = input("Choose username (3-64 chars, letters/digits/._-): ").strip()
    password = getpass.getpass("Choose password (min 4 chars): ")
    confirm = getpass.getpass("Confirm password: ")
    if password != confirm:
        raise ValueError("Passwords do not match")
    return client.register(username, password)


def _interactive_admin_users(client: CloudWeaveClient) -> None:
    """Interactive submenu for admin user management."""
    while True:
        print("\n--- Admin: User Management ---")
        print("  1. List All Users")
        print("  2. Create User / Admin Account")
        print("  0. Back to Main Menu")
        choice = input("Select option: ").strip()
        if choice == "0":
            return
        elif choice == "1":
            users = client.list_users()
            rows = [
                [
                    str(u.get("username", "")),
                    str(u.get("role", "")).upper(),
                    "active" if u.get("is_active") else "inactive",
                    str(u.get("id", "")),
                ]
                for u in users
            ]
            print()
            _print_table(["Username", "Role", "Status", "User ID"], rows)
        elif choice == "2":
            username = input("New username: ").strip()
            password = getpass.getpass("Password: ")
            role = input("Role [user/admin] (default: user): ").strip().lower() or "user"
            created = client.create_user(username, password, role=role)
            print(f"Created {created['role']} account '{created['username']}' ({created['id']}).")
        else:
            print("Invalid option.")


def run_interactive(client: CloudWeaveClient) -> int:
    """Run the interactive login and object management shell."""
    current_user: dict[str, Any] | None = None

    # Attempt to resume an existing saved session for this server URL
    saved = load_session()
    if saved and saved.get("base_url") == client.base_url and saved.get("access_token"):
        client.set_token(saved["access_token"])
        try:
            current_user = client.me()
        except Exception:
            client.clear_token()
            clear_session()
            current_user = None

    cached_items: list[dict[str, Any]] = []

    while True:
        # Step 1: Ensure authenticated
        while current_user is None:
            print("\n==========================================")
            print("       CloudWeave Object Store CLI        ")
            print("==========================================")
            print(f"  Server: {client.base_url}")
            print("  1. Login (Username & Password)")
            print("  2. Register New User Account")
            print("  0. Exit")
            auth_choice = input("Select option: ").strip()

            if auth_choice == "0":
                print("Goodbye.")
                return 0
            elif auth_choice == "1":
                try:
                    current_user = _prompt_login(client)
                    print(f"\nLogged in as '{current_user['username']}' ({current_user['role']}).")
                except Exception as exc:
                    print(f"Login failed: {_format_http_error(exc)}", file=sys.stderr)
            elif auth_choice == "2":
                try:
                    created = _prompt_register(client)
                    print(f"Registered user '{created['username']}'. Please login to continue.")
                except Exception as exc:
                    print(f"Registration failed: {_format_http_error(exc)}", file=sys.stderr)
            else:
                print("Invalid option.")

        # Step 2: Show authenticated dashboard
        role = str(current_user.get("role", "user")).lower()
        is_admin = role == "admin"
        files_label = "View All Files" if is_admin else "View My Files"

        print("\n==========================================")
        print(f"  CloudWeave | User: {current_user['username']} [{role.upper()}]")
        print("==========================================")
        print(f"  1. {files_label}")
        print("  2. Upload a File")
        print("  3. View File Details & Metadata")
        print("  4. Download a File")
        print("  5. Update File Metadata")
        print("  6. Delete a File")
        print("  7. Cluster Status")
        if is_admin:
            print("  --- Admin Privileges ---")
            print("  8. Manage Users (List / Create)")
        print("  ------------------------")
        print("  9. Account Info (Whoami)")
        print("  L. Logout / Switch Account")
        print("  0. Exit")

        choice = input("Select option: ").strip().lower()

        try:
            if choice == "0":
                print("Goodbye.")
                return 0

            elif choice == "1":
                mine = False
                if is_admin:
                    scope = input("Show [A]ll users' files or only [M]ine? (default: A): ").strip().lower()
                    mine = scope == "m"
                res = client.list_objects(mine=mine)
                cached_items = res.get("items") or []
                print(f"\nTotal files: {res.get('total', len(cached_items))}")
                _print_objects_table(cached_items, show_owner=is_admin)

            elif choice == "2":
                path_str = input("Local file path to upload: ").strip()
                if not path_str:
                    print("Upload cancelled.")
                    continue
                meta_str = input("Optional custom metadata JSON (Enter for none): ").strip()
                metadata = json.loads(meta_str) if meta_str else {}
                if not isinstance(metadata, dict):
                    raise ValueError("Metadata must be a JSON object")
                uploaded = _upload_with_prompts(client, Path(path_str), metadata)
                if uploaded is None:
                    continue
                print(
                    f"\nUploaded '{uploaded['name']}' successfully.\n"
                    f"  Object ID : {uploaded['id']}\n"
                    f"  Size      : {_format_bytes(int(uploaded['size_bytes']))}\n"
                    f"  Chunks    : {uploaded['chunk_count']}"
                )

            elif choice == "3":
                if not cached_items:
                    cached_items = client.list_objects().get("items") or []
                    _print_objects_table(cached_items, show_owner=is_admin)
                raw_id = input("Enter # or Object ID to view: ").strip()
                if not raw_id:
                    continue
                oid = _resolve_object_id(raw_id, cached_items)
                _print_object_details(client.metadata(oid))

            elif choice == "4":
                if not cached_items:
                    cached_items = client.list_objects().get("items") or []
                    _print_objects_table(cached_items, show_owner=is_admin)
                raw_id = input("Enter # or Object ID to download: ").strip()
                if not raw_id:
                    continue
                oid = _resolve_object_id(raw_id, cached_items)
                default_dest = f"./downloaded_{oid}"
                dest_input = input(f"Destination path (default: {default_dest}): ").strip()
                dest = Path(dest_input) if dest_input else Path(default_dest)
                client.download(oid, dest)
                print(f"Downloaded object {oid} to {dest}")

            elif choice == "5":
                if not cached_items:
                    cached_items = client.list_objects().get("items") or []
                    _print_objects_table(cached_items, show_owner=is_admin)
                raw_id = input("Enter # or Object ID to update metadata: ").strip()
                if not raw_id:
                    continue
                oid = _resolve_object_id(raw_id, cached_items)
                patch_str = input("Metadata JSON patch (use null to remove a key): ").strip()
                patch_data = json.loads(patch_str)
                if not isinstance(patch_data, dict):
                    raise ValueError("Metadata patch must be a JSON object")
                updated = client.patch_metadata(oid, patch_data)
                print(f"Updated metadata: {json.dumps(updated.get('custom_metadata') or {})}")

            elif choice == "6":
                if not cached_items:
                    cached_items = client.list_objects().get("items") or []
                    _print_objects_table(cached_items, show_owner=is_admin)
                raw_id = input("Enter # or Object ID to delete: ").strip()
                if not raw_id:
                    continue
                oid = _resolve_object_id(raw_id, cached_items)
                confirm = input(f"Confirm delete object {oid}? [y/N]: ").strip().lower()
                if confirm == "y":
                    client.delete(oid)
                    cached_items = [item for item in cached_items if item.get("id") != oid]
                    print(f"Object {oid} deleted.")
                else:
                    print("Delete cancelled.")

            elif choice == "7":
                _print_cluster_status(client.cluster_status())

            elif choice == "8" and is_admin:
                _interactive_admin_users(client)

            elif choice == "9":
                info = client.me()
                print(json.dumps(info, indent=2))

            elif choice == "l":
                client.clear_token()
                clear_session()
                current_user = None
                cached_items = []
                print("Logged out.")

            else:
                print("Invalid option.")

        except Exception as exc:
            print(f"Error: {_format_http_error(exc)}", file=sys.stderr)


def build_parser() -> argparse.ArgumentParser:
    """Construct CLI argument parser and command definitions."""
    parser = argparse.ArgumentParser(prog="cloudweave", description="CloudWeave object store client")
    parser.add_argument(
        "--url",
        default=os.environ.get("CLOUDWEAVE_URL", "http://localhost:8000"),
        help="Controller base URL (default: http://localhost:8000)",
    )
    parser.add_argument(
        "--token",
        default=os.environ.get("CLOUDWEAVE_TOKEN"),
        help="Bearer access token (overrides saved session)",
    )
    sub = parser.add_subparsers(dest="command", required=False)

    # interactive
    sub.add_parser("interactive", help="Launch interactive login & management menu")

    # auth commands
    lg = sub.add_parser("login", help="Login with username and password")
    lg.add_argument("--username", "-u", help="Username")
    lg.add_argument("--password", "-p", help="Password (prompted securely if omitted)")

    rg = sub.add_parser("register", help="Register a new standard user account")
    rg.add_argument("--username", "-u", help="Username")
    rg.add_argument("--password", "-p", help="Password (prompted securely if omitted)")

    sub.add_parser("logout", help="Clear saved login session")
    sub.add_parser("whoami", help="Show currently authenticated user")

    # upload command
    up = sub.add_parser("upload", help="Upload a file")
    up.add_argument("path", type=Path, help="Path to local file")
    up.add_argument("--metadata", default="{}", help="Custom metadata as JSON string")

    # download command
    down = sub.add_parser("download", help="Download an object")
    down.add_argument("object_id", help="Object ID")
    down.add_argument("destination", type=Path, nargs="?", default=None, help="Destination file/folder path")

    # list command
    ls = sub.add_parser("list", help="List objects")
    ls.add_argument("--offset", type=int, default=0, help="Pagination offset")
    ls.add_argument("--limit", type=int, default=100, help="Pagination limit")
    ls.add_argument("--mine", action="store_true", help="List only objects owned by current user")

    # view / metadata commands
    vw = sub.add_parser("view", help="View object details and metadata")
    vw.add_argument("object_id", help="Object ID")

    meta = sub.add_parser("metadata", help="Show object metadata (JSON)")
    meta.add_argument("object_id", help="Object ID")

    # patch-metadata command
    pm = sub.add_parser("patch-metadata", help="Update custom metadata without re-uploading file")
    pm.add_argument("object_id", help="Object ID")
    pm.add_argument("metadata_json", help="JSON string with custom metadata to update")

    # delete command
    rm = sub.add_parser("delete", help="Delete an object")
    rm.add_argument("object_id", help="Object ID")

    # cluster command
    sub.add_parser("cluster", help="Show cluster status")

    # admin users management
    users = sub.add_parser("users", help="Manage user accounts (admin only)")
    users_sub = users.add_subparsers(dest="users_command", required=True)
    users_sub.add_parser("list", help="List all user accounts")
    uc = users_sub.add_parser("create", help="Create a user or admin account")
    uc.add_argument("--username", "-u", required=True, help="Username")
    uc.add_argument("--password", "-p", help="Password (prompted securely if omitted)")
    uc.add_argument("--role", choices=["user", "admin"], default="user", help="Account role")

    return parser


def main(argv: list[str] | None = None, client: CloudWeaveClient | None = None) -> int:
    """Parse command line arguments and execute the corresponding client operation."""
    args = build_parser().parse_args(argv)
    owns_client = client is None
    cli_client = client or CloudWeaveClient(args.url)

    # Apply explicit token or load saved session for subcommands
    if args.token:
        cli_client.set_token(args.token)
    elif args.command not in (None, "interactive", "login", "register", "logout"):
        saved = load_session()
        if saved and saved.get("base_url") == cli_client.base_url and saved.get("access_token"):
            cli_client.set_token(saved["access_token"])

    try:
        if args.command in (None, "interactive"):
            return run_interactive(cli_client)

        if args.command == "login":
            username = args.username or input("Username: ").strip()
            password = args.password or getpass.getpass("Password: ")
            data = cli_client.login(username, password)
            _save_login_session(cli_client, data)
            print(json.dumps({"user": data["user"], "expires_in": data["expires_in"]}, indent=2))

        elif args.command == "register":
            username = args.username or input("Username: ").strip()
            password = args.password or getpass.getpass("Password: ")
            result = cli_client.register(username, password)
            print(json.dumps(result, indent=2))

        elif args.command == "logout":
            clear_session()
            cli_client.clear_token()
            print("Logged out and cleared local session.")

        elif args.command == "whoami":
            print(json.dumps(cli_client.me(), indent=2))

        elif args.command == "upload":
            metadata = {}
            if args.metadata:
                try:
                    metadata = json.loads(args.metadata)
                except json.JSONDecodeError as e:
                    print(f"Error parsing metadata JSON: {e}", file=sys.stderr)
                    return 1
            result = _upload_with_prompts(cli_client, args.path, metadata)
            if result is not None:
                print(json.dumps(result, indent=2))

        elif args.command == "download":
            dest = args.destination or Path(f"./downloaded_{args.object_id}")
            cli_client.download(args.object_id, dest)
            print(f"Object {args.object_id} downloaded to {dest}")

        elif args.command == "list":
            result = cli_client.list_objects(offset=args.offset, limit=args.limit, mine=args.mine)
            print(json.dumps(result, indent=2))

        elif args.command == "view":
            result = cli_client.metadata(args.object_id)
            _print_object_details(result)

        elif args.command == "metadata":
            result = cli_client.metadata(args.object_id)
            print(json.dumps(result, indent=2))

        elif args.command == "patch-metadata":
            try:
                patch_data = json.loads(args.metadata_json)
            except json.JSONDecodeError as e:
                print(f"Error parsing metadata JSON: {e}", file=sys.stderr)
                return 1
            result = cli_client.patch_metadata(args.object_id, patch_data)
            print(json.dumps(result, indent=2))

        elif args.command == "delete":
            cli_client.delete(args.object_id)
            print(f"Object {args.object_id} deleted successfully.")

        elif args.command == "cluster":
            result = cli_client.cluster_status()
            print(json.dumps(result, indent=2))

        elif args.command == "users":
            if args.users_command == "list":
                print(json.dumps(cli_client.list_users(), indent=2))
            elif args.users_command == "create":
                password = args.password or getpass.getpass("Password: ")
                created = cli_client.create_user(args.username, password, role=args.role)
                print(json.dumps(created, indent=2))

    except Exception as e:
        print(f"Error: {_format_http_error(e)}", file=sys.stderr)
        return 1
    finally:
        if owns_client:
            cli_client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
