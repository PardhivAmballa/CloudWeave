# CloudWeave — Mini Distributed Cloud Object Store

CloudWeave is a distributed object store built with Python 3.12, FastAPI, PostgreSQL, and Docker Compose. It stores arbitrary binary files by splitting them into **1 MB chunks**, replicating each chunk across 8 persistent worker nodes with a **replication factor of 2**, and protecting client operations with **username/password authentication and role-based access control (`user` and `admin`)**. A separate three-peer Raft group persists and replicates control-plane commands; the Raft peers are not storage workers.

---

## 1. System Architecture

```text
  client ──REST──▶ controller ──SQL──▶ PostgreSQL
                       │
                       ├── Raft control plane ──▶ raft1 ... raft3
                       └── internal HTTP ──▶ worker1 ... worker8

  PostgreSQL stores the controller's replayed metadata projection.
```

- **Controller (`controller`, port 8000)**: Coordinates authentication & RBAC (`users` and `objects.owner_id`), upload chunking, download reassembly, least-loaded placement, worker registry, background health monitoring, under-replication healing, and metadata persistence.
- **Workers (`worker1` to `worker8`, port 8001 internal)**: 8 autonomous storage nodes that persist chunk files on independent volumes (`/data/chunks`), send periodic heartbeats (every 5s), and serve internal chunk transfer requests.
- **Raft peers (`raft1` to `raft3`, port 9000 internal)**: A separate three-voter control-plane group with durable terms, voting, and replicated commands. It gates metadata changes and reconciliation by the current leader term. It never stores object bytes.
- **PostgreSQL (`postgres`, port 5432)**: Relational metadata database storing user accounts, object records (with owner attribution), chunk hashes, replica locations, and worker nodes.

Raft persists each peer's state on its own volume and commits a command only after a majority acknowledges it. The controller replays committed entries into PostgreSQL using an applied-index cursor. This does **not** make the controller highly available: the deployment still has one controller and one PostgreSQL database.

---

## 2. Prerequisites (Windows / PowerShell)

1. **Docker Desktop for Windows** (with WSL2 backend enabled and running).
2. **Python 3.10+** installed on Windows and added to your `PATH`.
3. A terminal: **PowerShell** (recommended) or **Command Prompt (`cmd`)**.

---

## 3. Quick Setup from Scratch

### Step 1: Navigate to Project Directory

```powershell
cd C:\Users\<YourUser>\...\CloudWeave
```

### Step 2: Set Up Python Virtual Environment (Local Host)

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

*(If PowerShell blocks script execution, run `Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass` once in your session).*

### Step 3: Configure Environment File

Ensure `.env` exists in the repository root (copy from `.env.example` if needed):

```powershell
Copy-Item .env.example .env -Force
```

Key auth variables (with defaults configured in `.env.example` and `deploy/docker-compose.yml`):
- `AUTH_SECRET_KEY`: Signing secret for Bearer tokens.
- `AUTH_TOKEN_EXPIRE_MINUTES`: Token lifetime in minutes (default `1440`).
- `DEFAULT_ADMIN_USERNAME` / `DEFAULT_ADMIN_PASSWORD`: Default bootstrap admin account (`admin` / `admin123` by default; change before production use).
- `ALLOW_SELF_REGISTRATION`: Enables `register` for standard `user` accounts (`true` by default).

### Step 4: Build and Start the Cluster with Docker Compose

```powershell
docker compose --env-file .env -f deploy/docker-compose.yml up -d --build
```

### Step 5: Verify Cluster Health

```powershell
docker compose --env-file .env -f deploy/docker-compose.yml ps
```

The controller web endpoints are available at:
- **Interactive OpenAPI Documentation:** [http://localhost:8000/docs](http://localhost:8000/docs)
- **Controller Health Check:** [http://localhost:8000/health](http://localhost:8000/health)

---

## 4. Authentication & Roles (`user` vs `admin`)

All client endpoints under `/api/v1/objects`, `/api/v1/cluster`, and `/api/v1/auth/me` require a Bearer token obtained via login.

- **Standard User (`user`)**:
  - Can register (when self-registration is enabled) and log in.
  - Can upload files, list their own uploaded files, view file details/metadata, update metadata, download, delete their own files, and view cluster status.
  - Cannot view or modify another user's objects (`403 Forbidden`) and cannot access admin routes (`403 Forbidden`).
- **Administrator (`admin`)**:
  - Has all standard file capabilities (upload, list, view, download, update metadata, delete, cluster status).
  - Can view and manage objects across all users (or filter to their own with `--mine` / `mine=true`).
  - Has privileged user management endpoints (`/api/v1/admin/users`) to list accounts and create `user` or `admin` accounts, with additional admin cluster operations planned next.

---

## 5. Client CLI Usage

### Interactive Mode (Recommended)

Launch the interactive login dashboard by running the CLI with no subcommands (or `interactive`):

```powershell
python -m client.cli
```

1. **Login or Register** with username and password (password input is masked, and the active session is saved locally in `~/.cloudweave/session.json`).
2. After login, use the numbered menu to:
   - View your files (or all users' files as `admin`) in a formatted table
   - Upload files with optional custom JSON metadata
   - View file details, metadata, and chunk replica layout (selecting by row `#` or Object ID)
   - Download files, update metadata in-place, or delete files
   - Inspect cluster status
   - Manage users (`admin` role only)

### Scriptable Subcommands

```powershell
# Register a new standard user account
python -m client.cli register --username alice

# Login (saves Bearer token to ~/.cloudweave/session.json)
python -m client.cli login --username alice
python -m client.cli login --username admin

# Check current authenticated user
python -m client.cli whoami

# Upload an object with custom JSON metadata
python -m client.cli upload .\README.md --metadata '{"author":"alice","project":"CloudWeave"}'

# List stored objects (admins can add --mine to see only their own objects)
python -m client.cli list

# View formatted object details and chunk replica locations
python -m client.cli view <OBJECT_ID>

# View raw JSON metadata for an object
python -m client.cli metadata <OBJECT_ID>

# Modify metadata in-place without re-uploading file chunks
python -m client.cli patch-metadata <OBJECT_ID> '{"status":"approved"}'

# Download and reassemble an object
python -m client.cli download <OBJECT_ID> .\downloaded_file.bin

# Delete an object and purge its chunks across all workers
python -m client.cli delete <OBJECT_ID>

# Query cluster health and active workers
python -m client.cli cluster

# Admin-only: list or create user accounts
python -m client.cli users list
python -m client.cli users create --username bob --role user
python -m client.cli users create --username ops_admin --role admin

# Clear saved local session
python -m client.cli logout
```

The CLI asks what to do when an upload duplicates the current user's content (skip or keep a renamed copy) or reuses a filename for different content (replace or save with an incremented name such as `report (1).txt`). REST/SDK callers receive a structured `409 Conflict` and can retry with the `duplicate_action` or `name_conflict_action` form field.

### Quick API Demo

With the Docker Compose cluster running, execute the end-to-end demo:

```powershell
python scripts/demo.py
```

The script prompts for a CloudWeave password, checks chunk replication, updates metadata, verifies downloaded bytes, and deletes its temporary object. The username defaults to `admin`; set `CLOUDWEAVE_USERNAME` or pass `--username` to use another account.

### Raft Failover Demo

The three Raft peers elect a leader independently of the object-store controller. After starting Compose, inspect the current leader or demonstrate failover:

```powershell
python scripts/raft_demo.py
python scripts/raft_demo.py --failover
```

The failover option stops the current Raft peer, waits for a new leader, and restarts the stopped peer. Control-plane entries continue only with a majority; worker bytes remain exclusively on storage workers.

### Raft and availability limitations

- The Raft group has fixed three-peer membership; joint-consensus membership changes are not implemented.
- Log snapshots and compaction are not implemented, so each peer's persistent log grows over time.
- Committed entries are replayed into the single PostgreSQL-backed controller projection. The three peers do not provide controller or database failover.
- Object bytes are written to workers before the metadata command is committed and are not part of Raft. A failure during staging can leave an unreferenced worker copy; multi-worker physical writes are not a distributed transaction.
- This is an educational control-plane implementation, not a production-hardened consensus service.

See the [CloudWeave roadmap](docs/ROADMAP.md) for the detailed limitation register, target designs, likely files, and acceptance tests. It also records the existing over-replication trimming behavior and the confirmed GitHub SHA-256 checkout compatibility run.

### Postman Collection

Import [`postman/CloudWeave.postman_collection.json`](postman/CloudWeave.postman_collection.json) into Postman. The collection is intentionally flat. Send **Login** before authenticated object/admin requests; it stores the Bearer token automatically. The local bootstrap account defaults to `admin` / `admin123`. For **Upload Object**, choose a file manually in `Body → form-data → file`; the upload response automatically saves its object ID for the metadata, download, and delete requests. The three Raft status requests are read-only and do not require login.

---

## 6. Automated Test Suite & CI/CD

Run the full automated test suite locally (runs isolated using SQLite, FastAPI `TestClient`, and in-memory workers—no live Docker cluster required):

```powershell
python -m pytest tests/ -v
```

### CI/CD Automation

Every push and pull request triggers [`.github/workflows/ci.yml`](file:///c:/Users/Pardh/.antigravity-ide/CloudWeave/.github/workflows/ci.yml), which automatically:
1. Installs dependencies and runs `python -m pytest tests/ -v`.
2. Validates `deploy/docker-compose.yml` and builds the `controller` and `worker` Docker images.

---

## 7. Cluster Shutdown

```powershell
# Stop cluster containers (preserves worker and database volumes)
docker compose --env-file .env -f deploy/docker-compose.yml down

# Stop cluster and wipe all persistent storage volumes
docker compose --env-file .env -f deploy/docker-compose.yml down -v
```

---

## 8. Technical Documentation

The detailed architecture and API specification document is located at:
- **[docs/CloudWeave.md](file:///c:/Users/Pardh/.antigravity-ide/CloudWeave/docs/CloudWeave.md)**
