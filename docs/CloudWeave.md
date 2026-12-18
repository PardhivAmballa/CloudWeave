# CloudWeave: Mini Distributed Cloud Object Store
## Architecture & Technical Reference

---

### Project Information

- **Project Title:** CloudWeave — A Fault-Tolerant Mini Distributed Cloud Object Store
- **Architecture Model:** 1 Controller Node, 3 Raft Control-Plane Peers, 8 Persistent Storage Workers, 1 PostgreSQL Metadata Database

---

## Executive Summary

**CloudWeave** is a resilient, fault-tolerant distributed object store designed to store, manage, and retrieve arbitrary binary objects (documents, images, video, archives, and application binaries). The system splits uploaded files into bounded **1 MB chunks**, computes SHA-256 checksums for end-to-end integrity, and distributes chunk replicas across independent storage worker nodes while strictly enforcing a **replication factor of 2**.

Client interactions are authenticated via **username/password login and signed Bearer tokens**, with **role-based access control (`user` and `admin`)** backed by PostgreSQL:
1. **Authentication & Ownership Isolation:** Users log in via the CLI or REST API, and uploaded objects are attributed to their owner (`owner_id`). Standard users can list and manage only their own files, while admins can oversee cluster-wide objects and manage user accounts.
2. **Dynamic Chunk Placement:** Least-loaded worker scheduling ensuring disjoint replica storage.
3. **Seamless Object Reassembly:** Pre-validated streaming downloads abstracting worker topology from clients.
4. **In-Place Custom Metadata Management:** Fast JSON metadata updates without file re-uploading.
5. **Failure Detection & Failover:** Automatic worker timeout detection via heartbeats and replication reconciliation.
6. **Data Self-Healing:** Checksum verification on every read with automatic bitrot detection and replica repair.
7. **Consensus-Backed Metadata:** A separate, durable three-peer Raft group commits control-plane entries before PostgreSQL applies them.
8. **Upload Conflict Handling:** Same-owner duplicate content and filename collisions return explicit choices; the CLI offers skip, indexed rename, or replacement.

---

## 1. System Architecture & Topology

CloudWeave is deployed as a multi-container Docker cluster comprising one centralized Controller, three separate Raft control-plane peers, eight independent Storage Workers (`worker1` through `worker8`), and a PostgreSQL 16 relational database for users and object/chunk metadata.

### High-Level Architecture Diagram

```text
Client CLI / SDK --REST--> Controller --SQL--> PostgreSQL
                              |
                              +--internal HTTP--> worker1 ... worker8
                                 (independent persistent storage volumes)

Consensus group (metadata/control commands only):
raft1 <----> raft2 <----> raft3

Object bytes remain on worker volumes; the controller replays committed metadata
entries into PostgreSQL using a durable applied-index cursor.
```

### Component Roles & Responsibilities

1. **Client Application (`client/`):**
   - `client/client.py`: Programmatic Python SDK (`CloudWeaveClient`) supporting authentication (`login`, `register`, `me`), admin user operations, and object/cluster endpoints.
   - `client/session.py`: Local session persistence (`~/.cloudweave/session.json`, overridable via `CLOUDWEAVE_SESSION_FILE`).
   - `client/cli.py`: Provides both an interactive login-driven menu dashboard (default when run without subcommands) and scriptable subcommands.

2. **Controller Service (`controller/`):**
   - Acts as the cluster orchestrator, REST API gateway, authentication provider, and metadata manager.
   - Splits incoming file streams into 1 MB chunks, computes cryptographic digests, and coordinates replica placement.
   - Manages relational state in PostgreSQL (`users`, `workers`, `objects`, `chunks`, `chunk_replicas`) using SQLAlchemy ORM, with safe additive schema upgrade for `objects.owner_id` on existing volumes and automatic default admin seeding.
   - Runs a background `HealthMonitor` thread to detect unresponsive worker nodes and reconcile under-replicated chunks.
   - Automatically repairs corrupted chunks upon read detection using intact replicas.
   - Submits worker, object, metadata, replica, lease, and reconciliation changes through the Raft coordinator, then applies committed entries to PostgreSQL.

3. **Storage Workers (`worker/`):**
   - Eight container instances (`worker1` to `worker8`) built from `worker/Dockerfile`.
   - Serve internal chunk management routes (`/internal/chunks`) authenticated via `X-Internal-Token`.
   - Persist chunks atomically on independent volumes mounted at `/data/chunks`.
   - Register on startup and send periodic heartbeat pings (every 5 seconds).

4. **Metadata Store (`PostgreSQL 16`):**
   - Stores ACID-compliant relational schemas:
     - `users`: `id`, `username`, `password_hash` (salted PBKDF2-HMAC-SHA256), `role` (`user` | `admin`), `is_active`, timestamps.
     - `objects`: `id`, `name`, `content_type`, `size_bytes`, `checksum`, `chunk_count`, `status`, `custom_metadata`, `owner_id` (FK to `users.id`), timestamps.
     - `chunks`, `chunk_replicas`, and `workers`.

5. **Raft Control Plane (`raft/`):**
   - Runs three independent peers using persisted terms/votes, last-log freshness checks, `AppendEntries` replication, per-peer `nextIndex`/`matchIndex` repair, and majority commit.
   - Stores small control-plane commands only. Each controller persists an applied-index cursor and idempotently replays committed commands into PostgreSQL.
   - The peers do not store file bytes and remain separate from the eight storage workers.

---

## 2. Directory Structure & Code Organization

```text
CloudWeave (Repository Root)
|-- .github/workflows/ci.yml    GitHub Actions CI (pytest + Docker image build checks)
|-- controller/                 Controller Service Implementation
|   |-- app/
|   |   |-- main.py             Lifespan startup/shutdown, router registration, /health
|   |   |-- api/                HTTP route handlers
|   |   |   |-- auth.py         Login, registration, /auth/me, and /admin/users endpoints
|   |   |   |-- deps.py         FastAPI auth dependencies (get_current_user, require_admin)
|   |   |   |-- objects.py      Authenticated REST API: upload, download, list, metadata, delete
|   |   |   |-- metadata.py     Cluster status and object metadata inspection
|   |   |   `-- internal_workers.py  Worker registration, heartbeat, and chunk inventory
|   |   |-- core/               Configuration, security (PBKDF2 + HS256 JWT), logging, exceptions
|   |   |-- db/                 Database base, session/migration lifecycle, and ORM models
|   |   |-- schemas/            Pydantic input/output schemas (auth, objects, metadata, workers)
|   |   |-- repositories/       Encapsulated SQL repositories (users, objects, chunks, workers)
|   |   |-- services/           Business logic (auth/RBAC, object streaming, chunking, repair)
|   |   |-- scheduler/          Least-loaded placement and replication reconciliation
|   |   |-- cluster/            Worker registry and background health monitoring loop
|   |   `-- integrity/          SHA-256 checksum utilities and replica healing
|   |-- Dockerfile
|   `-- requirements.txt
|-- worker/                     Storage Worker Service Implementation
|   |-- app/                    Worker FastAPI service, local atomic storage, heartbeat reporter
|   |-- Dockerfile
|   `-- requirements.txt
|-- shared/                     Common Shared Module (constants, domain exceptions, wire models)
|-- raft/                       Persistent Raft voting and control-plane log service
|-- client/                     Client SDK, Session Store & Interactive/Subcommand CLI
|-- deploy/                     Docker Compose stack (postgres, controller, raft1-3, worker1-8)
|-- scripts/                    Object-store and Raft demonstration runners
|-- postman/                    Postman collection & sample payloads
|-- tests/                      Automated Test Suite (pytest)
|   |-- conftest.py             Path setup and isolated FastAPI TestClient fixture (`api_env`)
|   |-- auth/                   Authentication & RBAC isolation tests
|   |-- client/                 CLI subcommand, session persistence, and interactive menu tests
|   |-- data_integrity/         Chunk splitting and SHA-256 unit tests
|   |-- download/               Download reliability, failover, and integrity tests
|   |-- failure_recovery/       Scheduler placement unit tests
|   |-- integration/            End-to-end authenticated API roundtrip tests
|   |-- replication/            Level-triggered replication reconciliation tests
|   |-- raft/                   Raft election, persistence, repair, replay, and fencing tests
|   |-- upload/                 Placement, cleanup, duplicate, and filename conflict tests
|   `-- test_api_compliance.py  JSON errors, pagination validation, MIME, and Unicode headers
|-- docs/CloudWeave.md          Technical architecture and API reference
|-- Makefile                    Make targets for Docker cluster lifecycle
`-- README.md                   Quickstart and operational guide
```

### Design Principles and Raft Limits

The implementation separates peer protocol/state (`raft/`), the controller's Raft client and replay applier (`controller/app/cluster/consensus.py`), and domain services. Controller writes include a captured Raft term; the coordinator rejects stale-term proposals and applies entries strictly in log-index order.

This implementation intentionally has important limits:

- The three-peer voter set is fixed; joint consensus and dynamic membership changes are not implemented.
- Snapshots and log compaction are not implemented, so persistent logs grow without bound.
- PostgreSQL remains a single database and the deployment still has one controller. Raft peer failover does not provide controller or database high availability.
- Object data is staged on workers before its metadata entry commits. Raft does not replicate bytes, and worker-side effects cannot be made atomic across nodes; failed staging can leave orphaned copies.
- A committed command that cannot finish applying is retried during replay. Worker deletes and replica changes are idempotent, but the overall system is not a production-grade distributed transaction coordinator.

See the [CloudWeave roadmap](ROADMAP.md) for detailed limitations, proposed designs, likely files, and acceptance tests. The roadmap also records the existing surplus-replica trimming behavior and the confirmed SHA-256-compatible GitHub Actions run.

---

## 3. Authentication, Roles & Core Mechanisms

### 3.1 Authentication & Role-Based Access Control
- **Password Security:** Passwords are hashed using salted PBKDF2-HMAC-SHA256 (`100,000` iterations) with constant-time comparison (`hmac.compare_digest`).
- **Tokens:** `POST /api/v1/auth/login` issues an HS256-signed JWT Bearer token configured via `AUTH_SECRET_KEY` and `AUTH_TOKEN_EXPIRE_MINUTES`.
- **Bootstrap Admin:** On controller startup, `init_db()` ensures the configured default admin (`DEFAULT_ADMIN_USERNAME` / `DEFAULT_ADMIN_PASSWORD`) exists in `users`.
- **Permissions:**
  - `user`: Uploads objects (recorded with `owner_id = current_user.id`), lists only owned objects, and can view, download, patch metadata, or delete only owned objects (`403 Forbidden` for objects owned by others).
  - `admin`: Retains all standard object operations across any object in the cluster (with optional `?mine=true` filter on `GET /api/v1/objects`), plus admin endpoints (`/api/v1/admin/users`) to list and create `user`/`admin` accounts.

### 3.2 1 MB Chunking, Placement & Reassembly
- Uploaded streams are split into fixed `1,048,576-byte` (`1 MB`) chunks with per-chunk and composite SHA-256 checksums.
- `LeastLoadedPlacement` enforces a replication factor of 2 across distinct active workers, preferring nodes with lowest `used_bytes` and interleaving ties by `chunk_index`.
- Uploads compare SHA-256 content within the authenticated user's objects. REST clients receive a structured `409` for duplicate content or a filename collision; the CLI prompts to skip/keep an indexed copy or replace/rename. Replacement preserves the object ID and atomically replaces its metadata projection after new worker copies are staged.
- `ObjectService.download()` verifies every chunk checksum and total object size/hash into a `SpooledTemporaryFile` before returning a `200 OK` streaming response.

### 3.3 Failure Detection & Self-Healing
- Workers emit heartbeats every 5 seconds; missing heartbeats past `HEARTBEAT_TIMEOUT_SECONDS` (15s) mark a worker `unhealthy`.
- `HealthMonitor` and `ReplicationManager` restore under-replicated chunks onto healthy workers and remove surplus replicas once verified.
- On read checksum mismatch, the controller fails over to an intact replica and repairs the corrupted replica in place.

---

## 4. API Specifications & Status Code Mappings

### 4.1 Authentication & Admin API

| Method | Endpoint | Auth | Description | Success Status |
|---|---|---|---|---|
| `POST` | `/api/v1/auth/register` | Public (if enabled) | Self-register a standard `user` account | `201 Created` |
| `POST` | `/api/v1/auth/login` | Public | Exchange username/password for Bearer token | `200 OK` |
| `GET` | `/api/v1/auth/me` | Bearer (`user`/`admin`) | Get current user profile | `200 OK` |
| `GET` | `/api/v1/admin/users` | Bearer (`admin`) | List all user accounts | `200 OK` |
| `POST` | `/api/v1/admin/users` | Bearer (`admin`) | Create a `user` or `admin` account | `201 Created` |

### 4.2 Client Object & Cluster API (Bearer Auth Required)

| Method | Endpoint | Description | Success Status | Error Statuses |
|---|---|---|---|---|
| `POST` | `/api/v1/objects` | Upload file and metadata; multipart actions support `duplicate_action=skip|keep_renamed` and `name_conflict_action=replace|rename` | `201 Created` (or `200` when skipped) | `400`, `401`, `409`, `500`, `503` |
| `GET` | `/api/v1/objects` | Paginated listing (`mine=true` supported) | `200 OK` | `400`, `401`, `500` |
| `GET` | `/api/v1/objects/{id}` | Download and reassemble object binary stream | `200 OK` | `401`, `403`, `404`, `500`, `503` |
| `GET` | `/api/v1/objects/{id}/metadata` | Retrieve complete object & chunk replica metadata | `200 OK` | `401`, `403`, `404`, `500` |
| `PATCH` | `/api/v1/objects/{id}/metadata` | Consensus-backed update of custom metadata dictionary | `200 OK` | `400`, `401`, `403`, `404`, `409`, `503` |
| `DELETE` | `/api/v1/objects/{id}` | Consensus-backed object and replica deletion | `204 No Content` | `401`, `403`, `404`, `409`, `503` |
| `GET` | `/api/v1/cluster` | Query cluster status, workers, and configurations | `200 OK` | `401`, `500` |

### 4.3 Internal Worker API (Authenticated via `X-Internal-Token`)

| Method | Endpoint | Description | Success Status |
|---|---|---|---|
| `POST` | `/internal/workers/register` | Register worker address and reconcile chunk inventory | `200 OK` |
| `POST` | `/internal/workers/heartbeat` | Periodic worker ping reporting used disk space | `204 No Content` |
| `PUT` | `/internal/chunks/{chunk_id}` | Store raw chunk binary file on worker disk | `204 No Content` |
| `GET` | `/internal/chunks/{chunk_id}` | Retrieve raw chunk binary stream | `200 OK` |
| `DELETE` | `/internal/chunks/{chunk_id}` | Delete chunk file from worker disk | `204 No Content` |
| `POST` | `/internal/chunks/{chunk_id}/verify` | Verify chunk file existence and return SHA-256 hash | `200 OK` |
| `GET` | `/internal/workers/{id}/chunks` | Return list of chunks stored on a specific worker | `200 OK` |

### 4.4 Raft Peer API

| Method | Endpoint | Auth | Description | Success Status |
|---|---|---|---|---|
| `GET` | `/raft/status` | Read-only status | Report node term, role, leader, vote, and quorum | `200 OK` |
| `POST` | `/raft/request-vote` | `X-Raft-Token` | Request a vote for a candidate in a term | `200 OK` |
| `POST` | `/raft/append-entries` | `X-Raft-Token` | Replicate log entries and advance committed index | `200 OK` |
| `POST` | `/raft/propose` | `X-Raft-Token` | Propose a term-fenced control-plane command | `200 OK` |
| `GET` | `/raft/entries` | `X-Raft-Token` | Read committed entries after a log index | `200 OK` |

`409 Conflict` for an upload includes a `code` (`duplicate_content` or `filename_conflict`), `existing_object_id`, and `existing_name`. A retry can submit the chosen multipart action. `duplicate_action=skip` returns the existing object with `X-Upload-Skipped: duplicate-content`; `keep_renamed` creates an indexed copy. Filename replacement keeps the object ID but stages new, uniquely named chunk files before the committed replacement is applied.

The peers replicate metadata/control commands only; object bytes remain on workers. See the Raft limitations above: fixed membership, no snapshots or joint consensus, unbounded log growth, and no controller/PostgreSQL high availability.

### 4.5 HTTP Status Code Mapping Reference

| Status Code | Reason / Meaning | Triggering Condition |
|---|---|---|
| `200 OK` | Request succeeded | Successful login, download, listing, metadata retrieval/patch, or duplicate upload skipped |
| `201 Created` | Resource created | Successful registration, user creation, or object upload |
| `204 No Content` | Successful operation with no body | Successful object deletion or worker heartbeat |
| `400 Bad Request` | Malformed input | Invalid JSON metadata, pagination params, or invalid role |
| `401 Unauthorized` | Authentication failed | Missing, invalid, or expired Bearer token, or bad credentials |
| `403 Forbidden` | Permission denied | Non-owner accessing another user's object or non-admin calling admin API |
| `404 Not Found` | Resource missing | Object or chunk ID not found |
| `409 Conflict` | State conflict | Duplicate username/content, filename collision, or stale Raft term |
| `500 Internal Error` | Data corruption / server fault | Unrecoverable checksum mismatch or unexpected error |
| `503 Service Unavailable` | Cluster unavailable | Insufficient healthy workers, missing Raft quorum, or committed entry awaiting application |

---

## 5. Automated Testing & CI/CD

### 5.1 Running Tests Locally

All 96 tests run isolated against temporary SQLite databases, FastAPI `TestClient`, and in-memory fakes—no live Docker cluster is needed:

```bash
python -m pytest tests/ -v
```

### 5.2 GitHub Actions CI/CD (`.github/workflows/ci.yml`)

Triggered automatically on every `push` and `pull_request`:
- **`test` job**: Sets up Python 3.12, installs `requirements.txt`, and executes `python -m pytest tests/ -v`.
- **`docker-build` job**: Validates `deploy/docker-compose.yml` configuration and verifies Docker image builds for both `controller/Dockerfile` and `worker/Dockerfile`.
