# CloudWeave: Mini Distributed Cloud Object Store
## Architecture & Technical Reference

---

### Project Information

- **Project Title:** CloudWeave — A Fault-Tolerant Mini Distributed Cloud Object Store
- **Architecture Model:** 1 Controller Node, 3 Raft Election Peers, 8 Persistent Storage Workers, 1 PostgreSQL Metadata Database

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

---

## 1. System Architecture & Topology

CloudWeave is deployed as a multi-container Docker cluster comprising one centralized Controller, three separate Raft election peers, eight independent Storage Workers (`worker1` through `worker8`), and a PostgreSQL 16 relational database for users and object/chunk metadata.

### High-Level Architecture Diagram

```text
Client CLI / SDK --REST--> Controller --SQL--> PostgreSQL
                              |
                              +--internal HTTP--> worker1 ... worker8
                                 (independent persistent storage volumes)

Separate Raft election demonstration:
raft1 <----> raft2 <----> raft3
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

5. **Raft Election Demonstration (`raft/`):**
   - Runs three independent peer services using Raft terms, one-vote-per-term rules, randomized election timeouts, majority voting, and `AppendEntries` heartbeats.
   - Demonstrates leader failover without controlling object placement or replicating object data. Log replication and durable Raft state are out of scope for this learning scenario.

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
|-- raft/                       Educational Raft leader-election and heartbeat service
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
|   |-- raft/                   Raft election and failover tests
|   |-- upload/                 Alternate worker placement and cleanup tests
|   `-- test_api_compliance.py  JSON errors, pagination validation, MIME, and Unicode headers
|-- docs/CloudWeave.md          Technical architecture and API reference
|-- Makefile                    Make targets for Docker cluster lifecycle
`-- README.md                   Quickstart and operational guide
```

### Design Principles

The Raft addition keeps election state transitions in `RaftNode`, peer communication behind the `RaftTransport` protocol, and HTTP lifecycle/routes in `raft/main.py`. Tests use an in-memory transport, so election behavior can be checked without Docker or network timing. Keep future changes within these component boundaries; the current Raft service is intentionally a leader-election demonstration, not production consensus.

### Design Principles

The Raft addition keeps election state transitions in `RaftNode`, peer communication behind the `RaftTransport` protocol, and HTTP lifecycle/routes in `raft/main.py`. Tests use an in-memory transport, so election behavior can be checked without Docker or network timing. Keep future changes within these component boundaries; the current Raft service is intentionally a leader-election demonstration, not production consensus.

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
| `POST` | `/api/v1/objects` | Upload file stream and optional JSON metadata | `201 Created` | `400`, `401`, `500`, `503` |
| `GET` | `/api/v1/objects` | Paginated listing (`mine=true` supported) | `200 OK` | `400`, `401`, `500` |
| `GET` | `/api/v1/objects/{id}` | Download and reassemble object binary stream | `200 OK` | `401`, `403`, `404`, `500`, `503` |
| `GET` | `/api/v1/objects/{id}/metadata` | Retrieve complete object & chunk replica metadata | `200 OK` | `401`, `403`, `404`, `500` |
| `PATCH` | `/api/v1/objects/{id}/metadata` | In-place update of custom metadata dictionary | `200 OK` | `400`, `401`, `403`, `404`, `500` |
| `DELETE` | `/api/v1/objects/{id}` | Delete object and cascade delete chunk replicas | `204 No Content` | `401`, `403`, `404`, `500` |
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
| `POST` | `/raft/append-entries` | `X-Raft-Token` | Accept leader heartbeats (empty entries only) | `200 OK` |

These peers demonstrate elections and heartbeats only; they do not replicate a command log or participate in object storage decisions.

### 4.5 HTTP Status Code Mapping Reference

| Status Code | Reason / Meaning | Triggering Condition |
|---|---|---|
| `200 OK` | Request succeeded | Successful login, download, listing, metadata retrieval, or patch |
| `201 Created` | Resource created | Successful registration, user creation, or object upload |
| `204 No Content` | Successful operation with no body | Successful object deletion or worker heartbeat |
| `400 Bad Request` | Malformed input | Invalid JSON metadata, pagination params, or invalid role |
| `401 Unauthorized` | Authentication failed | Missing, invalid, or expired Bearer token, or bad credentials |
| `403 Forbidden` | Permission denied | Non-owner accessing another user's object or non-admin calling admin API |
| `404 Not Found` | Resource missing | Object or chunk ID not found |
| `409 Conflict` | State conflict | Duplicate username or conflicting resource state |
| `500 Internal Error` | Data corruption / server fault | Unrecoverable checksum mismatch or unexpected error |
| `503 Service Unavailable` | Cluster unavailable | Insufficient healthy workers to satisfy replication factor |

---

## 5. Automated Testing & CI/CD

### 5.1 Running Tests Locally

All 82 tests run isolated against temporary SQLite databases, FastAPI `TestClient`, and in-memory fakes—no live Docker cluster is needed:

```bash
python -m pytest tests/ -v
```

### 5.2 GitHub Actions CI/CD (`.github/workflows/ci.yml`)

Triggered automatically on every `push` and `pull_request`:
- **`test` job**: Sets up Python 3.12, installs `requirements.txt`, and executes `python -m pytest tests/ -v`.
- **`docker-build` job**: Validates `deploy/docker-compose.yml` configuration and verifies Docker image builds for both `controller/Dockerfile` and `worker/Dockerfile`.
