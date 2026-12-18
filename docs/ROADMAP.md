# CloudWeave Roadmap

This document is the handoff point for future reliability work. Each item records
the current behavior, a target design, likely code locations, and tests required
before calling the work complete. The storage worker group (8 nodes) remains
separate from the 3-peer Raft control plane.

## Suggested implementation order

1. Reduce durable Raft log growth, then add snapshots and safe log pruning.
2. Add safe worker inventory and orphan-file garbage collection.
3. Add a bounded background checksum scrubber.
4. Design worker side-effect recovery and controller/database availability.
5. Add dynamic Raft membership only with joint consensus and quorum-safety tests.

These are roadmap items, not production changes in this milestone. Over-replication
trimming and the GitHub checkout compatibility issue are addressed separately
below based on the audit results.

## 1. Unbounded Raft log growth

**Problem / Impact**

Raft has no log compaction or snapshotting (`InstallSnapshot`). Every durable
worker heartbeat, lease, metadata update, and object mutation remains in each
peer's log, so disk usage and replay time grow continuously.

**Target Design**

First debounce or coalesce noisy heartbeats, or keep high-frequency liveness
signals out of the durable command log while preserving safe worker-status
semantics. Then add snapshots after a configurable committed-index threshold:
persist a snapshot atomically, implement `InstallSnapshot`, restore state from a
snapshot at startup, and prune only log entries covered by a durable snapshot.

**Files Likely Touched**

- `raft/node.py`, `raft/protocol.py`, `raft/storage.py`, `raft/transport.py`
- `controller/app/cluster/consensus.py`, `controller/app/cluster/registry.py`
- `controller/app/db/models.py`
- `tests/raft/`, `tests/` for controller replay and registry behavior

**Acceptance Tests**

- Restart a peer from a snapshot and verify its term, vote, membership, and
  committed application state are restored.
- Transfer a snapshot to a lagging peer and verify it catches up without
  requesting pruned entries.
- Crash during snapshot creation and verify restart uses either the previous
  complete snapshot or the new complete snapshot, never a partial one.
- Verify log entries are pruned only after the snapshot is durable and committed.
- Verify heartbeat load does not grow the durable log without bound.

## 2. Fixed Raft membership

**Problem / Impact**

The voter set is hardcoded to `raft1`–`raft3`. Peer membership cannot be changed
at runtime, and there is no joint-consensus phase to preserve quorum safety while
changing voter sets.

**Target Design**

Implement Raft joint consensus with explicit old-configuration and
joint-configuration entries. Require the joint configuration to be committed
under both majorities before activating the new configuration. Keep the existing
three storage workers conceptually and operationally separate from the Raft
voters.

**Files Likely Touched**

- `raft/node.py`, `raft/protocol.py`, `raft/storage.py`, `raft/transport.py`
- `deploy/docker-compose.yml`
- `controller/app/core/config.py` and Raft/controller startup wiring
- `tests/raft/`

**Acceptance Tests**

- Add and remove voters while old and new configurations overlap; prove commands
  commit only with the required majorities.
- Partition peers during each membership-change phase and verify no two leaders
  can commit conflicting entries.
- Restart peers during a joint configuration and verify they recover the same
  active configuration.
- Verify changing Raft membership never changes the 8-worker storage inventory.

## 3. Single controller and single PostgreSQL database

**Problem / Impact**

The three Raft peers do not make the application highly available: deployment
still has one controller process and one PostgreSQL database. A controller or
database outage prevents API service or projection updates.

**Target Design**

Run multiple stateless controller instances behind a health-checked endpoint
and make PostgreSQL highly available using a separately designed database
failover strategy. Preserve Raft term/lease fencing for writes from every
controller instance, and define startup replay and database failover behavior
before enabling concurrent controllers.

**Files Likely Touched**

- `deploy/docker-compose.yml` and deployment/operations documentation
- `controller/app/main.py`, `controller/app/cluster/consensus.py`
- `controller/app/db/session.py`, `controller/app/db/models.py`
- `tests/raft/`, controller integration tests, deployment tests

**Acceptance Tests**

- Run two controllers against the same database and Raft group; verify only
  current-term writes are applied.
- Stop the active controller and verify another instance serves requests and
  resumes committed-entry replay without duplicate projection effects.
- Fail over PostgreSQL using the chosen database strategy and verify data
  durability, connection recovery, and a consistent applied-index cursor.
- Verify a stale controller cannot write after losing leadership.

## 4. No distributed transactions across workers

**Problem / Impact**

Chunk bytes are stored on worker disks outside Raft and PostgreSQL transactions.
Uploads stage worker writes before metadata commits; deletes and replica changes
also span independent worker side effects. A crash can therefore leave orphaned
bytes or metadata that needs retry/reconciliation. Command replay is idempotent
when it carries the same command ID, but an HTTP replacement-upload retry does
not currently carry a stable client idempotency key and may create a new command.

**Target Design**

Use durable, idempotent operation IDs and an explicit staged-operation state
machine (or transactional outbox/saga): record intent, perform worker effects,
commit metadata, and retry or compensate incomplete work. Keep object bytes out
of Raft. Define safe behavior for partial writes, partial deletes, retries, and
replacement uploads before changing the current command flow.

**Files Likely Touched**

- `controller/app/services/object_service.py`
- `controller/app/scheduler/replication.py`
- `controller/app/cluster/consensus.py`
- `controller/app/db/models.py` and migration/startup schema logic
- `worker/app/` chunk storage routes
- `tests/upload/`, `tests/replication/`, `tests/raft/`

**Acceptance Tests**

- Crash at each transition between intent, worker write/delete, and metadata
  commit; restart and verify recovery completes or compensates safely.
- Retry the same operation ID and verify no duplicate logical object or
  unintended worker side effect occurs.
- Retry a replacement upload with the same client idempotency key and verify the
  original command is reused; verify a new request gets a distinct command ID
  and the active term.
- Verify replacement retries do not lose the old committed object or expose a
  partially staged replacement.
- Verify incomplete delete retries converge without deleting unrelated chunks.

## 5. No background silent-corruption scrubber

**Problem / Impact**

`HealthMonitor` and `reconcile_once()` inspect metadata and replica counts, not
the live SHA-256 contents of every chunk. Silent disk corruption can remain
undetected until a client read or an active verification/repair path encounters
it.

**Target Design**

Add a bounded, low-priority scrubber that reads worker chunks and checks their
stored SHA-256 values, schedules repairs from verified copies, and applies
concurrency/rate limits so scrubbing does not starve client requests. Report
corrupt or unrecoverable chunks through health status and logs.

**Files Likely Touched**

- `controller/app/cluster/health_monitor.py`
- `controller/app/integrity/checksum.py`, `controller/app/integrity/repair.py`
- `controller/app/scheduler/replication.py`
- `controller/app/services/worker_client.py`
- `tests/data_integrity/`, `tests/replication/`, `tests/download/`

**Acceptance Tests**

- Corrupt a worker's on-disk bytes without changing metadata and verify the
  scrubber detects a checksum mismatch.
- With another verified replica available, verify repair restores the corrupt
  copy and leaves the object readable.
- With no verified source, verify the chunk is reported as unhealthy and no
  corrupt bytes are marked healthy.
- Verify configured concurrency/rate limits are respected and the scrubber can
  be stopped cleanly.

## 6. Stale or untracked files on recovered workers

**Problem / Impact**

There is no automatic garbage collection of leftover `/data/chunks` files when
a worker rejoins or after an object is replaced or deleted. Disk usage can grow
even when no metadata row references those files.

**Target Design**

Add a worker inventory/reconciliation protocol that compares on-disk chunk IDs
with committed controller metadata. Mark unknown files as candidates first,
apply a grace period or quarantine, and delete only after rechecking current
metadata and leadership fencing. Never remove valid files due to a transient
database or network failure.

**Files Likely Touched**

- `worker/app/` storage and internal inventory routes
- `controller/app/api/internal_workers.py`
- `controller/app/repositories/chunk_repository.py`
- `controller/app/scheduler/replication.py`
- `controller/app/cluster/consensus.py`
- `tests/replication/`, worker storage tests, `tests/raft/`

**Acceptance Tests**

- Rejoin a worker with both referenced and unreferenced files; verify only
  unreferenced files past the grace period are removed.
- Verify a transient metadata lookup failure never triggers deletion.
- Replace or delete an object and verify its stale files are eventually removed.
- Change leader term during cleanup and verify the stale cleanup operation stops.

## 7. Over-replication trimming: audit correction

**Problem / Impact**

The requested limitation was not present in the audited code: `ReplicationManager`
already finds surplus replicas and trims them after the required number of
healthy copies verify. Existing tests cover successful trimming, retaining
surplus when too few copies verify, and failed worker deletes. Do not treat
over-replication trimming as an unimplemented feature.

**Target Design**

Keep the conservative rule: do not remove a surplus replica until at least the
configured replication factor of other copies has verified. Preserve term
fencing around reconciliation and worker deletion. If the trimming algorithm is
later redesigned, keep that safety condition and test it through the
consensus-backed controller path as well as the scheduler unit tests.

**Files Likely Touched**

- `controller/app/scheduler/replication.py`
- `controller/app/repositories/chunk_repository.py`
- `tests/replication/test_reconciliation.py`
- `tests/raft/test_controller_consensus.py`

**Acceptance Tests**

- Keep the existing tests `test_surplus_replica_is_removed_after_required_copies_verify`,
  `test_surplus_replica_is_kept_until_required_copies_verify`, and
  `test_failed_surplus_delete_keeps_replica_metadata` passing.
- Add or retain a consensus-backed test proving a stale-term reconciliation
  cannot trim or repair replicas.

## 8. GitHub SHA-256 object-format compatibility

**Problem / Impact**

The repository uses SHA-256 Git object IDs, which are 64 hexadecimal characters.
Older Git tooling and scripts may assume SHA-1's 40-character IDs and fail or
truncate identifiers. Git object format cannot be converted in place; a
different format would require recreating or re-importing the repository.

**Target Design**

Keep `.github/workflows/ci.yml` on `actions/checkout@v7.0.1` and retain the
compatibility note in project documentation. Make scripts and integrations
handle object IDs as variable-length opaque strings rather than assuming 40
characters. The hosted Actions compatibility check is now confirmed on `main`:
[run #5](https://github.com/PardhivAmballa/CloudWeave/actions/runs/50304687562)
checked out commit
`820805302150727c3e1d9cc16f441325ea753736f5c39f4b65d304ac82bf10a1`; both the
automated test job and the Compose/controller/worker image job succeeded.

**Files Likely Touched**

- `.github/workflows/ci.yml`
- Git scripts and integrations that parse `git rev-parse`, commit, or tree IDs
- `README.md`, `docs/CloudWeave.md`

**Acceptance Tests**

- Confirm hosted `main` Actions checkout succeeds with `actions/checkout@v7.0.1`.
- Confirm the pytest, Compose validation, controller image, and worker image jobs
  all complete successfully.
- Search scripts/integrations for hardcoded 40-character SHA assumptions; test
  that any remaining Git object-ID handling accepts the repository's 64-character
  IDs.
- If changing repository object format is ever required, verify that the
  replacement is a deliberate new repository/import rather than an in-place
  conversion.
