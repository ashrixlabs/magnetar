# 03 — Edge Agent Specification

## 1. Execution Model and Responsibilities

The v0.1 edge agent uses a **scan-first** execution model with centralized in-process worker coordination.

| Concern | v0.1 Decision |
|---|---|
| Discovery & reconciliation | Scan-first discovery; `fsnotify` added only after scan correctness is proven |
| Symlinks & filenames | All symlinks rejected; non-UTF-8 filenames skipped with a health warning |
| Configuration & status | Operator-issued credential via server CLI; outbound polling for heartbeat and configuration (revocation bound = poll interval) |
| Collection execution | Bounded workers and bounded queues |
| Runtime job coordination | Centralized in-process Go coordinator |
| Worker communication | Jobs and results communicated through Go channels |
| Local recovery state | SQLite with `agent_metadata` plus the two core tables (`files`, `uploads`) |
| Database incarnation | Stable authenticated agent identity plus a per-database `db_instance_id`; checked with the server at startup |
| Generation recovery | Lazy, per-file reconciliation through the existing `OpenOrResumeUpload` RPC |
| Observation generation | Monotonic per-file generation assigned after successful candidate validation |
| Initial platform | Linux |

### 1.1 Agent responsibilities

- Separate construction from execution (conceptually `app.New(...)` and `Run(ctx)`).
- Load and validate local configuration and operator-issued credentials.
- Open/migrate SQLite (`agent_metadata`, `files`, `uploads`) and recover unfinished local work. Confirm the database incarnation with the server before accepting new candidates. Local discovery and already-durable work recovery may proceed while the server is unreachable, but generation-dependent upload registration must wait for server reconciliation.
- Establish outbound TLS gRPC connections.
- Discover files via scan-first traversal (`fsnotify` added after scan correctness is proven).
- Safely open files beneath configured source roots, rejecting all symlinks and skipping non-UTF-8 filenames with a health warning.
- Schedule inspection jobs through the in-process coordinator.
- Inspect candidate files using bounded workers, checking stability before and after hashing.
- Assign a monotonic per-file `observation_generation` only after successful candidate validation. After local state loss, reconcile each file lazily through `OpenOrResumeUpload`; on a generation conflict, set the next generation to the server-reported highest accepted generation plus one.
- Persist accepted candidate and corresponding upload state in SQLite.
- Upload chunks using bounded concurrency and resume exclusively from the server-returned authoritative durable offset. The agent must not infer server staging-file integrity from its local SQLite cache.
- Retry transient failures with exponential backoff and jitter.
- Report health and status.
- Enforce local resource limits.

### 1.2 Separation of responsibilities

The agent separates durable state management from runtime execution coordination.

| Component | Responsibility |
|---|---|
| Scanner | Discovers files and detects changes. |
| Coordinator | Schedules jobs, tracks active work, and validates worker results. |
| Worker pool | Executes safe file inspection, hashing, and stability checks. |
| Results channel | Communicates completed or failed jobs to the coordinator. |
| SQLite | Persists file state, inspection work, accepted candidates, and upload state. |
| Uploader | Handles upload sessions, chunk transfer, retries, and server reconciliation. |

The coordinator is the authority for runtime scheduling. SQLite remains the durable source of truth.

Workers execute assigned jobs but do not independently schedule work or make authoritative candidate acceptance decisions.

---

## 2. Filesystem Discovery and Consistency

### 2.1 Scan-first discovery and reconciliation

Start with **scan-first** discovery and periodic reconciliation. Add `fsnotify` only **after** scan correctness is proven; when added, `fsnotify` acts as an acceleration mechanism while periodic scans repair missed events, watcher overflow, agent downtime, and crashes.

The scanner must use bounded traversal and avoid unbounded in-memory accumulation of discovered paths or unbounded goroutine creation.

Discovered files are submitted to the coordinator for inspection scheduling. The scanner must not create an independent hashing goroutine for every discovered file.

Repeated discoveries of an unchanged file should be coalesced rather than generating duplicate inspection jobs.

### 2.2 Safe path handling, symlinks, and non-UTF-8 filenames

All configured source roots must be canonicalized and validated.

The agent must prevent:
- `..` traversal outside the configured root.
- Symlink escapes and unexpected mount traversal.
- Time-of-check/time-of-use (TOCTOU) races.

v0.1 rules:

- **Reject all symlinks:** Any symlink encountered during traversal or open must be rejected/skipped rather than followed.
- **Non-UTF-8 filenames:** Skip non-UTF-8 paths/filenames and emit/record a **health warning** rather than crashing or corrupting string state.
- **Descriptor-relative traversal:** On Linux, use descriptor-relative operations and `openat2()` with restrictions such as `RESOLVE_BENEATH`, `RESOLVE_NO_MAGICLINKS`, and `RESOLVE_NO_SYMLINKS` where available. Use `RESOLVE_NO_XDEV` if crossing mount points is forbidden by the source policy. Do not rely on string-prefix checks alone.

### 2.3 Candidate inspection workflow

Candidate inspection is performed by workers assigned jobs through the coordinator.

1. The scanner discovers a valid UTF-8 regular file path (non-symlink).
2. The scanner submits the discovered file to the coordinator.
3. The coordinator checks whether inspection is already pending or active and whether the observed file metadata indicates that reinspection is necessary.
4. If new inspection work is required, the coordinator records or advances the file's `work_revision` in SQLite and schedules a job carrying that revision.
5. A worker receives the job and safely opens the file beneath the configured source root, retaining the file descriptor.
6. The worker calls `fstat()` on the opened descriptor and confirms that it is a regular file.
7. The worker applies a configurable settle/debounce delay if needed, then validates the file state before hashing.
8. The worker hashes bytes from the descriptor through a bounded buffer (e.g., `io.CopyBuffer` with a fixed buffer; never load whole files into memory).
9. The worker calls `fstat()` again.
10. If relevant metadata changed during hashing, the worker returns an unsuccessful inspection result and the coordinator schedules rediscovery or retry.
11. If inspection succeeds, the worker returns the file identity, work revision, digest, size, metadata, and any error through the results channel.
12. The coordinator checks whether the returned work revision is still current.
13. If the result is still valid, the coordinator atomically persists the accepted candidate in SQLite, advances the local `observation_generation`, and creates the corresponding upload record. The generation is provisional until the server accepts it through `OpenOrResumeUpload`; after local database loss, the server may require lazy per-file reconciliation before accepting it.
14. If the result has been superseded by a newer work revision, the coordinator rejects it without allowing it to overwrite newer state.

**Observation generation is assigned only after successful candidate validation.** It represents an accepted stable candidate, not a discovery attempt or an inspection request.

### 2.4 Work revisions and stale-result protection

Each file has a persisted `work_revision` identifying its current inspection request.

`work_revision` and `observation_generation` serve different purposes:

| Field | Meaning |
|---|---|
| `work_revision` | Identifies the current inspection request for a file. |
| `observation_generation` | Identifies a successfully validated and accepted candidate. |

When the scanner detects a meaningful change requiring reinspection, the work revision is advanced and new work is scheduled.

Every inspection job carries the revision under which it was created.

A worker result may be accepted only if its revision still matches the current persisted work revision.

This prevents an older, slower worker from overwriting a candidate produced by a newer inspection request.

Example:

```text
File: report.pdf

Worker 1 receives revision 5 and starts hashing.
Scanner detects a newer file state.
Coordinator advances the revision to 6.
Worker 2 receives revision 6 and hashes the file.
Worker 2 completes and its result is accepted.
Worker 1 completes later.

Worker 1 result: revision 5
Current revision: 6

Result: rejected as stale.
```

Worker cancellation may be used to avoid unnecessary work, but cancellation is an optimization rather than the correctness mechanism. A worker may already be processing or reading the file when cancellation occurs.

The coordinator must also avoid advancing the revision for repeated discoveries of an unchanged file. Otherwise, routine scans could continually invalidate active jobs.

### 2.5 Candidate acceptance and SQLite transaction

Candidate acceptance must be performed by the coordinator through a SQLite transaction.

The transaction must:

- Verify that the file still has the work revision associated with the completed job.
- Verify that the result is still eligible for acceptance.
- Increment `observation_generation`.
- Persist the accepted candidate's digest, size, and relevant metadata.
- Update the file's state.
- Create the corresponding upload record.

The candidate update and upload record creation must be atomic. A candidate must not become eligible for upload without its corresponding durable upload record.

If the result no longer matches the current work revision, no candidate or upload record should be created.

SQLite transaction errors must be handled explicitly. The coordinator must not assume that a result was accepted until the transaction has successfully committed.

### 2.6 Consistency guarantee

Magnetar's default guarantee is:

> Magnetar attempts to collect a stable file version and verifies the bytes it receives against the candidate digest. It detects many concurrent modifications and retries candidates whose observed metadata changes. It does not guarantee an atomic point-in-time snapshot of a file actively modified by another process.

A metadata fingerprint (such as device, inode, size, modification time, and change time) may be used to avoid unnecessary inspection work. It is a scheduling and change-detection hint, not proof of content identity.

For stronger consistency guarantees, a filesystem snapshot or another immutable source representation would be required. This is outside v0.1 scope.

### 2.7 Deletion detection and incomplete scans

A missing path must not immediately become a deletion event.

Deletion inference, tombstones, and move detection are **moved to M4**. When implemented in M4, a deletion can be inferred only after a successful, complete reconciliation scan of the source scope—never after a partial scan, permission error, or unavailable mount.

---

## 3. Worker Coordination and Bounded Queues

### 3.1 Coordinator design

The agent uses a centralized, in-process Go coordinator to manage inspection scheduling and worker execution.

The coordinator is responsible for:

- Loading pending inspection work from SQLite.
- Receiving new inspection requests from the scanner.
- Coalescing duplicate inspection requests.
- Assigning jobs to available workers.
- Tracking active jobs and worker availability.
- Receiving worker completion results.
- Rejecting stale results using work revision validation.
- Persisting accepted candidates through SQLite.
- Scheduling retries for unsuccessful inspections.
- Handling graceful worker shutdown.

The coordinator maintains runtime scheduling information in memory. This includes pending jobs, active jobs, and worker assignments.

This runtime state is not the durable source of truth. SQLite remains authoritative for recovery after process termination.

### 3.2 Worker execution model

Workers receive jobs through a bounded jobs channel and return results through a results channel.

Conceptually:

```go
type Job struct {
    FileID       string
    SourceID     string
    RelativePath string
    WorkRevision int64
}

type Result struct {
    WorkerID     int
    FileID       string
    WorkRevision int64
    SHA256       string
    Size         int64
    Metadata     FileMetadata
    Err          error
}
```

The coordinator dispatches jobs to workers. Workers execute the inspection operation and report the result.

A worker does not independently:
- Select another file from SQLite.
- Assign observation generations.
- Create authoritative upload records.
- Decide whether a result is current.
- Schedule its own replacement job.

### 3.3 Completion notification

A worker notifies the coordinator by sending its result through the results channel.

When the coordinator receives a result, it:

1. Identifies the completed job and worker.
2. Validates the result's work revision.
3. Accepts or rejects the result.
4. Persists accepted candidate state and upload state transactionally.
5. Updates the worker's runtime state.
6. Schedules another pending job if capacity is available.

The results channel is an in-process communication mechanism, not durable storage. If the process terminates before a result is committed to SQLite, the inspection must be recoverable and repeatable after restart.

### 3.4 Bounded execution and backpressure

The coordinator must enforce:

- A fixed maximum number of hashing workers.
- Bounded pending-job queues.
- Bounded results-channel capacity.
- No unbounded goroutine creation per discovered file.
- Controlled scheduling when queues are full.
- Graceful worker shutdown and cancellation.

When capacity is exhausted, the scanner must apply backpressure or leave additional work represented durably in SQLite. It must not silently drop durable work or accumulate an unbounded number of paths in memory.

The coordinator must not hold a global mutex while workers hash files or while performing long-running operations. Runtime scheduling locks should protect only short coordination operations. SQLite transactions must remain short.

### 3.5 Runtime state and restart recovery

The following information is maintained in memory:

- Worker availability and busy state.
- Active job assignments.
- Pending runtime dispatches.
- Runtime job-to-worker associations.

The following information is persisted in SQLite:

- File identity and metadata.
- Current work revision.
- Pending or interrupted inspection state.
- Accepted observation generation.
- Accepted candidate digest and size.
- Upload state and progress.

On agent restart:

1. Open and migrate SQLite.
2. Recover inspection jobs that were pending or interrupted.
3. Reset inspection work left in an in-progress runtime state to pending.
4. Load eligible work into the coordinator.
5. Resume normal scheduling.
6. Reconcile unfinished upload sessions with the server.

No persistent worker lease mechanism is required for the initial single-process agent. When the process exits, its workers and their runtime assignments cease to exist. SQLite recovery is sufficient to schedule interrupted inspection work again.

---

## 4. Repository Structure and Bounded Queues

### 4.1 Suggested repository structure

```text
magnetar/
├── cmd/
│   ├── magnetar-agent/
│   └── magnetar-server/
├── internal/
│   ├── agent/
│   │   ├── config/
│   │   ├── source/
│   │   ├── scanner/
│   │   ├── coordinator/
│   │   ├── worker/
│   │   ├── hasher/
│   │   ├── watcher/      # Added after scan correctness is proven
│   │   ├── state/
│   │   │   └── sqlite/
│   │   ├── uploader/
│   │   └── telemetry/
│   ├── server/
│   │   ├── auth/
│   │   ├── ingest/
│   │   ├── promote/
│   │   └── ledger/
│   ├── storage/
│   │   └── s3/
│   └── domain/
├── proto/
│   └── magnetar/v1/
├── migrations/
│   ├── postgres/
│   └── sqlite/
├── deploy/
│   └── compose/
├── docs/
└── tests/
    ├── integration/
    └── failure/
```

The coordinator owns runtime scheduling. The worker package implements file inspection and hashing operations. The SQLite package owns durable local state operations.

### 4.2 Bounded work queues and restart recovery

Use bounded queues and worker pools for scanning, hashing, and uploads. Apply backpressure when queues fill rather than dropping durable work or accumulating unbounded paths in RAM.

On agent startup:

- Open and migrate SQLite (`files`, `uploads`).
- Recover interrupted inspection work.
- Load pending inspection work into the coordinator.
- Recover unfinished upload work.
- Reconcile upload sessions with the server (`OpenOrResumeUpload` / `FinalizeUpload`), using the server's PostgreSQL `durable_offset` (or restarting from offset `0` if staging was missing or corrupt).

Inspection recovery and upload recovery are separate responsibilities. An interrupted hash must be re-inspected, while an interrupted upload must be reconciled with the server's authoritative session state.

---

## 5. Agent State Model

For v0.1, use a two-table model (`files` and `uploads`) rather than maintaining three separate state machines.

### 5.1 `files` table

Tracks one current file identity per `(source_id, rel_path)`.

It contains:

- File identity: `file_id`, `source_id`, `rel_path`.
- Last observed metadata: `size_bytes`, `mtime_ns`, `ctime_ns`, optional `device_key` and `inode_key`.
- `work_revision`: current inspection request revision.
- `observation_gen`: most recently accepted locally validated observation generation. This is a local working value and must be reconciled with the server through `OpenOrResumeUpload` when necessary.
- `sha256_hex`: digest of the most recently accepted local candidate.
- Current file status.
- Retry and error information.
- Last-seen and update timestamps.

The `work_revision` is independent of `observation_gen`. It may advance when new inspection work is requested, even when that inspection later fails or is superseded.

`observation_gen` advances only after successful candidate validation and acceptance.

### 5.2 `uploads` table

Tracks upload work associated with an accepted file observation.

Each accepted observation receives its own upload record, identified by its file and observation generation. Enforce `UNIQUE(file_id, observation_gen)`. Do not use content digest and size as the observation identity: an A → B → A sequence represents three distinct observations.

The table contains:

- `upload_id`.
- `file_id`.
- `source_id` and `rel_path`.
- `observation_gen`.
- Candidate digest and size.
- Server `session_id`.
- Cached `durable_offset`, updated from the server-reported offset.
- Upload status.
- Retry and error information.
- Creation and update timestamps.

The upload record is created atomically with candidate acceptance.

The upload record's identity must be based on the accepted observation, not only the content digest and size. A file can legitimately change from content A to B and later back to A. These are distinct observations even if the content digest and size match an earlier observation.

Content deduplication, if supported by the server, is a separate concern from local observation identity.

### 5.3 State ownership

- The coordinator owns runtime scheduling and worker assignments.
- SQLite owns durable file, inspection, candidate, and upload state.
- Workers own only the execution of their assigned inspection jobs.
- The server owns authoritative accepted-generation state, committed-version state, upload-session state, staging integrity, and durable upload offsets.

Transient errors store error information, `retry_count`, and `next_retry_ns` for backoff retry rather than permanently killing an item.

---

## 6. Agent SQLite Schema (v0.1 Two-Table Model)

The following starting schema uses `agent_metadata` for database identity and schema metadata, plus two core tables (`files` and `uploads`).

```sql
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;
PRAGMA synchronous = FULL;


-- db_instance_id is a newly generated UUID for this SQLite database incarnation.
-- schema_version is independent of db_instance_id and tracks migrations.

CREATE TABLE IF NOT EXISTS files (
    file_id              TEXT PRIMARY KEY,
    source_id            TEXT NOT NULL,
    rel_path             TEXT NOT NULL,
    device_key           TEXT NOT NULL DEFAULT '',
    inode_key            TEXT NOT NULL DEFAULT '',
    size_bytes           INTEGER NOT NULL DEFAULT 0,
    mtime_ns             INTEGER NOT NULL DEFAULT 0,
    ctime_ns             INTEGER NOT NULL DEFAULT 0,
    work_revision        INTEGER NOT NULL DEFAULT 0,
    observation_gen      INTEGER NOT NULL DEFAULT 0,
    sha256_hex           TEXT NOT NULL DEFAULT '',
    status               TEXT NOT NULL,
    retry_count          INTEGER NOT NULL DEFAULT 0,
    next_retry_ns        INTEGER NOT NULL DEFAULT 0,
    last_error           TEXT NOT NULL DEFAULT '',
    last_seen_ns         INTEGER NOT NULL DEFAULT 0,
    updated_ns           INTEGER NOT NULL,
    UNIQUE (source_id, rel_path)
);

CREATE INDEX IF NOT EXISTS idx_files_status_retry
    ON files(source_id, status, next_retry_ns);

CREATE TABLE IF NOT EXISTS uploads (
    upload_id            TEXT PRIMARY KEY,
    file_id              TEXT NOT NULL REFERENCES files(file_id),
    source_id            TEXT NOT NULL,
    rel_path             TEXT NOT NULL,
    observation_gen      INTEGER NOT NULL,
    sha256_hex           TEXT NOT NULL,
    size_bytes           INTEGER NOT NULL,
    session_id           TEXT NOT NULL DEFAULT '',
    durable_offset       INTEGER NOT NULL DEFAULT 0,
    status               TEXT NOT NULL,
    retry_count          INTEGER NOT NULL DEFAULT 0,
    next_retry_ns        INTEGER NOT NULL DEFAULT 0,
    last_error           TEXT NOT NULL DEFAULT '',
    created_ns           INTEGER NOT NULL,
    updated_ns           INTEGER NOT NULL,
    UNIQUE (file_id, observation_gen)
);

CREATE INDEX IF NOT EXISTS idx_uploads_status_retry
    ON uploads(status, next_retry_ns, updated_ns);
```

### 6.1 SQLite operational notes

- Begin with `synchronous=FULL` and WAL mode; benchmark before changing durability settings.
- Enable foreign keys on every SQLite connection and keep write transactions short.
- Monitor WAL size, checkpointing, and disk space.
- Candidate acceptance and upload record creation must happen in one transaction.
- The coordinator must check that a completed job's `work_revision` still matches the persisted revision before accepting its result.
- SQLite write failures must not be treated as successful candidate acceptance.
- The schema's `status` values must be defined explicitly during implementation, including pending inspection, inspection in progress, retryable inspection failure, candidate ready for upload, upload in progress, and synchronized/committed states.

---

## 7. Important Implementation Invariants

The following invariants must hold throughout the implementation:

1. **Durable state versus runtime state:** SQLite persists recoverable work; the coordinator owns temporary scheduling state.
2. **Single scheduling authority:** The coordinator decides which inspection jobs are dispatched and tracks active assignments.
3. **Bounded execution:** Workers and queues have fixed limits; discovered files must not create unbounded goroutines or memory growth.
4. **Revision fencing:** A worker result is accepted only if its work revision is still current.
5. **Generation assignment:** Observation generations are assigned only after successful stability validation and candidate acceptance.
6. **Atomic acceptance:** Updating the accepted file candidate and creating its upload record are one SQLite transaction.
7. **Worker isolation:** Workers inspect and hash assigned files; they do not independently mutate authoritative candidate state.
8. **Restart recovery:** Interrupted inspection work is rescheduled from SQLite after agent restart.
9. **Upload authority:** The server determines whether an upload is committed, resumable, new, or requires generation reconciliation. The server-returned durable offset is authoritative; the agent's SQLite offset is only a cache.
10. **Generation uniqueness:** Each `(file_id, observation_gen)` identifies one observation and has one upload record. Repeated content at a later observation receives a new generation.
11. **Final integrity:** The server verifies complete staged-file size and SHA-256 before promotion. A failed verification prevents promotion and requires a clean upload restart or new session.
13. **Consistency limits:** Metadata checks detect many concurrent modifications but do not provide an atomic filesystem snapshot.

These invariants define the expected behavior for the v0.1 agent implementation and its failure-injection tests.

---

## 8. Database Incarnation and Observation Generation Recovery


### 8.1 Lazy per-file generation reconciliation through `OpenOrResumeUpload`

No separate observation-registration or generation-reconciliation RPC is introduced. The existing `OpenOrResumeUpload` request is the reconciliation boundary and must include the canonical source identity, relative path, total size, source mtime/ctime, expected SHA-256, and the agent's proposed `observation_generation`.

For each stable candidate, the agent calls `OpenOrResumeUpload` before sending chunks. The server evaluates the canonical file identity, proposed generation, committed version, and any existing upload session. The response must communicate a structured outcome rather than requiring the agent to infer server state from a generic error.

Required outcomes and behavior:

| Outcome | Server response | Agent behavior |
|---|---|---|
| Already committed | Committed version ID, its observation generation, and SHA-256 | If canonical file identity and SHA-256 match, update local generation/state and mark synchronized; do not upload again |
| Existing upload resumable | Session identity and authoritative durable offset | Resume from the returned offset |
| New observation accepted | Session identity and offset `0` | Begin uploading chunks |
| Generation/Version conflict | Commited Version, plus SHA-256 when one exists | Set local generation to `version_id + 1`, persist it, and retry `OpenOrResumeUpload` |
| Superseded observation/Version | Newer accepted/committed generation information | Do not continue uploading the stale candidate; re-inspect/reconcile as appropriate |

When the agent receives a generation conflict, the rule is deliberately simple:

```go
nextGeneration := version_id + 1
```

The agent persists this value in SQLite and retries `OpenOrResumeUpload` with the same candidate digest and metadata. If another request advances the server high-water mark before the retry, the server rejects the stale generation and returns the newer high-water mark; the agent repeats the same `+1` procedure.

If the server reports that the latest committed version has the same canonical file identity and SHA-256 as the current stable local candidate, the agent marks the file synchronized without creating another upload. For v0.1, content equality is the synchronization criterion; mtime/ctime changes alone do not require re-upload when the SHA-256 is unchanged. Filesystem metadata is still sent for observation and diagnostics, but it is not content identity.

A request that repeats the same generation and identical observation identity must be idempotent. A request that reuses the same generation for a different digest or size must be rejected. The server must enforce this atomically; client-side checks are not sufficient under concurrent requests.

This is lazy reconciliation: the agent does not download a complete generation manifest after SQLite loss. It reconciles only files it discovers and hashes. Files absent from the current scan do not need local generation reconstruction for v0.1; the server retains their historical records.

### 8.2 Upload resume is server-authoritative

The agent cannot independently know whether a server-side staging file is present, complete, or corrupt. A locally cached `durable_offset` is advisory only. The server must inspect its staging state and return the authoritative resume result from `OpenOrResumeUpload` (or the corresponding resume operation).

- Valid staging file: return the server's persisted durable offset.
- Missing staging file: reset the staging state and return offset `0`.
- Staging file shorter than the persisted durable offset: reset the staging state and persisted offset, then return `0`.
- Staging file contains bytes beyond the persisted durable offset: truncate the unacknowledged tail and return the persisted durable offset.
- Valid, complete staging file: return the complete offset and allow finalization to proceed.

The agent resumes exclusively from the offset returned by the server. It must never select a resume position from its local SQLite cache or assume that previously acknowledged bytes remain available without server confirmation.

### 8.3 Final integrity verification and failed promotion

Before promotion, the server verifies the complete staged file against both the expected total size and expected full-file SHA-256. This final check detects corruption that may preserve file length as well as truncation or unexpected content.

If either check fails:

- Reject finalization and do not promote the object.
- Return an explicit failure outcome indicating that the staged upload failed integrity verification.
- Communicate that the agent must perform a clean restart or create a new upload session according to the server's response.
- Do not report the upload as committed or synchronized.

The agent does not attempt to diagnose or repair the server's staging file locally. The server owns staging integrity and communicates the recovery action.

### 8.4 Recovery and failure-injection tests

The v0.1 test plan must cover:

- Normal restart with a good sqlite matching the server.
- SQLite deletion/recreation producing a new db.
- Confirmed SQLite corruption and safe quarantine/reinitialization.
- Transient SQLite errors not being misclassified as corruption.
- Server unavailable during local-state-loss recovery: no new upload registration using a reset generation.
- Reconciliation when the local generation is lower than the server's highest accepted generation.
- Same SHA-256 as latest committed version: mark synchronized without retransmission.
- Different SHA-256: advance to `version_id + 1` and retry.
- Concurrent generation conflicts and repeated `+1` retry.
- Same generation/same observation retry being idempotent; same generation/different content being rejected.
- Server staging missing, short, or containing an unacknowledged tail.
- Same-length staging corruption detected by final SHA-256 verification and never promoted.
- Agent resuming only from the server-returned durable offset.

These rules replace the former open design decision: generation recovery is resolved as lazy, per-file reconciliation through the existing `OpenOrResumeUpload` RPC.

Note: The observation_gen on the agent is same as the version_id on the server. Version_id is the committed observation_gen
