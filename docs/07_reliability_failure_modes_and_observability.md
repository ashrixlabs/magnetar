# 07 — Reliability, Failure Modes, and Observability

## 1. Backpressure, Limits, and Operational Safety

Define explicit limits in configuration and enforce them on the agent and server.

### 1.1 Limit categories

- Maximum file size (`max_file_bytes`).
- Maximum chunk size.
- Maximum concurrent uploads per agent.
- Maximum concurrent hash workers.
- Maximum queued work / bounded channels.
- Maximum staging bytes per agent and globally.
- Maximum request duration and deadline.
- Upload session expiration time.
- Retry count and exponential backoff + jitter policy.
- Scan traversal / duration limits.
- Maximum concurrent ingestion operations and promotion workers.

### 1.2 Backpressure behavior

- Stop claiming new work when queues are full; apply backpressure rather than accumulating unbounded paths in RAM or dropping durable state.
- Slow or pause uploads when server staging or session quotas are reached.
- Stream files through bounded buffers (`io.CopyBuffer` / `io.Reader`); never load entire files into memory.
- Expose queue depth, pending bytes, and retry/throttling metrics.
- Reject or defer new uploads when staging capacity is exhausted.
- Keep concurrency bounded even when many agents connect simultaneously.

### 1.3 Ingestion deployment constraint

Magnetar v0.1 supports one active ingestion instance per staging filesystem.

The ingestion instance may handle multiple upload sessions concurrently, but only one process is permitted to mutate the staging filesystem.

This constraint deliberately avoids cross-process staging coordination in v0.1.

Requirements:

- The ingestion service must acquire an exclusive process-level lock before accepting ingestion requests.
- If another instance already owns the staging filesystem, startup must fail rather than allowing both instances to operate.
- The lock must remain held for the lifetime of the ingestion process.
- The staging directory must have one clearly defined owner.
- Deployments using multiple hosts or multiple ingestion instances sharing staging storage are not supported in v0.1.
- A process restart releases the previous ownership; the replacement instance recovers sessions using PostgreSQL state and staging-file reconciliation.

This is not a single-upload-at-a-time restriction. Independent upload sessions can still execute concurrently.

### 1.4 Upload-session concurrency

A single ingestion process can still receive concurrent requests targeting the same upload session.

Therefore, use an in-process per-session serialization mechanism.

The same session lock must protect:

- Session-state validation.
- Durable-offset validation.
- Staging-file reads and writes.
- Staging-file "fsync".
- PostgreSQL durable-offset updates and commit.
- Finalization.
- Session expiration and staging cleanup.
- Any promotion operation that reads or removes the staging file.

Different upload sessions must remain independently concurrent.

Do not use a single global mutex for all upload sessions.

The session-lock implementation must also avoid an unbounded lock map. Use reference-counted keyed locks or an equivalent mechanism that safely removes unused entries.

PostgreSQL remains the durable authority for session state and durable offsets. In-memory locks only coordinate operations inside the active ingestion process.

---

## 2. Observability

### 2.1 Agent metrics

- Files scanned and skipped (including symlinks rejected and non-UTF-8 filenames skipped with health warnings).
- Files hashed and hash failures.
- Candidate mutation retries and observation generations assigned.
- Queue depth and queued bytes.
- Active uploads and bytes uploaded.
- Upload retries and current `durable_offset`.
- Last scan time, scan completeness, and scan errors.
- SQLite DB/WAL size and agent RSS / Go heap / CPU.

### 2.2 Server metrics

- Upload sessions by state (`RECEIVING`, `STAGED`, `COMMITTED`, `REJECTED`, `EXPIRED`).
- Upload throughput, per-session serialization waits, and chunk/`fsync` + `durable_offset` latency.
- Finalization SHA-256 / size verification failures.
- Staging disk utilization, missing/corrupt staging restarts, and orphan staging/object counts.
- Ingestion instance ownership and startup-lock acquisition failures.
- Promotion worker latency, PostgreSQL advisory-lock wait duration, S3 upload errors, object immutability/verification checks, and retry counts.
- Ledger (`ingested_versions`) commit latency, out-of-order generation skips, and errors.
- Session expiration count and authorization failures.
- Outbox backlog and dead-letter count (when M6 outbox is enabled).

### 2.3 Logging and tracing

Use structured logs with agent ID, source ID, session ID, version ID, observation generation, and error classification. Do not log credentials, sensitive file contents, or unrestricted absolute paths by default. Keep metric label cardinality bounded (never use file paths or content hashes as metric labels).

---

## 3. Failure Handling and Recovery Matrix

| Failure Scenario | Expected System Behavior |
|---|---|
| Agent crashes during hashing | Re-open and revalidate/hash on startup |
| Agent crashes during upload | Reconcile via `OpenOrResumeUpload` and resume from PostgreSQL `durable_offset` |
| Network drops after chunk `fsync` + PG `durable_offset` commit | Retry the previously submitted chunk. The server compares the acknowledged byte range and, if identical, returns the current "durable_offset" without writing it again |
| Server crashes before PG `durable_offset` commit | PostgreSQL retains the previous offset. Any staging tail beyond that offset is truncated during recovery; the agent retries from the authoritative offset. |
| Network drops after `FinalizeUpload` / commit | Retry/poll `FinalizeUpload` or `OpenOrResumeUpload`; server idempotently returns committed result |
| File changes during hash | Discard candidate and rediscover |
| File changes during transfer | Abort/supersede attempt; do not commit stale bytes as a newer snapshot |
| Out-of-order observation commits | Append-only history preserved; current state for `(source_id, rel_path)` only advances when `observation_generation` is newer |
| Symlink encountered or non-UTF-8 filename | Reject symlink; skip non-UTF-8 filename and record health warning |
| Staging file missing or corrupt | Do not assume staged bytes exist; reset/recreate staging and restart cleanly from offset `0` |
| Staging file contains bytes beyond persisted durable offset| Truncate the unacknowledged tail to the PostgreSQL durable offset. |
| Same-length staging corruption| Final size and SHA-256 verification detects corruption; do not promote.|
| Source mount unavailable or scan incomplete | Mark source unhealthy; preserve prior state; do not infer deletions |
| Staging write or `fsync` failure | Do not update PostgreSQL `durable_offset` or acknowledge the chunk; retry safely |
| Concurrent chunks target the same session| Serialize through the session lock. Validate each request against the latest durable offset after acquiring the lock.|
| Concurrent chunks target different sessions| Process independently, subject to configured concurrency and resource limits.|
| Chunk races finalization| Both operations use the same session lock. Finalization must not verify or promote while a chunk is modifying the session.|
| Chunk races session expiration| Both operations use the same session lock. An expired session cannot accept a new chunk.|
| S3 / object storage unavailable during promotion | Keep session retryable (`STAGED`) with backoff/retry columns; do not mark `COMMITTED` |
| S3 upload succeeds, PostgreSQL commit fails| Retry idempotently under the promotion advisory lock with object immutability/verification checks; do not report committed until PostgreSQL commits.|
| Server crashes during promotion/finalization | Re-acquire PostgreSQL advisory lock on recovery and continue idempotently from session/object state |
| Agent suspended | Reject new operations/commits; preserve staged session data for recovery or expiry |
| Agent revoked | Reject subsequent RPCs/commits; clean up or expire uncommitted staging sessions |
| Outbox consumer unavailable (M6) | Retain pending outbox row and retry without blocking ingestion |

---

## 4. Failure-Injection Test Plan

### 4.1 Agent and collection

- [ ] Kill agent during hashing; confirm startup recovery revalidates the file.
- [ ] Modify a file while hashing; confirm candidate invalidation.
- [ ] Modify a file while uploading; confirm stale candidate is not committed as a newer snapshot.
- [ ] Commit a newer observation generation first and a stale older generation second; confirm current state does not regress while history is preserved.
- [ ] Place a symlink inside or pointing outside the source root; confirm symlink rejection.
- [ ] Place a file with a non-UTF-8 filename in the source; confirm it is skipped with a health warning.
- [ ] Create/modify files across scan cycles; confirm scan-first discovery and reconciliation catch them.
- [ ] Disconnect or make a source root/mount unreadable; confirm no false deletions or crashes.


### 4.2 Upload and staging recovery

- [ ] Kill agent mid-upload; confirm resume from PostgreSQL "durable_offset" without corruption.
- [ ] Remove staging file mid-upload; confirm clean restart from offset "0".
- [ ] Shorten staging file below the persisted durable offset; confirm clean restart from offset "0".
- [ ] Append unacknowledged bytes beyond the persisted durable offset; confirm recovery truncates the tail.
- [ ] Corrupt staging bytes without changing file length; confirm final SHA-256 verification detects corruption.
- [ ] Drop response after chunk "fsync" and PostgreSQL "durable_offset" commit; confirm an exact retry of the previously submitted range is idempotent and returns the current durable offset.
- [ ] Send a chunk with a gap or conflicting offset/data; confirm rejection.
- [ ] Send an identical retry for an already acknowledged range; confirm the server returns the current durable offset without rewriting the range.
- [ ] Send a conflicting retry for an acknowledged range; confirm rejection without modifying staging.
- [ ] Send a chunk partially overlapping the durable boundary; confirm rejection.
- [ ] Drop finalization response after commit; confirm idempotent retry/polling returns the committed result.
- [ ] Send mismatched SHA-256 at "FinalizeUpload"; confirm rejection/failure rather than commit.


### 4.3 Ingestion concurrency and ownership

- [ ] Start two ingestion processes against the same staging filesystem; confirm only one can acquire ownership and accept requests.
- [ ] Run concurrent chunks against the same upload session; confirm session serialization prevents overlapping writes and incorrect offset advancement.
- [ ] Run concurrent chunks against different upload sessions; confirm independent sessions make progress concurrently.
- [ ] Race chunk upload against finalization; confirm session serialization prevents finalization from reading incomplete or changing staging data.
- [ ] Race chunk upload against session expiration; confirm the expired session cannot accept concurrent writes.
- [ ] Crash the ingestion process during a chunk write; confirm recovery truncates any unacknowledged tail to the PostgreSQL durable offset.
- [ ] Restart ingestion after a crash; confirm the replacement process acquires ownership and recovers existing sessions.

### 4.4 Promotion and object storage

- [ ] Run multiple promotion workers/loops; confirm the PostgreSQL advisory lock enforces a single promotion owner for the relevant promotion scope.
- [ ] Make object storage unavailable during promotion; confirm the session stays retryable and does not commit.
- [ ] Fail PostgreSQL commit after S3 upload; confirm idempotent recovery without duplicate/false commits and with commit-time authorization check.
- [ ] Crash server during promotion/finalization; confirm recovery without losing integrity.
- [ ] Verify an existing object before treating a retried promotion as successful; confirm conflicting object content is never overwritten.

### 4.5 Authorization, cleanup, and resource limits

- [ ] Attempt cross-agent source/session access; confirm authorization rejection.
- [ ] Suspend vs. revoke an agent with staged/in-flight work; confirm "SUSPENDED" preserves staged work while blocking commits and "REVOKED" rejects operations and cleans up/expires uncommitted staging.
- [ ] Create abandoned sessions; confirm expiry and staging cleanup.
- [ ] Generate a large file backlog; confirm bounded memory, disk, and concurrency.
- [ ] Stop downstream consumer when M6 outbox is enabled; confirm outbox backlog grows without blocking ingestion.
