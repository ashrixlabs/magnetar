# 08 — Implementation Roadmap, Resolved Decisions, and Definition of Done

## 1. Implementation Plan

The implementation sequence prioritizes proving correctness before introducing fleet-wide and downstream complexity.

### Milestone 1 — Single-agent local collection

Build:
- Agent CLI and config loading.
- One configured source root.
- Scan-first safe directory traversal (all symlinks rejected; non-UTF-8 filenames skipped with a health warning).
- Regular-file filtering and stable-candidate checks.
- Descriptor-based hashing (`openat2()` / bounded buffer SHA-256) with monotonic per-file observation generations.
- SQLite migrations and two-table state (`files`, `uploads`).
- Bounded scanner/hasher workers (`fsnotify` added only after scan correctness is proven).

Acceptance criteria:
- Discover new files via scan-first traversal.
- Detect content changes at the same path.
- Recover after agent restart.
- Reject all symlinks and never traverse outside the configured root.
- Skip non-UTF-8 filenames cleanly with a health warning.
- Keep memory bounded under a large file-count test.

### Milestone 2 — Basic central ingestion

Build:
- Go server.
- TLS listener.
- Operator-issued per-agent credentials via server CLI.
- PostgreSQL migrations (`agents`, `sources`, `upload_sessions`, `content_objects`, `ingested_versions`).
- S3-compatible object storage adapter with existence/immutability enforcement and upload-time size/checksum checks.
- Upload session creation (`OpenOrResumeUpload`), staging writes, and idempotent/pollable `FinalizeUpload`.
- Full server-side SHA-256 verification.
- PostgreSQL advisory-lock single promotion owner and `ingested_versions` ledger commit with observation generation ordering and commit-time authorization checks.

Start with one agent and a simple upload path. Do not begin with fleet orchestration.

Acceptance criteria:
- A valid file reaches object storage and `ingested_versions`.
- Invalid digest never commits.
- Unauthorized agent/source combinations are rejected, and suspended/revoked agents cannot commit.
- Object-storage failure never produces a committed ledger row.
- PostgreSQL failure never produces a committed ACK.
- Repeated upload requests do not create duplicate logical commits, and out-of-order observations do not regress current state.

### Milestone 3 — Reliable transfer and crash recovery

Build:
- Chunked transfer (`UploadChunk`) serialized per `session_id` with `fsync` before updating PostgreSQL `durable_offset`.
- Staging-derived/PostgreSQL-tracked resume offsets (`OpenOrResumeUpload`), restarting cleanly from offset `0` if the staging file is missing or corrupt.
- Idempotent exact chunk retries at `durable_offset` and rejection of gaps/conflicting offsets.
- Idempotent/pollable `FinalizeUpload` and lost-ACK replay.
- Session expiration and staging cleanup.
- Bounded retries and jitter.

Acceptance criteria:
- Kill the agent mid-transfer and resume from `durable_offset` without corruption.
- Drop a chunk or finalization response after persistence/commit and recover idempotently.
- Reject chunks with gaps or conflicting data.
- Missing or corrupt staging file triggers a clean restart from offset `0`.
- Verify final staged size and full SHA-256 before `STAGED` / `COMMITTED`.

### Milestone 4 — Lifecycle events, tombstones, and move detection

Build:
- Complete-scan tracking.
- Missing-file confirmation and tombstones.
- Durable local lifecycle queue and server-side event deduplication.
- Conservative move/rename detection.
- Version/location history.

Acceptance criteria:
- Inaccessible mounts or incomplete scans do not generate mass deletions.
- Duplicate lifecycle delivery creates one central event.
- Lost lifecycle ACK is safely retried.
- Rename detection never relies solely on inode identity.

### Milestone 5 — Multi-agent operations, pre-enrollment, and control plane

Build:
- Pre-enrollment token exchange and multi-agent provisioning.
- Source ownership enforcement.
- Outbound polling for heartbeat and versioned configuration.
- Config validation/application acknowledgements and commands.
- Agent suspension/revocation enforcement (revocation bound equals poll interval; explicit handling for `SUSPENDED` vs. `REVOKED` sessions).
- Per-agent quotas, concurrency limits, and operational dashboards/metrics.

Acceptance criteria:
- One agent cannot access another agent's source or session.
- Suspended/revoked agents cannot commit new versions and observe revocation within the poll interval.
- One agent cannot exhaust global resources.
- Configuration changes are versioned and safely applied.

### Milestone 6 — Downstream event delivery

Build only when there is a real consumer:
- Transactional outbox.
- Bounded relay workers.
- Retry/dead-letter policy.
- Consumer idempotency contract.
- Reference downstream consumer.

Acceptance criteria:
- `ingested_versions` commit and outbox insert are atomic.
- Relay crash does not lose events.
- Duplicate delivery is tolerated by the consumer.
- Consumer outage does not block file ingestion.
- Dead-letter events are observable and recoverable.

---

## 2. Resolved v0.1 Architectural Decisions

All baseline architectural decisions and the five finalized consistency/promotion/auth decisions for v0.1 are recorded below:

- **Staging backend:** Persistent server-side staging files are selected for v0.1; S3 multipart staging is deferred.
- **Crash-safe staging progress (`durable_offset` in PostgreSQL):** Write chunk to staging file $\rightarrow$ `fsync` staging file (and parent dir if newly created) $\rightarrow$ commit `durable_offset` on `upload_sessions` in PostgreSQL $\rightarrow$ return chunk ACK. Full-file size and SHA-256 verification at `FinalizeUpload` is the end-to-end integrity safety net.
- **Idempotent chunk handling:** Serialize chunk writes per `session_id`; accept exact retries at `durable_offset` idempotently; reject gaps or conflicting offsets.
- **Staging-loss recovery:** Restart cleanly from offset `0` when a staging file is missing or corrupt rather than assuming staged bytes exist.
- **Promotion ownership & object immutability:** Use a PostgreSQL advisory lock to enforce a single promotion owner across processes (no leases or lease fencing required for v0.1); enforce object existence/immutability and verify upload-time checksum/size before committing the ledger row.
- **Observation ordering & concurrent logical versions:** Keep `ingested_versions` append-only with latest-commit-wins, and track a monotonic per-file `observation_generation` so a late-arriving older version never regresses a newer committed version for `(source_id, rel_path)`.
- **Authorization & session policy on suspension/revocation:** Re-check agent `ACTIVE` status, source ownership, and source `enabled` state on every RPC and inside the commit transaction. On `SUSPENDED`, block new operations/commits while preserving staged data for recovery or expiry; on `REVOKED`, reject subsequent RPCs/commits and clean up or expire uncommitted staging sessions.
- **Credential provisioning (v0.1):** Operator-issued credentials provisioned via server CLI for v0.1; pre-enrollment token exchange is moved to M5.
- **Management communication (M5):** Outbound polling for heartbeat and configuration replaces the persistent bidirectional management stream; revocation propagation bound equals the poll interval, and every RPC re-checks authorization.
- **Filesystem compatibility matrix:** Start with the most essential local Linux POSIX filesystems for v0.1.
- **Symlink policy & non-UTF-8 filenames:** Reject all symlinks in v0.1 (descriptor-relative traversal and root confinement remain required); skip non-UTF-8 filenames with a health warning.
- **Deletion confirmation:** Deferred to M4; use a minimal/essential complete-scan confirmation policy when introduced.
- **Content deduplication scope:** Source-scoped.
- **Retention & large-file/staging limits:** Configurable per deployment/source.
- **Agent upgrade strategy:** Choose a single optimal upgrade/rollback mechanism for v0.1 before adding multi-version orchestration.
- **Configuration conflict policy:** Deferred until M5 control plane work; not needed in v0.1.

---

## 3. Definition of Done for v0.1

Magnetar v0.1 is ready for a controlled pilot when:

- An operator can provision an agent credential via the server CLI and configure a source.
- The agent can collect files without inbound connectivity to the customer network.
- Scan-first traversal is constrained to configured roots, rejects all symlinks, and skips non-UTF-8 filenames with a health warning.
- Unstable files are detected and retried according to documented consistency guarantees, with `observation_generation` preventing stale commits from regressing newer ones.
- Transfers survive agent/server restarts and network interruption, resuming from `durable_offset` (or restarting cleanly from offset `0` if staging is missing or corrupt), with serialized per-session chunk handling and idempotent exact retries.
- The server verifies full staged size and SHA-256 before `STAGED` and commits an immutable object and `ingested_versions` row (`COMMITTED`) under a PostgreSQL advisory lock with object immutability checks.
- Lost acknowledgements do not create duplicate logical commits.
- Source and session authorization is enforced on every RPC and inside commit transactions, with explicit `SUSPENDED` vs. `REVOKED` session handling.
- Resource usage is bounded and observable.
- Operators can identify failed agents, stalled sessions, storage errors, and backlogs.
- Failure-injection tests pass for the supported deployment matrix.
- Backup, restore, retention, credential rotation/replacement, and upgrade procedures are documented.
