# 04 — Central Server and Storage

## 1. Central Services

**Authentication & authorization**
- Authenticates agents using operator-issued credentials provisioned via server CLI in v0.1 (pre-enrollment token exchange in M5).
- Resolves agent identity from the authenticated transport/session.
- Checks agent status and source ownership/enabled status on every operation and inside commit transactions, enforcing explicit handling for `SUSPENDED` vs. `REVOKED` sessions.

**Ingestion service**
- Creates or resumes upload sessions (`OpenOrResumeUpload`), returning PostgreSQL's `durable_offset` (or restarting cleanly from offset `0` if the staging file is missing or corrupt).
- Serializes chunk writes per `session_id` (`UploadChunk`), validates offset/size bounds, writes to the staging file, calls `fsync`, and updates `durable_offset` in PostgreSQL before returning progress.
- Verifies complete staged size and full SHA-256 (`FinalizeUpload`), idempotently returning the committed result when polled or retried.

**Promotion worker (PostgreSQL advisory-lock guarded single owner)**
- Acquires a PostgreSQL advisory lock so only one promotion worker/loop runs at a time across server instances, processing eligible `STAGED` sessions idempotently without needing distributed leases or lease fencing.
- Transient failures update retry metadata (`retry_count`, `next_retry_at`, error fields) while keeping the session in `STAGED`.
- Uploads staged bytes to S3-compatible object storage with immutability/existence enforcement and upload-time checksum/size checks.
- Commits the version record to `ingested_versions` (preserving append-only version history and advancing current state for `(source_id, rel_path)` only when `observation_generation` is newer) and transitions the session to `COMMITTED`.

**Ledger service (`ingested_versions` in PostgreSQL)**
- Commits immutable version metadata keyed by `(source_id, rel_path)`, content digest, and `observation_generation`.
- Maintains append-only version history while ensuring observation generation ordering so a late-arriving older observation never regresses a newer committed version.
- Provides idempotency across retries.

**Object storage adapter**
- Uses server-held credentials only.
- Writes deterministic immutable keys with existence/immutability enforcement.
- Relies on upload-time checksums and size checks and verifies existing objects before committing.

---

## 2. Server-Side Staging, `fsync`, and `durable_offset`

**Persistent server-side staging files are selected for v0.1.** S3 multipart staging and multiple staging backends are deferred.

### 2.1 Crash-safe staging progress & `durable_offset` in PostgreSQL

To make acknowledged staging progress crash-safe and unambiguous:

1. Serialize chunk writes per `session_id` on the server so concurrent retries do not interleave writes.
2. Validate session state (`RECEIVING`), authorization, and chunk offset (`offset == durable_offset`) and size.
3. Write chunk bytes to the staging file at `offset`.
4. Call `fsync` on the staging file (and parent directory if newly created) so bytes are durably on disk.
5. Update `upload_sessions.durable_offset` in PostgreSQL and commit the transaction.
6. Only after PostgreSQL commits `durable_offset`, return the chunk acknowledgement.

Recovery rules:
- If the server crashes **before** PostgreSQL commits `durable_offset`, PostgreSQL stays at the prior `durable_offset` and the retry safely overwrites/reconciles from that offset.
- If the staging file is **missing or corrupt** (e.g., PostgreSQL records a `durable_offset` but staging bytes are absent or damaged), do not pretend those bytes exist—reset/recreate staging and restart cleanly from offset `0`.
- Full-file size and SHA-256 verification at `FinalizeUpload` acts as the end-to-end integrity safety net.

---

## 3. Upload-Session Lifecycle and Promotion

### 3.1 Session states

Session states are:

```text
RECEIVING ──▶ STAGED ──▶ COMMITTED
```

With terminal states:
- `REJECTED` (permanent validation/policy failure)
- `EXPIRED` (session exceeded permitted lifetime)

`PROMOTING` and `OBJECT_STORED` are **not** separate session states; promotion progress and transient retries are tracked via retry columns on `upload_sessions`, and promotion ownership is enforced by a PostgreSQL advisory lock without leases or lease fencing.

### 3.2 Promotion ownership, object immutability, and generation ordering

- **Single promotion owner via advisory lock:** Acquire a PostgreSQL advisory lock around the promotion loop so only one promotion owner executes at a time across processes; promotion is idempotent end to end, so lease fencing is not required.
- **Object immutability:** Use a deterministic content-addressed key derived from validated content identity:

```text
objects/sha256/ab/cd/abcdef...<full-sha256>
```

  Enforce object immutability/existence (such as conditional creation where supported, or checking existence/size/checksum before reusing/writing) and verify expected properties before committing the ledger row. Never build object keys from untrusted client path strings or expose S3 credentials to agents.
- **Observation generation ordering:** Append-only `ingested_versions` preserves full history, while current version state for `(source_id, rel_path)` only advances when the incoming `observation_generation` is higher than the current committed generation for that path.
- **Commit-time authorization:** Inside the final commit transaction, re-verify that the agent is still `ACTIVE` and owns the enabled source; reject/abort commit if suspended or revoked.

### 3.3 Storage/database commit sequence

1. `OpenOrResumeUpload` creates or resumes the `upload_sessions` row (`RECEIVING`) and checks staging; returns `durable_offset` (or `0` if staging was missing/corrupt, or already-committed result if already committed).
2. `UploadChunk` (serialized per session) writes chunks to the staging file, calls `fsync`, updates `durable_offset` in PostgreSQL, and returns `durable_offset`.
3. `FinalizeUpload` verifies staged file size and full SHA-256, transitions the session to `STAGED`, and wakes the advisory-lock promotion loop (or returns current state if already `COMMITTED` when polled/retried).
4. The advisory-lock promotion loop picks the next eligible `STAGED` session, uploads to S3 with immutability enforcement and upload-time size/checksum verification, and in a PostgreSQL transaction (after re-checking auth/status) appends the `ingested_versions` row, updates current generation tracking if newer, and marks the session `COMMITTED`.
5. Retrying `FinalizeUpload` while promotion is in progress is idempotent and pollable until `COMMITTED`.

---

## 4. Central PostgreSQL Schema (v0.1)

`document` and `document_version` tables are dropped for v0.1; the central ledger table is `ingested_versions` with `observation_generation`.

```sql
CREATE TABLE agents (
    agent_id          TEXT PRIMARY KEY,
    name              TEXT NOT NULL,
    status            TEXT NOT NULL CHECK (status IN ('ACTIVE', 'SUSPENDED', 'REVOKED')),
    credential_hash   TEXT NOT NULL,
    last_seen_at      TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE sources (
    source_id          TEXT PRIMARY KEY,
    agent_id           TEXT NOT NULL REFERENCES agents(agent_id),
    root_path_label    TEXT NOT NULL,
    enabled            BOOLEAN NOT NULL DEFAULT TRUE,
    scan_interval_sec  INTEGER NOT NULL DEFAULT 300,
    max_file_bytes     BIGINT NOT NULL DEFAULT 10737418240,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (agent_id, source_id)
);

CREATE TABLE upload_sessions (
    session_id             UUID PRIMARY KEY,
    agent_id               TEXT NOT NULL,
    source_id              TEXT NOT NULL,
    rel_path               TEXT NOT NULL,
    observation_generation BIGINT NOT NULL DEFAULT 0,
    expected_sha256        CHAR(64) NOT NULL,
    total_size_bytes       BIGINT NOT NULL CHECK (total_size_bytes >= 0),
    durable_offset         BIGINT NOT NULL DEFAULT 0 CHECK (durable_offset >= 0),
    source_mtime_ns        BIGINT NOT NULL,
    source_ctime_ns        BIGINT NOT NULL,
    staging_key            TEXT NOT NULL,
    state                  TEXT NOT NULL CHECK (
        state IN ('RECEIVING', 'STAGED', 'COMMITTED', 'REJECTED', 'EXPIRED')
    ),
    retry_count            INTEGER NOT NULL DEFAULT 0,
    next_retry_at          TIMESTAMPTZ,
    last_attempt_at        TIMESTAMPTZ,
    last_error_code        TEXT NOT NULL DEFAULT '',
    last_error_message     TEXT NOT NULL DEFAULT '',
    expires_at             TIMESTAMPTZ NOT NULL,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (agent_id, source_id)
        REFERENCES sources(agent_id, source_id),
    UNIQUE (agent_id, source_id, rel_path, expected_sha256, total_size_bytes)
);

CREATE INDEX idx_upload_sessions_promote
    ON upload_sessions(state, next_retry_at, created_at)
    WHERE state = 'STAGED';

CREATE TABLE content_objects (
    content_sha256     CHAR(64) PRIMARY KEY,
    size_bytes         BIGINT NOT NULL CHECK (size_bytes >= 0),
    object_key         TEXT NOT NULL UNIQUE,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE ingested_versions (
    version_id             UUID PRIMARY KEY,
    session_id             UUID REFERENCES upload_sessions(session_id),
    agent_id               TEXT NOT NULL,
    source_id              TEXT NOT NULL,
    rel_path               TEXT NOT NULL,
    observation_generation BIGINT NOT NULL DEFAULT 0,
    content_sha256         CHAR(64) NOT NULL REFERENCES content_objects(content_sha256),
    size_bytes             BIGINT NOT NULL CHECK (size_bytes >= 0),
    source_mtime_ns        BIGINT NOT NULL,
    source_ctime_ns        BIGINT NOT NULL,
    committed_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (agent_id, source_id)
        REFERENCES sources(agent_id, source_id)
);

CREATE INDEX idx_ingested_versions_lookup
    ON ingested_versions(source_id, rel_path, observation_generation DESC, committed_at DESC);
```

---

## 5. Lifecycle Events and Transactional Outbox

### 5.1 Lifecycle events and tombstones (M4)

Lifecycle events, tombstones, and move detection are **moved to M4** and are not required for the v0.1 ingestion vertical slice. When implemented in M4, events use stable event IDs and idempotent server persistence.

### 5.2 Transactional outbox (M6)

The transactional outbox **stays at M6** and is introduced only when a real downstream delivery requirement exists. When enabled, the PostgreSQL transaction committing `ingested_versions` also inserts the outbox row (`FOR UPDATE SKIP LOCKED` relay, at-least-once delivery, idempotent consumers).
