# 02 — System Architecture and Data Model

## 1. High-Level Architecture

```text
                    CUSTOMER NETWORK
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│   Local Directory / POSIX Filesystem                        │
│              │                                              │
│              ▼                                              │
│   ┌─────────────────────────────────────────────────────┐   │
│   │                 Magnetar Edge Agent                 │   │
│   │                                                     │   │
│   │  Scan-First Scanner (fsnotify added post-scan)      │   │
│   │                 │                                    │   │
│   │                 ▼                                    │   │
│   │   Safe Open (reject symlinks / skip non-UTF-8)       │   │
│   │                 │                                    │   │
│   │                 ▼                                    │   │
│   │        Bounded SHA-256 Hasher (+ generation)        │   │
│   │                 │                                    │   │
│   │                 ▼                                    │   │
│   │       SQLite Local State (files, uploads)           │   │
│   │                 │                                    │   │
│   │                 ▼                                    │   │
│   │        Bounded Upload Workers                         │   │
│   └─────────────────┬───────────────────────────────────┘   │
│                     │                                       │
└─────────────────────┼───────────────────────────────────────┘
                      │ Outbound TLS connection
                      │ TCP 443 (gRPC / HTTP/2)
                      ▼
             MAGNETAR CENTRAL PLATFORM
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌──────────────────────┐   ┌────────────────────────────┐  │
│  │ Auth & Config/Status │   │ Ingestion API              │  │
│  │                      │   │                            │  │
│  │ Operator credentials │   │ OpenOrResumeUpload         │  │
│  │ Auth & quota checks  │   │ UploadChunk (serialized,   │  │
│  │ Config/heartbeat poll│   │  fsync + PG durable_offset)│  │
│  └──────────┬───────────┘   │ FinalizeUpload (pollable)  │  │
│             │               └─────────────┬──────────────┘  │
│             │                             │                 │
│             └──────────────┬──────────────┘                 │
│                            ▼                                │
│                 ┌─────────────────────┐                      │
│                 │ PostgreSQL          │                      │
│                 │                     │                      │
│                 │ agents / sources    │                      │
│                 │ upload_sessions     │                      │
│                 │  (durable_offset)   │                      │
│                 │ ingested_versions   │                      │
│                 │  (generation)       │                      │
│                 │ content_objects     │                      │
│                 │ outbox_events (M6)  │                      │
│                 └──────────┬──────────┘                      │
│                            │                                │
│                            ▼                                │
│            Promotion Loop (PG Advisory Lock)                │
│                            │                                │
│                            ▼                                │
│                 ┌─────────────────────┐                      │
│                 │ S3-compatible store │                      │
│                 │ Immutable objects   │                      │
│                 └─────────────────────┘                      │
│                                                             │
└─────────────────────────────┬───────────────────────────────┘
                              │
                              ▼
                    DOWNSTREAM CONSUMERS
              Extraction / Indexing / Analytics / AI
```

### 1.1 Logical components

**Edge agent**
- Runs scan-first discovery over configured source roots (`fsnotify` added after scan correctness is proven).
- Validates paths safely beneath configured roots: rejects all symlinks and skips non-UTF-8 filenames with a health warning.
- Identifies stable candidate snapshots, assigns monotonic observation generations, and hashes content using bounded buffers/workers.
- Persists file and upload state in SQLite (`files` and `uploads` tables in v0.1).
- Uploads chunks through bounded workers over an outbound TLS connection.
- Reconciles local state and resumes from PostgreSQL `durable_offset` (or restarts from offset `0` if staging is missing or corrupt) after restarts and disconnections.

**Auth & control/status service**
- Authenticates agents using operator-issued credentials provisioned via server CLI in v0.1 (pre-enrollment token exchange in M5).
- Enforces agent status and source ownership/enabled checks on every RPC and inside commit transactions, with explicit `SUSPENDED` vs. `REVOKED` handling.
- Handles heartbeat/config polling (replaces persistent bidirectional management stream; revocation bound equals the poll interval).

**Ingestion API**
- Creates or resumes upload sessions (`OpenOrResumeUpload`), returning the PostgreSQL `durable_offset` (or restarting cleanly from offset `0` if staging is missing or corrupt).
- Serializes chunk writes per session (`UploadChunk`), validates offset/size, writes to the staging file, calls `fsync`, and updates `durable_offset` in PostgreSQL before returning progress.
- Verifies complete staged content against the expected size and full SHA-256 (`FinalizeUpload`), idempotently returning commit status when polled or retried.

**Promotion worker (PostgreSQL advisory-lock guarded single owner)**
- Acquires a PostgreSQL advisory lock so only one promotion worker/loop runs at a time across server instances, processing eligible `STAGED` sessions idempotently without needing distributed leases or lease fencing.
- Uploads staged bytes to S3-compatible object storage with immutability/existence enforcement and upload-time checksum/size checks.
- Commits the version record into `ingested_versions` (preserving append-only history and advancing current state only when the observation generation is newer) and transitions the session to `COMMITTED`.

**Central ledger (`ingested_versions` in PostgreSQL)**
- Authoritative append-only record of committed file versions identified by `(source_id, rel_path)`, content digest, and observation generation.
- Current state for `(source_id, rel_path)` follows observation generation ordering so a late-arriving older version never regresses a newer committed version.
- Never treats an unverified or unstaged object as committed.

**Object storage**
- Stores immutable content objects.
- Does not expose credentials to agents.
- Is accessed only by the central server in v0.1.

---

## 2. Identity and Content Model

A path alone is not a content version, and a transfer session is not a committed version. For v0.1, Magnetar drops separate `document` and `document_version` entities in favor of `(source_id, rel_path)`, a per-file observation generation, and `ingested_versions`.

### 2.1 Source identity

A `source_id` identifies a configured collection root.

A source belongs to an agent and has a stable server-issued ID and a configured root path stored and displayed with appropriate access controls.

### 2.2 File identity and observation generation

In v0.1, a file is identified by `(source_id, rel_path)` within a source, paired with a monotonic per-file observation `generation` (sequence):

- Separate `document` and `document_version` entities are **dropped** for v0.1.
- Each candidate observation of `(source_id, rel_path)` carries a monotonically increasing `observation_generation`.
- When `ingested_versions` records a commit, append-only history is preserved, while the **current** version for `(source_id, rel_path)` only advances when the incoming observation generation is newer than the current highest committed generation—preventing a slow/late-arriving older version from regressing a newer version that committed earlier.

### 2.3 Content identity (`content_objects` & `ingested_versions`)

- **Content digest & size:** SHA-256 (lowercase hex) and exact byte count.
- **Object key:** Deterministic and immutable, derived from validated content identity, with existence/immutability enforcement before commit.
- **Ledger (`ingested_versions`):** Append-only history of committed versions for `(source_id, rel_path)` referencing the immutable object/digest and `observation_generation`.

### 2.4 Observation & transfer identity (`upload_sessions`)

- An `upload_session` represents one upload attempt/session for a candidate `(source_id, rel_path, sha256, size)` and `observation_generation`.
- The natural key is `(source_id, rel_path, content_sha256, size_bytes)` (scoped to the authenticated agent/source).
- PostgreSQL persists `durable_offset` alongside session state (`RECEIVING -> STAGED -> COMMITTED`, plus terminal `REJECTED` and `EXPIRED`) and retry metadata.
