# 01 — Overview and Scope

## 1. Executive Summary

Magnetar is a centrally managed, outbound-only file collection and ingestion platform.

Its primary responsibility is:

> Reliably discover files in customer-controlled storage, collect stable content versions, preserve an auditable record of what was observed and committed, and expose durable lifecycle events to downstream systems.

Magnetar is **not** responsible for document extraction, RAG, semantic search, AI orchestration, or two-way filesystem synchronization. Those capabilities belong to downstream consumers.

The initial product should solve one hard problem well: reliably moving files from customer networks into centrally managed object storage despite unreliable networks, process crashes, filesystem changes, and storage/database failure boundaries.

### 1.1 Core design principles

1. **Outbound-only connectivity:** Agents initiate connections to the central platform. Customer networks do not need inbound firewall openings.
2. **Server-owned truth:** The central ledger (`ingested_versions`) and session state in PostgreSQL decide whether a content version is committed. An agent's local SQLite state is a recovery aid, not authoritative proof of ingestion.
3. **Immutable content versions:** A committed version refers to exact bytes identified by a cryptographic digest, protected against overwrites and verified before ledger commitment.
4. **Separate identities and monotonic ordering:** Source location, file location `(source_id, rel_path)`, observation generation, content identity, and transfer-session identity are distinct concepts so late-arriving older observations never regress current state.
5. **At-least-once communication, idempotent effects:** Networks can lose requests or responses. Protocols and promotion workers must tolerate retries without duplicate logical commits or corrupted staging state.
6. **Bounded resource use:** Scanning, hashing, uploads, queues, and server-side staging must have explicit limits.
7. **Reconciliation over watcher trust:** Scan-first discovery and periodic reconciliation establish correctness; filesystem notifications (`fsnotify`) are added after scan correctness is proven to accelerate discovery, with periodic scans repairing missed events and overflow.
8. **Honest consistency guarantees:** Ordinary filesystem reads do not provide atomic snapshots. Magnetar detects many mutations but cannot guarantee snapshot isolation on a live, actively modified file without filesystem/application coordination.
9. **Incremental complexity:** Build and validate a single-agent vertical slice before fleet management and downstream event infrastructure.

---

## 2. Product Scope and Responsibility Boundary

### 2.1 Magnetar owns (v0.1 and planned milestones)

- Source registration and configuration.
- Edge-agent identity and authorization (operator-issued credentials via server CLI in v0.1; pre-enrollment token exchange in M5).
- Scan-first filesystem discovery and periodic reconciliation (`fsnotify` added after scan correctness is proven).
- Safe traversal beneath configured source roots (all symlinks rejected in v0.1; non-UTF-8 filenames skipped with a health warning).
- Stable-candidate detection and content hashing.
- Durable local work state in SQLite (`files`, `uploads` tables in v0.1).
- Reliable upload and transfer recovery (staging file `fsync` followed by PostgreSQL `durable_offset` update; restart from offset `0` if staging is missing or corrupt; `RECEIVING -> STAGED -> COMMITTED`).
- Server-side integrity verification (per-session serialized chunk writes, final full-file SHA-256 and size verification, and upload-time object checksum/size checks).
- Immutable object storage writes with existence/immutability enforcement.
- Central metadata and version ledger (`ingested_versions` with append-only history and per-file observation generation ordering).
- File lifecycle observations and tombstones (M4).
- Operational status, quotas, and agent suspension/revocation (enforced on operations and inside commit transactions; revocation bound equals the poll interval in M5).

### 2.2 Magnetar does not own

- Parsing office documents, PDFs, images, or source code.
- OCR, chunking, embedding generation, or vector indexing.
- RAG retrieval or AI-agent orchestration.
- Editing files at the source.
- Deleting customer files.
- Automatically deleting retained central objects when source files disappear.
- General-purpose two-way synchronization.

Downstream consumers may receive durable events and read committed content through controlled interfaces.

### 2.3 Component ownership boundaries (v0.1 baseline)

| Component | Owns |
|---|---|
| Edge agent | Scan-first discovery, symlink rejection, non-UTF-8 filename warning, candidate inspection + generation tracking, local SQLite state (`files`, `uploads`), transfer retries until staged, health reporting |
| Control / auth service | Operator-issued agent credentials (v0.1), source configuration, authorization checks on every RPC and inside commit transactions, suspension vs. revocation session handling |
| Ingestion service | Upload-session registration (`OpenOrResumeUpload`), per-session serialized chunk writes + `fsync` + PostgreSQL `durable_offset` commit (`UploadChunk`), restart from offset `0` if staging is missing/corrupt, full-content SHA-256 verification (`FinalizeUpload`) |
| Promotion workers | PostgreSQL advisory-lock guarded single promotion owner, idempotent promotion from staging to S3, object immutability/existence/checksum/size verification, final PostgreSQL ledger commitment (`ingested_versions`) with generation ordering |
| PostgreSQL | Authoritative agent/source metadata, session state (`RECEIVING`, `STAGED`, `COMMITTED`, `REJECTED`, `EXPIRED`) + `durable_offset` + retry columns, committed `ingested_versions` ledger, advisory locks |
| Staging filesystem | Temporary upload bytes for incomplete and promoting sessions (`fsync`ed before `durable_offset` update) |
| Object storage | Verified immutable content objects |

The agent owns transfer retries until all bytes are durably staged. The server/promotion workers (serialized via a PostgreSQL advisory lock) own idempotent promotion and commitment recovery after staging is complete. PostgreSQL and the staging file together drive server recovery; in-memory worker state is never authoritative.

### 2.4 Initial supported environment

The first implementation should target:

- Linux edge agents.
- Local filesystems with ordinary POSIX file semantics.
- A single configured source root per initial test deployment.
- Go agent and Go server.
- PostgreSQL for central metadata, `durable_offset`, and ledger (`ingested_versions`).
- S3-compatible object storage, with MinIO used for local development.
- gRPC over TLS for ingestion and control/status APIs.
- SQLite for durable agent-local state (`files`, `uploads`).

Network filesystems, unusual mount semantics, Windows, and filesystem snapshot integrations should be treated as compatibility work, not silently assumed to behave like local Linux filesystems.

---

## 3. Explicitly Deferred Work

Do not implement these as part of the v0.1 vertical slice:

- Document parsing, OCR, chunking, or embeddings.
- Vector database integration.
- RAG or AI orchestration.
- Two-way synchronization.
- Automatic deletion of central objects after source deletion.
- Move/rename correlation and lifecycle tombstones (moved to M4; not guaranteed across all filesystems).
- Pre-enrollment token exchange and full control plane (config versioning/ACKs, commands, suspend/revoke stream tracking) (moved to M5).
- Windows/macOS agents.
- Complex multi-tenant administration unless required by the first deployment.
- Direct-to-object-storage agent uploads.
- Multiple staging backends (S3 multipart staging is deferred; persistent server-side staging files are selected for v0.1).
- Transactional outbox (stays at M6, only when a downstream delivery requirement exists).
- Distributed scheduling or workflow orchestration frameworks.
- Premature database partitioning or microservice decomposition.

---

## 4. Final Architectural Position & Scope Freeze

Magnetar should remain a focused distributed ingestion system.

Do not add Redis, Temporal, Kafka, a distributed scheduler, multiple staging backends, or service decomposition without a demonstrated requirement. The v0.1 architecture deliberately uses PostgreSQL for central session state, `durable_offset`, advisory locking, and the `ingested_versions` ledger, SQLite for edge recovery (`files` and `uploads`), persistent staging files for v0.1 transfer durability, and S3-compatible storage for committed objects.

Its difficult engineering work is not the number of services or technologies involved. It is the correctness of the boundaries between:

- A changing filesystem and a candidate content snapshot (including observation generation ordering).
- An edge agent's local state and the central `ingested_versions` ledger.
- An unreliable network, `fsync`ed staging bytes, and PostgreSQL `durable_offset`.
- Object storage immutability/verification and PostgreSQL commitment (guarded by advisory lock and commit-time authorization).
- At-least-once event delivery and idempotent downstream effects.
- Agent identity and authorization across operations and commit boundaries.

The first objective is not a complete platform. It is a narrow, demonstrably correct v0.1 vertical slice:

> One agent discovers a file via scan-first traversal, safely opens/hashes it with a monotonic observation generation, registers metadata (`OpenOrResumeUpload`), transfers chunks over an outbound authenticated connection with `fsync` + `durable_offset` persistence, and the server verifies, promotes under a PostgreSQL advisory lock with object immutability checks, and commits an immutable object and `ingested_versions` record. The workflow remains correct under file mutation, out-of-order observation commits, network interruption, process crashes, lost acknowledgements, and suspension/revocation.

Once that works and is covered by failure-injection tests, expand the system deliberately.
