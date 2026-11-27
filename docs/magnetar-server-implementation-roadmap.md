# Magnetar Server Implementation Roadmap

This roadmap organizes the server implementation into six milestones. Implement each milestone incrementally, with focused tests and explicit acceptance criteria.

The server implementation must follow the agreed Magnetar architecture, repository structure, protocol semantics, and v0.1 scope. Do not introduce new infrastructure or redesign settled decisions without first reviewing the relevant specification.

## Repository structure

Use the folder and file structure specified in the Magnetar documentation. The following is the server-oriented view:

```text
magnetar/
├── cmd/
│   └── magnetar-server/
├── internal/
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
│   └── postgres/
├── deploy/
│   └── compose/
├── docs/
└── tests/
    ├── integration/
    └── failure/
```

This is a server-oriented outline, not permission to replace or restructure the complete repository layout specified in the project documents.

---

## Milestone 1 — Server foundation

**Objective:** Establish a clean, executable Go server foundation.

### Implementation

1. Initialize the Go module.
2. Create the prescribed directory structure.
3. Implement server configuration loading and validation.
4. Establish application lifecycle and graceful shutdown.
5. Configure structured logging.
6. Establish PostgreSQL connectivity.
7. Implement database migration execution.
8. Add health and readiness checks.
9. Establish the gRPC server and TLS configuration.

### Acceptance criteria

- Server starts from configuration.
- Invalid configuration fails clearly.
- PostgreSQL connection failures are handled correctly.
- Migrations execute successfully.
- Graceful shutdown works.
- The gRPC listener accepts TLS connections.

---

## Milestone 2 — Basic central ingestion

**Objective:** Successfully receive a file and commit an immutable ingested version.

### Implementation

1. Create the required PostgreSQL schema:
   - `agents`
   - `sources`
   - `upload_sessions`
   - `content_objects`
   - `ingested_versions`
2. Implement operator-issued agent credential provisioning through the server CLI.
3. Implement authentication and authorization middleware/interceptors.
4. Implement source ownership and enabled-state validation.
5. Implement `OpenOrResumeUpload`.
6. Implement basic staging-file creation and writes.
7. Implement `FinalizeUpload` with full-file SHA-256 and size verification.
8. Implement the object storage adapter.
9. Implement the promotion worker.
10. Implement the PostgreSQL ledger commit with observation-generation ordering.

### Acceptance criteria

- An authenticated agent can upload a valid file.
- The file reaches object storage.
- An immutable version record is committed.
- Invalid digests never commit.
- Unauthorized agents cannot access other agents' sources.
- Object storage failure cannot produce a committed ledger record.
- Repeated requests do not create duplicate logical commits.

---

## Milestone 3 — Reliable transfer and crash recovery

**Objective:** Make ingestion reliable under interruptions and failures.

### Implementation

1. Implement the chunked `UploadChunk` RPC.
2. Implement per-session in-process locking.
3. Implement staging-file write and `fsync` ordering.
4. Persist PostgreSQL `durable_offset` updates.
5. Implement exact retry and idempotency semantics.
6. Reject gaps, overlaps, and conflicting data.
7. Reconcile staging files after server restart.
8. Implement session expiration and cleanup.
9. Implement bounded retry and backoff.
10. Implement the exclusive ingestion-process ownership lock.

### Acceptance criteria

- Interrupted uploads resume from the server's durable offset.
- Lost acknowledgements are safely retried.
- Missing staging files restart from offset zero.
- Corrupted staging files cannot be committed.
- Different sessions can upload concurrently.
- Two ingestion processes cannot own the same staging filesystem.
- Server crashes do not corrupt committed data.

---

## Milestone 4 — Lifecycle events and tombstones

**Objective:** Track file lifecycle changes beyond new content versions.

### Implementation

1. Implement complete-scan tracking.
2. Implement missing-file confirmation.
3. Persist tombstones.
4. Define stable lifecycle event identifiers.
5. Implement server-side event deduplication.
6. Implement conservative move/rename detection.
7. Preserve version and location history.

### Acceptance criteria

- Incomplete scans never produce false deletions.
- Duplicate lifecycle events are idempotent.
- Lost acknowledgements can be recovered.
- Rename detection does not rely exclusively on inode identity.

---

## Milestone 5 — Multi-agent operations and control plane

**Objective:** Make Magnetar manageable across multiple agents.

### Implementation

1. Implement pre-enrollment token exchange.
2. Implement multi-agent provisioning.
3. Enforce source ownership.
4. Implement heartbeat and outbound configuration polling.
5. Implement versioned configuration delivery.
6. Implement configuration-application acknowledgements.
7. Enforce agent suspension and revocation.
8. Implement per-agent quotas and concurrency limits.
9. Expose operational metrics.

### Acceptance criteria

- Multiple agents can operate independently.
- One agent cannot access another agent's sources.
- Suspended and revoked agents cannot commit new versions.
- Configuration changes are safely applied.
- One agent cannot exhaust global resources.

---

## Milestone 6 — Downstream event delivery

**Objective:** Make committed versions consumable by downstream systems.

### Implementation

1. Implement a PostgreSQL transactional outbox.
2. Atomically commit version records and corresponding outbox events.
3. Implement bounded event-relay workers.
4. Implement at-least-once delivery.
5. Define retry and dead-letter policies.
6. Define the consumer idempotency contract.
7. Build a reference downstream consumer.

### Acceptance criteria

- Committed versions cannot lose their corresponding events.
- Relay crashes do not lose pending events.
- Duplicate delivery is safely handled.
- Downstream outages do not block ingestion.
- Dead-letter events can be inspected and recovered.

---

## Implementation workflow

Follow this workflow for every milestone:

1. **Understand:** Review the relevant specification and identify exactly what is being implemented.
2. **Design:** Agree on package responsibilities, interfaces, data flow, and failure cases.
3. **Implement:** Write small, focused pieces of Go code.
4. **Test:** Start with unit tests, then add integration and failure-injection tests where appropriate.
5. **Review:** Examine concurrency, resource management, security, correctness, and maintainability.
6. **Complete:** Verify the acceptance criteria before moving to the next milestone.

## Engineering constraints

- Implement in Go; avoid premature microservices.
- PostgreSQL is the authoritative server-side state store.
- Use persistent staging files for v0.1.
- Use S3-compatible storage for immutable final objects.
- Support one active ingestion instance per staging filesystem.
- Allow multiple concurrent upload sessions within that instance.
- Do not introduce Kafka, Redis, Temporal, or other unnecessary infrastructure.
- Do not build the management UI during these milestones.
- Do not introduce implementation shortcuts that violate the project specifications.

## First implementation target

Start with **Milestone 1 — Server foundation**.

The first task is to initialize the Go module and create the prescribed repository structure. Then implement configuration, application lifecycle, logging, PostgreSQL connectivity, migrations, health/readiness checks, and the gRPC/TLS server foundation.

The first end-to-end ingestion proof comes later: one file must travel from a local directory through the agent and server into durable central storage, survive interruptions, and become an immutable ingested version.
