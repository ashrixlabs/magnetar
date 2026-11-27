# Magnetar Server Development Roadmap

**Target:** Magnetar Server v0.1  
**Approach:** Incremental implementation, one milestone at a time, with tests and explicit acceptance criteria.

This roadmap covers the central Magnetar server. The edge agent is a separate application and has its own implementation plan.

## 1. Server repository structure

The following is the target repository structure. It is a guide, not a requirement to create every directory immediately. Introduce packages when their responsibilities become concrete.

```text
magnetar/
├── cmd/
│   ├── magnetar-server/
│   │   └── main.go
│   └── magnetar-agent/
│       └── main.go
│
├── internal/
│   ├── server/
│   │   ├── server.go
│   │   ├── config.go
│   │   └── lifecycle.go
│   │
│   ├── agent/
│   │   ├── agent.go
│   │   ├── config.go
│   │   └── lifecycle.go
│   │
│   ├── management/
│   │   ├── service.go
│   │   ├── registration.go
│   │   ├── heartbeat.go
│   │   └── configuration.go
│   │
│   ├── ingestion/
│   │   ├── service.go
│   │   ├── upload.go
│   │   ├── chunk_processor.go
│   │   ├── finalizer.go
│   │   └── promotion/
│   │       ├── service.go
│   │       └── worker.go
│   │
│   ├── background/
│   │   ├── recovery.go
│   │   ├── cleanup.go
│   │   ├── reconciliation.go
│   │   └── outbox_dispatcher.go
│   │
│   ├── repository/
│   │   ├── interfaces.go
│   │   └── postgres/
│   │       ├── connector.go
│   │       ├── source.go
│   │       ├── upload.go
│   │       ├── ingested_version.go
│   │       └── outbox.go
│   │
│   ├── storage/
│   │   └── s3/
│   │       └── storage.go
│   │
│   ├── transport/
│   │   ├── grpc/
│   │   │   ├── server.go
│   │   │   ├── interceptor.go
│   │   │   ├── management_handler.go
│   │   │   └── ingestion_handler.go
│   │   └── http/
│   │       ├── server.go
│   │       ├── routes.go
│   │       ├── middleware.go
│   │       ├── handlers/
│   │       └── ui/
│   │           └── dist/
│   │
│   └── auth/
│       ├── credentials.go
│       └── identity.go
│
├── api/
│   ├── proto/
│   │   └── magnetar/
│   │       └── v1/
│   │           ├── management.proto
│   │           └── ingestion.proto
│   └── gen/
│       └── go/
│           └── magnetar/
│               └── v1/
│                   └── generated protobuf files
│
├── web/
│   ├── src/
│   ├── public/
│   ├── package.json
│   └── build configuration
│
├── migrations/
│   ├── 000001_initial_schema.up.sql
│   └── 000001_initial_schema.down.sql
│
├── configs/
│   └── magnetar.example.yaml
│
├── deploy/
│   ├── docker/
│   └── systemd/
│
├── scripts/
│   ├── generate-proto.sh
│   ├── build.sh
│   └── test-integration.sh
│
├── docs/
│   ├── architecture/
│   ├── server/
│   ├── agent/
│   └── protocol/
│
├── test/
│   └── integration/
│
├── go.mod
├── go.sum
├── Makefile
├── .gitignore
├── LICENSE
└── README.md
```

### Package responsibilities

| Package | Responsibility |
|---|---|
| `cmd/magnetar-server` | Server executable entry point |
| `internal/server` | Composition root, configuration and lifecycle |
| `internal/management` | Connector registration, heartbeat and configuration |
| `internal/ingestion` | Upload sessions, chunks and finalization |
| `internal/ingestion/promotion` | Verified content promotion and committed-version workflow |
| `internal/background` | Recovery, cleanup, reconciliation and outbox delivery |
| `internal/repository` | Persistence contracts and PostgreSQL implementations |
| `internal/storage/s3` | S3-compatible object storage adapter |
| `internal/transport/grpc` | Agent-facing gRPC transport and handlers |
| `internal/transport/http` | Optional operator API and static UI serving |
| `internal/auth` | Credential verification and authenticated identity |
| `api/proto` | Versioned protocol definitions |
| `api/gen/go` | Generated Go protobuf and gRPC code |
| `web` | Management UI source |
| `migrations` | Versioned database schema changes |

**Dependency rule:** transport handlers call application services. Application services depend on contracts, not on gRPC or HTTP types. PostgreSQL and S3 are infrastructure implementations. The `server` package wires the components together.

Keep one Go module for now. Keep implementation packages under `internal/`; do not create a `pkg/` directory without a real external-consumer requirement.

---

## 2. Development milestones

## Phase 1 — Server foundation

### M1. Project foundation and server lifecycle

**Scope**
- Establish the server directory structure.
- Implement `cmd/magnetar-server/main.go`.
- Implement configuration loading, defaults and validation.
- Establish the `Server` composition root.
- Implement startup and graceful shutdown.
- Add structured logging, signal handling and context propagation.
- Ensure partially initialized resources are closed on startup failure.

**Primary files**
```text
cmd/magnetar-server/main.go
internal/server/server.go
internal/server/config.go
internal/server/lifecycle.go
```

**Acceptance criteria**
- Server starts with valid configuration.
- Invalid configuration fails with actionable errors.
- SIGINT and SIGTERM trigger graceful shutdown.
- Shutdown does not abruptly terminate active operations.
- Initialization failures do not leak already-opened resources.
- Unit tests cover configuration validation and lifecycle behavior.

### M2. PostgreSQL infrastructure

**Scope**
- Configure PostgreSQL connection management and pool limits.
- Add a migration mechanism.
- Define the initial schema and database constraints.
- Define repository contracts.
- Implement PostgreSQL repositories for connectors, sources, upload sessions, ingested versions and outbox events.

**Primary files**
```text
internal/repository/interfaces.go
internal/repository/postgres/connector.go
internal/repository/postgres/source.go
internal/repository/postgres/upload.go
internal/repository/postgres/ingested_version.go
internal/repository/postgres/outbox.go
migrations/
```

**Acceptance criteria**
- Server connects to PostgreSQL.
- Migrations apply in order and support the chosen rollback policy.
- Database constraints enforce important invariants.
- Repository integration tests run against a real PostgreSQL instance.
- Connection pools close cleanly.

**Design note:** migrations should be an explicit deployment or startup operation. Do not make schema mutation an accidental side effect of constructing every service.

### M3. S3 storage infrastructure

**Scope**
- Initialize an S3-compatible client.
- Configure endpoint, bucket, region and credentials.
- Implement object upload, retrieval and existence checks.
- Use deterministic object keys derived from content SHA-256.
- Define timeouts, error handling and retry boundaries.

**Primary files**
```text
internal/storage/s3/storage.go
```

**Acceptance criteria**
- Server connects to the configured object store.
- It can upload and retrieve an object.
- Repeated writes to the same content key are handled safely.
- Storage failures are returned with useful error context.
- Credentials and secret configuration are never logged.

**Milestone outcome:** the server can connect to its two primary infrastructure dependencies: PostgreSQL and S3.

---

## Phase 2 — Communication and management

### M4. Protobuf definitions and gRPC transport

**Scope**
- Define `ManagementService` and `IngestionService`.
- Define the v0.1 RPC messages and semantics.
- Generate Go protobuf and gRPC code.
- Implement the gRPC server and service registration.
- Configure TLS for the chosen deployment topology.
- Add interceptors for authentication, logging and request handling.

**Primary files**
```text
api/proto/magnetar/v1/management.proto
api/proto/magnetar/v1/ingestion.proto
api/gen/go/magnetar/v1/
internal/transport/grpc/server.go
internal/transport/grpc/interceptor.go
internal/transport/grpc/management_handler.go
internal/transport/grpc/ingestion_handler.go
```

**Acceptance criteria**
- gRPC server starts and generated clients can connect.
- TLS works in the intended deployment configuration.
- RPC errors map consistently to gRPC status codes.
- Handlers contain no direct SQL or S3 operations.
- Protocol generation is reproducible.

### M5. Connector authentication and registration

**Scope**
- Implement operator-issued connector credentials.
- Store credential verifiers rather than plaintext credentials.
- Implement connector registration.
- Establish authenticated connector identity for subsequent RPCs.
- Enforce ownership checks on connector-scoped operations.
- Reject invalid, expired or otherwise unauthorized credentials according to the v0.1 policy.

**Primary files**
```text
internal/auth/credentials.go
internal/auth/identity.go
internal/management/service.go
internal/management/registration.go
```

**Acceptance criteria**
- Valid credentials can register a connector.
- Invalid credentials are rejected.
- Connector identity is derived from authenticated context, not trusted from a request field.
- A connector cannot access another connector's resources by guessing an ID.
- Secrets are not stored or logged in plaintext.

### M6. Management service

**Scope**
- Implement heartbeat RPC.
- Track connector status and last-seen information.
- Implement configuration retrieval.
- Manage configuration revisions.
- Persist management state.

**Primary files**
```text
internal/management/service.go
internal/management/heartbeat.go
internal/management/configuration.go
```

**Acceptance criteria**
- Registered connectors can send heartbeats.
- Last-seen timestamps are updated.
- Connectors can retrieve their assigned configuration.
- Configuration revisions are consistent.
- Unregistered or unauthorized connectors cannot access protected operations.

**Milestone outcome:** an agent can register, authenticate, send heartbeats and retrieve its assigned configuration.

---

## Phase 3 — Ingestion engine

### M7. Upload session management

**Scope**
- Implement `OpenOrResumeUpload`.
- Create and persist upload sessions.
- Validate source, relative path, file size and SHA-256.
- Associate uploads with the authenticated connector.
- Track `observation_generation`.
- Return the server's durable upload offset.
- Make repeated requests idempotent under the defined session rules.

**Primary files**
```text
internal/ingestion/service.go
internal/ingestion/upload.go
internal/repository/postgres/upload.go
```

**Acceptance criteria**
- New uploads create valid sessions.
- Repeated requests resume the appropriate existing session.
- Connectors cannot access another connector's upload.
- Older observations cannot overwrite newer committed versions.
- Upload state survives server restarts.

### M8. Resumable chunk processing

**Scope**
- Implement `UploadChunk`.
- Validate chunk size, offset and integrity.
- Serialize writes per upload session.
- Enforce global chunk concurrency limits.
- Bound staging storage and resource usage.
- Persist chunks durably before acknowledging them.
- Implement exact retry handling.
- Reject gaps and conflicting writes.
- Return `RESOURCE_EXHAUSTED` when admission limits are reached.

**Primary files**
```text
internal/ingestion/chunk_processor.go
internal/transport/grpc/ingestion_handler.go
```

**Acceptance criteria**
- A chunk is persisted before its acknowledgement is returned.
- PostgreSQL `durable_offset` never advances ahead of durable staged data.
- Exact duplicate chunks are handled safely.
- Conflicting chunks and gaps are rejected.
- Interrupted transfers resume from the last committed durable offset.
- Concurrent uploads cannot exceed configured limits.
- Cancellation and disk-full behavior are tested.

**Critical durability sequence**
1. Write the chunk to staging.
2. `fsync` the staging file.
3. If a staging file was newly created, sync its parent directory as required by the durability design.
4. Commit the new `durable_offset` in PostgreSQL.
5. Acknowledge the chunk.

The implementation must preserve this ordering. Test crashes between each step.

---

## Phase 4 — Finalization and durability

### M9. Finalization and content verification

**Scope**
- Implement `FinalizeUpload`.
- Verify upload completeness.
- Verify the full-file SHA-256.
- Enforce valid upload state transitions.
- Prevent concurrent finalization of the same session.
- Mark verified content as eligible for promotion.
- Handle missing or corrupted staging data.

**Primary files**
```text
internal/ingestion/finalizer.go
```

**Acceptance criteria**
- Incomplete uploads cannot be finalized.
- Incorrect content hashes are rejected.
- Duplicate finalization requests are safe.
- Interrupted finalization can be recovered.
- Unverified content cannot reach the committed ledger.

### M10. Content promotion and committed ledger

**Scope**
- Implement a bounded promotion worker pool.
- Use database-backed promotion claims and leases.
- Promote verified content into S3.
- Commit the ingested version in PostgreSQL.
- Make promotion retries idempotent.
- Handle orphaned objects and partial success.

**Primary files**
```text
internal/ingestion/promotion/service.go
internal/ingestion/promotion/worker.go
internal/repository/postgres/ingested_version.go
```

**Acceptance criteria**
- Verified content is promoted into S3.
- Committed versions are recorded in PostgreSQL.
- Duplicate promotion attempts do not create duplicate logical versions.
- Worker crashes do not permanently strand jobs.
- Multiple server instances coordinate claims through PostgreSQL.
- S3 success followed by PostgreSQL failure is recoverable.

**Important constraint:** S3 and PostgreSQL do not share an atomic transaction. Use deterministic object keys, idempotent promotion, durable database state and reconciliation.

**v0.1 RPC contract:** `FinalizeUpload` reports success only after the version is committed. An internal worker may perform promotion, but queued work must not be presented to the agent as completed ingestion. If the RPC is cancelled after durable work has been scheduled, recovery must still be able to complete it.

---

## Phase 5 — Background operations and management interface

### M11. Recovery, cleanup, reconciliation and event delivery

**Scope**
- Recover interrupted uploads and promotions.
- Clean expired sessions and abandoned staging data.
- Reconcile PostgreSQL metadata against S3 objects.
- Dispatch lifecycle events from the transactional outbox.
- Add bounded batches, retry policies and observability.

**Primary files**
```text
internal/background/recovery.go
internal/background/cleanup.go
internal/background/reconciliation.go
internal/background/outbox_dispatcher.go
```

**Acceptance criteria**
- Interrupted operations recover after server restart.
- Expired sessions are cleaned safely.
- Active uploads are never deleted by cleanup.
- Missing objects and orphaned objects can be detected.
- A committed version and its outbox event are written in the same PostgreSQL transaction.
- Event delivery retries without losing committed events.
- Duplicate event delivery is handled by an idempotency strategy or documented at-least-once semantics.

### M12. HTTP management API, UI and production hardening

**Scope**
- Add an optional HTTP server.
- Implement operator authentication and authorization.
- Implement the management API.
- Serve the static React management UI.
- Add connector, source and ingestion visibility.
- Add health and readiness endpoints.
- Add metrics and operational observability.

**Primary files**
```text
internal/transport/http/server.go
internal/transport/http/routes.go
internal/transport/http/middleware.go
internal/transport/http/handlers/
internal/transport/http/ui/dist/
web/
```

**Acceptance criteria**
- HTTP can be disabled through configuration.
- HTTP and gRPC can run independently.
- Operator authentication is separate from agent authentication.
- Every protected API endpoint enforces authorization.
- UI assets are served correctly.
- Health and readiness reflect actual dependency state.
- Metrics expose ingestion throughput, latency, failures and resource utilization.
- HTTP binds only to the intended interface, especially when deployed behind a reverse proxy.

---

## 3. Milestone dependency sequence

```text
M1 — Project foundation and lifecycle
 ├── M2 — PostgreSQL infrastructure
 └── M3 — S3 storage infrastructure
          |
M4 — Protobuf and gRPC transport
          |
M5 — Connector authentication and registration
          |
M6 — Management service
          |
M7 — Upload session management
          |
M8 — Resumable chunk processing
          |
M9 — Finalization and content verification
          |
M10 — Promotion and committed ledger
          |
M11 — Recovery, cleanup, reconciliation and events
          |
M12 — HTTP API, UI and production hardening
```

M2 and M3 can be developed in parallel after M1. The rest should follow their functional dependencies. Some tests and design work can overlap, but don't skip the acceptance criteria of a milestone.

---

## 4. Engineering workflow for every milestone

Use the same workflow throughout implementation:

1. **Design:** agree on responsibilities, dependencies, interfaces and failure behavior.
2. **Implement:** work file by file; avoid generating large amounts of unreviewed code.
3. **Unit test:** test local logic and edge cases.
4. **Integration test:** test real infrastructure boundaries where relevant.
5. **Review:** inspect concurrency, crash consistency, authorization and resource limits.
6. **Verify:** run tests and inspect actual behavior.
7. **Document:** update architecture decisions only when implementation reveals a justified change.

Do not mark a milestone complete just because its files compile. Its acceptance criteria must be demonstrated.

## 5. Cross-cutting failure and security tests

Build these tests alongside the relevant milestones, not at the end:

- Process crash during chunk persistence.
- Crash after staging `fsync` but before PostgreSQL offset commit.
- Crash after S3 upload but before PostgreSQL ledger commit.
- Duplicate and out-of-order chunk requests.
- Concurrent finalization attempts.
- Connector authentication and authorization failures.
- Database and S3 outages.
- Expired promotion leases.
- Server restart during active ingestion.
- Older observations arriving after newer observations.
- Disk exhaustion and staging-capacity exhaustion.
- Queue saturation and concurrency-limit enforcement.
- Graceful shutdown while RPCs and background jobs are active.
- Duplicate lifecycle-event delivery.

## 6. Key implementation rules

1. **PostgreSQL owns authoritative server state.** Agent SQLite is a local recovery aid, not the server's source of truth.
2. **Acknowledge only durable chunks.** The staging write and required sync must precede the PostgreSQL durable-offset commit, which must precede the RPC acknowledgement.
3. **Use database coordination for cross-replica claims.** Process-local mutexes and semaphores do not coordinate multiple server instances.
4. **Treat S3 and PostgreSQL as non-transactional together.** Design promotion for partial success and retries.
5. **Keep transport adapters thin.** gRPC and HTTP handlers translate requests and call application services.
6. **Separate agent and operator trust domains.** Agent credentials must not authorize operator API access.
7. **Bound resource consumption.** Bound concurrent chunks, finalizations, promotion workers, queues, staging bytes, file sizes, request durations and retries.
8. **Keep the v0.1 scope disciplined.** Do not introduce features outside the agreed product boundary without an explicit design decision.

## 7. Definition of the first end-to-end server proof

Before considering the server's core ingestion path complete, demonstrate this flow using a simulated gRPC client:

1. Authenticate a connector.
2. Open an upload session.
3. Upload a file in chunks.
4. Interrupt the transfer and resume from the durable offset.
5. Finalize and verify the full SHA-256.
6. Promote the content into S3.
7. Commit the ingested version in PostgreSQL.
8. Persist and dispatch the corresponding lifecycle event.
9. Restart the server during an interrupted operation and demonstrate recovery.

This is the first meaningful end-to-end proof that Magnetar's central ingestion design works.

## 8. Milestone checklist

- [ ] M1 — Project foundation and server lifecycle
- [ ] M2 — PostgreSQL infrastructure
- [ ] M3 — S3 storage infrastructure
- [ ] M4 — Protobuf definitions and gRPC transport
- [ ] M5 — Connector authentication and registration
- [ ] M6 — Management service
- [ ] M7 — Upload session management
- [ ] M8 — Resumable chunk processing
- [ ] M9 — Finalization and content verification
- [ ] M10 — Content promotion and committed ledger
- [ ] M11 — Recovery, cleanup, reconciliation and event delivery
- [ ] M12 — HTTP management API, UI and production hardening

---

**Recommended starting point:** M1 — Project foundation and server lifecycle. Complete and test it before moving on to PostgreSQL.
