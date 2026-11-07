# Implementation Roadmap

**Path:** `06-implementation/implementation-roadmap.md`  
**Version:** 0.1  
**Status:** Draft

---

## 1. Purpose

This document defines the implementation sequence for V1 of the platform.

It translates the architecture and design documents into:

- Implementation phases.
- Engineering milestones.
- Component dependencies.
- Deliverables.
- Acceptance criteria.
- Testing requirements.
- Performance validation.
- Release readiness criteria.

The roadmap prioritizes a small, reliable system over premature distribution and operational complexity.

The initial implementation should be deployable on a single machine using Docker Compose, while preserving boundaries that allow individual components to scale independently later.

## 2. Implementation principles

### 2.1 Build vertical slices

Do not implement every database table, API, worker, and connector feature independently before integrating them.

Instead, implement complete workflows.

For example:

1. A connector discovers a file.
2. It creates a document record through the platform.
3. It uploads the file.
4. The gateway stores it.
5. PostgreSQL records the version and processing job.
6. A worker claims the job.
7. The worker extracts and embeds the document.
8. Qdrant stores vectors.
9. The retrieval API returns relevant results.

This gives us an end-to-end working system early.

### 2.2 Keep deployment simple

Initial deployment:

- One PostgreSQL instance.
- One MinIO instance.
- One Qdrant instance.
- One management/ingestion application deployment, with logical boundaries in code.
- One scheduler/recovery process, initially part of an existing Go service.
- One or more Python workers.
- One connector running locally.

No Kubernetes requirement.

No Redis requirement.

No Temporal requirement.

No message broker requirement.

### 2.3 Prioritize correctness before throughput

The first implementation must establish:

- Correct tenant ownership.
- Durable upload behavior.
- Reliable job claiming.
- Idempotent processing.
- Safe document handling.
- Correct processing-version publication.
- Recoverable failures.

Performance optimization comes after the correctness baseline.

### 2.4 Every phase must leave behind evidence

Each milestone should produce:

- Source code.
- Automated tests.
- Documentation updates.
- A reproducible local environment.
- Logs and metrics.
- A demonstration of expected behavior.
- Known limitations.

A component is not complete simply because its happy path works.

---

## 3. Implementation overview

<text color="secondary" size="sm">Suggested initial development sequence</text>

```mermaid
flowchart TD
    A["Phase 0: Repository and development environment"]
    B["Phase 1: PostgreSQL schema and domain model"]
    C["Phase 2: Ingestion gateway and object storage"]
    D["Phase 3: Job queue and recovery"]
    E["Phase 4: Python document processing"]
    F["Phase 5: Vector indexing and retrieval"]
    G["Phase 6: Edge connector"]
    H["Phase 7: Management plane and identity"]
    I["Phase 8: Security and reliability hardening"]
    J["Phase 9: Deployment and release"]

    A --> B --> C --> D --> E --> F
    B --> G
    C --> G
    F --> G
    G --> H
    H --> I
    F --> I
    I --> J
```

This is a dependency-oriented sequence, not a requirement to finish one entire component before starting another. In particular, connector development can proceed against a stable ingestion API contract.

## 4. Phase 0 — Repository and development environment

**Goal:** Establish the engineering foundation.

### Tasks

#### Repository structure

Proposed initial layout:

```text
project/
├── cmd/
│   ├── api/
│   └── scheduler/
├── internal/
│   ├── auth/
│   ├── config/
│   ├── connector/
│   ├── document/
│   ├── ingestion/
│   ├── jobs/
│   ├── management/
│   ├── storage/
│   └── telemetry/
├── migrations/
├── api/
│   └── openapi/
├── workers/
│   └── python/
├── connector/
│   ├── cmd/
│   └── internal/
├── deploy/
│   ├── compose/
│   └── config/
├── docs/
├── scripts/
├── Makefile
├── go.mod
└── README.md
```

Adjust package boundaries as implementation evidence emerges. Do not create packages merely to mirror every conceptual box in the architecture.

#### Development environment

Set up:

- Go toolchain.
- Python environment.
- PostgreSQL.
- MinIO.
- Qdrant.
- Docker Compose.
- Database migration tooling.
- Linter and formatter.
- Unit and integration test commands.

#### Engineering standards

Establish:

- Structured logging.
- Configuration validation.
- Graceful shutdown.
- Context cancellation.
- Error wrapping.
- Test conventions.
- CI workflow.
- Dependency management.

### Deliverables

- Repository initialized.
- Local dependencies start through one command.
- Database connectivity verified.
- Go and Python test commands documented.
- CI runs basic checks.

### Acceptance criteria

- A new developer can clone the repository and start the development environment.
- All services expose basic health checks.
- No secrets are committed.
- CI catches formatting and compilation errors.

---

## 5. Phase 1 — PostgreSQL schema and domain model

**Goal:** Establish the authoritative application state.

PostgreSQL is the source of truth for document ownership, version metadata, processing state, upload sessions, and jobs.

### Tasks

#### 5.1 Implement foundational entities

Start with:

- tenants
- users
- connectors
- connector_credentials or certificate metadata
- documents
- document_versions
- upload_sessions
- processing_versions
- processing_jobs

Add additional tables only when a workflow requires them.

#### 5.2 Implement relationships

Establish:

- Tenant ownership.
- Connector-to-tenant relationship.
- Document-to-tenant relationship.
- Document-version relationship.
- Upload-session ownership.
- Processing-version relationship.
- Processing-job relationship.

Use explicit foreign keys and unique constraints.

#### 5.3 Implement document version allocation

A logical document may have multiple immutable versions.

Version creation must be safe under concurrent uploads.

Do not rely on an unprotected sequence such as:

1. Read current version.
2. Add one.
3. Insert.

Use a transaction and appropriate locking or a database-generated allocation strategy.

#### 5.4 Implement migrations

Requirements:

- Versioned migrations.
- Forward migration tests.
- Constraints for valid states.
- Indexes for common queries.
- Explicit rollback policy.

#### 5.5 Implement repository layer

Create repositories for:

- Tenant operations.
- Connector operations.
- Document operations.
- Upload session operations.
- Processing job operations.

Keep SQL visible and understandable. Avoid premature generic repository abstractions.

### Deliverables

- Initial migrations.
- Domain types.
- Database repositories.
- Integration tests.
- Entity relationship documentation.

### Acceptance criteria

- Invalid ownership relationships are rejected.
- Document version allocation survives concurrent requests.
- Transactions preserve expected invariants.
- Migrations can create a fresh database.
- Repository tests run against real PostgreSQL.

---

## 6. Phase 2 — Ingestion gateway and object storage

**Goal:** Upload and durably commit a document version.

This is the first major end-to-end workflow.

### Tasks

#### 6.1 Implement upload session creation

The API should:

- Authenticate the connector or user.
- Resolve tenant ownership from authenticated identity.
- Validate requested metadata.
- Allocate an upload session.
- Define expiration and size limits.

#### 6.2 Implement streaming upload

The gateway should:

- Stream request data.
- Avoid loading entire documents into memory.
- Enforce maximum upload size.
- Calculate a checksum.
- Track bytes received.
- Handle client disconnects.
- Support cancellation.

#### 6.3 Implement object storage integration

Use MinIO locally and maintain an S3-compatible interface.

Store objects using immutable, server-generated keys.

Example:

```text
tenants/{tenant_id}/documents/{document_id}/versions/{version_id}/original
```

The actual key must be generated and validated by the server, not accepted directly from a client.

#### 6.4 Implement upload commit

The commit workflow must establish:

1. Upload ownership is valid.
2. The complete object exists.
3. Its expected size and checksum are verified.
4. The document version is recorded.
5. The processing job is inserted.
6. The PostgreSQL transaction commits.

Document version metadata and job creation should be in the same PostgreSQL transaction.

Object storage and PostgreSQL cannot share an ordinary atomic transaction. Implement reconciliation for partial failures.

#### 6.5 Implement idempotency

Repeated commit requests must not create multiple logical document versions or duplicate jobs.

### Deliverables

- Upload session API.
- Streaming upload endpoint.
- Object storage adapter.
- Commit workflow.
- Checksum verification.
- Upload integration tests.
- Orphan object reconciliation design.

### Acceptance criteria

- A file can be uploaded and retrieved internally.
- Gateway memory remains bounded for large uploads.
- Interrupted uploads can be resumed or safely restarted according to the supported protocol.
- Duplicate commits are safe.
- A PostgreSQL outage does not cause the API to falsely report a durable commit.
- Object storage and database inconsistencies can be detected and repaired.

---

## 7. Phase 3 — Job queue and recovery

**Goal:** Execute processing jobs reliably without introducing a separate broker.

Use PostgreSQL as the initial durable job queue.

### Tasks

#### 7.1 Implement job claiming

Use:

```sql
SELECT id
FROM processing_jobs
WHERE status = 'queued'
  AND available_at <= NOW()
ORDER BY priority DESC, available_at ASC
FOR UPDATE SKIP LOCKED
LIMIT 1;
```

The selection and transition to a leased state must occur within one short transaction.

A production claim query must also account for attempt limits, cancellation, tenant eligibility, and other applicable conditions.

#### 7.2 Implement lease management

Implement:

- Lease owner.
- Lease expiration.
- Heartbeat.
- Claim generation or fencing token.
- Conditional state updates.

Initial experimental values:

| Setting | Initial value |
|---|---:|
| Lease duration | 60 seconds |
| Heartbeat interval | 20 seconds |
| Maximum attempts | 5 |
| Base retry delay | 5 seconds |
| Maximum retry delay | 15 minutes |

These values are starting points, not universal production defaults.

#### 7.3 Implement retry behavior

Classify errors:

- Transient.
- Permanent.
- Resource limit.
- Invalid input.
- Cancellation.

Use exponential backoff with jitter.

#### 7.4 Implement scheduler recovery

The scheduler should:

- Find expired leases.
- Requeue eligible jobs.
- Mark exhausted jobs as failed.
- Detect inconsistent processing state.
- Reconcile document versions missing jobs.

#### 7.5 Implement worker coordination

Workers claim jobs from PostgreSQL and execute outside the claim transaction.

Never hold a row lock or database transaction throughout document processing.

### Deliverables

- Job repository.
- Claim implementation.
- Lease heartbeat.
- Retry policy.
- Recovery loop.
- Worker process skeleton.
- Failure-injection tests.

### Acceptance criteria

- Multiple workers cannot successfully claim the same current job lease.
- A worker crash does not permanently strand a job.
- Stale workers cannot overwrite newer PostgreSQL job state.
- Duplicate execution does not corrupt processing output.
- Retry storms are bounded.
- Queue state remains inspectable.

---

## 8. Phase 4 — Python document processing

**Goal:** Transform raw documents into structured text and chunks.

### Tasks

#### 8.1 Build the Python worker runtime

Implement:

- PostgreSQL job polling.
- Job claim integration.
- Lease heartbeat.
- Cancellation handling.
- Structured logging.
- Graceful shutdown.
- Bounded concurrency.

#### 8.2 Implement document retrieval

Workers should:

- Retrieve the object associated with the authorized job.
- Validate expected size and checksum where applicable.
- Store temporary files in controlled directories.
- Clean up temporary files after completion.

#### 8.3 Integrate Docling

Implement extraction for an initially limited set of document types.

Start with PDF and a small number of representative formats.

Capture:

- Extracted text.
- Page information.
- Layout information where useful.
- Extraction metadata.
- Processing errors.

Do not attempt to support every document format in the first release.

#### 8.4 Implement structure-aware chunking

Preserve useful document structure:

- Headings.
- Paragraphs.
- Tables where supported.
- Page references.
- Section hierarchy.

Avoid arbitrary character slicing as the only chunking strategy.

#### 8.5 Implement processing-version metadata

A processing version should identify the relevant extraction and embedding configuration.

At minimum, track:

- Extraction implementation/version.
- Chunking implementation/version.
- Embedding model and revision.
- Embedding dimensions.
- Relevant configuration fingerprint.

### Deliverables

- Python worker.
- Docling integration.
- Extraction output model.
- Chunking implementation.
- Processing-version metadata.
- Representative test documents.

### Acceptance criteria

- Supported documents produce structured extraction output.
- Unsupported or malformed documents fail safely.
- Processing is bounded by resource limits.
- Extraction results can be reproduced using recorded configuration.
- Worker retries do not create inconsistent processing state.

---

## 9. Phase 5 — Embeddings, Qdrant, and retrieval

**Goal:** Make processed documents searchable.

### Tasks

#### 9.1 Implement embeddings

Start with FastEmbed.

Record the embedding model and revision.

Do not silently change models while reusing an incompatible vector collection.

#### 9.2 Implement Qdrant integration

Define:

- Collection configuration.
- Vector dimensions.
- Distance metric.
- Payload schema.
- Deterministic point identifiers.

Each point should carry enough metadata for authorized filtering and result hydration, including tenant, document, document version, and processing version identifiers.

#### 9.3 Implement staged indexing

The processing version should remain unpublished until all required indexing operations succeed.

Use the PostgreSQL active processing-version pointer as the authoritative publication decision.

Do not expose partially indexed versions to retrieval.

#### 9.4 Implement retrieval API

Initial endpoints:

- Document listing.
- Document details.
- Document version listing.
- Semantic search.

Implement:

- Authentication.
- Tenant authorization.
- Processing-version eligibility.
- Bounded result limits.
- Timeouts.
- Metadata hydration.
- Error handling.

#### 9.5 Build retrieval evaluation

Create a representative evaluation dataset containing:

- Documents.
- Example questions.
- Expected relevant documents or passages.
- Known difficult queries.

Measure retrieval quality using appropriate metrics such as precision@k and recall@k.

A system returning plausible text is not necessarily retrieving the right information.

### Deliverables

- Embedding integration.
- Qdrant adapter.
- Indexing pipeline.
- Retrieval API.
- Retrieval evaluation dataset.
- Initial retrieval quality report.

### Acceptance criteria

- Processed documents produce searchable vectors.
- Retrieval is tenant-scoped.
- Only published processing versions are eligible.
- Reprocessing does not expose incomplete data.
- Search results include traceable document and page metadata where available.
- Retrieval quality has a measurable baseline.

---

## 10. Phase 6 — Edge connector

**Goal:** Synchronize files from a customer environment.

The connector should be developed against a stable ingestion and management API.

### Tasks

#### 10.1 Implement filesystem discovery

Start with a periodic scanner.

Add fsnotify as an optimization for faster change detection.

Periodic reconciliation remains authoritative.

#### 10.2 Implement file inspection

Collect:

- Relative path.
- File size.
- Modification time.
- File identity where available.
- SHA-256 checksum.

Handle files that change during hashing by detecting unstable reads and retrying.

#### 10.3 Implement SQLite state

Persist:

- Known files.
- Content fingerprints.
- Document identifiers.
- Version information.
- Upload progress.
- Synchronization status.

SQLite is local synchronization state, not the platform's authoritative document database.

#### 10.4 Implement synchronization

The connector should:

1. Discover changes.
2. Determine whether content changed.
3. Prepare an upload session.
4. Upload content.
5. Commit the upload.
6. Persist the resulting platform version.
7. Recover interrupted operations.

#### 10.5 Implement bounded concurrency

Use controlled worker pools for hashing and uploading.

Avoid launching an unbounded goroutine per file.

### Deliverables

- Connector executable.
- Filesystem scanner.
- File hasher.
- SQLite persistence.
- Upload coordinator.
- Retry and recovery logic.
- Connector integration tests.

### Acceptance criteria

- Initial scanning discovers existing files.
- Subsequent scans detect additions, modifications, and deletions.
- Restarting the connector does not lose synchronization state.
- Interrupted uploads recover safely.
- File changes during hashing do not silently produce incorrect versions.
- Network outages do not cause unbounded memory growth.

---

## 11. Phase 7 — Management plane and identity

**Goal:** Securely manage connector identity and desired configuration.

### Tasks

#### 11.1 Implement connector registration

Support:

- Enrollment.
- Connector identity.
- Tenant assignment.
- Revocation.
- Lifecycle state.

#### 11.2 Implement certificate lifecycle

Implement:

- Secure bootstrap.
- Certificate issuance.
- Certificate expiration.
- Rotation.
- Revocation.

Keep the certificate authority private key outside ordinary application services.

#### 11.3 Implement configuration management

Implement versioned configuration:

- Desired configuration.
- Applied configuration.
- Configuration revision.
- Validation.
- Acknowledgement.
- Rollback behavior.

#### 11.4 Implement heartbeat and health

Track:

- Last heartbeat.
- Connector version.
- Configuration revision.
- Basic health state.
- Last successful synchronization.

Do not interpret a missed heartbeat as proof that a connector has been permanently removed.

### Deliverables

- Connector registration API.
- Certificate lifecycle integration.
- Configuration distribution.
- Heartbeat endpoint.
- Connector management tests.

### Acceptance criteria

- Unknown connectors cannot authenticate.
- Revoked connectors cannot continue using revoked credentials.
- Configuration updates are versioned and acknowledged.
- A connector can recover from temporary management-plane unavailability.
- Tenant ownership is enforced for every management operation.

---

## 12. Phase 8 — Security and reliability hardening

**Goal:** Validate the system under adversarial inputs and realistic failures.

### Tasks

#### Security

- Cross-tenant authorization tests.
- Certificate revocation tests.
- Secret scanning.
- Dependency vulnerability scanning.
- Container image scanning.
- Worker filesystem isolation.
- Worker egress restrictions.
- Administrative authorization tests.
- Backup access tests.

#### Reliability

- PostgreSQL outage.
- MinIO outage.
- Qdrant outage.
- Worker termination.
- Gateway termination.
- Connector restart.
- Lease expiration.
- Stale worker completion.
- Duplicate upload.
- Processing-version publication failure.
- Disk exhaustion.
- Resource exhaustion.

#### Performance

Measure:

- Upload throughput.
- Gateway memory under concurrent uploads.
- Hashing throughput.
- Extraction time per document.
- Embedding throughput.
- Qdrant indexing throughput.
- Queue waiting time.
- End-to-end processing latency.
- Retrieval latency.
- Resource consumption per worker.

### Deliverables

- Security test report.
- Reliability test report.
- Performance baseline.
- Known-risk register.
- Updated operational runbooks.

### Acceptance criteria

- Critical security tests pass.
- Recovery behavior is demonstrated.
- Resource limits are effective.
- Performance bottlenecks are measured.
- Unresolved high-risk issues have explicit owners and release decisions.

---

## 13. Phase 9 — Deployment and release

**Goal:** Produce a reproducible, usable V1 deployment.

### Tasks

- Build production container images.
- Define production configuration.
- Configure persistent storage.
- Configure TLS and service authentication.
- Configure backups.
- Configure monitoring and dashboards.
- Add health checks.
- Document upgrade and rollback.
- Document recovery procedures.
- Publish installation instructions.

### Deliverables

- Versioned release artifacts.
- Docker Compose deployment.
- Configuration examples.
- Backup and restore procedures.
- Operational runbooks.
- Release notes.
- Security documentation.

### Acceptance criteria

- A clean installation works from documented instructions.
- Data survives service restarts.
- Backup restoration is demonstrated.
- Upgrade and rollback procedures are tested.
- Health and monitoring dashboards work.
- No default credentials or development secrets remain.

---

## 14. Milestone dependencies

| Milestone | Depends on | Main output |
|---|---|---|
| M0: Development foundation | None | Reproducible environment |
| M1: Data model | M0 | PostgreSQL schema |
| M2: Ingestion | M1 | Durable document upload |
| M3: Job execution | M1, M2 | Recoverable processing jobs |
| M4: Extraction | M3 | Structured document output |
| M5: Retrieval | M4 | Searchable documents |
| M6: Connector | M2, M1 | Filesystem synchronization |
| M7: Management | M0, M6 | Managed connector identity |
| M8: Hardening | M2–M7 | Validated security and reliability |
| M9: Release | M8 | Deployable V1 |

## 15. Recommended first end-to-end vertical slice

Before implementing the complete connector, build this minimal workflow:

```mermaid
sequenceDiagram
    participant C as Test Client
    participant G as Go Gateway
    participant S as MinIO
    participant P as PostgreSQL
    participant W as Python Worker
    participant Q as Qdrant
    participant R as Retrieval API

    C->>G: Create upload session
    G->>P: Store session
    C->>G: Upload document
    G->>S: Stream object
    C->>G: Commit upload
    G->>P: Create version and job
    W->>P: Claim job
    W->>S: Download document
    W->>W: Extract, chunk, embed
    W->>Q: Write vectors
    W->>P: Publish processing version
    C->>R: Search query
    R->>P: Resolve authorized version
    R->>Q: Search eligible vectors
    R-->>C: Return results
```

This workflow validates the core value proposition before filesystem synchronization and fleet management add complexity.

The test client can initially be a small Go CLI or HTTP test script.

Do not skip this milestone. It exposes integration problems early.

## 16. Work prioritization

When deciding what to implement next, prioritize in this order:

1. Data correctness.
2. Tenant isolation.
3. Durable state transitions.
4. Failure recovery.
5. Resource bounds.
6. Observability.
7. Performance.
8. Convenience features.

Avoid spending early development time on:

- A sophisticated web dashboard.
- Multi-region deployment.
- Kubernetes operators.
- Generic workflow orchestration.
- Multiple vector databases.
- Multiple embedding providers.
- Complex policy engines.
- Advanced hybrid search.
- Distributed scheduler coordination.

These may become relevant, but they do not establish the core system's correctness.

## 17. Definition of V1

V1 is complete when a customer can:

1. Deploy a connector.
2. Register it securely.
3. Configure directories for synchronization.
4. Synchronize supported files.
5. Upload document versions reliably.
6. Process documents asynchronously.
7. Extract and chunk document content.
8. Generate embeddings.
9. Search authorized documents.
10. Recover from common service and network failures.
11. Observe processing health and performance.
12. Delete documents according to the defined retention policy.

V1 does not require:

- Kubernetes.
- Multi-region replication.
- Multiple orchestration systems.
- Distributed consensus.
- Real-time document processing.
- Advanced RAG generation.
- A complex enterprise administration interface.

## 18. Roadmap exit criteria

The implementation roadmap is successful when:

- Every milestone has a reproducible deliverable.
- Component dependencies are understood.
- Integration occurs throughout development.
- Security tests are part of the implementation, not postponed indefinitely.
- Failure recovery is validated.
- Performance claims are supported by measurements.
- V1 scope remains controlled.
- Deployment can be reproduced by someone other than the original developer.