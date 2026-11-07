# Repository Structure and Engineering Standards

**Path:** `06-implementation/repository-structure-and-engineering-standards.md`  
**Version:** 0.1  
**Status:** Draft

---

## 1. Purpose

This document defines the repository organization, package boundaries, coding conventions, testing standards, development workflows, and quality gates for V1.

The objectives are to:

- Keep the codebase understandable as functionality grows.
- Establish clear ownership of business logic.
- Avoid unnecessary coupling between components.
- Make testing straightforward.
- Support independent deployment of selected components later.
- Maintain production-oriented engineering standards.

The repository should reflect the architecture without mechanically reproducing every architecture box as a package or service.

## 2. Repository strategy

Use a monorepo initially.

The Go platform, Go connector, Python workers, deployment configuration, migrations, and documentation belong together.

### Why a monorepo?

The components share:

- API contracts.
- Domain concepts.
- Database schemas.
- Processing state definitions.
- Integration tests.
- Release coordination.

A monorepo makes it easier to evolve these contracts together.

It also makes local development and reproducible integration testing simpler.

### Trade-offs

A monorepo does not mean every component should share one executable, one dependency graph, or one deployment lifecycle.

Maintain independent build targets and runtime boundaries.

---

## 3. Proposed repository layout

```text
platform/
│
├── cmd/
│   ├── api/
│   │   └── main.go
│   │
│   └── scheduler/
│       └── main.go
│
├── internal/
│   ├── app/
│   │   ├── api.go
│   │   └── scheduler.go
│   │
│   ├── auth/
│   │   ├── identity.go
│   │   ├── middleware.go
│   │   └── authorization.go
│   │
│   ├── config/
│   │   └── config.go
│   │
│   ├── tenant/
│   │   ├── model.go
│   │   └── repository.go
│   │
│   ├── connector/
│   │   ├── model.go
│   │   ├── service.go
│   │   └── repository.go
│   │
│   ├── document/
│   │   ├── model.go
│   │   ├── service.go
│   │   ├── repository.go
│   │   └── errors.go
│   │
│   ├── ingestion/
│   │   ├── handler.go
│   │   ├── service.go
│   │   ├── upload.go
│   │   └── validation.go
│   │
│   ├── jobs/
│   │   ├── model.go
│   │   ├── repository.go
│   │   ├── claim.go
│   │   ├── lease.go
│   │   ├── retry.go
│   │   └── recovery.go
│   │
│   ├── management/
│   │   ├── service.go
│   │   ├── config.go
│   │   ├── heartbeat.go
│   │   └── certificates.go
│   │
│   ├── retrieval/
│   │   ├── handler.go
│   │   ├── service.go
│   │   ├── query.go
│   │   └── authorization.go
│   │
│   ├── storage/
│   │   ├── object/
│   │   │   ├── store.go
│   │   │   └── s3.go
│   │   │
│   │   └── postgres/
│   │       ├── db.go
│   │       └── transaction.go
│   │
│   ├── vector/
│   │   └── qdrant/
│   │       └── client.go
│   │
│   ├── telemetry/
│   │   ├── logging.go
│   │   ├── metrics.go
│   │   └── tracing.go
│   │
│   └── httpapi/
│       ├── router.go
│       ├── middleware.go
│       └── response.go
│
├── connector/
│   ├── cmd/
│   │   └── connector/
│   │       └── main.go
│   │
│   └── internal/
│       ├── scanner/
│       ├── watcher/
│       ├── inspector/
│       ├── hasher/
│       ├── state/
│       ├── sync/
│       ├── upload/
│       ├── platform/
│       └── telemetry/
│
├── workers/
│   └── python/
│       ├── pyproject.toml
│       ├── src/
│       │   └── processor/
│       │       ├── main.py
│       │       ├── config.py
│       │       ├── worker.py
│       │       ├── jobs/
│       │       ├── extraction/
│       │       ├── chunking/
│       │       ├── embeddings/
│       │       ├── indexing/
│       │       ├── storage/
│       │       └── telemetry/
│       │
│       └── tests/
│
├── api/
│   └── openapi/
│       └── platform.yaml
│
├── migrations/
│   ├── 000001_initial_schema.up.sql
│   └── 000001_initial_schema.down.sql
│
├── deploy/
│   ├── compose/
│   │   └── docker-compose.yml
│   ├── containers/
│   └── config/
│
├── scripts/
│   ├── dev-up.sh
│   ├── dev-down.sh
│   ├── migrate.sh
│   └── test-integration.sh
│
├── docs/
│   ├── 01-overview/
│   ├── 02-architecture/
│   ├── 03-design/
│   ├── 04-operations/
│   ├── 05-security/
│   └── 06-implementation/
│
├── tests/
│   ├── integration/
│   ├── contract/
│   └── fixtures/
│
├── .github/
│   └── workflows/
│
├── Makefile
├── go.mod
├── go.sum
├── README.md
├── CONTRIBUTING.md
└── LICENSE
```

This is a target layout, not a requirement to create empty directories immediately.

Create packages when they have real responsibilities.

## 4. Go application architecture

### 4.1 Modular monolith

The platform API should initially be a modular Go application.

Management, ingestion, retrieval, and related domain operations can be separate modules inside one deployment.

The scheduler can initially be a separate command using shared internal packages, or run as a managed background component within an existing service if its lifecycle is sufficiently controlled.

Do not introduce network communication between internal modules merely to make the architecture look distributed.

### 4.2 Dependency direction

Use a dependency direction similar to:

```mermaid id="a1j4cd"
flowchart TD
    H["HTTP handlers"]
    S["Application services"]
    D["Domain models and rules"]
    R["Repositories and adapters"]
    E["External systems"]

    H --> S
    S --> D
    S --> R
    R --> E
```

The important rule is that domain rules should not depend on HTTP, PostgreSQL, MinIO, or Qdrant implementations.

The repository should remain understandable without requiring every developer to understand every infrastructure dependency.

### 4.3 Avoid generic abstraction layers

Do not build abstractions such as:

- A universal repository interface.
- A generic event bus.
- A universal storage abstraction for unrelated storage types.
- A plugin framework for every processing operation.
- A generic workflow engine.

Prefer narrow interfaces based on actual consumers.

For example:

```go
type ObjectStore interface {
    Put(
        ctx context.Context,
        key string,
        src io.Reader,
        size int64,
    ) error

    Open(
        ctx context.Context,
        key string,
    ) (io.ReadCloser, error)

    Delete(
        ctx context.Context,
        key string,
    ) error
}
```

This interface represents object storage behavior required by a specific application boundary.

It should not become an excuse to abstract every storage system behind one interface.

## 5. Go package responsibilities

| Package | Responsibility |
|---|---|
| `auth` | Authentication context and authorization |
| `tenant` | Tenant domain operations |
| `connector` | Connector identity and lifecycle |
| `document` | Document and version rules |
| `ingestion` | Upload orchestration |
| `jobs` | Job state, claiming, leases, retries |
| `management` | Configuration and connector management |
| `retrieval` | Search orchestration and result authorization |
| `storage/object` | Object storage adapter |
| `storage/postgres` | Database connection and transactions |
| `vector/qdrant` | Qdrant integration |
| `telemetry` | Logging, metrics, tracing |
| `httpapi` | HTTP infrastructure |

Avoid cyclic package dependencies.

Keep HTTP request and response structures separate from domain models.

## 6. Python worker architecture

The Python worker is a processing application, not a second general-purpose backend.

Its responsibilities are limited to executing processing jobs.

### 6.1 Package boundaries

| Package | Responsibility |
|---|---|
| `jobs` | Claiming and updating jobs |
| `extraction` | Document parsing and extraction |
| `chunking` | Structure-aware chunk generation |
| `embeddings` | Text-to-vector conversion |
| `indexing` | Qdrant writes and publication coordination |
| `storage` | Raw document access and temporary files |
| `telemetry` | Logging, metrics, tracing |

### 6.2 Processing pipeline

Use explicit stages:

```text
Job
 |
 v
Validate ownership and processing configuration
 |
 v
Download source object
 |
 v
Verify source integrity
 |
 v
Extract document structure
 |
 v
Generate chunks
 |
 v
Generate embeddings
 |
 v
Write vectors to Qdrant
 |
 v
Verify indexing completion
 |
 v
Publish processing version
 |
 v
Mark job complete
```

Each stage should have explicit input and output types.

Do not allow extraction code to directly update unrelated database records.

### 6.3 Python interfaces

Use Python protocols or small abstract interfaces only where useful for testing or replacing infrastructure dependencies.

For example:

```python
from typing import Protocol, BinaryIO

class ObjectStore(Protocol):
    def open(self, key: str) -> BinaryIO:
        ...
```

Avoid creating interfaces for every class.

## 7. Connector architecture

The connector should remain an independent Go executable.

### Responsibilities

- Filesystem discovery.
- Change detection.
- File inspection.
- Hashing.
- Local state persistence.
- Upload coordination.
- Platform communication.
- Health reporting.

### Internal flow

```mermaid id="p7k2xz"
flowchart TD
    A["Scanner"]
    B["Change detector"]
    C["File inspector"]
    D["Hasher"]
    E["SQLite state"]
    F["Sync coordinator"]
    G["Upload manager"]
    H["Platform API"]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
    G --> H
```

The scanner and watcher should report observations to the synchronization coordinator.

They should not independently initiate uploads.

This keeps synchronization decisions centralized and makes duplicate events easier to handle.

## 8. API contract management

Use OpenAPI as the initial HTTP API contract.

Document:

- Endpoint paths.
- HTTP methods.
- Authentication requirements.
- Request schemas.
- Response schemas.
- Error codes.
- Idempotency behavior.
- Size limits.
- Timeout expectations.
- Versioning rules.

Keep generated code optional until the contract stabilizes.

The API contract must not become an excuse to duplicate business rules across generated clients and handlers.

### API change policy

Changes should be classified as:

- Backward compatible.
- Backward incompatible.
- Internal.

Breaking changes require a deliberate migration strategy.

## 9. Database engineering standards

### 9.1 PostgreSQL

Requirements:

- Versioned migrations.
- Explicit foreign keys.
- Unique constraints.
- Appropriate indexes.
- Bounded connection pools.
- Transaction boundaries documented.
- Parameterized SQL.
- Explicit timeout and cancellation behavior.

### 9.2 SQL practices

Prefer explicit SQL for critical workflows.

For example, the job claim query should remain understandable and reviewable.

Do not hide concurrency-sensitive behavior inside an opaque ORM abstraction.

### 9.3 Transaction rules

- Keep transactions short.
- Never hold database locks during document extraction.
- Never perform long network transfers inside an open database transaction.
- Use conditional updates for lease ownership.
- Document which database constraints enforce invariants.

## 10. Configuration management

Configuration should be explicit and validated at startup.

Configuration sources:

1. Environment variables.
2. Mounted configuration files where appropriate.
3. Secret providers.

Do not embed credentials in source code or container images.

Example development configuration:

```text
HTTP_ADDR=:8080

DATABASE_URL=postgres://...
OBJECT_STORAGE_ENDPOINT=http://minio:9000
OBJECT_STORAGE_BUCKET=documents

QDRANT_ENDPOINT=http://qdrant:6333

LOG_LEVEL=info
```

This example is illustrative. Real deployments must use secure credentials and appropriate TLS settings.

Configuration validation should reject missing mandatory values and invalid limits.

Avoid silently substituting insecure defaults.

## 11. Logging, metrics, and tracing

### Logging

Use structured logs.

Include:

- Timestamp.
- Severity.
- Service.
- Request ID.
- Trace ID where available.
- Tenant identifier only where operationally justified.
- Document/job identifiers where safe.

Never log:

- Private keys.
- Access tokens.
- Passwords.
- Full document contents.
- Sensitive personal data.
- Unredacted authorization headers.

### Metrics

Use Prometheus-compatible metrics.

Examples:

```text
platform_http_requests_total
platform_http_request_duration_seconds

platform_upload_bytes_total
platform_upload_failures_total

platform_jobs_queued
platform_jobs_processing
platform_job_duration_seconds
platform_job_retries_total

platform_worker_active_jobs
platform_worker_failures_total

platform_retrieval_duration_seconds
platform_retrieval_failures_total
```

Avoid tenant IDs, document IDs, user IDs, and job IDs as metric labels. These create unbounded cardinality.

### Tracing

Trace synchronous request paths.

For asynchronous processing, propagate trace context through persisted job metadata when appropriate.

Do not assume a background job automatically inherits the HTTP request context.

## 12. Testing standards

Testing must validate behavior and invariants, not merely increase line coverage.

### 12.1 Go unit tests

Use:

- Table-driven tests.
- Standard `testing` package.
- Small test fixtures.
- Explicit error assertions.
- Race detector for concurrent code.

Example:

```go
func TestValidateUploadSize(t *testing.T) {
    tests := []struct {
        name    string
        size    int64
        maxSize int64
        wantErr bool
    }{
        {
            name:    "valid file",
            size:    1024,
            maxSize: 2048,
            wantErr: false,
        },
        {
            name:    "exceeds limit",
            size:    4096,
            maxSize: 2048,
            wantErr: true,
        },
    }

    for _, tt := range tests {
        t.Run(tt.name, func(t *testing.T) {
            err := validateUploadSize(tt.size, tt.maxSize)

            if (err != nil) != tt.wantErr {
                t.Fatalf("unexpected error: %v", err)
            }
        })
    }
}
```

### 12.2 Python unit tests

Use pytest.

Test:

- Extraction behavior.
- Chunk boundaries.
- Embedding input validation.
- Error classification.
- Retry decisions.
- Processing configuration.
- Job state transitions.

### 12.3 Integration tests

Use real PostgreSQL, MinIO, and Qdrant instances in a reproducible test environment.

Validate:

- SQL transactions.
- Unique constraints.
- Job claiming.
- Lease expiration.
- Object storage operations.
- Vector indexing.
- Retrieval filters.
- Failure recovery.

Mocks are useful for unit tests, but they cannot prove the behavior of real infrastructure.

### 12.4 Contract tests

Validate that:

- Go API responses match OpenAPI schemas.
- Connector requests match platform contracts.
- Python workers use the agreed job schema.
- Error responses remain consistent.

### 12.5 Failure-injection tests

At minimum:

- Kill a worker during processing.
- Stop PostgreSQL during job claiming.
- Stop MinIO during upload.
- Stop Qdrant during indexing.
- Interrupt a connector upload.
- Expire a job lease.
- Attempt a stale worker update.
- Retry a duplicate commit.

## 13. Security engineering standards

Security must be part of ordinary development.

### Required practices

- Parameterized SQL.
- Explicit tenant authorization.
- Strict request validation.
- Least-privilege service accounts.
- Certificate validation.
- Secure secret management.
- Resource limits.
- Restricted worker network access.
- Dependency scanning.
- Container image scanning.
- Secret scanning.
- Audit logging for privileged operations.

### Code review requirements

Security-sensitive changes must explicitly identify:

- The caller's identity.
- The tenant ownership context.
- The authorization decision.
- The resources accessed.
- The effects of failure.
- The data written or exposed.

## 14. Development commands

Provide consistent commands through a Makefile.

Initial targets:

```makefile
.PHONY: dev-up dev-down test test-unit test-integration lint fmt migrate

dev-up:
	docker compose -f deploy/compose/docker-compose.yml up -d

dev-down:
	docker compose -f deploy/compose/docker-compose.yml down

test:
	go test ./...

test-unit:
	go test ./...

test-integration:
	./scripts/test-integration.sh

lint:
	go vet ./...

fmt:
	gofmt -w ./cmd ./internal ./connector

migrate:
	./scripts/migrate.sh
```

These are initial examples. Add Python-specific commands and improve the targets as the repository develops.

Do not make `dev-down` delete persistent volumes by default.

## 15. Continuous integration

Every pull request should run:

1. Go formatting checks.
2. Go compilation.
3. Go unit tests.
4. Go vet.
5. Go race tests for selected packages.
6. Python formatting and lint checks.
7. Python unit tests.
8. Migration validation.
9. Secret scanning.
10. Dependency vulnerability scanning.

Integration tests should run in CI using disposable infrastructure.

Security-sensitive changes should add or update explicit tests.

### Release gate

A release should not proceed with:

- Critical unresolved vulnerabilities.
- Failing tenant-isolation tests.
- Broken migrations.
- Unverified backup restoration.
- Known unrecoverable processing failures.
- Exposed development credentials.

## 16. Git workflow

Use short-lived feature branches.

Suggested naming:

```text
feat/upload-session
feat/job-leasing
fix/stale-worker-update
test/tenant-isolation
docs/connector-protocol
```

Pull requests should explain:

- What changed.
- Why it changed.
- Which design decisions are affected.
- How it was tested.
- Whether migrations are included.
- Whether API contracts changed.
- Security implications.
- Operational implications.

Keep commits focused and reviewable.

## 17. Code review checklist

### Correctness

- Are state transitions valid?
- Are errors handled?
- Are retries safe?
- Are concurrent operations safe?
- Are transaction boundaries appropriate?

### Security

- Is tenant ownership validated?
- Is input untrusted?
- Can an attacker manipulate identifiers?
- Are credentials protected?
- Can the operation expose data?

### Reliability

- What happens on timeout?
- What happens on process restart?
- Can the operation be retried?
- Can partial state be recovered?
- Are resources bounded?

### Performance

- Does the code allocate excessively?
- Does it buffer large files?
- Can concurrency become unbounded?
- Are database queries indexed?
- Is the bottleneck measurable?

### Maintainability

- Is the responsibility clear?
- Are abstractions justified?
- Are interfaces narrow?
- Are names meaningful?
- Are tests understandable?

## 18. Architecture evolution policy

Do not split a module into a separate service simply because it has a separate architecture label.

Consider independent deployment only when there is a concrete reason:

- Independent scaling requirements.
- Different resource profiles.
- Different security boundaries.
- Independent release requirements.
- Failure isolation.
- Organizational ownership.

Likewise, do not introduce Redis, Kafka, Temporal, Kubernetes, or another major dependency without a measurable requirement that the current design cannot satisfy adequately.

Document material architectural changes as Architecture Decision Records (ADRs).

## 19. Completion criteria

The repository foundation is ready when:

- The monorepo structure is established.
- Go application boundaries are clear.
- Connector is an independent executable.
- Python worker is independently runnable.
- API contracts are versioned.
- Database migrations are reproducible.
- Local infrastructure starts consistently.
- Unit and integration tests run.
- CI enforces baseline quality.
- Security checks are integrated.
- Development instructions are complete.
- A new contributor can understand how to build, test, and run the system.