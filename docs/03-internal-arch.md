# Internal Architecture

**Document type:** Architecture Specification  
**Status:** Proposed  
**Version:** 0.1  
**Last updated:** November 5, 2026  
**Parent documents:**
- `01-overview/system-overview.md`
- `02-architecture/system-context.md`

---

## 1. Purpose

This document defines the internal architecture of the distributed data ingestion and processing platform.

It describes:

- Internal components and their responsibilities.
- Logical service boundaries.
- Component dependencies.
- Communication interfaces.
- Data ownership.
- Primary ingestion and processing flows.
- Failure handling responsibilities.
- Architectural constraints.

The objective is to establish an implementation-oriented architecture that can guide subsequent subsystem design and development.

---

## 2. Architectural Overview

The platform follows a distributed, service-oriented architecture.

Its primary components are:

1. Go Edge Connector.
2. Go Management Plane.
3. Go Ingestion Gateway.
4. Job Coordination and Recovery.
5. PostgreSQL.
6. MinIO/S3 Object Storage.
7. Python Processing Workers.
8. Qdrant Vector Database.

These components are organized into three major planes.

### 2.1 Control Plane

Responsible for managing the connector fleet.

Components:

- Management API.
- Connector identity management.
- Configuration management.
- Heartbeat processing.
- Connector health monitoring.

### 2.2 Ingestion Plane

Responsible for receiving and durably recording incoming data.

Components:

- Upload API.
- Upload session management.
- Streaming and storage coordination.
- Document version registration.
- Processing job creation.
- Job scheduling and recovery.

### 2.3 Processing Plane

Responsible for transforming documents into searchable representations.

Components:

- Python job workers.
- Document extraction.
- Structure-aware chunking.
- Embedding generation.
- Vector indexing.
- Processing result reporting.

### 2.4 Shared Storage Infrastructure

The platform uses three different storage systems.

| Storage | Responsibility |
|---|---|
| PostgreSQL | Application metadata and job coordination |
| MinIO/S3 | Raw documents and intermediate artifacts |
| Qdrant | Vector representations and retrieval payloads |

Each storage system has a distinct responsibility and should not become a substitute for another.

---

## 3. Component Architecture

### 3.1 Go Edge Connector

**Runtime:** Go  
**Deployment:** Customer-controlled Linux environments  
**Local storage:** SQLite

The edge connector is responsible for discovering source documents and transferring them to the centralized platform.

#### Responsibilities

- Filesystem discovery.
- Filesystem event monitoring.
- Periodic reconciliation.
- File metadata collection.
- Content hashing.
- Local synchronization state.
- Upload session management.
- Resumable file transfer.
- Connector authentication.
- Configuration synchronization.
- Heartbeat reporting.

#### Internal Modules

A possible initial package structure:

```text
internal/
  discovery/
  filesystem/
  hashing/
  state/
  synchronization/
  uploader/
  client/
  config/
  identity/
  heartbeat/
```

The connector should maintain a local state database to track discovered files and synchronization progress.

Filesystem events are advisory. Periodic reconciliation is responsible for detecting missed events and recovering from restarts.

#### Responsibilities It Must Not Own

The connector must not:

- Parse document contents.
- Generate embeddings.
- Write directly to Qdrant.
- Access platform PostgreSQL.
- Manage platform processing jobs.
- Depend on an active processing worker to complete an upload.

---

### 3.2 Go Management Plane

**Runtime:** Go  
**Communication:** gRPC over TLS

The management plane is responsible for connector fleet coordination.

#### Responsibilities

- Connector registration.
- Connector identity verification.
- Certificate lifecycle management.
- Connector metadata.
- Configuration distribution.
- Heartbeat ingestion.
- Health status.
- Administrative operations.

#### Internal Modules

```text
internal/
  connector/
  identity/
  certificates/
  configuration/
  heartbeat/
  authorization/
  repository/
  api/
```

#### Data Ownership

The management plane owns:

- Connector registration records.
- Connector identity relationships.
- Connector configuration versions.
- Connector lifecycle metadata.
- Connector health projections.

It does not own document content or document processing state.

#### Communication

The management plane communicates with PostgreSQL for connector metadata.

Connectors communicate with the management API using authenticated gRPC connections.

---

### 3.3 Go Ingestion Gateway

**Runtime:** Go  
**Communication:** HTTP over TLS

The ingestion gateway is responsible for receiving document data from edge connectors and establishing durable ingestion records.

It is the entry point for bulk document transfer.

#### Responsibilities

- Upload initiation.
- Upload session creation.
- Upload authorization.
- Resumable upload coordination.
- Streaming data to object storage.
- Upload completion.
- Checksum verification.
- Document version registration.
- Processing job creation.
- Upload status reporting.

#### Internal Modules

```text
internal/
  upload/
  session/
  transfer/
  storage/
  document/
  version/
  jobs/
  authorization/
  repository/
  api/
```

#### Processing Boundary

The ingestion gateway must not perform expensive document processing.

It should not:

- Parse PDFs.
- Generate chunks.
- Generate embeddings.
- Write vectors to Qdrant.
- Wait synchronously for processing workers.

Its responsibility ends when the upload and corresponding application metadata have reached the required durable state.

---

### 3.4 Job Coordination and Recovery

**Initial runtime:** Go background processes and PostgreSQL.

Job coordination is logically part of the ingestion and processing architecture.

It does not initially require a standalone distributed service.

#### Responsibilities

- Job creation.
- Job availability.
- Retry scheduling.
- Expired lease recovery.
- Job exhaustion handling.
- Queue inspection.
- Processing state reconciliation.
- Scheduling policies.

#### Main Operations

**Job creation**

The ingestion gateway creates a processing job when a document version is durably committed.

The document version and corresponding job should be created in the same PostgreSQL transaction.

**Job claiming**

Python workers claim jobs using atomic PostgreSQL transactions with `FOR UPDATE SKIP LOCKED`.

**Lease management**

Workers periodically renew their leases.

Expired leases make jobs eligible for recovery.

**Retry scheduling**

Failed jobs are scheduled for a future execution according to failure classification and retry policy.

**Reconciliation**

Background reconciliation identifies inconsistent states, such as committed document versions without corresponding processing jobs.

#### Important Constraint

Job coordination must remain narrowly scoped to document-processing jobs.

It should not evolve into a general-purpose workflow engine.

---

### 3.5 PostgreSQL

PostgreSQL is the authoritative application metadata store and initial job coordination mechanism.

#### Responsibilities

- Tenant metadata.
- Connector metadata.
- Document metadata.
- Document version history.
- Upload session state.
- Processing configuration.
- Processing jobs.
- Worker leases.
- Retry scheduling.
- Processing state.
- Audit records.

#### Transactional Responsibilities

PostgreSQL provides atomic transitions for application-owned state.

For example, document version creation and processing job creation must occur within the same database transaction.

Job claiming must also be atomic.

Processing execution must not hold long-running database transactions.

#### Data Ownership

PostgreSQL is authoritative for application metadata and processing lifecycle state.

It is not authoritative for the actual binary document contents or the vector database's internal index structures.

---

### 3.6 MinIO / S3 Object Storage

Object storage is responsible for durable document content.

#### Responsibilities

- Original document storage.
- Intermediate artifact storage, where needed.
- Large binary object retrieval.
- Multipart upload support.
- Object integrity verification.
- Object retention and deletion.

#### Storage Organization

An initial logical key structure could be:

```text
tenants/
  {tenant_id}/
    documents/
      {document_id}/
        versions/
          {document_version_id}/
            original
            artifacts/
```

The object key must be generated and controlled by the platform.

It must not be directly derived from an untrusted client-provided filesystem path.

#### Storage Principles

- Store raw document content outside PostgreSQL.
- Use immutable object identities for committed document versions.
- Verify object integrity before declaring an upload committed.
- Avoid overwriting committed document versions.
- Apply explicit retention and cleanup policies.

---

### 3.7 Python Processing Workers

**Runtime:** Python  
**Deployment:** Independent worker containers or processes

Python workers execute document-processing jobs.

Multiple workers may operate concurrently.

#### Responsibilities

- Poll PostgreSQL.
- Claim eligible jobs.
- Renew job leases.
- Download source documents.
- Execute document extraction.
- Perform structure-aware chunking.
- Generate embeddings.
- Upsert vectors into Qdrant.
- Report processing results.
- Handle failures and retries.
- Respect cancellation or supersession policies.

#### Internal Modules

```text
worker/
  queue/
  execution/
  storage/
  extraction/
  chunking/
  embedding/
  indexing/
  state/
  observability/
```

#### Processing Pipeline

```text
Claim Job
    |
    v
Retrieve Document
    |
    v
Validate Input
    |
    v
Extract with Docling
    |
    v
Structure-Aware Chunking
    |
    v
Generate Embeddings
    |
    v
Upsert into Qdrant
    |
    v
Verify Indexing
    |
    v
Publish Processing Version
    |
    v
Mark Job Completed
```

Workers should operate outside the ingestion gateway's request lifecycle.

The worker should also avoid holding a PostgreSQL transaction open during expensive processing.

---

### 3.8 Qdrant

Qdrant is responsible for vector storage and similarity search.

#### Responsibilities

- Vector storage.
- Vector indexing.
- Similarity search.
- Retrieval payload storage.
- Filtering by authorized metadata.

#### Vector Identity

Vector identities must be deterministic for a particular document processing version and chunk.

Conceptually:

```text
tenant_id
document_id
document_version_id
processing_version_id
chunk_id
```

This allows safe retries and prevents different processing versions from accidentally overwriting one another.

#### Visibility

Vectors belonging to an incomplete processing version must not be exposed through normal retrieval.

The platform should use a publication mechanism that activates a completed processing version only after indexing has been validated.

Qdrant metadata filtering alone should not replace application-level authorization.

---

## 4. Component Dependency Diagram

```mermaid id="u5d5qs"
flowchart TB
    CONNECTOR["Go Edge Connector"]

    MANAGEMENT["Go Management Plane"]
    GATEWAY["Go Ingestion Gateway"]
    SCHEDULER["Job Scheduler / Recovery"]

    PG[("PostgreSQL")]
    S3[("MinIO / S3")]

    WORKERS["Python Workers"]
    DOCLING["Docling"]
    EMBEDDING["FastEmbed"]

    QDRANT[("Qdrant")]

    CONNECTOR --> MANAGEMENT
    CONNECTOR --> GATEWAY

    MANAGEMENT --> PG

    GATEWAY --> PG
    GATEWAY --> S3

    SCHEDULER --> PG

    WORKERS --> PG
    WORKERS --> S3
    WORKERS --> DOCLING
    DOCLING --> EMBEDDING
    WORKERS --> QDRANT
```

The diagram represents logical dependencies, not necessarily direct synchronous calls.

In particular, the Python workers retrieve work from PostgreSQL rather than receiving direct job execution requests from the ingestion gateway.

---

## 5. Primary Data Flows

### 5.1 Connector Registration

1. The connector starts.
2. It establishes an authenticated connection to the management plane.
3. The management plane verifies its identity.
4. The connector's registration and authorization state are checked.
5. The management plane returns the authorized configuration.
6. The connector persists the configuration version locally.
7. The connector begins discovery.

### 5.2 Document Upload

1. The connector identifies a new or modified file.
2. It calculates the content hash.
3. It checks its local synchronization state.
4. It requests an upload session.
5. The ingestion gateway validates authorization.
6. The gateway creates the upload session.
7. The connector transfers the file.
8. The gateway completes and verifies the object storage operation.
9. The gateway records the document version and creates a processing job in PostgreSQL.
10. The connector receives confirmation of the committed upload.
11. The connector updates its local synchronization state.

### 5.3 Job Processing

1. A Python worker polls PostgreSQL.
2. The worker atomically claims an eligible job.
3. The database assigns a new claim generation and lease.
4. The worker commits the claim transaction.
5. The worker downloads the original object.
6. The worker validates the document.
7. Docling extracts the document structure.
8. The chunking module produces logical chunks.
9. FastEmbed generates vectors.
10. The worker upserts vectors into Qdrant.
11. The worker validates the indexing result.
12. The processing version is published.
13. The worker conditionally marks the job completed using its claim generation.

### 5.4 Processing Failure

1. A worker encounters an error.
2. It classifies the failure.
3. If the failure is transient, the job is scheduled for retry.
4. If the failure is permanent or attempts are exhausted, the job is marked failed.
5. Error details are recorded.
6. The worker releases ownership through a conditional state transition.
7. The scheduler and worker polling loop continue processing other eligible jobs.

If the worker crashes before reporting failure, its lease eventually expires and recovery logic makes the job eligible for another attempt.

---

## 6. Data Ownership Boundaries

Every component must have a clear authority over the state it creates or modifies.

| Data | Authoritative owner |
|---|---|
| Connector local synchronization state | Edge connector |
| Connector registration | Management plane |
| Connector configuration | Management plane |
| Upload session lifecycle | Ingestion plane |
| Raw document bytes | Object storage |
| Document metadata | Application database |
| Document version metadata | Application database |
| Processing job state | Application database |
| Worker lease state | Application database |
| Extracted document artifacts | Object storage, where persisted |
| Vector representations | Qdrant |
| Active processing version | Application database |

A component may read data owned by another subsystem, but it must not independently redefine that subsystem's authoritative state.

---

## 7. Scaling Strategy

Components should scale according to their own bottlenecks.

### 7.1 Connector Scaling

Connector deployment is determined by:

- Number of customer environments.
- Number of monitored directories.
- Filesystem event volume.
- File hashing throughput.
- Upload bandwidth.

### 7.2 Management Plane Scaling

Management services scale according to:

- Connector fleet size.
- Heartbeat frequency.
- Configuration update frequency.
- Administrative request volume.

### 7.3 Ingestion Plane Scaling

Ingestion gateways scale according to:

- Concurrent upload sessions.
- Aggregate incoming bandwidth.
- Object storage throughput.
- Request processing overhead.
- PostgreSQL transaction volume.

### 7.4 Worker Scaling

Processing workers scale according to:

- Pending job count.
- Queue age.
- Document processing duration.
- CPU and memory utilization.
- Embedding throughput.
- Qdrant write throughput.

Workers may eventually be divided into separate pools for different workload profiles, such as lightweight text files and computationally expensive PDFs.

### 7.5 Database Scaling

PostgreSQL must be monitored for:

- Connection saturation.
- Lock contention.
- Transaction latency.
- Job polling overhead.
- Table and index growth.
- Vacuum performance.
- Replication lag, if replicas are introduced.

Queue polling frequency and worker concurrency must be bounded to avoid creating unnecessary database load.

---

## 8. Failure Isolation

The platform should preserve useful functionality when individual components fail.

| Component failure | Expected behavior |
|---|---|
| Connector crash | Local state survives restart |
| Management plane outage | Existing connector state remains intact |
| Ingestion gateway outage | Connector retries uploads |
| Object storage outage | Upload remains uncommitted |
| PostgreSQL outage | No false upload or job commit acknowledgment |
| Python worker crash | Lease expiration enables recovery |
| Qdrant outage | Processing remains incomplete and retryable |
| Embedding failure | Job is retried or failed according to policy |
| Scheduler crash | Worker polling continues; expired leases may temporarily remain unrecovered |

A scheduler outage must not make job ownership dependent on volatile scheduler memory.

The PostgreSQL job state remains authoritative.

---

## 9. Security Boundaries

The platform must enforce:

- Connector authentication.
- Tenant authorization.
- Management API authorization.
- Upload session ownership.
- Storage object ownership.
- Worker service authentication.
- Restricted database privileges.
- Restricted object storage permissions.
- Tenant-aware retrieval authorization.

Document-processing workers must treat all source documents as untrusted input.

Worker containers should run with:

- Non-root identities.
- Restricted filesystem permissions.
- Explicit memory and CPU limits.
- Bounded temporary storage.
- Execution timeouts.
- Restricted network access where practical.

No component should share unrestricted credentials merely for implementation convenience.

---

## 10. Architectural Constraints

The following rules guide implementation:

1. The connector never accesses platform databases directly.
2. The management plane does not transfer document payloads.
3. The ingestion gateway does not perform document extraction or embedding.
4. PostgreSQL owns application metadata and job state.
5. MinIO/S3 owns raw document content.
6. Python workers claim jobs through PostgreSQL.
7. Workers never hold database transactions open during document processing.
8. Job ownership is protected by leases and claim generations.
9. Retries must be safe through idempotent side effects.
10. Qdrant vectors are not published before processing completion.
11. Tenant authorization is enforced across every service boundary.
12. Components communicate through explicit, versioned interfaces.

---

## 11. Open Architecture Decisions

| ID | Decision | Priority |
|---|---|---|
| ADR-001 | PostgreSQL-backed processing queue | High |
| ADR-002 | Lease-based job ownership and fencing | High |
| ADR-003 | Immutable document version storage | High |
| ADR-004 | Processing version publication model | High |
| ADR-005 | Object storage key and retention strategy | High |
| ADR-006 | Worker communication and database access model | High |
| ADR-007 | Connector certificate bootstrap and rotation | High |
| ADR-008 | Initial worker concurrency and backpressure policy | High |
| ADR-009 | Retrieval authorization model | High |
| ADR-010 | Document deletion and reprocessing lifecycle | High |

These decisions will be documented and refined in the corresponding architecture decision records.

---

## 12. Document Status

This document establishes the internal component architecture and responsibility boundaries for the initial platform implementation.

It does not yet define exact API contracts, database migrations, upload wire protocols, or detailed job transition semantics.

Those will be specified in the subsystem design documents.

**Next document:** `03-design/edge-connector.md`

**Objective:** Define the edge connector's internal architecture, filesystem discovery, reconciliation, hashing, local persistence, synchronization state machine, and upload coordination.