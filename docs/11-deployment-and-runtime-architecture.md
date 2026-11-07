# Deployment and Runtime Architecture

**Path:** `04-operations/deployment-and-runtime-architecture.md`  
**Version:** 0.1  
**Status:** Draft

---

## 1. Purpose

This document defines how the platform's components are deployed, configured, connected, operated, and upgraded.

The architecture should support two environments:

1. **Development and small deployments:** A single machine using Docker Compose or equivalent container tooling.
2. **Production deployments:** Multiple machines or container orchestration, with independently scalable services and persistent storage.

The platform should remain deployable without requiring Kubernetes, a message broker, or a complex orchestration system.

The primary goals are:

- Predictable deployment.
- Clear service boundaries.
- Secure communication.
- Persistent and recoverable state.
- Controlled resource consumption.
- Independent scaling where justified.
- Graceful shutdown and restart.
- Safe upgrades and rollback.

## 2. Deployment principles

| Principle | Decision |
|---|---|
| Simple initial deployment | Container-first, Compose-compatible |
| Deployment boundaries | Separate only where operationally justified |
| Data durability | Persistent storage for authoritative data |
| Service discovery | DNS or configured service endpoints |
| Configuration | Versioned application configuration |
| Secrets | Separate from ordinary configuration |
| Scaling | Scale stateless and worker components independently |
| Recovery | Services recover from persistent state |
| Orchestration | Kubernetes optional, not required |
| Infrastructure dependencies | PostgreSQL, object storage, and Qdrant |

The platform should not introduce infrastructure merely because it may become useful at a larger scale.

## 3. Runtime topology

### 3.1 Logical topology

```mermaid
flowchart TB
    subgraph Customer["Customer Environment"]
        C1["Connector A"]
        C2["Connector B"]
        F1["Source Files"]
        F2["Source Files"]
        F1 --> C1
        F2 --> C2
    end

    subgraph Platform["Platform Environment"]
        subgraph Application["Application Services"]
            MP["Management Plane"]
            IG["Ingestion Gateway"]
            JS["Scheduler / Recovery"]
            W1["Python Worker"]
            W2["Python Worker"]
            API["Retrieval API"]
        end

        subgraph Storage["Persistent Services"]
            PG[("PostgreSQL")]
            S3[("MinIO / S3")]
            Q[("Qdrant")]
        end
    end

    C1 -->|"Outbound control connection"| MP
    C2 -->|"Outbound control connection"| MP

    C1 -->|"Outbound upload"| IG
    C2 -->|"Outbound upload"| IG

    MP --> PG
    IG --> PG
    IG --> S3

    JS --> PG
    W1 --> PG
    W2 --> PG
    W1 --> S3
    W2 --> S3
    W1 --> Q
    W2 --> Q

    API --> PG
    API --> Q
```

The diagram represents logical responsibilities, not necessarily separate machines or containers.

### 3.2 Initial deployment units

| Component | Initial deployment | Scaling approach |
|---|---|---|
| Edge connector | Customer-side process/container | One or more per environment |
| Management plane | Go service | Replicas when coordination is designed |
| Ingestion gateway | Go service | Horizontally scalable |
| Scheduler/recovery | Background role within an existing Go service | Coordinated execution |
| Retrieval API | Go service | Horizontally scalable |
| Python workers | Worker process/container | Horizontally scalable |
| PostgreSQL | Database service | Database-specific scaling |
| MinIO/S3 | Object storage service | Storage-specific scaling |
| Qdrant | Vector database service | Qdrant-specific scaling |

The scheduler is a logical role. It does not need a separate deployment unit in V1.

The management plane or ingestion service can host the scheduler initially, provided the responsibilities remain isolated in the codebase and execution is coordinated.

Do not split every logical component into its own microservice prematurely.

## 4. Deployment environments

### 4.1 Local development

A local development environment should run:

- PostgreSQL.
- MinIO.
- Qdrant.
- Management plane.
- Ingestion gateway.
- Retrieval API.
- Scheduler.
- One or more Python workers.
- One or more test connectors.

Docker Compose is sufficient for this environment.

Example layout:

```text
platform/
├── compose.yaml
├── .env.example
├── config/
│   ├── management.yaml
│   ├── ingestion.yaml
│   ├── retrieval.yaml
│   └── worker.yaml
├── services/
│   ├── management/
│   ├── ingestion/
│   ├── retrieval/
│   └── worker/
└── scripts/
    ├── migrate.sh
    └── dev-reset.sh
```

Development containers should use persistent named volumes for PostgreSQL, MinIO, and Qdrant where preserving local state matters.

Development credentials must never be reused in production.

### 4.2 Small production deployment

A small deployment can begin on one sufficiently provisioned server:

```text
Single Host
│
├── Reverse Proxy
│
├── Management Plane
├── Ingestion Gateway
├── Retrieval API
├── Scheduler
├── Python Workers
│
├── PostgreSQL
├── MinIO
└── Qdrant
```

This is operationally simple, but it is not highly available.

A machine failure can interrupt all services. Persistent volumes do not protect against disk failure, accidental deletion, or host loss.

A small deployment therefore still needs off-host backups and a tested restore procedure.

### 4.3 Multi-node production deployment

As the platform grows, separate application workloads from stateful storage:

```text
Application Nodes
│
├── Management Plane
├── Ingestion Gateway replicas
├── Retrieval API replicas
├── Scheduler / Recovery
└── Python Worker replicas

Storage Nodes
│
├── PostgreSQL
├── MinIO / S3
└── Qdrant

Customer Environments
│
└── Edge Connectors
```

The storage services can evolve independently according to their own availability, replication, and capacity requirements.

Do not assume that running multiple replicas automatically provides high availability. Database replication, storage durability, failover, and recovery must be configured and tested separately.

## 5. Network architecture

### 5.1 Network zones

The deployment should distinguish three network zones.

| Zone | Components | Exposure |
|---|---|---|
| External ingress | Public API endpoints, upload endpoint | Restricted public access |
| Application network | Management, ingestion, retrieval, workers, scheduler | Private |
| Storage network | PostgreSQL, MinIO, Qdrant | Private and restricted |

Customer connectors initiate outbound communication to the platform.

The platform should not require inbound connections to customer environments.

### 5.2 Network flows

| Source | Destination | Purpose |
|---|---|---|
| Connector | Management plane | Registration, heartbeat, configuration |
| Connector | Ingestion gateway | Upload documents |
| Retrieval client | Retrieval API | Search and document queries |
| Management plane | PostgreSQL | Connector and configuration state |
| Ingestion gateway | PostgreSQL | Upload and document metadata |
| Ingestion gateway | MinIO/S3 | Raw document storage |
| Scheduler | PostgreSQL | Job recovery and scheduling |
| Python workers | PostgreSQL | Job claiming and state updates |
| Python workers | MinIO/S3 | Download raw documents |
| Python workers | Qdrant | Vector indexing |
| Retrieval API | PostgreSQL | Authorization and metadata |
| Retrieval API | Qdrant | Similarity search |

### 5.3 Example ports

These are defaults, not requirements. Production deployments should expose only the ports necessary for their topology.

| Service | Default port | Network access |
|---|---:|---|
| Management API | 8080 | External ingress |
| Ingestion API | 8081 | External ingress |
| Retrieval API | 8082 | External ingress |
| PostgreSQL | 5432 | Application network only |
| MinIO S3 API | 9000 | Application network only |
| MinIO console | 9001 | Administrative access only |
| Qdrant HTTP | 6333 | Application network only |
| Qdrant gRPC | 6334 | Application network only |

A reverse proxy or load balancer can expose the required public endpoints over HTTPS.

Do not expose PostgreSQL, Qdrant, or MinIO administrative interfaces directly to the public internet.

### 5.4 Service discovery

Services should use configured DNS names or service endpoints rather than hardcoded container IP addresses.

For example:

```yaml
postgres:
  host: postgres.internal
  port: 5432

object_storage:
  endpoint: http://minio.internal:9000

qdrant:
  endpoint: http://qdrant.internal:6333
```

The actual endpoint values depend on the deployment environment.

Services must tolerate temporary DNS resolution failures and dependency unavailability.

## 6. Configuration and secrets

### 6.1 Configuration categories

Separate configuration into:

1. Application behavior.
2. Service endpoints.
3. Resource limits.
4. Feature settings.
5. Security settings.
6. Credentials and private keys.

Example:

```yaml
server:
  listen_address: "0.0.0.0:8081"
  request_timeout: 30s
  shutdown_timeout: 30s

upload:
  max_document_size: 104857600
  max_concurrent_uploads: 20
  chunk_size: 1048576

processing:
  max_concurrent_jobs: 4
  job_poll_interval: 2s
  lease_duration: 60s
  heartbeat_interval: 20s
```

These are initial example values, not production capacity guarantees.

Configuration should be validated during startup. Invalid configuration should produce a clear error rather than silently falling back to unsafe defaults.

### 6.2 Secrets

Secrets include:

- PostgreSQL credentials.
- Object storage credentials.
- Qdrant API keys.
- Connector private keys.
- TLS certificates.
- Internal service credentials.

Do not commit secrets to source control or include them in container images.

Use an appropriate secret management mechanism for the environment, such as:

- Container secrets.
- Operating-system protected files.
- A dedicated secrets manager.
- Kubernetes Secrets backed by suitable encryption and access controls.

Environment variables may be acceptable for some deployments, but they are not automatically secure. Avoid exposing secrets through process inspection, debug endpoints, crash reports, or logs.

### 6.3 Certificate management

Connector identity should be backed by managed credentials.

The deployment must support:

- Secure enrollment.
- Certificate issuance.
- Renewal before expiration.
- Rotation.
- Revocation.
- Reconnection after rotation.

A connector must not continue indefinitely with expired or revoked credentials.

Certificate lifecycle failures should be observable and recoverable without manually rebuilding the connector.

## 7. Container architecture

### 7.1 Image requirements

Application images should:

- Use pinned base image versions.
- Build reproducibly.
- Run as non-root.
- Include only required runtime dependencies.
- Avoid embedding credentials.
- Support graceful termination.
- Expose health endpoints where appropriate.
- Be scanned for known vulnerabilities.
- Be published with immutable version identifiers.

Go services should use multi-stage builds to keep runtime images small.

Python worker images require more attention because document processing libraries may bring native dependencies and larger runtime footprints.

### 7.2 Worker isolation

Document processing is a security boundary.

PDFs and other uploaded documents are untrusted input. Parser vulnerabilities and malformed documents can cause crashes, excessive memory use, CPU exhaustion, or unexpected filesystem access.

Workers should therefore:

- Run without root privileges.
- Have restricted filesystem access.
- Use bounded temporary storage.
- Have CPU and memory limits.
- Have processing timeouts.
- Limit concurrent document processing.
- Avoid unrestricted outbound network access.
- Use narrowly scoped credentials.
- Avoid mounting host-sensitive paths.

A worker should not be able to access arbitrary host files or administrative services merely because it processes documents.

### 7.3 Temporary storage

Document extraction may require temporary files.

Use a dedicated temporary directory with:

- Explicit size limits.
- Cleanup after successful and failed jobs.
- Per-job isolation where practical.
- Monitoring for disk exhaustion.

Do not use temporary local storage as the authoritative document store.

## 8. Resource management

### 8.1 Resource profiles

| Component | Main resource pressure | Important limits |
|---|---|---|
| Connector | Disk I/O, CPU hashing, network | Scan concurrency, upload concurrency |
| Management plane | Connections, memory | Connection limits, request limits |
| Ingestion gateway | Network, memory, disk buffering | Upload concurrency, size, timeouts |
| Scheduler | Database I/O | Polling frequency, batch size |
| Python workers | CPU, RAM, temporary disk | Worker concurrency, job timeout |
| PostgreSQL | Memory, disk I/O, connections | Connection pool, storage capacity |
| MinIO/S3 | Network, disk capacity | Capacity, request concurrency |
| Qdrant | RAM, disk I/O, CPU | Collection sizing, indexing limits |
| Retrieval API | Network, CPU, database connections | Query limits, result size |

### 8.2 Backpressure

The platform must avoid accepting more work than it can process.

Potential controls include:

- Per-tenant upload concurrency limits.
- Global upload concurrency limits.
- Maximum document size.
- Maximum queued jobs per tenant.
- Worker concurrency limits.
- Per-tenant processing quotas.
- Retrieval rate limits.
- Bounded request and database connection pools.

When the system reaches capacity, it should reject or defer work explicitly rather than consume unbounded memory, disk, or database connections.

### 8.3 Capacity planning

Capacity should be measured using representative workloads.

Important measurements:

- Average and maximum document size.
- Upload throughput.
- Concurrent uploads.
- Hashing throughput.
- Extraction time per document.
- Average chunks per document.
- Embedding throughput.
- Vector storage growth.
- PostgreSQL job table growth.
- Object storage growth.
- Retrieval latency.
- Queue age.

A useful initial processing capacity estimate is:

```text
Required workers ≈
  incoming documents per second
  × average processing time per document
```

This is only a first approximation. Real capacity depends on document-size distribution, CPU and memory consumption, I/O contention, and the slowest pipeline stage.

Measure each stage separately before increasing worker count.

## 9. Startup and dependency handling

Services should not assume that dependencies are available immediately when the process starts.

For example:

- PostgreSQL may still be recovering.
- MinIO may not yet be ready.
- Qdrant may still be loading collections.
- DNS may temporarily fail.
- Network routes may not be established.

Applications should implement bounded retry with backoff and clear error reporting.

Container startup ordering can improve local development experience, but it is not a substitute for runtime dependency handling.

Database migrations should run as a controlled deployment operation, not independently from every application replica.

## 10. Health checks

Distinguish three types of health signals.

| Check | Meaning |
|---|---|
| Liveness | Is the process alive and able to make progress? |
| Readiness | Can this instance accept its intended workload? |
| Dependency health | Are required downstream services available? |

A failed downstream dependency should not automatically cause every application process to restart.

For example, a temporary Qdrant outage should make retrieval unavailable or degraded, but should not necessarily restart the management plane.

Health endpoints should not expose credentials, internal configuration, or sensitive infrastructure details.

## 11. Graceful shutdown

A service should shut down deliberately when receiving a termination signal.

### 11.1 Go services

Expected sequence:

1. Stop accepting new work.
2. Stop accepting new HTTP requests or uploads.
3. Allow in-flight requests to complete within a bounded timeout.
4. Cancel background tasks.
5. Close database and storage connections.
6. Flush required telemetry.
7. Exit.

For the ingestion gateway, an upload interrupted during shutdown must remain recoverable through its upload session.

### 11.2 Python workers

Expected sequence:

1. Stop claiming new jobs.
2. Allow current jobs to finish within the shutdown budget.
3. If a job cannot finish, stop safely.
4. Ensure the lease is not incorrectly retained indefinitely.
5. Allow the scheduler to recover expired leases.
6. Close external connections and temporary resources.

A worker must not mark a job successful if the indexing and metadata publication steps did not complete.

### 11.3 Edge connectors

Expected sequence:

1. Stop new discovery work.
2. Finish or safely pause active uploads.
3. Persist synchronization state in SQLite.
4. Close network connections.
5. Exit.

An interrupted upload must resume after restart without corrupting the document version.

## 12. Scaling strategy

### 12.1 Ingestion gateway

The gateway should be stateless with respect to authoritative document data.

Multiple replicas can receive uploads when:

- Upload session state is persisted in PostgreSQL.
- Uploaded parts are stored in shared object storage or another shared durable location.
- Session ownership and authorization are checked consistently.
- No correctness depends on local gateway memory.

This allows horizontal scaling behind a load balancer.

### 12.2 Python workers

Workers are designed to scale horizontally.

Multiple workers claim jobs through PostgreSQL using the established lease and fencing model.

Increase worker count only after observing:

- Queue age.
- CPU saturation.
- Memory pressure.
- Object storage throughput.
- Qdrant write throughput.
- PostgreSQL contention.

More workers can reduce throughput if they overwhelm shared dependencies.

### 12.3 Scheduler

The scheduler performs recovery and retry coordination.

If multiple instances run simultaneously, scheduling operations must be safe under concurrency.

Use database coordination, conditional updates, or another explicit ownership mechanism. Do not assume that deploying two scheduler replicas provides safe failover automatically.

### 12.4 Retrieval API

The retrieval API can scale horizontally, provided authorization and active processing-version resolution remain consistent.

Cache only where invalidation and tenant isolation are well-defined.

### 12.5 Storage services

PostgreSQL, MinIO/S3, and Qdrant have different scaling requirements.

Do not treat them as one generic storage layer.

- PostgreSQL scaling depends on transactional workload, connection pressure, and I/O.
- Object storage scaling depends on capacity, throughput, and durability.
- Qdrant scaling depends on vector count, dimensionality, indexing, memory, and query workload.

Each requires independent capacity planning and recovery procedures.

## 13. Persistence and backups

### 13.1 Authoritative state

| Data | Authoritative location |
|---|---|
| Connector registration | PostgreSQL |
| Tenant and authorization metadata | PostgreSQL |
| Document metadata and versions | PostgreSQL |
| Upload session state | PostgreSQL |
| Raw document contents | MinIO/S3 |
| Processing jobs and leases | PostgreSQL |
| Vector embeddings | Qdrant |
| Local connector synchronization state | SQLite |

Local caches and temporary worker files are not authoritative.

### 13.2 Backup strategy

Back up:

- PostgreSQL database.
- Raw object storage.
- Qdrant data or a supported snapshot.
- Required configuration and deployment definitions.
- Certificate and key material using a secure backup mechanism.

A database backup without the corresponding raw documents is incomplete for full document recovery.

Likewise, object storage without metadata may leave documents difficult to identify and process.

### 13.3 Recovery objectives

Define two operational targets:

- **RPO:** Maximum acceptable amount of data loss.
- **RTO:** Maximum acceptable recovery time.

These values must be chosen according to deployment expectations, not assumed from the software architecture.

Backups must be tested by restoring into an isolated environment.

A backup that has never been restored is not a verified recovery mechanism.

## 14. Deployment and upgrade strategy

### 14.1 Versioning

Each service image should have an identifiable version.

Example:

```text
management:v0.4.0
ingestion:v0.4.0
retrieval:v0.4.0
worker:v0.4.0
```

Record the deployed versions and relevant processing configuration.

The processing version must continue to identify the extraction, chunking, and embedding configuration used to create a vector index.

### 14.2 Database migrations

Use backward-compatible schema changes where possible.

Prefer the expand-and-contract approach:

1. Add new nullable columns or tables.
2. Deploy application code compatible with old and new schema.
3. Backfill data.
4. Switch application reads and writes.
5. Verify old paths are no longer used.
6. Remove obsolete schema in a later deployment.

Avoid destructive schema migrations during rolling deployments.

Migrations should be versioned, reviewed, and executed through a controlled deployment step.

### 14.3 Rollback

Application rollback should not require restoring the entire database for every failed deployment.

Design schema changes so that the previous application version can continue operating during the rollback window.

However, irreversible data transformations may require a forward fix or a dedicated recovery operation.

Never assume that reverting a container image automatically reverses its database or object storage side effects.

### 14.4 Worker compatibility

Workers should validate the processing version and job payload they receive.

During rolling upgrades, old and new worker versions may temporarily coexist.

Avoid assigning jobs requiring unsupported processing configurations to incompatible workers.

A deployment should make worker compatibility explicit rather than relying on accidental compatibility.

## 15. Observability

Every deployment should provide:

- Structured logs.
- Service metrics.
- Health endpoints.
- Request correlation IDs.
- Distributed tracing where useful.
- Version and build information.

Important operational signals include:

| Area | Signals |
|---|---|
| Gateway | Request rate, upload throughput, active uploads, errors |
| Connectors | Last heartbeat, upload failures, synchronization lag |
| Scheduler | Recovery count, expired leases, retry backlog |
| Workers | Active jobs, processing duration, failures, resource use |
| PostgreSQL | Connections, transaction latency, locks, disk usage |
| Object storage | Capacity, request latency, errors |
| Qdrant | Query latency, write latency, collection size |
| Retrieval | Request latency, result count, error rate |

Operational metrics should support diagnosis, not merely produce dashboards.

For example, a rising queue age with low worker CPU may indicate a dependency bottleneck rather than insufficient worker count.

## 16. Security and supply-chain controls

Production deployments should include:

- TLS for external communication.
- mTLS or equivalent strong service identity where appropriate.
- Tenant-scoped authorization.
- Least-privilege database and storage credentials.
- Network segmentation.
- Non-root containers.
- Image vulnerability scanning.
- Dependency updates.
- Restricted worker execution.
- Secret rotation.
- Audit logging for sensitive administrative operations.

Internal network placement must never be treated as proof of authorization.

A compromised worker should not automatically gain administrative access to the management plane or unrestricted access to other tenants' data.

## 17. Operational runbooks

At minimum, prepare procedures for:

| Incident | Operational response |
|---|---|
| PostgreSQL unavailable | Stop or defer dependent work, recover DB, verify job state |
| Object storage unavailable | Reject or defer uploads and processing reads |
| Qdrant unavailable | Pause indexing or degrade retrieval, then reconcile |
| Worker crash | Let lease recovery reassign the job |
| Gateway crash during upload | Resume or expire upload session safely |
| Connector offline | Preserve state and reconnect when available |
| Certificate expired | Execute controlled renewal or re-enrollment |
| Disk exhaustion | Identify growth source, protect authoritative data, expand or reclaim safely |
| Queue backlog | Identify bottleneck before adding workers |
| Failed deployment | Roll back compatible application version or deploy forward fix |
| Corrupted index | Rebuild from authoritative documents and processing metadata |

Runbooks should include detection signals, immediate containment, recovery steps, validation, and post-incident follow-up.

## 18. Deployment acceptance tests

Before calling a deployment production-ready, verify:

- Services start after dependencies become available.
- Services recover after dependency restarts.
- Connectors reconnect after platform restarts.
- Uploads survive gateway restarts.
- Workers recover jobs after process termination.
- Scheduler recovery does not duplicate unsafe side effects.
- Multiple gateway replicas can handle the same upload-session model.
- Multiple workers can claim jobs without conflicting ownership.
- Database migrations work with the intended upgrade sequence.
- Backup restoration succeeds.
- Resource limits prevent uncontrolled worker growth.
- Secrets do not appear in logs or container images.
- Public network exposure matches the intended security boundary.
- Monitoring detects queue growth and storage exhaustion.

## 19. Initial deployment recommendation

For V1:

1. Use Docker Compose for local development and integration testing.
2. Keep the management plane, ingestion gateway, and retrieval API as separate Go services.
3. Run the scheduler as a background role within an existing Go service.
4. Run Python workers as independent processes or containers.
5. Use PostgreSQL for application state and the initial job queue.
6. Use MinIO for local and self-hosted object storage; support S3-compatible storage through configuration.
7. Use Qdrant as the vector database.
8. Keep PostgreSQL, MinIO, and Qdrant on private networks.
9. Use persistent volumes and off-host backups.
10. Introduce orchestration or additional infrastructure only when operational evidence justifies it.

The objective is a system that can be deployed, observed, recovered, and upgraded by a small engineering team.

## 20. Open questions

| ID | Question | Priority |
|---|---|---|
| OP-001 | What are the initial deployment targets: self-hosted, managed cloud, or both? | High |
| OP-002 | What RPO and RTO should the first production deployment target? | High |
| OP-003 | What is the expected maximum document size? | High |
| OP-004 | What are the expected connector and tenant counts? | Medium |
| OP-005 | Should the first production deployment support multi-host operation? | Medium |
| OP-006 | Which secret management mechanism should be supported first? | Medium |
| OP-007 | What worker CPU, memory, and temporary-disk limits are appropriate? | High |
| OP-008 | Which metrics and alerting backend should be supported? | Medium |
| OP-009 | Should MinIO be the primary self-hosted object store or only a development option? | Medium |
| OP-010 | What compatibility policy should apply to rolling worker upgrades? | High |

---

## 21. Completion criteria

This document is ready for implementation refinement when:

- Deployment units and logical responsibilities are clearly separated.
- Network boundaries and service dependencies are defined.
- Configuration and secrets are handled separately.
- Resource limits are specified for expensive workloads.
- Startup and shutdown behavior is defined.
- Persistence and backup requirements are documented.
- Upgrade and rollback procedures are understood.
- Operational recovery scenarios have corresponding runbooks.
- The initial deployment can run without Kubernetes, Redis, or Temporal.