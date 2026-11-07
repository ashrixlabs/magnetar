# System Context

**Document type:** Architecture  
**Status:** Proposed  
**Version:** 0.2  
**Last updated:** November 5, 2026  
**Parent document:** `01-overview/system-overview.md`

---

## 1. Purpose

This document describes the system context of the distributed data ingestion and processing platform.

It identifies:

- External actors and systems.
- System boundaries.
- Trust boundaries.
- Communication relationships.
- Major inbound and outbound interactions.
- External infrastructure dependencies.
- Security responsibilities across boundaries.

The purpose is to establish a shared understanding of how the platform interacts with its environment before defining the internal architecture of individual components.

---

## 2. System Boundary

The platform operates across two primary environments:

1. Customer-controlled infrastructure, where source data resides.
2. Platform-controlled infrastructure, where data is ingested, processed, stored, and indexed.

The two environments may be separated by NAT, firewalls, private networks, VPNs, and other network restrictions.

The platform supports outbound-first communication from customer environments.

### 2.1 Customer Environment

The customer environment contains:

- Source filesystems.
- Linux servers or virtual machines.
- Network-attached storage.
- Go edge connectors.
- Connector-local SQLite databases.
- Customer network and security controls.

The platform does not assume administrative control over the customer's infrastructure.

The connector operates with explicitly granted filesystem permissions and communicates with the central platform through authenticated outbound connections.

### 2.2 Platform Environment

The platform environment contains:

- Management plane.
- Ingestion gateway.
- Job scheduling and recovery logic.
- PostgreSQL.
- MinIO/S3 object storage.
- Python processing workers.
- Qdrant.
- Administrative interfaces and monitoring infrastructure.

The platform owns the lifecycle of its internal services and is responsible for coordinating ingestion and processing.

### 2.3 External Systems

The platform may interact with external infrastructure, including:

- External S3-compatible storage providers.
- External embedding providers, if enabled.
- External identity providers, if introduced.
- Downstream applications consuming indexed data.
- Monitoring and alerting systems.

External dependencies must be explicitly identified and governed by defined authentication, authorization, availability, and failure-handling policies.

---

## 3. External Actors

| Actor | Environment | Responsibility |
|---|---|---|
| Customer administrator | Customer | Installs and configures connectors |
| Customer filesystem | Customer | Provides source documents |
| Edge connector | Customer | Discovers and transfers documents |
| Platform administrator | Platform | Operates and manages the platform |
| Downstream application | External / Platform | Retrieves processed information |
| Storage provider | External / Platform | Stores raw and intermediate objects |
| Identity provider | External, optional | Provides external identity integration |
| Monitoring system | Platform / External | Receives telemetry and alerts |

### 3.1 Customer Administrator

The customer administrator controls connector installation and configuration.

Responsibilities include:

- Selecting source directories.
- Providing filesystem permissions.
- Deploying and upgrading connectors.
- Configuring network access to platform endpoints.
- Managing local operational requirements.

The customer administrator should not need to expose inbound network services to enable document ingestion.

### 3.2 Platform Administrator

The platform administrator is responsible for:

- Operating platform infrastructure.
- Managing tenants and connector registrations.
- Defining ingestion policies.
- Monitoring service health.
- Managing certificates and access policies.
- Investigating failures.
- Managing retention and resource policies.

Administrative access must be separated from ordinary connector and processing identities.

### 3.3 Downstream Application

A downstream application consumes processed document information.

Depending on the platform's eventual API design, it may:

- Search indexed documents.
- Retrieve document metadata.
- Retrieve document chunks.
- Query vector representations.
- Retrieve authorized source documents.

Downstream access must enforce tenant and document-level authorization.

---

## 4. System Context Diagram

```mermaid
flowchart TB
    subgraph CUSTOMER["Customer-Controlled Environment"]
        ADMIN["Customer Administrator"]
        FS["Source Filesystems / NAS"]
        CONNECTOR["Go Edge Connector"]
        SQLITE[("Connector SQLite State")]

        ADMIN --> CONNECTOR
        FS --> CONNECTOR
        CONNECTOR <--> SQLITE
    end

    subgraph PLATFORM["Platform-Controlled Environment"]
        MANAGEMENT["Management Plane"]
        INGESTION["Ingestion Plane"]
        DATABASE[("PostgreSQL")]
        OBJECTS[("MinIO / S3")]
        WORKERS["Python Processing Workers"]
        QDRANT[("Qdrant")]

        MANAGEMENT --> DATABASE
        INGESTION --> DATABASE
        INGESTION --> OBJECTS
        WORKERS <--> DATABASE
        WORKERS --> OBJECTS
        WORKERS --> QDRANT
    end

    subgraph EXTERNAL["External Consumers"]
        CONSUMER["Downstream Applications"]
        OPERATOR["Platform Administrator"]
        OBSERVABILITY["Monitoring / Alerting"]
    end

    CONNECTOR -->|"Authenticated management communication"| MANAGEMENT
    CONNECTOR -->|"Authenticated document uploads"| INGESTION

    CONSUMER -->|"Authorized retrieval"| QDRANT
    CONSUMER -->|"Metadata and authorization"| DATABASE

    OPERATOR --> MANAGEMENT
    PLATFORM --> OBSERVABILITY
```

The diagram represents logical interactions. It does not imply that every component must communicate directly with every other component.

In particular:

- The connector does not communicate directly with PostgreSQL.
- The connector does not communicate directly with Qdrant.
- The connector does not communicate directly with Python workers.
- The Python workers claim jobs through PostgreSQL.
- The ingestion plane does not perform expensive document processing.
- PostgreSQL coordinates the initial processing queue.

---

## 5. Trust Boundaries

The platform crosses multiple security boundaries. Authentication alone is insufficient to establish authorization.

### 5.1 Customer-to-Platform Boundary

This boundary separates customer-controlled infrastructure from platform-controlled infrastructure.

It is crossed by:

- Connector registration.
- Connector authentication.
- Configuration retrieval.
- Heartbeat communication.
- Document upload requests.
- Document payload transfer.

Security requirements:

- All communication must use TLS.
- Connector identity must be independently verifiable.
- Connector credentials must support rotation and revocation.
- Every operation must be authorized against the connector's tenant and assigned permissions.
- Upload requests must have explicit size and resource limits.
- The platform must not trust tenant identifiers supplied by an untrusted request without verifying their relationship to the authenticated connector.

The connector should use outbound connections only for the initial architecture.

### 5.2 Management-to-Connector Boundary

The management plane distributes configuration and receives connector status.

The connector must authenticate the management service.

The management service must authenticate the connector.

Configuration updates must be:

- Associated with a specific connector or authorized connector group.
- Versioned.
- Validated by the connector.
- Applied in a controlled manner.
- Observable through configuration version reporting.

A connector should not blindly execute arbitrary instructions received from the management plane.

Configuration distribution and remote command execution must be treated as separate capabilities.

### 5.3 Ingestion Boundary

The ingestion gateway accepts data from remote connectors.

This is a high-risk boundary because it processes untrusted network traffic and potentially untrusted files.

Security requirements include:

- Authentication and tenant authorization.
- Upload session ownership validation.
- Maximum file and part sizes.
- Maximum concurrent uploads.
- Request timeouts.
- Checksum validation.
- Storage quota enforcement.
- Safe handling of interrupted uploads.
- Protection against resource exhaustion.
- Strict validation of object ownership and storage keys.

The gateway must never allow a connector to select arbitrary object storage paths or overwrite another tenant's objects.

### 5.4 Processing Boundary

Processing workers consume uploaded documents.

Documents must be treated as untrusted input, even after successful upload.

Document parsers may encounter:

- Malformed files.
- Extremely large files.
- Recursive or deeply nested structures.
- Decompression bombs.
- Parser vulnerabilities.
- Unexpected embedded content.
- Resource-intensive layouts.

Workers should run with restricted permissions and explicit CPU, memory, execution-time, and concurrency limits.

Where practical, document parsing should be isolated from services holding broad database or infrastructure credentials.

### 5.5 Storage and Indexing Boundary

Object storage, PostgreSQL, and Qdrant have separate responsibilities and access requirements.

Access should be granted according to component responsibilities rather than shared broad credentials.

Examples:

- The ingestion gateway can write authorized raw objects.
- Processing workers can read authorized source objects.
- Processing workers can write their assigned vector records.
- Application services can access application metadata.
- Downstream retrieval services can access only authorized indexed content.

The platform must prevent one tenant from retrieving or modifying another tenant's data.

---

## 6. Communication Relationships

| Source | Destination | Purpose | Communication |
|---|---|---|---|
| Edge connector | Management plane | Registration, heartbeat, configuration | gRPC over TLS |
| Edge connector | Ingestion gateway | Upload initiation and transfer | HTTP over TLS |
| Management plane | PostgreSQL | Connector and tenant metadata | PostgreSQL protocol |
| Ingestion gateway | PostgreSQL | Upload and document metadata; job creation | PostgreSQL protocol |
| Ingestion gateway | Object storage | Raw document persistence | S3 API |
| Python workers | PostgreSQL | Job claiming, leases, state transitions | PostgreSQL protocol |
| Python workers | Object storage | Retrieve source documents | S3 API |
| Python workers | Qdrant | Vector indexing | Qdrant API |
| Retrieval service | Qdrant | Vector search | Qdrant API |
| Retrieval service | PostgreSQL | Authorization and metadata lookup | PostgreSQL protocol |

This table describes logical responsibilities. Actual deployment may introduce additional internal services, proxies, or network segments.

### 6.1 Management Communication

Management communication carries relatively small control messages.

Examples include:

- Connector registration.
- Heartbeats.
- Configuration updates.
- Connector status.
- Administrative instructions.

It should remain independent of document payload transfer.

A temporary management-plane outage should not automatically destroy already committed upload state or prevent a connector from recovering previously authorized upload sessions, subject to the platform's credential and authorization policies.

### 6.2 Data Communication

Data communication carries document payloads.

The connector communicates directly with the ingestion gateway using HTTP over TLS.

The gateway streams data to object storage rather than buffering entire documents in application memory.

The data path must support:

- Large payloads.
- Interrupted connections.
- Retryable transfer operations.
- Bounded memory usage.
- Concurrent uploads.
- Transfer verification.

### 6.3 Job Coordination Communication

The ingestion plane creates processing jobs in PostgreSQL as part of the durable document commit transaction.

Python workers poll PostgreSQL and claim jobs using atomic database operations based on `FOR UPDATE SKIP LOCKED`.

A claimed job has:

- A worker identity.
- A claim generation.
- A lease expiration.
- A heartbeat timestamp.
- An attempt count.
- A scheduled retry time, where applicable.

The worker performs processing outside the database transaction.

It periodically renews its lease and conditionally updates the job only while it still owns the current claim generation.

Expired leases are recovered by scheduling logic.

The scheduler does not execute document processing itself.

### 6.4 Processing Communication

Processing workers retrieve raw objects from object storage, perform document processing, and write generated representations to Qdrant.

They update application-owned processing state through explicitly defined application interfaces or database access policies.

They do not depend on the ingestion gateway remaining available after the original upload has been committed.

---

## 7. Network Exposure Model

The initial deployment should minimize publicly exposed services.

### 7.1 Public or Customer-Reachable Endpoints

Depending on deployment topology, the following endpoints may need to be reachable by customer connectors:

- Management API.
- Ingestion API.

These endpoints should be protected by TLS, authentication, authorization, rate limits, and network-level controls.

### 7.2 Internal Services

The following services should normally remain on private networks:

- PostgreSQL.
- MinIO/S3.
- Python processing workers.
- Qdrant.
- Internal administrative services.

A service being on a private network does not remove the need for authentication and authorization.

Network isolation is an additional security control, not a substitute for application-level security.

### 7.3 Connector Network Requirements

The connector should require outbound access to the configured platform endpoints.

The initial design should not require:

- Public inbound ports on customer servers.
- Direct customer-to-customer connectivity.
- Public exposure of customer filesystems.
- Direct access from the platform to customer source directories.

Any future reverse communication or remote execution mechanism requires a separate security design.

---

## 8. External Dependency Failure

External dependencies introduce failure modes that must be reflected in component contracts.

| Dependency | Example failure | Expected system behavior |
|---|---|---|
| Customer filesystem | Directory unavailable | Report discovery failure; preserve existing state |
| Customer network | Connection interruption | Retry with backoff |
| Management plane | Service unavailable | Preserve local state; reconnect |
| Ingestion gateway | Upload interrupted | Resume using persisted upload state |
| Object storage | Temporary outage | Retry safely; do not mark upload committed |
| PostgreSQL | Database unavailable | Do not acknowledge a durable metadata commit |
| Python worker | Process crash | Lease expires; job becomes eligible for recovery |
| Qdrant | Indexing unavailable | Retry indexing; do not publish incomplete version |
| Embedding provider | Model unavailable | Retry according to policy; expose processing failure state |

A failure in an external dependency must not cause the platform to claim a state transition that has not actually completed.

For example, the gateway must not report a document as committed merely because it received all bytes from a connector. The object and the required application metadata must reach their defined durability conditions first.

---

## 9. Tenant Isolation Context

Tenant identity is a first-class boundary in the platform.

Every connector belongs to a tenant.

Documents discovered and uploaded by that connector must remain associated with the authorized tenant.

The platform must enforce tenant ownership across:

- Connector registration.
- Configuration distribution.
- Upload sessions.
- Document metadata.
- Processing jobs.
- Object storage keys and access policies.
- Processing records.
- Vector payloads.
- Retrieval operations.
- Administrative actions.

Tenant identifiers must be derived from authenticated identity and verified authorization context, not trusted solely because a client supplied them.

A tenant identifier in a database row or vector payload is useful metadata, but it is not by itself a security boundary.

The authorization layer must enforce access independently at every externally reachable operation.

---

## 10. Architectural Constraints

The following constraints guide subsequent component design.

1. Customer environments initiate outbound communication.
2. Bulk document transfer is isolated from management communication.
3. The ingestion gateway does not perform expensive document processing.
4. PostgreSQL coordinates the initial processing queue.
5. Python workers execute document-processing jobs.
6. Job ownership is temporary and protected by leases and claim generations.
7. Raw documents are stored durably outside application process memory.
8. Application metadata has an explicitly defined owner.
9. Processing workers treat documents as untrusted input.
10. Internal services are not assumed trustworthy merely because they run on private networks.
11. Tenant authorization is enforced at every relevant service boundary.
12. Downstream retrieval must not expose incomplete or unauthorized processing versions.

These constraints should be revisited only through explicit architecture decisions.

---

## 11. Open Questions

| ID | Question | Priority |
|---|---|---|
| SC-001 | Will management and ingestion use separate public hostnames and certificates? | High |
| SC-002 | Will connectors use mTLS directly or a separate token/bootstrap mechanism for initial registration? | High |
| SC-003 | Will the platform expose a dedicated retrieval API in the initial release? | Medium |
| SC-004 | Will object storage be private to the platform or externally hosted? | Medium |
| SC-005 | What isolation mechanism will be used for untrusted document parsing? | High |
| SC-006 | Will PostgreSQL tenant isolation use application enforcement, row-level security, or both? | High |
| SC-007 | How will tenant-specific storage quotas and rate limits be enforced? | High |
| SC-008 | What network segmentation will be used between platform services? | Medium |
| SC-009 | Which component owns the authoritative authorization policy? | High |
| SC-010 | What telemetry is permitted to leave customer environments? | Medium |
| SC-011 | What worker lease and heartbeat policies will be used? | High |
| SC-012 | How will expired jobs be recovered safely? | High |
| SC-013 | How will transient and permanent processing failures be classified? | High |
| SC-014 | How will job creation be reconciled with committed document versions? | High |
| SC-015 | What are the initial queue concurrency and backpressure policies? | High |

These questions must be resolved in the relevant subsystem designs and architecture decision records.

---

## 12. Document Status

This document establishes the external system context and trust boundaries for the PostgreSQL-backed processing architecture.

It does not yet define:

- Internal service interfaces.
- Detailed API schemas.
- Certificate issuance protocols.
- Database schemas.
- Network port assignments.
- Deployment topology.
- Detailed authorization policies.
- Exact job state transitions.

Those details will be specified in subsequent documents.

**Next document:** `02-architecture/architecture.md`

**Objective:** Define the internal component architecture, responsibilities, dependencies, data flows, and major interactions between the platform's subsystems.