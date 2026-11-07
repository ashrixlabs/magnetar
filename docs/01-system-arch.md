# System Overview

**Document type:** Technical Foundation  
**Status:** Proposed  
**Version:** 0.2  
**Last updated:** November 5, 2026

---

## 1. Introduction

### 1.1 Purpose

This document provides a high-level introduction to the platform, its objectives, primary capabilities, architectural principles, and major system components.

The platform is a distributed data ingestion and processing infrastructure designed to collect documents from remote customer environments, transfer them reliably to centralized infrastructure, process their contents, and make extracted information available for downstream applications.

The system combines lightweight Go-based edge connectors, a centralized management plane, a Go-based ingestion plane, PostgreSQL-backed job processing, Python processing workers, object storage, and vector indexing.

Its initial focus is document ingestion and intelligent document processing, with an architecture designed to support additional data sources and processing workloads in the future.

### 1.2 Vision

Build an open-source, distributed data infrastructure platform that simplifies the collection, movement, processing, and indexing of data across geographically and network-separated environments.

The platform should allow organizations to deploy lightweight connectors inside their infrastructure and centrally manage data ingestion without requiring inbound network access to customer environments.

It should provide reliable data movement, durable processing, extensible transformation capabilities, and observable execution across the entire ingestion lifecycle.

### 1.3 Problem Statement

Organizations often store valuable information across multiple isolated environments:

- Internal file servers.
- Network-attached storage.
- Virtual machines.
- Linux servers.
- Remote offices.
- Private cloud environments.
- On-premises infrastructure.

Collecting and processing information from these environments introduces several challenges:

1. **Network isolation:** Customer infrastructure frequently operates behind firewalls, NAT, and restrictive network policies.
2. **Unreliable connectivity:** Large files cannot always be transferred in a single uninterrupted operation.
3. **Data discovery:** Identifying newly created, modified, and deleted files requires persistent state and reconciliation.
4. **Processing complexity:** Documents contain structural information that simple text extraction frequently loses.
5. **Processing reliability:** Long-running extraction and embedding operations must recover from failures without unnecessarily repeating completed work.
6. **Operational complexity:** Managing connectors, processing workloads, storage, and system health across multiple environments requires centralized coordination.
7. **Scalability:** Ingestion and processing workloads have different resource requirements and must scale independently.

The platform addresses these problems through a distributed architecture that separates data collection, ingestion, job coordination, and processing.

---

## 2. Platform Objectives

### 2.1 Primary Objectives

The platform aims to:

- Provide lightweight, remotely managed data connectors.
- Support outbound-first communication from customer environments.
- Discover and track filesystem changes.
- Transfer large files reliably using resumable uploads.
- Persist raw data in S3-compatible object storage.
- Maintain durable metadata and document version history.
- Coordinate processing through PostgreSQL-backed jobs.
- Execute document processing using Python workers.
- Extract structured information from complex documents.
- Generate vector embeddings and maintain searchable indexes.
- Support independent scaling of infrastructure components.
- Provide observability into ingestion and processing operations.
- Support multiple customer environments with tenant isolation.

### 2.2 Secondary Objectives

The architecture should eventually support:

- Additional document formats.
- Multiple embedding providers.
- Alternative document processing engines.
- Structured data ingestion.
- Database ingestion.
- Audio and image processing.
- Additional transformation pipelines.
- Multiple processing destinations.
- Integration with external data and AI platforms.

These are architectural extension goals, not requirements for the initial release.

### 2.3 Non-Goals

The initial platform is not intended to:

- Replace general-purpose distributed storage systems.
- Replace enterprise content management systems.
- Provide a complete document management interface.
- Implement its own machine learning models.
- Build a general-purpose vector database.
- Build a general-purpose workflow orchestration engine.
- Provide a complete RAG application.
- Execute arbitrary customer-provided code inside processing workers.

The platform focuses on reliable data ingestion and processing infrastructure rather than building every downstream application that consumes the resulting data.

---

## 3. Primary Use Cases

### 3.1 Remote Document Ingestion

An organization deploys a Go connector on a remote Linux server containing documents.

The connector discovers files, tracks their state, identifies new or modified content, and uploads relevant files to the centralized platform.

The connector communicates outbound without requiring the customer to expose an inbound service port.

### 3.2 Automated Document Processing

After a document is successfully uploaded:

1. The platform records its metadata.
2. A processing job is created in PostgreSQL.
3. A Python worker claims the job.
4. The worker retrieves the original document from object storage.
5. Docling extracts document structure and content.
6. The processing pipeline generates logical chunks.
7. An embedding model generates vector representations.
8. The resulting vectors are stored in Qdrant.
9. The processing job and document metadata are updated.

### 3.3 Multi-Environment Data Collection

An organization operates multiple remote environments.

Each environment runs one or more connectors.

The centralized management plane maintains connector identities, distributes configuration, and monitors connector health.

The ingestion infrastructure accepts data from these environments independently of the management communication channel.

### 3.4 Document Reprocessing

An organization changes its document extraction configuration or embedding model.

The platform should support generating a new processing version from an existing document version without requiring the original document to be uploaded again.

Previously generated representations should remain available until the replacement processing version has completed and been validated.

### 3.5 Failure Recovery

A document upload or processing operation encounters a failure.

The platform should recover using persisted state, worker leases, retry scheduling, and idempotent processing.

Recovery should not depend on the original connector process or processing worker remaining alive.

---

## 4. System Context

The platform operates between customer-controlled infrastructure and centralized processing infrastructure.

### 4.1 External Actors

| Actor | Responsibility |
|---|---|
| Customer administrator | Deploys and configures connectors |
| Customer infrastructure | Hosts source documents |
| Edge connector | Discovers and transfers data |
| Platform administrator | Manages platform infrastructure |
| Downstream application | Consumes processed document data |
| External storage provider | Provides object storage when using an external S3 service |

### 4.2 System Context Diagram

```mermaid
flowchart TB
    Admin["Customer Administrator"]
    Source["Customer Filesystems / NAS"]
    Connector["Go Edge Connector"]

    Platform["Central Data Platform"]

    Operator["Platform Administrator"]
    Consumer["Downstream Applications"]

    Admin --> Connector
    Source --> Connector

    Connector -->|"Outbound authenticated communication"| Platform

    Operator --> Platform
    Platform -->|"Processed data / indexes"| Consumer
```

The platform does not require customer infrastructure to expose publicly accessible inbound connector endpoints.

---

## 5. High-Level Architecture

The platform consists of six logical components organized into three major planes and a shared storage layer.

### 5.1 Edge Connector

**Technology:** Go, SQLite, fsnotify.

The edge connector operates inside customer-controlled infrastructure.

Its responsibilities include:

- Filesystem discovery.
- Event-driven change detection.
- Periodic filesystem reconciliation.
- File metadata collection.
- SHA-256 content hashing.
- Local state persistence.
- Upload coordination.
- Communication with centralized infrastructure.

The connector maintains enough local state to recover from process restarts and temporary network failures.

Filesystem notifications are treated as change-detection signals rather than the authoritative source of filesystem state.

### 5.2 Management Plane

**Technology:** Go, gRPC, mTLS.

The management plane handles connector lifecycle and fleet coordination.

Its responsibilities include:

- Connector registration.
- Connector identity.
- Authentication and authorization.
- Certificate lifecycle management.
- Configuration distribution.
- Connector heartbeats.
- Health monitoring.
- Administrative operations.

The management plane is logically separated from bulk data ingestion.

It does not transport document payloads.

### 5.3 Ingestion Plane

**Technology:** Go, HTTP streaming, PostgreSQL, MinIO/S3.

The ingestion plane receives uploaded data and establishes durable ingestion records.

Its responsibilities include:

**Ingestion Gateway**

- Receives upload requests.
- Validates upload authorization.
- Manages upload sessions.
- Coordinates resumable uploads.
- Streams incoming data to object storage.
- Verifies completed uploads.
- Records document versions and metadata.
- Creates processing jobs.

**Job Coordination**

- Makes pending jobs available to workers.
- Supports atomic job claiming.
- Tracks worker ownership and leases.
- Handles retry scheduling.
- Recovers expired jobs.
- Coordinates job state transitions.

Job coordination is backed by PostgreSQL. The initial implementation does not require a separate message broker or workflow engine.

The scheduler and recovery logic may initially run as background tasks within an existing Go service.

### 5.4 Storage Layer

**Technology:** PostgreSQL, MinIO/S3.

The platform uses different storage systems for different data types.

**PostgreSQL**

Stores application-owned metadata and job state, including:

- Tenants.
- Connectors.
- Documents.
- Document versions.
- Upload sessions.
- Processing configurations.
- Processing jobs.
- Job attempts and lease information.
- Processing state projections.
- Audit records.

PostgreSQL is also the durable coordination mechanism for the initial background processing queue.

**Object Storage**

Stores original documents and potentially large intermediate processing artifacts.

The initial implementation uses MinIO or another S3-compatible storage service.

Raw document content is not stored directly in PostgreSQL.

### 5.5 Processing Workers

**Technology:** Python, Docling, FastEmbed.

The processing plane executes document-processing jobs.

Its responsibilities include:

- Claiming eligible processing jobs.
- Retrieving original documents.
- Document parsing.
- Layout and structural extraction.
- Structure-aware chunking.
- Embedding generation.
- Vector insertion.
- Processing result reporting.
- Lease renewal and failure reporting.

Workers operate independently and can be deployed in multiple instances.

They claim jobs through PostgreSQL rather than receiving work through a separate workflow engine.

### 5.6 Indexing Layer

**Technology:** Qdrant, PostgreSQL.

Qdrant stores vector representations and associated retrieval payloads.

PostgreSQL maintains application-level document metadata and processing state.

Document and processing version identities distinguish different representations of the same source document.

A processing version must not become visible to retrieval until its indexing operation has completed and the version has been published.

---

## 6. High-Level Data Lifecycle

The initial document ingestion lifecycle follows these stages.

### Stage 1: Discovery

The Go connector discovers files within configured filesystem locations.

It combines filesystem events with periodic reconciliation to identify changes.

### Stage 2: Local State Management

The connector records relevant file metadata and synchronization state in SQLite.

SHA-256 hashing is used to identify content changes.

### Stage 3: Upload Initiation

The connector requests an upload session from the ingestion gateway.

The platform validates the connector identity, tenant authorization, and upload parameters.

### Stage 4: Data Transfer

The connector streams the file through the HTTP ingestion gateway.

Large files can be transferred through multiple independently retryable parts.

### Stage 5: Durable Ingestion

The gateway completes the object storage operation and verifies the resulting object.

A database transaction records the committed document version and creates its processing job.

The platform only acknowledges a committed upload after the required object and metadata durability conditions have been met.

### Stage 6: Job Claiming

A Python worker polls PostgreSQL and atomically claims an eligible job using `FOR UPDATE SKIP LOCKED`.

The worker receives a lease and a claim generation identifying its current ownership.

### Stage 7: Document Processing

The worker retrieves the original document.

Docling extracts the document structure and content.

The pipeline performs chunking and embedding generation.

### Stage 8: Indexing

Generated vectors are inserted into Qdrant using deterministic identities associated with the document and processing version.

### Stage 9: Completion and Publication

The worker records successful indexing and processing completion.

The application updates the processing version state.

The completed version becomes eligible for downstream retrieval according to the indexing visibility policy.

---

## 7. Architectural Principles

### 7.1 Separation of Responsibilities

Each subsystem should have a clearly defined responsibility.

The edge connector should not implement document extraction.

The management plane should not transport binary files.

The ingestion gateway should not perform expensive document processing.

The job scheduler should coordinate job availability and recovery, not execute document processing.

Processing workers should not own connector lifecycle management.

### 7.2 Independent Scalability

Components should be independently deployable and scalable according to their resource requirements.

For example:

- Ingestion gateways scale according to upload concurrency and bandwidth.
- Python workers scale according to processing demand and available CPU/memory.
- Job scheduling scales according to queue volume and recovery workload.
- Management services scale according to connector fleet size.

### 7.3 Durable State

Important system transitions must be represented by persisted state.

In-memory state must not be the only source of truth for:

- Upload completion.
- Document version creation.
- Job creation.
- Job ownership.
- Processing completion.
- Index publication.

### 7.4 At-Least-Once Execution

Distributed operations can execute more than once because of retries, timeouts, and worker crashes.

The system targets at-least-once job execution with idempotent side effects.

It does not claim exactly-once execution across independent services.

### 7.5 Lease-Based Job Ownership

A worker's claim is temporary.

Workers renew their leases while processing.

Expired leases allow recovery, but an expired worker must not be able to overwrite the result of a newer worker.

Claim generations or fencing tokens are used to enforce ownership during state transitions.

### 7.6 Idempotent Operations

Externally visible operations must support safe retries.

This includes:

- Upload completion.
- Document version creation.
- Job creation.
- Job claiming.
- Vector upserts.
- Processing state transitions.

### 7.7 Failure Isolation

A failure in one subsystem should not unnecessarily prevent unrelated subsystems from operating.

For example, temporary worker unavailability should not automatically prevent the ingestion gateway from accepting and durably committing new uploads, provided storage and metadata dependencies remain healthy.

### 7.8 Extensibility

Processing engines, embedding providers, and data sources should be replaceable through well-defined interfaces.

The platform should not depend on Docling or a particular embedding model as permanent architectural requirements.

### 7.9 Security by Design

The platform must authenticate and authorize communication between its components.

Tenant identity and authorization must be enforced across management, ingestion, storage, processing, and indexing boundaries.

---

## 8. Initial Technology Stack

| Layer | Technology | Responsibility |
|---|---|---|
| Edge | Go | Connector implementation |
| Local state | SQLite | Connector persistence |
| Filesystem events | fsnotify | Change detection |
| Management API | gRPC | Fleet communication |
| Authentication | mTLS | Service and connector identity |
| Ingestion API | HTTP | File transfer |
| Object storage | MinIO / S3 | Raw and intermediate artifacts |
| Application database | PostgreSQL | Metadata and job queue |
| Processing runtime | Python | Document processing |
| Extraction | Docling | Document structure extraction |
| Embeddings | FastEmbed | Vector generation |
| Vector database | Qdrant | Vector indexing |

Technology selections are initial implementation choices and may evolve as requirements and performance measurements become clearer.

---

## 9. Reliability and Consistency Model

The platform operates across multiple independent services and storage systems.

It does not assume that distributed operations can be committed atomically across all components.

Instead, it uses:

- Durable application metadata.
- PostgreSQL transactions.
- Atomic job claiming.
- Worker leases and heartbeats.
- Claim generations and fencing.
- Idempotent external operations.
- Retry scheduling with backoff.
- Reconciliation processes.

The system targets at-least-once execution with idempotent side effects.

The following states must remain conceptually distinct:

1. File discovered.
2. Upload committed.
3. Processing job created.
4. Job claimed.
5. Document processed.
6. Vectors written.
7. Processing version published.

A successful upload does not imply successful document processing.

A successful vector insertion does not necessarily imply that the complete document index is ready for retrieval.

The platform must make these distinctions visible through application metadata and observability.

---

## 10. Initial Scope and Future Evolution

### Initial Release

The first implementation will focus on:

- Linux-based Go connectors.
- Filesystem discovery and reconciliation.
- Persistent connector state.
- SHA-256 content detection.
- Resumable HTTP uploads.
- MinIO/S3 raw document storage.
- PostgreSQL application metadata.
- PostgreSQL-backed job processing.
- Lease-based worker coordination.
- Python document processing workers.
- Docling extraction.
- Structure-aware chunking.
- Embedding generation.
- Qdrant indexing.

### Future Capabilities

Potential future extensions include:

- Multi-region ingestion.
- Additional connector platforms.
- Database ingestion.
- Event streaming.
- Audio and video processing.
- Alternative document processing engines.
- Distributed processing pools.
- Dedicated queue infrastructure.
- Additional vector and search backends.
- Advanced data transformation pipelines.

These capabilities must be introduced without compromising the reliability and simplicity of the core ingestion architecture.

---

## 11. Open Architectural Questions

| ID | Question | Priority |
|---|---|---|
| OQ-001 | What is the exact resumable upload protocol? | High |
| OQ-002 | How are upload sessions expired and cleaned up? | High |
| OQ-003 | What is the authoritative document identity model? | High |
| OQ-004 | How are processing versions identified? | High |
| OQ-005 | How is incomplete vector indexing prevented from becoming visible? | High |
| OQ-006 | What are the tenant isolation guarantees? | High |
| OQ-007 | How are document deletions propagated? | High |
| OQ-008 | What are the initial resource and concurrency limits? | Medium |
| OQ-009 | How are connector configurations versioned and synchronized? | Medium |
| OQ-010 | What are the initial retention policies for raw and intermediate data? | Medium |
| OQ-011 | What are the worker lease and heartbeat policies? | High |
| OQ-012 | How are expired jobs recovered safely? | High |
| OQ-013 | How are transient and permanent processing failures classified? | High |
| OQ-014 | How is job creation reconciled with committed document versions? | High |
| OQ-015 | What are the initial queue concurrency and backpressure policies? | High |

These questions will be addressed in the detailed architecture and subsystem design documents.

---

## 12. Document Status

This document establishes the conceptual foundation of the platform and reflects the decision to use PostgreSQL-backed job processing for the initial release.

It does not constitute a complete implementation specification.

Detailed protocols, database schemas, job state transitions, security policies, failure guarantees, and deployment requirements will be defined in subsequent technical documents.

**Next document:** `02-architecture/system-context.md`

**Objective:** Define the system's external boundaries, actors, trust relationships, communication paths, and interactions with external infrastructure.