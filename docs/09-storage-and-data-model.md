# Storage and Data Model Design

**Document:** `03-design/storage-and-data-model.md`  
**Version:** 0.1  
**Status:** Proposed  
**Last Updated:** November 5, 2026

---

## 1. Purpose

This document defines the persistent data architecture of the platform.

It establishes:

- Data ownership.
- Entity relationships.
- PostgreSQL schemas.
- Object storage organization.
- Connector-local SQLite state.
- Qdrant vector representation.
- Document and processing versioning.
- Data retention and deletion.
- Cross-storage consistency.
- Recovery and reconciliation.

The platform uses four storage systems:

| Storage | Responsibility |
|---|---|
| PostgreSQL | Authoritative application metadata and job coordination |
| MinIO/S3 | Raw documents and optional processing artifacts |
| SQLite | Connector-local synchronization state |
| Qdrant | Derived vector representations and retrieval metadata |

These systems have different consistency and durability characteristics.

The architecture must account for those differences explicitly.

## 2. Storage Architecture

### 2.1 Logical architecture

```mermaid
flowchart TD
    subgraph Customer["Customer Environment"]
        C[Edge Connector]
        SQ[(SQLite)]
        FS[Source Filesystem]
        C <--> SQ
        FS --> C
    end

    subgraph Platform["Platform Environment"]
        MP[Management Plane]
        IP[Ingestion Plane]
        W[Python Workers]
        S[Go Scheduler and Recovery]

        PG[(PostgreSQL)]
        OBJ[(MinIO / S3)]
        Q[(Qdrant)]

        MP <--> PG
        IP <--> PG
        IP <--> OBJ
        S <--> PG
        W <--> PG
        W <--> OBJ
        W <--> Q
    end

    C <--> MP
    C <--> IP
```

### 2.2 Ownership model

| Data | Authoritative owner |
|---|---|
| Tenant identity | PostgreSQL |
| Connector identity | PostgreSQL |
| Connector authorization | PostgreSQL |
| Connector configuration | PostgreSQL |
| Document identity | PostgreSQL |
| Document version metadata | PostgreSQL |
| Upload session state | PostgreSQL |
| Processing job state | PostgreSQL |
| Processing version state | PostgreSQL |
| Raw document bytes | MinIO/S3 |
| Intermediate processing artifacts | MinIO/S3, when persisted |
| Connector synchronization state | SQLite |
| Embedding vectors | Qdrant |
| Active processing version | PostgreSQL |

Qdrant does not determine whether a document is authorized or which processing version is active.

SQLite does not determine whether an upload was successfully committed by the platform.

PostgreSQL metadata references object storage and Qdrant records, but it does not contain the original document contents.

## 3. Core Data Model

### 3.1 Entity relationships

```mermaid
erDiagram
    TENANTS ||--o{ CONNECTORS : owns
    TENANTS ||--o{ DOCUMENTS : owns
    CONNECTORS ||--o{ UPLOAD_SESSIONS : creates
    DOCUMENTS ||--o{ DOCUMENT_VERSIONS : contains
    DOCUMENT_VERSIONS ||--o{ UPLOAD_SESSIONS : receives
    DOCUMENT_VERSIONS ||--o{ PROCESSING_VERSIONS : processed_as
    DOCUMENT_VERSIONS ||--o{ PROCESSING_JOBS : generates
    PROCESSING_VERSIONS ||--o{ PROCESSING_JOBS : executes
    PROCESSING_VERSIONS ||--o{ DOCUMENT_CHUNKS : contains
    TENANTS ||--o{ CONNECTOR_CONFIGS : scopes
    CONNECTORS ||--o{ CONNECTOR_CONFIGS : receives
    CONNECTORS ||--o{ CONNECTOR_CERTIFICATES : authenticates_with
```

The diagram represents logical relationships. Some relationships may be enforced through composite foreign keys or application-level constraints.

### 3.2 Important identifiers

| Identifier | Meaning |
|---|---|
| `tenant_id` | Customer boundary |
| `connector_id` | Installed connector instance |
| `source_id` | Configured filesystem source |
| `document_id` | Logical document identity |
| `document_version_id` | Immutable source-content version |
| `upload_session_id` | Upload operation |
| `processing_version_id` | Particular interpretation of a document version |
| `job_id` | Processing execution request |
| `chunk_id` | Deterministic retrieval-unit identity |
| `certificate_id` | Connector certificate record |

These identifiers must not be interchangeable.

In particular, a logical document is not the same thing as a document version, and a document version is not the same thing as a processing version.

## 4. PostgreSQL Data Model

PostgreSQL is the authoritative database for platform metadata.

It also provides the initial durable processing-job queue.

### 4.1 Database design principles

- Use UUID identifiers for externally referenced entities.
- Use foreign keys for important ownership relationships.
- Use unique constraints to enforce identity rules.
- Use transactions for related metadata changes.
- Use explicit timestamps.
- Use indexes based on actual access patterns.
- Avoid storing large document contents in relational rows.
- Avoid using JSONB as a replacement for relational structure.
- Keep job-claim transactions short.
- Define retention policies for operational history.

### 4.2 Tenants

Table: `tenants`

| Column | Type | Description |
|---|---|---|
| id | UUID | Primary key |
| name | TEXT | Tenant name |
| status | TEXT | Tenant lifecycle state |
| created_at | TIMESTAMPTZ | Creation time |
| updated_at | TIMESTAMPTZ | Last update |

Tenant status should control whether new connector and ingestion operations are permitted.

### 4.3 Connectors

Table: `connectors`

| Column | Type | Description |
|---|---|---|
| id | UUID | Primary key |
| tenant_id | UUID | Tenant ownership |
| name | TEXT | Human-readable name |
| status | TEXT | Connector lifecycle state |
| version | TEXT | Installed software version |
| current_config_version | BIGINT | Latest desired configuration |
| applied_config_version | BIGINT | Last successfully applied configuration |
| last_heartbeat_at | TIMESTAMPTZ | Last heartbeat |
| created_at | TIMESTAMPTZ | Creation time |
| updated_at | TIMESTAMPTZ | Last update |

Important constraints:

- Connector IDs are globally unique.
- Tenant ownership must be enforced.
- A connector must not be moved between tenants through an ordinary update.
- Revoked identities must not be reactivated by changing their status alone.

### 4.4 Connector configurations

Table: `connector_configs`

| Column | Type | Description |
|---|---|---|
| id | UUID | Primary key |
| tenant_id | UUID | Tenant ownership |
| connector_id | UUID | Target connector |
| version | BIGINT | Configuration version |
| config_data | JSONB | Validated configuration |
| config_hash | TEXT | Configuration digest |
| created_by | UUID | Administrative actor |
| created_at | TIMESTAMPTZ | Creation time |

Constraint:

```sql
UNIQUE (connector_id, version)
```

Configuration records should be immutable after creation.

A configuration change creates a new version.

### 4.5 Connector certificates

Table: `connector_certificates`

| Column | Type | Description |
|---|---|---|
| id | UUID | Primary key |
| connector_id | UUID | Connector identity |
| serial_number | TEXT | Certificate serial |
| fingerprint | TEXT | Certificate fingerprint |
| status | TEXT | Certificate state |
| issued_at | TIMESTAMPTZ | Issuance time |
| expires_at | TIMESTAMPTZ | Expiration time |
| revoked_at | TIMESTAMPTZ | Revocation time |

The database stores certificate metadata, not connector private keys.

### 4.6 Documents

Table: `documents`

Represents a logical document independently of its content versions.

| Column | Type | Description |
|---|---|---|
| id | UUID | Primary key |
| tenant_id | UUID | Tenant ownership |
| source_id | UUID | Originating configured source |
| source_identity | TEXT | Stable source-relative identity |
| filename | TEXT | Display filename |
| status | TEXT | Document lifecycle state |
| active_document_version_id | UUID | Current document version |
| created_at | TIMESTAMPTZ | Creation time |
| updated_at | TIMESTAMPTZ | Last update |

Suggested uniqueness constraint:

```sql
UNIQUE (tenant_id, source_id, source_identity)
```

The source identity must be generated and normalized consistently by the connector/platform.

It should not be assumed that a filename alone uniquely identifies a document.

A rename may represent either a new logical document or a change in the identity of an existing document. That policy must be explicitly defined.

### 4.7 Document versions

Table: `document_versions`

Represents immutable source content.

| Column | Type | Description |
|---|---|---|
| id | UUID | Primary key |
| tenant_id | UUID | Tenant ownership |
| document_id | UUID | Logical document |
| version_number | BIGINT | Sequential version |
| content_hash | TEXT | SHA-256 checksum |
| size_bytes | BIGINT | Original content size |
| content_type | TEXT | Detected content type |
| object_key | TEXT | Platform-generated object key |
| object_version_id | TEXT | Optional S3 object version |
| status | TEXT | Version lifecycle |
| created_at | TIMESTAMPTZ | Creation time |

Suggested uniqueness constraints:

```sql
UNIQUE (document_id, version_number)

UNIQUE (tenant_id, id)
```

The second constraint supports tenant-scoped composite foreign keys.

The object key must be generated by the platform and must not be directly controlled by the connector.

A committed document version must not be overwritten with different content.

### 4.8 Upload sessions

Table: `upload_sessions`

| Column | Type | Description |
|---|---|---|
| id | UUID | Primary key |
| tenant_id | UUID | Tenant ownership |
| connector_id | UUID | Uploading connector |
| document_id | UUID | Target logical document |
| target_document_version_id | UUID | Intended version, if allocated at creation |
| idempotency_key | TEXT | Upload operation identity |
| expected_size_bytes | BIGINT | Expected size |
| expected_checksum | TEXT | Expected SHA-256 |
| received_size_bytes | BIGINT | Received bytes |
| status | TEXT | Upload lifecycle |
| object_key | TEXT | Temporary or final object key |
| expires_at | TIMESTAMPTZ | Session expiration |
| committed_at | TIMESTAMPTZ | Commit time |
| created_at | TIMESTAMPTZ | Creation time |

Suggested uniqueness constraint:

```sql
UNIQUE (connector_id, idempotency_key)
```

Upload session ownership must be verified against the authenticated connector.

Part-level metadata can be stored in a separate `upload_parts` table if multipart uploads are used.

### 4.9 Processing versions

Table: `processing_versions`

| Column | Type | Description |
|---|---|---|
| id | UUID | Primary key |
| tenant_id | UUID | Tenant ownership |
| document_version_id | UUID | Source document version |
| processing_fingerprint | TEXT | Processing configuration identity |
| extraction_version | TEXT | Extraction implementation |
| normalization_version | TEXT | Normalization implementation |
| chunker_version | TEXT | Chunking implementation |
| embedding_model | TEXT | Embedding model |
| embedding_revision | TEXT | Model revision |
| embedding_dimensions | INTEGER | Vector dimensions |
| status | TEXT | Processing lifecycle |
| expected_chunk_count | BIGINT | Expected chunks |
| indexed_chunk_count | BIGINT | Indexed chunks |
| created_at | TIMESTAMPTZ | Creation time |
| published_at | TIMESTAMPTZ | Publication time |

Suggested uniqueness constraint:

```sql
UNIQUE (document_version_id, processing_fingerprint)
```

The processing fingerprint should be generated from a canonical representation of all retrieval-relevant processing configuration.

It must not depend on unstable serialization or arbitrary map ordering.

### 4.10 Processing jobs

Table: `processing_jobs`

| Column | Type | Description |
|---|---|---|
| id | UUID | Primary key |
| tenant_id | UUID | Tenant ownership |
| document_version_id | UUID | Source document version |
| processing_version_id | UUID | Target processing version |
| status | TEXT | Job state |
| priority | INTEGER | Scheduling priority |
| attempt_count | INTEGER | Number of attempts |
| max_attempts | INTEGER | Attempt limit |
| available_at | TIMESTAMPTZ | Earliest execution time |
| lease_owner | TEXT | Current worker identity |
| lease_expires_at | TIMESTAMPTZ | Lease expiration |
| heartbeat_at | TIMESTAMPTZ | Last worker heartbeat |
| claim_generation | BIGINT | Fencing generation |
| last_error_code | TEXT | Structured failure code |
| last_error_details | JSONB | Bounded diagnostic information |
| created_at | TIMESTAMPTZ | Creation time |
| updated_at | TIMESTAMPTZ | Last update |

Suggested indexes:

```sql
CREATE INDEX idx_jobs_pending
ON processing_jobs (priority DESC, available_at, created_at)
WHERE status IN ('PENDING', 'RETRY_WAIT');

CREATE INDEX idx_jobs_expired_leases
ON processing_jobs (lease_expires_at)
WHERE status = 'RUNNING';

CREATE INDEX idx_jobs_document_version
ON processing_jobs (document_version_id);
```

The actual claim query and index design must be benchmarked with realistic queue volume and concurrency.

### 4.11 Processing chunks

A relational chunk manifest is optional but useful when the platform needs to track expected chunk counts, inspect processing output, or reconcile Qdrant.

Table: `document_chunks`

| Column | Type | Description |
|---|---|---|
| id | UUID | Primary key |
| tenant_id | UUID | Tenant ownership |
| processing_version_id | UUID | Processing version |
| chunk_index | INTEGER | Position in processing output |
| content_hash | TEXT | Chunk content checksum |
| page_start | INTEGER | First page |
| page_end | INTEGER | Last page |
| heading_path | JSONB | Document hierarchy |
| vector_id | UUID | Corresponding Qdrant point ID |
| created_at | TIMESTAMPTZ | Creation time |

Suggested constraint:

```sql
UNIQUE (processing_version_id, chunk_index)
```

The full chunk text does not necessarily need to be stored in PostgreSQL.

It may be stored in a processing artifact or Qdrant payload depending on retrieval requirements.

The initial implementation should avoid maintaining redundant copies without a clear ownership and retention policy.

### 4.12 Referential integrity

Where practical, use composite foreign keys to ensure tenant consistency.

For example, a processing job referencing a document version should not be allowed to reference a version belonging to another tenant.

Conceptually:

```sql
FOREIGN KEY (tenant_id, document_version_id)
REFERENCES document_versions (tenant_id, id)
```

Application-level authorization is still required.

Database constraints prevent inconsistent relationships; they do not replace request authorization.

## 5. Document Identity and Versioning

### 5.1 Logical document identity

A document represents a logical source object.

For example:

```text
Tenant: tenant-001
Source: source-001
Identity: reports/annual-report.pdf
```

A subsequent upload with changed content may create a new document version under the same logical document.

### 5.2 Content identity

SHA-256 identifies the content bytes.

It can be used for:

- Integrity verification.
- Change detection.
- Duplicate detection.
- Transfer validation.

It should not automatically become the logical document identity.

Two separate documents can contain identical bytes while representing different logical entities.

### 5.3 Document version lifecycle

```text
DISCOVERED
    |
    v
UPLOADING
    |
    v
COMMITTED
    |
    v
PROCESSING
    |
    v
PROCESSED
    |
    v
SUPERSEDED
    |
    v
DELETED
```

This is a conceptual lifecycle. Upload state, processing state, and document lifecycle should remain separate in the actual database model.

A failed processing job does not mean the raw document version is invalid.

A committed source version remains available for future reprocessing unless retention or deletion policy removes it.

### 5.4 Version ordering

Version numbers should be allocated transactionally.

Concurrent uploads for the same logical document must not create duplicate version numbers.

Use a database transaction and an appropriate locking strategy for version allocation.

Do not derive authoritative version ordering from connector timestamps.

## 6. Object Storage Design

MinIO/S3 stores raw document bytes and optional intermediate artifacts.

### 6.1 Raw document organization

Suggested key structure:

```text
raw/
  {tenant_id}/
    {document_id}/
      {document_version_id}/
        original
```

Example:

```text
raw/
  tenant-001/
    document-123/
      version-001/
        original
```

The example identifiers are illustrative.

The object key should be generated by the platform.

### 6.2 Object immutability

Once a document version is committed:

- Its object key must not be reused for different content.
- The object must not be overwritten.
- Its expected checksum must be retained in PostgreSQL.
- Its size must be recorded.
- Deletion must follow an explicit lifecycle process.

Where supported, object versioning or retention controls may provide additional protection.

### 6.3 Intermediate artifacts

Suggested key structure:

```text
artifacts/
  {tenant_id}/
    {document_version_id}/
      {processing_version_id}/
        extracted.json
        normalized.json
        chunks.json
```

Intermediate artifacts should be stored only when they provide a concrete recovery, debugging, or reprocessing benefit.

V1 does not require every stage to be persisted permanently.

### 6.4 Object metadata

Store authoritative object metadata in PostgreSQL:

- Object key.
- Expected size.
- Content checksum.
- Document version.
- Tenant ownership.
- Commit status.
- Creation timestamp.

Do not treat object metadata tags as the only source of authorization.

### 6.5 Orphan objects

An object can be successfully uploaded while its PostgreSQL transaction fails.

This creates an object without a committed document version.

The platform needs an orphan-reconciliation process.

A cleanup process should:

1. Identify objects associated with incomplete or abandoned uploads.
2. Check their upload-session state.
3. Check whether a committed document version references them.
4. Respect an appropriate grace period.
5. Delete only objects proven to be unreferenced.

Never delete an object merely because its upload session is not immediately visible during a transient database outage.

## 7. Connector-Local SQLite Model

SQLite stores synchronization state inside the Edge Connector.

It is not authoritative for platform ingestion or processing state.

### 7.1 Responsibilities

- Remember discovered files.
- Track file content fingerprints.
- Track synchronization operations.
- Track upload session references.
- Resume interrupted uploads.
- Record last successful platform confirmation.
- Preserve local state across restarts.

### 7.2 `local_files`

| Column | Type | Description |
|---|---|---|
| id | INTEGER | Local primary key |
| source_id | TEXT | Configured source |
| relative_path | TEXT | Relative file path |
| size_bytes | INTEGER | Observed size |
| modified_at | INTEGER | Observed modification time |
| content_hash | TEXT | Calculated SHA-256 |
| remote_document_id | TEXT | Platform document ID |
| remote_version_id | TEXT | Platform version ID |
| sync_state | TEXT | Local synchronization state |
| last_seen_at | INTEGER | Last reconciliation |
| updated_at | INTEGER | Last update |

Suggested uniqueness:

```sql
UNIQUE (source_id, relative_path)
```

This is a practical initial model, but path-based identity has limitations around renames and file replacement.

The connector should not assume that path alone proves content identity.

### 7.3 `sync_operations`

| Column | Type | Description |
|---|---|---|
| id | TEXT | Local operation ID |
| local_file_id | INTEGER | Related file |
| idempotency_key | TEXT | Upload operation identity |
| upload_session_id | TEXT | Remote upload session |
| state | TEXT | Operation state |
| retry_count | INTEGER | Retry count |
| last_error | TEXT | Last failure |
| created_at | INTEGER | Creation time |
| updated_at | INTEGER | Last update |

### 7.4 Local durability

SQLite should use an appropriate durability configuration.

The connector must handle:

- Process termination.
- Host restart.
- Disk exhaustion.
- Database corruption.
- Interrupted transactions.
- Schema migrations.
- Concurrent local operations.

WAL mode may improve concurrent access, but its checkpointing and durability behavior must be understood and tested.

The connector should not delete local synchronization state merely because a network request timed out.

## 8. Qdrant Data Model

Qdrant stores derived vectors and retrieval payloads.

### 8.1 Vector identity

Each vector belongs to a specific processing version.

A deterministic vector ID should be generated from the processing version and chunk identity.

For example:

```text
vector_id = UUIDv5(
    processing_version_id,
    chunk_id
)
```

The same logical chunk within the same processing version maps to the same vector ID.

A different processing version receives a different vector ID.

### 8.2 Payload structure

Suggested payload:

```json
{
  "tenant_id": "tenant-001",
  "document_id": "document-123",
  "document_version_id": "version-001",
  "processing_version_id": "processing-001",
  "chunk_id": "chunk-001",
  "chunk_index": 0,
  "page_start": 1,
  "page_end": 2,
  "heading_path": ["Introduction"],
  "content": "Example document text"
}
```

The content field is optional depending on the retrieval architecture.

If chunk text is stored in Qdrant, the platform must account for its storage cost and ensure that the data lifecycle remains synchronized with vector deletion.

### 8.3 Collection strategy

V1 should start with a small number of collections organized around embedding compatibility.

A collection generally requires a compatible vector dimension and distance metric.

Do not create one collection per tenant, document, or processing version by default.

A collection-per-model-configuration strategy is a reasonable starting point.

### 8.4 Tenant filtering

Every retrieval query must be scoped to the authenticated tenant.

The application must derive tenant identity from authenticated context.

It must not trust a tenant ID supplied directly by an untrusted retrieval client.

Qdrant payload filtering is useful for narrowing results, but it is not a replacement for application authorization.

### 8.5 Vector lifecycle

```text
BUILDING
   |
   v
VALIDATING
   |
   v
PUBLISHED
   |
   v
SUPERSEDED
   |
   v
DELETED
```

Unpublished vectors must not appear in normal retrieval.

Cleanup must be scoped to the exact processing version.

## 9. Cross-Storage Consistency

The platform cannot use one ACID transaction across PostgreSQL, MinIO/S3, SQLite, and Qdrant.

Each boundary requires an explicit recovery strategy.

### 9.1 PostgreSQL and object storage

Upload workflow:

1. Create upload session in PostgreSQL.
2. Receive document data.
3. Complete the object upload.
4. Verify object size and checksum.
5. Begin PostgreSQL transaction.
6. Create document-version metadata.
7. Create processing-version metadata.
8. Create processing job.
9. Mark upload session committed.
10. Commit transaction.

If the object upload succeeds but the database transaction fails, the object becomes an orphan candidate.

If the database transaction commits but the client loses the response, the connector must query upload-session status rather than create a duplicate document version.

### 9.2 PostgreSQL and Qdrant

Processing workflow:

1. Create processing version and job in PostgreSQL.
2. Generate vectors.
3. Upsert vectors into Qdrant.
4. Validate indexed results.
5. Publish the processing version in PostgreSQL.
6. Mark the job completed in the same publication transaction.

If Qdrant writes succeed but publication fails, vectors remain staged.

If PostgreSQL publication succeeds but the worker loses the response, the worker must reconcile the existing processing-version state.

### 9.3 PostgreSQL and SQLite

The connector maintains its own local synchronization state.

The platform remains authoritative for committed upload state.

If the connector loses its local response after a successful upload, it should query the upload session using its stable idempotency key or session ID.

It must not assume that a failed HTTP response means the upload failed.

### 9.4 Reconciliation responsibilities

| Reconciliation process | Responsibility |
|---|---|
| Upload reconciler | Find incomplete uploads and orphan objects |
| Job reconciler | Find committed document versions missing processing jobs |
| Lease reconciler | Recover expired worker leases |
| Processing reconciler | Find abandoned or inconsistent processing versions |
| Vector reconciler | Detect unpublished or obsolete vector sets |
| Connector reconciler | Compare local and remote synchronization state |

Reconciliation should be idempotent.

It should repair known inconsistencies without making assumptions based solely on the absence of a recent heartbeat or response.

## 10. Data Retention and Deletion

Data retention must cover all four storage systems.

Deleting a PostgreSQL row does not automatically delete its object or vectors.

### 10.1 Document deletion

A document deletion request should follow a controlled lifecycle:

1. Authorize the deletion request.
2. Mark the document as pending deletion.
3. Prevent new processing and retrieval publication.
4. Identify associated document versions.
5. Identify associated processing versions.
6. Remove or disable retrieval visibility.
7. Delete corresponding Qdrant vectors.
8. Delete raw objects and intermediate artifacts according to retention policy.
9. Record deletion completion.
10. Retain only metadata required for audit or compliance.

The system should distinguish between a logical deletion request and physical deletion completion.

### 10.2 Deletion failures

If Qdrant or object storage is unavailable during deletion:

- Preserve deletion intent in PostgreSQL.
- Retry cleanup asynchronously.
- Keep the document in a non-retrievable state.
- Avoid marking deletion complete prematurely.

### 10.3 Retention policies

Retention policies should eventually support:

- Raw document retention.
- Intermediate artifact retention.
- Superseded processing-version retention.
- Failed-job history.
- Connector heartbeat history.
- Audit-event retention.
- Abandoned upload cleanup.

Retention defaults remain an open product and operational decision.

## 11. Backup and Recovery

### 11.1 PostgreSQL

Back up:

- Tenant metadata.
- Connector identity.
- Configuration history.
- Document metadata.
- Document versions.
- Upload sessions.
- Processing jobs.
- Processing versions.
- Publication pointers.
- Audit records.

Use a tested backup and restore strategy.

### 11.2 MinIO/S3

Raw documents must be backed up or stored using an appropriate durability policy.

PostgreSQL backups alone are insufficient because the database contains references to raw objects, not the objects themselves.

### 11.3 SQLite

Connector state should survive normal restarts.

If the local database is lost, the connector should be able to rebuild its local view through filesystem reconciliation and platform status queries.

This recovery path must not cause uncontrolled duplicate uploads.

### 11.4 Qdrant

Qdrant data can be rebuilt from source documents and processing metadata, but doing so may be expensive.

Backups or snapshots should be considered according to recovery-time and recovery-point objectives.

The platform must preserve enough metadata to identify the exact embedding and processing configuration required to rebuild vectors.

### 11.5 Recovery testing

Test restoration of:

- PostgreSQL.
- Object storage.
- Qdrant.
- Connector-local SQLite.

Also test mismatched recovery scenarios, such as restoring PostgreSQL to an earlier point while object storage contains newer objects.

Recovery must include reconciliation, not just restarting services.

## 12. Security and Tenant Isolation

### 12.1 Database isolation

Every tenant-owned record should have an explicit tenant relationship.

Important records should use composite constraints where practical.

Application queries must include tenant scope.

PostgreSQL row-level security may be considered as an additional defense, but it must be configured carefully with connection pooling and transaction-scoped tenant context.

### 12.2 Object storage isolation

- Generate object keys server-side.
- Do not trust connector-supplied object paths.
- Authorize access before issuing object operations.
- Restrict worker access to required buckets and prefixes.
- Avoid exposing unrestricted object storage credentials to connectors.

### 12.3 Vector isolation

- Scope retrieval by authenticated tenant.
- Validate document ownership before returning content.
- Restrict worker write permissions.
- Do not expose direct unrestricted Qdrant access to untrusted clients.

### 12.4 Sensitive data

Raw documents and extracted text may contain sensitive information.

Define encryption, access control, retention, and deletion policies before production deployment.

Avoid copying document contents into logs or operational metrics.

## 13. Performance Considerations

### 13.1 PostgreSQL

Monitor:

- Connection pool saturation.
- Query latency.
- Lock contention.
- Job claim latency.
- Queue age.
- Index growth.
- Table bloat.
- Transaction duration.
- Vacuum behavior.

The processing queue should not be allowed to compromise normal metadata operations.

### 13.2 Object storage

Monitor:

- Upload throughput.
- Download throughput.
- Multipart completion latency.
- Failed uploads.
- Object count.
- Storage consumption.
- Orphan cleanup backlog.

### 13.3 SQLite

Monitor:

- Database size.
- WAL growth.
- Transaction latency.
- Busy errors.
- Filesystem capacity.

### 13.4 Qdrant

Monitor:

- Upsert throughput.
- Query latency.
- Indexing latency.
- Collection size.
- Memory usage.
- Payload index size.
- Disk consumption.

### 13.5 Benchmarking

Benchmark realistic workloads rather than isolated operations only.

Examples:

- Many small documents.
- A few very large documents.
- Many concurrent connectors.
- Large processing backlogs.
- Reprocessing after embedding-model changes.
- Concurrent uploads and vector indexing.

## 14. Initial Implementation Scope

V1 should include:

- PostgreSQL tenant and connector tables.
- Connector configuration and certificate metadata.
- Logical documents and immutable document versions.
- Upload sessions.
- Processing versions.
- PostgreSQL-backed processing jobs.
- Object storage raw-document layout.
- SQLite synchronization state.
- Qdrant collection and payload conventions.
- Processing-version-specific vector identity.
- Active-version publication.
- Basic orphan and abandoned-artifact cleanup.
- Tenant-scoped access enforcement.

Deferred:

- Sophisticated data lifecycle automation.
- Multi-region storage replication.
- Advanced deduplication.
- Database sharding.
- Per-tenant Qdrant collections by default.
- Complex cross-region consistency.
- Fully automated disaster recovery orchestration.

## 15. Open Design Questions

| ID | Question |
|---|---|
| DM-001 | Should PostgreSQL use UUIDv7 or UUIDv4 identifiers? |
| DM-002 | What is the exact logical document identity policy? |
| DM-003 | How should file renames affect document identity? |
| DM-004 | Should identical content across different logical documents be deduplicated? |
| DM-005 | Should S3 object versioning be enabled? |
| DM-006 | Should intermediate processing artifacts be persisted in V1? |
| DM-007 | Which document metadata belongs in PostgreSQL versus Qdrant? |
| DM-008 | Should chunk text be stored in Qdrant payloads or separately? |
| DM-009 | What Qdrant collection strategy best supports model evolution? |
| DM-010 | Which retention periods apply to raw documents and processing artifacts? |
| DM-011 | What deletion guarantees should the platform provide? |
| DM-012 | Should PostgreSQL row-level security be used? |
| DM-013 | What backup and recovery objectives should V1 target? |
| DM-014 | Which reconciliation processes run periodically and at what intervals? |
| DM-015 | How should document versions be allocated during concurrent uploads? |

## 16. Design Decisions and Constraints

Proposed V1 decisions:

1. PostgreSQL owns authoritative platform metadata.
2. MinIO/S3 owns raw document bytes.
3. SQLite owns connector-local synchronization state.
4. Qdrant owns derived vector representations.
5. Logical documents and document versions are separate entities.
6. Processing versions are separate from document versions.
7. Committed document versions are immutable.
8. Processing versions are independently identifiable.
9. Vector IDs are deterministic and processing-version-specific.
10. PostgreSQL controls active processing-version publication.
11. Object storage and Qdrant are reconciled asynchronously.
12. Tenant ownership is explicit across persistent records.
13. Object keys are generated by the platform.
14. Deletion is an explicit lifecycle, not a direct row deletion.
15. Retention and cleanup are designed across all storage systems.

These decisions establish the initial storage architecture. Exact schema constraints, retention periods, and indexing strategies should be validated during implementation.

## 17. Next Document

**Next:** `03-design/retrieval-and-query-api.md`

This document will define how applications retrieve documents and search indexed content.

It will cover:

- Authentication and tenant-scoped authorization.
- Document listing and metadata APIs.
- Vector search.
- Qdrant query filters.
- Active processing-version resolution.
- Pagination.
- Similarity thresholds.
- Metadata filtering.
- Retrieval response structure.
- Search consistency.
- Query performance and observability.
- Future hybrid search and reranking.

The objective is to define the consumer-facing retrieval contract without exposing internal storage implementation details.