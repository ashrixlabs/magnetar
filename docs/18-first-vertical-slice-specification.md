# First Vertical Slice Specification

**Path:** `06-implementation/first-vertical-slice-specification.md`  
**Version:** 0.1  
**Status:** Draft — Implementation Contract

---

## 1. Purpose

This document defines the first end-to-end implementation of the platform.

The objective is to demonstrate that the system can accept one PDF document, store it durably, process it asynchronously, generate embeddings, index its content, and retrieve relevant passages.

This is the first functional proof of the architecture.

It deliberately excludes features that are not necessary to validate the core data pipeline.

### 1.1 Expected result

A developer should be able to:

1. Start the platform dependencies.
2. Create a test tenant and an authenticated test identity.
3. Upload a PDF.
4. Observe the document and processing job in PostgreSQL.
5. Observe the raw PDF in MinIO.
6. Observe the worker claiming and processing the job.
7. Observe vectors being written to Qdrant.
8. Search for a passage using a text query.
9. Receive the relevant passage with document and page metadata.

### 1.2 Scope

Included:

- Go HTTP API.
- PostgreSQL.
- MinIO.
- Python processing worker.
- Docling.
- Structure-aware chunking.
- FastEmbed.
- Qdrant.
- Basic semantic retrieval.
- Tenant authorization.
- Job leasing and recovery.
- Integration tests.

Excluded:

- Filesystem connector.
- Connector certificate enrollment.
- Management plane.
- User-facing web dashboard.
- Multi-tenant administration UI.
- Redis.
- Kafka.
- Temporal.
- Kubernetes.
- Reranking.
- LLM-based answer generation.
- Advanced hybrid search.
- Multi-region deployment.

---

## 2. Architecture

### 2.1 Components

| Component | Responsibility |
|---|---|
| Go API | Authentication, upload, metadata, retrieval |
| PostgreSQL | Metadata, versions, upload sessions, jobs |
| MinIO | Immutable raw PDF storage |
| Python worker | Extraction, chunking, embedding, indexing |
| Qdrant | Vector storage and similarity search |

The scheduler/recovery logic can initially run inside the Go API process or as a separate command using the same application packages. It must have a controlled lifecycle and must not execute document processing itself.

### 2.2 Component interaction

```mermaid
flowchart TD
    C["HTTP Client"]
    A["Go API"]
    P[("PostgreSQL")]
    M[("MinIO")]
    W["Python Worker"]
    Q[("Qdrant")]

    C --> A
    A --> P
    A --> M
    W --> P
    W --> M
    W --> Q
    A --> Q
```

### 2.3 Data ownership

| Data | Authoritative system |
|---|---|
| Tenant identity | PostgreSQL |
| Document metadata | PostgreSQL |
| Document version | PostgreSQL |
| Upload session | PostgreSQL |
| Processing job | PostgreSQL |
| Raw PDF | MinIO |
| Extracted text/chunks | Initially worker processing output; persist required artifacts in object storage or PostgreSQL as decided |
| Embeddings | Qdrant |
| Active processing version | PostgreSQL |

Qdrant is not the authority for document ownership or publication state.

---

## 3. First workflow

### 3.1 Upload and processing lifecycle

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Go API
    participant P as PostgreSQL
    participant M as MinIO
    participant W as Python Worker
    participant Q as Qdrant

    C->>A: Create upload session
    A->>P: Insert upload session
    A-->>C: Upload session ID

    C->>A: Upload PDF
    A->>M: Stream PDF object
    M-->>A: Object stored
    A-->>C: Upload accepted

    C->>A: Commit upload
    A->>P: Create document version and job
    P-->>A: Transaction committed
    A-->>C: Document version ID

    W->>P: Claim processing job
    P-->>W: Job lease and generation

    W->>M: Download PDF
    M-->>W: PDF bytes

    W->>W: Extract document
    W->>W: Generate chunks
    W->>W: Generate embeddings

    W->>Q: Write staged vectors
    Q-->>W: Write acknowledged

    W->>P: Publish processing version
    P-->>W: Publication committed
    W->>P: Mark job completed
```

The diagram is simplified. In the implementation, publication and job completion should be coordinated through explicit conditional PostgreSQL updates and a recoverable state machine.

### 3.2 State transitions

Upload session:

```text
created
  |
  v
uploading
  |
  v
uploaded
  |
  v
committed
```

Possible terminal states:

```text
expired
failed
aborted
```

Processing job:

```text
queued
  |
  v
processing
  |
  +-------> completed
  |
  +-------> retry_wait
  |
  +-------> failed
  |
  +-------> cancelled
```

Processing version:

```text
pending
  |
  v
processing
  |
  v
indexed
  |
  v
active
```

Failure before publication must not expose an incomplete processing version.

---

## 4. API specification

The first implementation uses HTTP and JSON for control operations and a streaming HTTP request body for the file upload.

### 4.1 Authentication

For the first development milestone, use a controlled test authentication mechanism that produces a trusted tenant identity.

Do not accept `tenant_id` from arbitrary request JSON as proof of ownership.

Production authentication will later use the identity architecture defined in the security documentation.

### 4.2 Create upload session

**Endpoint**

```http
POST /v1/uploads
```

**Request**

```json
{
  "filename": "engineering-handbook.pdf",
  "content_type": "application/pdf",
  "size_bytes": 5242880,
  "sha256": "expected-sha256-hex"
}
```

The tenant is obtained from authenticated request context.

**Response**

```json
{
  "upload_id": "uuid",
  "status": "created",
  "expires_at": "2026-11-06T12:00:00Z"
}
```

Responsibilities:

- Authenticate caller.
- Resolve tenant.
- Validate filename and declared size.
- Validate content type as an initial hint, not proof of file format.
- Create upload session.
- Set upload limits and expiration.

### 4.3 Upload content

**Endpoint**

```http
PUT /v1/uploads/{upload_id}/content
Content-Type: application/pdf
```

The body contains raw PDF bytes.

The API must:

- Verify upload ownership.
- Verify session state and expiration.
- Stream content to MinIO.
- Enforce maximum size while reading.
- Calculate SHA-256 while streaming.
- Verify expected size and checksum.
- Store the resulting object key and integrity metadata.
- Transition the upload session to `uploaded`.

For this first slice, use a single-request upload rather than implementing multipart resumability immediately.

The upload API must not buffer the entire document in memory.

### 4.4 Commit upload

**Endpoint**

```http
POST /v1/uploads/{upload_id}/commit
```

**Request**

```json
{
  "idempotency_key": "client-generated-operation-id"
}
```

**Response**

```json
{
  "document_id": "uuid",
  "document_version_id": "uuid",
  "processing_job_id": "uuid",
  "status": "queued"
}
```

Commit responsibilities:

1. Verify session ownership.
2. Verify the session is in `uploaded` state.
3. Verify the object exists.
4. Verify integrity metadata.
5. Create or resolve the logical document.
6. Allocate the document version.
7. Create the initial processing version.
8. Create the processing job.
9. Commit the database transaction.
10. Return the durable operation identifiers.

The commit operation must be idempotent.

If the client retries after a network timeout, it must receive the original committed result rather than creating another version.

### 4.5 Retrieve document metadata

**Endpoint**

```http
GET /v1/documents/{document_id}
```

Return only documents owned by the authenticated tenant.

### 4.6 Semantic search

**Endpoint**

```http
POST /v1/search
```

**Request**

```json
{
  "query": "How does the system handle network failures?",
  "limit": 5
}
```

**Response**

```json
{
  "results": [
    {
      "document_id": "uuid",
      "document_version_id": "uuid",
      "processing_version_id": "uuid",
      "chunk_id": "uuid",
      "text": "The system retries interrupted operations...",
      "page_start": 12,
      "page_end": 13,
      "score": 0.87
    }
  ]
}
```

The values above are illustrative.

The API must:

- Derive tenant from authenticated context.
- Resolve eligible active processing versions through PostgreSQL.
- Generate query embeddings using the same compatible embedding model.
- Apply tenant and processing-version filters in Qdrant.
- Validate result ownership and eligibility.
- Enforce result limits and timeouts.

---

## 5. PostgreSQL schema requirements

The first slice requires the following logical tables.

### 5.1 `tenants`

| Column | Type | Notes |
|---|---|---|
| id | UUID | Primary key |
| name | TEXT | Tenant name |
| created_at | TIMESTAMPTZ | Creation time |

### 5.2 `documents`

| Column | Type | Notes |
|---|---|---|
| id | UUID | Primary key |
| tenant_id | UUID | Tenant owner |
| filename | TEXT | Display filename |
| created_at | TIMESTAMPTZ | Creation time |
| updated_at | TIMESTAMPTZ | Last update |

### 5.3 `document_versions`

| Column | Type | Notes |
|---|---|---|
| id | UUID | Primary key |
| document_id | UUID | Logical document |
| tenant_id | UUID | Ownership scope |
| version_number | INTEGER | Per-document version |
| object_key | TEXT | Immutable object key |
| size_bytes | BIGINT | Actual size |
| sha256 | TEXT | Actual content checksum |
| created_at | TIMESTAMPTZ | Creation time |

Recommended uniqueness:

```sql
UNIQUE (document_id, version_number)
```

Add appropriate foreign keys and indexes.

### 5.4 `upload_sessions`

| Column | Type | Notes |
|---|---|---|
| id | UUID | Primary key |
| tenant_id | UUID | Owner |
| status | TEXT | Session state |
| filename | TEXT | Original filename |
| expected_size | BIGINT | Declared size |
| expected_sha256 | TEXT | Expected checksum |
| actual_sha256 | TEXT | Verified checksum |
| object_key | TEXT | Stored object |
| expires_at | TIMESTAMPTZ | Expiration |
| committed_document_version_id | UUID | Result, nullable |
| created_at | TIMESTAMPTZ | Creation time |

### 5.5 `processing_versions`

| Column | Type | Notes |
|---|---|---|
| id | UUID | Primary key |
| tenant_id | UUID | Owner |
| document_version_id | UUID | Source version |
| status | TEXT | Processing state |
| extraction_version | TEXT | Extraction implementation |
| chunker_version | TEXT | Chunking implementation |
| embedding_model | TEXT | Model identifier |
| embedding_dimensions | INTEGER | Vector size |
| config_hash | TEXT | Processing configuration fingerprint |
| created_at | TIMESTAMPTZ | Creation time |

### 5.6 `processing_jobs`

| Column | Type | Notes |
|---|---|---|
| id | UUID | Primary key |
| tenant_id | UUID | Owner |
| processing_version_id | UUID | Target processing version |
| status | TEXT | Job state |
| attempt_count | INTEGER | Attempts |
| max_attempts | INTEGER | Attempt limit |
| available_at | TIMESTAMPTZ | Earliest execution |
| lease_owner | TEXT | Worker identity |
| lease_expires_at | TIMESTAMPTZ | Lease expiration |
| heartbeat_at | TIMESTAMPTZ | Last heartbeat |
| claim_generation | BIGINT | Fencing generation |
| last_error_code | TEXT | Bounded error code |
| created_at | TIMESTAMPTZ | Creation time |
| updated_at | TIMESTAMPTZ | Last update |

### 5.7 Schema rules

- Use UUIDs for external entity identifiers.
- Use foreign keys for relationships.
- Enforce unique version numbers.
- Use database constraints for valid states where practical.
- Index queue lookup columns.
- Index tenant-scoped document queries.
- Keep error details bounded.
- Avoid storing full document content in PostgreSQL.

This is a logical schema. Exact migration definitions should follow after transaction and constraint design.

---

## 6. Object storage specification

### 6.1 Bucket

Development bucket:

```text
documents
```

### 6.2 Object key

Use immutable, server-generated object keys.

Example:

```text
tenants/{tenant_id}/documents/{document_id}/versions/{version_id}/original.pdf
```

Never use the supplied filename as the actual storage path.

The filename is display metadata.

### 6.3 Upload integrity

The gateway computes SHA-256 while streaming.

The resulting digest must match the expected digest supplied during session creation.

The actual digest and size are stored in PostgreSQL.

### 6.4 Partial failure handling

Consider this sequence:

1. Object successfully stored.
2. PostgreSQL commit fails.
3. Client receives an error.

The object may now be orphaned.

Implement reconciliation that identifies unreferenced objects and removes them only after a safe grace period.

Never immediately delete an object just because one request returned an error. A concurrent or retried commit may still reference it.

---

## 7. Job processing specification

### 7.1 Claiming

Workers claim jobs using `FOR UPDATE SKIP LOCKED`.

Claiming must:

- Select eligible queued jobs.
- Increment attempt count.
- Set lease owner.
- Set lease expiration.
- Increment claim generation.
- Transition status to `processing`.
- Return the job metadata.

The transaction commits immediately after claiming.

### 7.2 Heartbeat

Workers periodically extend their lease using a conditional update.

The update must require:

- Matching job ID.
- Matching lease owner.
- Matching claim generation.
- An unexpired lease.

A worker must not revive an already expired lease.

### 7.3 Stale workers

Suppose:

1. Worker A claims generation 1.
2. Worker A stalls.
3. Its lease expires.
4. Worker B claims generation 2.
5. Worker A resumes.

Worker A must not be allowed to publish results or overwrite job state.

PostgreSQL updates must validate claim generation.

For Qdrant, use deterministic identifiers scoped to the processing version and make publication conditional on current PostgreSQL state. Fencing the PostgreSQL row alone does not fence arbitrary Qdrant writes.

### 7.4 Retry behavior

Initial retry policy:

- Maximum attempts: 5.
- Base delay: 5 seconds.
- Exponential backoff.
- Maximum delay: 15 minutes.
- Add jitter.

Classify invalid documents as permanent failures unless the failure is genuinely transient.

Do not endlessly retry unsupported formats or irreparably malformed documents.

---

## 8. Python processing pipeline

### 8.1 Supported input

Initial scope:

- PDF only.

Other formats are deferred.

### 8.2 Processing stages

#### Stage 1: Download

- Resolve object key from authorized job metadata.
- Download from MinIO.
- Verify source checksum.
- Use controlled temporary storage.

#### Stage 2: Extraction

Use Docling to extract:

- Text.
- Page boundaries.
- Heading hierarchy where available.
- Tables where supported.

#### Stage 3: Chunking

Create structure-aware chunks.

Each chunk should preserve:

- Chunk identifier.
- Document version.
- Processing version.
- Text.
- Page start and end.
- Section information where available.

Chunk size and overlap must be configurable and measured against the evaluation dataset.

#### Stage 4: Embeddings

Use FastEmbed initially.

Record:

- Model identifier.
- Model revision where available.
- Vector dimensions.
- Normalization behavior.
- Relevant configuration.

The query embedding implementation must be compatible with the document embedding implementation.

#### Stage 5: Indexing

Write vectors to Qdrant.

Use deterministic point identifiers, for example UUIDs derived from the processing version and stable chunk identity.

Do not use only `document_id + chunk_index` because reprocessing can change chunk boundaries.

#### Stage 6: Publication

After all expected vectors are written and verified:

- Conditionally mark the processing version indexed.
- Atomically update the active processing-version pointer in PostgreSQL.
- Mark the job complete, or make completion recoverable through a well-defined state transition.

The old active version remains available until the new version is published successfully.

### 8.3 Intermediate artifacts

For the first slice, persist only artifacts needed for:

- Recovery.
- Debugging.
- Reproducibility.
- Retrieval metadata.

Do not persist every intermediate representation without a clear requirement.

If extracted text or chunk metadata is needed after worker completion, store it durably rather than relying on temporary worker files.

---

## 9. Qdrant specification

### 9.1 Collection

Start with one collection for the initial embedding model and dimensions.

Example:

```text
document_chunks_v1
```

Collection naming and migration policy should reflect vector compatibility.

### 9.2 Point payload

Each point should contain:

```json
{
  "tenant_id": "uuid",
  "document_id": "uuid",
  "document_version_id": "uuid",
  "processing_version_id": "uuid",
  "chunk_id": "uuid",
  "page_start": 12,
  "page_end": 13,
  "text": "Extracted passage..."
}
```

The payload is useful for filtering and result hydration.

It is not an independent authorization authority.

### 9.3 Publication visibility

Only vectors belonging to the active processing version may be returned.

Resolve active versions through PostgreSQL.

Do not publish a new processing version merely because some vectors have been written.

### 9.4 Search

Initial search:

- Embed query.
- Resolve eligible processing versions.
- Apply tenant and version filters.
- Search Qdrant.
- Validate ownership.
- Hydrate metadata.
- Return bounded results.

For a small initial deployment, explicit processing-version IDs can be supplied to Qdrant filters. Revisit this approach if the filter becomes too large or query performance degrades.

---

## 10. Retrieval evaluation

Build a small representative PDF corpus.

For every test query, define expected relevant passages or documents.

Measure:

- Recall@k.
- Precision@k.
- Mean reciprocal rank where appropriate.
- Query latency.
- Embedding latency.
- Indexing time.

Initial success is not defined by a universal numeric target.

First establish a reproducible baseline, then define target quality against the corpus and intended use cases.

Include difficult examples:

- Exact terminology.
- Questions about headings.
- Questions spanning sections.
- Table-based information.
- Similar terms in unrelated sections.
- Queries with no relevant answer.

The last case matters: the system must not be assumed to have an answer merely because Qdrant returns nearest neighbors.

---

## 11. Security requirements

### Upload

- Authenticated caller.
- Tenant derived from trusted identity.
- Upload session ownership.
- Strict size limits.
- Streaming request handling.
- Checksum validation.
- Server-generated object keys.

### Processing

- Non-root worker.
- Resource limits.
- Restricted network egress.
- Restricted filesystem.
- No administrative credentials.
- Temporary file cleanup.
- Bounded concurrency.

### Retrieval

- Tenant-scoped document access.
- Tenant-scoped vector filters.
- Active processing-version validation.
- Result ownership verification.
- Query and result limits.

### Storage

- Private bucket.
- No anonymous object access.
- Least-privilege credentials.
- Protected PostgreSQL and Qdrant endpoints.

---

## 12. Observability requirements

Every upload and processing operation should be traceable through identifiers.

Important identifiers:

- request_id
- upload_id
- document_id
- document_version_id
- processing_version_id
- processing_job_id
- worker_id

Metrics:

```text
upload_bytes_total
upload_duration_seconds
upload_failures_total

processing_jobs_queued
processing_jobs_processing
processing_job_duration_seconds
processing_job_retries_total

document_extraction_duration_seconds
document_chunks_generated_total
embedding_duration_seconds
qdrant_upsert_duration_seconds

retrieval_requests_total
retrieval_duration_seconds
retrieval_failures_total
```

Avoid high-cardinality metric labels.

Useful logs should allow an engineer to answer:

- Why did this upload fail?
- Why has this job not started?
- Which stage failed?
- Was the processing version published?
- Why did retrieval return no results?
- Was the job recovered after a worker crash?

---

## 13. Failure scenarios

| Scenario | Expected behavior |
|---|---|
| Client disconnects during upload | Session remains recoverable or expires |
| Gateway crashes after object storage write | Orphan reconciliation handles unreferenced object |
| PostgreSQL fails during commit | No false successful commit response |
| Worker crashes during extraction | Lease expires and job becomes eligible for recovery |
| Worker loses lease but continues | Stale worker cannot publish |
| MinIO becomes unavailable | Job retries or fails according to classification |
| Qdrant becomes unavailable | Processing remains unpublished and retryable |
| Duplicate commit request | Original committed result is returned |
| Malformed PDF | Permanent failure, no worker escape |
| Oversized PDF | Rejected or isolated by resource limits |
| New processing version fails | Existing active version remains available |
| Retrieval request uses another tenant's ID | Access denied |

---

## 14. Integration test scenarios

### Upload tests

1. Valid PDF upload.
2. Invalid checksum.
3. Incorrect declared size.
4. File exceeds maximum size.
5. Duplicate commit.
6. Expired session.
7. Cross-tenant upload session access.
8. Concurrent commit requests.

### Job tests

1. One worker claims a job.
2. Two workers compete for jobs.
3. Worker heartbeat succeeds.
4. Worker lease expires.
5. Stale worker attempts completion.
6. Retryable error triggers retry.
7. Permanent error marks failure.
8. Maximum attempts are enforced.

### Processing tests

1. Valid PDF extraction.
2. Empty document.
3. Malformed PDF.
4. Very large PDF.
5. Document containing tables.
6. Document with multiple pages.
7. Extraction timeout.
8. Worker termination during extraction.

### Indexing tests

1. Vector insertion succeeds.
2. Duplicate insertion is idempotent.
3. Qdrant outage.
4. Partial indexing.
5. Processing-version publication.
6. Failed publication.
7. Old active version remains available during reprocessing.

### Retrieval tests

1. Relevant query returns expected passage.
2. No-match query behaves correctly.
3. Tenant isolation.
4. Inactive processing version excluded.
5. Missing document metadata handled safely.
6. Maximum result limit enforced.

---

## 15. Definition of done

The first vertical slice is complete when:

- A PDF can be uploaded through the Go API.
- The object is stored in MinIO.
- PostgreSQL records its document version.
- A processing job is created transactionally with the document version.
- A Python worker claims and processes the job.
- Docling extracts content.
- Structure-aware chunks are generated.
- FastEmbed produces vectors.
- Qdrant stores the vectors.
- A processing version is published safely.
- The retrieval API returns relevant passages.
- Tenant authorization is enforced.
- Duplicate operations are safe.
- Worker crashes are recoverable.
- Integration tests cover the main failure scenarios.
- Metrics and logs make the pipeline observable.

---

## 16. Explicitly deferred work

Do not include the following in this first implementation:

- Full connector implementation.
- Certificate enrollment.
- Configuration distribution.
- Multipart resumable uploads.
- Redis queue.
- Kafka.
- Temporal.
- Kubernetes.
- Multiple embedding models.
- Multiple vector collections.
- Reranking.
- LLM generation.
- Advanced permissions.
- Multi-region replication.

Add these only when a working vertical slice demonstrates a concrete need.