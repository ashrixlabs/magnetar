# Job Processing and Execution Design

**Document:** `03-design/job-processing.md`  
**Version:** 0.1  
**Status:** Proposed  
**Last Updated:** November 5, 2026

---

## 1. Purpose

This document defines how document-processing jobs are created, scheduled, claimed, executed, retried, recovered, and completed.

The system uses PostgreSQL as its durable job queue.

Python workers execute document-processing workloads, while a Go scheduler/recovery component manages job scheduling policies and failure recovery.

The design aims to provide:

- Durable job persistence.
- Distributed worker coordination.
- At-least-once execution.
- Safe recovery from worker failures.
- Bounded processing concurrency.
- Idempotent processing side effects.
- Controlled retries.
- Processing-version isolation.
- Reliable publication of completed document versions.

The system does not attempt to guarantee exactly-once execution.

Instead, it makes repeated execution safe through idempotency, ownership checks, and conditional state transitions.

## 2. Architecture Overview

The job-processing architecture contains four logical components.

| Component | Responsibility |
|---|---|
| PostgreSQL | Authoritative job state and durable queue |
| Go Scheduler | Recovery, retry scheduling, reconciliation, and queue policies |
| Python Workers | Claim and execute document-processing jobs |
| Qdrant | Stores generated vectors and retrieval payloads |

The scheduler may initially run as a background component within an existing Go service.

It does not need to be a separate deployment in V1.

Python workers communicate directly with PostgreSQL to claim and update jobs.

### 2.1 Component architecture

```mermaid
flowchart TD
    G[Go Ingestion Gateway]
    P[(PostgreSQL)]
    S[Go Scheduler and Recovery]
    W1[Python Worker 1]
    W2[Python Worker 2]
    WN[Python Worker N]
    M[MinIO / S3]
    Q[(Qdrant)]

    G -->|Create job transactionally| P
    S <-->|Recover and schedule| P

    W1 <-->|Claim and update| P
    W2 <-->|Claim and update| P
    WN <-->|Claim and update| P

    W1 --> M
    W2 --> M
    WN --> M

    W1 --> Q
    W2 --> Q
    WN --> Q
```

The gateway creates jobs when document versions are committed.

Workers execute jobs.

The scheduler handles recovery and scheduling policies.

PostgreSQL remains the authoritative record of job state.

## 3. Job Lifecycle

A job represents one attempt-independent processing request for a committed document version and a specific processing configuration.

Proposed states:

```text
PENDING
   |
   v
RUNNING
   |
   +-----------> COMPLETED
   |
   +-----------> RETRY_WAIT
   |
   +-----------> FAILED
   |
   +-----------> CANCELLED

RETRY_WAIT
   |
   v
PENDING

RUNNING
   |
   v
LEASE_EXPIRED
   |
   +-----------> PENDING
   |
   +-----------> FAILED
```

`LEASE_EXPIRED` may be represented as a derived condition rather than a persisted job status. The scheduler can detect it by examining `lease_expires_at`.

### 3.1 State definitions

| State | Meaning |
|---|---|
| PENDING | Job is eligible for claiming when `available_at` is reached |
| RUNNING | A worker currently owns the job |
| RETRY_WAIT | Job is waiting for a retry |
| COMPLETED | Processing finished and results were successfully published |
| FAILED | Job exhausted retries or encountered a permanent error |
| CANCELLED | Job was explicitly cancelled or superseded |

The system should avoid unnecessary states that merely describe timestamps or transient observations.

### 3.2 State transition rules

| Current state | Event | Next state |
|---|---|---|
| PENDING | Worker claims job | RUNNING |
| RETRY_WAIT | Retry becomes eligible | PENDING |
| RUNNING | Processing succeeds and publication completes | COMPLETED |
| RUNNING | Retryable error | RETRY_WAIT |
| RUNNING | Permanent error | FAILED |
| RUNNING | Lease expires | PENDING or FAILED |
| PENDING | Cancellation request | CANCELLED |
| RETRY_WAIT | Cancellation request | CANCELLED |
| RUNNING | Cancellation accepted | CANCELLED after safe termination |

A worker must not update a job based only on its job ID.

Every ownership-sensitive update must verify that the worker still owns the current claim generation.

## 4. Job Creation

A processing job is created when the Ingestion Plane commits a document version.

The following records must be created within the same PostgreSQL transaction:

1. Document version metadata.
2. Processing job.
3. Initial processing-version reference or configuration snapshot.

Conceptual sequence:

```text
BEGIN;

INSERT document_version (...);

INSERT processing_job (
    document_version_id,
    processing_version_id,
    status,
    available_at
);

COMMIT;
```

If the transaction fails, neither the committed document version nor its processing job should become visible.

This ensures that a document version cannot be committed without its initial processing job.

### 4.1 Job identity

A job must reference:

- Tenant ID.
- Document ID.
- Document version ID.
- Processing version ID.
- Processing configuration snapshot.

The processing version identifies the extraction, chunking, and embedding configuration used to produce the result.

Changing the embedding model or chunking strategy may require a new processing version and job.

A new processing version should not silently mutate the result of an earlier one.

## 5. PostgreSQL Job Schema

The following is a conceptual schema for V1.

### 5.1 `processing_jobs`

| Column | Purpose |
|---|---|
| id | Unique job ID |
| tenant_id | Tenant ownership |
| document_id | Logical document |
| document_version_id | Immutable source version |
| processing_version_id | Processing configuration/version |
| status | Current job state |
| priority | Scheduling priority |
| attempt_count | Number of claims/attempts |
| max_attempts | Maximum permitted attempts |
| available_at | Earliest eligible execution time |
| lease_owner | Current worker ID |
| lease_expires_at | Current lease expiration |
| heartbeat_at | Last worker heartbeat |
| claim_generation | Monotonically increasing ownership generation |
| last_error_code | Last structured failure code |
| last_error_details | Bounded diagnostic information |
| created_at | Job creation timestamp |
| updated_at | Last state update |
| completed_at | Completion timestamp |

Recommended indexes:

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

Index design must be validated against actual query plans and queue volume.

The partial index for pending jobs may need refinement depending on how `RETRY_WAIT` is promoted back to `PENDING`.

### 5.2 Uniqueness and deduplication

A uniqueness constraint should prevent accidental creation of duplicate processing jobs for the same logical request.

A candidate constraint:

```sql
UNIQUE (
    document_version_id,
    processing_version_id
)
```

This assumes one job per document version and processing version.

If the system later supports explicit reprocessing runs with distinct execution identities, the model may need a separate processing-run identifier.

## 6. Worker Claiming

Workers claim jobs directly from PostgreSQL using `FOR UPDATE SKIP LOCKED`.

The purpose is to allow multiple workers to compete for jobs without claiming the same row simultaneously.

### 6.1 Claim transaction

A simplified PostgreSQL query:

```sql
BEGIN;

WITH candidate AS (
    SELECT id
    FROM processing_jobs
    WHERE status = 'PENDING'
      AND available_at <= NOW()
      AND attempt_count < max_attempts
    ORDER BY priority DESC, available_at, created_at
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
UPDATE processing_jobs AS j
SET
    status = 'RUNNING',
    lease_owner = $1,
    lease_expires_at = NOW() + INTERVAL '60 seconds',
    heartbeat_at = NOW(),
    attempt_count = attempt_count + 1,
    claim_generation = claim_generation + 1,
    updated_at = NOW()
FROM candidate
WHERE j.id = candidate.id
RETURNING j.*;

COMMIT;
```

This is a simplified example.

Production implementation must also handle eligible retry jobs, cancellation, worker identity, and database-time semantics consistently.

### 6.2 Short transactions

The claim transaction must be short.

Workers must not hold a PostgreSQL transaction open while:

- Downloading documents.
- Parsing PDFs.
- Generating embeddings.
- Writing vectors.
- Waiting on external services.

The transaction should only select and claim a job, update its ownership fields, and commit.

Expensive work happens outside the transaction.

### 6.3 Multiple workers

Each worker independently executes the claim operation.

`SKIP LOCKED` allows concurrent workers to claim different available jobs.

The query does not provide exactly-once execution over the lifetime of a job.

It only prevents concurrent transactions from successfully claiming the same locked row.

Lease expiration and retries can result in repeated execution.

## 7. Worker Lease and Heartbeat

A worker lease establishes temporary ownership of a job.

A job should remain owned by a worker only while that worker continues to demonstrate progress or liveness.

### 7.1 Lease duration

An initial lease duration of 60 seconds is proposed.

The worker should renew the lease periodically, for example every 20 seconds.

These are starting values, not universal constants.

They must be tuned according to expected processing duration, database latency, and scheduling behavior.

### 7.2 Heartbeat update

A worker renews its lease using a conditional update:

```sql
UPDATE processing_jobs
SET
    heartbeat_at = NOW(),
    lease_expires_at = NOW() + INTERVAL '60 seconds',
    updated_at = NOW()
WHERE id = $1
  AND status = 'RUNNING'
  AND lease_owner = $2
  AND claim_generation = $3
  AND lease_expires_at > NOW();
```

If zero rows are updated, the worker has lost ownership or its lease has expired.

The worker must stop processing where safely possible and must not publish results.

A worker must not revive an already expired lease through an ordinary heartbeat.

### 7.3 Heartbeat failure

A temporary database failure does not necessarily mean the worker has immediately lost ownership.

However, if the worker cannot confirm lease renewal before its known lease deadline, it must stop initiating new externally visible side effects.

The worker should cancel its execution context and attempt to terminate processing safely.

Already completed side effects must remain safe to repeat.

## 8. Claim-Generation Fencing

A lease alone is insufficient.

Consider:

1. Worker A claims job 123.
2. Worker A becomes unresponsive.
3. Its lease expires.
4. Worker B reclaims job 123.
5. Worker A resumes after a long pause.

Without additional protection, Worker A could overwrite Worker B's result.

### 8.1 Generation counter

Every successful claim increments `claim_generation`.

Example:

```text
Worker A:
job_id = 123
claim_generation = 4

Worker B:
job_id = 123
claim_generation = 5
```

Worker A is now stale.

Any state-changing operation from Worker A must fail because its generation is no longer current.

### 8.2 Conditional completion

A completion update should verify:

- Job ID.
- Current worker ownership.
- Current claim generation.
- Running status.
- Unexpired lease.

Example:

```sql
UPDATE processing_jobs
SET
    status = 'COMPLETED',
    completed_at = NOW(),
    lease_owner = NULL,
    lease_expires_at = NULL,
    heartbeat_at = NULL,
    updated_at = NOW()
WHERE id = $1
  AND status = 'RUNNING'
  AND lease_owner = $2
  AND claim_generation = $3
  AND lease_expires_at > NOW();
```

If zero rows are updated, the worker must treat completion as rejected.

### 8.3 Scope of fencing

The PostgreSQL generation protects PostgreSQL state transitions.

It does not automatically fence writes to Qdrant or object storage.

Those systems must use idempotent identifiers and publication rules so that a stale worker cannot corrupt the active result.

## 9. Python Worker Execution Model

Workers are responsible for processing document content.

A worker executes the following logical pipeline:

```text
CLAIM JOB
    |
    v
LOAD JOB METADATA
    |
    v
DOWNLOAD RAW DOCUMENT
    |
    v
VALIDATE INPUT
    |
    v
DOCUMENT EXTRACTION
    |
    v
STRUCTURE-AWARE CHUNKING
    |
    v
GENERATE EMBEDDINGS
    |
    v
UPSERT INTO QDRANT
    |
    v
VERIFY PROCESSING OUTPUT
    |
    v
PUBLISH PROCESSING VERSION
    |
    v
MARK JOB COMPLETED
```

### 9.1 Download

The worker retrieves the immutable object associated with the committed document version.

It should verify that the downloaded object matches the expected size and content hash.

### 9.2 Validation

Documents are untrusted input.

Workers must validate:

- File size.
- Supported formats.
- Parser constraints.
- Decompression limits.
- Extraction resource consumption.
- Processing time limits.

A malformed document must not be allowed to exhaust the entire worker fleet.

### 9.3 Extraction

Docling is responsible for document extraction and layout understanding.

The extraction layer should preserve useful structural information such as:

- Headings.
- Paragraphs.
- Tables.
- Page references.
- Reading order.
- Relevant document metadata.

### 9.4 Chunking

Chunking should preserve document structure rather than relying exclusively on fixed character windows.

Each chunk should carry enough metadata to support retrieval and traceability.

### 9.5 Embedding generation

FastEmbed is the proposed initial embedding implementation.

The system should record the exact embedding model and dimensions used.

Changing embedding models may require a new processing version and vector namespace or collection strategy.

### 9.6 Qdrant upserts

Vector writes must be idempotent.

The worker should use deterministic vector identifiers derived from the processing version and chunk identity.

For example:

```text
vector_id = UUIDv5(
    processing_version_id,
    stable_chunk_id
)
```

The precise identifier construction must be consistent across retries.

Repeated upserts for the same processing version and chunk should update the same logical vector rather than create duplicates.

## 10. Processing Version Publication

Vector insertion and application-level publication are separate operations.

A worker must not make an incomplete processing result visible to retrieval.

### 10.1 Staging model

Each processing version should have an explicit publication state.

Proposed states:

```text
BUILDING
   |
   v
VALIDATING
   |
   v
PUBLISHED

Alternative:
FAILED
SUPERSEDED
```

During `BUILDING`, vectors may exist in Qdrant but must not be visible through normal retrieval.

### 10.2 Publication workflow

1. Worker claims job.
2. Worker extracts document content.
3. Worker creates chunks.
4. Worker generates embeddings.
5. Worker upserts vectors using deterministic identifiers.
6. Worker validates the expected vector count and metadata.
7. Worker verifies that it still owns the job.
8. Worker begins a PostgreSQL transaction.
9. Worker conditionally marks the processing version published.
10. Worker switches the document's active processing-version reference.
11. Worker marks the job completed.
12. Worker commits the transaction.

The publication transaction must enforce current job ownership and lease validity.

If the worker has lost ownership, the publication transaction must fail.

### 10.3 Why publication matters

Suppose a document previously had a valid processing version.

A new embedding model is introduced and the document is reprocessed.

The new vectors should not replace the old visible result until the new processing version is complete and validated.

The old version remains active until the new version is successfully published.

This avoids exposing incomplete or mixed-model results.

### 10.4 Qdrant consistency boundary

PostgreSQL and Qdrant do not share a transaction.

Therefore, publication must use a staged model:

- Qdrant contains vectors associated with a specific processing version.
- PostgreSQL determines which processing version is active.
- Retrieval resolves the active version through authoritative application metadata.
- Inactive and incomplete vectors are not returned as valid results.
- Old vectors are cleaned up asynchronously after they are no longer needed.

A PostgreSQL transaction cannot atomically commit Qdrant writes.

The system must tolerate vectors existing before publication and clean them up safely after failed processing.

## 11. Retry and Failure Classification

Failures must be classified before retrying.

### 11.1 Retryable failures

Examples:

- Temporary PostgreSQL outage.
- MinIO/S3 timeout.
- Qdrant unavailable.
- Temporary network interruption.
- Transient embedding service failure.
- Worker termination.
- Temporary resource exhaustion.

### 11.2 Permanent failures

Examples:

- Unsupported file format.
- Invalid document structure.
- Document exceeds configured processing limits.
- Permanently invalid processing configuration.
- Unsupported embedding model.
- Authorization failure that cannot be corrected automatically.

A failure must not be considered permanent merely because it produced an exception.

The error classification should be explicit and observable.

### 11.3 Exponential backoff

The proposed retry delay is:

```text
delay = min(
    base_delay * 2^(attempt_count - 1),
    maximum_delay
)
```

Apply randomized jitter to avoid synchronized retries.

Example starting configuration:

| Setting | Proposed value |
|---|---|
| Maximum attempts | 5 |
| Base delay | 5 seconds |
| Maximum delay | 15 minutes |
| Jitter | Randomized |
| Retry eligibility | Persisted in `available_at` |

These values should be adjusted after workload testing.

### 11.4 Dead-letter behavior

When a job exhausts its attempts, it transitions to `FAILED`.

The job retains:

- Final error code.
- Bounded error details.
- Attempt count.
- Processing version.
- Failure timestamp.

An operator or authorized API may request a new processing run.

A failed job should not silently disappear.

## 12. Go Scheduler and Recovery Responsibilities

The Go scheduler is responsible for recovery and queue policies, not ordinary job execution.

Its responsibilities include:

- Detecting expired worker leases.
- Recovering abandoned jobs.
- Promoting eligible retry jobs.
- Identifying jobs that exhausted retry limits.
- Reconciling committed document versions with missing jobs.
- Detecting stale processing runs.
- Applying cancellation and supersession policies.
- Cleaning up expired job metadata where policy permits.

### 12.1 Expired lease recovery

The scheduler periodically finds running jobs whose leases have expired.

A recovery operation should use a conditional update.

Conceptual example:

```sql
UPDATE processing_jobs
SET
    status = CASE
        WHEN attempt_count >= max_attempts THEN 'FAILED'
        ELSE 'PENDING'
    END,
    lease_owner = NULL,
    lease_expires_at = NULL,
    heartbeat_at = NULL,
    available_at = NOW(),
    updated_at = NOW()
WHERE status = 'RUNNING'
  AND lease_expires_at < NOW();
```

Production implementation should process bounded batches and use appropriate row locking.

The scheduler must not overwrite a job that a worker has already renewed.

### 12.2 Retry promotion

A job in `RETRY_WAIT` becomes eligible when `available_at` is reached.

The scheduler can promote eligible jobs to `PENDING`, or workers can claim eligible retry jobs directly.

For V1, prefer the simpler approach of allowing workers to claim both `PENDING` and eligible `RETRY_WAIT` jobs, provided the claim query handles both consistently.

This avoids unnecessary state-transition writes.

### 12.3 Reconciliation

The scheduler should periodically compare committed document versions against expected processing jobs.

It must detect:

- Missing initial jobs.
- Jobs stuck in invalid states.
- Processing versions without completed jobs.
- Published versions whose jobs were not marked complete.
- Jobs referencing invalid or missing document versions.

Reconciliation should be idempotent and safe to execute repeatedly.

## 13. Cancellation and Supersession

A document may change while its earlier processing job is running.

The system must eventually define whether the old processing job should:

- Finish normally.
- Be cancelled.
- Continue as historical processing.
- Be superseded by a newer processing version.

V1 should preserve the ability to finish processing an immutable historical document version.

A newer document version must not mutate the input of an existing job.

Cancellation should be cooperative.

Workers should periodically check whether their job is still valid and respond to cancellation through their execution context.

Cancellation does not guarantee that already completed external side effects are rolled back.

Staged Qdrant vectors can be cleaned up asynchronously if a processing run is cancelled.

## 14. Resource Management and Backpressure

Processing workers must enforce resource limits.

Important controls include:

- Maximum concurrent jobs per worker.
- Maximum CPU and memory usage.
- Maximum temporary disk usage.
- Maximum document size.
- Maximum extraction duration.
- Maximum number of chunks per document.
- Maximum embedding batch size.
- Maximum Qdrant write concurrency.

A worker should not claim more jobs than it can execute.

If workers claim many jobs and queue them in memory, their leases may expire before execution begins.

The number of claimed jobs should therefore remain close to actual execution capacity.

Separate worker pools may eventually be useful for:

- Extraction-heavy documents.
- Embedding-heavy workloads.
- Specialized document formats.

However, V1 should start with a simpler worker model and split pools only when measured resource contention justifies it.

## 15. Security and Isolation

Document-processing workers execute parsers and libraries against untrusted content.

The processing environment should be treated as a security boundary.

Requirements:

- Run workers as non-root users.
- Restrict filesystem access.
- Use temporary directories with quotas.
- Limit CPU and memory.
- Apply execution timeouts.
- Restrict network egress.
- Use narrowly scoped storage credentials.
- Avoid exposing database credentials to parsing subprocesses.
- Keep secrets out of logs.
- Validate tenant ownership before downloading document objects.
- Enforce tenant isolation in Qdrant writes and retrieval metadata.

A parser compromise must not provide unrestricted access to the platform environment.

The worker should have only the permissions required for its specific processing task.

## 16. Observability

The system must expose queue, worker, processing, and publication metrics.

### 16.1 Queue metrics

| Metric | Description |
|---|---|
| `processing_jobs_pending` | Pending jobs |
| `processing_jobs_running` | Running jobs |
| `processing_jobs_retry_wait` | Jobs waiting for retries |
| `processing_jobs_failed_total` | Failed jobs |
| `processing_jobs_completed_total` | Completed jobs |
| `processing_job_queue_age_seconds` | Age of oldest eligible job |
| `processing_job_claim_duration_seconds` | Time to claim a job |
| `processing_job_lease_expirations_total` | Expired leases |
| `processing_job_retries_total` | Retry attempts |

### 16.2 Worker metrics

| Metric | Description |
|---|---|
| `worker_active_jobs` | Currently executing jobs |
| `worker_document_download_seconds` | Download duration |
| `worker_extraction_seconds` | Extraction duration |
| `worker_chunking_seconds` | Chunking duration |
| `worker_embedding_seconds` | Embedding duration |
| `worker_embedding_chunks_total` | Embedded chunks |
| `worker_qdrant_write_seconds` | Vector write duration |
| `worker_processing_memory_bytes` | Worker memory usage |
| `worker_processing_cpu_seconds` | CPU consumption |

### 16.3 Publication metrics

Track:

- Processing versions built.
- Processing versions published.
- Processing versions failed.
- Publication conflicts.
- Stale worker completion attempts.
- Inactive vector cleanup failures.

Metrics must support identifying whether the bottleneck is queue dispatch, document extraction, embedding, or vector storage.

## 17. Testing Strategy

### 17.1 Queue concurrency tests

- Multiple workers claiming concurrently.
- No simultaneous ownership of one active claim.
- Correct priority ordering.
- Eligible retry-job claiming.
- Maximum-attempt enforcement.
- Correct claim-generation increments.

### 17.2 Lease and fencing tests

- Worker heartbeat succeeds while lease is valid.
- Worker heartbeat fails after lease expiration.
- Scheduler reclaims expired leases.
- Old worker cannot complete after another worker reclaims the job.
- Old worker cannot publish a processing version.
- Lease renewal races with scheduler recovery.
- Database outage during heartbeat.

### 17.3 Processing tests

- Valid PDF extraction.
- Malformed PDF.
- Empty document.
- Large document.
- Unsupported format.
- Chunking consistency.
- Embedding failure.
- Qdrant outage.
- Partial vector upsert.
- Repeated deterministic upsert.

### 17.4 Publication tests

- Complete processing version becomes active.
- Incomplete version remains invisible.
- Failed reprocessing preserves the previous active version.
- Stale worker cannot switch active version.
- Database failure after Qdrant writes.
- Reconciliation after partial publication.
- Cleanup of abandoned vectors.

### 17.5 Failure injection

| Scenario | Expected behavior |
|---|---|
| Worker killed during extraction | Lease expires and job is retried |
| Worker killed during embedding | Job is retried safely |
| Worker killed after Qdrant writes | Repeated upserts remain idempotent |
| Worker killed after publication commit | Reconciliation confirms completed state |
| PostgreSQL unavailable | Workers stop claiming and cannot confirm ownership |
| Qdrant unavailable | Job retries without losing document metadata |
| MinIO unavailable | Download failure is classified and retried |
| Duplicate claim request | No simultaneous valid ownership |
| Old worker resumes after lease expiry | Fencing prevents stale database publication |
| Retry limit reached | Job transitions to FAILED |

## 18. Initial Implementation Scope

V1 includes:

- PostgreSQL-backed job table.
- Transactional job creation during ingestion.
- `FOR UPDATE SKIP LOCKED` worker claiming.
- Worker leases.
- Heartbeats.
- Claim-generation fencing.
- Python worker execution.
- Exponential backoff with jitter.
- Retry classification.
- Maximum attempt enforcement.
- Go scheduler and lease recovery.
- Idempotent Qdrant upserts.
- Processing-version staging and publication.
- Basic reconciliation.
- Structured logs and metrics.

Deferred:

- Redis or another dedicated queue.
- Temporal or workflow orchestration.
- Multi-stage distributed workflows.
- Dynamic priority scheduling.
- Advanced fairness scheduling.
- Cross-region job scheduling.
- Automatic worker autoscaling.
- Sophisticated job dependency graphs.

These features should be considered only when actual workload complexity justifies them.

## 19. Open Design Questions

| ID | Question |
|---|---|
| JP-001 | What should the default lease duration be? |
| JP-002 | What heartbeat interval should workers use? |
| JP-003 | What should the maximum number of attempts be? |
| JP-004 | Which errors are retryable versus permanent? |
| JP-005 | How should cancellation interact with active extraction? |
| JP-006 | Should extraction and embedding use separate worker pools? |
| JP-007 | What is the exact processing-version identity model? |
| JP-008 | How should Qdrant collections or namespaces be organized? |
| JP-009 | How should inactive vectors be cleaned up? |
| JP-010 | How should the scheduler coordinate concurrent recovery runs? |
| JP-011 | What queue depth and age thresholds indicate backpressure? |
| JP-012 | How should operators manually retry failed jobs? |
| JP-013 | How should a worker report partial processing progress? |
| JP-014 | How should processing configuration changes trigger reprocessing? |
| JP-015 | How should tenant-level processing quotas be enforced? |

## 20. Design Decisions and Constraints

Proposed V1 decisions:

1. PostgreSQL is the authoritative job store.
2. Workers claim jobs directly from PostgreSQL.
3. Job claiming uses `FOR UPDATE SKIP LOCKED`.
4. Claim transactions remain short.
5. Workers execute processing outside database transactions.
6. Job execution follows at-least-once semantics.
7. Leases and heartbeats track temporary ownership.
8. Claim-generation fencing prevents stale PostgreSQL updates.
9. Retries use exponential backoff with jitter.
10. Permanent failures transition to `FAILED`.
11. Qdrant upserts use deterministic vector identifiers.
12. Processing versions are staged before publication.
13. PostgreSQL determines the active processing version.
14. The Go scheduler handles recovery, not ordinary job execution.
15. Processing workers operate under explicit resource and security limits.

These decisions establish the proposed job-processing model. Lease values, retry limits, worker concurrency, and processing-version identity still require validation.

## 21. Next Document

**Next:** `03-design/management-plane.md`

The next document will define:

- Connector registration and identity.
- Certificate issuance, rotation, and revocation.
- Connector authentication and authorization.
- Configuration distribution and versioning.
- Heartbeats and health reporting.
- Connector lifecycle management.
- Control-plane availability and recovery.
- Separation between management traffic and bulk ingestion traffic.

The management plane must be able to coordinate a fleet of connectors without becoming a dependency for every individual document upload.