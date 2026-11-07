# Reliability and Failure Recovery

**Path:** `04-operations/reliability-and-failure-recovery.md`  
**Version:** 0.1  
**Status:** Draft

---

## 1. Purpose

This document defines reliability guarantees, failure behavior, recovery mechanisms, and consistency boundaries across the platform.

The platform consists of independently operating components:

- Edge connectors.
- Management plane.
- Ingestion gateway.
- Scheduler and recovery mechanisms.
- Python processing workers.
- PostgreSQL.
- MinIO/S3.
- Qdrant.
- Retrieval API.

Each component can fail independently.

The architecture must account for:

- Process crashes.
- Network interruptions.
- Partial uploads.
- Database failures.
- Object storage failures.
- Worker termination.
- Duplicate execution.
- Expired leases.
- Incomplete vector indexing.
- Deployment interruptions.
- Disk exhaustion.
- Corrupted or malformed documents.

The objective is not to eliminate failures. It is to ensure that failures do not silently corrupt data, create permanently stuck work, violate tenant isolation, or require manual intervention for ordinary recovery.

## 2. Reliability principles

| Principle | Description |
|---|---|
| At-least-once processing | Jobs may execute more than once |
| Idempotent operations | Repeated operations should not corrupt state |
| Durable state | Recovery must rely on persistent state |
| Explicit ownership | Workers must prove current job ownership |
| Bounded retries | Repeated failures must not continue forever |
| Failure isolation | One tenant or component should not destabilize everything |
| Reconciliation | Detect and repair inconsistent state |
| Observable recovery | Recovery operations must be measurable |
| Immutable versions | Committed document versions should not be overwritten |
| Authoritative metadata | PostgreSQL determines application-level state |

Do not promise exactly-once processing.

A distributed system that communicates over networks and performs side effects across independent storage systems cannot guarantee exactly-once execution merely through a job queue.

The practical target is:

**At-least-once execution with idempotent side effects and controlled publication of results.**

## 3. Failure model

### 3.1 Failure categories

| Category | Examples | Expected response |
|---|---|---|
| Transient | Network timeout, temporary DB outage | Retry with backoff |
| Process failure | Connector or worker crash | Restart and recover persistent state |
| Dependency failure | Qdrant or MinIO unavailable | Defer dependent work |
| Permanent input failure | Corrupt PDF, unsupported format | Mark job failed |
| Resource exhaustion | Disk full, OOM, CPU saturation | Apply limits and backpressure |
| Consistency failure | Object exists but metadata is missing | Reconcile |
| Ownership failure | Worker lease expires | Reject stale updates |
| Security failure | Revoked certificate, unauthorized tenant access | Reject operation and audit |
| Deployment failure | Incompatible schema or image | Roll back or deploy a forward fix |

### 3.2 Failure assumptions

The architecture assumes:

1. Any process may terminate unexpectedly.
2. Network communication may fail after a request has been accepted.
3. A client may retry an operation whose previous outcome is unknown.
4. Database transactions may commit even when the client does not receive confirmation.
5. Object storage and PostgreSQL cannot participate in one atomic transaction.
6. Qdrant and PostgreSQL cannot participate in one atomic transaction.
7. Workers may continue running after their leases expire.
8. Local disk may become unavailable or corrupted.
9. A service may recover before its dependencies.
10. A successful response does not guarantee that every downstream asynchronous operation has completed.

These assumptions shape the reliability model.

## 4. Data durability model

### 4.1 Authoritative state

| Data | Authority | Recovery source |
|---|---|---|
| Tenant metadata | PostgreSQL | Database backup |
| Connector identity | PostgreSQL | Database backup and secure key backup |
| Document metadata | PostgreSQL | Database backup |
| Document versions | PostgreSQL | Database backup |
| Raw documents | MinIO/S3 | Object backup or replication |
| Upload sessions | PostgreSQL | Database backup |
| Processing jobs | PostgreSQL | Database backup |
| Processing versions | PostgreSQL | Database backup |
| Vector embeddings | Qdrant | Qdrant snapshot or rebuild |
| Connector sync state | SQLite | Connector local persistence and reconciliation |

PostgreSQL is the authoritative source for application-level document and processing state.

Qdrant stores derived search data. Its contents must be consistent with the active processing versions recorded in PostgreSQL.

Raw documents must remain recoverable independently of the worker processes.

### 4.2 Durability guarantees

A document version should not be considered committed merely because bytes have reached the gateway.

The commit process must establish:

1. The uploaded object is durably stored according to the configured object-storage durability policy.
2. Its size and checksum are verified.
3. PostgreSQL records the document version.
4. The processing job is created in the same PostgreSQL transaction as the metadata commit.
5. The client receives a successful commit response only after the required commit conditions are satisfied.

The platform must document the durability assumptions of its selected object storage implementation.

A local MinIO volume on one disk does not provide the same durability as a replicated, managed object storage service.

## 5. Upload failure recovery

### 5.1 Connector failure during upload

**Scenario:** The connector process terminates while transferring a document.

Expected behavior:

1. The connector restarts.
2. It loads upload and synchronization state from SQLite.
3. It queries the platform for the upload session status.
4. It determines which parts are already accepted.
5. It resumes missing parts.
6. It verifies the final object checksum.
7. It completes the upload commit.

The connector must not assume that a request failed simply because it did not receive a response.

The gateway may have accepted the request before the network connection disappeared.

### 5.2 Gateway failure during upload

**Scenario:** The ingestion gateway crashes while receiving a file.

Expected behavior:

- The upload session remains represented in PostgreSQL.
- Previously committed upload parts remain available in shared durable storage.
- The connector can reconnect to another gateway replica.
- The gateway verifies session ownership and accepted parts.
- The upload resumes from the last confirmed state.

No correctness-critical upload state should exist only in gateway memory.

### 5.3 Object storage failure

**Scenario:** MinIO/S3 becomes unavailable during upload.

Expected behavior:

1. The gateway stops accepting work it cannot safely commit.
2. The upload session remains incomplete.
3. The connector receives a retryable failure.
4. The connector applies backoff.
5. Upload resumes after storage becomes available.
6. Expired incomplete sessions are eventually cleaned up.

The gateway must not report a committed upload when object storage has not satisfied the configured durability requirements.

### 5.4 Ambiguous commit outcome

A particularly important failure:

1. Gateway writes the object.
2. Gateway commits PostgreSQL metadata and job.
3. Gateway crashes before returning the response.
4. Connector assumes the request failed and retries.

The retry must not create an unintended duplicate document version or duplicate processing job.

Use stable idempotency keys and upload session identifiers.

The platform must allow the connector to query the final state of an upload session.

## 6. Object storage and PostgreSQL consistency

There is no distributed transaction between PostgreSQL and S3-compatible object storage.

The architecture must tolerate partial outcomes.

### 6.1 Object exists, database record missing

Possible sequence:

1. Gateway successfully writes the object.
2. PostgreSQL transaction fails.
3. Object remains without committed metadata.

This creates an orphan object.

Recovery:

- Object keys include identifiable upload/session or document-version information.
- A reconciliation process identifies objects without corresponding committed metadata.
- The platform checks whether the upload session is still active.
- Unreferenced objects are deleted after a safe retention period.
- Deletion is audited.

Do not immediately delete an object just because its metadata is temporarily unavailable.

### 6.2 Database record exists, object missing

Possible sequence:

1. Metadata is committed.
2. Object storage reports success incorrectly, loses data, or suffers an operational failure.
3. The document version references a missing object.

This is a data-integrity incident.

Recovery:

- Verify object existence and checksum.
- Retry retrieval from object storage.
- Restore from backup or replication if available.
- Mark the version unavailable if recovery is impossible.
- Prevent processing jobs from treating missing content as valid.

This scenario should be rare under the configured storage durability model, but it must be handled explicitly.

## 7. Job processing reliability

### 7.1 At-least-once execution

Workers claim jobs using PostgreSQL row locking and `SKIP LOCKED`.

A worker can terminate after claiming a job but before completing it.

The scheduler detects the expired lease and makes the job eligible for recovery.

Another worker can then claim it.

This means the same logical job may execute more than once.

The system must therefore make processing operations idempotent.

### 7.2 Lease lifecycle

A job lease establishes temporary execution ownership.

Initial parameters:

| Parameter | Initial value |
|---|---:|
| Lease duration | 60 seconds |
| Heartbeat interval | 20 seconds |
| Maximum attempts | 5 |
| Base retry delay | 5 seconds |
| Maximum retry delay | 15 minutes |

These are starting values to validate under realistic processing duration and failure tests.

### 7.3 Fencing and stale workers

Consider:

1. Worker A claims job J.
2. Worker A becomes unresponsive.
3. Its lease expires.
4. Worker B claims J.
5. Worker A resumes.

Without fencing, Worker A might overwrite Worker B's result or update the job incorrectly.

Use a monotonically increasing claim generation or fencing token.

Every state update must verify the current ownership and generation.

Conceptually:

```sql
UPDATE processing_jobs
SET status = 'completed',
    completed_at = NOW()
WHERE id = $1
  AND lease_owner = $2
  AND claim_generation = $3
  AND lease_expires_at > NOW();
```

If zero rows are updated, the worker no longer owns the job.

The worker must stop attempting to publish its result.

**Important:** PostgreSQL fencing protects PostgreSQL state. It does not automatically fence writes to Qdrant or object storage.

External side effects require deterministic identifiers, processing-version isolation, conditional publication, and cleanup.

### 7.4 Retry classification

Failures should be classified.

| Failure | Classification | Action |
|---|---|---|
| Temporary object storage outage | Transient | Retry |
| Temporary PostgreSQL outage | Transient | Retry after reconnect |
| Qdrant unavailable | Transient | Retry |
| Worker process crash | Recoverable | Lease expiration and recovery |
| Corrupt PDF | Permanent input error | Mark failed |
| Unsupported file format | Permanent input error | Mark failed |
| Invalid processing configuration | Configuration error | Stop and alert |
| Out-of-memory termination | Potentially transient | Investigate and apply limits |
| Authorization failure | Security/configuration error | Reject and investigate |

Do not retry permanent failures indefinitely.

### 7.5 Backoff and retry limits

Use exponential backoff with jitter.

Conceptually:

\[
delay = \min(base \times 2^{attempt}, max)
\]

Add randomized jitter to avoid synchronized retries.

After the maximum number of attempts:

- Mark the job permanently failed.
- Preserve a stable error code.
- Record bounded diagnostic details.
- Expose the failure for operator inspection.
- Allow controlled manual retry if the underlying problem is corrected.

Manual retry should create a clear audit trail.

## 8. Vector indexing consistency

PostgreSQL and Qdrant cannot participate in one atomic transaction.

This creates a consistency boundary.

### 8.1 Failure during indexing

Possible sequence:

1. Worker extracts a document.
2. Worker generates chunks and embeddings.
3. Worker writes vectors to Qdrant.
4. Worker crashes before PostgreSQL publication.

The vectors may exist but remain unpublished.

The retrieval API must not expose them merely because they exist in Qdrant.

### 8.2 Processing-version isolation

Each processing attempt should be associated with an explicit processing version.

For example:

```text
Document
  └── Document Version
        ├── Processing Version A
        └── Processing Version B
```

Vector identifiers should be deterministic for a processing version and chunk identity.

The worker writes vectors under that processing version.

Only after indexing is complete and validated should PostgreSQL publish the processing version as active.

### 8.3 Publication sequence

```mermaid id="r5i6ok"
flowchart TD
    A["Claim processing job"] --> B["Download raw document"]
    B --> C["Extract and chunk"]
    C --> D["Generate embeddings"]
    D --> E["Write vectors to Qdrant"]
    E --> F["Verify expected indexing results"]
    F --> G["Check current job ownership"]
    G --> H["Publish active processing version in PostgreSQL"]
    H --> I["Document becomes retrievable"]
```

The old active processing version remains available until the new version is successfully published.

After publication, cleanup can remove obsolete vectors asynchronously.

### 8.4 Failed publication

If Qdrant indexing succeeds but PostgreSQL publication fails:

- Keep the new vectors isolated under the unpublished processing version.
- Retry publication only while the job ownership and state permit it.
- If abandoned, clean up those vectors later.
- Never expose incomplete processing versions.

If publication succeeds but the worker does not receive confirmation, the worker must query authoritative PostgreSQL state before deciding whether to retry publication.

## 9. Connector and management-plane failures

### 9.1 Connector offline

When a connector becomes unavailable:

- Preserve its last known state.
- Mark it disconnected after a defined heartbeat timeout.
- Do not interpret disconnection as source deletion.
- Retain pending synchronization work.
- Reconcile source state when the connector reconnects.

A network outage must not cause the platform to delete documents.

### 9.2 Management plane unavailable

The connector should distinguish between:

- Management communication failure.
- Upload communication failure.
- Local filesystem access failure.

Where possible, it should continue safely using its last valid configuration.

However, it must not continue indefinitely with expired credentials or revoked identity.

Management-plane recovery should not require losing connector synchronization state.

### 9.3 Configuration distribution failure

The platform should distinguish:

- Desired configuration.
- Configuration delivered.
- Configuration acknowledged.
- Configuration currently applied.

A successful delivery response is not proof that the connector has applied the configuration.

The connector should report its applied configuration version.

## 10. Retrieval failure behavior

### 10.1 Qdrant unavailable

If Qdrant is unavailable:

- Vector search cannot be completed.
- Retrieval API should return a controlled dependency error.
- It must not return fabricated or stale results as if the query succeeded.
- The service should recover when Qdrant becomes available.

Document metadata endpoints backed only by PostgreSQL may remain available if their dependencies are healthy.

### 10.2 PostgreSQL unavailable

PostgreSQL is authoritative for tenant authorization and active processing-version resolution.

If PostgreSQL is unavailable, retrieval must not bypass authorization or rely on stale cached tenant state without a deliberate security policy.

Fail closed for operations that require authoritative authorization.

### 10.3 Partial retrieval

If Qdrant returns vector matches but metadata hydration fails, the API should not silently treat the operation as a successful complete response.

Return a controlled failure or an explicitly documented partial result only if partial-result semantics are intentionally designed.

V1 should favor predictable all-or-nothing retrieval responses.

## 11. Backpressure and overload protection

Reliability includes protecting the system when incoming work exceeds processing capacity.

### 11.1 Ingestion overload

When upload capacity is exhausted:

- Enforce upload concurrency limits.
- Enforce maximum document size.
- Reject or defer new sessions.
- Return retryable errors where appropriate.
- Preserve already committed documents.
- Avoid unbounded memory buffering.

### 11.2 Processing overload

When the job queue grows:

- Limit new job claims.
- Apply per-tenant quotas.
- Bound worker concurrency.
- Avoid excessive polling.
- Preserve priority and fairness policies.
- Monitor oldest pending job age.

Do not scale workers without checking PostgreSQL, object storage, and Qdrant capacity.

### 11.3 Retrieval overload

Protect retrieval with:

- Request timeouts.
- Maximum result limits.
- Query concurrency limits.
- Rate limiting.
- Database connection pool limits.
- Cancellation propagation.

A slow query must not consume unbounded resources.

## 12. Tenant isolation under failure

Failure recovery must preserve tenant boundaries.

Examples:

- A retried job must retain its original tenant identity.
- A worker must validate document ownership before processing.
- An expired lease must not allow another tenant's worker context to take over unauthorized data.
- Qdrant filters must include appropriate tenant and processing-version scope.
- Retrieval authorization must be enforced by the API using authoritative metadata.
- Recovery tools must not delete or publish objects belonging to another tenant.

Tenant identity should be derived from trusted platform state, not untrusted request payloads.

## 13. Disaster recovery

### 13.1 Recovery priorities

Suggested recovery order:

1. Restore PostgreSQL and verify database integrity.
2. Restore or reconnect object storage.
3. Verify raw document availability.
4. Restore or rebuild Qdrant.
5. Start management and ingestion services.
6. Start scheduler and recovery processes.
7. Start Python workers.
8. Validate retrieval and connector synchronization.

The exact order may vary according to the incident, but workers should not process jobs until their required dependencies and data are available.

### 13.2 Qdrant rebuild

Because vectors are derived data, Qdrant can potentially be rebuilt from:

- Raw document objects.
- Document metadata.
- Processing configuration.
- Processing-version records.

Rebuilding can be expensive.

Recovery planning should estimate:

- Total documents.
- Total pages.
- Expected chunks.
- Embedding generation cost.
- Vector write throughput.
- Available worker capacity.

A full rebuild should not be treated as an instant recovery operation.

### 13.3 PostgreSQL recovery

PostgreSQL recovery must preserve:

- Tenant records.
- Document and version relationships.
- Upload commit state.
- Processing jobs.
- Processing-version publication state.
- Authorization metadata.

After restoration, reconciliation should identify:

- Missing object references.
- Orphaned objects.
- Missing processing jobs.
- Expired leases.
- Published versions without corresponding vectors.
- Unpublished vectors requiring cleanup.

### 13.4 RPO and RTO

Define:

- **RPO:** Maximum acceptable data loss.
- **RTO:** Maximum acceptable recovery duration.

These values depend on the deployment and customer requirements.

A single-host deployment with local disks and periodic backups cannot honestly promise the same RPO and RTO as a multi-zone managed deployment.

Do not advertise recovery guarantees that have not been tested.

## 14. Reconciliation processes

Reconciliation detects mismatches between independently persisted systems.

It should be designed as a set of bounded, repeatable operations.

### 14.1 Object reconciliation

Detect:

- Objects without committed document versions.
- Document versions referencing missing objects.
- Incomplete multipart uploads.
- Objects whose stored checksums do not match metadata.

### 14.2 Job reconciliation

Detect:

- Documents committed without corresponding processing jobs.
- Expired job leases.
- Jobs stuck in invalid states.
- Jobs exceeding retry limits.
- Jobs referencing missing document versions.

### 14.3 Vector reconciliation

Detect:

- Published processing versions with missing vectors.
- Unpublished processing versions with orphan vectors.
- Vectors referencing nonexistent processing versions.
- Incorrect vector counts or incomplete indexing.

Reconciliation must not make destructive changes based on a single transient read failure.

Use verification, retention windows, and audit logs before deleting data.

## 15. Reliability testing

Failure tests should be part of development and release validation.

| Test | Expected behavior |
|---|---|
| Kill connector during upload | Upload resumes safely |
| Kill gateway after object write | Session can reconcile commit state |
| Kill gateway after PostgreSQL commit | Retry does not create duplicate work |
| Stop PostgreSQL | Dependent services fail safely and recover |
| Stop MinIO | Uploads and processing reads fail safely |
| Stop Qdrant | Indexing retries and retrieval degrades explicitly |
| Kill worker during extraction | Lease expires and job is recovered |
| Kill worker after Qdrant upsert | Unpublished vectors remain invisible |
| Expire lease while worker is running | Stale worker cannot publish |
| Submit corrupt PDF | Bounded failure, no infinite retries |
| Exhaust worker temporary disk | Job fails safely without host-wide damage |
| Fill database disk | System reports failure without false success |
| Revoke connector certificate | Connector is rejected |
| Restart scheduler | Recovery resumes from persistent state |
| Restore database backup | Metadata and jobs are consistent |
| Rebuild Qdrant | Retrieval becomes available after validation |

### 15.1 Fault injection

Where practical, automate failure injection in integration environments.

Examples:

- Kill processes.
- Drop network connections.
- Add network latency.
- Temporarily deny storage access.
- Terminate database connections.
- Reduce container memory limits.
- Fill a test filesystem.
- Introduce malformed documents.

The goal is to reproduce realistic failure modes, not just test happy paths.

## 16. Operational recovery checklist

For each incident:

1. Identify the affected component.
2. Determine whether authoritative data is at risk.
3. Stop operations that could worsen inconsistency.
4. Preserve relevant logs and diagnostic evidence.
5. Restore dependency availability.
6. Run the relevant reconciliation procedure.
7. Verify document and job state.
8. Validate retrieval behavior.
9. Resume normal processing.
10. Record the root cause and corrective action.

Recovery is incomplete until the system's authoritative state and externally visible behavior have been validated.

## 17. Open questions

| ID | Question | Priority |
|---|---|---|
| FR-001 | What RPO and RTO targets apply to the first production deployment? | High |
| FR-002 | How long should orphan objects be retained before cleanup? | High |
| FR-003 | What is the policy for permanently failed jobs? | High |
| FR-004 | Should operators be able to retry failed jobs through an administrative API? | Medium |
| FR-005 | How frequently should object and vector reconciliation run? | Medium |
| FR-006 | How will Qdrant rebuild progress be tracked? | Medium |
| FR-007 | What consistency checks are required before publishing a processing version? | High |
| FR-008 | What connector behavior is permitted during prolonged management-plane outages? | High |
| FR-009 | What is the document deletion and recovery policy? | High |
| FR-010 | Which failure-injection tests must pass before release? | High |

---

## 18. Completion criteria

This document is ready for implementation refinement when:

- Failure categories are explicit.
- Data ownership and durability assumptions are defined.
- Upload recovery is idempotent.
- Job execution is at-least-once and side effects are controlled.
- Worker leases and fencing are implemented.
- Vector publication prevents incomplete versions from becoming visible.
- Reconciliation processes are defined.
- Tenant isolation survives retries and recovery.
- Disaster recovery procedures are documented.
- RPO and RTO are explicitly chosen.
- Critical failure scenarios are tested automatically.