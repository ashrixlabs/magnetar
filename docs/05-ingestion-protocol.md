# Ingestion Protocol Design

**Document:** `03-design/ingestion-protocol.md`  
**Version:** 0.1  
**Status:** Proposed  
**Last Updated:** November 5, 2026

---

## 1. Purpose

This document defines the communication protocol between the Edge Connector and the Ingestion Plane.

The protocol is responsible for transferring document content from customer environments into the central platform while maintaining:

- Reliable transfer over unstable networks.
- Resumability after interrupted uploads.
- Integrity verification.
- Idempotent request handling.
- Tenant and connector authorization.
- Durable document-version creation.
- Reliable processing-job creation.
- Bounded resource consumption.

The initial protocol uses HTTP APIs and streaming request bodies.

The protocol is designed to work with S3-compatible object storage, including MinIO.

It does not require a message broker.

## 2. Design Principles

### 2.1 Transfer is not commitment

Receiving all bytes does not mean that a document has been successfully ingested.

A document is considered committed only after:

1. The complete object has been written to object storage.
2. The object has passed integrity verification.
3. The document version has been recorded in PostgreSQL.
4. The associated processing job has been created in the same PostgreSQL transaction.

The connector receives a successful completion response only after this process succeeds.

### 2.2 Server-authoritative state

The Ingestion Plane is authoritative for:

- Upload-session status.
- Received upload parts.
- Object-storage location.
- Committed document versions.
- Processing-job creation.

The connector maintains a local copy of relevant state but must reconcile ambiguous operations with the server.

### 2.3 Idempotent operations

Network failures can make request outcomes ambiguous.

For example, the server may commit an upload while the connector loses the response.

The connector must be able to retry requests without creating duplicate document versions.

### 2.4 Bounded streaming

The gateway must stream content rather than buffer entire documents in memory.

All upload operations must enforce explicit limits for:

- File size.
- Part size.
- Concurrent sessions.
- Concurrent uploads.
- Request duration.
- Tenant resource consumption.

### 2.5 Immutable committed versions

Once a document version has been committed, its underlying object must be treated as immutable.

A subsequent content change creates another document version rather than modifying an existing object.

## 3. Protocol Overview

The proposed protocol has five stages:

1. Create an upload session.
2. Inspect upload status.
3. Transfer content.
4. Complete the upload.
5. Reconcile and confirm the committed document version.

```mermaid
sequenceDiagram
    participant C as Edge Connector
    participant G as Ingestion Gateway
    participant P as PostgreSQL
    participant S as MinIO/S3

    C->>G: Create upload session
    G->>P: Create session
    P-->>G: Session created
    G-->>C: Session ID + upload parameters

    C->>G: Upload part
    G->>S: Stream part
    S-->>G: Part accepted
    G->>P: Record part metadata
    G-->>C: Part acknowledgement

    C->>G: Complete upload
    G->>S: Complete multipart object
    S-->>G: Object committed

    G->>P: Commit document version + job
    P-->>G: Transaction committed
    G-->>C: Document version confirmed
```

This sequence describes the logical protocol. The exact object-storage operations depend on whether the selected transfer implementation uses multipart upload or a server-managed streaming object.

## 4. Identifiers and Data Model

The protocol uses several distinct identifiers.

| Identifier | Responsibility |
|---|---|
| `tenant_id` | Identifies the customer tenant |
| `connector_id` | Identifies the registered connector |
| `source_id` | Identifies a configured filesystem source |
| `document_id` | Identifies the logical document |
| `document_version_id` | Identifies one immutable document version |
| `upload_session_id` | Identifies one transfer session |
| `idempotency_key` | Identifies a logically unique API operation |
| `processing_job_id` | Identifies the processing job |

These identifiers must not be interchangeable.

For example, a logical document can have multiple versions, and a document version can have multiple upload attempts if an earlier session expires.

The authenticated connector identity determines which tenant and sources it may access. Request-supplied tenant identifiers must never be trusted as authorization evidence.

## 5. API Conventions

### 5.1 Transport

The initial API uses HTTPS.

Recommended conventions:

- HTTP/1.1 or HTTP/2 support.
- TLS 1.3 where supported by the deployment.
- mTLS for connector authentication.
- JSON request and response bodies for control operations.
- Binary streaming bodies for document content.
- Explicit request timeouts and size limits.

HTTP/2 is useful for multiplexing control and upload requests, but the implementation must not assume that one connection can sustain unlimited concurrent streams.

### 5.2 API versioning

Initial base path:

```text
/api/v1
```

Breaking API changes require a new API version or an explicitly negotiated compatibility mechanism.

### 5.3 Common response format

Control-plane-style responses should use consistent JSON structures.

Example:

```json
{
  "error": {
    "code": "UPLOAD_SESSION_EXPIRED",
    "message": "The upload session has expired",
    "retryable": false
  }
}
```

Error messages should be useful to operators without exposing internal credentials, storage paths, stack traces, or sensitive information.

## 6. Upload Session Lifecycle

The upload session represents the server-side state of an incoming document transfer.

Proposed states:

```text
CREATED
   |
   v
UPLOADING
   |
   v
FINALIZING
   |
   v
COMMITTED

Alternative states:

EXPIRED
ABORTED
FAILED
```

### State definitions

| State | Meaning |
|---|---|
| CREATED | Session exists and is ready for transfer |
| UPLOADING | One or more parts are being transferred |
| FINALIZING | Server is validating and committing the object |
| COMMITTED | Document version and processing job are committed |
| EXPIRED | Session exceeded its allowed lifetime |
| ABORTED | Session was explicitly cancelled |
| FAILED | An unrecoverable session-level failure occurred |

A session must not transition from `COMMITTED` back to an active state.

Repeated completion requests for a committed session must return the original committed result.

A session that has expired must not accept additional parts.

## 7. API Endpoints

The following endpoints are proposed for V1.

### 7.1 Create upload session

```http
POST /api/v1/upload-sessions
Authorization: mTLS
Idempotency-Key: 8f90...
Content-Type: application/json
```

Request:

```json
{
  "source_id": "src_123",
  "document": {
    "path": "reports/annual-report.pdf",
    "filename": "annual-report.pdf",
    "size_bytes": 10485760,
    "content_type": "application/pdf",
    "sha256": "expected-content-hash"
  },
  "transfer": {
    "mode": "multipart",
    "preferred_part_size_bytes": 8388608
  }
}
```

The path is source-relative metadata. It must not be used as a server filesystem path or object-storage key.

The connector identity and source authorization determine the allowed tenant and source.

Response:

```json
{
  "upload_session_id": "upl_123",
  "status": "CREATED",
  "document_id": "doc_123",
  "expires_at": "2026-11-05T18:00:00Z",
  "transfer": {
    "mode": "multipart",
    "part_size_bytes": 8388608,
    "max_parts": 10000
  }
}
```

The server may choose a part size different from the connector's preferred value.

The server must validate:

- Connector registration and authorization.
- Source ownership.
- Document size.
- Supported content policies.
- Idempotency key.
- Tenant quotas.
- Maximum session count.
- Upload configuration.

#### Idempotency behavior

The same authenticated connector, idempotency key, and logically equivalent request must resolve to the same session.

Reusing the key with a different request payload must return an idempotency conflict.

Idempotency records must be retained long enough to cover realistic client retries and ambiguous network outcomes.

### 7.2 Get upload-session status

```http
GET /api/v1/upload-sessions/{upload_session_id}
```

Response:

```json
{
  "upload_session_id": "upl_123",
  "status": "UPLOADING",
  "document_id": "doc_123",
  "received_parts": [
    {
      "part_number": 1,
      "size_bytes": 8388608,
      "checksum_sha256": "part-hash"
    }
  ],
  "expected_size_bytes": 10485760,
  "expires_at": "2026-11-05T18:00:00Z"
}
```

This endpoint allows the connector to reconcile its local state with the server after:

- A network interruption.
- Connector restart.
- Lost upload acknowledgement.
- Ambiguous completion response.

The server must return only sessions owned by the authenticated connector and authorized tenant.

### 7.3 Upload a part

```http
PUT /api/v1/upload-sessions/{upload_session_id}/parts/{part_number}
Content-Type: application/octet-stream
Content-Length: 8388608
```

Optional checksum header:

```http
X-Content-SHA256: <part-sha256>
```

The request body contains the raw bytes of one part.

The gateway must:

1. Authenticate and authorize the request.
2. Validate session state and ownership.
3. Validate the part number and expected size.
4. Stream the request body to object storage.
5. Verify the part checksum.
6. Record the accepted part metadata.
7. Return an acknowledgement.

Response:

```json
{
  "upload_session_id": "upl_123",
  "part_number": 1,
  "size_bytes": 8388608,
  "checksum_sha256": "part-hash",
  "status": "ACCEPTED"
}
```

The part acknowledgement means that the part has been accepted according to the configured object-storage durability contract.

It does not mean that the complete document has been committed.

#### Duplicate part behavior

Uploading the same part number with the same content checksum should be idempotent.

Uploading an already accepted part number with different content must not silently overwrite the accepted part.

The server should return a conflict or require an explicit replacement operation while the session remains active.

The simplest V1 policy is to reject conflicting replacement attempts and require a new upload session.

### 7.4 Complete upload

```http
POST /api/v1/upload-sessions/{upload_session_id}/complete
Idempotency-Key: complete-upl-123
Content-Type: application/json
```

Request:

```json
{
  "parts": [
    {
      "part_number": 1,
      "checksum_sha256": "part-1-hash"
    },
    {
      "part_number": 2,
      "checksum_sha256": "part-2-hash"
    }
  ],
  "expected_size_bytes": 10485760,
  "expected_sha256": "full-document-hash"
}
```

The gateway must:

1. Verify session ownership and state.
2. Verify all required parts are present.
3. Validate part ordering and checksums.
4. Transition the session to `FINALIZING`.
5. Complete the object-storage upload.
6. Verify the resulting object size and integrity.
7. Commit the document version and processing job in PostgreSQL.
8. Mark the upload session as `COMMITTED` in the same PostgreSQL transaction.
9. Return the committed result.

Response:

```json
{
  "upload_session_id": "upl_123",
  "status": "COMMITTED",
  "document_id": "doc_123",
  "document_version_id": "ver_456",
  "processing_job_id": "job_789",
  "content_hash": "full-document-hash",
  "size_bytes": 10485760
}
```

A successful response is the connector's confirmation that ingestion has completed.

It does not mean document extraction, embedding, or indexing has completed.

### 7.5 Abort upload

```http
DELETE /api/v1/upload-sessions/{upload_session_id}
```

Aborting an active session prevents further uploads and schedules incomplete object-storage resources for cleanup.

A committed session cannot be aborted through this endpoint.

Aborting a session must not delete a previously committed document version.

### 7.6 Reconcile session

The status endpoint is sufficient for basic reconciliation in V1.

A dedicated reconciliation endpoint may be introduced later if status inspection becomes expensive or requires more complex recovery instructions.

## 8. Resumable Transfer Strategy

V1 proposes application-managed multipart uploads.

The Ingestion Plane manages the object-storage multipart session and exposes a stable upload-session abstraction to the connector.

The connector does not receive object-storage credentials or direct access to internal bucket paths.

### 8.1 Transfer workflow

1. Connector creates an upload session.
2. Server establishes or prepares the storage upload.
3. Connector divides the file into configured parts.
4. Connector uploads each part.
5. Server acknowledges accepted parts.
6. Connector persists acknowledged part state locally.
7. If interrupted, connector requests server-side status.
8. Connector uploads missing parts.
9. Connector requests completion.

### 8.2 Part sizing

Part size must balance:

- Network overhead.
- Memory usage.
- Retry cost.
- Object-storage multipart constraints.
- Expected document sizes.

An initial default of 8 MiB is a reasonable starting point, but the actual value must respect the selected object-storage implementation and its minimum and maximum part-size requirements.

Part size should be configurable within server-enforced limits.

### 8.3 File mutation during upload

The connector must associate the upload session with the content hash calculated before transfer.

If the source file changes during transfer, the connector must not mix bytes from two different file states.

The connector should:

1. Verify the source file still matches the expected state before each read or part.
2. Detect relevant metadata changes.
3. Stop the current upload when mutation is detected.
4. Mark the local operation as superseded or requiring reconciliation.
5. Start a new synchronization operation for the new content.

Metadata checks alone cannot guarantee snapshot consistency.

For stronger consistency, the connector should use a stable local snapshot where available, or an application-specific mechanism that guarantees the source file is not modified during transfer.

The server independently verifies the received content hash.

## 9. Content Integrity

The protocol uses SHA-256 for document and part integrity verification.

Two separate checks are required.

### 9.1 Part integrity

Each part is checked independently.

This detects corrupted or incomplete transfer of individual parts.

### 9.2 Full-document integrity

The complete assembled object must match the expected document hash.

The server must not rely solely on a client-provided checksum.

It must calculate or independently verify the final object checksum according to the selected storage implementation.

S3-compatible multipart ETags must not be treated as universal SHA-256 checksums.

An ETag may represent a multipart-specific value rather than the hash of the complete object.

The platform should store the verified SHA-256 digest as document-version metadata.

If the resulting object fails verification:

- The document version must not be committed.
- No processing job must be created.
- The session must enter a failure or recovery state.
- The object-storage resource must be cleaned up safely.

## 10. Durable Commit Semantics

This is the most important part of the protocol.

PostgreSQL and MinIO/S3 do not participate in one shared atomic transaction.

The platform must explicitly handle partial success.

### 10.1 Commit sequence

The proposed sequence is:

1. Receive all upload parts.
2. Complete the multipart object.
3. Verify object size and content hash.
4. Begin a PostgreSQL transaction.
5. Insert or finalize the document version.
6. Insert the processing job.
7. Mark the upload session `COMMITTED`.
8. Commit the PostgreSQL transaction.
9. Return success to the connector.

The document version, job, and committed session state must be updated atomically in PostgreSQL.

This prevents a committed document version from existing without its corresponding processing job.

### 10.2 Failure scenarios

| Failure point | Expected behavior |
|---|---|
| Before object completion | Session remains resumable or is aborted |
| During multipart completion | Reconcile storage state before retrying |
| After object completion, before PostgreSQL transaction | Object is temporarily orphaned; recovery must reconcile it |
| During PostgreSQL transaction | Transaction rolls back; object remains available for retry |
| After PostgreSQL commit, before HTTP response | Retry returns the original committed result |
| During response transmission | Connector queries session status |
| During cleanup | Cleanup retries without deleting committed objects |

### 10.3 Orphan-object recovery

A background recovery process must identify objects that were successfully written but never associated with a committed document version.

Recovery must not immediately delete every object that lacks a visible document record.

It must account for:

- Sessions currently finalizing.
- PostgreSQL transaction delays.
- Object-storage consistency behavior.
- Recently completed multipart uploads.
- Concurrent recovery operations.

Use an explicit retention/grace period before deleting suspected orphan objects.

### 10.4 Upload session recovery

The server must be able to distinguish:

- An active session.
- A session with a completed storage object awaiting metadata commit.
- A committed session.
- An expired session.
- An aborted session.

A crash after object completion must not force the connector to upload the entire file again if the object can be safely verified and finalized.

The recovery process should use stable internal object identities associated with the upload session.

## 11. PostgreSQL Data Model

The following is a conceptual starting point.

### 11.1 `upload_sessions`

| Column | Purpose |
|---|---|
| id | Upload session ID |
| tenant_id | Authorized tenant |
| connector_id | Uploading connector |
| source_id | Source configuration |
| document_id | Logical document |
| document_version_id | Committed version, when available |
| idempotency_key | Session creation key |
| expected_size_bytes | Declared document size |
| expected_sha256 | Expected document digest |
| object_key | Internal storage object key |
| storage_upload_id | Multipart upload identifier |
| status | Session state |
| expires_at | Session expiration |
| created_at | Creation timestamp |
| updated_at | Last update |

### 11.2 `upload_parts`

| Column | Purpose |
|---|---|
| upload_session_id | Parent session |
| part_number | Part sequence number |
| size_bytes | Accepted part size |
| checksum_sha256 | Verified part checksum |
| storage_part_id | Object-storage part identifier |
| accepted_at | Acceptance timestamp |

A uniqueness constraint should exist on:

```text
(upload_session_id, part_number)
```

### 11.3 `document_versions`

The document version stores:

- Document identity.
- Tenant ownership.
- Immutable object key.
- Verified content hash.
- Content size.
- Source metadata.
- Commit timestamp.

### 11.4 `processing_jobs`

The processing job is inserted in the same transaction that commits the document version.

It references the document version and the processing configuration or version used for that job.

The detailed job schema and state machine are defined in the job-processing design.

## 12. Security and Authorization

Every endpoint must enforce authorization independently.

mTLS authenticates the connector but does not automatically authorize every requested source or document.

The gateway must verify:

- Connector identity.
- Connector registration status.
- Tenant ownership.
- Source authorization.
- Upload-session ownership.
- Session state.
- Allowed file size.
- Tenant quotas.
- Request concurrency limits.

Additional requirements:

- Do not expose raw object-storage credentials.
- Do not trust client-provided object keys.
- Do not allow clients to select arbitrary tenant IDs.
- Prevent upload-session ID enumeration from exposing other tenants' state.
- Apply request-body limits before allocating large buffers.
- Protect against slow uploads and resource exhaustion.
- Validate content independently of filename and extension.
- Keep internal object-storage endpoints private.

The server must derive the tenant identity from authenticated authorization context, not merely from JSON fields.

## 13. Backpressure and Resource Limits

The gateway must prevent upload traffic from overwhelming PostgreSQL, MinIO/S3, or the host.

V1 should support:

- Maximum concurrent uploads per connector.
- Maximum concurrent uploads per tenant.
- Maximum part size.
- Maximum document size.
- Maximum active upload sessions.
- Maximum request duration.
- Idle connection timeout.
- Bounded request buffering.
- Storage write concurrency limits.

When capacity is exhausted, the gateway should reject or defer new work with an explicit retryable response.

The connector should respect server-provided retry guidance and apply backoff with jitter.

Backpressure must be visible through metrics rather than silently causing unbounded request queues.

## 14. Error Model

Proposed error codes:

| Code | Meaning | Retry behavior |
|---|---|---|
| `UNAUTHENTICATED` | Connector authentication failed | Requires credential correction |
| `FORBIDDEN` | Connector lacks authorization | Do not retry blindly |
| `UPLOAD_SESSION_NOT_FOUND` | Session does not exist | Reconcile or create a new session |
| `UPLOAD_SESSION_EXPIRED` | Session expired | Create a new session after reconciliation |
| `UPLOAD_SESSION_CONFLICT` | Invalid state transition | Query session status |
| `IDEMPOTENCY_CONFLICT` | Key reused with different request | Requires correction |
| `PART_CHECKSUM_MISMATCH` | Part integrity failed | Retry or restart part transfer |
| `DOCUMENT_CHECKSUM_MISMATCH` | Final integrity verification failed | Restart transfer |
| `DOCUMENT_TOO_LARGE` | Size limit exceeded | Permanent for current configuration |
| `RATE_LIMITED` | Capacity or quota limit reached | Retry after backoff |
| `STORAGE_UNAVAILABLE` | Object storage unavailable | Retry |
| `DATABASE_UNAVAILABLE` | PostgreSQL unavailable | Retry |
| `INTERNAL_ERROR` | Unexpected server failure | Reconcile before retrying |

HTTP status codes should be consistent with the error categories.

The connector must not interpret every 5xx response as proof that an operation failed. A server-side commit may have succeeded before the error became visible to the client.

## 15. Observability

The Ingestion Plane should expose metrics covering transfer, integrity, storage, and commit behavior.

Suggested metrics:

| Metric | Description |
|---|---|
| `ingestion_upload_sessions_created_total` | Created sessions |
| `ingestion_upload_sessions_committed_total` | Successfully committed sessions |
| `ingestion_upload_sessions_expired_total` | Expired sessions |
| `ingestion_upload_bytes_total` | Accepted upload bytes |
| `ingestion_upload_duration_seconds` | Transfer duration |
| `ingestion_upload_part_failures_total` | Failed part transfers |
| `ingestion_checksum_failures_total` | Integrity failures |
| `ingestion_commit_duration_seconds` | Finalization and commit duration |
| `ingestion_active_upload_sessions` | Active sessions |
| `ingestion_orphan_objects_total` | Suspected orphan objects |
| `ingestion_storage_errors_total` | Object-storage failures |
| `ingestion_commit_errors_total` | PostgreSQL commit failures |

Logs should include upload session IDs, connector IDs, tenant IDs, document version IDs when known, and structured error codes.

Avoid logging sensitive document contents or authentication material.

## 16. Testing Strategy

### 16.1 Protocol tests

- Create upload session.
- Retry session creation with the same idempotency key.
- Reject conflicting idempotency requests.
- Upload a part.
- Retry an identical part.
- Reject a conflicting part.
- Query session status.
- Complete a valid upload.
- Repeat completion after success.
- Abort an active session.
- Reject upload after expiration.

### 16.2 Integrity tests

- Correct part checksum.
- Incorrect part checksum.
- Correct full-document checksum.
- Incorrect full-document checksum.
- Missing part.
- Duplicate part number.
- Incorrect part ordering.
- Truncated request body.
- Incorrect declared document size.

### 16.3 Failure injection

| Scenario | Expected behavior |
|---|---|
| Gateway crashes during part upload | Session can be reconciled |
| Gateway crashes during multipart completion | Storage state is inspected before retry |
| MinIO becomes unavailable | Upload remains retryable |
| PostgreSQL becomes unavailable after object completion | Object is retained for finalization |
| PostgreSQL transaction rolls back | No committed document version or job exists |
| Gateway crashes after database commit | Repeated completion returns original result |
| Connector loses completion response | Status query resolves the outcome |
| Object checksum mismatch | Document is not committed |
| Session expires during transfer | Further parts are rejected |
| Tenant attempts another tenant's session | Authorization fails |
| Recovery process runs twice | Cleanup and finalization remain safe |

### 16.4 Performance tests

Measure:

- Sustained upload throughput.
- Throughput across different part sizes.
- Memory usage under concurrent uploads.
- CPU cost of checksum calculation.
- Object-storage write latency.
- PostgreSQL transaction latency.
- Gateway behavior under network interruption.
- Performance with many small documents.
- Performance with a few very large documents.
- Recovery time after service restarts.

## 17. Initial Implementation Scope

V1 should implement:

- HTTP control endpoints.
- mTLS connector authentication.
- Upload-session creation and status.
- Application-managed multipart transfer.
- Streaming part uploads.
- Part and document checksum verification.
- Idempotent session creation and completion.
- PostgreSQL-backed upload-session state.
- Immutable document object keys.
- Atomic document-version and processing-job creation.
- Recovery for completed objects awaiting database commit.
- Expiration and orphan cleanup.
- Bounded upload concurrency.
- Structured metrics and logs.

Deferred:

- Direct-to-object-storage uploads.
- Dynamic part sizing.
- Cross-region upload routing.
- Content deduplication.
- Compression.
- Delta synchronization.
- Peer-to-peer transfer.
- Advanced bandwidth scheduling.

## 18. Open Design Questions

| ID | Question |
|---|---|
| IP-001 | What exact HTTP protocol version and connection settings should V1 require? |
| IP-002 | What should the maximum document size be? |
| IP-003 | What should the default and maximum part sizes be? |
| IP-004 | Should V1 support only multipart uploads or also a single-stream upload path? |
| IP-005 | What object-storage durability guarantees must be assumed before acknowledging a part? |
| IP-006 | How long should upload sessions remain valid? |
| IP-007 | How long should idempotency records be retained? |
| IP-008 | How should ambiguous multipart-completion outcomes be reconciled? |
| IP-009 | What is the orphan-object retention period? |
| IP-010 | Should the platform accept a document without a client-provided SHA-256 hash? |
| IP-011 | How should document identity be resolved when source paths change? |
| IP-012 | What tenant-level upload quotas should V1 enforce? |
| IP-013 | Should a future version support direct-to-S3 transfer using short-lived credentials or signed URLs? |
| IP-014 | What is the exact server-side recovery policy for sessions stuck in `FINALIZING`? |

## 19. Design Decisions and Constraints

Proposed V1 decisions:

1. The connector communicates with the Ingestion Plane over HTTPS.
2. mTLS authenticates registered connectors.
3. The server derives tenant authorization from authenticated identity.
4. Upload sessions are server-managed.
5. The gateway controls object-storage access.
6. Uploads use bounded, streaming multipart transfer.
7. SHA-256 is used for content integrity verification.
8. Upload-session state is stored in PostgreSQL.
9. Committed document objects are immutable.
10. Document version creation and processing-job creation occur in one PostgreSQL transaction.
11. Repeated completion requests return the original committed result.
12. Object-storage and PostgreSQL failures are reconciled explicitly.
13. Suspected orphan objects are retained for a grace period before cleanup.
14. The connector receives confirmation only after durable document-version commitment.

These decisions define the proposed V1 contract. Exact limits and object-storage guarantees must be finalized against the selected MinIO/S3 implementation.

## 20. Next Document

**Next:** `03-design/job-processing.md`

The next document will define:

- PostgreSQL-backed job queue architecture.
- Job lifecycle and state transitions.
- `FOR UPDATE SKIP LOCKED` claiming.
- Worker leases and heartbeats.
- Claim-generation fencing.
- Retry and dead-letter policies.
- Go scheduler and recovery responsibilities.
- Python worker execution.
- Idempotent Qdrant indexing.
- Processing-version publication.
- Crash recovery and reconciliation.

A key requirement is that expired workers must not publish stale results after another worker has reclaimed the job.