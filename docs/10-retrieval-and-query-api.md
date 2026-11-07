# Retrieval and Query API Design

**Document:** `03-design/retrieval-and-query-api.md`  
**Version:** 0.1  
**Status:** Proposed  
**Last Updated:** November 5, 2026

---

## 1. Purpose

This document defines the retrieval interface through which applications and authorized users access ingested documents and their processed representations.

The retrieval layer provides:

- Document listing and metadata retrieval.
- Document version information.
- Vector similarity search.
- Metadata filtering.
- Tenant-scoped retrieval.
- Processing-version visibility.
- Pagination.
- Retrieval result metadata.
- Consistent document lifecycle behavior.

The objective is to expose a stable retrieval API without requiring consumers to understand PostgreSQL, MinIO/S3, or Qdrant implementation details.

## 2. Design Principles

### 2.1 Authorization before retrieval

Every request must be authenticated and authorized before accessing document metadata or vectors.

Tenant identity must come from authenticated request context, not an untrusted request parameter.

### 2.2 PostgreSQL is authoritative

PostgreSQL owns:

- Tenant ownership.
- Document identity.
- Document lifecycle.
- Document versions.
- Active processing versions.
- Retrieval eligibility.

Qdrant provides vector similarity search.

The retrieval layer combines these responsibilities without treating Qdrant as the authoritative application database.

### 2.3 Only published content is searchable

Vectors belonging to incomplete, failed, superseded, or abandoned processing versions must not be returned as normal retrieval results.

### 2.4 Stable API contracts

Consumers should interact with logical document identities and retrieval results rather than internal storage keys or worker implementation details.

### 2.5 Bounded queries

Retrieval requests must have explicit limits on:

- Result count.
- Query length.
- Metadata filters.
- Search execution time.
- Concurrent requests.
- Returned content size.

### 2.6 Retrieval is not generation

V1 provides document retrieval and search.

It does not attempt to become a complete RAG orchestration framework or LLM inference platform.

Generation, reranking, and advanced retrieval workflows can be introduced later.

## 3. Retrieval Architecture

### 3.1 Components

| Component | Responsibility |
|---|---|
| API Gateway | Receives retrieval requests |
| Authentication Middleware | Authenticates the caller |
| Authorization Layer | Resolves tenant and resource permissions |
| Document Service | Retrieves document metadata |
| Version Resolver | Resolves active processing versions |
| Query Processor | Validates and normalizes search requests |
| Embedding Client | Generates query embeddings |
| Vector Search Client | Executes Qdrant queries |
| Result Hydrator | Resolves and enriches search results |
| Response Builder | Produces the API response |

These are logical components. They may initially run within one Go retrieval service.

### 3.2 Architecture diagram

```mermaid
flowchart TD
    A[Client Application]
    B[Retrieval API]
    C[Authentication]
    D[Authorization]
    E[Query Processor]
    F[Document Service]
    G[Version Resolver]
    H[Embedding Client]
    I[Qdrant]
    J[Result Hydrator]
    PG[(PostgreSQL)]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F <--> PG
    E --> G
    G <--> PG
    E --> H
    H --> I
    G --> I
    I --> J
    J --> PG
    J --> B
    B --> A
```

### 3.3 Request flow

A vector search request follows this sequence:

1. Authenticate the caller.
2. Resolve tenant identity and permissions.
3. Validate the query and filters.
4. Resolve eligible documents and their active processing versions.
5. Generate the query embedding.
6. Execute a tenant-scoped Qdrant query.
7. Restrict results to eligible processing versions.
8. Hydrate and validate result metadata.
9. Return ranked results.

The exact execution order may be optimized, but authorization and publication constraints must remain enforced.

## 4. API Design

The initial retrieval interface uses HTTP and JSON.

Base path:

```text
/api/v1
```

### 4.1 Document endpoints

| Method | Endpoint | Responsibility |
|---|---|---|
| GET | `/documents` | List documents |
| GET | `/documents/{document_id}` | Retrieve document metadata |
| GET | `/documents/{document_id}/versions` | List document versions |
| GET | `/documents/{document_id}/content` | Retrieve authorized original content |

The content endpoint is optional for V1 if direct document download is not part of the initial product scope.

If implemented, it must authorize access before retrieving the object or issuing a short-lived download URL.

### 4.2 Search endpoint

```http
POST /api/v1/search
Content-Type: application/json
```

Search uses POST because requests can contain structured filters and potentially large query metadata.

Example request:

```json
{
  "query": "How does the platform handle certificate rotation?",
  "limit": 10,
  "filters": {
    "document_ids": [],
    "source_ids": [],
    "page_from": null,
    "page_to": null
  }
}
```

The tenant ID is deliberately absent.

It is derived from authenticated identity and authorization context.

### 4.3 Example response

```json
{
  "query": "How does the platform handle certificate rotation?",
  "results": [
    {
      "document_id": "document-123",
      "document_version_id": "version-001",
      "processing_version_id": "processing-001",
      "chunk_id": "chunk-001",
      "score": 0.87,
      "content": "The connector renews its certificate before expiration...",
      "metadata": {
        "filename": "connector-security.pdf",
        "page_start": 4,
        "page_end": 5,
        "heading_path": [
          "Security",
          "Certificate Management"
        ]
      }
    }
  ],
  "has_more": false
}
```

The score is illustrative. Its interpretation depends on the configured Qdrant distance metric and query configuration.

The API should document whether higher or lower scores represent better matches.

## 5. Authentication and Authorization

### 5.1 Authentication

The retrieval API must authenticate its caller.

Possible V1 authentication mechanisms include:

- Tenant-scoped API keys.
- OAuth2 access tokens.
- Service-to-service mTLS.

The initial choice depends on the intended consumer model.

Connector mTLS identity and application retrieval identity should remain distinct unless a deliberate authorization policy connects them.

### 5.2 Tenant resolution

After authentication, the authorization layer resolves:

```text
authenticated_principal
        |
        v
tenant_id
        |
        v
authorized_resources
```

The server derives tenant scope from verified identity.

A client must not be able to change its tenant by modifying a JSON field or query parameter.

### 5.3 Resource authorization

Tenant membership alone may not be sufficient.

A principal may have access to only a subset of documents or sources.

The authorization layer should support:

- Tenant-level access.
- Source-level access.
- Document-level access where required.
- Administrative access.
- Read-only access.

V1 may begin with tenant-level retrieval permissions, but the API design should not make finer-grained authorization impossible.

### 5.4 Authorization enforcement

Authorization must be enforced before returning:

- Document metadata.
- Original document content.
- Search results.
- Source information.
- Processing details.

A Qdrant payload filter is not a substitute for authorization.

It is a query constraint that must be constructed from trusted server-side authorization context.

## 6. Active Processing-Version Resolution

This is one of the most important parts of the retrieval design.

A logical document may have several document versions, and each document version may have several processing versions.

Only the active published processing version should be visible through normal retrieval.

### 6.1 Example

```text
Document: document-123

Document version 1:
    processing-v1: SUPERSEDED
    processing-v2: PUBLISHED

Document version 2:
    processing-v1: BUILDING
```

The retrieval API must not expose vectors from:

- Superseded processing versions.
- Failed processing versions.
- Building processing versions.
- Unpublished processing versions.

### 6.2 Version resolution

PostgreSQL provides the authoritative active processing-version reference.

Conceptually:

```sql
SELECT
    d.id AS document_id,
    dv.id AS document_version_id,
    pv.id AS processing_version_id
FROM documents d
JOIN document_versions dv
    ON dv.id = d.active_document_version_id
JOIN processing_versions pv
    ON pv.document_version_id = dv.id
WHERE d.tenant_id = $1
  AND d.status = 'ACTIVE'
  AND pv.status = 'PUBLISHED';
```

This is conceptual SQL. The final schema must enforce tenant-consistent foreign keys and define exactly how document publication updates active-version pointers.

### 6.3 Search eligibility

The retrieval layer must construct an eligible set of processing versions.

Qdrant queries must be restricted to that set.

There are two reasonable initial strategies:

**Strategy A: Explicit processing-version filters**

Resolve eligible processing-version IDs from PostgreSQL and include them in the Qdrant filter.

Advantages:

- Straightforward correctness model.
- Supports per-document publication.
- Keeps PostgreSQL authoritative.

Trade-offs:

- Large eligible-ID lists can become expensive.
- Large tenants may require additional query planning.

**Strategy B: Shared active-version metadata**

Maintain an active-version marker in Qdrant payloads.

Advantages:

- Potentially simpler vector filtering.

Trade-offs:

- PostgreSQL and Qdrant can become temporarily inconsistent.
- Publication now requires coordinated payload updates.
- A failed update can expose stale or incomplete data.

**V1 recommendation:** Use Strategy A initially. Avoid making Qdrant an independent authority for publication state.

For large eligible sets, optimize the query strategy rather than weakening the consistency guarantee.

## 7. Vector Search

### 7.1 Search workflow

A semantic search request performs:

1. Query validation.
2. Tenant and resource authorization.
3. Query embedding generation.
4. Qdrant similarity search.
5. Eligibility filtering.
6. Result hydration.
7. Response construction.

### 7.2 Query embedding

The query embedding must be compatible with the target collection.

The system must ensure:

- Correct embedding model.
- Correct model revision.
- Correct vector dimension.
- Compatible preprocessing.
- Compatible distance metric.

Do not silently search a collection using an incompatible query embedding.

### 7.3 Search parameters

Initial parameters:

| Parameter | Proposed default |
|---|---|
| Result limit | 10 |
| Maximum result limit | 100 |
| Query length | Bounded |
| Search timeout | Explicit |
| Similarity threshold | Optional |
| Metadata filters | Allowlisted |
| Concurrent requests | Bounded |

These values are starting points and should be adjusted through load testing.

### 7.4 Similarity thresholds

A similarity threshold may be used to exclude weak matches.

However, thresholds must be evaluated against the actual embedding model and distance metric.

A score of 0.8 is not universally meaningful across embedding models.

The API should not promise a particular semantic relevance level based only on a numeric similarity score.

### 7.5 Result ordering

Results should be ordered by the selected similarity metric.

If additional tie-breaking is needed, use stable identifiers or another documented deterministic ordering rule.

## 8. Metadata Filtering

Search requests may support filters such as:

- Document IDs.
- Source IDs.
- Page ranges.
- Document types.
- Processing-related metadata.
- Allowed document attributes.

Example:

```json
{
  "query": "network security architecture",
  "limit": 20,
  "filters": {
    "document_ids": [
      "document-123",
      "document-456"
    ],
    "source_ids": [
      "source-001"
    ],
    "page_from": 1,
    "page_to": 20
  }
}
```

### 8.1 Filter validation

The API must:

- Validate filter types.
- Bound the number of filter values.
- Reject unknown or unsupported fields.
- Verify referenced document and source ownership.
- Construct Qdrant filters server-side.
- Prevent callers from overriding tenant scope.

Do not pass arbitrary client-provided Qdrant filter structures directly to the database.

### 8.2 Filter indexing

Frequently used Qdrant payload fields should have appropriate indexes.

Candidate fields:

- `tenant_id`.
- `document_id`.
- `document_version_id`.
- `processing_version_id`.
- `source_id`.

Index selection should be guided by actual query patterns and collection size.

## 9. Document Listing and Metadata Retrieval

Vector search is not a replacement for document metadata queries.

PostgreSQL should handle:

- Document listing.
- Document details.
- Version history.
- Source association.
- Processing status.
- Creation timestamps.
- File size.
- Content type.

### 9.1 Document listing

Example:

```http
GET /api/v1/documents?limit=50
```

Optional filters:

- Source.
- Lifecycle status.
- Filename search.
- Creation time.
- Processing status.

### 9.2 Document details

A document detail response may include:

```json
{
  "id": "document-123",
  "filename": "annual-report.pdf",
  "status": "ACTIVE",
  "size_bytes": 2048000,
  "content_type": "application/pdf",
  "active_document_version": {
    "id": "version-002",
    "version_number": 2
  },
  "processing": {
    "status": "PUBLISHED",
    "processing_version_id": "processing-002"
  }
}
```

Do not expose internal object storage keys or credentials.

### 9.3 Processing status

A document can be committed but not yet searchable.

The API must distinguish:

- Uploading.
- Committed.
- Processing.
- Processed.
- Processing failed.
- Deleting.
- Deleted.

A successful upload must not imply successful indexing.

## 10. Pagination

Document listings and search results may require pagination.

### 10.1 Document pagination

Use cursor-based pagination for large document collections.

A stable ordering key can combine:

- Creation timestamp.
- Document ID.

The cursor must encode the last observed ordering position.

### 10.2 Search pagination

Vector search pagination is more complicated.

Qdrant supports different query and scrolling capabilities, but similarity-ranked pagination must be designed carefully.

Deep offset pagination can become expensive and may produce unstable results when the collection changes.

V1 should support bounded result counts and avoid promising arbitrary deep pagination.

If multi-page similarity search becomes necessary, define a dedicated continuation strategy and its consistency semantics.

### 10.3 Pagination consistency

A document listing may change between requests.

Search results may also change as documents are published, deleted, or reprocessed.

The API must document whether continuation represents:

- A best-effort view of current data.
- A stable snapshot.
- A time-bounded search session.

V1 can provide best-effort pagination with bounded limits.

## 11. Result Hydration

Qdrant results may contain vector payload metadata, but PostgreSQL remains authoritative for document lifecycle and ownership.

The result hydrator should:

1. Receive candidate vector matches.
2. Extract document and processing-version references.
3. Verify eligibility against trusted application state.
4. Resolve document metadata.
5. Apply any remaining resource authorization.
6. Construct the response.

The platform should avoid performing one PostgreSQL query per returned vector.

Use bounded batch queries for result hydration.

If the platform cannot verify a result's eligibility, it should exclude that result rather than expose potentially unauthorized content.

## 12. Search Consistency

### 12.1 Publication changes

When a new processing version is published, subsequent searches should use the newly active version.

A search already in progress may observe the previous version depending on when eligibility was resolved.

V1 does not need globally instantaneous consistency across every in-flight query, but it must not deliberately mix unauthorized or unpublished versions.

### 12.2 Deletion

A deletion request must immediately make a document ineligible for new retrieval requests.

Physical vector deletion can happen asynchronously.

This means logical visibility and physical deletion are separate operations.

### 12.3 Qdrant outage

If Qdrant is unavailable:

- Vector search should fail with a controlled service error.
- Document metadata endpoints may continue operating.
- The platform must not return stale vectors as if they were fresh search results.
- Retry behavior must be bounded.

### 12.4 PostgreSQL outage

If PostgreSQL is unavailable, the platform cannot reliably establish current document authorization and publication state.

The safe default is to fail closed for retrieval operations requiring that state.

A previously cached authorization decision must not be treated as indefinitely valid.

## 13. API Error Model

Use consistent error responses.

Example:

```json
{
  "error": {
    "code": "INVALID_SEARCH_FILTER",
    "message": "The requested filter is invalid.",
    "request_id": "request-123"
  }
}
```

Suggested error codes:

| Code | Meaning |
|---|---|
| `UNAUTHENTICATED` | Authentication failed |
| `FORBIDDEN` | Caller lacks permission |
| `DOCUMENT_NOT_FOUND` | Document does not exist or is not visible |
| `INVALID_QUERY` | Search query is invalid |
| `INVALID_SEARCH_FILTER` | Filter validation failed |
| `INVALID_SEARCH_LIMIT` | Requested result limit is invalid |
| `PROCESSING_NOT_READY` | Document has no published processing version |
| `SEARCH_UNAVAILABLE` | Vector search dependency unavailable |
| `EMBEDDING_UNAVAILABLE` | Query embedding generation failed |
| `REQUEST_TIMEOUT` | Search exceeded its time budget |
| `INTERNAL_ERROR` | Unexpected internal failure |

Avoid returning internal stack traces, database details, object keys, or tenant-existence information to unauthorized callers.

## 14. Security Considerations

### 14.1 Tenant isolation

The authenticated tenant scope must be applied to every document and vector retrieval path.

### 14.2 Filter injection

Construct Qdrant filters from validated application-level fields.

Do not accept arbitrary filter expressions from clients.

### 14.3 Query abuse

Protect against:

- Extremely long queries.
- Excessive filter lists.
- High-frequency search requests.
- Expensive unbounded searches.
- Oversized responses.
- Concurrent query floods.

Apply request limits, timeouts, rate limits, and concurrency controls.

### 14.4 Information leakage

Search results can reveal sensitive information through:

- Document filenames.
- Extracted text.
- Page references.
- Similarity scores.
- Document existence.
- Processing metadata.

Only return fields permitted by the caller's authorization scope.

### 14.5 Data handling

Queries and returned document content may contain sensitive information.

Avoid logging full query text or retrieved document contents by default.

Define explicit policies for tracing, logging, and data retention.

## 15. Observability

### 15.1 Metrics

| Metric | Description |
|---|---|
| `retrieval_requests_total` | Total retrieval requests |
| `retrieval_errors_total` | Failed requests |
| `retrieval_latency_seconds` | End-to-end retrieval latency |
| `retrieval_embedding_latency_seconds` | Query embedding duration |
| `retrieval_qdrant_latency_seconds` | Vector search duration |
| `retrieval_hydration_latency_seconds` | Result hydration duration |
| `retrieval_results_returned` | Number of returned results |
| `retrieval_empty_results_total` | Searches without matches |
| `retrieval_authorization_failures_total` | Authorization failures |
| `retrieval_timeout_total` | Timed-out requests |

### 15.2 Operational signals

Monitor:

- Qdrant query latency.
- PostgreSQL metadata query latency.
- Embedding service utilization.
- Search concurrency.
- Query timeout rate.
- Empty-result rate.
- Result hydration failures.
- Search performance by collection.
- Cache hit rate if caching is introduced.

Avoid high-cardinality metric labels containing tenant IDs, document IDs, query text, or filenames.

Use structured logs and traces for individual investigations.

## 16. Testing Strategy

### 16.1 Authentication and authorization

- Valid tenant identity.
- Invalid credentials.
- Cross-tenant document access.
- Cross-tenant search attempts.
- Unauthorized source filters.
- Revoked principal.
- Expired access token.

### 16.2 Publication correctness

- Published processing version.
- Building processing version.
- Failed processing version.
- Superseded processing version.
- Document with no active processing version.
- Reprocessing during search.
- Document deletion during search.

### 16.3 Vector search

- Valid semantic query.
- Empty query.
- Oversized query.
- Invalid embedding dimension.
- Missing collection.
- Qdrant unavailable.
- Similarity threshold behavior.
- Metadata filtering.
- Empty result set.

### 16.4 Pagination

- Empty result set.
- Single-page result set.
- Multiple document pages.
- Duplicate cursor requests.
- Concurrent document updates.
- Deep search pagination attempts.

### 16.5 Failure injection

- PostgreSQL unavailable.
- Qdrant unavailable.
- Embedding model unavailable.
- Worker publishes a new processing version during retrieval.
- Vector exists without corresponding processing metadata.
- Processing version is no longer eligible.
- Partial result hydration failure.

### 16.6 Performance testing

Measure:

- Search requests per second.
- P50, P95, and P99 latency.
- Query embedding throughput.
- Qdrant query latency.
- Metadata hydration latency.
- Memory usage.
- Concurrent search capacity.
- Filter performance as collection size grows.

Test both small and large tenant datasets.

## 17. Initial Implementation Scope

V1 should implement:

1. Authenticated retrieval API.
2. Tenant-scoped authorization.
3. Document listing.
4. Document metadata retrieval.
5. Document version listing.
6. Query embedding generation.
7. Qdrant vector similarity search.
8. Processing-version eligibility filtering.
9. Basic metadata filters.
10. Bounded result limits.
11. Result hydration.
12. Structured error responses.
13. Search observability.
14. Controlled behavior during storage and database outages.

Deferred:

- Hybrid vector and keyword search.
- Advanced reranking.
- Multi-query retrieval.
- Query rewriting.
- LLM-generated answers.
- Conversation memory.
- Multimodal retrieval.
- Distributed search federation.
- Sophisticated search sessions.
- Personalized ranking.

## 18. Open Design Questions

| ID | Question |
|---|---|
| RA-001 | Will V1 expose retrieval to external applications or only internal consumers? |
| RA-002 | Which authentication mechanism should retrieval use? |
| RA-003 | Is tenant-level authorization sufficient for V1? |
| RA-004 | Should source-level and document-level permissions be implemented initially? |
| RA-005 | Which embedding model should query embedding use? |
| RA-006 | How should eligible processing versions be filtered efficiently at scale? |
| RA-007 | Should similarity thresholds be configurable per collection? |
| RA-008 | Should the API return full chunk content or references to content retrieval? |
| RA-009 | Which metadata filters are essential for V1? |
| RA-010 | What pagination guarantees should be provided? |
| RA-011 | Should document download be part of the retrieval API? |
| RA-012 | What are the expected search latency objectives? |
| RA-013 | Should query embeddings be cached? |
| RA-014 | What deletion visibility guarantees are required? |
| RA-015 | When should hybrid search or reranking be introduced? |

## 19. Design Decisions and Constraints

Proposed V1 decisions:

1. Retrieval uses HTTP and JSON.
2. Tenant identity comes from authenticated context.
3. PostgreSQL remains authoritative for authorization and publication state.
4. Qdrant performs vector similarity search.
5. Only published processing versions are eligible.
6. Qdrant filters are generated server-side.
7. Search results are hydrated using bounded database queries.
8. Metadata retrieval uses PostgreSQL.
9. Search requests have bounded limits and timeouts.
10. Deep similarity-search pagination is deferred.
11. Retrieval fails closed when authoritative authorization state cannot be verified.
12. Hybrid search and reranking are deferred.

These decisions establish the retrieval contract. Authentication, permission granularity, embedding compatibility, and search consistency guarantees must be finalized before implementation.

## 20. Next Document

**Next:** `04-operations/deployment-and-runtime-architecture.md`

This document will define how the platform is deployed and operated.

It will cover:

- Deployment topology.
- Service boundaries.
- Containerization.
- Network exposure.
- Configuration and secrets.
- PostgreSQL, MinIO, and Qdrant operations.
- Python worker deployment.
- Resource allocation.
- Health checks.
- Graceful shutdown.
- Scaling.
- Backup and recovery.
- Operational failure scenarios.

The objective is to turn the logical architecture into a deployable system with explicit operational assumptions.