# Document Processing Pipeline Design

**Document:** `03-design/document-processing-pipeline.md`  
**Version:** 0.1  
**Status:** Proposed  
**Last Updated:** November 5, 2026

---

## 1. Purpose

This document defines the architecture and execution model of the document-processing pipeline.

The pipeline transforms raw documents stored in object storage into structured, searchable representations stored in Qdrant.

It is executed by Python processing workers coordinated through the PostgreSQL-backed job system.

The pipeline consists of:

1. Raw document retrieval.
2. Input validation.
3. Document extraction.
4. Structural normalization.
5. Document chunking.
6. Embedding generation.
7. Vector indexing.
8. Processing validation.
9. Publication.
10. Cleanup of obsolete or abandoned processing artifacts.

The objective is to produce reliable, reproducible document representations while keeping resource-intensive processing isolated from the Go control and ingestion services.

## 2. Design Principles

### 2.1 Deterministic processing

The same document, processing configuration, extraction implementation, and embedding model revision should produce an equivalent processing result.

Perfect byte-for-byte reproducibility may not be guaranteed by every underlying model or runtime. The platform must nevertheless record enough information to identify how a document was processed.

### 2.2 Stage isolation

Each processing stage should have a clearly defined input and output.

A failure in embedding generation should not require repeating successful extraction unnecessarily, provided intermediate artifacts have been persisted and remain compatible.

### 2.3 At-least-once execution

Jobs may execute more than once because workers can crash, leases can expire, and retries can occur.

Pipeline operations must therefore be idempotent or isolated behind processing-version-specific identifiers.

### 2.4 Bounded resource consumption

Documents are untrusted inputs.

The pipeline must impose limits on:

- File size.
- Processing duration.
- Memory consumption.
- CPU consumption.
- Temporary storage.
- Page count.
- Extracted content size.
- Chunk count.
- Embedding batch size.
- Concurrent processing jobs.

### 2.5 Explicit processing versions

A document's extracted representation and embeddings depend on more than its original content.

Changes to extraction software, chunking logic, embedding models, or configuration can produce different results.

These changes must be represented through processing versions.

### 2.6 No partial publication

A processing attempt must not expose an incomplete set of vectors as the active searchable representation.

New vectors are staged independently and become visible only after successful validation and publication.

## 3. Pipeline Architecture

### 3.1 High-level flow

```mermaid
flowchart TD
    A[PostgreSQL Job Queue] --> B[Python Worker]
    B --> C[Download Raw Document]
    C --> D[Validate Input]
    D --> E[Docling Extraction]
    E --> F[Normalize Document Structure]
    F --> G[Structure-Aware Chunking]
    G --> H[FastEmbed]
    H --> I[Qdrant Upsert]
    I --> J[Validate Indexed Results]
    J --> K[Publish Processing Version]
    K --> L[Mark Job Completed]

    D --> X[Failure Handling]
    E --> X
    F --> X
    G --> X
    H --> X
    I --> X
    J --> X
    K --> X
```

### 3.2 Components

| Component | Responsibility |
|---|---|
| Job Consumer | Claims processing jobs |
| Object Downloader | Retrieves raw documents |
| Input Validator | Checks document integrity and supported formats |
| Extraction Engine | Extracts text and layout using Docling |
| Structure Normalizer | Produces a stable internal document representation |
| Chunker | Splits structured content into retrieval units |
| Embedding Engine | Generates vectors using FastEmbed |
| Vector Indexer | Writes vectors and metadata to Qdrant |
| Processing Validator | Verifies expected indexing results |
| Publisher | Activates the completed processing version |
| Artifact Manager | Manages intermediate and temporary artifacts |

These are logical components. They do not need to be separate Python services or processes in V1.

## 4. Processing Inputs

A worker receives a processing job containing references to authoritative platform records.

The job should identify:

- Tenant.
- Logical document.
- Immutable document version.
- Processing version.
- Object storage location.
- Expected content checksum.
- Processing configuration reference.

The worker should not trust arbitrary object storage paths supplied by an external client.

The platform should resolve the document version to its authorized storage object.

### 4.1 Document version versus processing version

These concepts must remain separate.

**Document version** identifies a particular version of the source document.

**Processing version** identifies a particular interpretation of that document.

For example:

```text
Document: employee-handbook.pdf

Document version:
  doc-v1

Processing versions:
  proc-v1: Docling 2.x + chunker 1 + embedding model A
  proc-v2: Docling 2.x + chunker 2 + embedding model A
  proc-v3: Docling 2.x + chunker 2 + embedding model B
```

A document can be reprocessed without being uploaded again.

A processing version should record at least:

- Extraction implementation and version.
- Extraction configuration.
- Normalization version.
- Chunker implementation and version.
- Chunking configuration.
- Embedding model identifier.
- Embedding model revision.
- Embedding dimensions.
- Relevant preprocessing configuration.

Changes to any retrieval-critical component should produce a new processing version.

## 5. Stage 1: Raw Document Retrieval

The worker downloads the raw document from MinIO/S3.

### 5.1 Requirements

- Retrieve objects using an authorized document-version reference.
- Verify expected object size.
- Verify the document checksum.
- Use bounded temporary storage.
- Avoid loading arbitrarily large documents entirely into memory.
- Clean up temporary files after processing.
- Handle object storage timeouts and interruptions.

The raw document is immutable once its document version is committed.

If the retrieved content does not match the expected checksum, processing must stop.

### 5.2 Temporary storage

Processing workers require temporary storage for:

- Downloaded source documents.
- Docling intermediate representations.
- Extracted assets.
- Chunking artifacts.
- Temporary processing files.

Temporary storage must have explicit quotas.

A worker should not be allowed to fill the host filesystem through repeated or oversized document processing.

### 5.3 Failure handling

| Failure | Behavior |
|---|---|
| Object not found | Permanent failure or reconciliation |
| Object storage timeout | Retry |
| Checksum mismatch | Fail and investigate integrity |
| Insufficient disk space | Retry only after resource recovery |
| Permission denied | Fail and investigate authorization |
| Interrupted download | Retry from the beginning initially |

Resumable object downloads can be considered later if large documents justify the additional complexity.

## 6. Stage 2: Input Validation

Documents are untrusted input.

The pipeline must validate documents before passing them to extraction libraries.

### 6.1 Validation checks

- Maximum document size.
- Supported file format.
- File signature or magic bytes.
- Expected content type.
- Basic structural validity.
- Page count where available.
- Archive expansion limits where applicable.
- Encryption or password protection.
- Corrupted or malformed content.

Do not rely exclusively on filename extensions or client-provided MIME types.

### 6.2 Resource exhaustion

Document parsers may consume disproportionate CPU or memory.

Examples include:

- Extremely large PDFs.
- PDFs with excessive embedded images.
- Malformed document structures.
- Large compressed archives.
- Documents containing thousands of pages.
- Pathological layouts that cause expensive extraction.

Set limits before expensive extraction begins.

### 6.3 Unsupported documents

Unsupported formats should produce a clear processing error.

The system must not repeatedly retry a document that the configured pipeline cannot process.

Possible outcomes:

```text
SUPPORTED
UNSUPPORTED_FORMAT
INVALID_DOCUMENT
ENCRYPTED_DOCUMENT
RESOURCE_LIMIT_EXCEEDED
```

## 7. Stage 3: Document Extraction

Docling is the initial extraction engine.

Its responsibility is to transform source documents into structured representations that preserve more information than plain text extraction.

### 7.1 Why structured extraction?

A document is not simply a sequence of characters.

It may contain:

- Headings.
- Paragraphs.
- Tables.
- Lists.
- Page boundaries.
- Images.
- Captions.
- Reading order.
- Document hierarchy.

Flattening everything into plain text can destroy important relationships.

For example, a table containing product names and prices may become ambiguous if its rows and columns are flattened incorrectly.

### 7.2 Extraction output

The extraction stage should produce a structured intermediate representation.

Conceptually:

```json
{
  "document_id": "doc-123",
  "document_version_id": "docv-001",
  "pages": [
    {
      "page_number": 1,
      "blocks": [
        {
          "type": "heading",
          "text": "Introduction",
          "level": 1
        },
        {
          "type": "paragraph",
          "text": "This document describes..."
        },
        {
          "type": "table",
          "rows": [
            ["Product", "Price"],
            ["A", "100"],
            ["B", "200"]
          ]
        }
      ]
    }
  ]
}
```

This is an illustrative internal representation, not a requirement to use this exact JSON schema.

The implementation should preserve relevant structural metadata from Docling rather than discard it prematurely.

### 7.3 Extraction metadata

Record:

- Extraction engine.
- Engine version.
- Processing timestamp.
- Source document version.
- Extraction configuration.
- Extraction status.
- Warnings.
- Page count.
- Extracted block count.

### 7.4 Extraction failure

Extraction can fail because of malformed input, resource limits, unsupported features, or implementation errors.

The worker should classify failures rather than treating all exceptions as retryable.

For example:

| Failure | Classification |
|---|---|
| Unsupported format | Permanent |
| Corrupted document | Permanent |
| Parser process crash | Potentially retryable |
| Temporary storage failure | Retryable |
| Memory limit exceeded | Usually requires investigation or different resource policy |
| Object storage unavailable | Retryable |

## 8. Stage 4: Structural Normalization

The normalization stage converts extraction output into the platform's internal document representation.

This creates a boundary between Docling-specific output and downstream chunking logic.

### 8.1 Responsibilities

- Normalize headings.
- Preserve paragraph boundaries.
- Preserve table structure.
- Preserve page numbers.
- Preserve reading order.
- Associate captions with relevant content where possible.
- Preserve source references.
- Remove unusable extraction artifacts.
- Normalize whitespace without destroying meaningful structure.

### 8.2 Why this boundary matters

The platform should not make every downstream component depend directly on Docling's internal data structures.

A stable internal representation allows the extraction engine to evolve independently.

It also makes unit testing and alternative extraction engines easier.

### 8.3 Normalized block model

A conceptual block may contain:

| Field | Description |
|---|---|
| block_id | Unique block identifier |
| block_type | Heading, paragraph, table, list, caption, etc. |
| text | Textual content |
| page_number | Source page |
| heading_path | Relevant heading hierarchy |
| reading_order | Position in document |
| source_reference | Reference to original source location |
| attributes | Type-specific structured metadata |

The normalizer must not silently convert complex content into unstructured text if doing so loses retrieval-relevant information.

## 9. Stage 5: Structure-Aware Chunking

The chunker converts the normalized document into retrieval units.

Chunking is a critical part of retrieval quality.

Poor chunking can make an otherwise successful extraction and embedding pipeline produce poor search results.

### 9.1 Chunking objectives

A chunk should:

- Contain a coherent semantic unit.
- Preserve relevant document context.
- Avoid splitting important structures unnecessarily.
- Stay within the embedding model's input limits.
- Retain source location metadata.
- Support deterministic identification.

### 9.2 Initial chunking strategy

V1 should use structure-aware recursive chunking.

Proposed order:

1. Respect document section boundaries.
2. Preserve heading context.
3. Group related paragraphs.
4. Keep lists together where practical.
5. Handle tables separately or as structured textual representations.
6. Split oversized sections into smaller chunks.
7. Apply limited overlap where useful.

Avoid splitting a table arbitrarily across chunks without retaining its column context.

### 9.3 Chunk metadata

Each chunk should include:

| Field | Purpose |
|---|---|
| chunk_id | Deterministic chunk identifier |
| tenant_id | Tenant isolation metadata |
| document_id | Logical document |
| document_version_id | Source version |
| processing_version_id | Processing configuration identity |
| chunk_index | Position in processing output |
| page_start | First source page |
| page_end | Last source page |
| heading_path | Document hierarchy |
| content | Text supplied to embedding |
| content_hash | Integrity and change detection |

Additional metadata may include block references and content type.

### 9.4 Chunk size

The initial chunk size must be selected through experiments rather than assumed to be universally optimal.

A reasonable starting experiment:

- Target: 500 tokens.
- Maximum: 800 tokens.
- Overlap: 50–100 tokens.

These are experimental starting values, not fixed architectural requirements.

The final values depend on the embedding model, document types, retrieval workload, and evaluation results.

### 9.5 Chunk identity

Do not use only `document_id + chunk_index` as the vector identity.

Chunk ordering can change when extraction or chunking logic changes.

Use deterministic IDs scoped to a processing version.

For example:

```text
chunk_id = UUIDv5(
    processing_version_id,
    normalized_chunk_identity
)
```

The implementation must ensure uniqueness within the processing version.

### 9.6 Chunking validation

Measure:

- Total chunks per document.
- Average chunk token count.
- Maximum chunk token count.
- Empty chunk count.
- Oversized chunk count.
- Chunks per page.
- Table preservation.
- Heading-context preservation.

The chunker should reject or explicitly handle empty and invalid chunks.

## 10. Stage 6: Embedding Generation

FastEmbed is the initial embedding implementation.

Its responsibility is to convert chunk text into fixed-dimensional vector representations.

### 10.1 Embedding inputs

Each embedding request should contain:

- Chunk content.
- Embedding model identifier.
- Model revision.
- Preprocessing configuration.

The model must have a known vector dimension.

Qdrant collection configuration must be compatible with the selected model.

### 10.2 Embedding metadata

The processing version must record:

- Model name.
- Model revision or immutable artifact identifier.
- Vector dimension.
- Normalization behavior.
- Distance metric.
- Relevant inference configuration.

A model name alone may be insufficient if the underlying model artifact can change.

### 10.3 Batching

Embedding generation should operate on bounded batches.

Batching improves throughput by reducing per-request overhead and allowing efficient model execution.

However, excessively large batches increase memory consumption and latency.

The worker should expose configurable limits for:

- Batch size.
- Maximum input tokens per batch.
- Concurrent embedding batches.
- Model execution concurrency.

### 10.4 Model resource management

Embedding models may consume significant memory.

The worker architecture should consider whether to:

- Load a model once per worker process.
- Reuse the loaded model across jobs.
- Limit the number of concurrent model executions.
- Separate extraction and embedding resource pools in future versions.

For V1, keeping the model loaded in a long-running worker process is a reasonable starting point.

Avoid loading the model for every individual job.

### 10.5 Embedding failure

| Failure | Behavior |
|---|---|
| Invalid input | Permanent failure |
| Model unavailable | Retry |
| Model artifact download failure | Retry |
| Out-of-memory | Stop or reduce concurrency |
| Batch inference failure | Retry bounded batch or isolate invalid input |
| Dimension mismatch | Fail processing version |

The worker must not write vectors generated by incompatible model dimensions into the target collection.

## 11. Stage 7: Qdrant Indexing

Qdrant stores vector representations and associated retrieval metadata.

The PostgreSQL database remains authoritative for document ownership, document versions, job state, and active processing versions.

### 11.1 Vector payload

A vector record should contain:

```json
{
  "id": "deterministic-vector-id",
  "vector": [0.12, 0.34, 0.56],
  "payload": {
    "tenant_id": "tenant-001",
    "document_id": "doc-123",
    "document_version_id": "docv-001",
    "processing_version_id": "proc-001",
    "chunk_index": 0,
    "page_start": 1,
    "page_end": 1,
    "heading_path": ["Introduction"]
  }
}
```

The vector values shown are illustrative.

The implementation must use the actual embedding dimension.

### 11.2 Collection strategy

V1 should begin with a clearly defined collection strategy.

A practical initial option is one collection per embedding model configuration, with processing-version and tenant metadata stored in payloads.

This avoids creating a separate collection for every document or processing version.

However, changing embedding dimensions or distance metrics may require a separate collection.

Collection design must account for:

- Embedding dimension.
- Distance metric.
- Tenant isolation.
- Filtering requirements.
- Expected collection size.
- Reindexing strategy.

### 11.3 Idempotent upserts

The vector ID must be deterministic for a given processing version and chunk.

Repeated upserts of the same vector should replace the same logical record rather than create duplicates.

This is necessary because a worker may repeat indexing after a timeout even when Qdrant accepted the previous request.

### 11.4 Payload indexing

Create indexes for fields that will be used frequently in retrieval filters.

Likely candidates:

- `tenant_id`.
- `document_id`.
- `document_version_id`.
- `processing_version_id`.

Avoid creating unnecessary indexes without considering their storage and write costs.

### 11.5 Retrieval visibility

Vectors should be staged under their processing version.

Retrieval must only expose the active processing version associated with the document.

The PostgreSQL active-version pointer is authoritative.

The application should not assume that every vector present in Qdrant is eligible for retrieval.

Tenant authorization must be enforced by the application and not depend exclusively on a client-supplied Qdrant filter.

## 12. Stage 8: Processing Validation

After indexing, the worker validates that the expected output exists.

Validation should check:

- Expected chunk count.
- Successful embedding generation.
- Expected vector dimensions.
- Successful Qdrant upserts.
- Processing-version consistency.
- Required metadata presence.
- No unexpected empty output.
- No duplicate deterministic vector IDs.

For larger documents, verification should use bounded batches rather than loading the entire indexed dataset into memory.

A successful API response from Qdrant does not by itself prove that the complete processing version is correct.

## 13. Stage 9: Publication

Publication makes a completed processing version eligible for retrieval.

This stage coordinates PostgreSQL state with vectors already staged in Qdrant.

### 13.1 Publication workflow

1. The worker completes extraction, chunking, and embedding.
2. The worker upserts all expected vectors.
3. The worker verifies the indexed result.
4. The worker begins a PostgreSQL transaction.
5. The platform verifies current job ownership and claim generation.
6. The platform verifies that the document version is still eligible for publication.
7. The active processing-version pointer is updated.
8. The processing version is marked published.
9. The job is marked completed.
10. The transaction commits.

The publication operation must be conditional on the current claim generation and valid job ownership.

### 13.2 Existing active version

Suppose a document already has an active processing version:

```text
document-123
    |
    +-- processing-v1 (PUBLISHED)
```

A reprocessing job creates:

```text
document-123
    |
    +-- processing-v1 (PUBLISHED)
    |
    +-- processing-v2 (BUILDING)
```

Until the new processing version passes validation and publication:

- Processing v1 remains active.
- Processing v2 remains invisible to normal retrieval.
- Failure in v2 does not invalidate v1.

After successful publication:

```text
document-123
    |
    +-- processing-v1 (SUPERSEDED)
    |
    +-- processing-v2 (PUBLISHED)
```

### 13.3 Consistency boundary

PostgreSQL and Qdrant do not share a transaction.

Therefore, the platform cannot atomically commit both vector writes and the active-version pointer.

The design handles this by staging vectors before publication.

If a worker crashes after writing vectors but before publication:

- The vectors remain associated with an unpublished processing version.
- Retrieval does not expose them.
- Recovery can resume or clean up the processing version.

If publication succeeds but the worker loses its response:

- The worker may retry.
- The publication operation must be idempotent.
- The job's completed state must be checked before repeating side effects.

### 13.4 Stale worker protection

Claim-generation fencing protects PostgreSQL state, not Qdrant writes directly.

A stale worker may still issue Qdrant requests after losing its lease.

The platform must therefore use:

- Processing-version isolation.
- Deterministic vector identifiers.
- Conditional PostgreSQL publication.
- Processing-version eligibility checks.
- Cleanup of abandoned processing versions.

A stale worker must never be able to publish a processing version merely because it successfully wrote vectors.

## 14. Intermediate Artifacts

The pipeline may benefit from persisting intermediate representations.

Examples:

- Extracted document structure.
- Normalized document representation.
- Chunk manifest.
- Processing metadata.

Persisting these artifacts allows certain stages to be repeated without rerunning the entire pipeline.

### 14.1 Artifact storage

Intermediate artifacts may be stored in MinIO/S3.

Their object keys should include:

- Tenant.
- Document version.
- Processing version.
- Artifact type.

Example:

```text
tenant-001/
  document-123/
    document-version-001/
      processing-version-002/
        extracted.json
        normalized.json
        chunks.json
```

Object keys must be generated by the platform rather than accepted directly from untrusted clients.

### 14.2 Artifact policy

Not every intermediate representation needs permanent retention.

Define:

- Which artifacts are required for recovery.
- Which artifacts are useful for debugging.
- Which artifacts can be regenerated.
- How long artifacts are retained.
- How abandoned processing artifacts are removed.

V1 can begin with temporary local artifacts and add persistent intermediate storage when reprocessing cost or debugging needs justify it.

Do not persist every intermediate representation without a retention and storage-cost policy.

## 15. Resource Isolation and Backpressure

Document processing is resource-intensive and must be bounded.

### 15.1 Resource limits

The worker runtime should support:

- Maximum concurrent jobs.
- CPU limits.
- Memory limits.
- Temporary storage limits.
- Maximum document size.
- Maximum page count.
- Processing timeouts.
- Embedding batch limits.
- Qdrant write concurrency.

### 15.2 Worker isolation

Workers should run with:

- Non-root privileges.
- Restricted filesystem permissions.
- Restricted network access.
- Limited temporary storage.
- Explicit memory and CPU budgets.
- No unnecessary platform credentials.
- Controlled access to MinIO and Qdrant.

Parsing untrusted documents should not grant arbitrary access to the host environment.

For stronger isolation, extraction may eventually run in a separate process or sandbox with stricter resource limits.

### 15.3 Backpressure

The system must prevent ingestion from producing work faster than workers can process it indefinitely.

Useful control mechanisms include:

- Per-tenant pending-job limits.
- Maximum active jobs per worker.
- Global worker concurrency limits.
- Queue-age monitoring.
- Temporary ingestion throttling.
- Resource-aware worker scaling.

PostgreSQL queue depth alone is not sufficient to determine system health.

Queue age and processing throughput are also important.

## 16. Retry and Failure Model

Each pipeline stage should produce structured errors.

Examples:

```text
OBJECT_NOT_FOUND
CHECKSUM_MISMATCH
UNSUPPORTED_FORMAT
DOCUMENT_CORRUPTED
EXTRACTION_FAILED
RESOURCE_LIMIT_EXCEEDED
NORMALIZATION_FAILED
CHUNKING_FAILED
EMBEDDING_FAILED
VECTOR_UPSERT_FAILED
VECTOR_VALIDATION_FAILED
PUBLICATION_CONFLICT
```

### 16.1 Retry classification

| Failure | Retry policy |
|---|---|
| Temporary object storage outage | Retry |
| Temporary Qdrant outage | Retry |
| Temporary model loading failure | Retry |
| Invalid document | Permanent |
| Unsupported format | Permanent |
| Checksum mismatch | Permanent pending investigation |
| Resource exhaustion | Retry only after resource-policy evaluation |
| Publication conflict | Reconcile state |
| Worker process crash | Recover through job lease |

Retries should use exponential backoff with jitter.

The existing job-processing design owns the retry schedule, attempt count, and lease lifecycle.

The document-processing pipeline should report failure classification rather than implementing an independent retry system.

### 16.2 Stage-aware recovery

If intermediate artifacts have been persisted and validated, recovery may resume from the failed stage.

For example:

```text
Extraction: COMPLETED
Normalization: COMPLETED
Chunking: COMPLETED
Embedding: FAILED
Indexing: NOT_STARTED
Publication: NOT_STARTED
```

A retry can reuse compatible extraction and chunk artifacts.

Artifact compatibility must be checked against the current processing version.

## 17. Reprocessing

Reprocessing allows a document to be processed again without uploading its source content.

Possible triggers:

- New extraction engine version.
- New chunking algorithm.
- New embedding model.
- Changed processing configuration.
- Previous processing failure.
- Manual administrative request.

Reprocessing must create a new processing version.

It must not overwrite the currently published vectors in place.

### 17.1 Reprocessing workflow

```mermaid
flowchart TD
    A[Existing Published Version] --> B[Create New Processing Version]
    B --> C[Create Processing Job]
    C --> D[Run Pipeline]
    D --> E{Validation Successful?}
    E -->|No| F[Mark Failed]
    E -->|Yes| G[Publish New Version]
    G --> H[Mark Old Version Superseded]
    H --> I[Schedule Cleanup]
```

### 17.2 Cleanup

Superseded and abandoned vectors can be deleted asynchronously.

Cleanup must not delete vectors that are still referenced by an active processing version.

The cleanup operation should be idempotent and scoped to the exact processing version.

## 18. Observability

The pipeline must expose metrics that explain where time and resources are being spent.

### 18.1 Throughput metrics

| Metric | Description |
|---|---|
| `documents_processed_total` | Successfully processed documents |
| `documents_failed_total` | Failed documents |
| `document_pages_processed_total` | Total pages processed |
| `document_chunks_created_total` | Chunks generated |
| `embedding_vectors_generated_total` | Vectors generated |
| `vector_upserts_total` | Vector upsert operations |

### 18.2 Latency metrics

| Metric | Description |
|---|---|
| `document_download_seconds` | Raw object retrieval duration |
| `document_validation_seconds` | Validation duration |
| `document_extraction_seconds` | Docling extraction duration |
| `document_normalization_seconds` | Normalization duration |
| `document_chunking_seconds` | Chunking duration |
| `document_embedding_seconds` | Embedding duration |
| `document_indexing_seconds` | Qdrant indexing duration |
| `document_publication_seconds` | Publication duration |
| `document_processing_seconds` | Total pipeline duration |

### 18.3 Resource metrics

Measure:

- Worker CPU usage.
- Worker memory usage.
- Temporary storage usage.
- Model memory footprint.
- Embedding batch size.
- Concurrent processing jobs.
- Qdrant write latency.
- Object storage read throughput.

### 18.4 Operational metrics

Also monitor:

- Processing queue age.
- Retry count.
- Processing attempts.
- Expired leases.
- Abandoned processing versions.
- Unpublished vectors.
- Cleanup backlog.
- Per-tenant processing throughput.

Avoid unbounded metric labels such as document IDs, connector IDs, and arbitrary filenames.

Use structured logs and traces for individual document investigations.

## 19. Testing Strategy

### 19.1 Unit tests

- Input validation.
- Document normalization.
- Heading preservation.
- Table normalization.
- Chunk boundary logic.
- Chunk identity generation.
- Embedding dimension validation.
- Processing-version compatibility.
- Publication eligibility.

### 19.2 Integration tests

- MinIO download.
- Docling extraction.
- FastEmbed inference.
- Qdrant upsert.
- Vector metadata validation.
- Processing-version publication.
- Cleanup of superseded vectors.

### 19.3 Failure-injection tests

| Scenario | Expected behavior |
|---|---|
| Worker killed during download | Job becomes recoverable |
| Worker killed during extraction | Lease recovery and retry |
| Worker killed during embedding | No partial publication |
| Qdrant unavailable | Retry without corrupting active version |
| MinIO unavailable | Retry retrieval |
| PostgreSQL unavailable | No publication |
| Worker loses lease during indexing | Stale worker cannot publish |
| Duplicate job execution | Idempotent processing effects |
| Corrupted PDF | Permanent failure |
| Oversized PDF | Resource limits enforced |
| Worker runs out of disk | Controlled failure |
| Embedding model changes | New processing version |
| Chunker changes | New processing version |
| Publication response lost | Reconcile existing state |
| Cleanup runs twice | No incorrect deletion |

### 19.4 Performance tests

Measure:

- Pages processed per second.
- Extraction time per document.
- Chunks generated per second.
- Embeddings generated per second.
- Vector writes per second.
- Peak memory per worker.
- Temporary disk consumption.
- End-to-end processing latency.

Test with different document classes:

- Text-heavy PDFs.
- Image-heavy PDFs.
- Scanned documents.
- DOCX files.
- Large documents.
- Documents with tables.
- Documents with complex layouts.

Do not optimize solely around average throughput.

Measure tail latency and resource consumption as well.

## 20. Initial Implementation Scope

V1 should implement:

1. Raw document retrieval from MinIO/S3.
2. Input validation and resource limits.
3. Docling extraction.
4. Stable internal document normalization.
5. Structure-aware chunking.
6. FastEmbed integration.
7. Bounded embedding batches.
8. Qdrant upserts.
9. Processing-version metadata.
10. Deterministic vector IDs.
11. Processing validation.
12. Conditional publication.
13. Failure classification.
14. Structured logs and metrics.
15. Cleanup of abandoned processing artifacts.

Deferred:

- OCR-specific optimization.
- Image captioning.
- Multimodal embeddings.
- Semantic chunking using additional models.
- Advanced reranking.
- Hybrid keyword/vector retrieval.
- GPU scheduling.
- Distributed model inference.
- Automatic extraction-engine selection.
- Sophisticated processing DAGs.

These features should be introduced only when actual retrieval requirements justify them.

## 21. Open Design Questions

| ID | Question |
|---|---|
| DP-001 | Which document formats are supported in V1? |
| DP-002 | What maximum document size is acceptable? |
| DP-003 | What maximum page count should be supported? |
| DP-004 | Which Docling version and extraction configuration will be pinned? |
| DP-005 | What internal document representation should be adopted? |
| DP-006 | Which document structures must be preserved? |
| DP-007 | What chunking strategy performs best on the target documents? |
| DP-008 | What initial chunk size and overlap should be used? |
| DP-009 | Which FastEmbed model should be selected? |
| DP-010 | How should embedding model revisions be identified? |
| DP-011 | Should extracted and normalized artifacts be persisted? |
| DP-012 | What Qdrant collection strategy should V1 use? |
| DP-013 | What vector validation guarantees are required before publication? |
| DP-014 | What resource limits should individual workers enforce? |
| DP-015 | What retention policy applies to superseded vectors and intermediate artifacts? |
| DP-016 | Which processing stages should support independent recovery? |
| DP-017 | How should encrypted or password-protected documents be handled? |

## 22. Design Decisions and Constraints

Proposed V1 decisions:

1. Python workers execute document-processing jobs.
2. PostgreSQL remains the job coordination mechanism.
3. MinIO/S3 stores immutable raw document versions.
4. Docling performs initial extraction.
5. A stable internal representation separates extraction from chunking.
6. Chunking preserves document structure where practical.
7. FastEmbed generates initial embeddings.
8. Qdrant stores vectors and retrieval metadata.
9. Every processing attempt belongs to a processing version.
10. Vector identifiers are deterministic within a processing version.
11. New vectors remain staged until successful publication.
12. PostgreSQL remains authoritative for active processing versions.
13. Workers use bounded resources and concurrency.
14. Pipeline failures are classified and reported to the job system.
15. Reprocessing creates a new processing version.
16. Cleanup of obsolete vectors happens asynchronously.

These decisions establish the initial processing architecture. Model selection, chunking parameters, and resource limits must be validated experimentally.

## 23. Next Document

**Next:** `03-design/storage-and-data-model.md`

This document will consolidate the persistent data model across PostgreSQL, MinIO/S3, SQLite, and Qdrant.

It will define:

- Tenant and connector records.
- Document identity and versioning.
- Upload sessions.
- Processing jobs and leases.
- Processing versions.
- Active-version publication.
- Object storage organization.
- Qdrant collection and payload strategy.
- Data retention and deletion.
- Cross-storage consistency and reconciliation.

The objective is to establish clear ownership and consistency boundaries before implementation.