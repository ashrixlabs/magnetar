# Ingestion lifecycle

This document describes how Magnetar turns a file observation into a
committed, versioned content record.

## 1. Discovery

The agent scans a configured source and discovers files within its collection boundary.

The current approach is scan-first with periodic reconciliation.
Filesystem notifications may later reduce detection latency, but
periodic scanning remains important for correctness because notifications can be missed during downtime or overload.

The agent must apply filesystem safety rules, including rejecting symlinks and avoiding paths that escape the configured source.

For each file, the agent records an observation with a logical relative
path, generation, size, and content digest as required by the protocol.

## 2. Upload initialization

The agent calls `OpenOrResumeUpload`.

The server authenticates the agent and verifies that the requested source belongs to that agent. It validates the logical path, generation, size, and content metadata.

The server considers the observation generation and existing
upload/version state. Important behavior includes:

-   An older generation is stale and must not supersede newer accepted work.
-   Repeating the same generation with identical observation metadata is idempotent.
-   Reusing a generation with conflicting metadata is rejected.
-   A newer observation may reuse an eligible active upload when the
    content is unchanged(content hash), preserving its durable offset.
-   Only an `UPLOADING` session is reusable for chunk transfer.
-   A committed content match can avoid transferring duplicate bytes while still preserving the logical version record when appropriate.

The server returns the session information and the authoritative resume
offset.

## 3. Chunk transfer

The agent sends chunks using `UploadChunk`, including the session
identity and byte offset.

The server applies bounded admission control and validates session
ownership, state, expiration, chunk size, and offset.

The chunk protocol enforces:
-   No gaps.
-   Exact retries are idempotent.
-   Conflicting retries are rejected.
-   Partial overlaps are rejected.
-   Writes cannot exceed the expected file size.

The durability order is:
1.  Write bytes to the staging file.
2.  Synchronize the staging file.
3.  Commit the updated durable offset.
4.  Return an acknowledgement.

If the response is lost after the database commit, the agent can retry
or reconnect and obtain the server's current offset. It must not assume
that a locally remembered offset is authoritative.

## 4. Finalization

After all expected bytes are uploaded, the agent requests finalization.

The server schedules bounded finalization work. The finalizer reads the
staged file and verifies its complete size and SHA-256 digest against
the expected metadata.

A session can become `STAGED` only when the complete content passes
verification and the state transition is valid.

Incomplete, missing, unreadable, or mismatched content must not be committed.

Finalization is designed to be retryable. A duplicate request must not create duplicate logical commits or resurrect a terminal session.

The current `FinalizeUpload` RPC waits for verification and staging to finish.
Its successful response does not imply that object promotion or the logical
database commit has completed. The one-shot agent therefore records
`FINALIZE_ACKNOWLEDGED` as a local state rather than treating it as
`COMMITTED`.

## 5. Commit

A commit worker processes `STAGED` sessions.

It derives the deterministic content-addressed object key from the verified content identity and interacts with S3-compatible object storage.

If the object does not exist, the worker uploads it. If it already
exists, the worker verifies the existing object before reuse. A mere
successful HEAD response is not sufficient if the available metadata
cannot establish the required identity and size; deeper content
verification may be required by the implementation's verification
policy.


## 6. Database commit

After object storage has been verified, the server performs a database
transaction that:

-   Creates or verifies the content-object metadata.
-   Creates the ingested logical version.
-   Transitions the upload session to `COMMITTED`.

These database changes must be atomic.

The key guarantee is:
**A `COMMITTED` session implies that the verified content object exists
and the corresponding logical version has been recorded.**

If object upload succeeds but the database transaction fails, the object may remain as an orphan temporarily. The session remains retryable. A later commit attempt(initialized by agent or rediscovered by commit scheduler worker) verifies the existing object and retries the database commit.

## 7. Cleanup

Staging data is not removed before the relevant upload state is safely terminal.

Cleanup expires eligible incomplete `UPLOADING` sessions and removes staging files for terminal sessions after a configured grace period.
`STAGED` sessions are protected because they still require commit.

Cleanup removes the file before recording the staging-deleted marker. If marker persistence fails, a later pass retries the idempotent removal.

## 8. Reconciliation

A reconciliation worker compares database content-object metadata with S3-compatible object storage.

It detects conditions such as:
-   A database-referenced object missing from storage.
-   Object metadata inconsistent with the expected key, size, or hash metadata.
-   Objects in storage that have no corresponding database record after an orphan grace period.

Reconciliation is observational in the current design. It reports
inconsistencies; it does not automatically delete objects or rewrite
authoritative metadata.

## Lifecycle summary

``` text
DISCOVERED
    |
    v
INITIALIZED
    |
    v
UPLOADING ---- retry/resume ----+
    |                           |
    v                           |
FINALIZING                      |
    |                           |
    v                           |
STAGED                          |
    |                           |
    v                           |
PROMOTING                       |
    |                           |
    v                           |
COMMITTED                       |
                                |
Other terminal outcomes: EXPIRED / SUPERSEDED / REJECTED
```

The diagram is conceptual; `FINALIZING` and `PROMOTING` describe worker activity and are not necessarily persisted session states.

## Important distinction

A successful chunk acknowledgement, a successful finalization, an object upload, and a committed logical version are different milestones.
Clients and operators must not treat them as interchangeable.
