# Reliability and recovery

Magnetar is designed to tolerate interrupted networks, process restarts, retrying clients, and partial failures across the database, filesystem,
and object-storage boundary.

This document explains the intended guarantees and their limits.

## Sources of truth

The central metadata database is authoritative for:

-   Upload-session state.
-   The durable offset for each upload.
-   Whether a session is committed.
-   Content-object metadata.
-   The ingested version ledger.

Agent-local SQLite state helps the agent recover its own work, but it does not override server state.

The staging filesystem contains bytes, but bytes beyond the database's durable offset are not trusted.

Object storage contains committed content, but an object existing there does not by itself mean a logical ingestion transaction committed.
Database is always the source of truth for file ingestions and version.

## Durable chunk acknowledgement

For each accepted chunk, the server follows this order:

1.  Write chunk bytes to the staging file.
2.  Synchronize the staging file.
3.  Commit the new durable offset in the database.
4.  Acknowledge the offset to the agent.

This ordering is central to the protocol.

If the process crashes after the write but before synchronization or
database commit, recovery must not trust bytes beyond the database offset.

If the database offset is committed but the response is lost, the client can resume from the server-reported offset. The request may have succeeded even though the client did not receive the response.

The guarantee is scoped to the storage and filesystem durability
semantics available to the deployment.

## Retry semantics

The protocol is designed around retry-safe operations:
-   Repeating an identical upload initialization is idempotent.
-   Exact chunk retries are accepted without duplicating bytes.
-   Conflicting retries, gaps, and partial overlaps are rejected.
-   Finalization can be rescheduled without creating duplicate commits.
-   Commit can retry after object upload succeeds but database commit fails.
-   Cleanup can retry after a file is removed but before its deletion marker is recorded.

Clients should use bounded retries with backoff and jitter for transient failures. They should not retry permanent validation or authorization failures indefinitely.

## Recovery of uploading sessions

At startup, recovery compares each `UPLOADING` session's staging-file
size with its database durable offset.

The recovery policy is:

|Condition|Recovery action|
|---|---|
|File size equals durable offset | Keep the file and offset |
|File size is greater than durable offset |  Truncate to the durable offset and synchronize |
|File size is less than durable  offset  | Truncate to zero, synchronize, reset the database offset|
|File is missing and offset is zero|Keep the session resumable at zero|
|File is missing and offset is  nonzero |Reset the database offset to zero|
|Session is `STAGED`| Do not reset it as an ordinary upload
|Staging file has no corresponding session|Treat as an orphan and remove through constrained recovery cleanup |
 
---
Recovery is idempotent. Running it more than once should converge
to the same valid state.

The exact recovery implementation must run at startup before upload/commit workers or normal upload to avoid race.

## Finalization(commit scheduler worker) recovery

A session that has reached `STAGED` is eligible for commit. If the process stops before commit, a commit scheduler worker pass must rediscover it.

The server must not rely only on an in-memory queue to remember durable work. The database state is what allows workers to rediscover eligible sessions after restart.

## Commit across database and object storage

Object storage and the relational database do not share a transaction.

The important failure case is:

1.  Object upload succeeds.
2.  The server crashes or the database commit fails.
3.  The object exists, but the session is not committed.

The safe response is to leave the session retryable. On retry, the
worker verifies the existing object and then attempts the database
transaction again.

A committed session must imply both a verified object and a
corresponding logical version.

## Expiration and staging cleanup

Eligible expired `UPLOADING` sessions are transitioned to `EXPIRED`.
`STAGED` sessions are not expired by the ordinary incomplete-upload
expiration path.

Terminal staging files are retained for a grace period, then removed.
Cleanup:

1.  Selects a bounded batch of eligible sessions.
2.  Removes the staging file.
3.  Records the staging-deleted marker.
4.  Retries safely if removal or marker persistence fails.

The deletion marker is recorded after file removal so that a crash
between those steps results in a harmless repeated removal.

## Object-storage reconciliation

Reconciliation compares database references with S3-compatible storage.

It should distinguish a confirmed missing object from a transient
HEAD/listing failure. Timeouts, permission failures, and service outages are errors, not proof that an object is absent.

Orphan detection uses a grace period because an object may have been
uploaded successfully just before a database commit failure.

The current design is observational: reconciliation detects and reports inconsistencies but does not delete S3 objects or silently mutate committed metadata.

## Backpressure and bounded work

The upload path uses immediate admission control rather than an
unbounded waiting queue. When capacity is unavailable, the server
rejects work with a retryable resource-exhaustion response so that controlled clients can retry.

Worker counts, queues, chunk sizes, active sessions, and staging
capacity must be bounded. The exact limits are configuration/reference details.

## Single-process limitation

The current design uses process-local semaphores and keyed locks and
assumes one active server process for a given database and staging area.


## Shutdown
Shutdown must stop admission of new work, allow or cancel active work
according to the service's shutdown policy, wait for workers to finish, and only then close resources they may be using.

The database, staging storage, and object-storage clients must not be
closed while background workers are still using them.

## Testing the guarantees

Important tests include:
-   Crash after staging write but before sync.
-   Crash after sync but before database offset commit.
-   Database commit followed by lost RPC response.
-   Process restart with staging file larger or smaller than the durable offset.
-   Object upload success followed by database failure.
-   Retry against an already existing correct or incorrect object.
-   Cleanup crash after file removal but before marker update.
-   Transient object-storage errors during reconciliation.
-   Shutdown while finalization or promotion is active.


