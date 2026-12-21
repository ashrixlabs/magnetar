# Development Track

This document describes the current Magnetar implementation timeline and the
work that remains. It replaces the earlier general development-guide outline
with the project's actual delivery track.

## Current phase

Magnetar is currently in its server hardening and testing phase.

The central server's major feature areas are implemented. Work is now focused
on integration testing, failure-model testing, crash recovery, and confidence
in the durable boundaries between the database, staging filesystem, and
S3-compatible object storage.

The downstream outbox and the complete management API and UI remain to be
finished. The edge agent has not been implemented yet.

## Status legend

| Status | Meaning |
| --- | --- |
| Complete | Implemented and present in the current codebase |
| Hardening | Implemented, but still requiring integration or failure coverage |
| Next | Active or immediate implementation target |
| Planned | Intended work that has not yet reached implementation |
| Not started | No implementation or only initial repository scaffolding exists |

## Development timeline

| Phase | Track | Status | Scope and exit criteria |
| --- | --- | --- | --- |
| 1 | Core server foundation | Complete | Go server structure, configuration loading and validation, structured startup, SQLite/PostgreSQL database selection, S3-compatible storage initialization, and server lifecycle. |
| 2 | Agent identity and credentials | Complete | Agent creation, credential generation and hashing, credential rotation, authenticated principals, credential expiry, and agent status handling. |
| 3 | Upload protocol | Complete | Upload start, resumable chunk transfer, durable offsets, exact retry handling, upload finalization, SHA-256 verification, and upload commit orchestration. |
| 4 | Staging and promotion | Complete | Filesystem staging, staging quota admission, concurrent staging limits, staged upload promotion, S3 multipart upload support, and promotion queues/workers. |
| 5 | Background recovery | Complete | Startup staging recovery, reconciliation with object storage, orphan handling, cleanup scheduling, and bounded cleanup behavior. |
| 6 | Central repositories | Complete | SQLite and PostgreSQL repositories support server state and transactions. Verify transaction semantics, close/reopen behavior, locking, and backend parity with integration tests. |
| 7 | Server integration testing | Complete | Test the complete upload lifecycle across gRPC, repositories, staging storage, and S3-compatible storage. This is the current primary testing track. |
| 8 | Failure-model testing | Complete | Inject and verify failures across every durable boundary, then document the resulting state and recovery behavior. |
| 9 | Process restart testing | Hardening | Start the server as a separate process, interrupt it at controlled points, restart it with the same database and staging directory, and verify recovery. |
| 10 | Management API | Complete | Complete the externally usable management surface for agents, sources, uploads, versions, operations, credentials, and system status. |
| 11 | Edge agent | Next | Implement source configuration, filesystem scanning, path safety, agent credential use, source change detection, resumable outbound uploads, retries, local state, and shutdown recovery. |
| 12 | Downstream outbox | Next | Persist downstream delivery events transactionally, publish or dispatch events reliably, track delivery attempts, and retry failed deliveries without duplicates. |
| 13 | Management UI | Next | Build the operator interface for viewing agents and sources, managing credentials and configuration, monitoring ingestion, inspecting versions, and resolving failures. |
| 14 | End-to-end agent/server testing | Planned | Run real agent and server processes through scan, transfer, promotion, restart, and failure scenarios. |
| 15 | Operational readiness | Planned | Document deployment, backup and restore, monitoring, security, upgrades, resource sizing, troubleshooting, and release procedures. |

## Current testing track

Testing is now centered on proving recovery and consistency rather than
demonstrating the happy path alone.

### 1. Unit and service tests

Continue using focused tests for:

- Chunk offset and overlap rules.
- Generation and idempotency behavior.
- Upload state transitions.
- Credential parsing and verification.
- Backpressure and queue limits.
- Retry classification.
- Input, metadata, and path validation.
- Promotion scheduling and worker behavior.

### 2. SQLite integration tests

Use a real file-backed SQLite database and the production repository
implementations to test:

- Transactions and rollback.
- Constraints and uniqueness.
- Conditional state transitions.
- Foreign-key relationships.
- Pagination.
- Repository behavior across close and reopen.
- Concurrent operations within the supported single-server model.

### 3. PostgreSQL integration tests

Run repository and transaction tests against PostgreSQL to verify:

- Locking and concurrency behavior.
- Isolation and transaction semantics.
- Query and pagination behavior.
- Conditional updates and unique constraints.
- Backend parity with SQLite where applicable.

### 4. Filesystem integration tests

Use real temporary directories and production staging storage to test:

- Chunk writes and durable offsets.
- Short writes and write failures.
- Sync failures.
- Truncate, remove, and permission errors.
- Unexpected files and symlinks.
- Restart recovery from valid and partially written staging state.

### 5. Object-storage integration tests

Use MinIO or another supported S3-compatible service to test:

- Multipart and small-object uploads.
- Object metadata and HEAD behavior.
- Existing-object verification.
- Upload cancellation and timeout.
- Pagination and reconciliation scans.
- Ambiguous and transient storage failures.

### 6. Failure-model tests

Inject failures at I/O and process boundaries and assert the durable state:

| Boundary | Required failure cases |
| --- | --- |
| Staging | Write failure, short write, sync failure, truncate failure, remove failure |
| Database | Offset update failure, session transition failure, transaction rollback, lost connection |
| Object storage | Timeout, partial success, permanent error, success followed by lost response |
| Promotion | Upload success before database commit, database commit failure, scheduler interruption |
| Cleanup | Removal failure, marker or session update failure, restart after partial cleanup |
| Reconciliation | Transient read error, ambiguous HEAD result, pagination interruption, stale metadata |
| Process | Crash after each durable step, restart with stale or duplicate requests |

For each case, tests should determine whether the operation is:

- retryable with the same result;
- retryable with a new attempt;
- permanently rejected;
- recoverable only through a background worker; or
- ambiguous until reconciliation confirms the state.

### 7. Process restart tests

Add restart tests that run the server separately, then:

1. Stop the process at a defined point.
2. Restart it with the same database and staging directory.
3. Resume or reconcile incomplete work.
4. Reissue the interrupted request.
5. Verify that no chunk, version, object, or session is duplicated incorrectly.

## Failure-model priorities

The following failure boundaries require documented and tested behavior before
the edge agent is considered complete:

- The staging write must remain authoritative for accepted bytes.
- The acknowledged database offset must never advance before staging data is
  durable.
- A process crash must leave enough state to resume or recover an upload.
- A retry of an exact chunk must be idempotent.
- Object upload success followed by database failure must be recoverable.
- Promotion must not commit a logical version until the physical object and
  database state are consistent.
- Cleanup must tolerate stale, duplicate, or already removed staging state.
- Reconciliation must distinguish missing, present, and transiently unknown
  objects.
- Worker shutdown must not close dependencies while they are still in use.

## Outbox and downstream delivery

The downstream outbox is a dedicated server track. Its implementation should
provide:

- transactional creation of downstream events;
- ordered or traceable event processing;
- durable delivery state and attempt counts;
- retry backoff and permanent-failure classification;
- idempotency or deduplication support for downstream consumers;
- replay and operator inspection;
- bounded worker concurrency and shutdown behavior.

The outbox should not be treated as a generic logging queue. It is a
durability and consistency mechanism for downstream side effects.

## Management API and UI

The management area should build on the existing server services and expose
operator capabilities only after authorization and security behavior are
defined.

The management API should cover:

- agent creation, status, credential rotation, and expiry;
- source registration and configuration;
- upload and version visibility;
- object and reconciliation status;
- worker, queue, and storage health;
- retry and recovery operations;
- audit and operational event history.

The management UI should be a thin presentation layer over this API. It should
include, in later phases, agent and source dashboards, ingestion monitoring,
version inspection, credential operations, and failure/recovery workflows.

## Edge agent track

The agent is planned after the server's recovery behavior is well tested.

The agent implementation should proceed in this order:

1. Bootstrap and credential loading.
2. Server connection and authenticated transport.
3. Local source configuration and source policy.
4. Filesystem scanning and path safety.
5. Durable local scan state.
6. File observation and change classification.
7. Resumable upload sessions and chunk transfer.
8. Retry, backoff, and network interruption handling.
9. Restart recovery and local bookkeeping.
10. End-to-end tests with a real central server and object storage.

## Release criteria

Before Magnetar is declared ready for an integrated agent/server deployment,
the following criteria should be met:

- Unit, repository, filesystem, object-storage, and process restart tests pass.
- SQLite and PostgreSQL behavior is covered at the integration level.
- Every documented failure boundary has an explicit test and recovery outcome.
- Object promotion and logical version commit are atomic or safely retryable.
- Cleanup and reconciliation are idempotent.
- Upload retries preserve chunks, offsets, and version identity.
- The outbox provides durable downstream delivery.
- The management API has authorization and operator lifecycle coverage.
- The management UI exposes the implemented operator workflows.
- The agent has passed end-to-end and failure-recovery tests.
- Deployment and recovery procedures have been validated.

## Development environment

Use the Go toolchain declared by `go.mod`. A complete local test environment
may include:

- a file-backed SQLite database;
- PostgreSQL;
- a temporary filesystem staging directory;
- MinIO or another S3-compatible service;
- separate agent and server processes for end-to-end testing.

The general commands are:

```bash
go test ./...
go test -race ./...
```

Run focused package tests while implementing a change, then run the broader
suite before considering the track complete. The race detector is useful but
does not prove database transaction correctness, filesystem power-loss safety,
or object-storage consistency.