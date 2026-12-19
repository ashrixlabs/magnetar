# Magnetar — System Integration Test Reference

**Purpose:** Reference guide for Magnetar's end-to-end system integration test suite under [tests/integration](/tests/integration/00-harness_test.go).

The suite validates Magnetar as an assembled ingestion platform across the agent, gRPC transport, database (SQLite/PostgreSQL), staging filesystem, background workers, and S3-compatible object storage (MinIO), injecting deterministic faults at component boundaries.

> Core question: When a failure occurs between two system operations, can Magnetar preserve data integrity, recover its durable state, and continue processing safely?

## Running the Integration Suite

All integration tests are gated behind `//go:build integration` and require an S3-compatible endpoint (MinIO):

```bash
MAGNETAR_TEST_S3_ENDPOINT=http://localhost:9000 \
MAGNETAR_TEST_S3_BUCKET=magnetar-test \
MAGNETAR_TEST_S3_ACCESS_KEY=admin \
MAGNETAR_TEST_S3_SECRET_KEY=password123 \
go test -tags integration -timeout 8m -race -count=1 -failfast ./tests/integration/... -v
```

Or via [makefile](/makefile):

```bash
make test-integration
```

Set `MAGNETAR_TEST_DATABASE_URL` to run against PostgreSQL instead of the default SQLite test database.

## Test Harness & File Layout

- [00-harness_test.go](/tests/integration/00-harness_test.go): Real server/client wiring, database/MinIO/staging setup, and fault-injection decorators.
- [01-happy-path_test.go](/tests/integration/01-happy-path_test.go): `IT-01` – `IT-02`
- [02-upload-lifecycle-failures_test.go](/tests/integration/02-upload-lifecycle-failures_test.go): `IT-03` – `IT-11`
- [03-finalization-commit-failures_test.go](/tests/integration/03-finalization-commit-failures_test.go): `IT-12` – `IT-21`
- [04-startup-recovery-and-state_test.go](/tests/integration/04-startup-recovery-and-state_test.go): `IT-22` – `IT-29`
- [05-cleanup_test.go](/tests/integration/05-cleanup_test.go): `IT-30` – `IT-36`
- [06-reconciliation_test.go](/tests/integration/06-reconciliation_test.go): `IT-37` – `IT-44`
- [07-backpressure-concurrent_test.go](/tests/integration/07-backpressure-concurrent_test.go): `IT-45` – `IT-52`
- [08-lifecycle_test.go](/tests/integration/08-lifecycle_test.go): `IT-53` – `IT-59`

---

# 1. Happy-path ingestion (`01-happy-path_test.go`)

| ID | Scenario | Test Function | Verified Outcome |
|---|---|---|---|
| IT-01 | Complete file ingestion | `TestHappyPath` | Session reaches `COMMITTED`, content object and ingested version exist, S3 object matches bytes and SHA-256, staging data is cleaned up. |
| IT-02 | Multiple files and versions | `TestHappyPath` (subtests) | Changed files create newer logical versions; identical content at different paths preserves separate logical version records with deduplicated storage. |

---

# 2. Upload lifecycle failures (`02-upload-lifecycle-failures_test.go`)

| ID | Scenario | Test Function | Verified Outcome |
|---|---|---|---|
| IT-03 | Agent disconnects during chunk upload | `TestUploadResumesFromServerOffsetAfterAgentDisconnect` | Upload resumes from the authoritative server offset. |
| IT-04 | RPC response lost after chunk persistence | `TestLostChunkAckRetryIsSafe` | Retrying the chunk does not duplicate bytes or corrupt the staged file. |
| IT-05 | Server restarts during an upload | `TestServerRestartDuringUpload` | Session is recovered and the agent resumes safely. |
| IT-06 | Staging write/sync succeeds, DB offset commit fails | `TestOffsetCommitFailureDoesNotAcknowledgeBytes` | Uncommitted bytes are not acknowledged; recovery truncates to the last durable offset. |
| IT-07 | Staging file disappears during an upload | `TestStagingFileDisappearsDuringUpload` | Session recovers from offset zero per the upload protocol. |
| IT-08 | Staging file shorter than durable offset | `TestStagingFileShorterThanDurableOffset` | Recovery detects inconsistency and resets progress safely. |
| IT-09 | Same file uploaded after successful commit | `TestRepeatedObservationAfterCommitTransfersNothing` | Avoids unnecessary content transfer where protocol and metadata permit. |
| IT-10 | New generation arrives while upload is active | `TestNewGenerationWhileUploadActive` | Session reuse or supersession follows generation rules without corrupting either upload. |
| IT-11 | Agent disconnects immediately after finalization | `TestAgentDisconnectsImmediatelyAfterFinalization` | Durable finalization work remains recoverable and promotion proceeds. |

---

# 3. Finalization and commit failures (`03-finalization-commit-failures_test.go`)

| ID | Scenario | Test Function | Verified Outcome |
|---|---|---|---|
| IT-12 | Finalization requested before all bytes arrive | `TestFinalizeBeforeAllBytesArrive` | No `STAGED` transition occurs. |
| IT-13 | Staged content corrupted before finalization | `TestCorruptedStagedContentIsRejectedAtFinalization` | Full-content hash verification rejects the upload. |
| IT-14 | Server crashes during finalization | `TestFinalizeInterruptedBeforeStagedStaysRecoverable` / `TestFinalizeInterruptedAfterStagedIsPromotedAfterRestart` | Session remains in a state startup recovery handles safely. |
| IT-15 | Duplicate finalization requests | `TestDuplicateFinalizationRequests` | No duplicate or inconsistent logical commit is created. |
| IT-16 | S3 unavailable during promotion | `TestPromotionSurvivesS3Outage` | `STAGED` session remains retryable. |
| IT-17 | S3 upload succeeds, DB transaction fails | `TestS3UploadSucceedsButDBCommitFails` | Retry verifies the existing object and completes the logical commit safely. |
| IT-18 | Server crashes after S3 upload, before DB commit | `TestCrashAfterS3UploadBeforeDBCommit` | Restart rediscovers the `STAGED` session and retries promotion. |
| IT-19 | Existing S3 object contains incorrect content | `TestExistingCorruptS3ObjectIsNotAccepted` | Magnetar rejects the session until the conflicting object is removed. |
| IT-20 | Promotion worker panic/crash during batch | `TestPromotionWorkerPanicIsContained` | Unfinished `STAGED` work is rediscovered. |
| IT-21 | Multiple workers encounter same staged session | `TestConcurrentPromotionAttemptsCommitOnce` | No duplicate or inconsistent logical commit occurs. |

---

# 4. Startup recovery and state convergence (`04-startup-recovery-and-state_test.go`)

| ID | Scenario | Test Function | Verified Outcome |
|---|---|---|---|
| IT-22 | Restart with incomplete `UPLOADING` sessions | `TestRestartRecoversIncompleteUploadingSessions` | Every session is recovered according to its durable state. |
| IT-23 | Restart with `STAGED` sessions | `TestRestartKeepsStagedSessionsAvailableForPromotion` | Staged work remains available for promotion. |
| IT-24 | Restart with `COMMITTED` sessions | `TestRestartLeavesCommittedRecordsUnchanged` | Committed records remain unchanged. |
| IT-25 | Restart with orphan staging files | `TestRestartRemovesOrphanStagingFiles` | Eligible orphan files are removed; unknown files are untouched. |
| IT-26 | Run recovery twice consecutively | `TestRecoveryIsIdempotent` | Second run makes no harmful changes. |
| IT-27 | Recovery encounters filesystem errors | `TestRecoveryFilesystemErrorsFailStartupSafely` | Startup fails safely rather than accepting inconsistent state. |
| IT-28 | Recovery encounters database errors | `TestRecoveryDatabaseErrorsFailStartupSafely` | Startup does not silently proceed as if recovery succeeded. |
| IT-29 | Restart after partial cleanup | `TestRestartAfterPartialCleanupRediscoversRemainingWork` | Remaining cleanup work is rediscovered and retried. |

---

# 5. Cleanup integration (`05-cleanup_test.go`)

| ID | Scenario | Test Function | Verified Outcome |
|---|---|---|---|
| IT-30 | An `UPLOADING` session expires | `TestExpiredUploadingSessionIsExpiredAndStagingRemoved` | Session expires and staging data is removed; retries require a higher generation. |
| IT-31 | A `STAGED` session is encountered by cleanup | `TestCleanupNeverRemovesStagedData` | Staging data required for promotion is protected. |
| IT-32 | Terminal session still has staging data | `TestTerminalStagingIsRemovedOnlyAfterGracePeriod` | Data is removed only after the configured grace period. |
| IT-33 | File deletion succeeds, DB marker update fails | `TestMarkerFailureAfterDeletionIsRetried` | Next cleanup pass retries safely. |
| IT-34 | Filesystem deletion fails | `TestStagingDeletionFailureStaysEligibleForRetry` | Item remains eligible for a later retry. |
| IT-35 | Many cleanup candidates | `TestManyCleanupCandidatesArePaginated` | Batch pagination processes all eligible candidates. |
| IT-36 | Cleanup runs repeatedly | `TestRepeatedCleanupPassesCauseNoHarm` | Repeated execution causes no harmful deletion or state transition. |

---

# 6. S3/database reconciliation (`06-reconciliation_test.go`)

| ID | Scenario | Test Function | Verified Outcome |
|---|---|---|---|
| IT-37 | Database records and S3 objects agree | `TestReconciliationReportsNothingWhenDatabaseAndS3Agree` | No inconsistency is reported. |
| IT-38 | Database references object missing from S3 | `TestReconciliationReportsMissingObject` | Missing object is reported. |
| IT-39 | S3 object size differs from DB metadata | `TestReconciliationReportsSizeMismatch` | Size mismatch is reported. |
| IT-40 | S3 SHA-256 metadata differs from DB hash | `TestReconciliationReportsHashMetadataMismatch` | Hash metadata mismatch is reported. |
| IT-41 | S3 contains an orphan object | `TestReconciliationReportsOrphansPerGraceRule` | Orphan is reported according to grace/eligibility rules. |
| IT-42 | S3 is temporarily unavailable | `TestS3UnavailabilityIsAnOperationalErrorNotMissingEvidence` | Run reports an operational error rather than classifying objects as missing. |
| IT-43 | Reconciliation interrupted during pagination | `TestReconciliationInterruptedDuringPaginationCanRestartAndComplete` | Subsequent run safely restarts and completes. |
| IT-44 | Actual S3 content is corrupted | `TestReconciliationDetectsContentCorruptionOnlyWithVerifyContent` | Corruption is detected when `VerifyContent` is enabled. |

---

# 7. Backpressure and concurrent ingestion (`07-backpressure-concurrent_test.go`)

| ID | Scenario | Test Function | Verified Outcome |
|---|---|---|---|
| IT-45 | Global concurrent upload limit exceeded | `TestGlobalUploadLimitRejectsExcessWithoutQueuing` | Excess requests are rejected without unbounded queuing. |
| IT-46 | Per-agent upload limit exceeded | `TestPerAgentLimitDoesNotBlockOtherAgents` | Affected agent is constrained without blocking unrelated agents. |
| IT-47 | Staging quota exhausted | `TestStagingQuotaExhaustionIsRejectedSafely` / `TestStagingQuotaIsReleasedWhenCleanupRemovesData` | New staging admission is rejected safely and released after cleanup. |
| IT-48 | Concurrent finalization capacity exceeded | `TestFinalizationCapacityRejectsExcessWithoutQueuing` | Excess requests are rejected without unbounded queuing. |
| IT-49 | Several large files upload simultaneously | `TestSimultaneousLargeUploadsDoNotCorruptEachOther` | No cross-session data corruption occurs. |
| IT-50 | Multiple agents upload concurrently | `TestConcurrentAgentsStayIsolated` | Ownership and isolation remain correct. |
| IT-51 | Requests cancelled during active uploads | `TestCancelledRequestsReleaseTheirResources` | Locks, permits, and resources are released correctly. |
| IT-52 | Storage slows down during concurrent uploads | `TestSlowStorageKeepsAdmissionAndResourcesBounded` | Resource consumption remains bounded and admission control stays effective. |

---

# 8. Server lifecycle and operational integration (`08-lifecycle_test.go`)

| ID | Scenario | Test Function | Expected outcome |
|---|---|---|---|
| IT-53 | Start server with all workers enabled | `TestServerStartsAllWorkersAndWiresDependencies` | Components start and dependencies are wired correctly. |
| IT-54 | gRPC listener fails to bind | `TestGRPCBindFailureFailsStartupAndShutdownReleasesResources` | Startup returns an error and initialized resources are closed. |
| IT-55 | Promotion scheduler terminates unexpectedly | `TestUnexpectedSchedulerTerminationStopsTheServer / TestOperationalWorkerErrorsDoNotStopTheServer` | Server handles unexpected worker termination according to its lifecycle policy. |
| IT-56 | Graceful shutdown occurs during an active upload | `TestGracefulShutdownDuringActiveUploadDrainsAndKeepsStateRecoverable` | Requests terminate safely and durable state remains recoverable. |
| IT-57 | Shutdown occurs during active promotion | `TestShutdownDuringActivePromotionDoesNotCloseResourcesInUse` | Resources are not closed while workers are still using them. |
| IT-58 | Server shuts down and restarts | `TestRestartRediscoversPersistedWork` | Persisted work is rediscovered and processing continues. |
| IT-59 | Server context is cancelled while workers are idle | `TestContextCancellationStopsIdleWorkersCleanly` | Workers terminate cleanly. |


---

# 10. Failure-to-invariant matrix

| System invariant / guarantee | Tests providing evidence |
|---|---|
| Complete ingestion produces consistent database and object-storage state | IT-01, IT-02 |
| Acknowledged chunks are durable across normal process restart | IT-04, IT-05 |
| Uncommitted chunk bytes are never treated as durable | IT-06 |
| Upload retries do not duplicate or corrupt data | IT-03, IT-04, IT-09 |
| Session generations and supersession remain correct | IT-10 |
| Finalization validates complete content | IT-12, IT-13, IT-14 |
| Finalization is safe to retry | IT-14, IT-15 |
| Promotion is retryable after object-storage failures | IT-16, IT-17, IT-18 |
| Existing objects are not silently accepted when incorrect | IT-19 |
| Concurrent promotion does not create inconsistent commits | IT-20, IT-21 |
| Startup recovery restores valid upload state | IT-22, IT-23, IT-24 |
| Recovery is idempotent | IT-25, IT-26, IT-29 |
| Recovery does not silently accept persistence failures | IT-27, IT-28 |
| Cleanup protects data needed by active promotion | IT-30, IT-31 |
| Cleanup can retry after partial failures | IT-32, IT-33, IT-34, IT-36 |
| Cleanup eventually processes eligible data | IT-35 |
| Database/object-storage consistency can be observed | IT-37, IT-38, IT-39, IT-40 |
| Reconciliation distinguishes missing data from operational errors | IT-41, IT-42 |
| Reconciliation can safely be rerun | IT-43 |
| Actual stored content can be verified | IT-44 |
| Admission control enforces bounded resource usage | IT-45, IT-46, IT-47, IT-48 |
| Concurrent ingestion preserves isolation | IT-49, IT-50 |
| Cancellation releases resources | IT-51 |
| Slow storage does not cause unbounded resource growth | IT-52 |
| Server startup, shutdown, and worker lifecycle | IT-53 – IT-59 |
