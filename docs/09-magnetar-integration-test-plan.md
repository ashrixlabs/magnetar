# Magnetar — System Integration Test Plan

**Purpose:** Validate Magnetar as an assembled ingestion platform, not retest individual repositories or services.

The focus here is end-to-end integration across the agent, gRPC transport, database, staging filesystem, workers, and S3-compatible object storage, while injecting errors at different boundaries and components.

The central question is:

> When a failure occurs between two system operations, can Magnetar preserve data integrity, recover its durable state, and continue processing safely?

## Testing principles

1. **Test system boundaries.** Focus on interactions between components and durable state transitions.
2. **Inject failures deterministically.** Use barriers, channels, and narrowly scoped fault-injection decorators to stop execution at exact boundaries.
3. **Verify state, not just errors.** Inspect database records, staging files, object contents, session state, and logical version records.
4. **Distinguish process crashes from machine or power loss.** A process restart does not prove power-loss durability.
5. **Keep scenarios independently executable.** Avoid one enormous test that combines unrelated failure cases.
6. **Prefer real implementations in the system suite.** Use the actual gRPC server/client, database, staging filesystem, workers, and MinIO. Inject faults at selected boundaries rather than replacing whole components with mocks.

## Test environment

- Real PostgreSQL/SQLite for the primary full-system integration suite.
- Real MinIO (or the supported S3-compatible implementation) for object storage.
- Real staging filesystem.
- Actual gRPC server and client.
- Actual agent/server composition and background workers.
- Existing test utilities and thin fault-injection decorators.
- Controllable clock for expiration, grace-period, and time-dependent behavior where needed.


---

# 1. Happy-path ingestion

Establish the complete successful lifecycle before adding injected failures.

| ID | Scenario | Expected outcome |
|---|---|---|
| IT-01 | Complete file ingestion | Agent discovers a file, initializes an upload, uploads chunks, finalizes, and the promotion worker commits it to object storage and the database. |
| IT-02 | Multiple files and versions | Multiple files and sources ingest correctly; a changed file creates a newer logical version; identical content at different paths preserves separate logical version records while allowing content deduplication. |

### IT-01 assertions

- Upload session reaches `COMMITTED`.
- Content object record exists.
- Ingested version record exists.
- S3 object exists and contains the expected bytes.
- S3 content checksum agrees with the expected SHA-256.
- The logical version references the correct content object.
- Staging data is eventually cleaned up according to the configured lifecycle.

### IT-02 assertions

- Each logical path has the correct version history.
- Different sources remain isolated.
- Identical content does not accidentally eliminate logical version records.
- Content deduplication does not break source/path identity.

---

# 2. Upload lifecycle failures

Focus on the boundary between the agent, gRPC transport, staging filesystem, and database.

| ID | Scenario | Expected outcome |
|---|---|---|
| IT-03 | Agent disconnects during chunk upload | Upload resumes from the authoritative server offset. |
| IT-04 | RPC response is lost after successful chunk persistence | Retrying the chunk does not duplicate bytes or corrupt the staged file. |
| IT-05 | Server restarts during an upload | The session is recovered and the agent can resume. |
| IT-06 | Staging write and sync succeed, but DB offset commit fails | Uncommitted bytes are not treated as acknowledged; recovery reconciles/truncates to the last durable offset. |
| IT-07 | Staging file disappears during an upload | The session can recover from offset zero according to the upload protocol. |
| IT-08 | Staging file is shorter than the durable offset | Recovery detects the inconsistency and resets progress safely. |
| IT-09 | Same file is uploaded after successful commit | Magnetar avoids unnecessary content transfer where its protocol and metadata permit. |
| IT-10 | New generation arrives while a previous upload is active | Session reuse or supersession follows the generation and session rules without corrupting either upload. |
| IT-11 | Agent disconnects immediately after finalization | Durable finalization work remains recoverable and promotion can proceed. |

**Important distinction: IT-04 and IT-06 test different failure states.**

- IT-04: the server has committed the durable offset, but the response never reaches the agent. A retry must be safe.
- IT-06: the durable offset was not committed. The server must not claim those bytes as durable after recovery.

For IT-06, inject the failure after the staging file has been written and synced but before the database offset update commits. Verify the resulting file length and database offset after recovery.

---

# 3. Finalization and commit failures

These scenarios exercise the boundary between staged data, object storage, and authoritative database state.

| ID | Scenario | Expected outcome |
|---|---|---|
| IT-12 | Finalization is requested before all bytes arrive | No `STAGED` transition occurs. |
| IT-13 | Staged content is corrupted before finalization | Full-content hash verification rejects the upload. |
| IT-14 | Server crashes during finalization | The session remains in a state that startup recovery can handle safely. |
| IT-15 | Duplicate finalization requests | No duplicate or inconsistent logical commit is created. |
| IT-16 | S3 is unavailable during promotion | The `STAGED` session remains retryable. |
| IT-17 | S3 upload succeeds, but the DB transaction fails | Retry verifies the existing object and completes the logical commit safely. |
| IT-18 | Server crashes after S3 upload but before DB commit | Restart rediscovers the `STAGED` session and retries promotion. |
| IT-19 | An existing S3 object contains incorrect content | Magnetar rejects the session upload, until the conflicting file is deleted from the object storage and so a new upload can starts and commits it. |
| IT-20 | Promotion worker crashes while processing a batch | Unfinished `STAGED` work is rediscovered. |
| IT-21 | Multiple workers encounter the same staged session | No duplicate or inconsistent logical commit occurs. |

### Promotion failure injection points

For the most important promotion tests, inject failures at distinct points:

1. Before object upload begins.
2. During object upload.
3. After object upload succeeds.
4. Before the database transaction begins.
5. During the database transaction.
6. After database commit but before the worker finishes handling the request.

Do not treat these as interchangeable. Each point leaves a different possible durable state.

In particular, IT-17 and IT-18 validate the design choice that object storage and the database do not share one atomic transaction. Promotion must therefore be retryable and safe when the object already exists.

---

# 4. Startup recovery and state convergence

Test recovery as a system operation. Do not only assert that the recovery function returns without error; verify that persisted state converges to a valid condition.

| ID | Scenario | Expected outcome |
|---|---|---|
| IT-22 | Restart with several incomplete `UPLOADING` sessions | Every session is recovered according to its durable state. |
| IT-23 | Restart with `STAGED` sessions | Staged work remains available for promotion. |
| IT-24 | Restart with already `COMMITTED` sessions | Committed records remain unchanged. |
| IT-25 | Restart with orphan staging files | Eligible orphan files are identified and removed according to recovery policy. Unknown files aren't touched |
| IT-26 | Run recovery twice consecutively | The second run makes no harmful changes. |
| IT-27 | Recovery encounters filesystem errors | Startup fails safely rather than accepting inconsistent state. |
| IT-28 | Recovery encounters database errors | Startup does not silently proceed as if recovery succeeded. |
| IT-29 | Restart after partial cleanup | Remaining cleanup work can be safely rediscovered and retried. |

**IT-26 is especially important.** Recovery should be idempotent. Repeated restarts during an incident must not progressively damage valid state.

---

# 5. Cleanup integration

Test cleanup independently and as part of the running server.

| ID | Scenario | Expected outcome |
|---|---|---|
| IT-30 | An `UPLOADING` session expires | The session expires and its staging data is eventually removed. Eventual retry of that same file(rel_path, source) by same agent must increase the generation number for it to be uploaded |
| IT-31 | A `STAGED` session is encountered by cleanup | Staging data required for promotion is protected. |
| IT-32 | A terminal session still has staging data | Data is removed after the configured grace period. |
| IT-33 | File deletion succeeds but the DB deletion-marker update fails | The next cleanup pass retries safely. |
| IT-34 | Filesystem deletion fails | The item remains eligible for a later retry. |
| IT-35 | There are many cleanup candidates | Batch pagination eventually processes all eligible candidates. |
| IT-36 | Cleanup runs repeatedly | Repeated execution causes no harmful deletion or state transition. |

**Critical invariant:** cleanup must never remove staging data belonging to an upload that still requires promotion.

---

# 6. S3/database reconciliation

Reconciliation is observational under the current design. Tests should preserve that responsibility: detect and report inconsistencies, but do not silently repair authoritative metadata or delete objects.

| ID | Scenario | Expected outcome |
|---|---|---|
| IT-37 | Database records and S3 objects agree | No inconsistency is reported. |
| IT-38 | Database references an object missing from S3 | The missing object is reported. |
| IT-39 | S3 object size differs from database metadata | Size mismatch is reported. |
| IT-40 | S3 SHA-256 metadata differs from the database hash | Hash metadata mismatch is reported. |
| IT-41 | S3 contains an orphan object | The orphan is reported according to the configured grace/eligibility rules. |
| IT-42 | S3 is temporarily unavailable | The run reports an operational error; unavailability is not classified as proof that an object is missing. |
| IT-43 | Reconciliation is interrupted during pagination | A subsequent run can safely start again and complete. |
| IT-44 | Actual S3 content is corrupted | Verification detects corruption when `VerifyContent` is enabled. |

For IT-44, distinguish metadata verification from reading and hashing the actual object bytes. Matching metadata alone does not prove that stored content is intact.

---

# 7. Backpressure and concurrent ingestion

Test the assembled system under contention and resource pressure.

| ID | Scenario | Expected outcome |
|---|---|---|
| IT-45 | Global concurrent upload limit is exceeded | Excess requests are rejected without unbounded queuing. |
| IT-46 | Per-agent upload limit is exceeded | The affected agent is constrained without incorrectly blocking unrelated agents. |
| IT-47 | Staging quota is exhausted | New staging admission is rejected safely. |
| IT-48 | Concurrent finalization capacity is exceeded | Excess requests are rejected without unbounded queueing. |
| IT-49 | Several large files upload simultaneously | No cross-session data corruption occurs. |
| IT-50 | Multiple agents upload concurrently | Ownership and isolation remain correct. |
| IT-51 | Requests are cancelled during active uploads | Locks, permits, and other resources are released correctly. |
| IT-52 | Storage slows down during concurrent uploads | Resource consumption remains bounded and admission control remains effective. |

Useful observations during these tests:

- Process RSS.
- Goroutine count.
- Open file descriptors.
- Active uploads.
- Staging bytes.
- Successful and failed upload counts.
- Admission rejections.

The goal is not to turn these into elaborate benchmarks. Look for leaks, unbounded growth, and violations of resource limits.

---

# 8. Server lifecycle and operational integration

Validate the composition and lifecycle of the server and its background workers.

| ID | Scenario | Expected outcome |
|---|---|---|
| IT-53 | Start server with all workers enabled | Components start and dependencies are wired correctly. |
| IT-54 | gRPC listener fails to bind | Startup returns an error and initialized resources are closed. |
| IT-55 | Promotion scheduler terminates unexpectedly | Server handles unexpected worker termination according to its lifecycle policy. |
| IT-56 | Graceful shutdown occurs during an active upload | Requests terminate safely and durable state remains recoverable. |
| IT-57 | Shutdown occurs during active promotion | Resources are not closed while workers are still using them. |
| IT-58 | Server shuts down and restarts | Persisted work is rediscovered and processing continues. |
| IT-59 | Shutdown is called multiple times | Shutdown remains safe and idempotent. |
| IT-60 | Database or staging close fails | Shutdown reports the failure. |
| IT-61 | Server context is cancelled while workers are idle | Workers terminate cleanly. |

Test unexpected worker termination separately from workers that intentionally log and continue after an operational error. Those are different lifecycle policies.

---

# 9. Recommended implementation order

The full list is a scenario inventory, not a requirement to implement all 61 tests at once.

## Phase 1 — Core ingestion reliability

Implement first:

- [ ] IT-01 — Complete ingestion.
- [ ] IT-02 — Multiple files and versions.
- [ ] IT-04 — Lost chunk response.
- [ ] IT-05 — Server restart during upload.
- [ ] IT-06 — Failure before DB offset commit.
- [ ] IT-13 — Corrupted staged content.
- [ ] IT-17 — S3 succeeds, DB fails.
- [ ] IT-18 — Crash after S3 upload.
- [ ] IT-21 — Concurrent promotion.

## Phase 2 — Recovery and cleanup

- [ ] IT-22 — Multiple incomplete sessions on restart.
- [ ] IT-23 — `STAGED` recovery.
- [ ] IT-26 — Recovery idempotency.
- [ ] IT-29 — Partial cleanup recovery.
- [ ] IT-33 — File deletion succeeds, marker update fails.
- [ ] IT-34 — Filesystem deletion failure.

## Phase 3 — Storage integrity

- [ ] IT-38 — Missing S3 object.
- [ ] IT-39 — Object size mismatch.
- [ ] IT-41 — Orphan S3 object.
- [ ] IT-42 — S3 unavailable.
- [ ] IT-44 — Actual content corruption.

## Phase 4 — Concurrency and lifecycle

- [ ] IT-45 — Global admission limit.
- [ ] IT-47 — Staging quota exhaustion.
- [ ] IT-49 — Concurrent large uploads.
- [ ] IT-50 — Multiple agents.
- [ ] IT-56 — Shutdown during upload.
- [ ] IT-57 — Shutdown during promotion.
- [ ] IT-58 — Restart after shutdown.

After these phases, implement the remaining scenarios based on the gaps exposed by the tests and the guarantees you want to establish.

---

# 10. Failure-to-invariant matrix

This matrix maps Magnetar's system-level guarantees to the integration scenarios that provide evidence for them.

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
| Server startup and dependency wiring are correct | IT-53, IT-54 |
| Worker failures follow the server lifecycle policy | IT-55 |
| Shutdown preserves durable work and resource ownership | IT-56, IT-57 |
| Restart resumes persisted work | IT-58 |
| Shutdown is safe to repeat | IT-59 |
| Resource-close failures are observable | IT-60 |
| Context cancellation terminates idle workers | IT-61 |

## 11. What constitutes passing a failure test?

For every injected failure, record and verify the following:

1. **Failure point:** The exact operation at which the failure was injected.
2. **Observed error:** Whether the caller receives an error, timeout, cancellation, or ambiguous result.
3. **Immediate durable state:** Database records, staging bytes, and object-storage state immediately after the failure.
4. **Recovery action:** Restart, retry, recovery worker, cleanup pass, or reconciliation run.
5. **Final state:** Database, filesystem, and object storage after recovery.
6. **Invariant:** The specific system guarantee demonstrated by the test.

A failure test passes only when the resulting state is correct—not merely when the expected error is returned.

---

# Final testing objective

Magnetar's integration testing phase should establish evidence for these core guarantees:

- An acknowledged chunk cannot disappear after a normal process restart.
- A retry cannot corrupt an existing upload.
- A committed ingestion has a corresponding verified object and logical version record.
- Interrupted promotion can resume safely.
- Recovery converges to a valid state and is safe to repeat.
- Cleanup cannot destroy data required by unfinished ingestion.
- Reconciliation detects inconsistencies without silently changing authoritative state.
- Concurrent ingestion respects resource limits and preserves session isolation.
- Graceful shutdown does not close resources while workers are still using them.

**The priority is not test coverage percentage. It is confidence in the correctness of Magnetar's end-to-end ingestion, durability, recovery, and integrity guarantees.**
