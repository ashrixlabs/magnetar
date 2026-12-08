# Magnetar Testing Strategy

## Unit tests, integration tests, failure model, and invariants

**Purpose:** This document defines a reliability-testing programme for
Magnetar's ingestion pipeline. It is a test specification, not a
requirement to create one Go test function for every row.

The objective is to establish evidence that:

1.  Individual components implement their local contracts correctly.
2.  Real components work together correctly.
3.  The system survives failures at important durability boundaries.
4.  Core data-integrity, ownership, and security invariants remain true
    under retries, crashes, concurrency, and recovery.

## 1. Testing layers and priorities

  -----------------------------------------------------------------------
  Layer                   Purpose                 Priority
  ----------------------- ----------------------- -----------------------
  Failure-model tests     Prove safe behavior     Highest
                          across crashes, partial 
                          failures, retries,      
                          corruption, and         
                          resource exhaustion     

  Integration tests       Prove real              Highest
                          repositories,           
                          filesystem, workers,    
                          and object storage work 
                          together                

  Critical unit tests     Prove algorithms and    High
                          local invariants        

  Ordinary unit tests     Cover meaningful        Lower
                          validation and simple   
                          logic without testing   
                          trivial delegation      
  -----------------------------------------------------------------------

The goal is not to minimize unit tests indiscriminately. It is to avoid
spending disproportionate effort on isolated tests that do not establish
system correctness.

## 2. Unit tests and cases

Unit tests should be fast, deterministic, and independent of external
infrastructure. Use table-driven tests when cases share behavior.

### 2.1 Configuration and input validation

  -----------------------------------------------------------------------
  Component               Test case               Expected result
  ----------------------- ----------------------- -----------------------
  Server config           Valid PostgreSQL        Accepted
                          configuration           

  Server config           Valid SQLite            Accepted
                          configuration           

  Server config           Missing database driver Rejected

  Server config           Invalid database DSN    Rejected

  Server config           Invalid worker count    Rejected

  Server config           Unsupported queue       Rejected
                          capacity                

  Server config           Invalid staging         Rejected or
                          directory               initialization fails

  Server config           Invalid S3 endpoint or  Rejected
                          bucket configuration    

  Upload start            Empty source ID         Rejected

  Upload start            Empty relative path     Rejected

  Upload start            Absolute path           Rejected

  Upload start            Path traversal (`../`)  Rejected

  Upload start            Invalid observation     Rejected
                          generation              

  Upload start            Negative file size      Rejected

  Upload start            File exceeds source     Rejected
                          limit                   

  Upload start            Invalid SHA-256         Rejected
                          representation          

  Upload chunk            Empty chunk             Rejected if empty
                                                  chunks are not part of
                                                  the protocol

  Upload chunk            Negative offset         Rejected

  Upload chunk            Chunk exceeds maximum   Rejected
                          size                    

  Upload chunk            Integer overflow in     Rejected
                          offset + length         

  Upload finalize         Invalid expected hash   Rejected

  Credential validation   Empty or malformed      Rejected
                          credential              
  -----------------------------------------------------------------------

Test the actual protocol contract rather than inventing validation rules
for coverage. For example, if empty files are valid, initialization and
finalization must support them without requiring a data chunk.

### 2.2 Upload initialization

Package: `internal/ingestion/uploadstart`

  -----------------------------------------------------------------------
  Test case                           Expected result
  ----------------------------------- -----------------------------------
  New file observation                Creates an upload session

  Same generation, same metadata      Returns the existing logical
                                      operation according to the
                                      idempotency contract

  Same generation, different hash     Rejects conflicting observation

  Same generation, different size     Rejects conflicting observation

  Older generation                    Returns stale observation result

  Newer generation, same content      Reuses eligible upload without
                                      resetting durable offset

  Newer generation, different content Supersedes old eligible upload and
                                      creates the new session

  Existing committed content          Uses deduplication path and creates
                                      required version record

  Existing STAGED session             Does not incorrectly reuse it as
                                      UPLOADING

  Existing terminal session           Does not reuse it

  Disabled source                     Rejects upload

  Source belongs to another agent     Rejects upload

  Agent disabled or expired           Rejects upload

  Repository error                    Returns error without reporting
                                      success

  Concurrent identical initialization Does not create conflicting active
                                      uploads

  Concurrent newer observations       Preserves generation ordering and
                                      valid session state
  -----------------------------------------------------------------------

Concurrency cases matter: sequential tests cannot prove that database
constraints and transaction boundaries prevent duplicate active
sessions.

### 2.3 Chunk protocol logic

Package: `internal/ingestion/uploadchunk`

  -----------------------------------------------------------------------
  Test case                           Expected result
  ----------------------------------- -----------------------------------
  First chunk at offset zero          Accepted

  Next chunk at exact durable offset  Accepted

  Exact duplicate chunk               Idempotent success

  Duplicate chunk with different      Conflict
  bytes                               

  Chunk starts beyond durable offset  Rejected as a gap

  Chunk starts before offset and      Rejected
  overlaps partially                  

  Chunk extends beyond expected file  Rejected
  size                                

  Chunk ends exactly at expected size Accepted

  Chunk exceeds configured maximum    Rejected

  Upload session does not exist       Not found

  Session belongs to another agent    Rejected

  Session is STAGED                   Rejected

  Session is COMMITTED                Rejected

  Session is EXPIRED                  Rejected

  Session is SUPERSEDED               Rejected

  Session is REJECTED                 Rejected

  Session expired but not yet cleaned Rejected
  up                                  

  Staging write returns an error      No durable offset advancement

  Staging write is short              No ACK; retry-safe failure

  Staging Sync fails                  No durable offset advancement

  DB offset update fails              No ACK

  DB offset update affects zero rows  No false success

  Concurrent writes to same session   Serialized or rejected without
                                      corruption

  Different sessions upload           No cross-session interference
  concurrently                        
  -----------------------------------------------------------------------

For short-write and sync-failure cases, use staging-storage decorators
that inject failure at the precise operation. Avoid mocking the entire
upload service.

### 2.4 Finalization

Package: `internal/ingestion/uploadfinalize`

  -----------------------------------------------------------------------
  Test case                           Expected result
  ----------------------------------- -----------------------------------
  Complete upload with correct hash   Transitions to STAGED

  Complete upload with incorrect hash Rejects upload

  Incomplete upload                   Cannot finalize

  Empty file                          Correctly hashes empty content

  Staging file missing                Does not stage

  Staging file shorter than expected  Does not stage

  Staging file longer than expected   Does not stage

  Staging read error                  Reports failure without corrupting
                                      state

  Session expires during finalization Cannot incorrectly transition to
                                      STAGED

  Session superseded during           Cannot incorrectly transition to
  finalization                        STAGED

  Session already STAGED              Idempotent behavior

  Session already terminal            Does not resurrect it

  Duplicate finalization requests     At most one valid transition

  Queue full                          Immediate admission rejection

  Same session already queued         Coalescing behavior is correct

  Worker shutdown with queued work    No false completion

  Worker shutdown during hashing      Cancellation and shutdown behavior
                                      are correct
  -----------------------------------------------------------------------

### 2.5 Promotion

Package: `internal/ingestion/uploadcommit`

  -----------------------------------------------------------------------
  Test case                           Expected result
  ----------------------------------- -----------------------------------
  Valid STAGED session                Object is promoted and DB commit
                                      occurs

  Object does not exist               Uploads object

  Object already exists with correct  Reuses existing object
  content                             

  Object exists with incorrect        Reports integrity failure
  content                             

  Object has correct key but          Reports integrity failure
  incorrect size                      

  S3 upload fails                     Session remains STAGED

  S3 HEAD fails transiently           Does not treat object as missing

  DB transaction fails after S3       Session remains recoverable
  upload                              

  DB commit succeeds                  Session becomes COMMITTED

  Content object already exists       Does not create duplicate content
                                      object

  Same content from different sources Reuses content object while
                                      creating appropriate logical
                                      versions

  Version already exists              Does not create duplicate logical
                                      version

  Promotion requested twice           Idempotent result

  Promotion queue full                Admission rejection

  Multiple promotions for same        No duplicate logical commit
  session                             

  Object key generation               Deterministic key for same SHA-256

  Object key for different hashes     Different key
  -----------------------------------------------------------------------

S3 and the database cannot participate in one atomic transaction. Tests
must establish that retry makes the split operation safe.

### 2.6 Recovery logic

Package: `internal/ingestion/uploadrecovery`

  -----------------------------------------------------------------------
  Test case                           Expected result
  ----------------------------------- -----------------------------------
  UPLOADING, staging size equals DB   Keeps session unchanged
  offset                              

  UPLOADING, staging size exceeds DB  Truncates uncommitted tail
  offset                              

  UPLOADING, staging size below DB    Truncates/resets according to
  offset                              recovery policy and resets DB
                                      offset

  UPLOADING, staging file missing,    Keeps session recoverable
  offset zero                         

  UPLOADING, staging file missing,    Resets offset to zero
  offset greater than zero            

  STAGED, staging file exists         Preserves STAGED

  STAGED, staging file missing        Does not silently reset to
                                      UPLOADING

  COMMITTED session                   Does not reset

  EXPIRED session                     Does not reset

  SUPERSEDED session                  Does not reset

  REJECTED session                    Does not reset

  Orphan staging file                 Removes it

  Staging entry has malformed ID      Handles safely and reports it

  Staging entry is directory or       Does not treat it as valid upload
  symlink                             file

  Repository fails during reset       Reports failure; retry remains safe

  Filesystem fails during truncation  Does not claim recovery succeeded

  Multiple recovery runs              Idempotent result
  -----------------------------------------------------------------------

### 2.7 Cleanup

Package: `internal/background/cleanup`

  -----------------------------------------------------------------------
  Test case                           Expected result
  ----------------------------------- -----------------------------------
  Expired UPLOADING session           Transitions to EXPIRED

  Unexpired UPLOADING session         Remains UPLOADING

  STAGED session past expiration      Remains STAGED

  COMMITTED session beyond grace      Becomes cleanup candidate
  period                              

  EXPIRED session beyond grace period Becomes cleanup candidate

  SUPERSEDED session beyond grace     Becomes cleanup candidate
  period                              

  REJECTED session beyond grace       Becomes cleanup candidate
  period                              

  Terminal session inside grace       Is not cleaned
  period                              

  Missing staging file                Cleanup is idempotent

  Staging removal fails               Does not mark staging deleted

  Staging removal succeeds, DB marker Retry removes idempotently and
  fails                               records marker

  Batch limit reached                 Processes bounded number of records

  Multiple batches                    Keyset pagination progresses
                                      correctly

  Worker starts                       Performs initial cleanup pass

  Worker context canceled             Stops promptly
  -----------------------------------------------------------------------

### 2.8 Reconciliation

Package: `internal/background/reconciliation`

  -----------------------------------------------------------------------
  Test case                           Expected result
  ----------------------------------- -----------------------------------
  DB object exists in S3              No discrepancy

  DB object missing from S3           Reports missing object

  S3 object has wrong size            Reports mismatch

  S3 metadata hash disagrees          Reports mismatch

  DB object key violates expected     Reports invalid key
  layout                              

  S3 object has no DB record          Reports orphan after grace period

  Recently uploaded S3 object has no  Does not report prematurely
  DB record                           

  S3 HEAD returns timeout             Operational error, not missing
                                      object

  S3 returns permission error         Operational error

  DB pagination                       Visits every record exactly once

  S3 continuation pagination          Visits every object exactly once

  Reconciliation canceled             Stops safely

  Reconciliation runs twice           Does not mutate or delete data

  Deep verification detects corrupt   Reports content integrity failure
  content                             
  -----------------------------------------------------------------------

Reconciliation is a detection mechanism, not a garbage collector. Keep
that distinction explicit in tests.

### 2.9 Other critical unit tests

-   **Credential/authentication:** correct hash comparison, invalid
    credential, expired credential, disabled agent, credential rotation
    invalidates old credential.
-   **Agent configuration:** revision ordering, applied revision
    validation, invalid JSON, maximum configuration size, source
    ownership.
-   **Admission control:** global capacity, per-agent capacity, release
    after success, release after error, release after cancellation, no
    semaphore leak.
-   **Staging filesystem:** safe file creation, no symlink following,
    regular-file enforcement, traversal resistance, idempotent removal,
    total-size accounting.
-   **Object key generation:** deterministic output and strict hash
    validation.
-   **Worker pools:** queue full, duplicate work coalescing, worker
    exit, close behavior, no work accepted after close.
-   **Agent scanner, where implemented:** stable observation generation,
    changed file detection, unchanged content behavior, symlink
    rejection, permission errors, file replacement during scanning.

## 3. Integration tests

Use real implementations wherever practical. The SQLite-backed test
helper is a good foundation: actual migrations, actual SQLite
repositories, and a file-backed database. Avoid `:memory:` for tests
requiring multiple connections or process restarts.

### 3.1 Repository integration suite

Run the same logical repository contract tests against SQLite and
PostgreSQL.

  -----------------------------------------------------------------------
  Repository                          Cases
  ----------------------------------- -----------------------------------
  Agent                               Create, retrieve, credential
                                      lookup, rotate credential, status
                                      changes, last-seen updates

  Agent config                        Create revisions, retrieve
                                      latest/applied/specific revision,
                                      update applied revision

  Source                              Create, retrieve, list by agent,
                                      toggle enabled, ownership
                                      constraints

  Upload session                      Init, resume, advance offset, mark
                                      staged, reject, expire, cleanup
                                      candidates, recovery reset

  Content object                      Insert, lookup by hash, pagination

  Ingested version                    Commit, retrieve latest, list by
                                      path, duplicate behavior
  -----------------------------------------------------------------------

Also test database-specific behavior:

-   Foreign-key enforcement.
-   Unique constraints.
-   Transaction rollback.
-   Concurrent transactions.
-   Conditional updates and rows affected.
-   Ordering and keyset pagination.
-   SQLite busy handling and PostgreSQL lock behavior.
-   Migration from an empty database.
-   Migration against an already migrated database.
-   Reopening a database after clean close.

Passing SQLite tests does not prove PostgreSQL correctness. SQLite and
PostgreSQL differ in locking, transaction, and concurrency behavior.
PostgreSQL needs its own integration run.

### 3.2 Upload initialization integration

Use the real upload-start service, real SQLite or PostgreSQL
repositories, real database constraints, and real agent/source records.

Cases:

1.  Create a new observation.
2.  Retry the same observation.
3.  Submit an older generation.
4.  Submit a newer generation with unchanged content.
5.  Submit a newer generation with changed content.
6.  Initialize when matching content is already committed.
7.  Initialize while another request for the same path runs
    concurrently.
8.  Initialize while the source is disabled.
9.  Initialize using another agent's source.
10. Verify failed transactions leave no partial session state.

Inspect final database state, not only the service response.

### 3.3 Chunk upload integration

Use the real upload-chunk service, repository, staging filesystem, and
file descriptors/`Sync()`.

Cases:

1.  Upload a file in multiple chunks.
2.  Retry the last chunk exactly.
3.  Retry a chunk with different bytes.
4.  Send a chunk with a gap.
5.  Send a partial overlap.
6.  Upload the final chunk.
7.  Attempt upload after STAGED.
8.  Attempt upload after expiration.
9.  Upload two separate sessions concurrently.
10. Upload the same session concurrently.
11. Inject staging write failure.
12. Inject staging sync failure.
13. Inject database offset update failure.
14. Verify actual staging file contents and database offset after each
    failure.

For each scenario, assert all four:

-   Staging file contents.
-   Staging file size.
-   Database `durable_offset`.
-   Service response.

### 3.4 Finalization integration

Use the real finalization service/worker, staging filesystem,
repository, and worker queue.

Cases:

1.  Upload and finalize a complete file.
2.  Finalize an empty file.
3.  Finalize a file with an incorrect hash.
4.  Finalize a missing staging file.
5.  Finalize an incomplete file.
6.  Submit duplicate finalization requests.
7.  Fill the worker queue.
8.  Shut down the worker with queued work.
9.  Shut down during active hashing.
10. Verify database state and staging file after each scenario.

### 3.5 Promotion integration

Use the real promotion service/worker, staging filesystem, database, and
S3-compatible object storage (MinIO is suitable for repeatable tests).

Cases:

1.  Upload, finalize, and promote a complete file.
2.  Promote content that already exists.
3.  Promote two logical files with identical content.
4.  Inject S3 upload failure.
5.  Inject S3 HEAD failure.
6.  Inject DB transaction failure after object upload.
7.  Retry after DB failure.
8.  Verify existing object is reused.
9.  Verify content object and ingested version records.
10. Verify session becomes COMMITTED only after DB transaction succeeds.
11. Corrupt an existing object and retry promotion.
12. Run two promotions for the same session concurrently.

Important end-to-end assertion:

``` text
COMMITTED
    implies
verified content object exists
    and
corresponding ingested version exists
```

### 3.6 Recovery integration

Use real repositories and real staging storage.

Cases:

1.  Valid upload session with matching file and offset.
2.  Upload session with extra staging bytes.
3.  Upload session whose file is shorter than durable offset.
4.  Upload session whose staging file is missing.
5.  STAGED session.
6.  Terminal sessions.
7.  Orphan staging files.
8.  Run recovery and inspect database/filesystem.
9.  Run recovery again and confirm idempotence.

### 3.7 Cleanup integration

Use the real database and filesystem.

Cases:

1.  Create expired and unexpired uploads.
2.  Create terminal sessions inside and outside grace period.
3.  Run cleanup.
4.  Verify expiration transitions.
5.  Verify only eligible staging files are removed.
6.  Inject filesystem removal failure.
7.  Inject DB marker failure after removal.
8.  Restart cleanup worker and retry.
9.  Create enough candidates to require multiple batches.
10. Verify pagination does not skip or repeatedly process records.

### 3.8 Reconciliation integration

Use real database and MinIO.

Cases:

1.  Create valid DB record and S3 object.
2.  Remove S3 object externally.
3.  Change object metadata.
4.  Upload an orphan object.
5.  Simulate an object too new for orphan reporting.
6.  Inject S3 timeout.
7.  Inject database failure.
8.  Test pagination across multiple pages.
9.  Run reconciliation twice.
10. Verify it never deletes an object or changes committed records.

### 3.9 Server lifecycle integration

Use a real gRPC server and actual background workers.

Cases:

1.  Start server with valid dependencies.
2.  Verify gRPC accepts authenticated requests.
3.  Start workers and verify initial passes.
4.  Cancel server context.
5.  Perform graceful shutdown.
6.  Shutdown while finalization is active.
7.  Shutdown while promotion is active.
8.  Shutdown while cleanup is active.
9.  Shutdown while reconciliation is active.
10. Verify database and staging storage are not closed while dependent
    workers still use them.
11. Restart and verify recovery runs before normal processing resumes.

Individually correct workers can still be wired together incorrectly.
Lifecycle integration tests catch those errors.

## 4. Failure-model tests

A failure-model test should specify:

-   Initial system state.
-   Operation in progress.
-   Exact failure point.
-   What may have persisted.
-   What the agent/operator observes.
-   What recovery must do.
-   Final state that must hold.

### 4.1 Upload initialization failures

  -----------------------------------------------------------------------
  ID                      Failure scenario        Expected behavior after
                                                  recovery
  ----------------------- ----------------------- -----------------------
  FI-01                   Process crashes before  No partial upload
                          initialization          session
                          transaction             

  FI-02                   Process crashes during  Transaction rolls back
                          initialization          
                          transaction             

  FI-03                   Transaction commits but Retry returns existing
                          response is lost        logical operation

  FI-04                   Two identical           No conflicting
                          initialization requests duplicate active
                          race                    sessions

  FI-05                   Older generation        Older observation
                          arrives after newer     cannot replace newer
                          generation              state

  FI-06                   New generation arrives  Old session is
                          while previous upload   superseded or reused
                          is active               according to content
                                                  identity rules

  FI-07                   Database unavailable    No false success
                          during initialization   

  FI-08                   Agent credential        Request no longer
                          revoked during          authorized cannot
                          initialization          create a session
  -----------------------------------------------------------------------

Define the authorization boundary for FI-08 carefully. A request already
authenticated may complete according to request-level authorization
semantics; revocation does not automatically cancel in-flight RPCs.

### 4.2 Chunk durability failures

  -----------------------------------------------------------------------
  ID                      Failure point           Expected recovery
  ----------------------- ----------------------- -----------------------
  FC-01                   Before staging write    Retry from previous
                                                  durable offset

  FC-02                   During staging write    Unacknowledged bytes
                                                  are not trusted

  FC-03                   Short staging write     No durable offset
                                                  advancement

  FC-04                   After staging write,    No ACK; recovery
                          before Sync             reconciles file against
                                                  DB

  FC-05                   Sync returns error      No ACK and no DB offset
                                                  advancement

  FC-06                   After successful Sync,  Recovery truncates
                          before DB update        bytes beyond DB durable
                                                  offset

  FC-07                   During DB offset        Transaction commits or
                          transaction             rolls back atomically

  FC-08                   DB update commits,      Agent retries exact
                          before RPC response     chunk; retry is
                                                  idempotent

  FC-09                   RPC response is lost    Agent resumes from
                                                  server-authoritative
                                                  offset

  FC-10                   Process crashes         Acknowledged bytes
                          immediately after ACK   survive normal process
                                                  restart

  FC-11                   Disk becomes full       No false durable
                          during write            progress

  FC-12                   Disk becomes full       No ACK
                          during Sync             

  FC-13                   File permissions change Operation fails safely
                          during upload           

  FC-14                   Staging file replaced   Operation detects
                          or removed externally   inconsistency; no
                                                  unsafe access

  FC-15                   Same session receives   No overlapping writes
                          concurrent chunk        or offset corruption
                          requests                

  FC-16                   Different sessions      New work rejected
                          exhaust global capacity without capacity leak

  FC-17                   One agent exhausts its  Other agents retain
                          capacity                permitted capacity

  FC-18                   Client retries after    Client reconciles with
                          server-side offset      server response, not
                          reset                   assumed local progress
  -----------------------------------------------------------------------

FC-10 is non-negotiable: if the server ACKs a chunk, a normal process
restart must not lose that acknowledged chunk.

A process kill tests application-crash behavior. It does not prove
power-loss durability or storage-hardware guarantees. Those require
separate filesystem or VM-level testing.

### 4.3 Finalization failures

  ------------------------------------------------------------------------
  ID                      Failure scenario        Expected behavior
  ----------------------- ----------------------- ------------------------
  FF-01                   Crash before hash       Session remains
                          calculation             recoverable as UPLOADING

  FF-02                   Crash during hash       Session is not
                          calculation             incorrectly marked
                                                  STAGED

  FF-03                   Crash after hash        Retry finalization
                          completes, before DB    
                          transition              

  FF-04                   DB transition fails     Session remains eligible
                                                  for retry

  FF-05                   DB transition commits,  Subsequent finalization
                          response is lost        does not
                                                  duplicate/corrupt state

  FF-06                   Staging file changes    Finalization cannot
                          during hashing          stage incorrect content

  FF-07                   File size differs from  Reject or fail
                          expected size           finalization

  FF-08                   Hash differs from       Reject according to
                          expected hash           protocol

  FF-09                   Session expires while   Worker must not stage
                          queued                  expired session

  FF-10                   Worker shuts down       No false success;
                          during hashing          retry/recovery safe

  FF-11                   Queue is full           Admission rejected; no
                                                  untracked accepted work

  FF-12                   Duplicate work          Coalescing/idempotency
                          submitted repeatedly    prevents harmful
                                                  duplicate processing
  ------------------------------------------------------------------------

Pay particular attention to FF-06. Ensure staging content cannot be
changed by another writer during hashing, or ensure the finalizer
detects the change.

### 4.4 Promotion failures

  -----------------------------------------------------------------------
  ID                      Failure scenario        Expected behavior
  ----------------------- ----------------------- -----------------------
  FP-01                   Crash before S3 upload  Session remains STAGED

  FP-02                   S3 upload fails halfway Retry safely

  FP-03                   S3 upload succeeds,     Retry discovers and
                          process crashes before  verifies existing
                          DB transaction          object

  FP-04                   S3 upload succeeds, DB  Session remains STAGED
                          transaction fails       

  FP-05                   DB transaction commits, Session is COMMITTED;
                          process crashes before  retry is harmless
                          worker reports success  

  FP-06                   Existing object has     Reuse it
                          correct content         

  FP-07                   Existing object has     Report integrity
                          wrong content           failure; never silently
                                                  reuse

  FP-08                   S3 HEAD times out       Do not assume object is
                                                  absent

  FP-09                   S3 becomes unavailable  Preserve STAGED state
                          after upload            and retry later

  FP-10                   DB becomes unavailable  Preserve recoverability
                          after upload            

  FP-11                   Two workers promote     No duplicate logical
                          same session            commit

  FP-12                   Two sessions contain    One content object,
                          identical content       multiple appropriate
                                                  version records

  FP-13                   Object metadata         Detect and fail safely
                          inconsistent            

  FP-14                   Staging file disappears Fail without false
                          before promotion        committed version

  FP-15                   Shutdown occurs during  No false commit;
                          S3 upload               subsequent retry is
                                                  safe
  -----------------------------------------------------------------------

Test FP-03 and FP-04 using a real S3-compatible store and a repository
decorator that fails the DB commit. This reproduces a realistic
cross-system failure.

### 4.5 Recovery failures

  -----------------------------------------------------------------------
  ID                      Failure scenario        Expected behavior
  ----------------------- ----------------------- -----------------------
  FR-01                   Server crashes during   Next recovery run is
                          recovery                safe

  FR-02                   Recovery truncates      Next run reconciles
                          staging file, then      file and DB again
                          crashes before DB reset 

  FR-03                   Recovery resets DB      Next run does not
                          offset, then crashes    corrupt valid data

  FR-04                   Recovery cannot open    Startup fails or
                          staging directory       reports explicit
                                                  unrecovered state; no
                                                  false readiness

  FR-05                   Recovery cannot         Does not silently
                          enumerate staging       assume there are no
                          entries                 orphans

  FR-06                   Recovery encounters     Does not follow it
                          symlink                 

  FR-07                   Recovery encounters     Does not delete
                          unexpected filename     arbitrary files

  FR-08                   Recovery encounters DB  Remaining sessions
                          failure halfway through retry safely
                          batch                   

  FR-09                   Recovery runs twice     Same final state

  FR-10                   Recovery encounters     Does not reset it to
                          STAGED session with     UPLOADING
                          missing staging data    

  FR-11                   Recovery runs while     Prevented by startup
                          normal workers are      ordering or explicit
                          active                  coordination
  -----------------------------------------------------------------------

The current architecture assumes a single server process. Recovery
should complete before normal ingestion workers accept work unless
explicit coordination is implemented.

### 4.6 Cleanup failures

  -----------------------------------------------------------------------
  ID                      Failure scenario        Expected behavior
  ----------------------- ----------------------- -----------------------
  FCU-01                  Crash before removing   Retry cleanup
                          staging file            

  FCU-02                  Crash after file        Retry removal
                          removal, before DB      idempotently, then mark
                          marker                  

  FCU-03                  DB marker fails after   Candidate remains
                          successful removal      retryable

  FCU-04                  Staging removal fails   Do not mark deleted

  FCU-05                  DB expiration update    Session remains
                          fails                   eligible for expiration
                                                  retry

  FCU-06                  Cleanup batch partially Next batch/run
                          succeeds                continues safely

  FCU-07                  Cleanup encounters      Does not remove active
                          active upload           staging data

  FCU-08                  Cleanup encounters      Does not remove data
                          STAGED upload           required for promotion

  FCU-09                  Cleanup runs repeatedly No harmful side effects

  FCU-10                  Process shuts down      Next run safely resumes
                          during cleanup          
  -----------------------------------------------------------------------

### 4.7 Reconciliation failures

  -----------------------------------------------------------------------
  ID                      Failure scenario        Expected behavior
  ----------------------- ----------------------- -----------------------
  FRG-01                  S3 HEAD timeout         Operational error, not
                                                  missing object

  FRG-02                  S3 permission denied    Operational error

  FRG-03                  S3 listing fails        No false conclusion
                          halfway                 that remaining objects
                                                  are absent

  FRG-04                  DB pagination fails     Resume on a later run
                          halfway                 

  FRG-05                  Object uploaded but DB  Orphan grace prevents
                          transaction not         premature reporting
                          committed               

  FRG-06                  Object has no DB record Report orphan
                          beyond grace            

  FRG-07                  DB references           Report missing object
                          nonexistent object      

  FRG-08                  Object metadata         Report mismatch
                          disagrees with DB       

  FRG-09                  Object content corrupt  Deep verification
                                                  reports it

  FRG-10                  Reconciliation process  Next run is safe
                          crashes                 

  FRG-11                  Reconciliation runs     Does not modify or
                          repeatedly              delete data
  -----------------------------------------------------------------------

### 4.8 Authentication and security failures

  -----------------------------------------------------------------------
  ID                      Failure scenario        Expected behavior
  ----------------------- ----------------------- -----------------------
  FS-01                   Agent sends another     Authenticated identity
                          agent's ID              wins; client identity
                                                  is not trusted

  FS-02                   Agent requests another  Rejected
                          agent's source          

  FS-03                   Agent requests another  Rejected
                          agent's upload session  

  FS-04                   Invalid credential      Rejected before
                                                  business operation

  FS-05                   Expired credential      Rejected

  FS-06                   Rotated credential is   Old credential rejected
                          used                    

  FS-07                   Agent is disabled       New requests rejected

  FS-08                   Request omits           Rejected
                          authentication          

  FS-09                   Credential lookup       Request fails closed
                          database fails          

  FS-10                   Malformed or oversized  Rejected without
                          RPC                     excessive resource
                                                  consumption

  FS-11                   Path traversal attempt  Cannot escape
                                                  configured
                                                  source/staging boundary

  FS-12                   Symlink replacement     Cannot follow
                          race                    attacker-controlled
                                                  link outside permitted
                                                  directory

  FS-13                   Staging directory       Recovery/cleanup
                          contains malicious      operate only on valid
                          entries                 expected entries

  FS-14                   S3 object key           Object key remains
                          manipulated through     server-generated and
                          input                   deterministic
  -----------------------------------------------------------------------

### 4.9 Operational and resource failures

  -----------------------------------------------------------------------
  ID                      Failure scenario        Expected behavior
  ----------------------- ----------------------- -----------------------
  FO-01                   Staging disk is full    New writes fail without
                                                  false ACK

  FO-02                   Staging directory       Writes fail safely
                          becomes read-only       

  FO-03                   Database unavailable    New DB-dependent
                                                  operations fail

  FO-04                   Database connection     Requests fail or wait
                          pool exhausted          within bounded limits

  FO-05                   S3 unavailable          Promotion remains
                                                  retryable

  FO-06                   Worker queue fills      Admission rejects
                                                  immediately

  FO-07                   Worker panics           Recovery/supervision
                                                  prevents silent loss of
                                                  service

  FO-08                   Server receives SIGTERM Graceful shutdown
                                                  within configured
                                                  timeout

  FO-09                   Shutdown timeout        No unsafe resource
                          expires                 close while workers
                                                  still use resources

  FO-10                   Agent disconnected for  Server retains
                          extended period         recoverable state
                                                  according to expiration
                                                  policy

  FO-11                   Agent reconnects after  Reconciles local state
                          server restart          with
                                                  server-authoritative
                                                  offset

  FO-12                   Clock moves             Expiration and
                          forward/backward        grace-period logic
                                                  behaves predictably

  FO-13                   Large number of expired Cleanup remains bounded
                          sessions                in memory and execution
                                                  time

  FO-14                   Large number of objects Reconciliation remains
                                                  bounded and paginated
  -----------------------------------------------------------------------

Inject a clock into time-sensitive services where practical. Avoid
correctness tests that sleep for real minutes.

## 5. Magnetar invariants

An invariant is a property that must remain true regardless of valid
operation sequences, retries, crashes, concurrency, or recovery.

Keep these in a document such as `docs/reliability/invariants.md`.
Assign stable IDs and reference them from tests.

### 5.1 Identity and ownership

**INV-001 --- Agent identity comes from authentication.**\
The server derives agent identity from the authenticated principal,
never trusts client-supplied `agent_id`.

**INV-002 --- Source ownership is enforced.**\
An agent may operate only on sources assigned to it.

**INV-003 --- Upload ownership is enforced.**\
An agent may access only upload sessions belonging to its authorized
sources and identity.

**INV-004 --- File identity is stable.**\
A logical file is identified by `(source_id, relative_path)`.

**INV-005 --- Observation generations are monotonic.**\
A lower observation generation must never replace a higher accepted
generation. Generation gaps are allowed; rollback is not.

**INV-006 --- Content identity is independent of logical file
identity.**\
Content is identified by SHA-256 and size according to the
content-object uniqueness contract. Different logical files may refer to
the same content object.

### 5.2 Upload protocol

**INV-007 --- Only UPLOADING sessions accept chunks.**\
STAGED and terminal sessions cannot receive more chunk data.

**INV-008 --- Durable offset is authoritative.**\
The server database's durable offset is the authoritative progress
reported to the agent.

**INV-009 --- Durable offset never advances before staging
durability.**\
The staging write and required sync complete before committing the new
durable offset.

**INV-010 --- ACK implies durable progress.**\
If the server acknowledges a chunk, the corresponding bytes must be
recoverable after a normal process restart.

**INV-011 --- Offset is bounded.**\
For an upload session: `0 <= durable_offset <= expected_size`.

**INV-012 --- No gaps.**\
A newly accepted chunk begins at the current durable offset.

**INV-013 --- Retries are idempotent.**\
An exact retry of an accepted chunk cannot corrupt data or incorrectly
advance progress.

**INV-014 --- Conflicting retries are rejected.**\
A retry with different bytes at an already accepted range cannot
silently overwrite data.

**INV-015 --- Partial overlaps are rejected.**\
The protocol does not accept ambiguous partial-overlap writes.

**INV-016 --- Session size is fixed.**\
A session cannot receive more bytes than its declared expected size.

**INV-017 --- Admission is bounded.**\
The server cannot accept unlimited concurrent upload work or unbounded
queued work.

### 5.3 Finalization

**INV-018 --- STAGED implies complete content.**\
A session becomes STAGED only after complete staging content is verified
against expected size and SHA-256.

**INV-019 --- Invalid content is never promoted.**\
A size or hash mismatch cannot proceed to promotion.

**INV-020 --- Finalization is idempotent.**\
Repeated finalization cannot create invalid transitions or duplicate
logical results.

**INV-021 --- Terminal sessions are never resurrected.**\
EXPIRED, SUPERSEDED, REJECTED, and COMMITTED sessions cannot return to
UPLOADING or STAGED.

### 5.4 Content storage and commit

**INV-022 --- Object keys are deterministic.**\
The server generates object keys from content hash, not untrusted agent
input.

**INV-023 --- Existing objects are verified before reuse.**\
An object is not trusted merely because its key matches.

**INV-024 --- COMMITTED implies a verified object exists.**\
The database cannot claim a committed version unless the corresponding
object has been successfully verified.

**INV-025 --- COMMITTED implies a logical version exists.**\
A committed upload has its corresponding ingested-version record.

**INV-026 --- Content objects are deduplicated.**\
Identical content does not create multiple logical content-object
records where the uniqueness contract says they represent the same
object.

**INV-027 --- Logical versions are preserved.**\
Physical content deduplication does not erase distinct logical file
observations that the product must retain.

**INV-028 --- Database commit is atomic.**\
The content-object record, ingested-version record, and session
transition commit together in the relevant database transaction.

**INV-029 --- Promotion is retry-safe.**\
If S3 succeeds but the DB transaction fails, retry safely discovers and
verifies the existing object.

### 5.5 Recovery

**INV-030 --- Recovery reconciles file size with durable offset.**\
For UPLOADING sessions, staging file and database offset are reconciled
according to the recovery policy.

**INV-031 --- Recovery never trusts uncommitted bytes.**\
Bytes beyond database durable offset are not treated as acknowledged
progress.

**INV-032 --- Recovery does not reset STAGED sessions.**\
A STAGED session is not an ordinary incomplete upload. Missing staging
data is an integrity/recovery problem, not permission to silently
restart it.

**INV-033 --- Orphan cleanup is constrained.**\
Recovery removes only recognized staging entries without a corresponding
DB session. It never follows symlinks or removes arbitrary entries.

**INV-034 --- Recovery is idempotent.**\
Repeated recovery converges to the same valid state.

**INV-035 --- Recovery precedes normal processing.**\
Normal upload/background workers do not race startup recovery unless
explicit coordination exists.

### 5.6 Cleanup

**INV-036 --- UPLOADING expiration is conditional.**\
Only eligible expired UPLOADING sessions may transition to EXPIRED.

**INV-037 --- STAGED sessions are protected from expiration cleanup.**\
STAGED sessions remain available for promotion.

**INV-038 --- Terminal staging cleanup respects grace periods.**\
Terminal session staging data is not removed before the configured grace
period.

**INV-039 --- File removal precedes deletion marker.**\
The staging-deleted marker is recorded only after filesystem removal
succeeds.

**INV-040 --- Cleanup is retry-safe.**\
A failed cleanup step can be repeated safely.

**INV-041 --- Cleanup is bounded.**\
Cleanup uses bounded batches and does not load unbounded sessions into
memory.

### 5.7 Reconciliation

**INV-042 --- Reconciliation is observational.**\
Current reconciliation detects/reports discrepancies; it does not delete
S3 objects or alter committed data.

**INV-043 --- Transient storage failures are not missing objects.**\
Timeouts, permission errors, and transient S3 failures are not
interpreted as object absence.

**INV-044 --- Orphan detection observes a grace period.**\
Recently uploaded objects are not prematurely classified as orphans
while promotion may still be in progress.

**INV-045 --- Reconciliation is repeatable.**\
Repeated runs do not change underlying data.

**INV-046 --- Pagination is complete.**\
A successful full pass covers all database records and relevant S3
objects across all pages.

### 5.8 Security and resource limits

**INV-047 --- Credentials are never stored in plaintext.**\
Only a verifier/hash is stored. Plaintext credentials do not appear in
logs.

**INV-048 --- Credential rotation invalidates the previous
credential.**\
After rotation commits, the old credential cannot authenticate new
requests.

**INV-049 --- Filesystem operations stay inside the staging boundary.**\
Untrusted names, paths, and symlinks cannot access paths outside the
configured directory.

**INV-050 --- Resource usage is bounded.**\
Worker counts, queue sizes, active upload sessions, chunk sizes, and
staging storage consumption are bounded by configured limits.

**INV-051 --- Failure does not bypass authorization.**\
Repository or storage failures never result in fail-open authorization.

**INV-052 --- Shutdown respects resource ownership.**\
The database and staging storage are not closed while workers or RPC
handlers can still use them.

## 6. Group invariants into test suites

  -----------------------------------------------------------------------
  Test group                          Invariants
  ----------------------------------- -----------------------------------
  Agent authorization                 INV-001 to INV-003, INV-047 to
                                      INV-049, INV-051

  Observation identity                INV-004 to INV-006

  Chunk durability                    INV-007 to INV-017

  Finalization                        INV-018 to INV-021

  Promotion                           INV-022 to INV-029

  Recovery                            INV-030 to INV-035

  Cleanup                             INV-036 to INV-041

  Reconciliation                      INV-042 to INV-046

  Lifecycle and resource control      INV-050, INV-052
  -----------------------------------------------------------------------

Example: the test for "DB commit fails after successful S3 upload"
should verify:

-   Session is still STAGED.
-   No ingested version is recorded.
-   No invalid content-object record is committed.
-   S3 object remains available.
-   Retry verifies the existing S3 object.
-   Retry eventually commits exactly one logical version.
-   Session becomes COMMITTED.

One failure-model test can verify several invariants simultaneously.

## 7. Implementation programme

Do not implement everything at once. Establish the highest-value
correctness guarantees first.

### Phase 1 --- Test foundation

-   SQLite-backed repository integration helper.
-   PostgreSQL integration environment.
-   Real staging filesystem test helper.
-   S3-compatible test environment.
-   Repository decorators for controlled failure injection.
-   Test clock and deterministic test-data helpers.

### Phase 2 --- Core ingestion path

-   Upload initialization.
-   Chunk upload.
-   Finalization.
-   Promotion.
-   End-to-end upload of a real file.
-   Duplicate content and retry behavior.

### Phase 3 --- Recovery and cleanup

-   Recovery against real SQLite and staging storage.
-   Recovery against PostgreSQL.
-   Expiration and staging cleanup.
-   Cleanup retries and partial failures.
-   Restart recovery.

### Phase 4 --- Failure-model testing

-   Chunk durability boundaries.
-   Finalization crash boundaries.
-   S3/database split-failure scenarios.
-   Worker shutdown and restart.
-   Concurrent requests and worker races.
-   Disk-full and storage-unavailable scenarios.

### Phase 5 --- Reconciliation and operational reliability

-   DB/S3 consistency checks.
-   Large pagination tests.
-   Transient infrastructure failures.
-   Resource exhaustion.
-   Authentication and cross-agent isolation.
-   Graceful shutdown and restart.

## 8. Suggested test directory structure

This is an organizational target, not a requirement to create every file
immediately.

``` text
internal/
  testutil/
    sqlite.go
    postgres.go
    staging.go
    objectstore.go
    decorators.go
    clock.go

  ingestion/
    uploadstart/
      service_test.go
      integration_test.go
      failure_test.go
    uploadchunk/
      service_test.go
      integration_test.go
      failure_test.go
    uploadfinalize/
      service_test.go
      integration_test.go
      failure_test.go
    uploadcommit/
      service_test.go
      integration_test.go
      failure_test.go
    uploadrecovery/
      service_test.go
      integration_test.go
      failure_test.go

  background/
    cleanup/
      worker_test.go
      integration_test.go
      failure_test.go
    reconciliation/
      service_test.go
      integration_test.go
      failure_test.go

  server/
    lifecycle_test.go
    integration_test.go
    failure_test.go

tests/
  integration/
    ingestion_pipeline_test.go
    postgres_test.go
    server_restart_test.go
  failure/
    chunk_durability_test.go
    promotion_recovery_test.go
    worker_shutdown_test.go
    storage_failure_test.go
```

Keep existing production-package test files where appropriate. Larger
end-to-end suites can live under `tests/`.

## 9. Test execution strategy

  -----------------------------------------------------------------------
  Suite                   Dependencies            When to run
  ----------------------- ----------------------- -----------------------
  Unit                    None                    Every change

  SQLite integration      File-backed SQLite      Every change

  Filesystem integration  Real temporary          Every change
                          filesystem              

  PostgreSQL integration  PostgreSQL instance     CI and before releases

  S3 integration          MinIO or compatible     CI and before releases
                          store                   

  Failure model           Real components plus    CI and before releases
                          injected failures       

  Process crash/restart   Separate processes      Before releases

  Stress/concurrency      Real dependencies       Before releases and
                                                  performance changes
  -----------------------------------------------------------------------

Baseline commands:

``` bash
go test ./...
go test -race ./...
```

Run external-dependency integration and failure suites separately, using
build tags or a dedicated test runner where appropriate.

The race detector is useful, but it does not prove database-level
correctness, crash safety, or filesystem durability.

## 10. Definition of done

Magnetar's ingestion pipeline is ready for a serious reliability claim
only when:

-   [ ] Every critical invariant has at least one meaningful test.
-   [ ] Every database repository has real SQLite integration coverage.
-   [ ] PostgreSQL-specific behavior is tested against real PostgreSQL.
-   [ ] The complete upload-to-commit path works with real staging and
    S3-compatible storage.
-   [ ] Every chunk durability boundary has a corresponding failure
    test.
-   [ ] S3 success followed by database failure is proven retry-safe.
-   [ ] Recovery and cleanup are proven idempotent.
-   [ ] Worker concurrency and shutdown behavior are tested.
-   [ ] Cross-agent authorization boundaries are tested.
-   [ ] Reconciliation detects inconsistencies without destructive side
    effects.
-   [ ] The race detector is clean for relevant test suites.
-   [ ] At least one process-kill-and-restart test demonstrates recovery
    of real persisted state.

Do not chase 100% coverage. A test that covers a line without verifying
a meaningful property contributes little confidence. Prefer strong
invariant and failure-model evidence over coverage dominated by mocks.

## 11. Three areas requiring particular scrutiny

### 11.1 Durability is not the same as successful function return

The chunk protocol promises that an acknowledged offset is durable. Test
that promise across process crashes and, where practical, VM-level
power-loss simulation. A process restart alone does not establish every
filesystem durability guarantee.

### 11.2 Single-process assumptions must be enforced

The current design assumes one active server process operating on a
given database and staging directory. This is a valid v0.1 constraint,
but it must be explicit and enforced operationally. Two instances
sharing SQLite, staging storage, or promotion workload could invalidate
assumptions made by process-local locks and semaphores.

### 11.3 Every asynchronous operation needs a defined owner and shutdown contract

For finalization, promotion, cleanup, and reconciliation, define:

-   Who owns the work?
-   What happens when the context is canceled?
-   What happens if the process dies?
-   Can the operation safely run again?
-   When can its dependencies be closed?

Lifecycle integration tests are essential here.

## 12. Scope boundary

This specification covers the current Magnetar M11.3 scope. It does not
introduce an outbox or webhook testing programme. Establish the existing
ingestion, recovery, cleanup, and reconciliation guarantees before
adding those features.
