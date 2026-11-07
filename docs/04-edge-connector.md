# Edge Connector Design

**Document:** `03-design/edge-connector.md`  
**Version:** 0.1  
**Status:** Proposed  
**Last Updated:** November 5, 2026

---

## 1. Purpose

This document defines the architecture and responsibilities of the Go-based Edge Connector.

The Edge Connector runs inside a customer's environment and synchronizes selected filesystem content with the central platform.

Its responsibilities include:

- Discovering files within configured directories.
- Detecting file creation, modification, deletion, and rename events.
- Maintaining local synchronization state.
- Detecting files that are still being modified.
- Calculating content hashes.
- Coordinating reliable and resumable uploads.
- Recovering from process crashes and network interruptions.
- Communicating securely with the Management Plane and Ingestion Plane.

The connector should be lightweight, resource-conscious, resilient to network failures, and capable of operating for extended periods without manual intervention.

## 2. Design Principles

The connector follows these principles:

### 2.1 Local autonomy

The connector must continue operating when the central platform is temporarily unavailable.

It should maintain its local state and resume synchronization when connectivity returns.

### 2.2 Filesystem events are advisory

Filesystem notification systems can lose events, overflow notification buffers, or behave differently across operating systems.

The connector must therefore combine event-driven discovery with periodic filesystem reconciliation.

Periodic reconciliation is the mechanism that restores correctness.

### 2.3 Durable local state

The connector uses SQLite to persist synchronization state.

A process restart must not require rediscovering every previously synchronized file or restarting every upload from zero.

### 2.4 Bounded resource consumption

File discovery, hashing, and uploads must use bounded concurrency and memory.

The connector must not load entire files into memory merely to calculate hashes or transfer content.

### 2.5 Idempotent synchronization

Repeated events, retries, and duplicate upload attempts must not create inconsistent document versions.

The connector should identify content using stable metadata and content hashes, while the platform remains authoritative for document version creation.

### 2.6 Outbound-first communication

The connector initiates connections to the platform.

The platform does not need to establish arbitrary inbound connections into customer networks.

## 3. Component Architecture

The connector is organized into logical components.

| Component | Responsibility |
|---|---|
| Filesystem Scanner | Performs initial and periodic directory scans |
| Filesystem Watcher | Receives filesystem change notifications |
| Discovery Coordinator | Deduplicates events and schedules file inspection |
| File Inspector | Collects metadata and determines file stability |
| Hashing Engine | Calculates SHA-256 content hashes |
| Local State Store | Persists synchronization state in SQLite |
| Upload Manager | Coordinates upload sessions and transfer retries |
| Platform Client | Communicates with Management and Ingestion Planes |
| Configuration Manager | Applies validated connector configuration |
| Health Reporter | Reports connector health and synchronization metrics |

### 3.1 Component relationships

```mermaid
flowchart TD
    FS[Configured Filesystem Directories]

    subgraph Connector[Go Edge Connector]
        FW[Filesystem Watcher]
        SC[Periodic Scanner]
        DC[Discovery Coordinator]
        FI[File Inspector]
        HE[Hashing Engine]
        DB[(SQLite State Store)]
        UM[Upload Manager]
        PC[Platform Client]
        CM[Configuration Manager]
        HR[Health Reporter]

        FW --> DC
        SC --> DC
        DC --> FI
        FI --> HE
        FI <--> DB
        HE --> DB
        DB --> UM
        UM <--> DB
        UM --> PC
        CM --> DB
        HR --> DB
    end

    FS --> FW
    FS --> SC

    PC <--> MP[Management Plane]
    PC <--> IP[Ingestion Plane]
```

The diagram describes logical responsibilities, not necessarily separate Go processes or packages.

The initial implementation should be a single Go process with clear package boundaries.

## 4. Filesystem Discovery

### 4.1 Initial scan

When the connector starts, it loads its configuration and performs an initial scan of all configured directories.

For every discovered file, it collects:

- Canonical or normalized path.
- File size.
- Modification timestamp.
- File type or extension, where useful.
- Filesystem identity information where supported.
- Last observed metadata.
- Discovery timestamp.

The scanner must distinguish regular files from directories, symbolic links, sockets, devices, and other filesystem objects.

By default, only regular files should be eligible for synchronization.

Symbolic-link traversal should be disabled initially to avoid unexpected traversal outside configured directories.

### 4.2 Event-driven discovery

The connector uses `fsnotify` to receive filesystem notifications.

Relevant events include:

- Create.
- Write.
- Rename.
- Remove.

Events are passed to the Discovery Coordinator.

The coordinator should not immediately start hashing or uploading files for every event.

Instead, it should:

1. Normalize the path.
2. Deduplicate repeated events.
3. Schedule inspection.
4. Apply a short debounce interval where appropriate.
5. Determine whether the file is stable.
6. Compare its current state with the local database.

The debounce interval is an optimization, not a correctness mechanism.

### 4.3 Periodic reconciliation

The scanner periodically revisits configured directories.

It compares observed filesystem state against SQLite state to detect:

- Files missed by filesystem notifications.
- Files created while the connector was offline.
- Files modified without a successfully processed event.
- Files deleted or moved.
- Files that were inaccessible during earlier scans.
- Incomplete synchronization operations.

The reconciliation interval should be configurable.

An initial default might be every five minutes, subject to measurement and customer workload.

### 4.4 Discovery workflow

```mermaid
flowchart TD
    A[Filesystem Event or Periodic Scan]
    B[Normalize Path]
    C[Deduplicate Discovery Request]
    D[Inspect File Metadata]
    E{Regular File?}
    F[Ignore or Record Exclusion]
    G{File Accessible?}
    H[Retry Later]
    I[Compare With SQLite State]
    J{Metadata Changed?}
    K[Schedule Stability Check]
    L[Schedule Hashing]
    M[Persist Discovery State]

    A --> B --> C --> D --> E
    E -->|No| F
    E -->|Yes| G
    G -->|No| H
    G -->|Yes| I
    I --> J
    J -->|No| M
    J -->|Yes| K
    K --> L --> M
```

## 5. File Stability and Mutation Detection

A file may be modified while the connector is inspecting or uploading it.

For example:

1. A user creates a large PDF.
2. The filesystem emits a creation event.
3. The connector discovers the file.
4. The application continues writing to it.
5. The connector starts hashing the file.
6. The file changes during hashing.

The resulting hash may not represent a consistent version of the source file.

### 5.1 Stability detection

The connector should observe file metadata over time.

A basic strategy:

1. Inspect file size and modification time.
2. Wait for a configurable stability interval.
3. Inspect metadata again.
4. If relevant metadata changed, restart the stability interval.
5. If metadata remains unchanged, allow hashing to proceed.

Example:

```text
Observation 1:
size = 12 MB
mtime = 10:00:01

Observation 2:
size = 12 MB
mtime = 10:00:01

Result:
Candidate for hashing
```

This is a heuristic, not proof that a file will never change.

Some applications write files using temporary files and rename them after completion. Others update content without reliably changing observable metadata.

### 5.2 Hashing consistency

The hashing engine calculates SHA-256 incrementally using a streaming reader.

It must not load the entire file into memory.

A simplified Go implementation:

```go
func CalculateSHA256(path string) (string, error) {
    file, err := os.Open(path)
    if err != nil {
        return "", err
    }
    defer file.Close()

    hash := sha256.New()

    if _, err := io.Copy(hash, file); err != nil {
        return "", err
    }

    return hex.EncodeToString(hash.Sum(nil)), nil
}
```

The production implementation must additionally detect source mutation during hashing.

At minimum:

1. Collect metadata before hashing.
2. Calculate the hash.
3. Collect metadata again.
4. Compare relevant metadata.
5. Reject the result and retry if mutation is detected.

For stronger guarantees, the connector may use filesystem snapshots or platform-specific file identity and consistency mechanisms where available.

Metadata comparison alone cannot eliminate every possible race condition.

### 5.3 File identity

A path is not a permanent file identity.

Consider:

```text
/data/report.pdf
```

The file may be deleted and another file created at the same path.

The connector should distinguish:

- Path: where the file is currently located.
- Filesystem identity: information identifying the underlying file where supported.
- Content hash: identity of the observed content.
- Platform document identity: identity assigned to the logical document by the platform.

Filesystem identity is platform-dependent and must not be treated as globally unique.

Content hashes identify content, not logical documents.

The platform remains authoritative for logical document identity and document versions.

## 6. Local State Store

SQLite provides durable local state across connector restarts.

The database should use transactional updates and appropriate durability settings.

### 6.1 Initial schema

The following is a conceptual starting point, not a finalized migration.

#### `files`

Tracks files currently or previously observed.

| Column | Purpose |
|---|---|
| id | Internal local identifier |
| source_id | Configured source identifier |
| path | Observed file path |
| filesystem_identity | Optional filesystem identity |
| size | Last observed size |
| mtime_ns | Last observed modification time |
| content_hash | Last successfully calculated hash |
| last_seen_at | Last discovery timestamp |
| status | Current local synchronization status |
| created_at | First observation |
| updated_at | Last state update |

A uniqueness constraint should prevent duplicate tracking of the same source and path.

Filesystem identity may help detect rename and replacement operations, but should not be required on every platform.

#### `sync_operations`

Tracks synchronization attempts.

| Column | Purpose |
|---|---|
| id | Local operation identifier |
| file_id | Associated local file |
| content_hash | Content being synchronized |
| remote_document_id | Platform document identity, if known |
| remote_version_id | Platform version identity, if known |
| upload_session_id | Remote upload session |
| status | Operation state |
| attempt_count | Number of attempts |
| next_attempt_at | Retry eligibility |
| last_error | Last error classification |
| created_at | Operation creation |
| updated_at | Last update |

The local database must distinguish an upload operation from a file's current observed state.

A file may change while an earlier version is still uploading.

#### `connector_metadata`

Stores local connector information such as:

- Connector identity.
- Database schema version.
- Last successful reconciliation.
- Last successful management-plane synchronization.
- Local configuration version.

### 6.2 SQLite durability

The implementation should evaluate:

- WAL journal mode.
- Appropriate `synchronous` settings.
- Busy timeout.
- Transaction boundaries.
- Database file permissions.
- Backup and corruption recovery procedures.

WAL mode is a reasonable starting point for concurrent readers and a controlled writer workload.

SQLite still has one-writer-at-a-time behavior. Avoid unnecessary concurrent writes and long transactions.

## 7. Local Synchronization State Machine

A tracked file moves through synchronization states.

Initial proposed states:

```text
DISCOVERED
    |
    v
STABILIZING
    |
    v
HASHING
    |
    v
READY
    |
    v
UPLOADING
    |
    v
UPLOADED
    |
    v
CONFIRMED
```

Failure and mutation paths:

```text
STABILIZING -> RETRY_WAIT
HASHING     -> RETRY_WAIT
UPLOADING   -> RETRY_WAIT

Any pre-confirmation state -> SUPERSEDED
```

### State definitions

| State | Meaning |
|---|---|
| DISCOVERED | File has been observed |
| STABILIZING | Waiting to determine whether content is still changing |
| HASHING | Calculating a content hash |
| READY | Stable candidate ready for synchronization |
| UPLOADING | An upload session is active |
| UPLOADED | Upload transfer completed |
| CONFIRMED | Platform confirmed document-version acceptance |
| RETRY_WAIT | Waiting for a retry |
| SUPERSEDED | A newer local file state replaced this operation |

`CONFIRMED` means the platform acknowledged the committed document version, not merely that bytes were transferred.

A new content hash creates a new synchronization operation.

It must not overwrite the history of an earlier operation that may still be in progress.

### 7.1 State transition requirements

State transitions must be transactional in SQLite.

For example, the connector must not mark an operation as `CONFIRMED` until it receives a response that identifies the committed remote document version.

A network timeout after the server commits an upload creates an ambiguous outcome.

The connector should query the upload session or retry using an idempotency mechanism rather than blindly creating another document version.

## 8. Upload Coordination

The connector communicates with the Ingestion Plane to transfer file contents.

The precise HTTP API and upload-session protocol will be specified in a separate ingestion-protocol design.

The connector must support the following capabilities.

### 8.1 Upload session

An upload operation should be associated with a platform-issued upload session.

The session should identify:

- Upload session ID.
- Tenant and connector ownership.
- Target logical document.
- Expected content size.
- Expected content hash, when known.
- Expiration time.
- Upload status.

The connector must persist the session ID locally.

### 8.2 Resumable transfer

If a network connection fails during transfer, the connector should resume from the last server-confirmed position or completed part.

It must not assume that bytes written to a local socket were durably accepted by the server.

The server's acknowledged upload state is authoritative.

Multipart transfer is a possible implementation, but the exact protocol remains an open decision.

### 8.3 Streaming

File contents should be streamed from disk to the Ingestion Plane.

The connector must avoid reading entire files into memory.

The upload manager should enforce:

- Maximum concurrent uploads.
- Maximum upload size.
- Request timeouts.
- Per-source concurrency limits.
- Bounded buffering.
- Retry backoff.
- Cancellation when an operation is superseded, where safe.

### 8.4 Upload completion

The connector should consider an upload successful only after receiving a durable server-side completion acknowledgement.

That acknowledgement should include the remote document and document-version identifiers.

The connector then commits the local operation as `CONFIRMED`.

## 9. Concurrency and Backpressure

The connector may handle thousands of discovered files.

Unbounded goroutines are not an acceptable design.

The implementation should use bounded worker pools or semaphores.

Separate resource limits should exist for:

- Filesystem inspection.
- Hashing.
- Uploads.

Hashing and uploading compete for disk I/O and network resources.

A connector configured to hash hundreds of large files concurrently may degrade the customer's production workload.

Initial configurable limits should include:

| Setting | Purpose |
|---|---|
| `max_scan_workers` | Concurrent filesystem inspection |
| `max_hash_workers` | Concurrent hashing |
| `max_upload_workers` | Concurrent uploads |
| `max_upload_size` | Maximum eligible file size |
| `reconciliation_interval` | Periodic scan frequency |
| `stability_interval` | Time between stability observations |
| `max_retries` | Maximum retry attempts |
| `retry_backoff_max` | Maximum retry delay |

Defaults should be conservative and benchmarked against realistic customer environments.

The connector should expose queue depth and resource usage so that operators can identify local bottlenecks.

## 10. Retry and Recovery

The connector must tolerate:

- Platform unavailability.
- DNS failures.
- Network interruption.
- Upload timeouts.
- Process termination.
- Machine restart.
- SQLite busy conditions.
- Source file deletion.
- Source file mutation.
- Expired upload sessions.

### 10.1 Retry classification

Errors should be classified into categories.

| Error | Expected handling |
|---|---|
| Temporary network failure | Retry |
| Platform unavailable | Retry with backoff |
| Upload session expired | Reconcile or create a new session |
| File permission denied | Record and retry after a suitable interval |
| File deleted | Apply configured deletion policy |
| File changed during hashing | Restart stability inspection |
| File exceeds configured size | Mark excluded |
| Invalid configuration | Stop affected operation and report |
| Authentication failure | Refresh credentials or report |
| Authorization failure | Do not retry indefinitely |

Use exponential backoff with jitter.

Retry scheduling must be persisted so that process restarts do not reset every retry to an immediate attempt.

### 10.2 Restart recovery

On startup:

1. Load connector identity and configuration.
2. Open and validate SQLite.
3. Find interrupted synchronization operations.
4. Reconcile active upload sessions with the platform.
5. Resume eligible uploads.
6. Requeue incomplete hashing and discovery operations.
7. Perform filesystem reconciliation.
8. Resume normal event-driven operation.

The connector must not assume that its last persisted local state exactly matches the platform's state.

The platform is authoritative for committed document versions and upload-session status.

## 11. File Lifecycle

The connector must eventually define how source file lifecycle events affect remote documents.

Relevant events include:

- File creation.
- File modification.
- File deletion.
- File rename.
- File movement between configured directories.
- Source directory removal.
- Loss of filesystem access.

### 11.1 Deletion policy

A local file disappearing does not necessarily mean the corresponding remote document should be deleted immediately.

The connector should distinguish:

- A confirmed deletion.
- A temporary inaccessible path.
- A rename or move.
- A directory that could not be scanned.
- A file that was excluded by configuration.

Deletion propagation must be governed by explicit configuration and platform policy.

The initial implementation should not permanently delete remote documents solely because one scan failed to find them.

### 11.2 Rename and move

Where filesystem identity is available, the connector may correlate a rename or move with an existing tracked file.

Where identity is unavailable or ambiguous, the connector should treat the event conservatively and rely on content and platform reconciliation.

The logical document identity policy will be defined separately.

## 12. Security

The connector operates inside customer environments and may access sensitive files.

Security requirements include:

### 12.1 Filesystem access

- Run under a dedicated operating-system identity.
- Grant access only to configured directories.
- Avoid unnecessary root privileges.
- Prevent path traversal outside configured sources.
- Treat symbolic links conservatively.
- Avoid logging file contents or sensitive document metadata unnecessarily.

### 12.2 Platform authentication

- Use authenticated outbound connections.
- Authenticate the connector using its registered identity.
- Use mTLS for platform communication.
- Support certificate rotation and revocation.
- Validate server certificates.
- Do not embed long-lived shared credentials in configuration files.

mTLS establishes peer identity; the platform must still enforce authorization for every connector operation.

### 12.3 Local state protection

- Restrict SQLite file permissions.
- Protect stored credentials and tokens.
- Avoid writing secrets into logs.
- Define local database backup and deletion behavior.
- Protect upload-session metadata against unauthorized local modification.

### 12.4 Untrusted filesystem content

File paths, names, extensions, and metadata must be treated as untrusted input.

The connector should enforce path normalization and configured directory boundaries before opening or uploading a file.

## 13. Observability

The connector should expose structured logs and operational metrics.

### 13.1 Metrics

Suggested metrics:

| Metric | Description |
|---|---|
| `connector_files_discovered_total` | Total discovered files |
| `connector_files_excluded_total` | Files excluded by policy |
| `connector_files_pending` | Files awaiting synchronization |
| `connector_hash_duration_seconds` | Hashing duration |
| `connector_hash_bytes_total` | Total bytes hashed |
| `connector_upload_bytes_total` | Total bytes uploaded |
| `connector_upload_duration_seconds` | Upload duration |
| `connector_upload_failures_total` | Failed upload attempts |
| `connector_active_uploads` | Current upload concurrency |
| `connector_reconciliation_duration_seconds` | Scan duration |
| `connector_reconciliation_errors_total` | Scan errors |
| `connector_local_db_errors_total` | SQLite failures |

### 13.2 Logging

Logs should include:

- Connector ID.
- Source ID.
- Local operation ID.
- Remote upload session ID, when available.
- Error classification.
- Retry attempt.
- Operation duration.

Avoid logging sensitive absolute paths or document contents unless explicitly enabled for diagnostics.

## 14. Testing Strategy

Testing must cover both normal behavior and failure recovery.

### 14.1 Unit tests

- Path normalization.
- File eligibility rules.
- Metadata comparison.
- State transitions.
- Retry scheduling.
- Hash calculation.
- Error classification.
- Configuration validation.

### 14.2 Integration tests

- Initial directory scan.
- Filesystem event handling.
- Event deduplication.
- Periodic reconciliation.
- SQLite persistence across restart.
- Upload session creation.
- Upload completion.
- Resumable upload behavior.
- Configuration updates.

### 14.3 Failure tests

| Scenario | Expected behavior |
|---|---|
| Connector killed during hashing | Hashing is retried after restart |
| Connector killed during upload | Upload is reconciled and resumed |
| Network lost during transfer | Retry without creating an inconsistent document version |
| File changes during hashing | Hash result is rejected and recalculated |
| File deleted during upload | Operation is reconciled or superseded |
| Filesystem event lost | Periodic reconciliation discovers the change |
| SQLite temporarily busy | Operation retries without corrupting state |
| Upload session expires | Connector obtains a valid session |
| Platform unavailable for hours | Local state is retained and synchronization resumes |
| Source directory becomes inaccessible | No mass deletion is propagated |
| Duplicate filesystem events | Only one effective synchronization operation is scheduled |

### 14.4 Performance tests

Measure:

- Files discovered per second.
- Metadata inspection throughput.
- Hashing throughput for different file sizes.
- CPU and memory consumption.
- Disk I/O impact.
- Upload throughput.
- Performance under large numbers of small files.
- Performance under a small number of very large files.
- Recovery time after a prolonged network outage.

The connector should be benchmarked on constrained customer hardware, not only developer machines.

## 15. Initial Implementation Scope

The first implementation should focus on a narrow, reliable synchronization path.

### Included

- Linux filesystem support.
- Configured directory scanning.
- fsnotify-based discovery.
- Periodic reconciliation.
- SQLite state persistence.
- File stability checks.
- Streaming SHA-256 hashing.
- Bounded worker pools.
- Basic upload coordination.
- Retry and restart recovery.
- Structured logs and metrics.

### Deferred

- Cross-platform filesystem abstraction.
- Advanced filesystem snapshot integration.
- Sophisticated rename correlation.
- Content deduplication across tenants.
- Local compression and transformation.
- Configurable file filtering language.
- Complex bandwidth scheduling.
- Peer-to-peer synchronization.

These features should be introduced only when actual requirements justify them.

## 16. Open Design Questions

| ID | Question |
|---|---|
| EC-001 | Which filesystem platforms must V1 support? |
| EC-002 | What should the default reconciliation interval be? |
| EC-003 | What stability interval should be used by default? |
| EC-004 | How should the connector handle files modified during upload? |
| EC-005 | Should filesystem identity be used for rename correlation? |
| EC-006 | What are the default file-size and upload limits? |
| EC-007 | How should source deletions propagate to remote documents? |
| EC-008 | Should the connector support configurable ignore patterns? |
| EC-009 | What upload protocol will support resumable transfers? |
| EC-010 | How will upload sessions be reconciled after ambiguous network failures? |
| EC-011 | How should SQLite corruption be detected and recovered? |
| EC-012 | How should certificate renewal work when the Management Plane is unavailable? |
| EC-013 | What is the policy for files that remain inaccessible? |
| EC-014 | Should the connector support filesystem snapshots in a later version? |
| EC-015 | What resource limits should be enforced by default? |

## 17. Design Decisions and Constraints

The following decisions are proposed for V1:

1. The connector is implemented in Go.
2. SQLite stores durable local synchronization state.
3. fsnotify provides event-driven discovery.
4. Periodic reconciliation is mandatory.
5. Only regular files are synchronized initially.
6. Files are hashed incrementally using SHA-256.
7. File stability is checked before hashing.
8. Hashing and uploads use bounded concurrency.
9. Uploads are streamed rather than buffered entirely in memory.
10. The platform remains authoritative for committed document versions.
11. Upload retries must be idempotent or reconciled against server state.
12. Deletion propagation is conservative by default.
13. The initial deployment is a single connector process.

These are proposed implementation constraints, not claims that every edge case has been solved.

## 18. Next Document

**Next:** `03-design/ingestion-protocol.md`

The next document will define the communication contract between the Edge Connector and Ingestion Plane, including:

- Upload session lifecycle.
- HTTP upload endpoints.
- Streaming and multipart transfer.
- Resumable upload semantics.
- Idempotency keys.
- Checksum verification.
- Upload completion and commit semantics.
- Authentication and authorization.
- Error responses and retry behavior.

The protocol must explicitly address the boundary between successfully transferring bytes and durably committing a document version.