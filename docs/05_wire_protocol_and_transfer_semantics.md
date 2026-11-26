# 05 — Wire Protocol and Transfer Semantics

## 1. Transport & Communication Topology

The agent and central server communicate over gRPC over TLS (TCP 443), initiating connections outbound from the agent:

- **Ingestion RPCs:** File ingestion uses unary RPCs: `OpenOrResumeUpload`, `UploadChunk`, and `FinalizeUpload`. (`GetUploadStatus` is dropped; use `OpenOrResumeUpload` and an idempotent, pollable `FinalizeUpload`.)
- **Control / Heartbeat / Config:** Outbound polling for heartbeat and configuration replaces the persistent bidirectional management stream. Every RPC re-checks authorization, and the revocation propagation bound equals the poll interval.

---

## 2. Durable Resume and Progress Semantics

The protocol distinguishes:

1. Chunk bytes written and `fsync`ed to the server-side staging file under per-session write serialization (`UploadChunk`).
2. `durable_offset` committed in PostgreSQL after staging `fsync` (restarting cleanly from offset `0` if the staging file is missing or corrupt).
3. Complete staged file verified against expected size and full SHA-256 (`FinalizeUpload`, transitioning session to `STAGED`).
4. Single-owner (PostgreSQL advisory lock) idempotent promotion to object storage with immutability/checksum/size verification and ledger commit in `ingested_versions` (`COMMITTED`), respecting observation generation ordering.

Rules:
- The agent advances its resume offset based on the server's acknowledged `durable_offset` (or restarts from `0` if staging was missing or corrupt).
- Per-chunk checksums and a separate `idempotency_key` field are dropped for v0.1; the final full-file SHA-256 check is the integrity safety net, and the natural key is `(source_id, rel_path, content_sha256, size_bytes)`.
- Because `FinalizeUpload` is idempotent and pollable, the agent can retry or poll `FinalizeUpload` while promotion completes rather than re-uploading the entire file.

---

## 3. Ingestion RPC Semantics

The v0.1 ingestion protocol consists of three unary RPCs:

```protobuf
rpc OpenOrResumeUpload(OpenOrResumeUploadRequest)
    returns (OpenOrResumeUploadResponse);
rpc UploadChunk(UploadChunkRequest)
    returns (UploadChunkResponse);
rpc FinalizeUpload(FinalizeUploadRequest)
    returns (FinalizeUploadResponse);
```

- **`OpenOrResumeUpload`:** Creates or resumes an upload session keyed by `(source_id, rel_path, expected_sha256_hex, total_size_bytes)` (with `observation_generation`) for the authenticated agent. Returns the PostgreSQL `durable_offset_bytes` (or `0` if the staging file was missing or corrupt, or indicates the version is already `COMMITTED`).
- **`UploadChunk`:** Serialized per `session_id`; accepts exact retries at `durable_offset_bytes` idempotently, rejects gaps or conflicting offsets, writes to the staging file, calls `fsync`, updates `durable_offset` in PostgreSQL, and returns `durable_offset_bytes`.
- **`FinalizeUpload`:** Verifies staged byte count and full SHA-256 (`STAGED`), triggers/tracks promotion under the advisory lock, and idempotently returns session/commit status (can be retried or polled until `COMMITTED`).

The authenticated agent identity comes from the transport credential/session, never from a client-supplied `agent_id` field.

---

## 4. Protobuf Contract (v0.1 Reference)

```protobuf
syntax = "proto3";

package magnetar.v1;

option go_package = "github.com/johnnyash/magnetar/gen/go/magnetar/v1;magnetarv1";

enum AgentStatus {
  AGENT_STATUS_UNSPECIFIED = 0;
  AGENT_STATUS_ACTIVE = 1;
  AGENT_STATUS_SUSPENDED = 2;
  AGENT_STATUS_REVOKED = 3;
}

enum UploadSessionState {
  UPLOAD_SESSION_STATE_UNSPECIFIED = 0;
  UPLOAD_SESSION_STATE_RECEIVING = 1;
  UPLOAD_SESSION_STATE_STAGED = 2;
  UPLOAD_SESSION_STATE_COMMITTED = 3;
  UPLOAD_SESSION_STATE_REJECTED = 4;
  UPLOAD_SESSION_STATE_EXPIRED = 5;
}

message OpenOrResumeUploadRequest {
  string source_id = 1;
  string rel_path = 2;
  int64 total_size_bytes = 3;
  int64 source_mtime_ns = 4;
  int64 source_ctime_ns = 5;
  string expected_sha256_hex = 6;
  uint64 observation_generation = 7;
}

message OpenOrResumeUploadResponse {
  string session_id = 1;
  UploadSessionState state = 2;
  uint64 durable_offset_bytes = 3;
  uint32 chunk_size_bytes = 4;
  string version_id = 5;   //Same as the observation_generation;
  string committed_sha256_hex = 6;
  bool already_committed = 7;
}

message UploadChunkRequest {
  string session_id = 1;
  uint64 offset_bytes = 2;
  bytes data = 3;
}

message UploadChunkResponse {
  string session_id = 1;
  uint64 durable_offset_bytes = 2;
  UploadSessionState state = 3;
}

message FinalizeUploadRequest {
  string session_id = 1;
  string expected_sha256_hex = 2;
  int64 total_bytes = 3;
}

message FinalizeUploadResponse {
  string session_id = 1;
  UploadSessionState state = 2;
  string version_id = 3;
  int64 committed_at_unix_ns = 4;
  bool committed = 5;
}

service IngestionService {
  rpc OpenOrResumeUpload(OpenOrResumeUploadRequest)
      returns (OpenOrResumeUploadResponse);
  rpc UploadChunk(UploadChunkRequest)
      returns (UploadChunkResponse);
  rpc FinalizeUpload(FinalizeUploadRequest)
      returns (FinalizeUploadResponse);
}
```

---

## 5. Natural Idempotency Key & Chunk Handling

### 5.1 Natural idempotency key

In v0.1, there is no separate `idempotency_key` field. The natural key is:

```text
(source_id, rel_path, content_sha256, size_bytes)
```

Scoped to the authenticated agent, this identifies the specific candidate upload for a given source and path.

### 5.2 Chunk & finalization rules

- Chunk writes are **serialized per `session_id`** on the server.
- An exact retry at the current `durable_offset` is accepted idempotently and returns the current `durable_offset`; **gaps (`offset > durable_offset`) and conflicting/out-of-sequence offsets are rejected**.
- Staging file `fsync` precedes the PostgreSQL `durable_offset` update, which precedes returning the chunk response. If the staging file is missing or corrupt, upload restarts cleanly from offset `0`.
- At `FinalizeUpload`, the server verifies full staged size and full SHA-256 before advancing to `STAGED`. If full SHA-256 does not match, reject/fail finalization rather than committing corrupted bytes.

---

## 6. Initial Transfer Tuning Candidates

Starting benchmark configuration (not a fixed guarantee):

```yaml
transfer:
  workers: 3
  chunk_size: 4194304          # 4 MiB
  max_in_flight_bytes: 12582912 # 12 MiB
```

Benchmark chunk sizes (e.g., 1, 4, 8 MiB), worker counts, and in-flight byte budgets against measured RSS, heap/GC, throughput, `fsync` latency, S3 promotion latency, and PostgreSQL commit latency.
