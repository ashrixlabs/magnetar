# Observability and Monitoring

**Path:** `04-operations/observability-and-monitoring.md`  
**Version:** 0.1  
**Status:** Draft

---

## 1. Purpose

This document defines the observability architecture for the platform.

The objective is to make system behavior measurable and diagnosable across:

- Edge connectors.
- Management plane.
- Ingestion gateway.
- Scheduler and job recovery.
- Python processing workers.
- PostgreSQL.
- MinIO/S3.
- Qdrant.
- Retrieval API.

Observability must answer four questions:

1. Is the system functioning?
2. Where is time being spent?
3. Where are failures occurring?
4. What happens when workload increases or dependencies fail?

A successful HTTP response alone does not demonstrate that the platform is healthy.

For example, an ingestion endpoint may return successful responses while the processing queue grows continuously. The system accepts work but cannot keep up with it.

That condition must be observable.

## 2. Observability principles

| Principle | Description |
|---|---|
| Measure user-visible outcomes | Track complete ingestion-to-retrieval behavior |
| Instrument every boundary | Measure communication between components |
| Use structured logs | Make failures searchable and correlatable |
| Measure resource consumption | CPU, memory, disk, network, connections |
| Avoid unbounded cardinality | Keep metrics labels controlled |
| Preserve tenant isolation | Never leak sensitive tenant data through telemetry |
| Detect degradation early | Alert on symptoms, not only process failure |
| Measure recovery | Track how quickly the platform recovers |
| Establish baselines | Compare performance against representative workloads |

Observability should be built into the initial implementation rather than added after production problems appear.

## 3. Observability architecture

### 3.1 Logical architecture

```mermaid
flowchart TB
    subgraph Services["Platform Components"]
        C["Edge Connector"]
        M["Management Plane"]
        I["Ingestion Gateway"]
        S["Scheduler"]
        W["Python Workers"]
        R["Retrieval API"]
    end

    subgraph Storage["Infrastructure"]
        PG[("PostgreSQL")]
        O[("MinIO / S3")]
        Q[("Qdrant")]
    end

    subgraph Obs["Observability Backend"]
        P["Prometheus"]
        L["Log Aggregator"]
        T["Trace Backend"]
        G["Grafana"]
        A["Alert Manager"]
    end

    C --> P
    M --> P
    I --> P
    S --> P
    W --> P
    R --> P

    M --> L
    I --> L
    S --> L
    W --> L
    R --> L

    M --> T
    I --> T
    W --> T
    R --> T

    PG --> P
    O --> P
    Q --> P

    P --> G
    L --> G
    T --> G
    P --> A
```

This is a logical model. Metrics, logs, and traces may use different collection and export mechanisms.

### 3.2 Initial technology choices

| Concern | Initial choice |
|---|---|
| Metrics instrumentation | Prometheus client libraries |
| Metrics collection | Prometheus |
| Dashboards | Grafana |
| Structured application logs | JSON logs |
| Log aggregation | Loki or another compatible backend |
| Distributed tracing | OpenTelemetry |
| Trace backend | Jaeger or another compatible backend |
| Alerting | Prometheus Alertmanager |

These are implementation choices, not mandatory architectural dependencies. The platform should avoid coupling business logic to a specific monitoring vendor.

For V1, start with metrics and structured logs. Add distributed tracing where cross-service latency diagnosis justifies it.

## 4. Metrics architecture

Metrics should be organized around the platform's major operational responsibilities.

### 4.1 Metric naming

Use consistent names and units.

Examples:

```text
platform_upload_bytes_total
platform_upload_duration_seconds
platform_processing_jobs_total
platform_processing_duration_seconds
platform_queue_age_seconds
platform_retrieval_requests_total
platform_retrieval_duration_seconds
```

Recommended conventions:

- Counters end in `_total`.
- Durations use seconds.
- Sizes use bytes.
- Ratios are represented as values between 0 and 1.
- Metric names describe what is measured.
- Labels represent bounded dimensions.

Avoid mixing units in a metric family.

### 4.2 Labels and cardinality

Good labels:

```text
service="ingestion"
operation="upload"
result="success"
```

Potentially dangerous labels:

```text
document_id="..."
connector_id="..."
tenant_id="..."
file_path="..."
error_message="..."
```

Document IDs, file paths, arbitrary error messages, and other unbounded values must not be metric labels.

These values can produce millions of time series and overwhelm the monitoring backend.

Use logs or traces for high-cardinality diagnostic context.

Tenant-level metrics should be added only with an explicit cardinality and privacy strategy. For large tenant populations, use aggregated metrics and separate reporting mechanisms.

## 5. Service-level metrics

### 5.1 Edge connector

The connector is responsible for discovering changes, tracking synchronization state, and uploading documents.

Important metrics:

| Metric | Type | Purpose |
|---|---|---|
| `connector_files_discovered_total` | Counter | Number of discovered files |
| `connector_files_changed_total` | Counter | Detected modifications |
| `connector_files_uploaded_total` | Counter | Successful uploads |
| `connector_upload_failures_total` | Counter | Failed uploads |
| `connector_upload_bytes_total` | Counter | Total transferred bytes |
| `connector_upload_duration_seconds` | Histogram | Upload latency |
| `connector_scan_duration_seconds` | Histogram | Filesystem scan duration |
| `connector_scan_errors_total` | Counter | Scan failures |
| `connector_pending_files` | Gauge | Current synchronization backlog |
| `connector_last_successful_sync_timestamp_seconds` | Gauge | Last successful synchronization |

Useful derived signals:

- Synchronization lag.
- Upload failure ratio.
- Files discovered versus files uploaded.
- Hashing throughput.
- Pending file growth.

The connector must report its last successful synchronization time so the management plane can detect stale or disconnected agents.

### 5.2 Management plane

Important metrics:

| Metric | Type | Purpose |
|---|---|---|
| `management_requests_total` | Counter | API request volume |
| `management_request_duration_seconds` | Histogram | API latency |
| `management_connected_connectors` | Gauge | Active connector count |
| `management_heartbeats_total` | Counter | Received heartbeats |
| `management_heartbeat_failures_total` | Counter | Failed heartbeat operations |
| `management_certificate_events_total` | Counter | Certificate lifecycle events |
| `management_config_distribution_total` | Counter | Configuration distribution results |

Track configuration distribution failures and certificate expiration risk.

A connector that has not received its desired configuration is operationally different from a healthy connector with current configuration.

### 5.3 Ingestion gateway

Important metrics:

| Metric | Type | Purpose |
|---|---|---|
| `ingestion_requests_total` | Counter | Request volume |
| `ingestion_request_duration_seconds` | Histogram | Request latency |
| `ingestion_active_uploads` | Gauge | Active upload count |
| `ingestion_upload_bytes_total` | Counter | Total uploaded bytes |
| `ingestion_upload_failures_total` | Counter | Failed uploads |
| `ingestion_checksum_failures_total` | Counter | Integrity failures |
| `ingestion_upload_sessions_active` | Gauge | Active upload sessions |
| `ingestion_upload_session_expirations_total` | Counter | Expired sessions |
| `ingestion_storage_write_duration_seconds` | Histogram | Object storage latency |

Monitor gateway memory while uploads are active.

A streaming gateway should not consume memory proportional to the total size of every concurrent document.

A useful performance test is to increase concurrent uploads while measuring:

- Memory usage.
- Throughput.
- Request latency.
- Disk buffering.
- Storage write latency.

### 5.4 Scheduler and job recovery

Important metrics:

| Metric | Type | Purpose |
|---|---|---|
| `scheduler_jobs_recovered_total` | Counter | Recovered expired jobs |
| `scheduler_jobs_retried_total` | Counter | Scheduled retries |
| `scheduler_jobs_failed_total` | Counter | Permanently failed jobs |
| `scheduler_recovery_duration_seconds` | Histogram | Recovery operation duration |
| `scheduler_last_successful_recovery_timestamp_seconds` | Gauge | Last successful recovery |
| `scheduler_active_instances` | Gauge | Active scheduler instances |

Monitor whether recovery is functioning, not merely whether the scheduler process is alive.

### 5.5 Python processing workers

Important metrics:

| Metric | Type | Purpose |
|---|---|---|
| `worker_jobs_claimed_total` | Counter | Jobs claimed |
| `worker_jobs_completed_total` | Counter | Successful jobs |
| `worker_jobs_failed_total` | Counter | Failed jobs |
| `worker_jobs_retried_total` | Counter | Retried jobs |
| `worker_jobs_active` | Gauge | Active processing jobs |
| `worker_job_duration_seconds` | Histogram | Total processing time |
| `worker_job_stage_duration_seconds` | Histogram | Per-stage processing time |
| `worker_extraction_failures_total` | Counter | Extraction failures |
| `worker_embedding_failures_total` | Counter | Embedding failures |
| `worker_qdrant_write_failures_total` | Counter | Vector write failures |
| `worker_lease_renewal_failures_total` | Counter | Lease renewal failures |

Measure individual processing stages:

1. Raw document download.
2. Document extraction.
3. Structure-aware chunking.
4. Embedding generation.
5. Vector indexing.
6. Metadata publication.

A total processing duration alone cannot identify the bottleneck.

### 5.6 Retrieval API

Important metrics:

| Metric | Type | Purpose |
|---|---|---|
| `retrieval_requests_total` | Counter | Query volume |
| `retrieval_request_duration_seconds` | Histogram | End-to-end latency |
| `retrieval_requests_failed_total` | Counter | Failed queries |
| `retrieval_qdrant_duration_seconds` | Histogram | Vector search latency |
| `retrieval_postgres_duration_seconds` | Histogram | Metadata lookup latency |
| `retrieval_results_returned` | Histogram | Result count |
| `retrieval_empty_results_total` | Counter | Queries with no results |
| `retrieval_authorization_failures_total` | Counter | Rejected requests |

Empty results are not necessarily failures. They should be monitored separately.

Retrieval quality requires its own evaluation dataset and relevance metrics. Operational latency metrics cannot prove semantic search quality.

## 6. Infrastructure metrics

Application metrics are insufficient without infrastructure-level signals.

### 6.1 PostgreSQL

Monitor:

- Active connections.
- Connection pool saturation.
- Transaction latency.
- Query latency.
- Lock waits.
- Deadlocks.
- Disk usage.
- WAL generation.
- Checkpoint behavior.
- Replication lag, if applicable.
- Autovacuum activity.
- Database errors.

For the job queue, specifically monitor:

- Number of pending jobs.
- Number of leased jobs.
- Number of expired leases.
- Age of the oldest pending job.
- Claim query latency.
- Rows scanned or touched by queue queries where measurable.

Queue table growth and index bloat can become significant operational problems.

### 6.2 MinIO/S3

Monitor:

- Storage capacity.
- Available disk space.
- Read/write request latency.
- Request failures.
- Network throughput.
- Object count.
- Multipart upload count.
- Incomplete multipart uploads.
- Storage growth rate.

Object storage capacity should be forecast using actual document ingestion rates.

### 6.3 Qdrant

Monitor:

- Collection size.
- Vector count.
- Indexing progress.
- Query latency.
- Write latency.
- Memory consumption.
- Disk consumption.
- Failed operations.
- Segment and optimization behavior.

Correlate vector growth with document versions and processing configuration changes.

A sudden increase in vectors per document may indicate an extraction or chunking regression.

## 7. End-to-end pipeline metrics

Service metrics show individual component behavior. End-to-end metrics show whether the product is delivering its intended outcome.

### 7.1 Ingestion-to-retrieval lifecycle

```mermaid
flowchart LR
    A["File discovered"] --> B["Upload completed"]
    B --> C["Document committed"]
    C --> D["Job queued"]
    D --> E["Processing started"]
    E --> F["Extraction completed"]
    F --> G["Embeddings generated"]
    G --> H["Vectors indexed"]
    H --> I["Version published"]
    I --> J["Document retrievable"]
```

Track timestamps for meaningful lifecycle transitions.

Recommended metrics:

| Metric | Description |
|---|---|
| Discovery-to-upload duration | Time between file detection and successful upload |
| Upload-to-queue duration | Time between upload commit and job availability |
| Queue waiting time | Time between job availability and claim |
| Processing duration | Time from claim to successful processing |
| Index publication duration | Time between indexing completion and publication |
| End-to-end ingestion latency | Time from source detection to retrievability |

Do not rely exclusively on one histogram spanning the entire lifecycle.

Persist lifecycle timestamps in PostgreSQL where they are required for diagnosis and reporting.

Compute latency distributions from these events using a controlled aggregation strategy.

### 7.2 Queue age

Queue age is one of the most important signals in the system.

A healthy service can still be operationally degraded if jobs are waiting too long.

Monitor:

- Oldest pending job age.
- Median waiting time.
- 95th percentile waiting time.
- Pending jobs by status.
- Retry backlog.
- Expired lease count.

Queue depth alone can be misleading because 10,000 recently queued jobs may be less concerning than 100 jobs waiting for several hours.

## 8. Logging architecture

### 8.1 Structured logging

All application services should emit structured JSON logs.

Example:

```json
{
  "timestamp": "2026-11-05T12:30:00Z",
  "level": "INFO",
  "service": "ingestion",
  "component": "upload_manager",
  "operation": "commit_upload",
  "request_id": "req_123",
  "document_version_id": "docv_456",
  "result": "success",
  "duration_ms": 184
}
```

Logs should include enough context to diagnose failures without exposing sensitive information.

### 8.2 Recommended fields

| Field | Purpose |
|---|---|
| timestamp | Event time |
| level | Severity |
| service | Producing service |
| component | Internal subsystem |
| operation | Executed operation |
| request_id | Request correlation |
| trace_id | Distributed trace correlation |
| tenant_id | Optional controlled diagnostic context |
| connector_id | Connector correlation |
| document_version_id | Document lifecycle correlation |
| job_id | Job lifecycle correlation |
| error_code | Stable error classification |
| duration_ms | Operation duration |

Tenant and document identifiers must be handled under an explicit logging privacy and retention policy.

Do not log raw document contents, access tokens, private keys, passwords, or arbitrary customer data.

### 8.3 Log levels

| Level | Usage |
|---|---|
| DEBUG | Detailed development and diagnostic information |
| INFO | Normal important lifecycle events |
| WARN | Recoverable failures or degraded behavior |
| ERROR | Failed operations requiring attention |
| FATAL | Process cannot safely continue |

Avoid logging every polling iteration or every successful small internal operation.

High-volume logs can become a cost and performance problem themselves.

## 9. Distributed tracing

Distributed tracing helps diagnose requests that cross multiple services.

Use OpenTelemetry-compatible instrumentation.

### 9.1 Example trace

An upload operation might produce:

```text
connector.upload
    ├── gateway.authenticate
    ├── gateway.validate_session
    ├── object_storage.write
    └── postgres.commit_document

worker.process_job
    ├── postgres.claim_job
    ├── object_storage.read
    ├── docling.extract
    ├── chunker.process
    ├── embedding.generate
    ├── qdrant.upsert
    └── postgres.publish_version

retrieval.search
    ├── postgres.resolve_active_version
    ├── qdrant.search
    └── postgres.hydrate_results
```

### 9.2 Asynchronous trace propagation

The processing worker may execute long after the original upload request finishes.

Do not assume that a single synchronous trace can remain open across the entire job lifecycle.

Instead:

- Persist a trace or correlation context with the job where appropriate.
- Create a new processing trace when a worker claims the job.
- Link the processing trace to the originating upload context.
- Use stable job and document-version identifiers for additional correlation.

Do not keep spans open for hours while waiting for jobs.

### 9.3 Sampling

Tracing every operation may become expensive.

Use sampling policies based on:

- Overall request volume.
- Error status.
- Latency.
- Specific diagnostic workflows.

Preserve enough traces to investigate unusual failures without creating uncontrolled telemetry volume.

## 10. Service-level objectives

An SLO defines the reliability or performance level a service intends to maintain.

Initial SLOs should be treated as hypotheses until real workload measurements are available.

Example initial targets:

| Capability | Candidate objective |
|---|---|
| Management API availability | 99.9% monthly |
| Retrieval API availability | 99.9% monthly |
| Upload API availability | 99.9% monthly |
| Retrieval latency | p95 below 500 ms for a defined benchmark workload |
| Job processing | 95% of eligible jobs begin within 60 seconds |
| Connector synchronization | 95% of eligible changes uploaded within 5 minutes under defined conditions |

These are proposed targets, not guarantees.

They must be refined after defining:

- Document-size distribution.
- Workload volume.
- Deployment topology.
- Dependency availability.
- Network conditions.
- Retrieval benchmark characteristics.

### 10.1 SLIs

Useful service-level indicators include:

**Availability**

\[
Availability = \frac{Successful\ eligible\ requests}{Total\ eligible\ requests}
\]

Define which responses count as successful. For example, client validation errors should not automatically count as server availability failures.

**Latency**

Measure request duration distributions, especially p50, p95, and p99.

**Processing delay**

\[
Queue\ Delay = Job\ Start\ Time - Job\ Available\ Time
\]

**Ingestion delay**

\[
Ingestion\ Latency = Retrievable\ Time - Discovery\ Time
\]

**Error rate**

\[
Error\ Rate = \frac{Failed\ eligible\ operations}{Total\ eligible\ operations}
\]

Avoid defining SLOs without a clear measurement window and eligibility policy.

## 11. Alerting strategy

Alerts should represent conditions that require investigation or action.

### 11.1 Critical alerts

| Alert | Trigger condition |
|---|---|
| Database unavailable | PostgreSQL health checks fail persistently |
| Object storage unavailable | Required object operations fail persistently |
| Retrieval unavailable | Sustained server-side retrieval failures |
| Upload unavailable | Sustained server-side upload failures |
| Storage exhaustion | Available capacity below critical threshold |
| Worker fleet unavailable | No workers available while jobs are queued |

### 11.2 Warning alerts

| Alert | Trigger condition |
|---|---|
| Queue backlog growing | Pending jobs increase continuously |
| Oldest job too old | Queue age exceeds the service objective |
| High retry rate | Repeated processing failures |
| Worker memory pressure | Sustained memory pressure or OOM events |
| Database connection saturation | Pool approaches configured limit |
| Connector synchronization lag | Connector stops making expected progress |
| Certificate expiration | Certificate approaches expiration |
| Qdrant indexing delay | Indexing falls behind expected workload |

### 11.3 Alert quality

Every alert should include:

- What happened.
- Why it matters.
- Relevant affected service.
- Useful dashboard or log links.
- First diagnostic action.
- Escalation severity.

Avoid alerts that fire on every transient failure.

Alert on sustained degradation and meaningful thresholds, using appropriate windows and recovery conditions.

## 12. Dashboards

The initial Grafana deployment should contain several focused dashboards.

### 12.1 Platform overview

Show:

- API availability.
- Active connectors.
- Active workers.
- Pending jobs.
- Oldest job age.
- Upload throughput.
- Processing throughput.
- Retrieval latency.
- Storage capacity.

### 12.2 Ingestion dashboard

Show:

- Upload requests per second.
- Bytes uploaded per second.
- Concurrent uploads.
- Upload duration distribution.
- Upload failure ratio.
- Storage write latency.
- Expired upload sessions.
- Connector synchronization lag.

### 12.3 Processing dashboard

Show:

- Jobs pending, leased, completed, and failed.
- Queue waiting time.
- Active workers.
- Processing throughput.
- Stage-level processing duration.
- Retry rate.
- Expired leases.
- CPU and memory consumption.

### 12.4 Retrieval dashboard

Show:

- Query request rate.
- p50, p95, and p99 latency.
- Qdrant latency.
- PostgreSQL hydration latency.
- Failure rate.
- Empty-result rate.
- Result count distribution.

### 12.5 Storage dashboard

Show:

- PostgreSQL connection usage.
- PostgreSQL transaction latency.
- Database disk growth.
- MinIO/S3 capacity and request latency.
- Qdrant vector count and memory use.
- Backup status.

## 13. Performance benchmarking

Observability must support repeatable performance testing.

### 13.1 Benchmark dimensions

| Component | Benchmark |
|---|---|
| Connector | Files discovered and hashed per second |
| Connector | Upload throughput |
| Gateway | Concurrent upload throughput |
| Gateway | Memory consumption under load |
| Scheduler | Job claim and recovery throughput |
| Worker | Extraction throughput |
| Worker | Embedding throughput |
| Worker | Processing duration by document size |
| Qdrant | Vector insertion throughput |
| Retrieval API | Query latency under concurrency |
| PostgreSQL | Job claim latency and contention |

### 13.2 Test workload design

Use representative document collections.

Include:

- Small text documents.
- Large PDFs.
- PDFs with many pages.
- Scanned documents.
- Tables and complex layouts.
- Corrupted documents.
- Repeated versions of the same document.
- Documents that generate many chunks.

A benchmark using only small text files is not representative of document processing workloads.

### 13.3 Record benchmark environment

Every benchmark report should record:

- Hardware.
- CPU and memory.
- Disk type and throughput.
- Network bandwidth and latency.
- Software versions.
- Worker count.
- Concurrency.
- Document distribution.
- Dataset size.
- Configuration.
- Test duration.

Without this information, performance comparisons can be misleading.

## 14. Observability security and retention

Telemetry can contain sensitive operational information.

Apply the following controls:

- Restrict access to monitoring systems.
- Avoid recording document contents.
- Redact credentials and tokens.
- Restrict access to tenant identifiers.
- Define log retention.
- Define trace retention.
- Protect monitoring endpoints.
- Avoid exposing internal metrics endpoints publicly.
- Audit access to sensitive operational data.

Telemetry retention should be based on diagnostic value, storage cost, and privacy requirements.

## 15. Failure diagnosis examples

### Scenario A: Upload throughput drops

Investigate:

1. Connector network throughput.
2. Gateway active uploads and request latency.
3. Gateway memory and CPU.
4. MinIO/S3 write latency.
5. PostgreSQL transaction latency.
6. Upload failure and timeout rates.

Do not immediately increase gateway replicas. Identify the saturated dependency first.

### Scenario B: Processing queue grows

Investigate:

1. Incoming job rate.
2. Worker availability.
3. Job claim latency.
4. Extraction duration.
5. Embedding duration.
6. Qdrant write latency.
7. PostgreSQL connection pressure.
8. Retry and expired lease rates.

Determine whether the bottleneck is compute, storage, or coordination.

### Scenario C: Retrieval latency increases

Investigate:

1. API request volume.
2. PostgreSQL active-version resolution latency.
3. Qdrant query latency.
4. Result hydration latency.
5. Vector collection size.
6. Memory and disk pressure.
7. Query filter selectivity.

Separate Qdrant search latency from metadata hydration latency.

### Scenario D: Documents are uploaded but not retrievable

Investigate:

1. Document version commit.
2. Job creation.
3. Job claim and processing status.
4. Extraction and embedding results.
5. Qdrant upsert success.
6. Processing-version publication.
7. Active-version resolution.
8. Retrieval authorization and filters.

This workflow should make it possible to distinguish ingestion success from actual retrievability.

## 16. Implementation roadmap

### Phase 1 — Minimum viable observability

Implement:

- Structured JSON logs.
- Health endpoints.
- Prometheus metrics.
- Basic service dashboards.
- Queue age and job-state metrics.
- Upload and processing latency metrics.
- Resource metrics.

### Phase 2 — Cross-service diagnosis

Add:

- OpenTelemetry instrumentation.
- Trace propagation.
- Processing-stage tracing.
- Centralized log aggregation.
- Failure correlation.
- Better service dashboards.

### Phase 3 — Operational maturity

Add:

- SLO tracking.
- Alerting and escalation.
- Capacity forecasting.
- Automated anomaly detection where justified.
- Benchmark regression tracking.
- Operational reports.

Do not start with elaborate anomaly detection before reliable baseline metrics exist.

## 17. Open questions

| ID | Question | Priority |
|---|---|---|
| OM-001 | Should Prometheus be the initial metrics backend? | High |
| OM-002 | Which log aggregation backend should be supported first? | Medium |
| OM-003 | Which tracing backend should be supported first? | Medium |
| OM-004 | What initial availability SLOs are realistic? | High |
| OM-005 | What is the maximum acceptable ingestion-to-retrieval delay? | High |
| OM-006 | What telemetry retention period is required? | Medium |
| OM-007 | What tenant-level metrics are necessary? | Medium |
| OM-008 | What representative benchmark dataset will be maintained? | High |
| OM-009 | Which alerts are critical for the first production deployment? | High |
| OM-010 | How will benchmark regressions be detected in CI? | Medium |

---

## 18. Completion criteria

This document is ready for implementation refinement when:

- Every major component has defined metrics.
- Queue behavior is measurable.
- End-to-end ingestion latency is measurable.
- Processing stages are independently measurable.
- Logs support cross-service correlation.
- Trace propagation is defined for asynchronous jobs.
- Initial SLOs have explicit measurement policies.
- Critical alerts have diagnostic instructions.
- Dashboards cover platform, ingestion, processing, retrieval, and storage.
- Performance benchmarks are repeatable.
- Telemetry does not expose sensitive customer data.