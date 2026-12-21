# Configuration

This document describes the server configuration file. The shipped
example is [configs/magnetar.yaml](../configs/magnetar.yaml).

The YAML keys and validation rules below come from the current configuration
implementation. Configuration defaults are applied before YAML values are
decoded, so an omitted setting keeps its code default.

## Configuration loading

The server uses `-config` to select a YAML file; it defaults to
`configs/magnetar.yaml`.

- The file must contain exactly one YAML document.
- Unknown fields are rejected.
- Duration values must be strings recognized by Go's `time.ParseDuration`,
  such as `30s`, `5m`, or `2160h`.
- YAML values replace the matching default values. No environment-variable
  or other CLI-key override mechanism is currently implemented.
- The complete configuration is validated before the server starts.

## Configuration areas

Magnetar configuration is divided conceptually between the central
server and edge agents.

## Server Configuration reference

### Network

| Key | Type | Example | Default | Required | Explanation |
| --- | --- | --- | --- | --- | --- |
| `grpc.address` | string | `127.0.0.1:9090` | `127.0.0.1:9090` | Yes | TCP host and port for the gRPC listener. It must use a valid `host:port` address. |
| `http.address` | string | `127.0.0.1:8080` | `127.0.0.1:8080` | Yes | HTTP host and port. It must use a valid `host:port` address. |

### HTTP admin credentials

The HTTP management API is enabled with the server HTTP listener and requires
admin credentials. Configure one of these environment variables:

- `MAGNETAR_ADMIN_PASSWORD_HASH`: a precomputed Argon2id PHC hash. This is the
  preferred option because it avoids keeping plaintext in deployment
  configuration or environment files.
- `MAGNETAR_ADMIN_PASSWORD`: a plaintext password of at least 8 characters.
  The server hashes it in memory at startup and removes the environment
  variable after resolving credentials.

If both variables are set, `MAGNETAR_ADMIN_PASSWORD_HASH` takes precedence and
the plaintext password is ignored. Startup fails if neither is configured or
if the configured hash/password is invalid.

Example plaintext setup:

```bash
export MAGNETAR_ADMIN_PASSWORD='change-me'
./magnetar-server start --config configs/magnetar.yaml
```

Use `MAGNETAR_ADMIN_PASSWORD_HASH` for production deployments. The value must
be a valid accepted Argon2id PHC string; manage and generate it through an
appropriate secret-management process.

### Database

| Key | Type | Example | Default | Required | Explanation |
| --- | --- | --- | --- | --- | --- |
| `database.driver` | string | `sqlite` | `postgres` | No | Database backend. Supported values are `sqlite` and `postgres`. An empty value is also accepted and treated as PostgreSQL. |
| `database.dsn` | string | `db.sqlite` | Empty | Yes | SQLite file path or PostgreSQL connection string. It cannot be empty or whitespace-only. |
| `database.max_open_conns` | integer | `20` | `20` | No | Maximum open database connections. It must be greater than zero. |
| `database.max_idle_conns` | integer | `5` | `5` | No | Maximum idle connections. It cannot be negative or greater than `max_open_conns`. SQLite currently forces one open and one idle connection. |
| `database.conn_max_lifetime` | duration | `30m` | `30m` | No | Maximum lifetime of a database connection. It must be positive. |
| `database.conn_max_idle_time` | duration | `5m` | `5m` | No | Maximum time a database connection may remain idle. It must be positive. |
| `database.ping_timeout` | duration | `5s` | `5s` | No | Context timeout for the startup database ping. It must be positive. |
| `database.migration_timeout` | duration | `60s` | `60s` | No | Maximum time allowed for startup migrations. It must be positive. |

For SQLite, `database.dsn: db.sqlite` stores the database relative to the
server process working directory. The PostgreSQL example is a DSN such as
`postgres://postgres:password@localhost:5432/magnetar_dev?sslmode=disable`;
keep real credentials out of source control.

### Object storage

| Key | Type | Example | Default | Required | Explanation |
| --- | --- | --- | --- | --- | --- |
| `storage.endpoint` | string | `http://localhost:9000` | Empty | No | S3-compatible service endpoint. An empty value uses the AWS SDK default endpoint behavior. |
| `storage.bucket` | string | `magnetar-content` | Empty | Yes | Bucket containing uploaded object content. It cannot be empty or whitespace-only. |
| `storage.region` | string | `us-east-1` | `us-east-1` | Yes | S3 region name. It cannot be empty or whitespace-only. |
| `storage.access_key_id` | string | `admin` | Empty | No | S3 access key ID. It must be provided together with `secret_access_key`. |
| `storage.secret_access_key` | string | `password123` | Empty | No | S3 secret access key. It must be provided together with `access_key_id`; treat it as a secret. |
| `storage.use_path_style` | boolean | `true` | `false` | No | Uses path-style bucket addressing instead of virtual-host-style addressing. Enable this for many local S3-compatible services such as MinIO. |
| `storage.multipart_part_size` | integer | `16777216` | `16777216` | No | Part size for S3 multipart uploads, in bytes. It must be at least 5 MiB (5242880 bytes). |
| `storage.multipart_concurrency` | integer | `1` | `1` | No | Number of S3 multipart upload parts handled concurrently. It must be positive. |

When credentials are omitted, the AWS SDK default credential chain is used.
When static credentials are configured, both fields are required.

### Staging

| Key | Type | Example | Default | Required | Explanation |
| --- | --- | --- | --- | --- | --- |
| `staging.directory` | string | `./data/staging` | OS temporary directory plus `magnetar` | Yes | Directory for durable chunk staging before promotion to object storage. Relative paths are resolved from the server process working directory. |

The staging directory must have enough disk capacity for active uploads and
enough space for the configured `ingestion.max_staging_bytes` quota.

### Ingestion

| Key | Type | Example | Default | Required | Explanation |
| --- | --- | --- | --- | --- | --- |
| `ingestion.max_concurrent_uploads` | integer | `10` | `10` | No | Maximum upload operations admitted globally. It must be greater than zero. |
| `ingestion.max_concurrent_per_agent` | integer | `10` | `10` | No | Maximum admitted upload operations for an individual agent. It must be greater than zero. |
| `ingestion.max_concurrent_staging` | integer | `10` | `10` | No | Maximum upload operations concurrently writing or staging data. It must be greater than zero. |
| `ingestion.operation_timeout` | duration | `10s` | `10s` | No | Timeout for a managed ingestion operation. It must be positive. |
| `ingestion.upload_session_ttl` | duration | `10s` | `10s` | No | Lifetime assigned to an upload session. It must be positive. |
| `ingestion.max_chunk_bytes` | integer | `10000` | `10000` | No | Maximum bytes accepted in a single upload chunk. It must be greater than zero. |
| `ingestion.max_staging_bytes` | integer | `4096` | `4096` | No | Maximum total bytes allowed in staging. It must be greater than zero. |
| `ingestion.max_concurrent_finalizations` | integer | `4` | `4` | No | Maximum file verifications or finalization operations running concurrently. It must be greater than zero. |
| `ingestion.finalization_queue_size` | integer | `16` | `16` | No | Number of additional distinct finalization jobs that can wait for a worker. It must be greater than zero. |
| `ingestion.promotion_workers` | integer | `3` | `3` | No | Number of workers promoting completed staged content to object storage. It must be greater than zero. |
| `ingestion.promotion_queue_size` | integer | `30` | `30` | No | Promotion scheduler queue capacity. It must be greater than zero. |
| `ingestion.promotion_batch_size` | integer | `100` | `100` | No | Maximum upload sessions considered by each promotion scheduling scan. It must be greater than zero. |
| `ingestion.promotion_scan_interval` | duration | `5s` | `5s` | No | Delay between promotion scheduler scans. It must be positive. |
| `ingestion.promotion_retry_interval` | duration | `250ms` | `250ms` | No | Delay before a failed promotion is retried. It must be positive. |

### Agent credentials

| Key | Type | Example | Default | Required | Explanation |
| --- | --- | --- | --- | --- | --- |
| `agent.credential_ttl` | duration | `2160h` | `2160h` | No | Lifetime of newly issued or rotated agent credentials. `2160h` is 90 days. The current validator does not enforce a positive range for this value, so positive durations should be used. |

The server stores and verifies credential hashes rather than credential
plaintext. Issued credentials must be distributed securely to agents.

### Background work

| Key | Type | Example | Default | Required | Explanation |
| --- | --- | --- | --- | --- | --- |
| `background.recovery_interval` | duration | `30s` | `30s` | No | Interval for the object-storage reconciliation runner. It must be positive. |
| `background.cleanup_interval` | duration | `5m` | `5m` | No | Interval for the expired upload-staging cleanup worker. It must be positive. |



## One-shot agent configuration

The simplified uploader reads a YAML file such as
[`cmd/magnetar-agent/agent.example.yaml`](../cmd/magnetar-agent/agent.example.yaml).
Relative paths are resolved from the directory containing that YAML file.
Unknown fields and additional YAML documents are rejected.

| Key | Type | Explanation |
| --- | --- | --- |
| `server_address` | string | gRPC server `host:port`. |
| `insecure_loopback` | boolean | Enables cleartext gRPC only when the host is `localhost` or a loopback IP. Otherwise TLS is used. Do not send credentials over cleartext to a remote host. |
| `ca_file` | string | Optional PEM CA bundle for TLS server verification. |
| `source_dir` | string | Directory tree to scan for regular files. Symlinks and non-UTF-8 paths are skipped. |
| `state_db` | string | Agent-local SQLite database; it must be outside `source_dir`. |
| `workers_per_agent` | integer | Concurrent file uploads per configured agent, from 1 to 8. Total workers are capped at 16. |
| `chunk_bytes` | integer | Bytes in each chunk, from 1 byte to 4 MiB. It must not exceed the server's configured chunk limit. |
| `rpc_timeout` | duration | Timeout for each gRPC operation, for example `30s`. |
| `heartbeat_interval` | duration | Positive interval for heartbeat and config checks while uploads are running. The agent also sends an initial heartbeat/config check before it exits or starts uploading. Default: `30s`. |
| `payload_count` | integer | Number of payload files generated by the helper script, from 1 to 100. |
| `payload_sizes_bytes` | integer list | File sizes in bytes, cycled in order until `payload_count` files are generated. Each file is capped at 256 MiB and the generated total at 512 MiB. |
| `agents` | object list | One entry per registered server agent, with a unique `name`, `source_id`, and `authorization_env` environment-variable name. Each variable contains the full `Bearer <credential>` Authorization value; it is read from the environment, not YAML. |

Use the helper at `cmd/magnetar-agent/payloads/generate.sh` to generate
payloads in `source_dir`. It only replaces files named in its own local
manifest. For non-loopback deployments, use TLS; the current server's
standalone gRPC listener does not configure TLS, so it must be placed behind a
TLS-enabled endpoint before credentials are sent remotely.

The local database persists each `(source_id, relative_path)` observation,
its monotonically increasing generation, durable server offset, current
state, state-transition history, upload attempts, and per-chunk RPC timing.
The `FINALIZE_ACKNOWLEDGED` state records successful server verification; it
does not imply that asynchronous object promotion and database commit have
finished. Heartbeats send the source's discovered/pending/uploaded/failed file
counts, durable uploaded bytes, and most recent upload error. When the server
reports a newer configuration revision, the agent validates and caches the JSON
object in `remote_agent_configs` and reports that revision on a later
heartbeat. The server currently defines no schema mapping that JSON to uploader
settings, so it is cached but does not override the local YAML configuration.


## Backend selection

The central metadata database supports:

-   **SQLite:** file-backed database suitable for a simpler
    single-server deployment. The current implementation configures a
    single open connection and enables SQLite durability/concurrency
    settings.
-   **PostgreSQL:** a separate database service using the PostgreSQL
    repository backend.

The choice of backend does not remove the current
single-active-server-process assumption. SQLite and PostgreSQL should be
tested and operated according to their own characteristics.

## Secrets

Treat the following as secrets:

-   Agent credentials.
-   S3-compatible storage access keys and secret keys.
-   TLS private keys.
-   Database credentials where applicable.

Do not commit real secrets to source control, include them in support
bundles, or write them to logs. Use restrictive file permissions and the
deployment's secret-management mechanism.

The server stores a credential verifier/hash rather than the plaintext
agent credential. The agent needs access to its issued credential to
authenticate.

## TLS

Agent-to-server communication is designed to use gRPC over TLS. Protect
private keys and ensure agents trust the intended server certificate
chain.

## Resource limits

Configuration and deployment planning must account for bounded
resources:

-   Maximum file size per source.
-   Maximum chunk/message size.
-   Number of concurrent uploads.
-   Finalization and promotion worker capacity.
-   Queue capacity.
-   Staging disk capacity.
-   Database connection limits.
-   Cleanup and reconciliation batch sizes.

The current gRPC maximum message size is configured at 8 MiB in the
established server design. Verify the exact effective limits and any
chunk-level limit in the current code before tuning clients.

## Safe configuration workflow

1.  Start from the example configuration shipped with the same Magnetar
    version.
2.  Set database and object-storage settings.
3.  Configure the staging directory on storage with adequate capacity.
4.  Configure TLS and agent authentication.
5.  Set worker and admission limits appropriate to available resources.
6.  Validate configuration before starting the service.
7.  Protect configuration files containing credentials with restrictive
    permissions.
8.  Confirm effective configuration through supported logs or diagnostic
    commands without exposing secrets.

## Documentation maintenance

Whenever a configuration field, default, validation rule, or precedence
rule changes, update this document or the detailed reference in the same
change.
