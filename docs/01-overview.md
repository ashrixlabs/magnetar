# Magnetar overview

## What is Magnetar?

Magnetar is a file ingestion platform built in Go. It uses centrally managed edge agents to discover files in configured locations and send those files to a central server for durable ingestion.

The central server verifies the received content, stores it in S3-compatible object storage, and records logical file versions in a metadata database.

The central design problem is not simply transferring bytes. It is transferring the correct bytes over unreliable networks, recovering safely from interruptions, and preserving a trustworthy record of what was ingested.

## The problem

Distributed environments may contain files that need to be collected
centrally while having:

-   Unreliable or intermittent network connectivity.
-   Limited upstream bandwidth.
-   Remote sites behind NAT or restrictive firewalls.
-   Large files and long-running transfers.
-   A need to distinguish successive observations of the same path.
-   A need to verify content rather than trusting a successful network transfer.
-   A need to version files and keep record of changes over time especially docs.
-   A need to centralize versioned docs for RAG or AI powered platforms

A collection system must account for process restarts, partial writes, lost responses, storage failures, and duplicate work.

## The Magnetar approach

Magnetar separates responsibilities:

-   Edge agents discover files and initiate outbound transfers.
-   The central server owns upload-session state and the authoritative durable offset.
-   A staging filesystem holds incomplete uploads.
-   Background workers verify completed uploads and commit content.
-   Object storage holds committed file content.
-   A relational database records metadata and the logical version ledger.

The metadata database supports SQLite and PostgreSQL. These backends share repository contracts, but they have different operational characteristics and should not be assumed equivalent for every deployment topology.

## Design goals

### Reliable transfer

A chunk acknowledgement represents a durable server-side offset. The server writes and synchronizes staging data before committing the new offset and acknowledging it. This ordering allows a client to resume from the server's authoritative state after an interruption.

### Content integrity

The server verifies the complete file's expected size and SHA-256 digest
before the upload becomes eligible for commit.

### Version history

A logical file is identified by its source and relative path. Each observation/changes has a generation number. Content identity is separate: content is identified by its SHA-256 digest and size. This allows multiple logical versions to refer to the same stored content.

### Recoverable background work

Finalization, commit, cleanup, and reconciliation are handled by bounded background workers. Work that is interrupted must be rediscoverable or safely retryable.

### Simple deployment boundary

Agents initiate outbound gRPC connections to the server over TLS. The current v0.1 architecture is designed around a single active server process, not multiple coordinated replicas.

## Main components

-   **Server:** control and ingestion endpoint, HTTP management API, authentication, upload coordination, and background workers.
-   **Agent:** local source scanner and outbound transfer client.
-   **Metadata database:** durable state for agents, sources, sessions, content objects, and versions.
-   **Staging storage:** temporary upload data on the server.
-   **Object storage:** durable content storage using S3-compatible APIs.

## HTTP management and observability

The central server exposes an HTTP management API in addition to its gRPC
transport. The HTTP listener is configured by `http.address`.

Operational endpoints:

- `GET /healthz` is a liveness check.
- `GET /readyz` checks configured database and object-storage dependencies.
- `GET /metrics` exposes Prometheus metrics from the server's private metrics
  registry.

Health, readiness, metrics, and login are public endpoints. Management routes
under `/api` require an authenticated session. Login creates an HTTP-only
session cookie and returns a CSRF token; state-changing `/api` requests must
send that token in `X-CSRF-Token`. Sessions use idle and maximum lifetime
timeouts and protect login attempts with rate limiting.

The HTTP API provides administrative routes for sources, agents and agent
credentials, ingested versions and version content, and upload sessions.
The management API is not a replacement for the gRPC ingestion transport.

The HTTP server requires admin credentials supplied through
`MAGNETAR_ADMIN_PASSWORD_HASH` or `MAGNETAR_ADMIN_PASSWORD`. The hash form is
preferred. See [Configuration](07-configuration.md#http-admin-credentials)
for setup details.

## What Magnetar is not

Magnetar is not an extraction pipeline, parser, search index, RAG
system, AI workflow engine, or two-way synchronization product. It
collects and versions file content; downstream systems can consume the stored content and lifecycle information.

## Current scope and limitations

The current design includes Linux agents, outbound gRPC/TLS, SQLite and
PostgreSQL metadata backends, filesystem staging, S3-compatible object
storage, resumable chunk uploads, verification, commit, recovery,
cleanup, and reconciliation.

The current v0.1 design does not provide coordinated multi-server
operation. Process-local locks and admission controls are not
distributed coordination mechanisms. Deploying multiple server instances
against shared resources would require additional coordination
guarantees.
