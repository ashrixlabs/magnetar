# Magnetar

<p align="center">
  <img src="docs/assets/logo.png" alt="Magnetar logo" width="320">
</p>

**Magnetar is a Go-based file ingestion platform for collecting files from distributed environments and storing verified, versioned content centrally.**

It is designed around centrally managed, outbound-only Edges that discover files in configured sources and transfer their content to a central server.
The central server validates uploads, verifies content integrity, stores content in S3-compatible object storage, and records committed file versions in a database.


It is designed for organizations that need to work with data stored behind firewalls, private networks, and isolated infrastructure without exposing inbound services to those environments.

## Why Magnetar?

Collecting files from remote environments is often complicated by unreliable networks, constrained upstream bandwidth, and the need to know exactly which version of a file was received.

Magnetar is designed around a small set of principles:

-   **Outbound-only Edges:** Edges initiate communication with the central server.
-   **Resumable transfer:** uploads use durable chunk offsets so interrupted transfers can resume.
-   **Content integrity:** complete files are verified using SHA-256 before promotion.
-   **Versioned ingestion:** the system records logical file versions independently of physical content deduplication.
-   **Recoverability:** server-side recovery and reconciliation workers handle interrupted work and storage inconsistencies.
-   **Operational simplicity:** the central metadata database can be SQLite or PostgreSQL, while file content is stored in S3-compatible object storage.


## Target end-to-end flow

The intended Edge-to-server flow is:

1.  An Edge scans a configured source and observes files.
2.  The Edge initializes an upload with the server.
3.  The file is transferred in chunks.
4.  The server durably records accepted bytes and acknowledges the durable offset.
5.  The server verifies the complete file's size and SHA-256 digest.
6.  Verified content is promoted to object storage.
7.  A database transaction records the content object, ingested version, and committed upload session.
8.  Background workers clean up terminal staging files and reconcile database metadata with object storage.

## Architecture at a glance
![Architecture](docs/assets/arch.jpg)
![Architecture2](docs/assets/arch2.jpg)

-   **Central server:** authenticates Edge identities, coordinates uploads, records versions, and runs background ingestion workers.
-   **Edge:** the simplified command uploads a finite directory of files over outbound gRPC; continuous scanning and managed configuration are not implemented.
-   **Metadata database:** stores identities configuration revisions, upload sessions, content-object metadata, and ingested versions. SQLite and PostgreSQL backends are supported.
-   **Staging storage:** temporary server-side filesystem storage used during resumable uploads and verification.
-   **Object storage:** S3-compatible storage for committed content.

See [Architecture](docs/02-architecture.md).

## Scope and non-goals

Magnetar focuses on discovering files, collecting stable file content, storing verified content, and maintaining an auditable version ledger.

It is not intended to be:
-   A document extraction or parsing engine.
-   A search engine or RAG platform.
-   An AI orchestration system.
-   A general-purpose two-way synchronization tool.
-   A multi-replica, highly available server deployment in the current v0.1 design.


## Getting started

The server workflow is documented here:

-   [Getting started](docs/06-getting-started.md)
-   [Configuration](docs/07-configuration.md)
-   [Development guide](docs/08-development.md)

Build and start the server from the repository root:

```bash
go build -o magnetar-server ./cmd/magnetar-server
./magnetar-server start --config configs/magnetar.yaml
```

Before starting, provide working SQLite/PostgreSQL and S3-compatible storage
settings in [configs/magnetar.yaml](configs/magnetar.yaml).

## Documentation

This project includes a simplified architecture guide designed for general understanding:

- [Index](docs/00-index.md) — Index, Content
- [Overview](docs/01-overview.md) — Product purpose, design goals, and scope
- [Architecture](docs/02-architecture.md) — System components and trust
- [Core concepts](docs/03-core-concepts.md) — Edges, sources, observations, sessions and versions.
- [Ingestion lifecycle](docs/04-ingestion-lifecycle.md) — End-to-end file ingestion
- [Reliability and recovery](docs/05-reliability-and-recovery.md) — Durability, retries, and recovery
- [Getting started](docs/06-getting-started.md) — First local server workflow
- [Configuration](docs/07-configuration.md) — Server configuration reference
- [Development](docs/08-development.md) — Build, test, and contribution workflow
- [Integration test plan](docs/09-magnetar-integration-test-plan.md) — End-to-end failure scenarios, system invariants, and recovery testing.



## Development status

Magnetar is under active development. The central server's major ingestion
features are implemented and are being hardened through integration and
failure-model testing.

- **Implemented:** server foundation, Edge credentials and identity, resumable
  upload protocol, staging, promotion, cleanup, reconciliation, and the
  SQLite/PostgreSQL repositories.
- **Implemented:**  Management API, integration tests, failure-model tests, process restart
  tests, and server hardening.
- **In progress:** full continuous Edge scanning, managed Edge
  configuration, downstream outbox, and complete management UI.

Interfaces, configuration, and operational procedures may change between
pre-v1 versions.


## Reliability and integration testing
Magnetar's reliability is validated through end-to-end integration tests that exercise the assembled ingestion system rather than isolated components.

The tests use real implementations of the gRPC transport, database repositories, staging filesystem, background workers, and S3-compatible object storage. Failures are injected at selected system boundaries to verify how Magnetar behaves when operations fail, responses are lost, or the server restarts.

The testing strategy is built around **system invariants**, not simply expected error responses.

Key guarantees under validation include:

- Durable ingestion: acknowledged chunks must remain consistent with persisted upload state.
- Safe retries: repeated operations must not corrupt uploads or create duplicate logical versions.
- Content integrity: committed objects must match their expected size and SHA-256 digest.
- Recoverable promotion: interrupted object-storage uploads and database commits must be safely retryable.
- State convergence: startup recovery and reconciliation must restore valid system state without silently accepting inconsistencies.
- Safe cleanup: unfinished ingestion must not lose data required for recovery.
- Bounded concurrency: concurrent ingestion must respect resource limits and preserve session isolation.

Each failure scenario defines its injection point, expected durable state, recovery action, final state, and the invariant it is intended to validate.

See the [System Integration Test Plan](docs/09-magnetar-integration-test-plan.md) for the complete scenario catalog, failure-to-invariant matrix, and testing principles.

The test plan describes the intended reliability coverage; implementation and verification of individual scenarios are tracked separately.




## Contributing

Contribution instructions will be published in `CONTRIBUTING.md`. Until then,
see the [Development guide](docs/08-development.md) and open an issue or
discussion before undertaking substantial changes.

## License

This project is licensed under the [Apache License 2.0](LICENSE).