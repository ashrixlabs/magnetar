# Magnetar

<p align="center">
  <img src="docs/assets/logo.png" alt="Magnetar logo" width="320">
</p>

**Magnetar is a Go-based file ingestion platform for collecting files from distributed environments and storing verified, versioned content centrally.**

It is designed around centrally managed, outbound-only edge agents that discover files in configured sources and transfer their content to a central server.
The central server validates uploads, verifies content integrity, stores content in S3-compatible object storage, and records committed file versions in a database.

The edge agent and downstream outbox are still under development. This repository
currently provides the central server, credential management CLI, data
repositories, and storage/recovery implementation.

It is designed for organizations that need to work with data stored behind firewalls, private networks, and isolated infrastructure without exposing inbound services to those environments.

## Why Magnetar?

Collecting files from remote environments is often complicated by unreliable networks, constrained upstream bandwidth, and the need to know exactly which version of a file was received.

Magnetar is designed around a small set of principles:

-   **Outbound-only agents:** edge agents initiate communication with the central server.
-   **Resumable transfer:** uploads use durable chunk offsets so interrupted transfers can resume.
-   **Content integrity:** complete files are verified using SHA-256 before promotion.
-   **Versioned ingestion:** the system records logical file versions independently of physical content deduplication.
-   **Recoverability:** server-side recovery and reconciliation workers handle interrupted work and storage inconsistencies.
-   **Operational simplicity:** the central metadata database can be SQLite or PostgreSQL, while file content is stored in S3-compatible object storage.


## Target end-to-end flow

The following describes the intended agent-to-server flow. The edge-agent
implementation and management UI are not available yet.

1.  An agent scans a configured source and observes files.
2.  The agent initializes an upload with the server.
3.  The file is transferred in chunks.
4.  The server durably records accepted bytes and acknowledges the durable offset.
5.  The server verifies the complete file's size and SHA-256 digest.
6.  Verified content is promoted to object storage.
7.  A database transaction records the content object, ingested version, and committed upload session.
8.  Background workers clean up terminal staging files and reconcile database metadata with object storage.

## Architecture at a glance
![Architecture](docs/assets/arch.jpg)
![Architecture2](docs/assets/arch2.jpg)

-   **Central server:** authenticates agent identities, coordinates uploads, records versions, and runs background ingestion workers.
-   **Edge agent:** planned to scan configured local sources and send file content to the server over outbound gRPC/TLS.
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

The edge agent and management UI are not implemented yet. The currently
usable server workflow is documented here:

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
- [Core concepts](docs/03-core-concepts.md) — Agents, sources, observations, sessions and versions.
- [Ingestion lifecycle](docs/04-ingestion-lifecycle.md) — End-to-end file ingestion
- [Reliability and recovery](docs/05-reliability-and-recovery.md) — Durability, retries, and recovery
- [Getting started](docs/06-getting-started.md) — First local server workflow
- [Configuration](docs/07-configuration.md) — Server configuration reference
- [Development](docs/08-development.md) — Build, test, and contribution workflow

## Development status

Magnetar is under active development. The central server's major ingestion
features are implemented and are being hardened through integration and
failure-model testing.

- **Implemented:** server foundation, agent credentials and identity, resumable
  upload protocol, staging, promotion, cleanup, reconciliation, and the
  SQLite/PostgreSQL repositories.
- **In progress:** integration tests, failure-model tests, process restart
  tests, and server hardening.
- **Not yet implemented:** the edge agent, downstream outbox, and complete
  management API/UI.

Interfaces, configuration, and operational procedures may change between
pre-v1 versions.


## Contributing

Contribution instructions will be published in `CONTRIBUTING.md`. Until then,
see the [Development guide](docs/08-development.md) and open an issue or
discussion before undertaking substantial changes.

## License

This project is licensed under the [Apache License 2.0](LICENSE).
