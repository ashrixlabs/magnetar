# Magnetar

![Magnetar logo](docs/simplified/assets/magnetar-logo.svg)

Magnetar is a distributed platform for collecting files from remote customer environments, moving them into a central system, processing them, and turning the resulting information into searchable, usable knowledge.

It is designed for organizations that need to work with data stored behind firewalls, private networks, and isolated infrastructure without exposing inbound services to those environments.

## Why Magnetar exists

Modern organizations often keep valuable data in systems that are difficult to reach:

- file servers and NAS devices
- Linux hosts and virtual machines
- private cloud environments
- branch offices and remote sites
- customer-controlled infrastructure

Magnetar solves that by combining:

- lightweight edge connectors
- outbound-first data collection
- durable ingestion and storage
- asynchronous processing jobs
- document extraction and chunking
- vector indexing for search and retrieval

## System overview

![Magnetar architecture](docs/simplified/assets/system-architecture.svg)

At a high level, the system works like this:

1. A connector runs inside a customer environment and discovers files.
2. The connector uploads selected files to the central ingestion layer.
3. The ingestion system stores the raw documents durably.
4. PostgreSQL tracks metadata, state, and jobs.
5. Python workers process the content and produce structured outputs.
6. The results are indexed and made available to downstream applications.

## Core principles

- Outbound-first communication from customer sites
- Durable metadata and state for critical transitions
- Separation of collection, ingestion, and processing
- Idempotent and retryable operations
- Lease-based worker coordination for recovery and safety
- Version-aware processing and publication
- Clear tenant and service boundaries

## Documentation

This project includes a simplified architecture guide designed for general understanding:

- [docs/simplified/README.md](docs/simplified/README.md) — entry point
- [docs/simplified/01-overview.md](docs/simplified/01-overview.md) — goals and problem statement
- [docs/simplified/02-architecture.md](docs/simplified/02-architecture.md) — system components and responsibilities
- [docs/simplified/03-data-flow.md](docs/simplified/03-data-flow.md) — how data moves through the system
- [docs/simplified/04-operations-and-security.md](docs/simplified/04-operations-and-security.md) — reliability, scaling, and security

The original, more detailed design documents remain available in the [docs](docs) directory for implementation-level reference.

## Main components

### Edge connector
A Go-based connector deployed near the source data. It watches files, detects changes, and uploads them securely to the platform.

### Management plane
A centralized control layer for registration, identity, configuration, and fleet operations.

### Ingestion plane
The central intake layer that validates uploads, persists metadata, and creates processing jobs.

### Storage layer
Uses PostgreSQL for metadata and job state, plus object storage for raw files and intermediate artifacts.

### Processing workers
Python-based workers that extract document structure, create chunks, and generate embeddings.

### Retrieval and indexing
Vector search and metadata services expose processed results to downstream users and applications.

## Project status

This repository is currently organized around architecture and system design. The documentation emphasizes a simplified general model of how the platform works and how the major subsystems fit together.

## License

This project is licensed under the terms described in the repository license file.
