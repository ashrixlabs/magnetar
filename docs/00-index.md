# Magnetar documentation

Welcome to the Magnetar documentation.

Magnetar collects files from configured sources on distributed Linux
environments, transfers them to a central server, verifies their content, and stores committed versions in S3-compatible object storage.

## Start here

-   [Project overview](01-overview.md) --- what Magnetar does, its design goals, and what it does not attempt to do.
-   [Architecture](02-architecture.md) --- the server, agents, database, staging storage, and object storage.
-   [Core concepts](03-core-concepts.md) --- the vocabulary used throughout the system.
-   [Ingestion lifecycle](04-ingestion-lifecycle.md) --- the sequence from file discovery to committed version.
-   [Reliability and recovery](05-reliability-and-recovery.md) --- durable upload behavior and background repair workflows.
-   [System integration test plan](09-magnetar-integration-test-plan.md) --- End-to-end scenarios, failure injection, recovery expectations and the failure-to-invariant matrix.



## Running Magnetar

-   [Getting started](06-getting-started.md) --- a practical path for preparing a local or test deployment.
-   [Configuration](07-configuration.md) --- how to inspect and document server and agent configuration.

## Developing Magnetar

-   [Development guide](08-development.md) --- local development, tests, and engineering conventions.

## Documentation status

This documentation describes the current design and known v0.1
implementation decisions.

