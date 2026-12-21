# Getting started

This guide describes the currently implemented server workflow.

The edge agent, agent source scanner, and management UI are not implemented
yet. The server CLI can currently start the server and create or rotate agent
credentials.

## What you need

A server test deployment needs:

- A Linux or supported Go environment for the central server.
- A supported metadata database: SQLite or PostgreSQL.
- A writable staging directory on the server.
- An S3-compatible object-storage service and bucket.

For local development, the server, SQLite database, staging directory, and an
S3-compatible test service can run on one machine.

## Deployment model

The current v0.1 design assumes one active server process for a given
database and staging area.

## First-run sequence

### 1. Build the server

Use the Go version declared in `go.mod`, then build from the repository root:

```bash
go build -o magnetar-server ./cmd/magnetar-server
```

The resulting binary provides `start`, `create-agent`, and `rotate-agent`
subcommands.

### 2. Prepare metadata storage

Choose one metadata backend:

- SQLite for a simpler file-backed deployment.
- PostgreSQL when using a separate database service.

The server opens the configured repository and applies its startup migration
process. Back up an existing database before starting a newer build.

### 3. Prepare staging storage

Create the server staging directory on a filesystem with enough free space for
concurrent and incomplete uploads.

Restrict access to the service account. Do not place the staging directory
inside an agent-controlled source tree.

Staging capacity is operationally important: incomplete uploads consume disk
until they are completed or expired and cleaned up.

### 4. Prepare object storage

Create or select an S3-compatible bucket and configure the server with the
endpoint and credentials from [07-configuration.md](07-configuration.md).

Ensure the server can perform the object operations required by commit and
reconciliation.

### 5. Configure and start the server

Copy or edit [configs/magnetar.yaml](../configs/magnetar.yaml). Unknown fields
are rejected by the YAML loader.

Configure at minimum:

- gRPC network listener.
- Metadata database.
- Staging directory.
- Object storage.
- Worker and resource limits.

Configure HTTP admin credentials before starting the server. The preferred
form is `MAGNETAR_ADMIN_PASSWORD_HASH`; for local development,
`MAGNETAR_ADMIN_PASSWORD` can be used with a password of at least 8 characters:

```bash
export MAGNETAR_ADMIN_PASSWORD='change-me'
```

Start the server:

```bash
./magnetar-server start --config configs/magnetar.yaml
```

The server loads, validates, and applies the configuration before listening.
The HTTP listener at `http.address` provides `GET /healthz`, `GET /readyz`,
and `GET /metrics`, plus the authenticated management API under `/api`.
See [Configuration](07-configuration.md#http-admin-credentials) for credential
details.

### 6. Create an agent identity

Use the server CLI to issue an agent credential:

```bash
./magnetar-server create-agent \
  --config configs/magnetar.yaml \
  --name "test-agent"
```

The command prints the agent ID and a plaintext credential once. Copy and
store the credential securely.

Treat the credential as a secret. Do not put it in shell history, logs,
screenshots, or source control.

The server stores a credential verifier instead of the plaintext credential.

### 7. Rotate a credential

To replace an existing active agent credential:

```bash
./magnetar-server rotate-agent \
  --config configs/magnetar.yaml \
  --id "<agent-id>"
```

The old credential becomes invalid. The agent implementation that would consume
the credential is not yet present.

## Agent and UI status

The following workflows are not available in the current implementation:

- Edge-agent source configuration and scanning.
- Outbound agent credential use.
- File discovery and resumable chunk transfer from a running agent.
- Downstream outbox delivery.

The HTTP management API is implemented, but its web management UI may not
yet be available or complete in every deployment.

Do not assume that a server is a complete end-to-end ingestion deployment until
these components are implemented and verified.

## First server test cases

Before using valuable data, test the server storage and recovery layers:

- SQLite and PostgreSQL repository operations.
- A staging directory write and restart.
- S3 object promotion.
- Server restart during promotion or cleanup.
- A staging disk capacity failure.
- Object-storage timeout or loss of response.
- Database failure during an upload state transition.
- Cleanup and reconciliation after interrupted work.

## Production readiness

Before production use, document and validate:

- Backup and restore for the metadata database.
- Staging filesystem capacity and monitoring.
- Object-storage durability, permissions, and lifecycle policies.
- Credential protection and rotation procedure.
- TLS certificate renewal, after agent transport TLS is implemented.
- Log retention and monitoring.
- Shutdown and restart procedures.
- Recovery and reconciliation procedures.
- The single-active-server-process constraint.

The server workflow above reflects the current CLI and configuration schema.
Update this guide when the agent, HTTP management service, outbox, TLS, or
deployment procedures gain implementation support.
