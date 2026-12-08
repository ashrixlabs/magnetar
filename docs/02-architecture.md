# Magnetar architecture

## System context

Magnetar has two primary runtime roles:

1.  A central server that owns authoritative ingestion state.
2.  Edge agents that discover files and initiate outbound transfers.

The server communicates with a metadata database, local staging storage,
and S3-compatible object storage.

![Architecture](assets/arch.jpg)

The diagram is conceptual. It does not prescribe a deployment topology
or imply that all components must run on separate machines.

## Central server

The server is responsible for:

-   Authenticating agents using issued credentials.
-   Deriving the authenticated agent identity from the authentication context rather than trusting a client-supplied identity.
-   Managing agent and source metadata.
-   Publishing agent configuration revisions.
-   Accepting upload initialization and chunk requests.
-   Persisting upload-session state and durable offsets.
-   Scheduling finalization and commit work.
-   Recovering interrupted uploads.
-   Expiring incomplete sessions and cleaning terminal staging files.
-   Reconciling database object metadata with object storage.

The server's database is authoritative for upload-session state.
Agent-local state is useful for resumption and recovery but does not
override server state.

## Edge agent

The agent runs in the environment containing the source files. It:

-   Connects outbound to the central server.
-   Authenticates using its issued credential.
-   Obtains centrally managed configuration.
-   Scans configured sources.
-   Tracks observations and upload progress locally.
-   Transfers file content in chunks.
-   Resumes from the server-reported durable offset after interruptions.

The current design is scan-first, with periodic reconciliation.
Filesystem notifications may be introduced as an optimization, but
correctness must not depend exclusively on receiving notifications.

The agent is Linux-oriented in v0.1. The filesystem handling design rejects symlinks and treats non-UTF-8 paths as unsupported observations that should be reported rather than silently misrepresented.


## Communication

Agent-to-server communication uses outbound gRPC over TLS on TCP. The
agent initiates the connection; the server does not need to initiate a
connection into the remote site.

Upload operations are unary RPCs in the current protocol:

-   `OpenOrResumeUpload`
-   `UploadChunk`
-   `FinalizeUpload`

Control configuration is obtained through heartbeat/configuration
polling rather than relying on a permanent bidirectional control stream.


## Metadata database

The server supports PostgreSQL and SQLite metadata backends through
repository interfaces.

The database stores metadata such as:

-   Agents and credential hash.
-   Agent configuration revisions and applied revision state.
-   Sources and their ownership/configuration.
-   Upload sessions and durable offsets.
-   Content-object metadata.
-   Ingested logical versions.
-   Outbox for events

The database is the authority for whether an upload is committed. A file existing in object storage does not by itself mean the logical ingestion transaction committed.

SQLite is configured for a local file-backed deployment with a single
open connection in the current implementation. PostgreSQL is available
for deployments that need a separate database service. Backend selection does not automatically provide multi-server coordination.

## Staging storage

Staging storage holds bytes while an upload is incomplete or awaiting
to be committed. A server-generated staging key is associated with the upload session.

The chunk protocol orders operations as follows:

1.  Write the chunk to the staging file.
2.  Synchronize the staging file.
3.  Commit the new durable offset in the database.
4.  Acknowledge the offset to the agent.

Recovery compares the staging file size with the database offset and
reconciles excess or missing bytes according to the upload state.

The staging implementation is designed to constrain filesystem
operations to the staging directory, reject symlinks and unexpected file types, and avoid following attacker-controlled paths.

## Object storage

After finalization verifies the complete content, it is committed to the S3-compatible object storage.

Object keys are deterministic and content-addressed using the SHA-256
digest. Existing objects are verified before reuse. The database
transaction then records the content object, logical version, and
committed upload session atomically.

An object upload may succeed while the database transaction fails. In
that case, the session remains eligible for retry; the next commit
attempt verifies the existing object and its hash before committing metadata.

## Background workers

The current design includes bounded background work for:

-   Finalization and hashing.
-   Promotion to object storage.
-   Upload expiration and staging cleanup.
-   Database/object-storage reconciliation.

Workers must have bounded concurrency and well-defined shutdown
behavior. Interrupted work must remain retryable or rediscoverable from
durable state.

## Deployment boundary and current limitation

The current v0.1 design assumes one active server process for a given
database and staging area. Admission semaphores and keyed locks are
process-local. They do not coordinate multiple replicas.

Do not deploy multiple active server instances against shared state
unless distributed coordination, staging ownership, and concurrency
semantics have been designed and tested.
