# Management Plane Design

**Document:** `03-design/management-plane.md`  
**Version:** 0.1  
**Status:** Proposed  
**Last Updated:** November 5, 2026

---

## 1. Purpose

This document defines the architecture and responsibilities of the Management Plane.

The Management Plane is responsible for managing the lifecycle and configuration of Edge Connectors deployed in customer environments.

It provides centralized control over:

- Connector registration.
- Connector identity.
- Authentication and authorization.
- Certificate issuance and lifecycle management.
- Configuration distribution.
- Connector health monitoring.
- Heartbeats and status reporting.
- Connector activation and deactivation.
- Fleet-level visibility.

The Management Plane is logically independent of document ingestion and processing.

Its primary responsibility is control and coordination, not bulk data transfer.

## 2. Design Principles

### 2.1 Separation of control and data planes

Management operations and document uploads must use separate logical interfaces.

The Management Plane handles relatively small control messages.

The Ingestion Plane handles potentially large document transfers.

This separation prevents bulk uploads from interfering with connector management and health reporting.

### 2.2 Outbound-first connectivity

Connectors initiate connections to the Management Plane.

The platform should not require arbitrary inbound access into customer networks.

### 2.3 Identity before trust

A connector must have a verifiable identity before receiving platform configuration or uploading documents.

Registration, authentication, and authorization are separate operations.

### 2.4 Versioned configuration

Configuration changes must be versioned.

A connector must be able to determine:

- Its current configuration version.
- Whether a newer configuration exists.
- Whether a configuration was successfully applied.
- Whether a configuration was rejected.

### 2.5 Offline tolerance

Connectors must tolerate temporary Management Plane unavailability.

They should continue operating using their last valid configuration, subject to its expiration and revocation policy.

### 2.6 Auditable management

Security-sensitive management operations must be auditable.

Examples include:

- Connector registration.
- Certificate issuance.
- Certificate revocation.
- Configuration changes.
- Connector deactivation.
- Source authorization changes.

## 3. Management Plane Architecture

The Management Plane contains the following logical components.

| Component | Responsibility |
|---|---|
| Registration API | Handles initial connector registration |
| Identity Manager | Maintains connector identity and status |
| Certificate Manager | Handles certificate issuance and lifecycle |
| Configuration Manager | Stores and distributes connector configuration |
| Heartbeat Handler | Receives connector liveness reports |
| Fleet Manager | Provides fleet-level operations and visibility |
| Audit Logger | Records security-sensitive management events |

These components may initially run inside one Go service.

They do not need to become separate deployments in V1.

### 3.1 Component diagram

```mermaid id="z7m2xq"
flowchart TD
    C[Edge Connectors]

    subgraph MP[Management Plane]
        API[Registration and Management API]
        IM[Identity Manager]
        CM[Certificate Manager]
        CFG[Configuration Manager]
        HB[Heartbeat Handler]
        FM[Fleet Manager]
        AL[Audit Logger]
    end

    DB[(PostgreSQL)]

    C <--> API
    C <--> CFG
    C --> HB

    API --> IM
    API --> CM
    API --> AL

    IM --> DB
    CM --> DB
    CFG --> DB
    HB --> DB
    FM --> DB
    AL --> DB
```

## 4. Connector Identity Model

Every registered connector receives a unique platform identity.

A connector identity represents one installed connector instance, not an entire customer organization.

### 4.1 Identity hierarchy

The proposed hierarchy is:

```text
Platform
   |
   +-- Tenant
         |
         +-- Connector
         |     |
         |     +-- Certificate
         |     +-- Configuration
         |     +-- Health Status
         |
         +-- Connector
               |
               +-- Certificate
               +-- Configuration
               +-- Health Status
```

### 4.2 Identifiers

| Identifier | Responsibility |
|---|---|
| `tenant_id` | Customer tenant |
| `connector_id` | Unique connector instance |
| `source_id` | Configured filesystem source |
| `certificate_id` | Certificate record |
| `config_version` | Configuration version |

A connector may manage multiple configured filesystem sources, subject to tenant authorization.

The connector must not be allowed to access sources belonging to another tenant.

### 4.3 Connector lifecycle

Proposed connector states:

```text
PENDING
   |
   v
REGISTERED
   |
   v
ACTIVE
   |
   +------> SUSPENDED
   |
   +------> REVOKED

SUSPENDED
   |
   +------> ACTIVE
   |
   +------> REVOKED
```

| State | Meaning |
|---|---|
| PENDING | Registration has started but is incomplete |
| REGISTERED | Identity exists but activation is incomplete |
| ACTIVE | Connector is authorized to operate |
| SUSPENDED | Temporarily disabled |
| REVOKED | Permanently decommissioned or revoked |

A revoked connector must not regain authorization through an ordinary configuration refresh.

Re-registration should create a new connector identity unless an explicit recovery policy says otherwise.

## 5. Connector Registration

Registration establishes the connector's initial identity.

The initial process should use a controlled enrollment mechanism rather than allowing anonymous connectors to create arbitrary identities.

### 5.1 Proposed enrollment workflow

1. A tenant administrator creates an enrollment request through the platform.
2. The platform generates a short-lived enrollment token.
3. The connector receives the token through an operator-controlled installation process.
4. The connector initiates an outbound registration request.
5. The Management Plane validates the token.
6. The platform creates a connector identity associated with the tenant.
7. The connector receives its identity and certificate enrollment instructions.
8. The connector obtains its client certificate.
9. The platform activates the connector according to the enrollment policy.
10. The connector retrieves its initial configuration.

```mermaid id="r52n6f"
sequenceDiagram
    participant A as Tenant Administrator
    participant M as Management Plane
    participant C as Edge Connector
    participant DB as PostgreSQL

    A->>M: Create enrollment request
    M->>DB: Store short-lived token
    M-->>A: Enrollment token

    C->>M: Register using token
    M->>DB: Validate token and create identity
    DB-->>M: Connector identity
    M-->>C: Connector ID + enrollment response

    C->>M: Request certificate enrollment
    M->>DB: Record certificate
    M-->>C: Client certificate

    C->>M: Authenticate using mTLS
    M-->>C: Initial configuration
```

The exact certificate enrollment protocol is an implementation decision.

Possible approaches include a certificate-signing request flow or an established certificate enrollment protocol.

### 5.2 Enrollment token requirements

Enrollment tokens should be:

- Cryptographically random.
- Short-lived.
- Single-use.
- Bound to a tenant and intended enrollment scope.
- Stored securely.
- Revocable.
- Excluded from application logs.

The platform must prevent token reuse and race conditions during registration.

## 6. Certificate Management

The platform uses mTLS to authenticate connectors.

Each connector should have an independently managed certificate identity.

### 6.1 Certificate lifecycle

```text
ENROLLMENT
    |
    v
ISSUED
    |
    v
ACTIVE
    |
    +------> RENEWED
    |
    +------> REVOKED
    |
    +------> EXPIRED
```

### 6.2 Certificate requirements

Certificates should:

- Be issued by a platform-controlled or trusted certificate authority.
- Identify the connector unambiguously.
- Include appropriate client-authentication usage.
- Have a defined expiration.
- Support rotation before expiration.
- Be revocable.
- Be validated on every authenticated connection.

The Management Plane must verify that the certificate identity maps to an active connector record.

A valid certificate belonging to a suspended or revoked connector must not grant operational access.

### 6.3 Rotation

The connector should renew its certificate before expiration.

A safe rotation process should:

1. Generate or obtain new key material.
2. Submit a renewal request using its existing authenticated identity.
3. Receive a new certificate.
4. Validate the certificate.
5. Persist the new certificate securely.
6. Establish a new authenticated connection.
7. Confirm successful authentication.
8. Retire the old certificate according to the rotation policy.

Avoid a rotation process that invalidates the old certificate before the connector has successfully established the new identity.

### 6.4 Private-key protection

Private keys should be generated and stored locally.

Requirements:

- Restrict filesystem permissions.
- Avoid embedding private keys in configuration files.
- Prefer OS-supported secure key storage where available.
- Never transmit private keys to the Management Plane.
- Support key replacement and certificate revocation.

Hardware-backed key storage may be considered later.

## 7. Configuration Management

The Management Plane distributes configuration to registered connectors.

Configuration determines what the connector should synchronize and how it should operate.

### 7.1 Configuration contents

A configuration may include:

```yaml
connector:
  id: connector-123

sources:
  - id: source-001
    type: filesystem
    path: /data/documents
    enabled: true
    include:
      - "**/*.pdf"
      - "**/*.docx"
    exclude:
      - "**/temporary/**"

sync:
  reconciliation_interval: 5m
  stability_interval: 10s
  max_file_size_bytes: 104857600

upload:
  max_concurrent_uploads: 4
  max_retries: 5

resources:
  max_scan_workers: 2
  max_hash_workers: 2
```

This is an illustrative configuration.

The actual schema should be versioned and validated before distribution.

### 7.2 Configuration versioning

Each configuration update receives a monotonically increasing version within the connector's configuration history.

For example:

```text
version 1 -> initial configuration
version 2 -> added filesystem source
version 3 -> changed upload concurrency
version 4 -> disabled filesystem source
```

The connector reports:

- Currently applied version.
- Last successfully applied version.
- Last configuration error.
- Configuration application timestamp.

The Management Plane must distinguish between a configuration being delivered and a configuration being successfully applied.

### 7.3 Configuration delivery

The connector periodically requests configuration updates.

A simple V1 mechanism:

```http
GET /api/v1/connectors/{connector_id}/config
If-None-Match: "config-version-12"
```

If no change exists, the server can return:

```http
304 Not Modified
```

If a new configuration exists:

```http
200 OK
ETag: "config-version-13"
```

The response contains the new configuration.

An ETag or explicit version field allows efficient polling.

Long-lived streaming configuration channels can be considered later if polling becomes inefficient.

### 7.4 Configuration application

The connector must not blindly apply received configuration.

It should:

1. Parse the configuration.
2. Validate its schema.
3. Validate paths and permissions.
4. Validate resource limits.
5. Check version monotonicity.
6. Persist the new configuration.
7. Apply changes to running components.
8. Report the result.

If application fails, the connector should retain the last known valid configuration.

Configuration updates should not silently destroy existing synchronization state.

### 7.5 Configuration security

The Management Plane must authorize configuration changes.

The connector must validate that configuration belongs to its authenticated identity.

Sensitive values should not be embedded directly in ordinary configuration payloads.

Credentials and secrets should use a separate protected distribution mechanism or narrowly scoped references.

## 8. Heartbeats and Health Reporting

The connector periodically reports its health.

Heartbeats provide operational visibility and help detect unavailable or disconnected connectors.

### 8.1 Heartbeat contents

A heartbeat may include:

- Connector ID.
- Connector version.
- Applied configuration version.
- Uptime.
- Last successful reconciliation.
- Number of pending files.
- Number of active uploads.
- Local storage health.
- CPU and memory usage.
- Last successful platform communication.
- Current health state.

The heartbeat should avoid unnecessary high-cardinality data and sensitive filesystem details.

### 8.2 Heartbeat endpoint

```http
POST /api/v1/connectors/{connector_id}/heartbeat
```

Example request:

```json
{
  "connector_version": "0.1.0",
  "config_version": 13,
  "uptime_seconds": 3600,
  "health": "HEALTHY",
  "metrics": {
    "pending_files": 12,
    "active_uploads": 2,
    "last_reconciliation_at": "2026-11-05T16:00:00Z"
  }
}
```

The server derives the connector identity from the authenticated certificate and verifies that the requested connector ID matches.

### 8.3 Heartbeat interval

An initial heartbeat interval of 30 seconds is proposed.

The platform should use a larger offline threshold to tolerate network delays and temporary interruptions.

For example:

- Heartbeat interval: 30 seconds.
- Suspected offline: 90 seconds without a successful heartbeat.
- Offline: 180 seconds without a successful heartbeat.

These values are starting points and should be configurable.

Heartbeat scheduling should include jitter to avoid synchronized traffic from large connector fleets.

### 8.4 Health states

| State | Meaning |
|---|---|
| HEALTHY | Core connector functions operating normally |
| DEGRADED | Connector operates with limited functionality |
| UNHEALTHY | Critical local failure prevents normal operation |
| UNKNOWN | Insufficient recent health information |

A connector that stops reporting heartbeats should be marked offline separately from its last reported local health state.

A missing heartbeat does not prove the connector process crashed. It may indicate a network partition or Management Plane outage.

## 9. Fleet Management

The Fleet Manager provides tenant administrators with a view of registered connectors.

V1 should support:

- Listing connectors.
- Viewing connector details.
- Viewing current configuration version.
- Viewing last heartbeat.
- Viewing health state.
- Suspending a connector.
- Revoking a connector.
- Issuing configuration updates.
- Viewing certificate status.
- Viewing recent audit events.

The fleet-management API must enforce tenant-level authorization.

A tenant administrator must never be able to inspect or modify another tenant's connectors.

## 10. PostgreSQL Data Model

The following tables are proposed.

### 10.1 `connectors`

| Column | Purpose |
|---|---|
| id | Connector ID |
| tenant_id | Tenant ownership |
| name | Human-readable name |
| status | Lifecycle state |
| version | Installed connector version |
| current_config_version | Current configuration version |
| last_heartbeat_at | Last successful heartbeat |
| last_seen_at | Last authenticated communication |
| created_at | Registration timestamp |
| updated_at | Last update |

### 10.2 `connector_enrollment_tokens`

| Column | Purpose |
|---|---|
| id | Enrollment record |
| tenant_id | Intended tenant |
| token_hash | Hash of enrollment token |
| expires_at | Expiration |
| consumed_at | Single-use consumption timestamp |
| created_by | Administrative identity |
| created_at | Creation timestamp |

Store token hashes rather than plaintext tokens wherever practical.

### 10.3 `connector_certificates`

| Column | Purpose |
|---|---|
| id | Certificate record |
| connector_id | Connector identity |
| serial_number | Certificate serial |
| fingerprint | Certificate fingerprint |
| status | Certificate lifecycle |
| issued_at | Issuance timestamp |
| expires_at | Expiration timestamp |
| revoked_at | Revocation timestamp |

Private keys are not stored in this table.

### 10.4 `connector_configs`

| Column | Purpose |
|---|---|
| id | Configuration record |
| connector_id | Target connector |
| version | Configuration version |
| config_data | Validated configuration |
| config_hash | Configuration integrity digest |
| created_by | Administrative identity |
| created_at | Creation timestamp |

A uniqueness constraint should exist on:

```text
(connector_id, version)
```

### 10.5 `connector_heartbeats`

Heartbeat history may be retained for operational analysis.

| Column | Purpose |
|---|---|
| id | Heartbeat record |
| connector_id | Connector identity |
| config_version | Applied configuration |
| health_status | Reported health |
| metrics | Bounded metrics payload |
| received_at | Server receipt time |

For high-volume fleets, heartbeat history may require retention policies or aggregation.

The `connectors` table should still maintain the latest known heartbeat state without requiring expensive historical queries.

### 10.6 `audit_events`

Records security-sensitive management operations.

Suggested fields:

- Event ID.
- Tenant ID.
- Actor identity.
- Target connector ID.
- Event type.
- Structured event details.
- Timestamp.
- Request or correlation ID.

Audit events should be protected against unauthorized modification.

## 11. Control-Plane Availability

The Management Plane must not become an unnecessary dependency for every data-transfer operation.

### 11.1 Temporary outage

If the Management Plane becomes unavailable:

- Existing connectors continue using their last valid configuration.
- Existing certificates remain usable until expiration or revocation becomes known.
- Uploads may continue if the connector remains authenticated and authorized by the Ingestion Plane.
- Heartbeats and configuration updates are retried.
- Local synchronization state remains intact.

This behavior is subject to explicit security and configuration-expiration policies.

### 11.2 Revocation propagation

Certificate revocation is more complicated when connectors and services are distributed.

The platform must not rely exclusively on the Management Plane to communicate revocation.

The Ingestion Plane must independently enforce connector authorization using sufficiently fresh identity and revocation information.

For V1, this may involve checking PostgreSQL-backed connector status or a securely maintained authorization cache.

A cache must have a defined freshness limit.

A revoked connector must not remain authorized indefinitely because a downstream service has stale state.

### 11.3 Configuration expiration

A future configuration policy may include:

- Configuration expiration.
- Maximum offline operation duration.
- Emergency disable instructions.
- Required configuration versions.

The default behavior must balance availability and security.

An expired configuration should not silently authorize new filesystem sources.

## 12. Communication Model

The connector communicates with the platform through outbound authenticated connections.

| Operation | Direction | Plane |
|---|---|---|
| Registration | Connector → Platform | Management |
| Certificate renewal | Connector → Platform | Management |
| Heartbeat | Connector → Platform | Management |
| Configuration retrieval | Connector → Platform | Management |
| Upload session creation | Connector → Platform | Ingestion |
| Document upload | Connector → Platform | Ingestion |
| Upload status reconciliation | Connector → Platform | Ingestion |

The Management and Ingestion interfaces may initially share infrastructure or a domain name, but their logical APIs and responsibilities should remain separate.

## 13. Security Model

### 13.1 Authentication

- mTLS authenticates registered connectors.
- Enrollment tokens establish initial identity.
- Certificates have bounded validity periods.
- Certificate rotation must preserve a safe transition.
- Revoked connector identities must be rejected.

### 13.2 Authorization

Every operation must verify:

- Tenant ownership.
- Connector status.
- Source access.
- Requested configuration scope.
- Certificate status.
- Administrative permissions where applicable.

Authentication alone is not authorization.

### 13.3 Administrative security

Administrative management operations require strong authorization.

In particular:

- Creating enrollment tokens.
- Suspending connectors.
- Revoking certificates.
- Changing filesystem sources.
- Modifying resource limits.
- Disabling connector policies.

These operations should produce audit records.

### 13.4 Abuse prevention

The Management Plane should protect against:

- Enrollment-token brute force.
- Token replay.
- Certificate impersonation.
- Unauthorized configuration changes.
- Heartbeat flooding.
- Tenant enumeration.
- Excessive registration attempts.
- Oversized configuration payloads.

Apply rate limits and request validation.

## 14. Observability

Suggested Management Plane metrics:

| Metric | Description |
|---|---|
| `management_connectors_registered_total` | Total registered connectors |
| `management_connectors_active` | Active connectors |
| `management_connectors_offline` | Connectors considered offline |
| `management_heartbeats_received_total` | Heartbeats received |
| `management_heartbeat_processing_seconds` | Heartbeat processing time |
| `management_config_updates_total` | Configuration updates |
| `management_config_apply_failures_total` | Reported application failures |
| `management_certificate_renewals_total` | Certificate renewals |
| `management_certificate_expirations_total` | Certificate expirations |
| `management_authentication_failures_total` | Failed authentication |
| `management_authorization_failures_total` | Failed authorization |

Logs should include connector identity, tenant identity, operation type, result, and correlation ID.

Avoid logging enrollment tokens, private keys, certificates' private material, or secret configuration values.

## 15. Testing Strategy

### 15.1 Registration tests

- Valid enrollment token.
- Expired token.
- Reused token.
- Token belonging to another tenant.
- Concurrent registration attempts.
- Revoked connector attempting registration.

### 15.2 Certificate tests

- Valid certificate.
- Expired certificate.
- Revoked certificate.
- Unknown certificate.
- Certificate belonging to another connector.
- Certificate rotation.
- Failed certificate renewal.
- Old certificate during rotation overlap.

### 15.3 Configuration tests

- Valid configuration.
- Invalid configuration schema.
- Older configuration version.
- Duplicate configuration version.
- Invalid filesystem path.
- Unauthorized source assignment.
- Connector restart during configuration application.
- Management Plane outage during update.

### 15.4 Heartbeat tests

- Normal heartbeat.
- Delayed heartbeat.
- Duplicate heartbeat.
- Missing heartbeat.
- Heartbeat from revoked connector.
- Heartbeat after network partition.
- Large fleet with synchronized startup.
- Database outage during heartbeat processing.

### 15.5 Availability tests

- Management Plane unavailable.
- Ingestion Plane available during Management Plane outage.
- Connector restart during Management Plane outage.
- Certificate expiration while offline.
- Revocation propagation to Ingestion Plane.
- Stale authorization cache.

## 16. Initial Implementation Scope

V1 should include:

- Connector registration.
- Short-lived enrollment tokens.
- Connector identity persistence.
- mTLS authentication.
- Certificate issuance and renewal.
- Connector lifecycle management.
- Versioned configuration storage.
- Configuration polling.
- Configuration validation and application reporting.
- Heartbeats.
- Fleet status.
- Basic administrative operations.
- Audit events.
- Tenant-scoped authorization.

Deferred:

- Long-lived bidirectional management streams.
- Advanced remote command execution.
- Multi-region control-plane replication.
- Hardware-backed certificate storage.
- Sophisticated fleet rollout orchestration.
- Automatic connector software upgrades.
- Complex configuration rollout strategies.

Remote command execution and automatic upgrades require additional security design and should not be introduced casually.

## 17. Open Design Questions

| ID | Question |
|---|---|
| MP-001 | What enrollment mechanism should V1 use? |
| MP-002 | Should certificate issuance use a custom CSR flow or an established enrollment protocol? |
| MP-003 | What certificate lifetime should be used? |
| MP-004 | How should revocation information reach the Ingestion Plane? |
| MP-005 | What is the maximum permitted offline operation duration? |
| MP-006 | Should configuration use polling or a long-lived connection? |
| MP-007 | What should happen when configuration validation fails? |
| MP-008 | Should configuration updates support staged rollout? |
| MP-009 | How long should heartbeat history be retained? |
| MP-010 | What permissions should tenant administrators have? |
| MP-011 | How should connector software upgrades work in future versions? |
| MP-012 | How should revoked connector identities be handled during recovery? |
| MP-013 | What should the default heartbeat and offline thresholds be? |
| MP-014 | Should certificate revocation be checked online or through a bounded authorization cache? |
| MP-015 | How should configuration secrets be distributed and rotated? |

## 18. Design Decisions and Constraints

Proposed V1 decisions:

1. The Management Plane is implemented in Go.
2. Every connector has a unique platform identity.
3. Connector enrollment requires a short-lived, single-use token.
4. Connectors authenticate using mTLS.
5. Certificates are independently managed per connector.
6. Configuration is versioned and validated before application.
7. Configuration retrieval initially uses HTTP polling.
8. Connectors report periodic heartbeats.
9. Fleet management is tenant-scoped.
10. Security-sensitive operations are audited.
11. The Management Plane does not transfer document contents.
12. Existing connectors can tolerate temporary Management Plane outages.
13. The Ingestion Plane independently enforces connector authorization.
14. Connector revocation must propagate across platform boundaries.
15. Management components initially run as one logical Go service.

These are proposed V1 constraints. Certificate enrollment, revocation freshness, and offline authorization policies require explicit implementation decisions.

## 19. Next Document

**Next:** `03-design/document-processing-pipeline.md`

The next document will define the actual document-processing pipeline:

- Raw document retrieval.
- Input validation.
- Docling extraction.
- Layout preservation.
- Structure-aware chunking.
- FastEmbed integration.
- Embedding batching.
- Qdrant indexing.
- Processing-version metadata.
- Resource isolation.
- Pipeline failure handling.
- Reprocessing and model-version changes.

The goal is to make document processing measurable, reproducible, and safe under failures rather than treating it as a single opaque worker operation.