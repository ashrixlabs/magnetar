# Security Architecture

**Path:** `05-security/security-architecture.md`  
**Version:** 0.1  
**Status:** Draft

---

## 1. Purpose

This document defines the security architecture, threat model, trust boundaries, authentication mechanisms, authorization policies, and security controls for the platform.

The platform operates across multiple trust domains:

- Customer environments containing edge connectors and source documents.
- Public network connections between connectors and platform endpoints.
- Internal application services.
- Persistent storage systems.
- Python workers processing untrusted documents.
- Administrative interfaces and operators.

The architecture must protect:

1. Customer documents.
2. Tenant isolation.
3. Connector identities.
4. Credentials and cryptographic material.
5. Document processing infrastructure.
6. Vector indexes and retrieval results.
7. Management operations and configuration.
8. Operational and audit data.

Security is an architectural property. It cannot be delegated exclusively to the reverse proxy or authentication middleware.

## 2. Security principles

| Principle | Application |
|---|---|
| Zero trust | Never trust a request based solely on network location |
| Least privilege | Give each component only the permissions it needs |
| Defense in depth | Multiple independent security controls |
| Strong identity | Every connector and service has an identifiable identity |
| Explicit authorization | Authentication does not imply permission |
| Tenant isolation | Every data operation is tenant-scoped |
| Secure defaults | Disabled or restricted unless explicitly enabled |
| Immutable audit trail | Sensitive administrative actions are recorded |
| Secrets protection | Credentials are never treated as ordinary configuration |
| Untrusted input | Uploaded documents and metadata are potentially hostile |
| Fail closed | Authorization failures must not expose protected data |

## 3. Threat model

### 3.1 Assets

| Asset | Security objective |
|---|---|
| Raw documents | Confidentiality and integrity |
| Document metadata | Confidentiality and integrity |
| Vector embeddings | Tenant isolation and controlled access |
| Connector credentials | Confidentiality |
| TLS private keys | Confidentiality and integrity |
| Tenant identities | Integrity |
| Management configuration | Integrity and authenticity |
| Processing jobs | Integrity and controlled execution |
| PostgreSQL data | Confidentiality, integrity, availability |
| Object storage | Confidentiality, integrity, availability |
| Qdrant collections | Tenant isolation and integrity |
| Audit records | Integrity and accountability |

Embeddings should be treated as sensitive derived data. They are not automatically safe to expose merely because they are not the original documents.

### 3.2 Threat actors

The threat model considers:

- An unauthenticated internet attacker.
- A malicious or compromised connector.
- A compromised customer environment.
- A malicious tenant attempting cross-tenant access.
- A malicious document author.
- A compromised processing worker.
- An attacker with stolen service credentials.
- An insider with excessive administrative privileges.
- An attacker exploiting an exposed infrastructure dependency.

### 3.3 Security boundaries

```mermaid
flowchart TB
    subgraph Customer["Customer Trust Boundary"]
        C["Edge Connector"]
        F["Untrusted Source Files"]
        F --> C
    end

    subgraph Public["Public Network"]
        N["Untrusted Network"]
    end

    subgraph Platform["Platform Trust Boundary"]
        subgraph Ingress["Ingress Boundary"]
            MP["Management API"]
            IG["Ingestion API"]
            RA["Retrieval API"]
        end

        subgraph Internal["Internal Application Boundary"]
            S["Scheduler"]
            W["Python Workers"]
        end

        subgraph Data["Storage Boundary"]
            PG[("PostgreSQL")]
            O[("MinIO / S3")]
            Q[("Qdrant")]
        end
    end

    C --> N
    N --> MP
    N --> IG
    N --> RA

    MP --> PG
    IG --> PG
    IG --> O
    S --> PG
    W --> PG
    W --> O
    W --> Q
    RA --> PG
    RA --> Q
```

Each boundary represents a place where identity, authorization, input validation, and resource limits must be enforced.

An internal network is not itself a security boundary sufficient to authorize access.

## 4. Authentication architecture

Authentication answers:

**Who or what is making this request?**

Authorization answers:

**What is this identity allowed to do?**

The two must remain separate.

### 4.1 Connector authentication

Connectors communicate with the platform using authenticated outbound connections.

The preferred V1 approach is mutual TLS (mTLS).

Each connector receives:

- A unique connector identity.
- A client certificate.
- A corresponding private key.
- An associated tenant identity.
- An explicit set of permitted operations.

The platform validates the certificate and resolves its identity to an authorized connector record.

The platform must not accept a tenant ID supplied by the connector as proof of tenant ownership.

Tenant association comes from trusted server-side identity records.

### 4.2 Connector enrollment

Enrollment is a security-sensitive operation.

A possible lifecycle:

```mermaid
stateDiagram-v2
    [*] --> Unenrolled
    Unenrolled --> EnrollmentPending: Enrollment request
    EnrollmentPending --> Active: Approved and certificate issued
    EnrollmentPending --> Rejected: Approval denied
    Active --> RenewalPending: Certificate renewal
    RenewalPending --> Active: New certificate activated
    Active --> Revoked: Revocation
    Active --> Suspended: Administrative suspension
    Suspended --> Active: Explicit reactivation
    Revoked --> [*]
```

The enrollment process must prevent arbitrary clients from registering themselves as trusted connectors.

Possible controls:

- Short-lived enrollment tokens.
- Administrative approval.
- Tenant-scoped enrollment permissions.
- One-time token consumption.
- Rate limiting.
- Audit logging.
- Certificate issuance only after successful enrollment.

Enrollment tokens must be high entropy, time-limited, and stored securely.

### 4.3 Certificate lifecycle

The platform must support:

- Issuance.
- Secure delivery.
- Renewal.
- Rotation.
- Revocation.
- Expiration monitoring.
- Re-enrollment.

Private keys should not be transmitted in plaintext or stored in application databases without an explicit encryption and key-management design.

Certificate rotation should avoid unnecessarily interrupting healthy connectors.

Revocation must take effect according to a documented policy. Do not assume that certificate expiration alone is sufficient for incident response.

### 4.4 Human authentication

Administrative users and API consumers require a separate authentication model.

For V1:

- Use established authentication mechanisms rather than inventing a password protocol.
- Prefer an OIDC-compatible identity provider when human login is required.
- Support strong authentication and MFA for privileged accounts.
- Use short-lived access tokens.
- Validate token issuer, audience, signature, and expiration.
- Define explicit administrative roles.

Connector certificates must not automatically grant human administrative privileges.

## 5. Service-to-service authentication

Internal services should authenticate their communication partners.

For example:

| Source | Destination | Required identity |
|---|---|---|
| Management plane | PostgreSQL | Management DB role |
| Ingestion gateway | PostgreSQL | Ingestion DB role |
| Ingestion gateway | MinIO/S3 | Restricted object-storage credentials |
| Scheduler | PostgreSQL | Scheduler DB role |
| Worker | PostgreSQL | Worker DB role |
| Worker | MinIO/S3 | Restricted read credentials |
| Worker | Qdrant | Restricted indexing credentials |
| Retrieval API | PostgreSQL | Retrieval DB role |
| Retrieval API | Qdrant | Restricted query credentials |

Where practical, use TLS for internal service communication as well.

A shared database superuser or object-storage administrator credential across every service would defeat least privilege.

## 6. Authorization architecture

### 6.1 Tenant isolation

Every customer-owned resource belongs to a tenant.

Examples:

- Connectors.
- Documents.
- Document versions.
- Upload sessions.
- Processing jobs.
- Processing versions.
- Retrieval results.

Authorization must be checked at every service boundary.

The tenant context should be derived from authenticated identity and trusted database records.

Never rely on a client-supplied tenant ID as the sole authorization control.

### 6.2 Authorization flow

```mermaid
flowchart TD
    A["Incoming request"] --> B["Authenticate identity"]
    B --> C{"Identity valid?"}
    C -->|No| D["Reject"]
    C -->|Yes| E["Resolve trusted identity"]
    E --> F["Resolve tenant and permissions"]
    F --> G{"Operation authorized?"}
    G -->|No| H["Reject and audit"]
    G -->|Yes| I["Execute tenant-scoped operation"]
```

### 6.3 Database authorization

Database queries must include tenant scope where applicable.

Conceptually:

```sql
SELECT id, document_id, version_number
FROM document_versions
WHERE id = $1
  AND tenant_id = $2;
```

Do not fetch a record globally and rely on application code to remember tenant validation later.

PostgreSQL Row-Level Security (RLS) may provide an additional defense layer.

However, RLS must be implemented carefully:

- Application roles must not bypass RLS.
- Tenant context must be set safely for each transaction.
- Connection pooling must not leak tenant context between requests.
- Administrative and background-job access must have explicit policies.
- Tests must verify isolation under concurrent requests.

RLS is defense in depth, not a replacement for correct application authorization.

### 6.4 Qdrant authorization

Qdrant stores derived vector data.

Each vector should carry appropriate metadata, including:

- Tenant ID.
- Document ID.
- Document version ID.
- Processing version ID.
- Chunk identity.

Retrieval queries must enforce the appropriate tenant and processing-version filters.

However, Qdrant filtering alone is not the authorization authority.

The retrieval API must resolve the authorized tenant and eligible processing versions through trusted application state before searching.

Never expose unrestricted Qdrant credentials to clients.

### 6.5 Object storage authorization

Raw documents must not be publicly accessible by default.

Use:

- Private buckets.
- Restricted service credentials.
- Tenant-aware object ownership.
- Server-side authorization before reads.
- Short-lived signed URLs only when explicitly required.

Object keys should not be treated as secrets.

Knowing an object key must not grant access to its contents.

## 7. Network security

### 7.1 External endpoints

Expose only the endpoints required for platform operation.

Typical public endpoints:

- Connector management API.
- Connector upload API.
- Human or application retrieval API.

Administrative endpoints should have additional access restrictions.

### 7.2 Internal dependencies

The following services should remain private:

- PostgreSQL.
- MinIO/S3 administration.
- Qdrant.
- Internal metrics endpoints.
- Worker management interfaces.

Restrict inbound network access using host firewalls, container networking, cloud security groups, or equivalent controls.

### 7.3 Outbound restrictions

Workers should not have unrestricted outbound network access.

A document parser should not be able to contact arbitrary internal services or external destinations.

Restrict network access to required dependencies.

This helps reduce:

- Server-side request forgery (SSRF).
- Access to cloud metadata endpoints.
- Unauthorized data exfiltration.
- Lateral movement after worker compromise.

## 8. Untrusted document processing

This is one of the platform's highest-risk areas.

The platform accepts documents from customer environments and executes complex parsers against them.

A malicious document may exploit:

- PDF parser vulnerabilities.
- Image decoder vulnerabilities.
- Archive extraction vulnerabilities.
- Excessive decompression.
- Recursive object structures.
- Malformed metadata.
- Memory exhaustion.
- CPU exhaustion.
- Filesystem path manipulation.
- Unexpected network access.

### 8.1 Worker isolation

Workers must:

- Run as non-root.
- Use restricted filesystem permissions.
- Have no access to host-sensitive directories.
- Use bounded temporary storage.
- Have CPU and memory limits.
- Have processing timeouts.
- Limit concurrent document processing.
- Restrict outbound network access.
- Use narrowly scoped service credentials.
- Run with unnecessary Linux capabilities removed.

Where practical, use stronger process or container isolation for document parsing.

A container alone should not be treated as an absolute security boundary against kernel vulnerabilities.

### 8.2 Resource limits

Apply limits to:

- Maximum input document size.
- Maximum page count where supported.
- Maximum extraction time.
- Maximum memory consumption.
- Maximum temporary disk usage.
- Maximum image dimensions.
- Maximum archive expansion.
- Maximum chunks generated per document.

Limits should be enforced at multiple layers where possible.

### 8.3 Parser dependencies

Document-processing libraries should be:

- Version-pinned.
- Updated regularly.
- Scanned for known vulnerabilities.
- Tested against malformed documents.
- Included in a controlled dependency update process.

Do not assume a document is safe because it has a familiar extension or MIME type.

Validate file signatures and parser behavior.

## 9. API security

Every API endpoint must define:

- Authentication requirements.
- Authorization requirements.
- Input validation.
- Request size limits.
- Rate limits.
- Timeout behavior.
- Error handling.
- Audit requirements.

### 9.1 Input validation

Validate:

- Document size.
- File metadata.
- Upload session identifiers.
- Content checksums.
- Processing configuration.
- Search filters.
- Pagination parameters.
- Tenant-scoped identifiers.

Do not use client-controlled storage paths or internal resource identifiers without validation and authorization.

### 9.2 Request limits

Apply limits to:

- Request body size.
- Header size.
- Concurrent connections.
- Request duration.
- Upload duration.
- Search result count.
- Query complexity.
- Per-identity request rate.

### 9.3 Error handling

Errors should not reveal:

- Internal filesystem paths.
- Database connection strings.
- SQL queries.
- Stack traces.
- Internal hostnames.
- Secret values.
- Other tenants' resource identifiers.

Return stable error codes and useful but bounded diagnostic messages.

Detailed diagnostics belong in protected logs.

### 9.4 Idempotency and replay protection

Security-sensitive operations should be resistant to replay where appropriate.

Examples:

- Connector enrollment.
- Certificate rotation.
- Upload commit.
- Configuration acknowledgment.
- Administrative state changes.

Use expiring tokens, one-time credentials, idempotency keys, and server-side state transitions as appropriate.

Do not confuse idempotency with authorization: a repeated operation must still be authorized.

## 10. Secrets and cryptographic material

### 10.1 Secret categories

| Secret | Access |
|---|---|
| Connector private key | Corresponding connector |
| Certificate authority key | Restricted certificate authority service or operator |
| PostgreSQL credentials | Individual service roles |
| Object storage credentials | Specific service permissions |
| Qdrant API credentials | Specific service permissions |
| Human session tokens | Authorized user session |
| Backup encryption keys | Restricted recovery operators |

### 10.2 Storage requirements

Secrets should:

- Never be committed to source control.
- Never be included in container images.
- Never be logged.
- Have restricted filesystem permissions.
- Be rotated according to policy.
- Be revoked when compromised.
- Be excluded from ordinary application configuration exports.

Production deployments should use a dedicated secret management solution where available.

### 10.3 Encryption

Use TLS for network communication.

For stored data, define encryption at rest through the storage platform or underlying infrastructure.

The security model should distinguish:

- Encryption in transit.
- Encryption at rest.
- Application-level encryption.
- Key management and rotation.

Encryption at rest does not protect data from an application service that already has permission to read it.

## 11. Administrative security

Administrative operations can affect multiple tenants and must receive stronger controls.

Examples:

- Registering or revoking connectors.
- Changing tenant configuration.
- Modifying document retention policies.
- Retrying permanently failed jobs.
- Deleting documents.
- Changing processing configurations.
- Managing credentials.
- Modifying user permissions.

Require:

- Explicit authorization.
- Audit logging.
- Clear operator identity.
- Validation of destructive actions.
- Additional confirmation for high-impact operations where appropriate.

Avoid shared administrator accounts.

## 12. Audit logging

Audit records should capture security-relevant operations.

Examples:

| Event | Information |
|---|---|
| Connector enrollment | Actor, tenant, connector, timestamp |
| Certificate rotation | Connector, certificate identifier, result |
| Certificate revocation | Actor, target, reason |
| Login failure | Identity reference, source, timestamp |
| Authorization failure | Actor, operation, resource category |
| Configuration change | Actor, version, affected tenant |
| Document deletion | Actor, document version, reason |
| Administrative retry | Actor, job, previous state, new state |
| Permission change | Actor, affected identity, permission |

Audit logs should be protected from ordinary application modification.

Avoid recording secrets or raw document contents.

Define retention and access policies separately from normal diagnostic logs.

## 13. Data lifecycle and deletion security

Document deletion must account for all representations of customer data:

- Raw object.
- PostgreSQL metadata.
- Processing jobs.
- Qdrant vectors.
- Intermediate extraction artifacts.
- Temporary worker files.
- Backups, according to retention policy.

A deletion request must not be treated as complete merely because a PostgreSQL row has been deleted.

Define:

- Logical deletion.
- Physical object deletion.
- Vector cleanup.
- Retry behavior.
- Backup expiration.
- Audit evidence.

If deletion is asynchronous, expose its state clearly.

Avoid leaving vectors retrievable after the corresponding document is no longer authorized.

## 14. Security monitoring

Security-relevant signals include:

- Repeated failed authentication.
- Invalid connector certificates.
- Unexpected connector identity changes.
- Cross-tenant authorization failures.
- Excessive upload failures.
- Unusual document sizes.
- Worker resource exhaustion.
- Unexpected outbound network connections.
- Administrative privilege changes.
- Repeated access to nonexistent resources.
- Unusual retrieval volume.

Alerts should distinguish operational failures from potential security incidents.

For example, a Qdrant outage is an availability problem; repeated cross-tenant retrieval attempts are a security signal.

## 15. Security testing

Security testing should be part of the normal development and release process.

### 15.1 Authentication and authorization

Test:

- Invalid certificates.
- Expired certificates.
- Revoked certificates.
- Invalid enrollment tokens.
- Unauthorized connector operations.
- Cross-tenant document access.
- Cross-tenant upload session access.
- Cross-tenant retrieval.
- Unauthorized administrative actions.
- Token expiration and replay.

### 15.2 Input and document processing

Test:

- Oversized documents.
- Malformed PDFs.
- Corrupt images.
- Archive expansion attacks.
- Path traversal attempts.
- Invalid MIME types.
- Malformed metadata.
- Excessive page counts.
- Resource exhaustion.
- Parser timeout behavior.

### 15.3 Infrastructure

Test:

- Public exposure of internal services.
- Database privilege boundaries.
- Object storage bucket permissions.
- Qdrant access restrictions.
- Container privilege configuration.
- Secret leakage in logs and images.
- TLS certificate validation.
- Worker outbound network restrictions.

### 15.4 Security release checks

Before release:

- Scan application dependencies.
- Scan container images.
- Run static analysis.
- Run secret detection.
- Run authorization integration tests.
- Validate deployment network exposure.
- Verify backup access controls.
- Review security-sensitive changes.

Security checks should be automated where practical.

## 16. Initial V1 security decisions

| Area | V1 decision |
|---|---|
| Connector identity | Unique connector identity |
| Connector authentication | mTLS |
| Human authentication | Established OIDC-compatible mechanism when needed |
| Tenant authorization | Server-side identity and PostgreSQL records |
| Database permissions | Separate service roles |
| Object storage | Private buckets and restricted credentials |
| Qdrant | Private access and tenant/version filtering |
| Worker execution | Non-root and resource-constrained |
| Network | Private internal services |
| Secrets | External to application images and source |
| Logging | Structured, redacted logs |
| Audit | Security-relevant administrative events |
| Encryption | TLS in transit; storage encryption according to deployment |
| Document processing | Treat all uploaded content as untrusted |

## 17. Open questions

| ID | Question | Priority |
|---|---|---|
| SA-001 | How will connector enrollment be approved? | High |
| SA-002 | Will the platform operate its own certificate authority or integrate with an external one? | High |
| SA-003 | What is the certificate revocation propagation policy? | High |
| SA-004 | Which OIDC provider or identity integration will be supported? | Medium |
| SA-005 | Will PostgreSQL RLS be part of the initial tenant isolation design? | High |
| SA-006 | What worker isolation level is required for production? | High |
| SA-007 | Which secret management mechanism will be supported first? | Medium |
| SA-008 | What are the audit log retention requirements? | Medium |
| SA-009 | What is the required deletion guarantee for raw and derived data? | High |
| SA-010 | What security testing is required before a release? | High |
| SA-011 | How will compromised connector credentials be handled? | High |
| SA-012 | What is the incident response process for a suspected cross-tenant data exposure? | High |

---

## 18. Completion criteria

This document is ready for implementation refinement when:

- Assets and trust boundaries are identified.
- Connector identity and enrollment are defined.
- Certificate lifecycle operations are specified.
- Authentication and authorization are separated.
- Tenant isolation is enforced across PostgreSQL, object storage, and Qdrant.
- Workers are isolated from untrusted documents.
- Internal services use least-privilege credentials.
- Secrets and cryptographic material have defined handling policies.
- Administrative operations are auditable.
- Deletion covers raw and derived data.
- Security tests cover cross-tenant access and malicious documents.
- Incident response responsibilities are documented.