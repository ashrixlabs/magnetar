# Threat Model and Abuse Cases

**Path:** `05-security/threat-model-and-abuse-cases.md`  
**Version:** 0.1  
**Status:** Draft

---

## 1. Purpose

This document identifies realistic attack scenarios against the platform.

It applies threat modeling to the complete system:

- Edge connectors.
- Management plane.
- Ingestion gateway.
- Scheduler and recovery mechanisms.
- Python processing workers.
- PostgreSQL.
- MinIO/S3.
- Qdrant.
- Retrieval API.
- Administrative interfaces.
- Deployment infrastructure.

The objective is to identify how an attacker could compromise confidentiality, integrity, or availability.

Each threat should have:

1. An attack scenario.
2. An affected asset.
3. An attack path.
4. A potential impact.
5. Mitigations.
6. A verification method.

Security controls must be validated through tests. A documented mitigation that has never been tested should not be treated as a proven defense.

## 2. Threat modeling methodology

### 2.1 STRIDE

Use STRIDE to classify threats.

| Category | Meaning | Example |
|---|---|---|
| Spoofing | Pretending to be another identity | Stolen connector credentials |
| Tampering | Unauthorized modification | Changing document metadata |
| Repudiation | Denying an action occurred | Missing administrative audit trail |
| Information disclosure | Unauthorized data exposure | Cross-tenant retrieval |
| Denial of service | Preventing legitimate operation | Resource exhaustion through malicious PDFs |
| Elevation of privilege | Gaining unauthorized permissions | Compromised worker accessing database administration |

STRIDE is a classification tool, not a substitute for understanding the actual attack path.

### 2.2 Risk assessment

Use a simple initial risk model:

\[
Risk = Likelihood \times Impact
\]

Rate both dimensions from 1 to 5.

| Score | Likelihood | Impact |
|---:|---|---|
| 1 | Rare | Negligible |
| 2 | Unlikely | Limited |
| 3 | Plausible | Significant |
| 4 | Likely | Severe |
| 5 | Very likely | Critical |

Risk score:

| Score | Priority |
|---:|---|
| 1–4 | Low |
| 5–9 | Medium |
| 10–16 | High |
| 17–25 | Critical |

These ratings are preliminary engineering estimates. Reassess them as deployment topology, exposure, and threat intelligence change.

## 3. System attack surface

### 3.1 External attack surface

The following components may be reachable from outside the platform:

- Connector enrollment endpoint.
- Connector management API.
- Ingestion upload API.
- Retrieval API.
- Human authentication endpoints.
- Administrative interface, if externally accessible.

Every public endpoint requires authentication policy, authorization, input validation, rate limiting, and resource limits appropriate to its operation.

### 3.2 Internal attack surface

Internal services are also potential attack targets:

- PostgreSQL.
- MinIO/S3.
- Qdrant.
- Worker-to-storage communication.
- Scheduler-to-database communication.
- Management-to-database communication.
- Monitoring endpoints.
- Container runtime and host interfaces.

An attacker who compromises one internal component should not automatically gain access to every other component.

### 3.3 High-risk boundaries

```mermaid id="e7x3sa"
flowchart TB
    A["Malicious or compromised customer environment"]
    B["Public API boundary"]
    C["Ingestion gateway"]
    D["Object storage"]
    E["Python processing worker"]
    F["PostgreSQL"]
    G["Qdrant"]
    H["Retrieval API"]
    I["Other tenants"]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    E --> G
    H --> F
    H --> G
    G --> I
```

The highest-risk paths involve untrusted data entering the system, processing it, and making the results accessible through retrieval.

## 4. Threat register

The following register establishes the initial security priorities.

| ID | Threat | STRIDE | Initial priority |
|---|---|---|---|
| TH-001 | Cross-tenant document access | Information disclosure | Critical |
| TH-002 | Connector identity spoofing | Spoofing | Critical |
| TH-003 | Malicious document exploits parser | Elevation of privilege | Critical |
| TH-004 | Malicious document exhausts worker resources | Denial of service | High |
| TH-005 | Compromised worker accesses other tenants | Information disclosure | Critical |
| TH-006 | Unauthorized object storage access | Information disclosure | Critical |
| TH-007 | Qdrant query bypasses tenant filters | Information disclosure | Critical |
| TH-008 | Stolen service credentials | Spoofing / Elevation | Critical |
| TH-009 | Upload replay creates duplicate or invalid state | Tampering | High |
| TH-010 | Malicious connector floods ingestion | Denial of service | High |
| TH-011 | SSRF through document processing | Elevation / Information disclosure | Critical |
| TH-012 | Administrative privilege abuse | Elevation of privilege | High |
| TH-013 | Certificate lifecycle weakness | Spoofing | Critical |
| TH-014 | Sensitive data leaks through logs | Information disclosure | High |
| TH-015 | Destructive deletion affects another tenant | Tampering | Critical |
| TH-016 | Dependency vulnerability compromises service | Elevation of privilege | High |
| TH-017 | Database privilege escalation | Elevation of privilege | Critical |
| TH-018 | Malicious configuration disables security controls | Tampering | High |
| TH-019 | Backup exposure leaks customer data | Information disclosure | Critical |
| TH-020 | Denial of service through expensive retrieval queries | Denial of service | High |

The priority column is a preliminary assessment. Final risk acceptance requires a deployment-specific review.

## 5. Abuse case: Cross-tenant document access

<badge color="danger">Critical</badge>

### Scenario

An authenticated user belonging to Tenant A attempts to retrieve a document belonging to Tenant B.

### Attack path

1. The attacker obtains a valid identity for Tenant A.
2. The attacker discovers or guesses another document identifier.
3. The attacker submits a retrieval request using that identifier.
4. A vulnerable API queries PostgreSQL without tenant scope.
5. The API returns metadata or vector results belonging to Tenant B.

### Impact

- Customer data exposure.
- Confidentiality breach.
- Regulatory and contractual consequences.
- Loss of customer trust.

### Mitigations

- Derive tenant identity from authenticated context.
- Apply tenant-scoped SQL queries.
- Enforce authorization before object retrieval.
- Apply tenant and processing-version filters to Qdrant.
- Use PostgreSQL RLS as defense in depth where correctly configured.
- Never treat opaque IDs as authorization credentials.

### Security tests

- Request another tenant's document by ID.
- Request another tenant's upload session.
- Request another tenant's document version.
- Search using another tenant's document metadata.
- Attempt access through alternate API endpoints.
- Run concurrent requests using different tenant contexts against pooled database connections.

**Acceptance criterion:** No authenticated identity can retrieve, modify, or infer protected data belonging to another tenant without explicit authorization.

## 6. Abuse case: Connector identity spoofing

<badge color="danger">Critical</badge>

### Scenario

An attacker attempts to impersonate an enrolled connector.

### Attack path

Potential approaches include:

- Stolen private key.
- Stolen enrollment token.
- Weak certificate validation.
- Incorrect mapping between certificate identity and connector record.
- Acceptance of client-supplied connector IDs without verification.

### Impact

- Unauthorized document uploads.
- Configuration manipulation.
- False connector health signals.
- Unauthorized access to management operations.

### Mitigations

- Unique connector certificates.
- Secure private-key storage.
- Short-lived enrollment tokens.
- One-time enrollment-token consumption.
- Certificate-to-connector identity mapping.
- Revocation checks.
- Explicit operation authorization.
- Rate limiting of enrollment attempts.

### Security tests

- Connect with an unknown certificate.
- Connect with an expired certificate.
- Connect with a revoked certificate.
- Submit another connector's identifier.
- Replay a consumed enrollment token.
- Attempt to enroll a connector into an unauthorized tenant.

**Acceptance criterion:** A connector cannot impersonate another connector by changing request fields or presenting an unrelated identity.

## 7. Abuse case: Malicious document exploits a parser

<badge color="danger">Critical</badge>

### Scenario

An attacker uploads a document designed to exploit Docling or one of its underlying parsers.

### Attack path

1. Attacker submits a crafted PDF or image.
2. Ingestion gateway accepts the file.
3. Processing worker downloads it.
4. Parser processes the malicious structure.
5. A vulnerability permits code execution or memory corruption.
6. Attacker attempts to escape the worker's isolation boundary.

### Impact

- Worker compromise.
- Access to processing credentials.
- Access to other documents.
- Lateral movement into platform infrastructure.

### Mitigations

- Keep parser dependencies updated.
- Run workers as non-root.
- Drop unnecessary Linux capabilities.
- Restrict filesystem access.
- Restrict outbound network access.
- Apply CPU, memory, disk, and time limits.
- Avoid privileged containers.
- Use stronger isolation for high-risk parsing workloads.
- Keep worker credentials narrowly scoped.

### Security tests

- Malformed PDF corpus.
- Fuzzed parser inputs.
- Oversized image dimensions.
- Unexpected embedded objects.
- Corrupt compression streams.
- Worker termination and recovery tests.
- Attempts to access protected filesystem locations from the parsing environment.

**Acceptance criterion:** Malformed documents may cause an isolated job failure, but must not expose host files, credentials, or unrelated tenant data.

## 8. Abuse case: Resource exhaustion through document processing

<badge color="warning">High</badge>

### Scenario

An attacker uploads documents that consume excessive CPU, memory, temporary disk, or processing time.

### Attack path

Examples:

- Extremely large PDFs.
- Huge page dimensions.
- Excessive embedded images.
- Pathological document structures.
- Large archive expansion ratios.
- Documents generating enormous numbers of chunks.

### Impact

- Worker OOM termination.
- Host disk exhaustion.
- Queue backlog.
- Increased infrastructure costs.
- Degraded service for other tenants.

### Mitigations

- Maximum input size.
- Page-count limits where supported.
- Processing deadlines.
- Memory limits.
- Temporary disk quotas.
- Maximum chunks per document.
- Per-tenant processing quotas.
- Bounded worker concurrency.
- Queue admission control.

### Security tests

Submit documents that independently stress CPU, memory, disk, and extraction output size.

Verify that resource limits apply to the individual job and that other workers remain functional.

**Acceptance criterion:** One malicious document cannot exhaust the shared host or prevent unrelated tenants from receiving service.

## 9. Abuse case: SSRF through document processing

<badge color="danger">Critical</badge>

### Scenario

A malicious document or processing configuration causes a parser or worker to make an unintended network request.

### Attack path

1. An attacker submits a document containing an external reference or malicious URI.
2. A parser, converter, or helper library attempts to retrieve it.
3. The worker accesses an internal service or cloud metadata endpoint.
4. Sensitive information becomes accessible to the attacker or compromised worker.

### Potential targets

- Cloud instance metadata endpoints.
- Internal administrative APIs.
- PostgreSQL.
- MinIO/S3.
- Qdrant.
- Internal service discovery endpoints.

### Mitigations

- Deny unnecessary outbound network access.
- Block cloud metadata access from workers.
- Use network-level egress restrictions.
- Avoid fetching remote resources during document parsing.
- Disable external entity resolution and remote resource loading where supported.
- Validate and constrain any intentionally supported external URL fetching.

Application-level URL validation alone is insufficient if network-level restrictions are absent.

### Security tests

- Documents referencing internal IP addresses.
- Documents referencing metadata service addresses.
- External resource references.
- Redirect chains.
- DNS rebinding test cases where external fetching is supported.

**Acceptance criterion:** Document processing cannot use arbitrary URLs to reach protected internal infrastructure.

## 10. Abuse case: Compromised worker accesses other tenants

<badge color="danger">Critical</badge>

### Scenario

An attacker gains code execution inside a Python worker and attempts to access data outside the worker's authorized scope.

### Attack path

1. Malicious document exploits a parser.
2. Attacker gains execution in the worker.
3. Attacker inspects environment variables, files, and network access.
4. Attacker attempts to access other documents or storage credentials.
5. Attacker attempts to access management or administrative services.

### Impact

Potentially broad customer data exposure and platform compromise.

### Mitigations

- Separate worker credentials from gateway credentials.
- Restrict workers to read raw documents and write vectors.
- Use short-lived credentials where supported.
- Enforce tenant ownership in job authorization.
- Restrict worker outbound networking.
- Avoid host filesystem mounts.
- Do not give workers certificate authority or administrative credentials.
- Isolate temporary files between jobs.
- Audit sensitive storage operations.

### Security tests

Simulate a compromised worker using its actual runtime credentials.

Verify that it cannot:

- Modify tenant or connector records.
- Issue or revoke certificates.
- Read unrelated documents.
- Access administrative APIs.
- Modify arbitrary object storage paths.
- Access host-sensitive paths.

**Acceptance criterion:** Worker compromise has a bounded blast radius.

## 11. Abuse case: Object storage access bypass

<badge color="danger">Critical</badge>

### Scenario

An attacker attempts to retrieve raw documents by manipulating object keys, storage paths, or API requests.

### Attack path

1. Attacker obtains or guesses an object identifier.
2. Attacker requests the object through a vulnerable API or direct storage endpoint.
3. Storage permissions or application authorization are insufficient.
4. Another tenant's document becomes accessible.

### Mitigations

- Private buckets.
- No anonymous object access.
- Service-specific credentials.
- Server-side ownership validation.
- Tenant-aware storage metadata.
- Short-lived signed URLs only when needed.
- No client-controlled bucket or object path selection.
- Storage audit logs.

### Security tests

- Direct unauthenticated object access.
- Cross-tenant object access.
- Object-key traversal attempts.
- Access after document deletion.
- Access after connector revocation.

**Acceptance criterion:** Object keys do not act as access tokens.

## 12. Abuse case: Qdrant tenant-filter bypass

<badge color="danger">Critical</badge>

### Scenario

A retrieval query omits tenant or processing-version filters.

### Attack path

1. User authenticates as Tenant A.
2. Retrieval API constructs a Qdrant query.
3. Query omits or incorrectly constructs a tenant filter.
4. Qdrant returns vectors from Tenant B.
5. Metadata hydration or API response exposes protected content.

### Mitigations

- Centralize construction of authorization filters.
- Resolve authorized processing versions through PostgreSQL.
- Validate returned point ownership before response construction.
- Do not expose Qdrant directly to clients.
- Test missing, malformed, and conflicting filters.
- Use separate service credentials.

### Security tests

- Deliberately omit tenant filters in a test implementation.
- Supply conflicting tenant identifiers.
- Search across multiple tenants.
- Test stale vectors from unpublished processing versions.
- Verify returned document metadata belongs to the authenticated tenant.

**Acceptance criterion:** No retrieval result is returned without validating its ownership and eligibility.

## 13. Abuse case: Stolen service credentials

<badge color="danger">Critical</badge>

### Scenario

An attacker obtains credentials from a compromised container, deployment configuration, or log file.

### Attack path

1. Attacker compromises a service.
2. Attacker extracts environment variables, mounted secret files, or configuration.
3. Attacker reuses credentials against internal services.
4. Attacker attempts lateral movement.

### Impact

- Unauthorized database access.
- Object storage exposure.
- Vector modification.
- Cross-service compromise.

### Mitigations

- Least-privilege credentials.
- Separate roles per service.
- Restricted secret file permissions.
- Credential rotation.
- Secret redaction.
- Short-lived credentials where practical.
- Network segmentation.
- Audit logging.
- No shared superuser credentials.

### Security tests

- Inspect container images for embedded secrets.
- Search logs for credentials.
- Verify database role permissions.
- Attempt unauthorized object storage operations using worker credentials.
- Rotate credentials and verify old credentials stop working.

**Acceptance criterion:** Compromise of one service does not grant unrestricted access to every platform dependency.

## 14. Abuse case: Upload replay and duplicate operations

<badge color="warning">High</badge>

### Scenario

An attacker replays upload requests or manipulates upload state.

### Attack path

- Repeated commit requests.
- Reuse of expired upload sessions.
- Reuse of another connector's session identifier.
- Submission of altered checksums.
- Concurrent requests attempting to commit the same session.

### Impact

- Duplicate document versions.
- Incorrect metadata.
- Unexpected processing jobs.
- Storage waste.
- Potential document substitution.

### Mitigations

- Idempotency keys.
- Connector/session ownership validation.
- Explicit upload state machine.
- Atomic PostgreSQL commit transaction.
- Checksum verification.
- Session expiration.
- Conditional state transitions.
- Audit logging.

### Security tests

- Replay a successful commit.
- Commit the same session concurrently.
- Attempt commit with a different connector identity.
- Alter the checksum.
- Reuse an expired session.

**Acceptance criterion:** Repeated requests cannot bypass upload ownership or create inconsistent document state.

## 15. Abuse case: Retrieval denial of service

<badge color="warning">High</badge>

### Scenario

An attacker sends expensive retrieval queries to consume API, database, or Qdrant resources.

### Attack path

Examples:

- Very large result limits.
- High query concurrency.
- Broad metadata filters.
- Repeated expensive similarity searches.
- Oversized query payloads.

### Impact

- Increased latency.
- Database connection exhaustion.
- Qdrant resource exhaustion.
- Service unavailability.

### Mitigations

- Maximum result limits.
- Query timeouts.
- Request size limits.
- Per-identity rate limits.
- Bounded database pools.
- Concurrency limits.
- Query validation.
- Monitoring and abuse detection.

### Security tests

Generate concurrent expensive queries and verify that:

- Limits are enforced.
- Service memory remains bounded.
- Database pools remain protected.
- Normal queries retain acceptable latency.

**Acceptance criterion:** Retrieval workload is bounded and cannot consume unlimited shared resources.

## 16. Abuse case: Administrative privilege abuse

<badge color="warning">High</badge>

### Scenario

An administrator or compromised administrative account performs unauthorized or destructive operations.

### Attack path

- Stolen administrator credentials.
- Excessive role permissions.
- Shared administrator accounts.
- Missing audit trails.
- Unprotected administrative endpoints.

### Impact

- Tenant suspension.
- Document deletion.
- Connector credential revocation.
- Unauthorized configuration changes.
- Broad service disruption.

### Mitigations

- Role-based access control.
- MFA.
- Individual administrator identities.
- Explicit authorization for destructive actions.
- Audit logs.
- Restricted administrative network access.
- Separation of operational and security responsibilities where practical.

### Security tests

- Attempt destructive operations with ordinary user permissions.
- Attempt cross-tenant administration.
- Verify all privileged operations create audit records.
- Test administrator session expiration.
- Test compromised-account revocation.

**Acceptance criterion:** Administrative actions are attributable, authorized, and auditable.

## 17. Abuse case: Backup exposure

<badge color="danger">Critical</badge>

### Scenario

An attacker gains access to PostgreSQL backups, object storage backups, or Qdrant snapshots.

### Attack path

- Public backup bucket.
- Excessive backup operator permissions.
- Unencrypted backup archives.
- Credentials embedded in backup scripts.
- Backup files retained indefinitely.

### Impact

Potential exposure of a large portion of customer data, even if live services remain secure.

### Mitigations

- Encrypt backups.
- Restrict backup access.
- Use separate backup credentials.
- Keep backups outside the primary failure domain.
- Define retention and deletion policies.
- Audit backup access.
- Test restoration independently.

### Security tests

- Verify anonymous backup access is denied.
- Verify backup credentials cannot access unrelated infrastructure.
- Test encryption and recovery procedures.
- Check backup expiration and retention behavior.

**Acceptance criterion:** Backup compromise is not equivalent to unrestricted access to the production environment.

## 18. Abuse case: Supply-chain compromise

<badge color="warning">High</badge>

### Scenario

A malicious or compromised dependency introduces code execution or credential theft.

### Attack path

1. Application includes a vulnerable or malicious dependency.
2. Dependency is updated or installed.
3. Malicious code executes in a service or worker.
4. Credentials or customer data are accessed.

### Mitigations

- Pin dependency versions.
- Review dependency changes.
- Scan known vulnerabilities.
- Generate software bills of materials (SBOMs).
- Verify build provenance where practical.
- Use trusted package sources.
- Restrict build pipeline credentials.
- Sign and verify release artifacts where practical.

### Security tests

- Dependency vulnerability scanning.
- Container image scanning.
- Secret scanning.
- Build pipeline permission review.
- Reproducibility checks where supported.

**Acceptance criterion:** Dependencies and release artifacts have a traceable and controlled supply chain.

## 19. Attack trees

### 19.1 Access another tenant's document

```mermaid id="u3p8bf"
flowchart TD
    A["Obtain another tenant's document"]
    A --> B["Exploit retrieval authorization"]
    A --> C["Exploit object storage access"]
    A --> D["Exploit worker credentials"]
    A --> E["Exploit administrative access"]

    B --> B1["Missing tenant SQL filter"]
    B --> B2["Missing Qdrant filter"]
    C --> C1["Public bucket"]
    C --> C2["Exposed storage credentials"]
    D --> D1["Overprivileged worker"]
    E --> E1["Stolen administrator identity"]
```

### 19.2 Compromise document processing

```mermaid id="b7f2pl"
flowchart TD
    A["Compromise processing environment"]
    A --> B["Exploit parser"]
    A --> C["Exhaust worker resources"]
    A --> D["Exploit dependency"]

    B --> B1["Malformed PDF"]
    B --> B2["Malicious embedded content"]
    C --> C1["Memory exhaustion"]
    C --> C2["CPU exhaustion"]
    C --> C3["Temporary disk exhaustion"]
    D --> D1["Vulnerable library"]
    D --> D2["Compromised package"]
```

These trees are starting points for further attack-path analysis, not exhaustive representations.

## 20. Security test matrix

| Test ID | Target | Test | Expected result |
|---|---|---|---|
| ST-001 | Retrieval API | Cross-tenant document ID | Access denied |
| ST-002 | PostgreSQL | Pooled connection tenant-context isolation | No tenant context leakage |
| ST-003 | Connector | Invalid certificate | Authentication rejected |
| ST-004 | Connector | Replayed enrollment token | Rejected |
| ST-005 | Worker | Malformed PDF | Isolated job failure |
| ST-006 | Worker | Excessive memory use | Resource limit enforced |
| ST-007 | Worker | Internal network access attempt | Blocked |
| ST-008 | Object storage | Direct anonymous object access | Rejected |
| ST-009 | Qdrant | Missing tenant filter | No unauthorized result |
| ST-010 | Gateway | Concurrent upload commit | Consistent state |
| ST-011 | Gateway | Replayed upload commit | Idempotent outcome |
| ST-012 | Secrets | Inspect image and logs | No secret exposure |
| ST-013 | Database | Worker credential privilege test | Restricted operations |
| ST-014 | Admin API | Unauthorized deletion | Rejected and audited |
| ST-015 | Backup | Unauthorized backup access | Rejected |
| ST-016 | Retrieval | Expensive concurrent queries | Bounded resource use |
| ST-017 | Supply chain | Dependency and image scan | Findings reviewed |
| ST-018 | Deletion | Cross-tenant deletion attempt | Rejected |

## 21. Security validation strategy

Security validation should happen at multiple levels.

### Unit tests

Validate:

- Authorization helpers.
- Tenant-context derivation.
- Certificate identity mapping.
- Upload state transitions.
- Input validation.
- Permission checks.

### Integration tests

Validate:

- PostgreSQL tenant isolation.
- Object storage authorization.
- Qdrant filter construction.
- Connector certificate validation.
- Worker credential restrictions.
- Administrative audit events.

### System tests

Validate:

- Complete malicious-document processing.
- Worker compromise containment.
- Cross-tenant retrieval attempts.
- Network isolation.
- Backup security.
- Certificate revocation.
- Resource exhaustion behavior.

### Release security checks

Every release should include automated dependency and image scans, secret detection, and critical authorization tests.

High-risk findings must be fixed or explicitly accepted by an authorized owner before release.

## 22. Initial risk treatment

The following threats should block a production release if their corresponding controls are absent:

1. Cross-tenant data access.
2. Unauthorized connector impersonation.
3. Unrestricted worker execution.
4. Publicly accessible raw documents.
5. Unrestricted internal storage access.
6. Missing authorization on destructive administrative operations.
7. Exposed secrets or private keys.
8. Unbounded document-processing resource consumption.

Other findings should be prioritized according to likelihood, impact, exposure, and compensating controls.

## 23. Open questions

| ID | Question | Priority |
|---|---|---|
| TM-001 | What tenant isolation tests must run on every release? | Critical |
| TM-002 | What isolation mechanism will be used for document parsing? | Critical |
| TM-003 | Will workers have restricted network egress at the host or container level? | Critical |
| TM-004 | What is the connector credential compromise procedure? | High |
| TM-005 | What is the backup encryption and access policy? | High |
| TM-006 | Which security findings block a release? | High |
| TM-007 | What administrative actions require additional approval? | Medium |
| TM-008 | What is the process for tracking and remediating dependency vulnerabilities? | High |
| TM-009 | How frequently will penetration tests be performed? | Medium |
| TM-010 | Who owns security incident response? | High |

---

## 24. Completion criteria

This document is ready for implementation refinement when:

- External and internal attack surfaces are documented.
- Threats are classified and prioritized.
- Each critical threat has concrete mitigations.
- Cross-tenant access paths are tested.
- Connector impersonation scenarios are tested.
- Malicious document processing is tested.
- Worker compromise containment is validated.
- SSRF and outbound network restrictions are tested.
- Backup security is validated.
- Security test cases are integrated into the release process.
- Critical unresolved risks have explicit owners.