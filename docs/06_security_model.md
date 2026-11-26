# 06 — Security Model

Security controls are part of the architecture, not a later hardening task.

---

## 1. Agent Credentials and Provisioning

### 1.1 v0.1 operator-issued credentials

For v0.1:
- Provision per-agent credentials via the **server CLI** (operator-issued credentials).
- Store a cryptographic verifier/hash on the server—never plaintext secrets.
- Protect local credential material with restrictive filesystem permissions on the agent host.
- Never log secrets or pass them via CLI flags where they could leak in process lists/logs.
- Support credential revocation/replacement.

### 1.2 Pre-enrollment token exchange (moved to M5)

The pre-enrollment token exchange flow (single-use pre-enrollment token + agent-generated permanent credential) is **moved to M5** alongside broader multi-agent enrollment and control-plane work.

---

## 2. Authentication and Authorization

Every RPC must be associated with an authenticated agent identity derived from the credential/transport session—**never trust a client-supplied `agent_id` as proof of identity**.

On every operation **and inside the final commit transaction**, the server must verify:
- Agent exists.
- Agent status is `ACTIVE`.
- Source belongs to the authenticated agent.
- Source is enabled.
- Upload session belongs to the authenticated agent.
- Session state permits the requested operation.
- Quotas and limits are not exceeded.

---

## 3. Suspension and Revocation

Every RPC re-checks agent active status and source/session authorization, and the final PostgreSQL commit transaction also re-checks agent/source status so suspension or revocation cannot race silently into a committed ledger entry.

- **Revocation propagation bound:** Under outbound polling for heartbeat and configuration (replacing the persistent bidirectional management stream), the revocation propagation bound equals the poll interval (plus immediate rejection on any subsequent RPC).
- **Already-staged / in-flight sessions on `SUSPENDED`:** Block new uploads, finalizations, and commits while suspended, but preserve staged session data/state on disk and in PostgreSQL so it can recover or expire cleanly if unsuspended or expired.
- **Already-staged / in-flight sessions on `REVOKED`:** Reject subsequent RPCs and prevent ledger commitment immediately; clean up or expire uncommitted staging sessions rather than allowing revoked credentials to commit data.
- **Auditability:** Record administrative status changes for audit.

---

## 4. Transport and Storage Controls

- **Transport encryption:** TLS for all agent-server communication.
- **Credential isolation:** Server-side object-storage credentials only; agents never receive S3 credentials.
- **Encryption at rest:** Configured on staging disks, PostgreSQL, and object storage according to deployment requirements.
- **Resource & payload bounds:** Strict file size, chunk size, gRPC message size, and deadline limits.
- **Path & filename safety:** All symlinks rejected on the agent; non-UTF-8 filenames skipped with a health warning; descriptor-relative `openat2()` traversal; object keys derived from validated content identity with immutability enforcement, never from untrusted client path strings.
- **File permissions:** Restrictive permissions for agent SQLite DB (`files`, `uploads`), local credentials, and server secrets.

---

## 5. Threats to Test

- Agent credential theft or misuse.
- Cross-agent source or upload-session access.
- Maliciously large metadata or chunk payloads.
- Path traversal (`..`) and symlink escape/symlinks on the agent.
- Non-UTF-8 filename edge cases.
- Resource exhaustion through file count or upload concurrency.
- Operations or finalization/commits attempted after agent suspension or revocation (including explicit `SUSPENDED` vs. `REVOKED` session handling).
- Object overwrite or SHA-256 mismatch at finalization/promotion.
