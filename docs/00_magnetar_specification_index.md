# Magnetar — Architecture & Implementation Specification

**Status:** v0.1 baseline — decisions consolidated 2026-11-26  
**Implementation language:** Go  
**Primary deployment model:** Centrally managed server with outbound-only edge agents  
**Document purpose:** Define Magnetar's responsibility boundary, architecture, data model, protocols, reliability guarantees, security controls, implementation sequence, and acceptance criteria.

---

## Specification Components

1. **[01 — Overview and Scope](01-overview-and-scope.md)**  
   Executive summary, core design principles, responsibility boundaries, component ownership boundaries, supported environment, explicitly deferred work, and final architectural position.
2. **[02 — System Architecture and Data Model](02-architecture-and-data-model.md)**  
   High-level topology diagram, logical components, identity separation (`source`, `(source_id, rel_path)` file identity, observation generation ordering, `content_objects`, `ingested_versions`, `upload_sessions`), and content-addressing rules.
3. **[03 — Edge Agent Specification](03-edge-agent.md)**  
   Scan-first discovery (`fsnotify` added after scan correctness is proven), symlink rejection, non-UTF-8 filename warnings, candidate stability checks, repository layout, bounded queues, two-table state model, and SQLite schema (`files`, `uploads`).
4. **[04 — Central Server and Storage](04-central-server-and-storage.md)**  
   Central services, server-side staging files and `fsync` ordering, PostgreSQL-backed `durable_offset` with staging-loss restart from 0, per-session serialized chunk handling, `RECEIVING -> STAGED -> COMMITTED` session lifecycle, PostgreSQL advisory-lock single promotion loop, object immutability checks, PostgreSQL schema (`ingested_versions` with observation generation), and M4/M6 lifecycle/outbox notes.
5. **[05 — Wire Protocol and Transfer Semantics](05-protocol-and-transfer.md)**  
   Outbound-only communication and polling vs. stream notes, unary ingestion RPCs (`OpenOrResumeUpload`, `UploadChunk`, `FinalizeUpload`), natural idempotency key `(source_id, rel_path, content_sha256, size_bytes)`, serialized per-session chunk offset rules, Protobuf contract, and initial transfer tuning candidates.
6. **[06 — Security Model](06-security.md)**  
   Operator-issued credentials via server CLI for v0.1 (pre-enrollment token exchange moved to M5), per-operation and commit-time authentication and authorization, suspension vs. revocation session handling, transport/storage controls, and threat test matrix.
7. **[07 — Reliability, Failure Modes, and Observability](07-reliability-and-observability.md)**  
   Backpressure and limits, agent and server metrics, structured logging/tracing, failure-handling and recovery matrix, and failure-injection test plan.
8. **[08 — Implementation Roadmap, Resolved Decisions, and Definition of Done](08-roadmap-and-decisions.md)**  
   Milestones 1–6 with updated scope and acceptance criteria, all resolved v0.1 architectural decisions (including the 5 finalized consistency/promotion/auth decisions), and the v0.1 Definition of Done.
