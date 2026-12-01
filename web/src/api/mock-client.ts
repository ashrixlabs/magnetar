import {
  type AdminApiClient,
  type AgentsQueryParams,
  ApiError,
  type SessionsQueryParams,
  type TimeseriesQueryParams,
  type VersionsQueryParams,
} from './client'
import {
  type AgentDetailResponse,
  AgentDetailResponseSchema,
  type AgentListItem,
  AgentsListResponseSchema,
  type AgentsListResponse,
  type SessionDetailResponse,
  SessionDetailResponseSchema,
  type SessionListItem,
  SessionsListResponseSchema,
  type SessionsListResponse,
  type StatsSummaryResponse,
  StatsSummaryResponseSchema,
  type TimeRange,
  type TimeseriesResponse,
  TimeseriesResponseSchema,
  type VersionDetailResponse,
  VersionDetailResponseSchema,
  type VersionListItem,
  VersionsListResponseSchema,
  type VersionsListResponse,
} from './schemas'

const MB = 1024 * 1024
const GB = 1024 * MB
const KB = 1024

function agoMs(ms: number): string {
  return new Date(Date.now() - ms).toISOString()
}

function todayAt(hours: number, minutes: number): string {
  const d = new Date()
  d.setHours(hours, minutes, 0, 0)
  return d.toISOString()
}

function daysAgoAt(days: number, hours: number, minutes: number): string {
  const d = new Date(Date.now() - days * 86_400_000)
  d.setHours(hours, minutes, 0, 0)
  return d.toISOString()
}

interface MockAgentRecord extends AgentListItem {
  credential_id: string
  credential_created_at: string
  sources: Array<{ path: string; health: 'healthy' | 'degraded' | 'offline' }>
  recent_sessions: Array<{
    id: string
    path: string
    state: 'RECEIVING' | 'STAGED' | 'COMMITTED' | 'REJECTED' | 'EXPIRED'
    size_bytes: number
    updated_at: string
  }>
}

function buildAgents(): MockAgentRecord[] {
  return [
    {
      id: 'office-01',
      name: 'office-01',
      status: 'online',
      last_seen: agoMs(8_000),
      sources_count: 2,
      queued: 14,
      active: 3,
      last_scan_at: agoMs(120_000),
      last_scan_completeness: 'complete',
      credential_id: 'cred_7f3a91c8d4e2108a',
      credential_created_at: '2026-11-19',
      sources: [
        { path: '/data/finance', health: 'healthy' },
        { path: '/data/hr', health: 'healthy' },
      ],
      recent_sessions: [
        {
          id: 'a1f39c44e2b8',
          path: 'docs/a.pdf',
          state: 'RECEIVING',
          size_bytes: 42 * MB,
          updated_at: agoMs(60_000),
        },
        {
          id: 'c92b7e1184fa',
          path: 'img/b.png',
          state: 'STAGED',
          size_bytes: 3 * MB,
          updated_at: agoMs(720_000),
        },
        {
          id: '3d28f09a12cc',
          path: 'docs/c.pdf',
          state: 'STAGED',
          size_bytes: 11 * MB,
          updated_at: agoMs(40_000),
        },
      ],
    },
    {
      id: 'branch-02',
      name: 'branch-02',
      status: 'offline',
      last_seen: agoMs(3 * 3_600_000),
      sources_count: 1,
      queued: 380,
      active: 0,
      last_scan_at: agoMs(4 * 3_600_000),
      last_scan_completeness: 'incomplete',
      credential_id: 'cred_3b90e4a1c7f529d1',
      credential_created_at: '2026-10-28',
      sources: [{ path: '/mnt/scans', health: 'offline' }],
      recent_sessions: [
        {
          id: 'e5a0d82214b9',
          path: 'scans/p-0042.tif',
          state: 'RECEIVING',
          size_bytes: 640 * MB,
          updated_at: agoMs(14 * 60_000),
        },
      ],
    },
    {
      id: 'lab-03',
      name: 'lab-03',
      status: 'online',
      last_seen: agoMs(21_000),
      sources_count: 1,
      queued: 0,
      active: 0,
      last_scan_at: agoMs(360_000),
      last_scan_completeness: 'complete',
      credential_id: 'cred_9c12ab48f03d71e4',
      credential_created_at: '2026-11-04',
      sources: [{ path: '/srv/datasets', health: 'healthy' }],
      recent_sessions: [
        {
          id: '0b41c73059e2',
          path: 'data/q3.xlsx',
          state: 'COMMITTED',
          size_bytes: 18 * MB,
          updated_at: agoMs(120_000),
        },
      ],
    },
    {
      id: 'depot-04',
      name: 'depot-04',
      status: 'suspended',
      last_seen: agoMs(2 * 86_400_000),
      sources_count: 1,
      queued: null,
      active: null,
      last_scan_at: null,
      last_scan_completeness: 'none',
      credential_id: 'cred_5e2109fd88a34b6c',
      credential_created_at: '2026-09-12',
      sources: [{ path: '/var/archive', health: 'offline' }],
      recent_sessions: [],
    },
    {
      id: 'site-05',
      name: 'site-05',
      status: 'online',
      last_seen: agoMs(4_000),
      sources_count: 3,
      queued: 52,
      active: 2,
      last_scan_at: agoMs(60_000),
      last_scan_completeness: 'complete',
      credential_id: 'cred_1a88cd74e290b3f2',
      credential_created_at: '2026-11-15',
      sources: [
        { path: '/data/hr', health: 'healthy' },
        { path: '/data/legal', health: 'healthy' },
        { path: '/data/media', health: 'degraded' },
      ],
      recent_sessions: [
        {
          id: '77de44109ba3',
          path: 'hr/report.docx',
          state: 'REJECTED',
          size_bytes: 8 * MB,
          updated_at: agoMs(300_000),
        },
        {
          id: '91c7b8810e2d',
          path: 'hr/policy.pdf',
          state: 'EXPIRED',
          size_bytes: 2 * MB,
          updated_at: agoMs(2 * 86_400_000),
        },
      ],
    },
    {
      id: 'edge-06',
      name: 'edge-06',
      status: 'online',
      last_seen: agoMs(11_000),
      sources_count: 2,
      queued: 8,
      active: 1,
      last_scan_at: agoMs(240_000),
      last_scan_completeness: 'complete',
      credential_id: 'cred_4d55ef19a0c87e22',
      credential_created_at: '2026-11-20',
      sources: [
        { path: '/opt/ingest/incoming', health: 'healthy' },
        { path: '/opt/ingest/exports', health: 'healthy' },
      ],
      recent_sessions: [
        {
          id: '64ab9910e3f1',
          path: 'exports/ledger-nov.csv',
          state: 'COMMITTED',
          size_bytes: 14 * MB,
          updated_at: agoMs(900_000),
        },
      ],
    },
  ]
}

interface MockSessionRecord extends SessionListItem {
  detail: SessionDetailResponse
}

function buildSessions(): MockSessionRecord[] {
  return [
    {
      id: 'a1f39c44e2b8',
      agent_id: 'office-01',
      agent_name: 'office-01',
      path: 'docs/a.pdf',
      size_bytes: 42 * MB,
      progress_percent: 61,
      state: 'RECEIVING',
      stuck: false,
      idle: false,
      age_seconds: 60,
      created_at: agoMs(60_000),
      detail: {
        id: 'a1f39c44e2b8',
        agent_id: 'office-01',
        agent_name: 'office-01',
        path: 'docs/a.pdf',
        size_bytes: 42 * MB,
        state: 'RECEIVING',
        expected_sha256:
          '9f3a84b7d21c08f45e1a9d3b7c210e58a4d2c7f1983e104ab729c0e44f81d3c1',
        attempts: 1,
        last_error: null,
        next_retry_at: null,
        timeline: [
          {
            id: 't1',
            timestamp: todayAt(10, 41),
            message: 'Opened',
            status: 'info',
          },
          {
            id: 't2',
            timestamp: todayAt(10, 42),
            message: 'Receiving chunks (11 of 18)',
            status: 'info',
          },
        ],
      },
    },
    {
      id: 'c92b7e1184fa',
      agent_id: 'office-01',
      agent_name: 'office-01',
      path: 'img/b.png',
      size_bytes: 3 * MB,
      progress_percent: 100,
      state: 'STAGED',
      stuck: true,
      idle: false,
      age_seconds: 720,
      created_at: agoMs(720_000),
      detail: {
        id: 'c92b7e1184fa',
        agent_id: 'office-01',
        agent_name: 'office-01',
        path: 'img/b.png',
        size_bytes: 3 * MB,
        state: 'STAGED',
        expected_sha256:
          '9f3a11e2b80944c1d7e2310a5f8c9012b4e7d21a88c0f1249a38e501c7d294c1',
        attempts: 3,
        last_error: 'object store unreachable (timeout)',
        next_retry_at: todayAt(10, 41),
        timeline: [
          {
            id: 't1',
            timestamp: todayAt(10, 12),
            message: 'Opened',
            status: 'info',
          },
          {
            id: 't2',
            timestamp: todayAt(10, 12),
            message: 'All chunks received (1 of 1)',
            status: 'info',
          },
          {
            id: 't3',
            timestamp: todayAt(10, 13),
            message: 'Verified: digest matches, STAGED',
            status: 'success',
          },
          {
            id: 't4',
            timestamp: todayAt(10, 25),
            message:
              'Promotion attempt 3: object store unreachable (timeout)',
            status: 'failed',
          },
        ],
      },
    },
    {
      id: '77de44109ba3',
      agent_id: 'site-05',
      agent_name: 'site-05',
      path: 'hr/report.docx',
      size_bytes: 8 * MB,
      progress_percent: null,
      state: 'REJECTED',
      stuck: false,
      idle: false,
      age_seconds: 300,
      created_at: agoMs(300_000),
      detail: {
        id: '77de44109ba3',
        agent_id: 'site-05',
        agent_name: 'site-05',
        path: 'hr/report.docx',
        size_bytes: 8 * MB,
        state: 'REJECTED',
        expected_sha256:
          '4d19be82a017c9e23f41a8b2c0d3917e54f209ab8c12d3e4f5a60718293a4b5f',
        attempts: 1,
        last_error: 'sha256 mismatch: expected 4d19...5f, got 88a2...10',
        next_retry_at: null,
        timeline: [
          {
            id: 't1',
            timestamp: todayAt(10, 39),
            message: 'Opened',
            status: 'info',
          },
          {
            id: 't2',
            timestamp: todayAt(10, 40),
            message: 'All chunks received (4 of 4)',
            status: 'info',
          },
          {
            id: 't3',
            timestamp: todayAt(10, 41),
            message:
              'Verification failed: SHA-256 mismatch, session REJECTED',
            status: 'failed',
          },
        ],
      },
    },
    {
      id: '0b41c73059e2',
      agent_id: 'lab-03',
      agent_name: 'lab-03',
      path: 'data/q3.xlsx',
      size_bytes: 18 * MB,
      progress_percent: 100,
      state: 'COMMITTED',
      stuck: false,
      idle: false,
      age_seconds: 120,
      created_at: agoMs(120_000),
      detail: {
        id: '0b41c73059e2',
        agent_id: 'lab-03',
        agent_name: 'lab-03',
        path: 'data/q3.xlsx',
        size_bytes: 18 * MB,
        state: 'COMMITTED',
        expected_sha256:
          '41be83c902a4f5e6d71234567890abcdef1234567890abcdef1234567890ab07',
        attempts: 1,
        last_error: null,
        next_retry_at: null,
        timeline: [
          {
            id: 't1',
            timestamp: todayAt(10, 34),
            message: 'Opened',
            status: 'info',
          },
          {
            id: 't2',
            timestamp: todayAt(10, 35),
            message: 'All chunks received (9 of 9)',
            status: 'info',
          },
          {
            id: 't3',
            timestamp: todayAt(10, 35),
            message: 'Verified: digest matches, STAGED',
            status: 'success',
          },
          {
            id: 't4',
            timestamp: todayAt(10, 36),
            message: 'Promoted to object store, COMMITTED',
            status: 'success',
          },
        ],
      },
    },
    {
      id: 'e5a0d82214b9',
      agent_id: 'branch-02',
      agent_name: 'branch-02',
      path: 'scans/p-0042.tif',
      size_bytes: 640 * MB,
      progress_percent: 23,
      state: 'RECEIVING',
      stuck: false,
      idle: true,
      age_seconds: 840,
      created_at: agoMs(840_000),
      detail: {
        id: 'e5a0d82214b9',
        agent_id: 'branch-02',
        agent_name: 'branch-02',
        path: 'scans/p-0042.tif',
        size_bytes: 640 * MB,
        state: 'RECEIVING',
        expected_sha256:
          '71cb94a1f02e883c49d1a02f7712b384e019c4d218a9023f77e1a84c902d11a8',
        attempts: 0,
        last_error: null,
        next_retry_at: null,
        timeline: [
          {
            id: 't1',
            timestamp: todayAt(10, 20),
            message: 'Opened',
            status: 'info',
          },
          {
            id: 't2',
            timestamp: todayAt(10, 24),
            message: 'Receiving chunks (37 of 160) — stream idle',
            status: 'info',
          },
        ],
      },
    },
    {
      id: '91c7b8810e2d',
      agent_id: 'site-05',
      agent_name: 'site-05',
      path: 'hr/policy.pdf',
      size_bytes: 2 * MB,
      progress_percent: null,
      state: 'EXPIRED',
      stuck: false,
      idle: false,
      age_seconds: 2 * 86_400,
      created_at: agoMs(2 * 86_400_000),
      detail: {
        id: '91c7b8810e2d',
        agent_id: 'site-05',
        agent_name: 'site-05',
        path: 'hr/policy.pdf',
        size_bytes: 2 * MB,
        state: 'EXPIRED',
        expected_sha256:
          'c209f11a84e3b09c127745e90ab1287f3309ac4512e87091bc234d567890ef44',
        attempts: 0,
        last_error: 'session TTL exceeded before finalize',
        next_retry_at: null,
        timeline: [
          {
            id: 't1',
            timestamp: daysAgoAt(2, 9, 10),
            message: 'Opened',
            status: 'info',
          },
          {
            id: 't2',
            timestamp: daysAgoAt(2, 10, 10),
            message: 'Session TTL exceeded, marked EXPIRED',
            status: 'failed',
          },
        ],
      },
    },
    {
      id: '3d28f09a12cc',
      agent_id: 'office-01',
      agent_name: 'office-01',
      path: 'docs/c.pdf',
      size_bytes: 11 * MB,
      progress_percent: 100,
      state: 'STAGED',
      stuck: false,
      idle: false,
      age_seconds: 40,
      created_at: agoMs(40_000),
      detail: {
        id: '3d28f09a12cc',
        agent_id: 'office-01',
        agent_name: 'office-01',
        path: 'docs/c.pdf',
        size_bytes: 11 * MB,
        state: 'STAGED',
        expected_sha256:
          '2e5877b290c14f839a2b10c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b1c2d3f3',
        attempts: 1,
        last_error: null,
        next_retry_at: null,
        timeline: [
          {
            id: 't1',
            timestamp: todayAt(10, 41),
            message: 'Opened',
            status: 'info',
          },
          {
            id: 't2',
            timestamp: todayAt(10, 41),
            message: 'All chunks received (6 of 6)',
            status: 'info',
          },
          {
            id: 't3',
            timestamp: todayAt(10, 42),
            message: 'Verified: digest matches, STAGED',
            status: 'success',
          },
        ],
      },
    },
    {
      id: '8f12d44091ae',
      agent_id: 'edge-06',
      agent_name: 'edge-06',
      path: 'exports/ledger-nov.csv',
      size_bytes: 14 * MB,
      progress_percent: 100,
      state: 'STAGED',
      stuck: true,
      idle: false,
      age_seconds: 900,
      created_at: agoMs(900_000),
      detail: {
        id: '8f12d44091ae',
        agent_id: 'edge-06',
        agent_name: 'edge-06',
        path: 'exports/ledger-nov.csv',
        size_bytes: 14 * MB,
        state: 'STAGED',
        expected_sha256:
          '6b29ef4401a28c9910e2d4f5a67b89c0d1e2f3a4b5c6d7e8f9a0b1c2d3e4f512',
        attempts: 2,
        last_error: 'staging promotion lock contention',
        next_retry_at: todayAt(10, 45),
        timeline: [
          {
            id: 't1',
            timestamp: todayAt(10, 10),
            message: 'Opened',
            status: 'info',
          },
          {
            id: 't2',
            timestamp: todayAt(10, 11),
            message: 'Verified: digest matches, STAGED',
            status: 'success',
          },
          {
            id: 't3',
            timestamp: todayAt(10, 26),
            message: 'Promotion attempt 2: staging promotion lock contention',
            status: 'failed',
          },
        ],
      },
    },
  ]
}

interface MockVersionRecord extends VersionListItem {
  detail: VersionDetailResponse
}

function buildVersions(): MockVersionRecord[] {
  const shaA =
    '9f3a84b7d21c08f45e1a9d3b7c210e58a4d2c7f1983e104ab729c0e44f81d3c1'
  return [
    {
      id: 'ver_docs_a_v3',
      path: 'docs/a.pdf',
      source: 'finance',
      size_bytes: 42 * MB,
      sha256: shaA,
      agent_id: 'office-01',
      agent_name: 'office-01',
      committed_at: todayAt(10, 42),
      detail: {
        id: 'ver_docs_a_v3',
        path: 'docs/a.pdf',
        source: 'finance',
        sha256: shaA,
        object_key: `objects/sha256/9f/3a/${shaA}`,
        history: [
          {
            version: 3,
            size_bytes: 42 * MB,
            sha256: shaA,
            committed_at: todayAt(10, 42),
          },
          {
            version: 2,
            size_bytes: 40 * MB,
            sha256:
              'd4129f8e1102a74c89b3e4f5a67890123456789abcdef0123456789abcdef8e',
            committed_at: daysAgoAt(4, 15, 20),
          },
          {
            version: 1,
            size_bytes: 38 * MB,
            sha256:
              '7a90b5c12204d98e12f3a4b5c6d7e8f90123456789abcdef0123456789abcdb5',
            committed_at: daysAgoAt(9, 11, 5),
          },
        ],
        other_paths: ['archive/a-copy.pdf', 'shared/a.pdf'],
      },
    },
    {
      id: 'ver_data_q3_v1',
      path: 'data/q3.xlsx',
      source: 'finance',
      size_bytes: 18 * MB,
      sha256:
        '41be83c902a4f5e6d71234567890abcdef1234567890abcdef1234567890ab07',
      agent_id: 'lab-03',
      agent_name: 'lab-03',
      committed_at: todayAt(10, 36),
      detail: {
        id: 'ver_data_q3_v1',
        path: 'data/q3.xlsx',
        source: 'finance',
        sha256:
          '41be83c902a4f5e6d71234567890abcdef1234567890abcdef1234567890ab07',
        object_key:
          'objects/sha256/41/be/41be83c902a4f5e6d71234567890abcdef1234567890abcdef1234567890ab07',
        history: [
          {
            version: 1,
            size_bytes: 18 * MB,
            sha256:
              '41be83c902a4f5e6d71234567890abcdef1234567890abcdef1234567890ab07',
            committed_at: todayAt(10, 36),
          },
        ],
        other_paths: [],
      },
    },
    {
      id: 'ver_hr_handbook_v2',
      path: 'hr/handbook.pdf',
      source: 'hr',
      size_bytes: 6 * MB,
      sha256:
        'c07d12e8f9a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3a4b59a',
      agent_id: 'site-05',
      agent_name: 'site-05',
      committed_at: todayAt(10, 21),
      detail: {
        id: 'ver_hr_handbook_v2',
        path: 'hr/handbook.pdf',
        source: 'hr',
        sha256:
          'c07d12e8f9a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3a4b59a',
        object_key:
          'objects/sha256/c0/7d/c07d12e8f9a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3a4b59a',
        history: [
          {
            version: 2,
            size_bytes: 6 * MB,
            sha256:
              'c07d12e8f9a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3a4b59a',
            committed_at: todayAt(10, 21),
          },
          {
            version: 1,
            size_bytes: 5 * MB,
            sha256:
              '8810a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c8d9e014',
            committed_at: daysAgoAt(6, 14, 15),
          },
        ],
        other_paths: [],
      },
    },
    {
      id: 'ver_docs_c_v1',
      path: 'docs/c.pdf',
      source: 'finance',
      size_bytes: 11 * MB,
      sha256:
        '2e5877b290c14f839a2b10c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b1c2d3f3',
      agent_id: 'office-01',
      agent_name: 'office-01',
      committed_at: todayAt(9, 58),
      detail: {
        id: 'ver_docs_c_v1',
        path: 'docs/c.pdf',
        source: 'finance',
        sha256:
          '2e5877b290c14f839a2b10c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b1c2d3f3',
        object_key:
          'objects/sha256/2e/58/2e5877b290c14f839a2b10c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b1c2d3f3',
        history: [
          {
            version: 1,
            size_bytes: 11 * MB,
            sha256:
              '2e5877b290c14f839a2b10c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b1c2d3f3',
            committed_at: todayAt(9, 58),
          },
        ],
        other_paths: [],
      },
    },
    {
      id: 'ver_img_logo_v1',
      path: 'img/logo.png',
      source: 'hr',
      size_bytes: 120 * KB,
      sha256:
        'b6a1f2c3d4e5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a042',
      agent_id: 'site-05',
      agent_name: 'site-05',
      committed_at: todayAt(9, 40),
      detail: {
        id: 'ver_img_logo_v1',
        path: 'img/logo.png',
        source: 'hr',
        sha256:
          'b6a1f2c3d4e5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a042',
        object_key:
          'objects/sha256/b6/a1/b6a1f2c3d4e5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a042',
        history: [
          {
            version: 1,
            size_bytes: 120 * KB,
            sha256:
              'b6a1f2c3d4e5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a042',
            committed_at: todayAt(9, 40),
          },
        ],
        other_paths: [],
      },
    },
    {
      id: 'ver_archive_copy_v1',
      path: 'archive/a-copy.pdf',
      source: 'finance',
      size_bytes: 42 * MB,
      sha256: shaA,
      agent_id: 'office-01',
      agent_name: 'office-01',
      committed_at: daysAgoAt(1, 16, 15),
      detail: {
        id: 'ver_archive_copy_v1',
        path: 'archive/a-copy.pdf',
        source: 'finance',
        sha256: shaA,
        object_key: `objects/sha256/9f/3a/${shaA}`,
        history: [
          {
            version: 1,
            size_bytes: 42 * MB,
            sha256: shaA,
            committed_at: daysAgoAt(1, 16, 15),
          },
        ],
        other_paths: ['docs/a.pdf', 'shared/a.pdf'],
      },
    },
    {
      id: 'ver_shared_a_v1',
      path: 'shared/a.pdf',
      source: 'finance',
      size_bytes: 42 * MB,
      sha256: shaA,
      agent_id: 'office-01',
      agent_name: 'office-01',
      committed_at: daysAgoAt(2, 13, 20),
      detail: {
        id: 'ver_shared_a_v1',
        path: 'shared/a.pdf',
        source: 'finance',
        sha256: shaA,
        object_key: `objects/sha256/9f/3a/${shaA}`,
        history: [
          {
            version: 1,
            size_bytes: 42 * MB,
            sha256: shaA,
            committed_at: daysAgoAt(2, 13, 20),
          },
        ],
        other_paths: ['docs/a.pdf', 'archive/a-copy.pdf'],
      },
    },
  ]
}

function paginate<T>(
  items: T[],
  cursor: string | undefined,
  pageSize: number
): { items: T[]; next_cursor: string | null } {
  const offset = cursor ? Math.max(0, Number.parseInt(cursor, 10) || 0) : 0
  const slice = items.slice(offset, offset + pageSize)
  const nextOffset = offset + pageSize
  return {
    items: slice,
    next_cursor: nextOffset < items.length ? String(nextOffset) : null,
  }
}

export class MockAdminApiClient implements AdminApiClient {
  private readonly getToken: () => string
  private readonly onUnauthorized: () => void
  private summaryTick = 0
  private hasPolledSummary = false
  private sessionsTick = 0
  private hasPolledSessions = false

  constructor(options: { getToken: () => string; onUnauthorized: () => void }) {
    this.getToken = options.getToken
    this.onUnauthorized = options.onUnauthorized
  }

  private assertAuthorized(): void {
    const token = this.getToken()
    if (!token || token === 'invalid') {
      this.onUnauthorized()
      throw new ApiError(401, 'Unauthorized: invalid or expired admin token')
    }
  }

  async getStatsSummary(range: TimeRange): Promise<StatsSummaryResponse> {
    this.assertAuthorized()
    if (this.hasPolledSummary) {
      this.summaryTick += 1
    } else {
      this.hasPolledSummary = true
    }

    const tick = this.summaryTick
    const scale = range === '1h' ? 0.12 : range === '7d' ? 5.8 : 1
    const committedDelta = tick === 0 ? 0 : tick * 3 + (tick % 2)
    const baseCommitted = range === '24h' ? 1284 : Math.round(1284 * scale)
    const committedFiles = baseCommitted + committedDelta

    const baseBytes =
      range === '24h' ? Math.round(3.2 * GB) : Math.round(3.2 * GB * scale)
    const bytesIngested = baseBytes + Math.round(committedDelta * 2.6 * MB)

    const activeUploads =
      tick === 0 ? 4 : 3 + ((tick + Math.round(Math.sin(tick) + 1)) % 4)
    const activeUploadAgents = Math.min(5, Math.max(2, activeUploads - 1))

    const backlogFiles =
      tick === 0 ? 212 : Math.max(40, 212 + Math.round(Math.sin(tick * 0.7) * 18))
    const backlogBytes = Math.round((backlogFiles / 212) * 1.9 * GB)

    const diskUsed =
      tick === 0
        ? 124 * GB
        : Math.round(124 * GB + Math.sin(tick * 0.5) * 420 * MB)

    const feedPool: Array<{
      path: string
      state: 'COMMITTED' | 'REJECTED' | 'STAGED' | 'RECEIVING'
      session_id: string
    }> = [
      { path: 'docs/a.pdf', state: 'COMMITTED', session_id: 'a1f39c44e2b8' },
      { path: 'hr/report.docx', state: 'REJECTED', session_id: '77de44109ba3' },
      { path: 'img/b.png', state: 'STAGED', session_id: 'c92b7e1184fa' },
      { path: 'data/q3.xlsx', state: 'COMMITTED', session_id: '0b41c73059e2' },
      { path: 'finance/ledger-nov.csv', state: 'COMMITTED', session_id: '8f12d44091ae' },
      { path: 'scans/p-0042.tif', state: 'RECEIVING', session_id: 'e5a0d82214b9' },
      { path: 'docs/c.pdf', state: 'STAGED', session_id: '3d28f09a12cc' },
    ]

    const recentActivity =
      tick === 0
        ? [
            {
              id: 'act-1',
              timestamp: todayAt(10, 42),
              path: 'docs/a.pdf',
              state: 'COMMITTED' as const,
              session_id: 'a1f39c44e2b8',
            },
            {
              id: 'act-2',
              timestamp: todayAt(10, 41),
              path: 'hr/report.docx',
              state: 'REJECTED' as const,
              session_id: '77de44109ba3',
            },
            {
              id: 'act-3',
              timestamp: todayAt(10, 38),
              path: 'img/b.png',
              state: 'STAGED' as const,
              session_id: 'c92b7e1184fa',
            },
            {
              id: 'act-4',
              timestamp: todayAt(10, 36),
              path: 'data/q3.xlsx',
              state: 'COMMITTED' as const,
              session_id: '0b41c73059e2',
            },
          ]
        : Array.from({ length: 5 }, (_, idx) => {
            const item = feedPool[(tick + idx) % feedPool.length]
            return {
              id: `act-${tick}-${idx}`,
              timestamp: agoMs(idx * 42_000),
              path: item.path,
              state: item.state,
              session_id: item.session_id,
            }
          })

    return StatsSummaryResponseSchema.parse({
      range,
      committed_files: committedFiles,
      bytes_ingested: bytesIngested,
      active_uploads: activeUploads,
      active_upload_agents: activeUploadAgents,
      backlog_files: backlogFiles,
      backlog_bytes: backlogBytes,
      failed_rejected: range === '24h' ? 3 : range === '1h' ? 1 : 14,
      agents_online: 5,
      agents_total: 6,
      sessions_by_state: {
        COMMITTED: committedFiles,
        RECEIVING: activeUploads,
        STAGED: tick === 0 ? 3 : 2 + (tick % 3),
        REJECTED: range === '24h' ? 3 : range === '1h' ? 1 : 14,
        EXPIRED: range === '24h' ? 1 : range === '1h' ? 0 : 7,
      },
      staging_disk: {
        used_bytes: diskUsed,
        total_bytes: 200 * GB,
        warn_percent: 80,
      },
      alerts: [
        {
          id: 'alert-stuck',
          kind: 'stuck_sessions',
          label: '2 sessions stuck in STAGED over 10 min',
          count: 2,
        },
        {
          id: 'alert-offline',
          kind: 'offline_agent',
          label: 'branch-02 offline 3h',
          agent_id: 'branch-02',
        },
        {
          id: 'alert-scan',
          kind: 'incomplete_scan',
          label: '1 scan incomplete',
          count: 1,
          agent_id: 'branch-02',
        },
      ],
      recent_activity: recentActivity,
    })
  }

  async getStatsTimeseries(
    params: TimeseriesQueryParams
  ): Promise<TimeseriesResponse> {
    this.assertAuthorized()
    const tick = this.summaryTick

    const labels =
      params.range === '1h'
        ? [
            '10:00',
            '10:05',
            '10:10',
            '10:15',
            '10:20',
            '10:25',
            '10:30',
            '10:35',
            '10:40',
            '10:45',
            '10:50',
            'now',
          ]
        : params.range === '7d'
          ? [
              'Day 1',
              'Day 2',
              'Day 3',
              'Day 4',
              'Day 5',
              'Day 6',
              'Day 7',
              'now',
            ]
          : [
              '00:00',
              '02:00',
              '04:00',
              '06:00',
              '08:00',
              '10:00',
              '12:00',
              '14:00',
              '16:00',
              '18:00',
              '20:00',
              'now',
            ]

    const throughputMb = [1.5, 2.8, 1.2, 9.6, 7.8, 15.1, 11.4, 16.3, 12.1, 17.6, 13.8, 15.6]
    const commitsSeries = [42, 31, 53, 81, 61, 88, 70, 99, 78, 59, 74, 65]
    const backlogSeries = [150, 200, 125, 295, 225, 345, 275, 175, 245, 200, 208, 212]

    const points = labels.map((label, idx) => {
      const shiftedIdx = (idx + tick) % throughputMb.length
      const isTail = idx >= labels.length - 2
      let value: number

      if (params.metric === 'throughput') {
        const baseMb = throughputMb[shiftedIdx]
        const wave = tick === 0 ? 0 : Math.sin(tick * 0.8 + idx) * (isTail ? 2.4 : 0.8)
        value = Math.max(0.5 * MB, Math.round((baseMb + wave) * MB))
      } else if (params.metric === 'commits') {
        const baseCommits = commitsSeries[(idx + tick) % commitsSeries.length]
        const wave = tick === 0 ? 0 : Math.round(Math.cos(tick * 0.6 + idx) * (isTail ? 9 : 3))
        value = Math.max(5, baseCommits + wave)
      } else {
        const baseBacklog = backlogSeries[(idx + tick) % backlogSeries.length]
        const liveTail =
          tick === 0
            ? baseBacklog
            : idx === labels.length - 1
              ? Math.max(40, 212 + Math.round(Math.sin(tick * 0.7) * 18))
              : Math.max(30, baseBacklog + Math.round(Math.sin(tick * 0.5 + idx) * 10))
        value = liveTail
      }
      return {
        timestamp: agoMs((labels.length - 1 - idx) * 3_600_000),
        label,
        value,
      }
    })

    return TimeseriesResponseSchema.parse({
      metric: params.metric,
      range: params.range,
      bucket: params.bucket,
      points,
    })
  }

  async getAgents(
    params: AgentsQueryParams = {}
  ): Promise<AgentsListResponse> {
    this.assertAuthorized()
    const all = buildAgents()
    const q = params.q?.trim().toLowerCase() ?? ''
    const filtered = all.filter((agent) => {
      if (params.incomplete && agent.last_scan_completeness !== 'incomplete') {
        return false
      }
      if (q && !agent.name.toLowerCase().includes(q)) {
        return false
      }
      return true
    })

    const page = paginate(filtered, params.cursor, 5)
    return AgentsListResponseSchema.parse({
      items: page.items.map(
        ({
          credential_id: _c,
          credential_created_at: _cc,
          sources: _s,
          recent_sessions: _r,
          ...item
        }) => item
      ),
      next_cursor: page.next_cursor,
    })
  }

  async getAgent(id: string): Promise<AgentDetailResponse> {
    this.assertAuthorized()
    const found = buildAgents().find((a) => a.id === id || a.name === id)
    if (!found) {
      throw new ApiError(404, `Agent ${id} not found`)
    }
    return AgentDetailResponseSchema.parse({
      id: found.id,
      name: found.name,
      status: found.status,
      last_seen: found.last_seen,
      credential_id: found.credential_id,
      credential_created_at: found.credential_created_at,
      sources: found.sources,
      recent_sessions: found.recent_sessions,
    })
  }

  async getSessions(
    params: SessionsQueryParams = {}
  ): Promise<SessionsListResponse> {
    this.assertAuthorized()
    if (this.hasPolledSessions) {
      this.sessionsTick += 1
    } else {
      this.hasPolledSessions = true
    }
    const tick = this.sessionsTick
    const all = buildSessions().map((session) => {
      if (session.state !== 'RECEIVING' || session.progress_percent === null) {
        return session
      }
      const step = session.idle ? 1 : 4
      const nextPct = ((session.progress_percent + tick * step - 10) % 89) + 10
      return {
        ...session,
        progress_percent: nextPct,
        age_seconds: session.age_seconds + tick * 3,
      }
    })
    const q = params.q?.trim().toLowerCase() ?? ''
    const filtered = all.filter((session) => {
      if (params.state && session.state !== params.state) return false
      if (params.agent && session.agent_name !== params.agent && session.agent_id !== params.agent) {
        return false
      }
      if (params.stuck && !session.stuck) return false
      if (q && !session.path.toLowerCase().includes(q)) return false
      return true
    })

    const page = paginate(filtered, params.cursor, 7)
    return SessionsListResponseSchema.parse({
      items: page.items.map(({ detail: _d, ...item }) => item),
      next_cursor: page.next_cursor,
    })
  }

  async getSession(id: string): Promise<SessionDetailResponse> {
    this.assertAuthorized()
    const found = buildSessions().find((s) => s.id === id)
    if (!found) {
      throw new ApiError(404, `Session ${id} not found`)
    }
    return SessionDetailResponseSchema.parse(found.detail)
  }

  async getVersions(
    params: VersionsQueryParams = {}
  ): Promise<VersionsListResponse> {
    this.assertAuthorized()
    const all = buildVersions()
    const sources = Array.from(new Set(all.map((v) => v.source))).sort()
    const q = params.q?.trim().toLowerCase() ?? ''
    const fromTime = params.from ? new Date(params.from).getTime() : null
    const toTime = params.to ? new Date(params.to).getTime() : null

    const filtered = all.filter((version) => {
      if (params.source && version.source !== params.source) return false
      if (q) {
        const matchesPath = version.path.toLowerCase().includes(q)
        const matchesSha = version.sha256.toLowerCase().includes(q)
        if (!matchesPath && !matchesSha) return false
      }
      const committedMs = new Date(version.committed_at).getTime()
      if (fromTime !== null && !Number.isNaN(fromTime) && committedMs < fromTime) {
        return false
      }
      if (toTime !== null && !Number.isNaN(toTime) && committedMs > toTime) {
        return false
      }
      return true
    })

    const page = paginate(filtered, params.cursor, 6)
    return VersionsListResponseSchema.parse({
      items: page.items.map(({ detail: _d, ...item }) => item),
      sources,
      next_cursor: page.next_cursor,
    })
  }

  async getVersion(id: string): Promise<VersionDetailResponse> {
    this.assertAuthorized()
    const found = buildVersions().find((v) => v.id === id)
    if (!found) {
      throw new ApiError(404, `Version ${id} not found`)
    }
    return VersionDetailResponseSchema.parse(found.detail)
  }
}
