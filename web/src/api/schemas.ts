import { z } from 'zod'

export const IngestionStateSchema = z.enum([
  'RECEIVING',
  'STAGED',
  'COMMITTED',
  'REJECTED',
  'EXPIRED',
])
export type IngestionState = z.infer<typeof IngestionStateSchema>

export const TimeRangeSchema = z.enum(['1h', '24h', '7d'])
export type TimeRange = z.infer<typeof TimeRangeSchema>

export const AgentStatusSchema = z.enum(['online', 'offline', 'suspended'])
export type AgentStatus = z.infer<typeof AgentStatusSchema>

const SourceHealthSchema = z.enum(['healthy', 'degraded', 'offline'])

const ScanCompletenessSchema = z.enum([
  'complete',
  'incomplete',
  'none',
])

export const AlertItemSchema = z.object({
  id: z.string(),
  kind: z.enum(['stuck_sessions', 'offline_agent', 'incomplete_scan']),
  label: z.string(),
  count: z.number().optional(),
  agent_id: z.string().optional(),
})
export type AlertItem = z.infer<typeof AlertItemSchema>

const RecentActivityItemSchema = z.object({
  id: z.string(),
  timestamp: z.string(),
  path: z.string(),
  state: IngestionStateSchema,
  session_id: z.string().optional(),
})

export const StatsSummaryResponseSchema = z.object({
  range: TimeRangeSchema,
  committed_files: z.number(),
  bytes_ingested: z.number(),
  active_uploads: z.number(),
  active_upload_agents: z.number(),
  backlog_files: z.number(),
  backlog_bytes: z.number(),
  failed_rejected: z.number(),
  agents_online: z.number(),
  agents_total: z.number(),
  sessions_by_state: z.object({
    RECEIVING: z.number(),
    STAGED: z.number(),
    COMMITTED: z.number(),
    REJECTED: z.number(),
    EXPIRED: z.number(),
  }),
  staging_disk: z.object({
    used_bytes: z.number(),
    total_bytes: z.number(),
    warn_percent: z.number(),
  }),
  alerts: z.array(AlertItemSchema),
  recent_activity: z.array(RecentActivityItemSchema),
})
export type StatsSummaryResponse = z.infer<typeof StatsSummaryResponseSchema>

export const TimeseriesMetricSchema = z.enum([
  'throughput',
  'commits',
  'backlog',
])
export type TimeseriesMetric = z.infer<typeof TimeseriesMetricSchema>

const TimeseriesPointSchema = z.object({
  timestamp: z.string(),
  label: z.string(),
  value: z.number(),
})

export const TimeseriesResponseSchema = z.object({
  metric: TimeseriesMetricSchema,
  range: TimeRangeSchema,
  bucket: z.string(),
  points: z.array(TimeseriesPointSchema),
})
export type TimeseriesResponse = z.infer<typeof TimeseriesResponseSchema>

export const AgentListItemSchema = z.object({
  id: z.string(),
  name: z.string(),
  status: AgentStatusSchema,
  last_seen: z.string(),
  sources_count: z.number(),
  queued: z.number().nullable(),
  active: z.number().nullable(),
  last_scan_at: z.string().nullable(),
  last_scan_completeness: ScanCompletenessSchema,
})
export type AgentListItem = z.infer<typeof AgentListItemSchema>

export const AgentsListResponseSchema = z.object({
  items: z.array(AgentListItemSchema),
  next_cursor: z.string().nullable(),
})
export type AgentsListResponse = z.infer<typeof AgentsListResponseSchema>

const AgentSourceSchema = z.object({
  path: z.string(),
  health: SourceHealthSchema,
})

const AgentRecentSessionSchema = z.object({
  id: z.string(),
  path: z.string(),
  state: IngestionStateSchema,
  size_bytes: z.number(),
  updated_at: z.string(),
})

export const AgentDetailResponseSchema = z.object({
  id: z.string(),
  name: z.string(),
  status: AgentStatusSchema,
  last_seen: z.string(),
  credential_id: z.string(),
  credential_created_at: z.string(),
  sources: z.array(AgentSourceSchema),
  recent_sessions: z.array(AgentRecentSessionSchema),
})
export type AgentDetailResponse = z.infer<typeof AgentDetailResponseSchema>

export const SessionListItemSchema = z.object({
  id: z.string(),
  agent_id: z.string(),
  agent_name: z.string(),
  path: z.string(),
  size_bytes: z.number(),
  progress_percent: z.number().nullable(),
  state: IngestionStateSchema,
  stuck: z.boolean(),
  idle: z.boolean(),
  age_seconds: z.number(),
  created_at: z.string(),
})
export type SessionListItem = z.infer<typeof SessionListItemSchema>

export const SessionsListResponseSchema = z.object({
  items: z.array(SessionListItemSchema),
  next_cursor: z.string().nullable(),
})
export type SessionsListResponse = z.infer<typeof SessionsListResponseSchema>

const SessionTimelineEventSchema = z.object({
  id: z.string(),
  timestamp: z.string(),
  message: z.string(),
  status: z.enum(['info', 'success', 'failed']),
})

export const SessionDetailResponseSchema = z.object({
  id: z.string(),
  agent_id: z.string(),
  agent_name: z.string(),
  path: z.string(),
  size_bytes: z.number(),
  state: IngestionStateSchema,
  expected_sha256: z.string(),
  attempts: z.number(),
  last_error: z.string().nullable(),
  next_retry_at: z.string().nullable(),
  timeline: z.array(SessionTimelineEventSchema),
})
export type SessionDetailResponse = z.infer<typeof SessionDetailResponseSchema>

export const VersionListItemSchema = z.object({
  id: z.string(),
  path: z.string(),
  source: z.string(),
  size_bytes: z.number(),
  sha256: z.string(),
  agent_id: z.string(),
  agent_name: z.string(),
  committed_at: z.string(),
})
export type VersionListItem = z.infer<typeof VersionListItemSchema>

export const VersionsListResponseSchema = z.object({
  items: z.array(VersionListItemSchema),
  sources: z.array(z.string()),
  next_cursor: z.string().nullable(),
})
export type VersionsListResponse = z.infer<typeof VersionsListResponseSchema>

const VersionHistoryEntrySchema = z.object({
  version: z.number(),
  size_bytes: z.number(),
  sha256: z.string(),
  committed_at: z.string(),
})

export const VersionDetailResponseSchema = z.object({
  id: z.string(),
  path: z.string(),
  source: z.string(),
  sha256: z.string(),
  object_key: z.string(),
  history: z.array(VersionHistoryEntrySchema),
  other_paths: z.array(z.string()),
})
export type VersionDetailResponse = z.infer<typeof VersionDetailResponseSchema>
