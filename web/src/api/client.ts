import { type z } from 'zod'
import {
  type AgentDetailResponse,
  AgentDetailResponseSchema,
  type AgentsListResponse,
  AgentsListResponseSchema,
  type IngestionState,
  type SessionDetailResponse,
  SessionDetailResponseSchema,
  type SessionsListResponse,
  SessionsListResponseSchema,
  type StatsSummaryResponse,
  StatsSummaryResponseSchema,
  type TimeRange,
  type TimeseriesMetric,
  type TimeseriesResponse,
  TimeseriesResponseSchema,
  type VersionDetailResponse,
  VersionDetailResponseSchema,
  type VersionsListResponse,
  VersionsListResponseSchema,
} from './schemas'

export class ApiError extends Error {
  readonly status: number

  constructor(status: number, message: string) {
    super(message)
    this.name = 'ApiError'
    this.status = status
  }
}

export interface AgentsQueryParams {
  q?: string
  incomplete?: boolean
  cursor?: string
}

export interface SessionsQueryParams {
  state?: IngestionState
  agent?: string
  q?: string
  stuck?: boolean
  cursor?: string
}

export interface VersionsQueryParams {
  q?: string
  source?: string
  from?: string
  to?: string
  cursor?: string
}

export interface TimeseriesQueryParams {
  metric: TimeseriesMetric
  bucket: string
  range: TimeRange
}

export interface AdminApiClient {
  getStatsSummary(range: TimeRange): Promise<StatsSummaryResponse>
  getStatsTimeseries(
    params: TimeseriesQueryParams
  ): Promise<TimeseriesResponse>
  getAgents(params?: AgentsQueryParams): Promise<AgentsListResponse>
  getAgent(id: string): Promise<AgentDetailResponse>
  getSessions(params?: SessionsQueryParams): Promise<SessionsListResponse>
  getSession(id: string): Promise<SessionDetailResponse>
  getVersions(params?: VersionsQueryParams): Promise<VersionsListResponse>
  getVersion(id: string): Promise<VersionDetailResponse>
}

function buildQuery(
  params: Record<string, string | boolean | undefined>
): string {
  const search = new URLSearchParams()
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== '') {
      search.set(key, String(value))
    }
  }
  const str = search.toString()
  return str ? `?${str}` : ''
}

interface HttpClientOptions {
  baseUrl?: string
  getToken: () => string
  onUnauthorized: () => void
}

export class HttpAdminApiClient implements AdminApiClient {
  private readonly baseUrl: string
  private readonly getToken: () => string
  private readonly onUnauthorized: () => void

  constructor(options: HttpClientOptions) {
    this.baseUrl = (options.baseUrl ?? '').replace(/\/$/, '')
    this.getToken = options.getToken
    this.onUnauthorized = options.onUnauthorized
  }

  private async request<T>(
    path: string,
    schema: z.ZodType<T>
  ): Promise<T> {
    const token = this.getToken()
    const response = await fetch(`${this.baseUrl}${path}`, {
      method: 'GET',
      headers: {
        Accept: 'application/json',
        ...(token ? { Authorization: `Bearer ${token}` } : {}),
      },
    })

    if (response.status === 401) {
      this.onUnauthorized()
      throw new ApiError(401, 'Unauthorized: invalid or expired admin token')
    }

    if (!response.ok) {
      let message = `Request failed with status ${response.status}`
      try {
        const body = (await response.json()) as { error?: string; message?: string }
        if (body.error || body.message) {
          message = body.error ?? body.message ?? message
        }
      } catch {
        // Ignore non-JSON error payloads
      }
      throw new ApiError(response.status, message)
    }

    const contentType = response.headers.get('content-type') ?? ''
    if (contentType && !contentType.includes('application/json')) {
      throw new ApiError(
        503,
        `API unavailable (expected JSON, received ${contentType})`
      )
    }

    const json: unknown = await response.json()
    return schema.parse(json)
  }

  getStatsSummary(range: TimeRange): Promise<StatsSummaryResponse> {
    return this.request(
      `/admin/v1/stats/summary${buildQuery({ range })}`,
      StatsSummaryResponseSchema
    )
  }

  getStatsTimeseries(
    params: TimeseriesQueryParams
  ): Promise<TimeseriesResponse> {
    return this.request(
      `/admin/v1/stats/timeseries${buildQuery({
        metric: params.metric,
        bucket: params.bucket,
        range: params.range,
      })}`,
      TimeseriesResponseSchema
    )
  }

  getAgents(params: AgentsQueryParams = {}): Promise<AgentsListResponse> {
    return this.request(
      `/admin/v1/agents${buildQuery({
        q: params.q,
        incomplete: params.incomplete,
        cursor: params.cursor,
      })}`,
      AgentsListResponseSchema
    )
  }

  getAgent(id: string): Promise<AgentDetailResponse> {
    return this.request(
      `/admin/v1/agents/${encodeURIComponent(id)}`,
      AgentDetailResponseSchema
    )
  }

  getSessions(params: SessionsQueryParams = {}): Promise<SessionsListResponse> {
    return this.request(
      `/admin/v1/sessions${buildQuery({
        state: params.state,
        agent: params.agent,
        q: params.q,
        stuck: params.stuck,
        cursor: params.cursor,
      })}`,
      SessionsListResponseSchema
    )
  }

  getSession(id: string): Promise<SessionDetailResponse> {
    return this.request(
      `/admin/v1/sessions/${encodeURIComponent(id)}`,
      SessionDetailResponseSchema
    )
  }

  getVersions(params: VersionsQueryParams = {}): Promise<VersionsListResponse> {
    return this.request(
      `/admin/v1/versions${buildQuery({
        q: params.q,
        source: params.source,
        from: params.from,
        to: params.to,
        cursor: params.cursor,
      })}`,
      VersionsListResponseSchema
    )
  }

  getVersion(id: string): Promise<VersionDetailResponse> {
    return this.request(
      `/admin/v1/versions/${encodeURIComponent(id)}`,
      VersionDetailResponseSchema
    )
  }
}
