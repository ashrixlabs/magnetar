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
  type AgentsListResponse,
  type SessionDetailResponse,
  type SessionsListResponse,
  type StatsSummaryResponse,
  type TimeRange,
  type TimeseriesResponse,
  type VersionDetailResponse,
  type VersionsListResponse,
} from './schemas'

const UNAVAILABLE_STATUSES = new Set([404, 502, 503, 504])

function isApiUnavailableError(error: unknown): boolean {
  if (error instanceof ApiError) {
    return UNAVAILABLE_STATUSES.has(error.status)
  }
  if (error instanceof TypeError || error instanceof SyntaxError) {
    return true
  }
  return false
}

/**
 * Wraps the HTTP client and transparently falls back to static fixture data
 * when the backend API is not available yet (404/502/503/504, network error,
 * or SPA HTML fallback). Real 401 responses still propagate to trigger re-auth.
 */
export class FallbackAdminApiClient implements AdminApiClient {
  private readonly primary: AdminApiClient
  private readonly fallback: AdminApiClient
  private usingFallback = false
  private readonly listeners = new Set<(active: boolean) => void>()

  constructor(primary: AdminApiClient, fallback: AdminApiClient) {
    this.primary = primary
    this.fallback = fallback
  }

  isFallbackActive(): boolean {
    return this.usingFallback
  }

  resetFallback(): void {
    if (this.usingFallback) {
      this.usingFallback = false
      this.notify()
    }
  }

  subscribe(listener: (active: boolean) => void): () => void {
    this.listeners.add(listener)
    return () => {
      this.listeners.delete(listener)
    }
  }

  private notify(): void {
    for (const listener of this.listeners) {
      listener(this.usingFallback)
    }
  }

  private async runWithFallback<T>(
    invoke: (client: AdminApiClient) => Promise<T>
  ): Promise<T> {
    if (this.usingFallback) {
      return invoke(this.fallback)
    }

    try {
      return await invoke(this.primary)
    } catch (error) {
      if (isApiUnavailableError(error)) {
        this.usingFallback = true
        this.notify()
        return invoke(this.fallback)
      }
      throw error
    }
  }

  getStatsSummary(range: TimeRange): Promise<StatsSummaryResponse> {
    return this.runWithFallback((c) => c.getStatsSummary(range))
  }

  getStatsTimeseries(
    params: TimeseriesQueryParams
  ): Promise<TimeseriesResponse> {
    return this.runWithFallback((c) => c.getStatsTimeseries(params))
  }

  getAgents(params?: AgentsQueryParams): Promise<AgentsListResponse> {
    return this.runWithFallback((c) => c.getAgents(params))
  }

  getAgent(id: string): Promise<AgentDetailResponse> {
    return this.runWithFallback((c) => c.getAgent(id))
  }

  getSessions(params?: SessionsQueryParams): Promise<SessionsListResponse> {
    return this.runWithFallback((c) => c.getSessions(params))
  }

  getSession(id: string): Promise<SessionDetailResponse> {
    return this.runWithFallback((c) => c.getSession(id))
  }

  getVersions(params?: VersionsQueryParams): Promise<VersionsListResponse> {
    return this.runWithFallback((c) => c.getVersions(params))
  }

  getVersion(id: string): Promise<VersionDetailResponse> {
    return this.runWithFallback((c) => c.getVersion(id))
  }
}
