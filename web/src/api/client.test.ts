import { describe, expect, it, vi } from 'vitest'
import { ApiError, HttpAdminApiClient } from './client'
import { FallbackAdminApiClient } from './fallback-client'
import { MockAdminApiClient } from './mock-client'

describe('MockAdminApiClient', () => {
  it('returns validated summary, timeseries, agents, sessions, and versions', async () => {
    const onUnauthorized = vi.fn()
    const client = new MockAdminApiClient({
      getToken: () => 'dev-token',
      onUnauthorized,
    })

    const summary = await client.getStatsSummary('24h')
    expect(summary.committed_files).toBe(1284)
    expect(summary.alerts.length).toBeGreaterThan(0)

    const summaryNext = await client.getStatsSummary('24h')
    expect(summaryNext.committed_files).toBeGreaterThan(summary.committed_files)

    const ts = await client.getStatsTimeseries({
      metric: 'throughput',
      bucket: '1h',
      range: '24h',
    })
    expect(ts.points.length).toBeGreaterThan(0)

    const page1 = await client.getAgents()
    expect(page1.items).toHaveLength(5)
    expect(page1.next_cursor).toBe('5')

    const page2 = await client.getAgents({ cursor: page1.next_cursor! })
    expect(page2.items).toHaveLength(1)
    expect(page2.next_cursor).toBeNull()

    const agentDetail = await client.getAgent('office-01')
    expect(agentDetail.sources).toHaveLength(2)

    const stuckSessions = await client.getSessions({ stuck: true })
    expect(stuckSessions.items.every((s) => s.stuck)).toBe(true)

    const sessionDetail = await client.getSession('c92b7e1184fa')
    expect(sessionDetail.attempts).toBe(3)
    expect(sessionDetail.last_error).toContain('object store unreachable')

    const versions = await client.getVersions({ source: 'finance' })
    expect(versions.items.every((v) => v.source === 'finance')).toBe(true)

    const versionDetail = await client.getVersion('ver_docs_a_v3')
    expect(versionDetail.other_paths).toEqual([
      'archive/a-copy.pdf',
      'shared/a.pdf',
    ])
    expect(onUnauthorized).not.toHaveBeenCalled()
  })

  it('triggers onUnauthorized and throws ApiError(401) for invalid tokens', async () => {
    const onUnauthorized = vi.fn()
    const client = new MockAdminApiClient({
      getToken: () => 'invalid',
      onUnauthorized,
    })

    await expect(client.getStatsSummary('24h')).rejects.toMatchObject({
      status: 401,
    })
    expect(onUnauthorized).toHaveBeenCalledTimes(1)
  })
})

describe('HttpAdminApiClient', () => {
  it('sends Authorization Bearer header and clears token on 401', async () => {
    const onUnauthorized = vi.fn()
    const fetchMock = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ error: 'bad token' }), {
        status: 401,
        headers: { 'Content-Type': 'application/json' },
      })
    )
    vi.stubGlobal('fetch', fetchMock)

    const client = new HttpAdminApiClient({
      baseUrl: 'http://localhost:8080',
      getToken: () => 'secret-token',
      onUnauthorized,
    })

    await expect(
      client.getSessions({ state: 'STAGED', stuck: true })
    ).rejects.toBeInstanceOf(ApiError)

    expect(fetchMock).toHaveBeenCalledWith(
      'http://localhost:8080/admin/v1/sessions?state=STAGED&stuck=true',
      expect.objectContaining({
        method: 'GET',
        headers: expect.objectContaining({
          Authorization: 'Bearer secret-token',
        }),
      })
    )
    expect(onUnauthorized).toHaveBeenCalledTimes(1)
    vi.unstubAllGlobals()
  })
})

describe('FallbackAdminApiClient', () => {
  it('falls back to static mock data when HTTP API is unavailable (404/network/non-JSON)', async () => {
    const onUnauthorized = vi.fn()
    const fetchMock = vi.fn().mockResolvedValue(
      new Response('<html>Not Found</html>', {
        status: 404,
        headers: { 'Content-Type': 'text/html' },
      })
    )
    vi.stubGlobal('fetch', fetchMock)

    const http = new HttpAdminApiClient({
      baseUrl: 'http://localhost:8080',
      getToken: () => 'dev-token',
      onUnauthorized,
    })
    const mock = new MockAdminApiClient({
      getToken: () => 'dev-token',
      onUnauthorized,
    })
    const fallback = new FallbackAdminApiClient(http, mock)

    expect(fallback.isFallbackActive()).toBe(false)
    const summary = await fallback.getStatsSummary('24h')
    expect(summary.committed_files).toBe(1284)
    expect(fallback.isFallbackActive()).toBe(true)

    // Subsequent calls go straight to static data until resetFallback()
    const agents = await fallback.getAgents()
    expect(agents.items).toHaveLength(5)
    expect(fetchMock).toHaveBeenCalledTimes(1)

    fallback.resetFallback()
    expect(fallback.isFallbackActive()).toBe(false)
    vi.unstubAllGlobals()
  })

  it('propagates 401 instead of falling back to static data', async () => {
    const onUnauthorized = vi.fn()
    const fetchMock = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ error: 'unauthorized' }), {
        status: 401,
        headers: { 'Content-Type': 'application/json' },
      })
    )
    vi.stubGlobal('fetch', fetchMock)

    const http = new HttpAdminApiClient({
      baseUrl: 'http://localhost:8080',
      getToken: () => 'bad-token',
      onUnauthorized,
    })
    const mock = new MockAdminApiClient({
      getToken: () => 'bad-token',
      onUnauthorized,
    })
    const fallback = new FallbackAdminApiClient(http, mock)

    await expect(fallback.getStatsSummary('24h')).rejects.toMatchObject({
      status: 401,
    })
    expect(fallback.isFallbackActive()).toBe(false)
    expect(onUnauthorized).toHaveBeenCalledTimes(1)
    vi.unstubAllGlobals()
  })
})
