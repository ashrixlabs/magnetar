import { useEffect, useState } from 'react'
import {
  type QueryKey,
  useQuery,
  type UseQueryResult,
} from '@tanstack/react-query'

const POLL_INTERVAL_MS = 3000

interface UseLiveQueryOptions<TData> {
  queryKey: QueryKey
  queryFn: () => Promise<TData>
  /** Enables 3s polling (automatically paused when the browser tab is hidden). */
  live?: boolean
  enabled?: boolean
}

/**
 * Single transport hook for live-updating admin queries.
 * Uses TanStack Query polling today and can be swapped to Server-Sent Events
 * without changing page components.
 */
export function useLiveQuery<TData>({
  queryKey,
  queryFn,
  live = false,
  enabled = true,
}: UseLiveQueryOptions<TData>): UseQueryResult<TData, Error> {
  return useQuery<TData, Error>({
    queryKey,
    queryFn,
    enabled,
    refetchInterval: live ? POLL_INTERVAL_MS : false,
    refetchIntervalInBackground: false,
  })
}

/**
 * Tracks seconds elapsed since the most recent successful update timestamp.
 */
export function useSecondsSince(timestampMs: number): number {
  const [now, setNow] = useState(() => Date.now())

  useEffect(() => {
    const timer = window.setInterval(() => {
      setNow(Date.now())
    }, 1000)
    return () => window.clearInterval(timer)
  }, [timestampMs])

  if (!timestampMs) return 0
  return Math.max(0, Math.floor((now - timestampMs) / 1000))
}
