import { useSyncExternalStore } from 'react'
import { useAuthStore } from '@/stores/auth-store'
import { type AdminApiClient, HttpAdminApiClient } from './client'
import { FallbackAdminApiClient } from './fallback-client'
import { MockAdminApiClient } from './mock-client'

export * from './client'
export * from './schemas'

const rawMockFlag = import.meta.env.VITE_USE_MOCK
const baseUrl = import.meta.env.VITE_API_BASE_URL ?? ''

const getToken = () => useAuthStore.getState().token
const onUnauthorized = () => useAuthStore.getState().clearToken()

const mockClient = new MockAdminApiClient({ getToken, onUnauthorized })
const httpClient = new HttpAdminApiClient({ baseUrl, getToken, onUnauthorized })

const fallbackClient =
  rawMockFlag === 'true' || rawMockFlag === 'false'
    ? null
    : new FallbackAdminApiClient(httpClient, mockClient)

export const adminApi: AdminApiClient =
  rawMockFlag === 'true'
    ? mockClient
    : rawMockFlag === 'false'
      ? httpClient
      : fallbackClient!

export const isMockMode = rawMockFlag === 'true'
export const canUseStaticFallback = rawMockFlag !== 'false'

export function useIsStaticDataActive(): boolean {
  return useSyncExternalStore(
    (onStoreChange) =>
      fallbackClient ? fallbackClient.subscribe(onStoreChange) : () => {},
    () => (isMockMode ? true : fallbackClient?.isFallbackActive() ?? false),
    () => isMockMode
  )
}

export function retryLiveApi(): void {
  fallbackClient?.resetFallback()
}
