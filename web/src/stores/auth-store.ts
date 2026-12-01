import { create } from 'zustand'

const TOKEN_STORAGE_KEY = 'magnetar_admin_token'

function readSessionToken(): string {
  if (typeof window === 'undefined') return ''
  try {
    return window.sessionStorage.getItem(TOKEN_STORAGE_KEY) ?? ''
  } catch {
    return ''
  }
}

function writeSessionToken(token: string): void {
  if (typeof window === 'undefined') return
  try {
    if (token) {
      window.sessionStorage.setItem(TOKEN_STORAGE_KEY, token)
    } else {
      window.sessionStorage.removeItem(TOKEN_STORAGE_KEY)
    }
  } catch {
    // Ignore sessionStorage restrictions in restricted contexts
  }
}

interface AuthState {
  token: string
  setToken: (token: string) => void
  clearToken: () => void
}

export const useAuthStore = create<AuthState>()((set) => ({
  token: readSessionToken(),
  setToken: (token) => {
    const trimmed = token.trim()
    writeSessionToken(trimmed)
    set({ token: trimmed })
  },
  clearToken: () => {
    writeSessionToken('')
    set({ token: '' })
  },
}))
