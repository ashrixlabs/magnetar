import { createFileRoute } from '@tanstack/react-router'
import { useAuthStore } from '@/stores/auth-store'
import { AuthenticatedLayout } from '@/components/layout/authenticated-layout'
import { AdminTokenScreen } from '@/components/magnetar/auth-token-screen'

function AuthenticatedGate() {
  const token = useAuthStore((s) => s.token)
  if (!token) {
    return <AdminTokenScreen />
  }
  return <AuthenticatedLayout />
}

export const Route = createFileRoute('/_authenticated')({
  component: AuthenticatedGate,
})
