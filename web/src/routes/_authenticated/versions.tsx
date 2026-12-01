import { createFileRoute } from '@tanstack/react-router'
import { z } from 'zod'
import { VersionsPage } from '@/features/versions'

const versionsSearchSchema = z.object({
  q: z.string().optional().catch(undefined),
  source: z.string().optional().catch(undefined),
  date: z.enum(['24h', '7d', '30d', 'all']).optional().catch(undefined),
  from: z.string().optional().catch(undefined),
  to: z.string().optional().catch(undefined),
  selected: z.string().optional().catch(undefined),
  cursor: z.string().optional().catch(undefined),
})

export const Route = createFileRoute('/_authenticated/versions')({
  validateSearch: (search) => versionsSearchSchema.parse(search),
  component: VersionsPage,
})
