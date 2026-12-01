import { createFileRoute } from '@tanstack/react-router'
import { z } from 'zod'
import { IngestionStateSchema } from '@/api/schemas'
import { SessionsPage } from '@/features/sessions'

const sessionsSearchSchema = z.object({
  state: IngestionStateSchema.optional().catch(undefined),
  agent: z.string().optional().catch(undefined),
  q: z.string().optional().catch(undefined),
  stuck: z.boolean().optional().catch(undefined),
  selected: z.string().optional().catch(undefined),
  cursor: z.string().optional().catch(undefined),
})

export const Route = createFileRoute('/_authenticated/sessions')({
  validateSearch: (search) => sessionsSearchSchema.parse(search),
  component: SessionsPage,
})
