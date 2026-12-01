import { createFileRoute } from '@tanstack/react-router'
import { z } from 'zod'
import { AgentsPage } from '@/features/agents'

const agentsSearchSchema = z.object({
  q: z.string().optional().catch(undefined),
  incomplete: z.boolean().optional().catch(undefined),
  selected: z.string().optional().catch(undefined),
  cursor: z.string().optional().catch(undefined),
})

export const Route = createFileRoute('/_authenticated/agents')({
  validateSearch: (search) => agentsSearchSchema.parse(search),
  component: AgentsPage,
})
