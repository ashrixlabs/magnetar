import { createFileRoute } from '@tanstack/react-router'
import { z } from 'zod'
import { TimeRangeSchema } from '@/api/schemas'
import { OverviewPage } from '@/features/overview'

const overviewSearchSchema = z.object({
  range: TimeRangeSchema.optional().catch(undefined),
})

export const Route = createFileRoute('/_authenticated/')({
  validateSearch: (search) => overviewSearchSchema.parse(search),
  component: OverviewPage,
})
