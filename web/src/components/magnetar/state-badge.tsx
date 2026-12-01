import { type IngestionState } from '@/api/schemas'
import { cn } from '@/lib/utils'

const STATE_STYLES: Record<IngestionState, string> = {
  RECEIVING:
    'border-blue-200 bg-blue-100 text-blue-800 dark:border-blue-800 dark:bg-blue-950/70 dark:text-blue-200',
  STAGED:
    'border-amber-200 bg-amber-100 text-amber-900 dark:border-amber-800 dark:bg-amber-950/70 dark:text-amber-200',
  COMMITTED:
    'border-emerald-200 bg-emerald-100 text-emerald-800 dark:border-emerald-800 dark:bg-emerald-950/70 dark:text-emerald-200',
  REJECTED:
    'border-red-200 bg-red-100 text-red-800 dark:border-red-800 dark:bg-red-950/70 dark:text-red-200',
  EXPIRED:
    'border-slate-200 bg-slate-100 text-slate-700 dark:border-slate-700 dark:bg-slate-800 dark:text-slate-200',
}

export function StateBadge({
  state,
  className,
}: {
  state: IngestionState
  className?: string
}) {
  return (
    <span
      className={cn(
        'inline-flex items-center rounded-full border px-2 py-0.5 text-[11px] font-semibold tracking-wide whitespace-nowrap',
        STATE_STYLES[state],
        className
      )}
    >
      {state}
    </span>
  )
}
