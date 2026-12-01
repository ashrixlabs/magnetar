import { formatShortId } from '@/lib/format'
import { cn } from '@/lib/utils'
import { CopyButton } from './copy-button'

export function ShortId({
  value,
  label = 'ID',
  showCopy = true,
  className,
}: {
  value: string
  label?: string
  showCopy?: boolean
  className?: string
}) {
  const short = formatShortId(value)
  return (
    <span className={cn('inline-flex items-center gap-1 font-mono', className)}>
      <span title={value}>{short}</span>
      {showCopy && <CopyButton value={value} label={label} />}
    </span>
  )
}
