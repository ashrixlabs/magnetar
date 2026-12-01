import * as React from 'react'
import { cn } from '@/lib/utils'

function Progress({
  className,
  value = 0,
  indicatorClassName,
  ...props
}: React.ComponentProps<'div'> & {
  value?: number
  indicatorClassName?: string
}) {
  const clamped = Math.min(100, Math.max(0, value))

  return (
    <div
      role='progressbar'
      aria-valuenow={clamped}
      aria-valuemin={0}
      aria-valuemax={100}
      data-slot='progress'
      className={cn(
        'relative h-2 w-full overflow-hidden rounded-full bg-secondary',
        className
      )}
      {...props}
    >
      <div
        data-slot='progress-indicator'
        className={cn(
          'h-full rounded-full bg-primary transition-all',
          indicatorClassName
        )}
        style={{ width: `${clamped}%` }}
      />
    </div>
  )
}

export { Progress }
