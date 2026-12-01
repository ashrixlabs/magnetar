import { useEffect, useState } from 'react'
import { useSecondsSince } from '@/api/use-live-query'
import { useI18n } from '@/context/i18n-provider'
import { formatDuration } from '@/lib/format'
import { cn } from '@/lib/utils'

export function LiveIndicator({
  dataUpdatedAt,
  isError = false,
  className,
}: {
  dataUpdatedAt: number
  isError?: boolean
  className?: string
}) {
  const { language, t } = useI18n()
  const [isHidden, setIsHidden] = useState(
    typeof document !== 'undefined' ? document.hidden : false
  )
  const secondsAgo = useSecondsSince(dataUpdatedAt)

  useEffect(() => {
    const onVisibility = () => setIsHidden(document.hidden)
    document.addEventListener('visibilitychange', onVisibility)
    return () => document.removeEventListener('visibilitychange', onVisibility)
  }, [])

  const dur = formatDuration(secondsAgo, language)
  const relative = language === 'fr' ? `il y a ${dur}` : `${dur} ago`

  const statusText = isError
    ? t('livePausedError')
    : isHidden
      ? t('livePausedHidden')
      : t('liveUpdated', { time: relative })

  return (
    <span
      aria-live='polite'
      className={cn(
        'inline-flex items-center gap-1.5 text-xs font-medium whitespace-nowrap',
        isError
          ? 'text-red-700 dark:text-red-300'
          : isHidden
            ? 'text-muted-foreground'
            : 'text-emerald-700 dark:text-emerald-300',
        className
      )}
    >
      <span
        aria-hidden='true'
        className={cn(
          'size-2 rounded-full',
          isError
            ? 'bg-red-600 dark:bg-red-400'
            : isHidden
              ? 'bg-muted-foreground'
              : 'bg-emerald-600 dark:bg-emerald-400'
        )}
      />
      <span>{statusText}</span>
    </span>
  )
}
