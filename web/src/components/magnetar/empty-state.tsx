import { Inbox } from 'lucide-react'
import { useI18n } from '@/context/i18n-provider'
import { Button } from '@/components/ui/button'

export function EmptyState({
  title,
  description,
  onClearFilters,
}: {
  title: string
  description: string
  onClearFilters?: () => void
}) {
  const { t } = useI18n()

  return (
    <div className='flex flex-col items-center justify-center rounded-lg border border-dashed bg-card px-6 py-12 text-center'>
      <Inbox className='mb-3 size-8 text-muted-foreground' aria-hidden='true' />
      <p className='text-sm font-semibold text-foreground'>{title}</p>
      <p className='mt-1 max-w-sm text-xs text-muted-foreground'>{description}</p>
      {onClearFilters && (
        <Button
          type='button'
          variant='outline'
          size='sm'
          onClick={onClearFilters}
          className='mt-4'
        >
          {t('clearFilters')}
        </Button>
      )}
    </div>
  )
}
