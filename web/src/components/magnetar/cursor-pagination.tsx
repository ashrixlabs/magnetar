import { ChevronLeft, ChevronRight } from 'lucide-react'
import { useI18n } from '@/context/i18n-provider'
import { Button } from '@/components/ui/button'

export function CursorPagination({
  hasPrev,
  hasNext,
  onPrev,
  onNext,
  isLoading = false,
}: {
  hasPrev: boolean
  hasNext: boolean
  onPrev: () => void
  onNext: () => void
  isLoading?: boolean
}) {
  const { t } = useI18n()
  if (!hasPrev && !hasNext) return null

  return (
    <div className='flex items-center justify-end gap-2 pt-3'>
      <Button
        type='button'
        variant='outline'
        size='sm'
        onClick={onPrev}
        disabled={!hasPrev || isLoading}
        className='gap-1'
      >
        <ChevronLeft className='size-4' />
        {t('previous')}
      </Button>
      <Button
        type='button'
        variant='outline'
        size='sm'
        onClick={onNext}
        disabled={!hasNext || isLoading}
        className='gap-1'
      >
        {t('next')}
        <ChevronRight className='size-4' />
      </Button>
    </div>
  )
}
