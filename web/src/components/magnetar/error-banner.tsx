import { AlertCircle, RefreshCw } from 'lucide-react'
import { useI18n } from '@/context/i18n-provider'
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'

export function ErrorBanner({
  title,
  message,
  onRetry,
}: {
  title?: string
  message: string
  onRetry: () => void
}) {
  const { t } = useI18n()

  return (
    <Alert variant='destructive' className='flex items-start justify-between gap-4'>
      <div className='flex items-start gap-3'>
        <AlertCircle className='mt-0.5 size-4 shrink-0' />
        <div>
          <AlertTitle>{title ?? t('apiUnreachableTitle')}</AlertTitle>
          <AlertDescription>{message}</AlertDescription>
        </div>
      </div>
      <Button
        type='button'
        variant='outline'
        size='sm'
        onClick={onRetry}
        className='shrink-0 gap-1.5 border-destructive/40 text-destructive hover:bg-destructive/10'
      >
        <RefreshCw className='size-3.5' />
        {t('retry')}
      </Button>
    </Alert>
  )
}
