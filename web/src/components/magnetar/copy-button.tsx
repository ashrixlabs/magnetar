import { useState } from 'react'
import { Check, Copy } from 'lucide-react'
import { toast } from 'sonner'
import { useI18n } from '@/context/i18n-provider'
import { cn } from '@/lib/utils'
import { Button } from '@/components/ui/button'

export function CopyButton({
  value,
  label,
  children,
  variant = 'ghost',
  size = 'icon',
  className,
}: {
  value: string
  label: string
  children?: React.ReactNode
  variant?: React.ComponentProps<typeof Button>['variant']
  size?: React.ComponentProps<typeof Button>['size']
  className?: string
}) {
  const [copied, setCopied] = useState(false)
  const { t } = useI18n()

  const handleCopy = async (e: React.MouseEvent) => {
    e.stopPropagation()
    try {
      await navigator.clipboard.writeText(value)
      setCopied(true)
      toast.success(t('copiedToast', { label }))
      window.setTimeout(() => setCopied(false), 1500)
    } catch {
      toast.error(t('copyFailedToast', { label }))
    }
  }

  return (
    <Button
      type='button'
      variant={variant}
      size={size}
      onClick={handleCopy}
      aria-label={children ? undefined : t('copyLabel', { label })}
      title={t('copyLabel', { label })}
      className={cn(
        !children && 'size-6 text-muted-foreground hover:text-foreground',
        className
      )}
    >
      {copied ? (
        <Check className='size-3.5 text-emerald-600 dark:text-emerald-400' />
      ) : (
        <Copy className='size-3.5' />
      )}
      {children}
    </Button>
  )
}
