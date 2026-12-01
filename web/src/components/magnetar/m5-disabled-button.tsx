import { useI18n } from '@/context/i18n-provider'
import { cn } from '@/lib/utils'
import { Button } from '@/components/ui/button'
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip'

export function M5DisabledButton({
  children,
  tag = 'M5',
  tooltip,
  variant = 'outline',
  size = 'sm',
  className,
}: {
  children: React.ReactNode
  tag?: string
  tooltip?: string
  variant?: React.ComponentProps<typeof Button>['variant']
  size?: React.ComponentProps<typeof Button>['size']
  className?: string
}) {
  const { t } = useI18n()

  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <span tabIndex={0} className='inline-flex cursor-not-allowed'>
          <Button
            type='button'
            variant={variant}
            size={size}
            disabled
            className={cn('pointer-events-none gap-1.5', className)}
          >
            <span>{children}</span>
            <span className='rounded bg-muted px-1.5 py-0.5 text-[10px] font-semibold text-muted-foreground'>
              {tag}
            </span>
          </Button>
        </span>
      </TooltipTrigger>
      <TooltipContent>{tooltip ?? t('controlPlaneTooltip')}</TooltipContent>
    </Tooltip>
  )
}
