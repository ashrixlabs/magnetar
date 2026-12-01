import { useQueryClient } from '@tanstack/react-query'
import { LogOut, Search } from 'lucide-react'
import { retryLiveApi, useIsStaticDataActive } from '@/api'
import { useI18n } from '@/context/i18n-provider'
import { useSearch } from '@/context/search-provider'
import { useAuthStore } from '@/stores/auth-store'
import { cn } from '@/lib/utils'
import { LanguageSwitch } from '@/components/language-switch'
import { ThemeSwitch } from '@/components/theme-switch'
import { Button } from '@/components/ui/button'
import { SidebarTrigger } from '@/components/ui/sidebar'

type HeaderProps = React.HTMLAttributes<HTMLElement> & {
  title: string
}

export function Header({
  title,
  className,
  children,
  ...props
}: HeaderProps) {
  const { setOpen } = useSearch()
  const { t } = useI18n()
  const clearToken = useAuthStore((s) => s.clearToken)
  const isStaticData = useIsStaticDataActive()
  const queryClient = useQueryClient()

  return (
    <header
      className={cn(
        'sticky top-0 z-30 flex flex-wrap items-center justify-between gap-3 border-b border-border/60 bg-background/55 px-4 py-3 backdrop-blur-xl backdrop-saturate-150 supports-[backdrop-filter]:bg-background/40 sm:px-6',
        className
      )}
      {...props}
    >
      <div className='flex items-center gap-2.5'>
        <SidebarTrigger variant='ghost' className='md:hidden' />
        <h1 className='text-2xl font-semibold tracking-tight text-foreground'>
          {title}
        </h1>
        {isStaticData && (
          <button
            type='button'
            onClick={() => {
              retryLiveApi()
              void queryClient.invalidateQueries()
            }}
            title={t('staticDataTooltip')}
            className='rounded-full border border-amber-200 bg-amber-100 px-2 py-0.5 text-[11px] font-medium text-amber-900 transition-colors hover:bg-amber-200/70 dark:border-amber-800 dark:bg-amber-950/70 dark:text-amber-200'
          >
            {t('staticDataBadge')}
          </button>
        )}
      </div>
      <div className='flex flex-wrap items-center gap-2.5'>
        {children}
        <div className='flex items-center gap-1 border-s ps-2'>
          <Button
            type='button'
            variant='ghost'
            size='icon'
            onClick={() => setOpen(true)}
            aria-label={t('openCommandPalette')}
            title={t('commandPaletteTitle')}
            className='size-8 text-muted-foreground hover:text-foreground'
          >
            <Search className='size-4' />
          </Button>
          <LanguageSwitch />
          <ThemeSwitch />
          <Button
            type='button'
            variant='ghost'
            size='icon'
            onClick={clearToken}
            aria-label={t('clearAdminToken')}
            title={t('clearAdminTokenTitle')}
            className='size-8 text-muted-foreground hover:text-foreground'
          >
            <LogOut className='size-4' />
          </Button>
        </div>
      </div>
    </header>
  )
}
