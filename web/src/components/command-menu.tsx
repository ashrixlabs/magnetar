import React from 'react'
import { useNavigate } from '@tanstack/react-router'
import { ArrowRight, Languages, Laptop, Moon, Sun } from 'lucide-react'
import { useI18n } from '@/context/i18n-provider'
import { useSearch } from '@/context/search-provider'
import { useTheme } from '@/context/theme-provider'
import { type TranslationKey } from '@/lib/i18n'
import {
  CommandDialog,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
  CommandSeparator,
} from '@/components/ui/command'
import { sidebarData } from './layout/data/sidebar-data'
import { ScrollArea } from './ui/scroll-area'

const NAV_TITLE_KEYS: Record<string, TranslationKey> = {
  '/': 'navOverview',
  '/agents': 'navAgents',
  '/sessions': 'navSessions',
  '/versions': 'navVersions',
}

export function CommandMenu() {
  const navigate = useNavigate()
  const { setTheme } = useTheme()
  const { setLanguage, t } = useI18n()
  const { open, setOpen } = useSearch()

  const runCommand = React.useCallback(
    (command: () => unknown) => {
      setOpen(false)
      command()
    },
    [setOpen]
  )

  return (
    <CommandDialog modal open={open} onOpenChange={setOpen}>
      <CommandInput placeholder={t('commandPlaceholder')} />
      <CommandList>
        <ScrollArea type='hover' className='h-72 pe-1'>
          <CommandEmpty>{t('commandNoResults')}</CommandEmpty>
          <CommandGroup heading={t('commandNavigation')}>
            {sidebarData.navGroups.flatMap((group) =>
              group.items.map((navItem) => {
                if (!navItem.url) return null
                const targetUrl = navItem.url
                const title = NAV_TITLE_KEYS[targetUrl]
                  ? t(NAV_TITLE_KEYS[targetUrl])
                  : navItem.title
                return (
                  <CommandItem
                    key={targetUrl}
                    value={title}
                    onSelect={() => {
                      runCommand(() => navigate({ to: targetUrl }))
                    }}
                  >
                    <div className='flex size-4 items-center justify-center'>
                      <ArrowRight className='size-3 text-muted-foreground' />
                    </div>
                    <span>{title}</span>
                  </CommandItem>
                )
              })
            )}
          </CommandGroup>
          <CommandSeparator />
          <CommandGroup heading={t('commandTheme')}>
            <CommandItem onSelect={() => runCommand(() => setTheme('light'))}>
              <Sun className='size-4' /> <span>{t('themeLight')}</span>
            </CommandItem>
            <CommandItem onSelect={() => runCommand(() => setTheme('dark'))}>
              <Moon className='size-4' /> <span>{t('themeDark')}</span>
            </CommandItem>
            <CommandItem onSelect={() => runCommand(() => setTheme('system'))}>
              <Laptop className='size-4' /> <span>{t('themeSystem')}</span>
            </CommandItem>
          </CommandGroup>
          <CommandSeparator />
          <CommandGroup heading={t('commandLanguage')}>
            <CommandItem onSelect={() => runCommand(() => setLanguage('en'))}>
              <Languages className='size-4' /> <span>{t('english')}</span>
            </CommandItem>
            <CommandItem onSelect={() => runCommand(() => setLanguage('fr'))}>
              <Languages className='size-4' /> <span>{t('french')}</span>
            </CommandItem>
          </CommandGroup>
        </ScrollArea>
      </CommandList>
    </CommandDialog>
  )
}
