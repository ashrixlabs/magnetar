import { Link } from '@tanstack/react-router'
import { useI18n } from '@/context/i18n-provider'
import { useLayout } from '@/context/layout-provider'
import { type TranslationKey } from '@/lib/i18n'
import {
  MagnetarOrbitLogo,
  // MagnetarVortexBanner,
} from '@/components/magnetar/logo'
import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarHeader,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarRail,
  useSidebar,
} from '@/components/ui/sidebar'
import { sidebarData } from './data/sidebar-data'
import { NavGroup } from './nav-group'

const NAV_TITLE_KEYS: Record<string, TranslationKey> = {
  '/': 'navOverview',
  '/agents': 'navAgents',
  '/sessions': 'navSessions',
  '/versions': 'navVersions',
}

export function AppSidebar() {
  const { collapsible, variant } = useLayout()
  const { setOpenMobile } = useSidebar()
  const { t } = useI18n()

  const translatedGroups = sidebarData.navGroups.map((group) => ({
    ...group,
    items: group.items.map((item) => {
      if (item.url && NAV_TITLE_KEYS[item.url]) {
        return { ...item, title: t(NAV_TITLE_KEYS[item.url]) }
      }
      return item
    }),
  }))

  return (
    <Sidebar collapsible={collapsible} variant={variant}>
      <SidebarHeader className='px-3 pt-2 pb-2 border-b-2 mb-2'>
        <SidebarMenu>
          <SidebarMenuItem>
            <SidebarMenuButton
              size='lg'
              asChild
              className='h-auto px-2 py-1.5 mb-1 hover:bg-transparent active:bg-transparent'
            >
              <Link
                to='/'
                onClick={() => setOpenMobile(false)}
                className='flex items-center gap-3 text-lg font-bold tracking-tight text-foreground'
              >
                <MagnetarOrbitLogo
                  className='size-14 group-data-[collapsible=icon]:size-8'
                  alt={t('appName')}
                />
                <span className='truncate text-lg uppercase group-data-[collapsible=icon]:hidden'>
                  {t('appName')}
                </span>
              </Link>
            </SidebarMenuButton>
          </SidebarMenuItem>
        </SidebarMenu>
      </SidebarHeader>
      <SidebarContent>
        {translatedGroups.map((props, index) => (
          <NavGroup key={props.title ?? `group-${index}`} {...props} />
        ))}
      </SidebarContent>
      <SidebarFooter className='space-y-3 px-4 py-4'>
        {/* <MagnetarVortexBanner className='px-3 py-2.5 group-data-[collapsible=icon]:hidden' />
        <p className='text-xs text-muted-foreground group-data-[collapsible=icon]:hidden'>
          {t('sidebarFooter')}
        </p> */}
      </SidebarFooter>
      <SidebarRail />
    </Sidebar>
  )
}
