import {
  Activity,
  FileArchive,
  LayoutDashboard,
  Server,
} from 'lucide-react'
import { type SidebarData } from '../types'

export const sidebarData: SidebarData = {
  navGroups: [
    {
      items: [
        {
          title: 'Overview',
          url: '/',
          icon: LayoutDashboard,
        },
        {
          title: 'Agents',
          url: '/agents',
          icon: Server,
        },
        {
          title: 'Sessions',
          url: '/sessions',
          icon: Activity,
        },
        {
          title: 'Versions',
          url: '/versions',
          icon: FileArchive,
        },
      ],
    },
  ],
}
