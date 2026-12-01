import { useMemo, useState } from 'react'
import { Link, useNavigate, useSearch } from '@tanstack/react-router'
import {
  type ColumnDef,
  flexRender,
  getCoreRowModel,
  useReactTable,
} from '@tanstack/react-table'
import { X } from 'lucide-react'
import { adminApi, type AgentListItem, type AgentStatus } from '@/api'
import { useLiveQuery } from '@/api/use-live-query'
import { useI18n } from '@/context/i18n-provider'
import { formatBytes, formatRelativeTime } from '@/lib/format'
import { cn } from '@/lib/utils'
import { Header } from '@/components/layout/header'
import { Main } from '@/components/layout/main'
import { CursorPagination } from '@/components/magnetar/cursor-pagination'
import { EmptyState } from '@/components/magnetar/empty-state'
import { ErrorBanner } from '@/components/magnetar/error-banner'
import { M5DisabledButton } from '@/components/magnetar/m5-disabled-button'
import { ShortId } from '@/components/magnetar/short-id'
import { StateBadge } from '@/components/magnetar/state-badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Skeleton } from '@/components/ui/skeleton'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'

function StatusDisplay({ status }: { status: AgentStatus }) {
  const { t } = useI18n()

  if (status === 'online') {
    return (
      <span className='inline-flex items-center gap-1.5 text-sm font-medium text-foreground'>
        <span aria-hidden='true' className='size-2 rounded-full bg-foreground' />
        {t('statusOnline')}
      </span>
    )
  }
  if (status === 'offline') {
    return (
      <span className='inline-flex items-center gap-1.5 text-sm text-foreground'>
        <span
          aria-hidden='true'
          className='size-2 rounded-full border border-foreground'
        />
        {t('statusOffline')}
      </span>
    )
  }
  return (
    <span className='inline-flex items-center gap-1.5 text-sm text-muted-foreground'>
      <span aria-hidden='true'>–</span>
      {t('statusSuspended')}
    </span>
  )
}

function SourceHealthBadge({
  health,
}: {
  health: 'healthy' | 'degraded' | 'offline'
}) {
  const { t } = useI18n()

  const styles = {
    healthy:
      'border-emerald-200 bg-emerald-100 text-emerald-800 dark:border-emerald-800 dark:bg-emerald-950/70 dark:text-emerald-200',
    degraded:
      'border-amber-200 bg-amber-100 text-amber-900 dark:border-amber-800 dark:bg-amber-950/70 dark:text-amber-200',
    offline:
      'border-red-200 bg-red-100 text-red-800 dark:border-red-800 dark:bg-red-950/70 dark:text-red-200',
  }[health]

  const label =
    health === 'healthy'
      ? t('healthHealthy')
      : health === 'degraded'
        ? t('healthDegraded')
        : t('healthOffline')

  return (
    <span
      className={cn(
        'inline-flex items-center rounded-full border px-2 py-0.5 text-[11px] font-semibold',
        styles
      )}
    >
      {label}
    </span>
  )
}

export function AgentsPage() {
  const search = useSearch({ from: '/_authenticated/agents' })
  const navigate = useNavigate({ from: '/agents' })
  const { language, t } = useI18n()
  const [cursorHistory, setCursorHistory] = useState<Array<string | undefined>>(
    []
  )

  const q = search.q ?? ''
  const incomplete = search.incomplete ?? false
  const cursor = search.cursor

  const agentsQuery = useLiveQuery({
    queryKey: ['agents', { q, incomplete, cursor }],
    queryFn: () =>
      adminApi.getAgents({
        q: q || undefined,
        incomplete: incomplete || undefined,
        cursor,
      }),
  })

  const items = agentsQuery.data?.items ?? []
  const selectedId = search.selected ?? items[0]?.id ?? ''

  const detailQuery = useLiveQuery({
    queryKey: ['agent', selectedId],
    queryFn: () => adminApi.getAgent(selectedId),
    enabled: Boolean(selectedId),
  })

  const selectAgent = (id: string) => {
    void navigate({
      search: (prev) => ({
        ...prev,
        selected: id,
      }),
    })
  }

  const columns = useMemo<ColumnDef<AgentListItem>[]>(
    () => [
      {
        accessorKey: 'name',
        header: t('colName'),
        cell: ({ row }) => (
          <button
            type='button'
            onClick={() => selectAgent(row.original.id)}
            className='text-start font-semibold text-foreground hover:underline focus-visible:underline focus-visible:outline-none'
          >
            {row.original.name}
          </button>
        ),
      },
      {
        accessorKey: 'status',
        header: t('colStatus'),
        cell: ({ row }) => <StatusDisplay status={row.original.status} />,
      },
      {
        accessorKey: 'last_seen',
        header: t('colLastSeen'),
        cell: ({ row }) => (
          <span className='tabular-nums'>
            {formatRelativeTime(row.original.last_seen, new Date(), language)}
          </span>
        ),
      },
      {
        accessorKey: 'sources_count',
        header: t('colSources'),
        cell: ({ row }) => (
          <span className='tabular-nums'>{row.original.sources_count}</span>
        ),
      },
      {
        accessorKey: 'queued',
        header: t('colQueued'),
        cell: ({ row }) => (
          <span className='tabular-nums'>
            {row.original.queued ?? '—'}
          </span>
        ),
      },
      {
        accessorKey: 'active',
        header: t('colActive'),
        cell: ({ row }) => (
          <span className='tabular-nums'>
            {row.original.active ?? '—'}
          </span>
        ),
      },
      {
        id: 'last_scan',
        header: t('colLastScan'),
        cell: ({ row }) => {
          const agent = row.original
          if (agent.last_scan_completeness === 'incomplete') {
            return (
              <span className='inline-flex items-center rounded-full border border-amber-200 bg-amber-100 px-2 py-0.5 text-[11px] font-semibold text-amber-900 dark:border-amber-800 dark:bg-amber-950/70 dark:text-amber-200'>
                {t('scanIncomplete')}
              </span>
            )
          }
          if (
            agent.last_scan_completeness === 'none' ||
            !agent.last_scan_at
          ) {
            return <span className='text-muted-foreground'>—</span>
          }
          return (
            <span className='tabular-nums'>
              {t('scanComplete')} ·{' '}
              {formatRelativeTime(agent.last_scan_at, new Date(), language)}
            </span>
          )
        },
      },
    ],
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [language]
  )

  const table = useReactTable({
    data: items,
    columns,
    getCoreRowModel: getCoreRowModel(),
  })

  const clearFilters = () => {
    setCursorHistory([])
    void navigate({
      search: {},
    })
  }

  return (
    <>
      <Header title={t('navAgents')}>
        <Input
          id='search-agents'
          type='search'
          aria-label={t('searchAgents')}
          placeholder={t('searchAgents')}
          value={q}
          onChange={(e) => {
            const nextQ = e.target.value || undefined
            setCursorHistory([])
            void navigate({
              replace: true,
              search: (prev) => ({
                ...prev,
                q: nextQ,
                cursor: undefined,
              }),
            })
          }}
          className='h-8 w-48 sm:w-56'
        />
        <M5DisabledButton>{t('newAgent')}</M5DisabledButton>
      </Header>

      <Main className='space-y-4'>
        {incomplete && (
          <div className='flex items-center gap-2'>
            <span className='inline-flex items-center gap-1.5 rounded-full border border-amber-200 bg-amber-100 px-2.5 py-0.5 text-xs font-medium text-amber-900 dark:border-amber-800 dark:bg-amber-950/70 dark:text-amber-200'>
              {t('filterIncompleteScans')}
              <Button
                type='button'
                variant='ghost'
                size='icon'
                aria-label={t('clearIncompleteFilter')}
                onClick={() => {
                  setCursorHistory([])
                  void navigate({
                    search: (prev) => ({
                      ...prev,
                      incomplete: undefined,
                      cursor: undefined,
                    }),
                  })
                }}
                className='size-4 rounded-full p-0 hover:bg-amber-200/60 dark:hover:bg-amber-900/60'
              >
                <X className='size-3' />
              </Button>
            </span>
          </div>
        )}

        {agentsQuery.error && (
          <ErrorBanner
            message={agentsQuery.error.message}
            onRetry={() => void agentsQuery.refetch()}
          />
        )}

        <div className='grid grid-cols-1 items-start gap-4 lg:grid-cols-12'>
          {/* Agents Table */}
          <div className='lg:col-span-8'>
            {agentsQuery.isPending ? (
              <Skeleton className='h-72 w-full rounded-xl' />
            ) : items.length === 0 ? (
              <EmptyState
                title={t('noAgentsTitle')}
                description={t('noAgentsDesc')}
                onClearFilters={q || incomplete ? clearFilters : undefined}
              />
            ) : (
              <Card className='py-0 shadow-xs'>
                <CardContent className='p-0'>
                  <Table>
                    <TableHeader>
                      {table.getHeaderGroups().map((headerGroup) => (
                        <TableRow key={headerGroup.id}>
                          {headerGroup.headers.map((header) => (
                            <TableHead
                              key={header.id}
                              className='px-4 text-xs font-medium text-muted-foreground'
                            >
                              {flexRender(
                                header.column.columnDef.header,
                                header.getContext()
                              )}
                            </TableHead>
                          ))}
                        </TableRow>
                      ))}
                    </TableHeader>
                    <TableBody>
                      {table.getRowModel().rows.map((row) => {
                        const isSelected = row.original.id === selectedId
                        return (
                          <TableRow
                            key={row.id}
                            data-state={isSelected ? 'selected' : undefined}
                            onClick={() => selectAgent(row.original.id)}
                            className={cn(
                              'cursor-pointer',
                              isSelected &&
                                'bg-blue-50/70 hover:bg-blue-50/90 dark:bg-blue-950/30 dark:hover:bg-blue-950/40'
                            )}
                          >
                            {row.getVisibleCells().map((cell) => (
                              <TableCell key={cell.id} className='px-4 py-3'>
                                {flexRender(
                                  cell.column.columnDef.cell,
                                  cell.getContext()
                                )}
                              </TableCell>
                            ))}
                          </TableRow>
                        )
                      })}
                    </TableBody>
                  </Table>
                  <div className='border-t px-4 py-3 text-xs text-muted-foreground'>
                    {t('agentsHeartbeatNote')}
                  </div>
                </CardContent>
              </Card>
            )}

            <CursorPagination
              hasPrev={cursorHistory.length > 0}
              hasNext={Boolean(agentsQuery.data?.next_cursor)}
              isLoading={agentsQuery.isFetching}
              onPrev={() => {
                const prevCursor = cursorHistory[cursorHistory.length - 1]
                setCursorHistory((hist) => hist.slice(0, -1))
                void navigate({
                  search: (prev) => ({
                    ...prev,
                    cursor: prevCursor,
                  }),
                })
              }}
              onNext={() => {
                const nextCursor = agentsQuery.data?.next_cursor
                if (!nextCursor) return
                setCursorHistory((hist) => [...hist, cursor])
                void navigate({
                  search: (prev) => ({
                    ...prev,
                    cursor: nextCursor,
                  }),
                })
              }}
            />
          </div>

          {/* Agent Detail Panel */}
          <div className='lg:col-span-4'>
            {selectedId ? (
              detailQuery.error ? (
                <ErrorBanner
                  title={t('failedLoadAgent')}
                  message={detailQuery.error.message}
                  onRetry={() => void detailQuery.refetch()}
                />
              ) : detailQuery.isPending || !detailQuery.data ? (
                <Skeleton className='h-80 w-full rounded-xl' />
              ) : (
                <Card className='shadow-xs'>
                  <CardHeader className='pb-3'>
                    <CardTitle className='text-base font-semibold'>
                      {detailQuery.data.name}
                    </CardTitle>
                    <p className='flex flex-wrap items-center gap-1 text-xs text-muted-foreground'>
                      <span>{t('credentialLabel')}</span>
                      <ShortId
                        value={detailQuery.data.credential_id}
                        label={t('credentialLabel')}
                      />
                      <span>
                        · {t('createdLabel')}{' '}
                        {detailQuery.data.credential_created_at}
                      </span>
                    </p>
                  </CardHeader>
                  <CardContent className='space-y-5'>
                    <div className='space-y-2'>
                      <h2 className='text-xs font-semibold text-foreground'>
                        {t('sourcesTitle')}
                      </h2>
                      <ul className='divide-y rounded-md border'>
                        {detailQuery.data.sources.map((src) => (
                          <li
                            key={src.path}
                            className='flex items-center justify-between gap-2 px-3 py-2 text-xs'
                          >
                            <span className='font-mono text-foreground'>
                              {src.path}
                            </span>
                            <SourceHealthBadge health={src.health} />
                          </li>
                        ))}
                      </ul>
                    </div>

                    <div className='space-y-2'>
                      <h2 className='text-xs font-semibold text-foreground'>
                        {t('recentSessionsTitle')}
                      </h2>
                      {detailQuery.data.recent_sessions.length === 0 ? (
                        <p className='text-xs text-muted-foreground'>
                          {t('noRecentSessions')}
                        </p>
                      ) : (
                        <ul className='divide-y rounded-md border'>
                          {detailQuery.data.recent_sessions.map((sess) => (
                            <li
                              key={sess.id}
                              className='flex items-center justify-between gap-2 px-3 py-2 text-xs'
                            >
                              <div className='min-w-0'>
                                <Link
                                  to='/sessions'
                                  search={{ selected: sess.id }}
                                  className='block truncate font-medium text-foreground underline-offset-4 hover:underline'
                                >
                                  {sess.path}
                                </Link>
                                <span className='text-[11px] text-muted-foreground'>
                                  {formatBytes(sess.size_bytes)} ·{' '}
                                  {formatRelativeTime(
                                    sess.updated_at,
                                    new Date(),
                                    language
                                  )}
                                </span>
                              </div>
                              <StateBadge state={sess.state} />
                            </li>
                          ))}
                        </ul>
                      )}
                    </div>

                    <div className='space-y-2'>
                      <h2 className='text-xs font-semibold text-foreground'>
                        {t('actionsTitle')}
                      </h2>
                      <div className='flex flex-wrap gap-2'>
                        <M5DisabledButton>{t('actionSuspend')}</M5DisabledButton>
                        <M5DisabledButton>
                          {t('actionRotateCredential')}
                        </M5DisabledButton>
                        <M5DisabledButton className='border-red-200 text-red-700 dark:border-red-900 dark:text-red-300'>
                          {t('actionRevoke')}
                        </M5DisabledButton>
                      </div>
                    </div>

                    <div className='space-y-1.5 border-t pt-4'>
                      <div className='flex items-center gap-2'>
                        <h2 className='text-xs font-semibold text-foreground'>
                          {t('newAgentFlowTitle')}
                        </h2>
                        <span className='rounded bg-muted px-1.5 py-0.5 text-[10px] font-semibold text-muted-foreground'>
                          M5
                        </span>
                      </div>
                      <ol className='list-inside list-decimal space-y-1 text-xs text-muted-foreground'>
                        <li>{t('newAgentStep1')}</li>
                        <li>{t('newAgentStep2')}</li>
                        <li>{t('newAgentStep3')}</li>
                      </ol>
                    </div>
                  </CardContent>
                </Card>
              )
            ) : (
              <Card className='shadow-xs'>
                <CardContent className='py-10 text-center text-xs text-muted-foreground'>
                  {t('selectAgentPrompt')}
                </CardContent>
              </Card>
            )}
          </div>
        </div>
      </Main>
    </>
  )
}
