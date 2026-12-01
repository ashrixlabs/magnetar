import { useMemo, useState } from 'react'
import { useNavigate, useSearch } from '@tanstack/react-router'
import {
  type ColumnDef,
  flexRender,
  getCoreRowModel,
  useReactTable,
} from '@tanstack/react-table'
import { X } from 'lucide-react'
import {
  adminApi,
  type IngestionState,
  type SessionDetailResponse,
  type SessionListItem,
} from '@/api'
import { useLiveQuery } from '@/api/use-live-query'
import { useI18n } from '@/context/i18n-provider'
import {
  formatBytes,
  formatDuration,
  formatShortId,
  formatTimeShort,
} from '@/lib/format'
import { cn } from '@/lib/utils'
import { useIsMobile } from '@/hooks/use-mobile'
import { Header } from '@/components/layout/header'
import { Main } from '@/components/layout/main'
import { CopyButton } from '@/components/magnetar/copy-button'
import { CursorPagination } from '@/components/magnetar/cursor-pagination'
import { EmptyState } from '@/components/magnetar/empty-state'
import { ErrorBanner } from '@/components/magnetar/error-banner'
import { LiveIndicator } from '@/components/magnetar/live-indicator'
import { M5DisabledButton } from '@/components/magnetar/m5-disabled-button'
import { ShortId } from '@/components/magnetar/short-id'
import { StateBadge } from '@/components/magnetar/state-badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { Progress } from '@/components/ui/progress'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet'
import { Skeleton } from '@/components/ui/skeleton'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'

const ALL_STATES: IngestionState[] = [
  'RECEIVING',
  'STAGED',
  'COMMITTED',
  'REJECTED',
  'EXPIRED',
]

function SessionDetailBody({
  detail,
}: {
  detail: SessionDetailResponse
}) {
  const { t } = useI18n()

  return (
    <div className='space-y-4'>
      <div className='flex flex-wrap items-center gap-x-1.5 gap-y-1 text-xs text-muted-foreground'>
        <span>{detail.agent_name}</span>
        <span>·</span>
        <span>{formatBytes(detail.size_bytes)}</span>
        <span>·</span>
        <span>SHA-256</span>
        <ShortId value={detail.expected_sha256} label='SHA-256' />
        <span>·</span>
        <span>
          {t('attemptsLabel')} {detail.attempts}
        </span>
      </div>

      <div className='space-y-2.5'>
        {detail.timeline.map((event) => (
          <div key={event.id} className='flex items-start gap-2 text-xs'>
            {event.status === 'failed' && (
              <span className='shrink-0 rounded-full border border-red-200 bg-red-100 px-2 py-0.5 text-[10px] font-semibold text-red-800 dark:border-red-800 dark:bg-red-950/70 dark:text-red-200'>
                {t('timelineFailed')}
              </span>
            )}
            <span className='shrink-0 font-mono text-muted-foreground tabular-nums'>
              {formatTimeShort(event.timestamp)}
            </span>
            <span
              className={cn(
                'leading-relaxed text-foreground',
                event.status === 'failed' && 'font-medium'
              )}
            >
              {event.message}
            </span>
          </div>
        ))}
      </div>

      {detail.last_error && (
        <div className='rounded-md border border-red-200 bg-red-50/70 px-3 py-2 text-xs text-red-900 dark:border-red-900 dark:bg-red-950/30 dark:text-red-200'>
          <span className='font-semibold'>{t('lastErrorLabel')} </span>
          <span>{detail.last_error}</span>
        </div>
      )}

      {detail.next_retry_at && (
        <p className='text-xs text-muted-foreground'>
          {t('nextRetryLabel')} {formatTimeShort(detail.next_retry_at)}
        </p>
      )}

      <div className='flex flex-wrap items-center gap-2 pt-1'>
        <M5DisabledButton>{t('actionRetryNow')}</M5DisabledButton>
        <M5DisabledButton>{t('actionCancel')}</M5DisabledButton>
        <CopyButton
          value={`session=${detail.id}\nsha256=${detail.expected_sha256}`}
          label='IDs'
          variant='outline'
          size='sm'
          className='gap-1.5 text-xs'
        >
          {t('actionCopyIds')}
        </CopyButton>
      </div>
    </div>
  )
}

export function SessionsPage() {
  const search = useSearch({ from: '/_authenticated/sessions' })
  const navigate = useNavigate({ from: '/sessions' })
  const isMobile = useIsMobile()
  const { language, t } = useI18n()
  const [cursorHistory, setCursorHistory] = useState<Array<string | undefined>>(
    []
  )

  const stateFilter = search.state
  const agentFilter = search.agent ?? ''
  const q = search.q ?? ''
  const stuckOnly = search.stuck ?? false
  const selectedId = search.selected ?? ''
  const cursor = search.cursor

  const sessionsQuery = useLiveQuery({
    queryKey: [
      'sessions',
      { state: stateFilter, agent: agentFilter, q, stuck: stuckOnly, cursor },
    ],
    queryFn: () =>
      adminApi.getSessions({
        state: stateFilter,
        agent: agentFilter || undefined,
        q: q || undefined,
        stuck: stuckOnly || undefined,
        cursor,
      }),
    live: true,
  })

  const agentsQuery = useLiveQuery({
    queryKey: ['agents', 'filter-options'],
    queryFn: () => adminApi.getAgents(),
  })

  const detailQuery = useLiveQuery({
    queryKey: ['session', selectedId],
    queryFn: () => adminApi.getSession(selectedId),
    enabled: Boolean(selectedId),
    live: true,
  })

  const selectSession = (id: string | undefined) => {
    void navigate({
      search: (prev) => ({
        ...prev,
        selected: id,
      }),
    })
  }

  const columns = useMemo<ColumnDef<SessionListItem>[]>(
    () => [
      {
        accessorKey: 'id',
        header: t('colSession'),
        cell: ({ row }) => (
          <button
            type='button'
            onClick={() => selectSession(row.original.id)}
            className='font-mono text-xs font-medium text-foreground hover:underline focus-visible:underline focus-visible:outline-none'
          >
            {formatShortId(row.original.id)}
          </button>
        ),
      },
      {
        accessorKey: 'agent_name',
        header: t('colAgent'),
      },
      {
        accessorKey: 'path',
        header: t('colPath'),
        cell: ({ row }) => (
          <span className='font-medium text-foreground'>
            {row.original.path}
          </span>
        ),
      },
      {
        accessorKey: 'size_bytes',
        header: t('colSize'),
        cell: ({ row }) => (
          <span className='tabular-nums'>
            {formatBytes(row.original.size_bytes)}
          </span>
        ),
      },
      {
        accessorKey: 'progress_percent',
        header: t('colProgress'),
        cell: ({ row }) => {
          const pct = row.original.progress_percent
          if (pct === null) {
            return <span className='text-muted-foreground'>—</span>
          }
          const isCommitted = row.original.state === 'COMMITTED'
          return (
            <div className='flex items-center gap-2'>
              <Progress
                value={pct}
                aria-label={`${t('colProgress')} ${pct}%`}
                className='h-1.5 w-20'
                indicatorClassName={
                  isCommitted ? 'bg-emerald-600' : 'bg-blue-600'
                }
              />
              <span className='text-xs text-muted-foreground tabular-nums'>
                {pct}%
              </span>
            </div>
          )
        },
      },
      {
        accessorKey: 'state',
        header: t('colState'),
        cell: ({ row }) => (
          <div className='flex items-center gap-1.5'>
            <StateBadge state={row.original.state} />
            {row.original.stuck && (
              <span className='text-xs text-muted-foreground'>
                {t('tagStuck')}
              </span>
            )}
            {!row.original.stuck && row.original.idle && (
              <span className='text-xs text-muted-foreground'>
                {t('tagIdle')}
              </span>
            )}
          </div>
        ),
      },
      {
        accessorKey: 'age_seconds',
        header: t('colAge'),
        cell: ({ row }) => (
          <span className='tabular-nums'>
            {formatDuration(row.original.age_seconds, language)}
          </span>
        ),
      },
    ],
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [language]
  )

  const items = sessionsQuery.data?.items ?? []

  const table = useReactTable({
    data: items,
    columns,
    getCoreRowModel: getCoreRowModel(),
  })

  const clearFilters = () => {
    setCursorHistory([])
    void navigate({
      search: selectedId ? { selected: selectedId } : {},
    })
  }

  const hasFilters = Boolean(stateFilter || agentFilter || q || stuckOnly)
  const agentOptions = agentsQuery.data?.items ?? []

  return (
    <>
      <Header title={t('navSessions')}>
        <LiveIndicator
          dataUpdatedAt={sessionsQuery.dataUpdatedAt}
          isError={Boolean(sessionsQuery.error)}
        />
      </Header>

      <Main className='space-y-4'>
        {/* Filter Bar */}
        <div className='flex flex-wrap items-center gap-2.5'>
          <div className='flex items-center gap-2'>
            <Label
              htmlFor='sessions-state-filter'
              className='text-xs font-normal text-muted-foreground'
            >
              {t('filterState')}
            </Label>
            <Select
              value={stateFilter ?? 'ALL'}
              onValueChange={(value) => {
                setCursorHistory([])
                void navigate({
                  search: (prev) => ({
                    ...prev,
                    state:
                      value === 'ALL' ? undefined : (value as IngestionState),
                    cursor: undefined,
                  }),
                })
              }}
            >
              <SelectTrigger
                id='sessions-state-filter'
                className='h-8 w-[132px] text-xs'
              >
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value='ALL'>{t('filterAll')}</SelectItem>
                {ALL_STATES.map((s) => (
                  <SelectItem key={s} value={s}>
                    {s}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>

          <div className='flex items-center gap-2'>
            <Label
              htmlFor='sessions-agent-filter'
              className='text-xs font-normal text-muted-foreground'
            >
              {t('filterAgent')}
            </Label>
            <Select
              value={agentFilter || 'ALL'}
              onValueChange={(value) => {
                setCursorHistory([])
                void navigate({
                  search: (prev) => ({
                    ...prev,
                    agent: value === 'ALL' ? undefined : value,
                    cursor: undefined,
                  }),
                })
              }}
            >
              <SelectTrigger
                id='sessions-agent-filter'
                className='h-8 w-[132px] text-xs'
              >
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value='ALL'>{t('filterAll')}</SelectItem>
                {agentOptions.map((a) => (
                  <SelectItem key={a.id} value={a.name}>
                    {a.name}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>

          <div className='flex items-center gap-2'>
            <Label
              htmlFor='sessions-path-search'
              className='text-xs font-normal text-muted-foreground'
            >
              {t('filterSearch')}
            </Label>
            <Input
              id='sessions-path-search'
              type='search'
              placeholder={t('pathPrefixPlaceholder')}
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
              className='h-8 w-44 sm:w-52'
            />
          </div>

          <Button
            type='button'
            variant={stuckOnly ? 'default' : 'outline'}
            size='sm'
            aria-pressed={stuckOnly}
            onClick={() => {
              setCursorHistory([])
              void navigate({
                search: (prev) => ({
                  ...prev,
                  stuck: stuckOnly ? undefined : true,
                  cursor: undefined,
                }),
              })
            }}
            className='h-8 text-xs'
          >
            {t('quickStuck')}
          </Button>

          <Button
            type='button'
            variant={stateFilter === 'REJECTED' ? 'default' : 'outline'}
            size='sm'
            aria-pressed={stateFilter === 'REJECTED'}
            onClick={() => {
              setCursorHistory([])
              void navigate({
                search: (prev) => ({
                  ...prev,
                  state: stateFilter === 'REJECTED' ? undefined : 'REJECTED',
                  cursor: undefined,
                }),
              })
            }}
            className='h-8 text-xs'
          >
            {t('quickRejected')}
          </Button>
        </div>

        {sessionsQuery.error && (
          <ErrorBanner
            message={sessionsQuery.error.message}
            onRetry={() => void sessionsQuery.refetch()}
          />
        )}

        <div className='grid grid-cols-1 items-start gap-4 lg:grid-cols-12'>
          <div
            className={
              selectedId && !isMobile ? 'lg:col-span-8' : 'lg:col-span-12'
            }
          >
            {sessionsQuery.isPending ? (
              <Skeleton className='h-80 w-full rounded-xl' />
            ) : items.length === 0 ? (
              <EmptyState
                title={t('noSessionsTitle')}
                description={t('noSessionsDesc')}
                onClearFilters={hasFilters ? clearFilters : undefined}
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
                            onClick={() => selectSession(row.original.id)}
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
                </CardContent>
              </Card>
            )}

            <CursorPagination
              hasPrev={cursorHistory.length > 0}
              hasNext={Boolean(sessionsQuery.data?.next_cursor)}
              isLoading={sessionsQuery.isFetching}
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
                const nextCursor = sessionsQuery.data?.next_cursor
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

          {/* Desktop docked side panel */}
          {selectedId && !isMobile && (
            <div className='lg:col-span-4'>
              {detailQuery.error ? (
                <ErrorBanner
                  title={t('failedLoadSession')}
                  message={detailQuery.error.message}
                  onRetry={() => void detailQuery.refetch()}
                />
              ) : detailQuery.isPending || !detailQuery.data ? (
                <Skeleton className='h-72 w-full rounded-xl' />
              ) : (
                <Card className='shadow-xs'>
                  <CardHeader className='flex flex-row items-start justify-between gap-2 pb-2'>
                    <CardTitle className='text-sm font-semibold'>
                      {t('sessionTitle', {
                        id: formatShortId(detailQuery.data.id),
                        path: detailQuery.data.path,
                      })}
                    </CardTitle>
                    <Button
                      type='button'
                      variant='ghost'
                      size='icon'
                      aria-label={t('closeSessionDetails')}
                      onClick={() => selectSession(undefined)}
                      className='size-6 shrink-0 text-muted-foreground hover:text-foreground'
                    >
                      <X className='size-3.5' />
                    </Button>
                  </CardHeader>
                  <CardContent>
                    <SessionDetailBody detail={detailQuery.data} />
                  </CardContent>
                </Card>
              )}
            </div>
          )}
        </div>

        {/* Mobile / tablet side sheet */}
        {isMobile && (
          <Sheet
            open={Boolean(selectedId)}
            onOpenChange={(open) => {
              if (!open) selectSession(undefined)
            }}
          >
            <SheetContent side='right' className='w-full sm:max-w-md'>
              <SheetHeader>
                <SheetTitle className='text-sm font-semibold'>
                  {detailQuery.data
                    ? t('sessionTitle', {
                        id: formatShortId(detailQuery.data.id),
                        path: detailQuery.data.path,
                      })
                    : `Session ${formatShortId(selectedId)}`}
                </SheetTitle>
                <SheetDescription className='sr-only'>
                  {t('navSessions')}
                </SheetDescription>
              </SheetHeader>
              <div className='px-4 pb-6'>
                {detailQuery.error ? (
                  <ErrorBanner
                    title={t('failedLoadSession')}
                    message={detailQuery.error.message}
                    onRetry={() => void detailQuery.refetch()}
                  />
                ) : detailQuery.isPending || !detailQuery.data ? (
                  <Skeleton className='h-64 w-full rounded-xl' />
                ) : (
                  <SessionDetailBody detail={detailQuery.data} />
                )}
              </div>
            </SheetContent>
          </Sheet>
        )}
      </Main>
    </>
  )
}
