import { useMemo, useState } from 'react'
import { useNavigate, useSearch } from '@tanstack/react-router'
import {
  type ColumnDef,
  flexRender,
  getCoreRowModel,
  useReactTable,
} from '@tanstack/react-table'
import { adminApi, type VersionListItem } from '@/api'
import { useLiveQuery } from '@/api/use-live-query'
import { useI18n } from '@/context/i18n-provider'
import { downloadCsv } from '@/lib/csv'
import {
  formatBytes,
  formatCommittedTime,
  formatShortId,
  formatShortObjectKey,
} from '@/lib/format'
import { cn } from '@/lib/utils'
import { Header } from '@/components/layout/header'
import { Main } from '@/components/layout/main'
import { CopyButton } from '@/components/magnetar/copy-button'
import { CursorPagination } from '@/components/magnetar/cursor-pagination'
import { EmptyState } from '@/components/magnetar/empty-state'
import { ErrorBanner } from '@/components/magnetar/error-banner'
import { ShortId } from '@/components/magnetar/short-id'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import { Skeleton } from '@/components/ui/skeleton'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip'

type DatePreset = '24h' | '7d' | '30d' | 'all'

function resolveDateRange(
  preset: DatePreset,
  explicitFrom?: string,
  explicitTo?: string
): { from?: string; to?: string } {
  if (explicitFrom || explicitTo) {
    return { from: explicitFrom, to: explicitTo }
  }
  if (preset === 'all') return {}
  const hours = preset === '24h' ? 24 : preset === '7d' ? 24 * 7 : 24 * 30
  const now = new Date()
  now.setSeconds(0, 0)
  const from = new Date(now.getTime() - hours * 3_600_000)
  return { from: from.toISOString(), to: undefined }
}

export function VersionsPage() {
  const search = useSearch({ from: '/_authenticated/versions' })
  const navigate = useNavigate({ from: '/versions' })
  const { language, t } = useI18n()
  const [cursorHistory, setCursorHistory] = useState<Array<string | undefined>>(
    []
  )

  const datePresetLabels: Record<DatePreset, string> = {
    '24h': t('dateLast24h'),
    '7d': t('dateLast7d'),
    '30d': t('dateLast30d'),
    all: t('dateAllTime'),
  }

  const q = search.q ?? ''
  const sourceFilter = search.source ?? ''
  const datePreset: DatePreset = search.date ?? '7d'
  const cursor = search.cursor

  const { from, to } = useMemo(
    () => resolveDateRange(datePreset, search.from, search.to),
    [datePreset, search.from, search.to]
  )

  const versionsQuery = useLiveQuery({
    queryKey: [
      'versions',
      { q, source: sourceFilter, datePreset, from, to, cursor },
    ],
    queryFn: () =>
      adminApi.getVersions({
        q: q || undefined,
        source: sourceFilter || undefined,
        from,
        to,
        cursor,
      }),
  })

  const items = versionsQuery.data?.items ?? []
  const sources = versionsQuery.data?.sources ?? []
  const selectedId = search.selected ?? items[0]?.id ?? ''

  const detailQuery = useLiveQuery({
    queryKey: ['version', selectedId],
    queryFn: () => adminApi.getVersion(selectedId),
    enabled: Boolean(selectedId),
  })

  const selectVersion = (id: string) => {
    void navigate({
      search: (prev) => ({
        ...prev,
        selected: id,
      }),
    })
  }

  const columns = useMemo<ColumnDef<VersionListItem>[]>(
    () => [
      {
        accessorKey: 'path',
        header: t('colPath'),
        cell: ({ row }) => (
          <button
            type='button'
            onClick={() => selectVersion(row.original.id)}
            className='text-start font-medium text-foreground hover:underline focus-visible:underline focus-visible:outline-none'
          >
            {row.original.path}
          </button>
        ),
      },
      {
        accessorKey: 'source',
        header: t('colSource'),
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
        accessorKey: 'sha256',
        header: t('colSha256'),
        cell: ({ row }) => (
          <span className='font-mono text-xs'>
            {formatShortId(row.original.sha256)}
          </span>
        ),
      },
      {
        accessorKey: 'agent_name',
        header: t('colAgent'),
      },
      {
        accessorKey: 'committed_at',
        header: t('colCommitted'),
        cell: ({ row }) => (
          <span className='tabular-nums'>
            {formatCommittedTime(
              row.original.committed_at,
              new Date(),
              false,
              language
            )}
          </span>
        ),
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

  const handleExportCsv = () => {
    downloadCsv(
      'magnetar-versions.csv',
      [
        t('colPath'),
        t('colSource'),
        `${t('colSize')} (bytes)`,
        t('colSize'),
        t('colSha256'),
        t('colAgent'),
        t('colCommitted'),
      ],
      items.map((item) => [
        item.path,
        item.source,
        item.size_bytes,
        formatBytes(item.size_bytes),
        item.sha256,
        item.agent_name,
        item.committed_at,
      ])
    )
  }

  const clearFilters = () => {
    setCursorHistory([])
    void navigate({
      search: {},
    })
  }

  const hasFilters = Boolean(
    q || sourceFilter || datePreset !== '7d' || search.from || search.to
  )

  return (
    <>
      <Header title={t('navVersions')}>
        <Button
          type='button'
          variant='outline'
          size='sm'
          onClick={handleExportCsv}
          disabled={items.length === 0}
          className='h-8 text-xs'
        >
          {t('exportCsv')}
        </Button>
      </Header>

      <Main className='space-y-4'>
        {/* Filter bar */}
        <div className='flex flex-wrap items-center gap-2.5'>
          <div className='flex items-center gap-2'>
            <Label
              htmlFor='versions-search'
              className='text-xs font-normal text-muted-foreground'
            >
              {t('filterSearch')}
            </Label>
            <Input
              id='versions-search'
              type='search'
              placeholder={t('searchPathOrSha')}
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
              className='h-8 w-52 sm:w-64'
            />
          </div>

          <div className='flex items-center gap-2'>
            <Label
              htmlFor='versions-source'
              className='text-xs font-normal text-muted-foreground'
            >
              {t('filterSource')}
            </Label>
            <Select
              value={sourceFilter || 'ALL'}
              onValueChange={(value) => {
                setCursorHistory([])
                void navigate({
                  search: (prev) => ({
                    ...prev,
                    source: value === 'ALL' ? undefined : value,
                    cursor: undefined,
                  }),
                })
              }}
            >
              <SelectTrigger
                id='versions-source'
                className='h-8 w-[124px] text-xs'
              >
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value='ALL'>{t('filterAll')}</SelectItem>
                {sources.map((src) => (
                  <SelectItem key={src} value={src}>
                    {src}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>

          <div className='flex items-center gap-2'>
            <Label
              htmlFor='versions-date'
              className='text-xs font-normal text-muted-foreground'
            >
              {t('filterDate')}
            </Label>
            <Select
              value={datePreset}
              onValueChange={(value) => {
                setCursorHistory([])
                void navigate({
                  search: (prev) => ({
                    ...prev,
                    date: value as DatePreset,
                    from: undefined,
                    to: undefined,
                    cursor: undefined,
                  }),
                })
              }}
            >
              <SelectTrigger
                id='versions-date'
                className='h-8 w-[132px] text-xs'
              >
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {(['24h', '7d', '30d', 'all'] as const).map((preset) => (
                  <SelectItem key={preset} value={preset}>
                    {datePresetLabels[preset]}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        </div>

        {versionsQuery.error && (
          <ErrorBanner
            message={versionsQuery.error.message}
            onRetry={() => void versionsQuery.refetch()}
          />
        )}

        <div className='grid grid-cols-1 items-start gap-4 lg:grid-cols-12'>
          <div className='lg:col-span-8'>
            {versionsQuery.isPending ? (
              <Skeleton className='h-80 w-full rounded-xl' />
            ) : items.length === 0 ? (
              <EmptyState
                title={t('noVersionsTitle')}
                description={t('noVersionsDesc')}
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
                            onClick={() => selectVersion(row.original.id)}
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
              hasNext={Boolean(versionsQuery.data?.next_cursor)}
              isLoading={versionsQuery.isFetching}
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
                const nextCursor = versionsQuery.data?.next_cursor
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

          {/* Version Detail Panel */}
          <div className='lg:col-span-4'>
            {selectedId ? (
              detailQuery.error ? (
                <ErrorBanner
                  title={t('failedLoadVersion')}
                  message={detailQuery.error.message}
                  onRetry={() => void detailQuery.refetch()}
                />
              ) : detailQuery.isPending || !detailQuery.data ? (
                <Skeleton className='h-80 w-full rounded-xl' />
              ) : (
                <Card className='shadow-xs'>
                  <CardHeader className='pb-3'>
                    <div className='flex items-center justify-between gap-2'>
                      <CardTitle className='text-sm font-semibold'>
                        {detailQuery.data.path}
                      </CardTitle>
                      <span className='rounded border px-1.5 py-0.5 text-[11px] text-muted-foreground'>
                        {detailQuery.data.source}
                      </span>
                    </div>
                  </CardHeader>
                  <CardContent className='space-y-4'>
                    <Tabs defaultValue='versions'>
                      <TabsList className='h-auto gap-1 bg-transparent p-0'>
                        <TabsTrigger
                          value='versions'
                          className='rounded-full border border-emerald-200 bg-emerald-100 px-2.5 py-0.5 text-xs font-semibold text-emerald-800 data-[state=active]:bg-emerald-100 data-[state=active]:text-emerald-800 dark:border-emerald-800 dark:bg-emerald-950/70 dark:text-emerald-200'
                        >
                          {t('tabVersions')}
                        </TabsTrigger>
                        <Tooltip>
                          <TooltipTrigger asChild>
                            <span
                              tabIndex={0}
                              className='inline-flex cursor-not-allowed'
                            >
                              <TabsTrigger
                                value='lifecycle'
                                disabled
                                className='pointer-events-none gap-1.5 px-2 py-0.5 text-xs text-muted-foreground'
                              >
                                <span>{t('tabLifecycle')}</span>
                                <span className='rounded bg-muted px-1.5 py-0.5 text-[10px] font-semibold'>
                                  M4
                                </span>
                              </TabsTrigger>
                            </span>
                          </TooltipTrigger>
                          <TooltipContent>
                            {t('lifecycleTooltip')}
                          </TooltipContent>
                        </Tooltip>
                      </TabsList>

                      <TabsContent value='versions' className='mt-3'>
                        <Table>
                          <TableHeader>
                            <TableRow>
                              <TableHead className='h-8 px-2 text-xs text-muted-foreground'>
                                #
                              </TableHead>
                              <TableHead className='h-8 px-2 text-xs text-muted-foreground'>
                                {t('colSize')}
                              </TableHead>
                              <TableHead className='h-8 px-2 text-xs text-muted-foreground'>
                                {t('colSha256')}
                              </TableHead>
                              <TableHead className='h-8 px-2 text-xs text-muted-foreground'>
                                {t('colCommitted')}
                              </TableHead>
                            </TableRow>
                          </TableHeader>
                          <TableBody>
                            {detailQuery.data.history.map((entry) => (
                              <TableRow key={entry.version}>
                                <TableCell className='px-2 py-2 text-xs tabular-nums'>
                                  {entry.version}
                                </TableCell>
                                <TableCell className='px-2 py-2 text-xs tabular-nums'>
                                  {formatBytes(entry.size_bytes)}
                                </TableCell>
                                <TableCell className='px-2 py-2 text-xs'>
                                  <ShortId
                                    value={entry.sha256}
                                    label={`SHA-256 v${entry.version}`}
                                  />
                                </TableCell>
                                <TableCell className='px-2 py-2 text-xs tabular-nums'>
                                  {formatCommittedTime(
                                    entry.committed_at,
                                    new Date(),
                                    true,
                                    language
                                  )}
                                </TableCell>
                              </TableRow>
                            ))}
                          </TableBody>
                        </Table>
                      </TabsContent>
                    </Tabs>

                    <div className='space-y-1'>
                      <h2 className='text-xs font-semibold text-foreground'>
                        {t('objectKeyTitle')}
                      </h2>
                      <div className='flex items-center justify-between gap-2 rounded-md border bg-muted/40 px-2.5 py-1.5'>
                        <span
                          title={detailQuery.data.object_key}
                          className='truncate font-mono text-xs text-foreground'
                        >
                          {formatShortObjectKey(detailQuery.data.object_key)}
                        </span>
                        <CopyButton
                          value={detailQuery.data.object_key}
                          label={t('objectKeyTitle')}
                        />
                      </div>
                    </div>

                    <div className='space-y-1'>
                      <h2 className='text-xs font-semibold text-foreground'>
                        {t('sameContentTitle', {
                          count: detailQuery.data.other_paths.length,
                          noun:
                            detailQuery.data.other_paths.length === 1
                              ? t('pathSingular')
                              : t('pathPlural'),
                        })}
                      </h2>
                      {detailQuery.data.other_paths.length === 0 ? (
                        <p className='text-xs text-muted-foreground'>
                          {t('noOtherPaths')}
                        </p>
                      ) : (
                        <div className='flex flex-wrap items-center gap-x-1.5 gap-y-1 text-xs text-muted-foreground'>
                          {detailQuery.data.other_paths.map((otherPath, idx) => (
                            <span
                              key={otherPath}
                              className='inline-flex items-center gap-1.5'
                            >
                              {idx > 0 && <span aria-hidden='true'>·</span>}
                              <button
                                type='button'
                                onClick={() => {
                                  setCursorHistory([])
                                  void navigate({
                                    search: (prev) => ({
                                      ...prev,
                                      q: otherPath,
                                      selected: undefined,
                                      cursor: undefined,
                                    }),
                                  })
                                }}
                                className='underline-offset-4 hover:text-foreground hover:underline'
                              >
                                {otherPath}
                              </button>
                            </span>
                          ))}
                        </div>
                      )}
                    </div>

                    <p className='border-t pt-3 text-xs text-muted-foreground'>
                      {t('contentDownloadNote')}
                    </p>
                  </CardContent>
                </Card>
              )
            ) : (
              <Card className='shadow-xs'>
                <CardContent className='py-10 text-center text-xs text-muted-foreground'>
                  {t('selectVersionPrompt')}
                </CardContent>
              </Card>
            )}
          </div>
        </div>
      </Main>
    </>
  )
}
