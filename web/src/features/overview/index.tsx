import { Link, useNavigate, useSearch } from '@tanstack/react-router'
import {
  Area,
  AreaChart,
  Bar,
  BarChart,
  CartesianGrid,
  XAxis,
  YAxis,
} from 'recharts'
import {
  adminApi,
  type AlertItem,
  type IngestionState,
  type TimeRange,
} from '@/api'
import { useLiveQuery } from '@/api/use-live-query'
import { useI18n } from '@/context/i18n-provider'
import { formatBytes, formatDuration, formatTimeShort } from '@/lib/format'
import { cn } from '@/lib/utils'
import { Header } from '@/components/layout/header'
import { Main } from '@/components/layout/main'
import { EmptyState } from '@/components/magnetar/empty-state'
import { ErrorBanner } from '@/components/magnetar/error-banner'
import { LiveIndicator } from '@/components/magnetar/live-indicator'
import { StateBadge } from '@/components/magnetar/state-badge'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import {
  type ChartConfig,
  ChartContainer,
  ChartTooltip,
  ChartTooltipContent,
} from '@/components/ui/chart'
import { Label } from '@/components/ui/label'
import { Progress } from '@/components/ui/progress'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import { Skeleton } from '@/components/ui/skeleton'

const BUCKET_BY_RANGE: Record<TimeRange, string> = {
  '1h': '5m',
  '24h': '1h',
  '7d': '1d',
}

const throughputChartConfig = {
  value: {
    label: 'Throughput',
    color: '#2563eb',
  },
} satisfies ChartConfig

const commitsChartConfig = {
  value: {
    label: 'Commits',
    color: '#16a34a',
  },
} satisfies ChartConfig

const backlogChartConfig = {
  value: {
    label: 'Backlog files',
    color: '#d97706',
  },
} satisfies ChartConfig

const stateStackChartConfig = {
  COMMITTED: { label: 'COMMITTED', color: '#16a34a' },
  RECEIVING: { label: 'RECEIVING', color: '#2563eb' },
  STAGED: { label: 'STAGED', color: '#d97706' },
  REJECTED: { label: 'REJECTED', color: '#dc2626' },
  EXPIRED: { label: 'EXPIRED', color: '#94a3b8' },
} satisfies ChartConfig

const STATE_PILL_ORDER: IngestionState[] = [
  'COMMITTED',
  'RECEIVING',
  'STAGED',
  'REJECTED',
  'EXPIRED',
]

const STATE_PILL_COLORS: Record<IngestionState, string> = {
  COMMITTED:
    'border-emerald-200 bg-emerald-100 text-emerald-800 hover:bg-emerald-200/70 dark:border-emerald-800 dark:bg-emerald-950/70 dark:text-emerald-200',
  RECEIVING:
    'border-blue-200 bg-blue-100 text-blue-800 hover:bg-blue-200/70 dark:border-blue-800 dark:bg-blue-950/70 dark:text-blue-200',
  STAGED:
    'border-amber-200 bg-amber-100 text-amber-900 hover:bg-amber-200/70 dark:border-amber-800 dark:bg-amber-950/70 dark:text-amber-200',
  REJECTED:
    'border-red-200 bg-red-100 text-red-800 hover:bg-red-200/70 dark:border-red-800 dark:bg-red-950/70 dark:text-red-200',
  EXPIRED:
    'border-slate-200 bg-slate-100 text-slate-700 hover:bg-slate-200/70 dark:border-slate-700 dark:bg-slate-800 dark:text-slate-200',
}

function AlertLink({ alert }: { alert: AlertItem }) {
  const { t } = useI18n()

  if (alert.kind === 'stuck_sessions') {
    const label =
      alert.count !== undefined
        ? t('alertStuckSessions', { count: alert.count })
        : alert.label
    return (
      <Link
        to='/sessions'
        search={{ stuck: true }}
        className='inline-flex items-center rounded-full border border-amber-200 bg-amber-100 px-2.5 py-0.5 text-xs font-medium text-amber-900 transition-colors hover:bg-amber-200/70 dark:border-amber-800 dark:bg-amber-950/70 dark:text-amber-200'
      >
        {label}
      </Link>
    )
  }

  if (alert.kind === 'offline_agent') {
    return (
      <Link
        to='/agents'
        search={{ selected: alert.agent_id }}
        className='inline-flex items-center rounded-full border border-red-200 bg-red-100 px-2.5 py-0.5 text-xs font-medium text-red-800 transition-colors hover:bg-red-200/70 dark:border-red-800 dark:bg-red-950/70 dark:text-red-200'
      >
        {alert.label}
      </Link>
    )
  }

  const label =
    alert.count !== undefined
      ? t('alertIncompleteScan', { count: alert.count })
      : alert.label

  return (
    <Link
      to='/agents'
      search={{ incomplete: true, selected: alert.agent_id }}
      className='inline-flex items-center rounded-full border border-slate-200 bg-slate-100 px-2.5 py-0.5 text-xs font-medium text-slate-700 transition-colors hover:bg-slate-200/70 dark:border-slate-700 dark:bg-slate-800 dark:text-slate-200'
    >
      {label}
    </Link>
  )
}

export function OverviewPage() {
  const search = useSearch({ from: '/_authenticated/' })
  const navigate = useNavigate({ from: '/' })
  const { language, t } = useI18n()
  const range: TimeRange = search.range ?? '24h'
  const bucket = BUCKET_BY_RANGE[range]

  const rangeLabels: Record<TimeRange, string> = {
    '1h': t('range1h'),
    '24h': t('range24h'),
    '7d': t('range7d'),
  }

  const summaryQuery = useLiveQuery({
    queryKey: ['stats', 'summary', range],
    queryFn: () => adminApi.getStatsSummary(range),
    live: true,
  })

  const throughputQuery = useLiveQuery({
    queryKey: ['stats', 'timeseries', 'throughput', range, bucket],
    queryFn: () =>
      adminApi.getStatsTimeseries({ metric: 'throughput', bucket, range }),
    live: true,
  })

  const commitsQuery = useLiveQuery({
    queryKey: ['stats', 'timeseries', 'commits', range, bucket],
    queryFn: () =>
      adminApi.getStatsTimeseries({ metric: 'commits', bucket, range }),
    live: true,
  })

  const backlogQuery = useLiveQuery({
    queryKey: ['stats', 'timeseries', 'backlog', range, bucket],
    queryFn: () =>
      adminApi.getStatsTimeseries({ metric: 'backlog', bucket, range }),
    live: true,
  })

  const firstError =
    summaryQuery.error ??
    throughputQuery.error ??
    commitsQuery.error ??
    backlogQuery.error

  const refetchAll = () => {
    void summaryQuery.refetch()
    void throughputQuery.refetch()
    void commitsQuery.refetch()
    void backlogQuery.refetch()
  }

  const summary = summaryQuery.data
  const throughputPoints = throughputQuery.data?.points ?? []
  const commitPoints = commitsQuery.data?.points ?? []
  const backlogPoints = backlogQuery.data?.points ?? []

  const throughputPeak = throughputPoints.reduce(
    (max, p) => (p.value > max ? p.value : max),
    0
  )
  const throughputLatest =
    throughputPoints[throughputPoints.length - 1]?.value ?? 0
  const commitsPeak = commitPoints.reduce(
    (max, p) => (p.value > max ? p.value : max),
    0
  )
  const commitsTotal = commitPoints.reduce((acc, p) => acc + p.value, 0)
  const backlogLatest = backlogPoints[backlogPoints.length - 1]?.value ?? 0

  const diskUsed = summary?.staging_disk.used_bytes ?? 0
  const diskTotal = summary?.staging_disk.total_bytes ?? 0
  const diskFree = Math.max(0, diskTotal - diskUsed)
  const diskWarnPct = summary?.staging_disk.warn_percent ?? 80
  const diskPct = diskTotal > 0 ? Math.round((diskUsed / diskTotal) * 100) : 0
  const diskWarn = diskPct >= diskWarnPct

  const terminalCount = summary
    ? summary.sessions_by_state.COMMITTED +
      summary.sessions_by_state.REJECTED +
      summary.sessions_by_state.EXPIRED
    : 0
  const commitRate =
    terminalCount > 0 && summary
      ? ((summary.sessions_by_state.COMMITTED / terminalCount) * 100).toFixed(1)
      : '100.0'
  const avgFileSize =
    summary && summary.committed_files > 0
      ? summary.bytes_ingested / summary.committed_files
      : 0
  const liveBytesPerSec = throughputLatest / 60
  const backlogDrainSeconds =
    summary && throughputLatest > 0
      ? Math.round((summary.backlog_bytes / throughputLatest) * 60)
      : 0

  const stateBarData = summary
    ? [{ name: 'sessions', ...summary.sessions_by_state }]
    : []
  const offlineCount = summary
    ? Math.max(0, summary.agents_total - summary.agents_online)
    : 0

  const locale = language === 'fr' ? 'fr-FR' : 'en-US'

  return (
    <>
      <Header title={t('navOverview')}>
        <LiveIndicator
          dataUpdatedAt={summaryQuery.dataUpdatedAt}
          isError={Boolean(firstError)}
        />
        <div className='flex items-center gap-2'>
          <Label
            htmlFor='overview-range'
            className='text-xs font-normal text-muted-foreground'
          >
            {t('rangeLabel')}
          </Label>
          <Select
            value={range}
            onValueChange={(value) => {
              void navigate({
                search: { range: value as TimeRange },
              })
            }}
          >
            <SelectTrigger id='overview-range' className='h-8 w-[132px] text-xs'>
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {(['1h', '24h', '7d'] as const).map((r) => (
                <SelectItem key={r} value={r}>
                  {rangeLabels[r]}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
      </Header>

      <Main className='space-y-4'>
        {firstError && (
          <ErrorBanner message={firstError.message} onRetry={refetchAll} />
        )}

        {summaryQuery.isPending ? (
          <OverviewSkeleton />
        ) : !summary ? (
          <EmptyState
            title={t('noTelemetryTitle')}
            description={t('noTelemetryDesc')}
          />
        ) : (
          <>
            {/* 6 KPI cards */}
            <section
              aria-label={t('navOverview')}
              className='grid grid-cols-2 gap-3 md:grid-cols-3 xl:grid-cols-6'
            >
              <KpiCard
                label={t('kpiCommitted')}
                value={summary.committed_files.toLocaleString(locale)}
                sublabel={t('kpiCommittedSub')}
              />
              <KpiCard
                label={t('kpiBytesIngested')}
                value={formatBytes(summary.bytes_ingested)}
                sublabel={range}
              />
              <KpiCard
                label={t('kpiActiveUploads')}
                value={String(summary.active_uploads)}
                sublabel={t('kpiActiveUploadsSub', {
                  count: summary.active_upload_agents,
                })}
                liveDot={summary.active_uploads > 0}
              />
              <KpiCard
                label={t('kpiBacklog')}
                value={summary.backlog_files.toLocaleString(locale)}
                sublabel={t('kpiBacklogSub', {
                  size: formatBytes(summary.backlog_bytes),
                })}
              />
              <KpiCard
                label={t('kpiFailed')}
                value={summary.failed_rejected.toLocaleString(locale)}
                sublabel={t('kpiFailedSub', { range })}
              />
              <KpiCard
                label={t('kpiAgentsOnline')}
                value={`${summary.agents_online} / ${summary.agents_total}`}
                sublabel={t('kpiAgentsOnlineSub', { count: offlineCount })}
              />
            </section>

            {/* Alerts strip */}
            <Card className='py-3 shadow-xs'>
              <CardContent className='flex flex-wrap items-center gap-2.5 px-4 py-0'>
                <span className='me-1 text-xs font-semibold text-foreground'>
                  {t('alertsLabel')}
                </span>
                {summary.alerts.length === 0 ? (
                  <span className='text-xs text-muted-foreground'>
                    {t('noActiveAlerts')}
                  </span>
                ) : (
                  <>
                    {summary.alerts.map((alert) => (
                      <AlertLink key={alert.id} alert={alert} />
                    ))}
                    <Link
                      to='/sessions'
                      search={{ stuck: true }}
                      className='text-xs font-medium text-blue-700 underline-offset-4 hover:underline dark:text-blue-300'
                    >
                      {t('viewInSessions')}
                    </Link>
                  </>
                )}
              </CardContent>
            </Card>

            {/* Row 1: Throughput (2/3) + Recent activity (1/3) */}
            <div className='grid grid-cols-1 gap-4 lg:grid-cols-3'>
              <Card className='shadow-xs lg:col-span-2'>
                <CardHeader className='flex flex-row flex-wrap items-baseline justify-between gap-2 pb-2'>
                  <CardTitle className='text-sm font-semibold'>
                    {t('chartThroughputTitle')}
                  </CardTitle>
                  {throughputPoints.length > 0 && (
                    <span className='text-xs text-muted-foreground tabular-nums'>
                      {t('chartLatestPeak', {
                        latest: `${formatBytes(throughputLatest)}/min`,
                        peak: `${formatBytes(throughputPeak)}/min`,
                      })}
                    </span>
                  )}
                </CardHeader>
                <CardContent>
                  {throughputQuery.isPending ? (
                    <Skeleton className='h-72 w-full' />
                  ) : throughputPoints.length === 0 ? (
                    <EmptyState
                      title={t('chartNoThroughputTitle')}
                      description={t('chartNoThroughputDesc')}
                    />
                  ) : (
                    <ChartContainer
                      config={throughputChartConfig}
                      role='img'
                      aria-label={`${t('chartThroughputTitle')} (${rangeLabels[range]}): ${formatBytes(throughputLatest)}/min, max ${formatBytes(throughputPeak)}/min.`}
                      className='aspect-auto h-72 w-full'
                    >
                      <AreaChart
                        data={throughputPoints}
                        margin={{ left: 4, right: 12, top: 8, bottom: 0 }}
                      >
                        <defs>
                          <linearGradient
                            id='throughputFill'
                            x1='0'
                            y1='0'
                            x2='0'
                            y2='1'
                          >
                            <stop
                              offset='5%'
                              stopColor='#2563eb'
                              stopOpacity={0.28}
                            />
                            <stop
                              offset='95%'
                              stopColor='#2563eb'
                              stopOpacity={0.02}
                            />
                          </linearGradient>
                        </defs>
                        <CartesianGrid vertical={false} />
                        <XAxis
                          dataKey='label'
                          tickLine={false}
                          axisLine={false}
                          tickMargin={8}
                          minTickGap={24}
                        />
                        <YAxis
                          tickLine={false}
                          axisLine={false}
                          width={56}
                          tickFormatter={(value: number) =>
                            value === 0 ? '0' : formatBytes(value)
                          }
                        />
                        <ChartTooltip
                          content={
                            <ChartTooltipContent
                              formatter={(val) => (
                                <span className='font-mono font-medium'>
                                  {formatBytes(Number(val))}/min
                                </span>
                              )}
                            />
                          }
                        />
                        <Area
                          type='monotone'
                          dataKey='value'
                          stroke='var(--color-value)'
                          strokeWidth={2.25}
                          fill='url(#throughputFill)'
                          isAnimationActive={false}
                        />
                      </AreaChart>
                    </ChartContainer>
                  )}
                </CardContent>
              </Card>

              <Card className='flex flex-col shadow-xs lg:col-span-1'>
                <CardHeader className='flex flex-row items-center justify-between gap-2 pb-2'>
                  <CardTitle className='text-sm font-semibold'>
                    {t('recentActivityTitle')}
                  </CardTitle>
                  <Link
                    to='/sessions'
                    className='text-xs font-medium text-blue-700 underline-offset-4 hover:underline dark:text-blue-300'
                  >
                    {t('viewAll')}
                  </Link>
                </CardHeader>
                <CardContent className='flex-1'>
                  {summary.recent_activity.length === 0 ? (
                    <p className='py-6 text-center text-xs text-muted-foreground'>
                      {t('noRecentActivity')}
                    </p>
                  ) : (
                    <ul className='divide-y'>
                      {summary.recent_activity.map((item) => (
                        <li
                          key={item.id}
                          className='flex items-center justify-between gap-3 py-3 text-sm first:pt-1 last:pb-0'
                        >
                          <div className='flex min-w-0 items-center gap-3'>
                            <span className='shrink-0 font-mono text-xs text-muted-foreground tabular-nums'>
                              {formatTimeShort(item.timestamp)}
                            </span>
                            {item.session_id ? (
                              <Link
                                to='/sessions'
                                search={{ selected: item.session_id }}
                                className='truncate font-medium text-foreground underline-offset-4 hover:underline'
                              >
                                {item.path}
                              </Link>
                            ) : (
                              <span className='truncate font-medium text-foreground'>
                                {item.path}
                              </span>
                            )}
                          </div>
                          <StateBadge state={item.state} />
                        </li>
                      ))}
                    </ul>
                  )}
                </CardContent>
              </Card>
            </div>

            {/* Row 2: Commits per hour (2/3) + Sessions by state & Staging disk (1/3) */}
            <div className='grid grid-cols-1 gap-4 lg:grid-cols-3'>
              <Card className='shadow-xs lg:col-span-2'>
                <CardHeader className='flex flex-row flex-wrap items-baseline justify-between gap-2 pb-2'>
                  <CardTitle className='text-sm font-semibold'>
                    {t('chartCommitsTitle')}
                  </CardTitle>
                  {commitPoints.length > 0 && (
                    <span className='text-xs text-muted-foreground tabular-nums'>
                      {t('chartTotalPeak', {
                        total: commitsTotal.toLocaleString(locale),
                        peak: commitsPeak.toLocaleString(locale),
                      })}
                    </span>
                  )}
                </CardHeader>
                <CardContent>
                  {commitsQuery.isPending ? (
                    <Skeleton className='h-72 w-full' />
                  ) : commitPoints.length === 0 ? (
                    <EmptyState
                      title={t('chartNoCommitsTitle')}
                      description={t('chartNoCommitsDesc')}
                    />
                  ) : (
                    <ChartContainer
                      config={commitsChartConfig}
                      role='img'
                      aria-label={`${t('chartCommitsTitle')} (${rangeLabels[range]}): total ${commitsTotal.toLocaleString(locale)}, max ${commitsPeak.toLocaleString(locale)}.`}
                      className='aspect-auto h-72 w-full'
                    >
                      <BarChart
                        data={commitPoints}
                        margin={{ left: 0, right: 12, top: 8, bottom: 0 }}
                      >
                        <CartesianGrid vertical={false} />
                        <XAxis
                          dataKey='label'
                          tickLine={false}
                          axisLine={false}
                          tickMargin={8}
                          minTickGap={24}
                        />
                        <YAxis tickLine={false} axisLine={false} width={40} />
                        <ChartTooltip content={<ChartTooltipContent />} />
                        <Bar
                          dataKey='value'
                          fill='var(--color-value)'
                          radius={[4, 4, 0, 0]}
                          isAnimationActive={false}
                        />
                      </BarChart>
                    </ChartContainer>
                  )}
                </CardContent>
              </Card>

              <Card className='flex flex-col justify-between shadow-xs lg:col-span-1'>
                <CardHeader className='pb-2'>
                  <CardTitle className='text-sm font-semibold'>
                    {t('chartSessionsByStateTitle')}
                  </CardTitle>
                </CardHeader>
                <CardContent className='flex flex-1 flex-col justify-between gap-5'>
                  <div className='space-y-4'>
                    <ChartContainer
                      config={stateStackChartConfig}
                      role='img'
                      aria-label={`${t('chartSessionsByStateTitle')}: COMMITTED ${summary.sessions_by_state.COMMITTED}, RECEIVING ${summary.sessions_by_state.RECEIVING}, STAGED ${summary.sessions_by_state.STAGED}, REJECTED ${summary.sessions_by_state.REJECTED}, EXPIRED ${summary.sessions_by_state.EXPIRED}.`}
                      className='aspect-auto h-7 w-full'
                    >
                      <BarChart
                        layout='vertical'
                        data={stateBarData}
                        margin={{ top: 0, right: 0, left: 0, bottom: 0 }}
                      >
                        <XAxis type='number' hide />
                        <YAxis type='category' dataKey='name' hide />
                        <Bar
                          dataKey='COMMITTED'
                          stackId='a'
                          fill='var(--color-COMMITTED)'
                          radius={[6, 0, 0, 6]}
                          isAnimationActive={false}
                        />
                        <Bar
                          dataKey='RECEIVING'
                          stackId='a'
                          fill='var(--color-RECEIVING)'
                          isAnimationActive={false}
                        />
                        <Bar
                          dataKey='STAGED'
                          stackId='a'
                          fill='var(--color-STAGED)'
                          isAnimationActive={false}
                        />
                        <Bar
                          dataKey='REJECTED'
                          stackId='a'
                          fill='var(--color-REJECTED)'
                          isAnimationActive={false}
                        />
                        <Bar
                          dataKey='EXPIRED'
                          stackId='a'
                          fill='var(--color-EXPIRED)'
                          radius={[0, 6, 6, 0]}
                          isAnimationActive={false}
                        />
                      </BarChart>
                    </ChartContainer>

                    <div className='flex flex-wrap gap-1.5'>
                      {STATE_PILL_ORDER.map((state) => (
                        <Link
                          key={state}
                          to='/sessions'
                          search={{ state }}
                          className={cn(
                            'inline-flex items-center rounded-full border px-2 py-0.5 text-[11px] font-semibold transition-colors',
                            STATE_PILL_COLORS[state]
                          )}
                        >
                          {state}{' '}
                          {summary.sessions_by_state[state].toLocaleString(
                            locale
                          )}
                        </Link>
                      ))}
                    </div>
                  </div>

                  <div className='space-y-2 border-t pt-4'>
                    <div className='flex items-center justify-between text-sm font-semibold'>
                      <span>{t('stagingDiskTitle')}</span>
                      {diskWarn && (
                        <span className='rounded-full border border-red-200 bg-red-100 px-2 py-0.5 text-[11px] font-semibold text-red-800 dark:border-red-800 dark:bg-red-950/70 dark:text-red-200'>
                          {t('stagingDiskWarning', { pct: diskPct })}
                        </span>
                      )}
                    </div>
                    <Progress
                      value={diskPct}
                      aria-label={`${t('stagingDiskTitle')}: ${t('stagingDiskUsage', { used: formatBytes(diskUsed), total: formatBytes(diskTotal), warn: diskWarnPct })}`}
                      indicatorClassName={
                        diskWarn ? 'bg-red-600' : 'bg-amber-600'
                      }
                    />
                    <p className='text-xs text-muted-foreground'>
                      {t('stagingDiskUsage', {
                        used: formatBytes(diskUsed),
                        total: formatBytes(diskTotal),
                        warn: diskWarnPct,
                      })}
                    </p>
                  </div>
                </CardContent>
              </Card>
            </div>

            {/* Row 3: Backlog (2/3) + Pipeline health stats (1/3) */}
            <div className='grid grid-cols-1 gap-4 lg:grid-cols-3'>
              <Card className='shadow-xs lg:col-span-2'>
                <CardHeader className='flex flex-row flex-wrap items-baseline justify-between gap-2 pb-2'>
                  <CardTitle className='text-sm font-semibold'>
                    {t('chartBacklogTitle')}
                  </CardTitle>
                  <span className='text-xs text-muted-foreground tabular-nums'>
                    {summary.backlog_files.toLocaleString(locale)}{' '}
                    {t('kpiBacklogSub', {
                      size: formatBytes(summary.backlog_bytes),
                    })}
                  </span>
                </CardHeader>
                <CardContent>
                  {backlogQuery.isPending ? (
                    <Skeleton className='h-64 w-full' />
                  ) : backlogPoints.length === 0 ? (
                    <EmptyState
                      title={t('chartNoBacklogTitle')}
                      description={t('chartNoBacklogDesc')}
                    />
                  ) : (
                    <ChartContainer
                      config={backlogChartConfig}
                      role='img'
                      aria-label={`${t('chartBacklogTitle')} (${rangeLabels[range]}): ${backlogLatest.toLocaleString(locale)}`}
                      className='aspect-auto h-64 w-full'
                    >
                      <AreaChart
                        data={backlogPoints}
                        margin={{ left: 0, right: 12, top: 8, bottom: 0 }}
                      >
                        <defs>
                          <linearGradient
                            id='backlogFill'
                            x1='0'
                            y1='0'
                            x2='0'
                            y2='1'
                          >
                            <stop
                              offset='5%'
                              stopColor='#d97706'
                              stopOpacity={0.28}
                            />
                            <stop
                              offset='95%'
                              stopColor='#d97706'
                              stopOpacity={0.02}
                            />
                          </linearGradient>
                        </defs>
                        <CartesianGrid vertical={false} />
                        <XAxis
                          dataKey='label'
                          tickLine={false}
                          axisLine={false}
                          tickMargin={8}
                          minTickGap={24}
                        />
                        <YAxis tickLine={false} axisLine={false} width={40} />
                        <ChartTooltip content={<ChartTooltipContent />} />
                        <Area
                          type='monotone'
                          dataKey='value'
                          stroke='var(--color-value)'
                          strokeWidth={2}
                          fill='url(#backlogFill)'
                          isAnimationActive={false}
                        />
                      </AreaChart>
                    </ChartContainer>
                  )}
                </CardContent>
              </Card>

              <Card className='flex flex-col shadow-xs lg:col-span-1'>
                <CardHeader className='pb-2'>
                  <CardTitle className='text-sm font-semibold'>
                    {t('pipelineHealthTitle')}
                  </CardTitle>
                </CardHeader>
                <CardContent className='grid flex-1 grid-cols-2 gap-2.5'>
                  <StatTile
                    label={t('statCommitRate')}
                    value={`${commitRate}%`}
                    sublabel={`${summary.sessions_by_state.COMMITTED.toLocaleString(locale)} / ${terminalCount.toLocaleString(locale)}`}
                  />
                  <StatTile
                    label={t('statAvgFileSize')}
                    value={formatBytes(avgFileSize)}
                    sublabel={range}
                  />
                  <StatTile
                    label={t('statLiveVelocity')}
                    value={t('statPerSecond', {
                      rate: formatBytes(liveBytesPerSec),
                    })}
                    sublabel={`${formatBytes(throughputLatest)}/m`}
                  />
                  <StatTile
                    label={t('statPeakThroughput')}
                    value={`${formatBytes(throughputPeak)}/m`}
                    sublabel={range}
                  />
                  <StatTile
                    label={t('statStagingFree')}
                    value={formatBytes(diskFree)}
                    sublabel={t('statFreeSuffix', {
                      size: formatBytes(diskTotal),
                    })}
                  />
                  <StatTile
                    label={t('statBacklogDrain')}
                    value={
                      backlogDrainSeconds > 0
                        ? `~${formatDuration(backlogDrainSeconds, language)}`
                        : '—'
                    }
                    sublabel={t('statAtCurrentRate')}
                  />
                </CardContent>
              </Card>
            </div>
          </>
        )}
      </Main>
    </>
  )
}

function KpiCard({
  label,
  value,
  sublabel,
  liveDot = false,
}: {
  label: string
  value: string
  sublabel: string
  liveDot?: boolean
}) {
  return (
    <Card className='py-4 shadow-xs'>
      <CardContent className='space-y-1 px-4 py-0'>
        <p className='text-xs text-muted-foreground'>{label}</p>
        <div className='flex items-center gap-2'>
          <p className='text-2xl font-bold tracking-tight text-foreground tabular-nums'>
            {value}
          </p>
          {liveDot && (
            <span
              aria-hidden='true'
              className='size-2 animate-pulse rounded-full bg-emerald-500'
            />
          )}
        </div>
        <p className='text-xs text-muted-foreground'>{sublabel}</p>
      </CardContent>
    </Card>
  )
}

function StatTile({
  label,
  value,
  sublabel,
}: {
  label: string
  value: string
  sublabel: string
}) {
  return (
    <div className='flex flex-col justify-between rounded-lg border bg-muted/30 p-2.5'>
      <p className='text-[11px] text-muted-foreground'>{label}</p>
      <div className='mt-1.5 space-y-0.5'>
        <p className='text-base font-bold tracking-tight text-foreground tabular-nums'>
          {value}
        </p>
        <p className='text-[11px] text-muted-foreground tabular-nums'>
          {sublabel}
        </p>
      </div>
    </div>
  )
}

function OverviewSkeleton() {
  return (
    <div className='space-y-4'>
      <div className='grid grid-cols-2 gap-3 md:grid-cols-3 xl:grid-cols-6'>
        {Array.from({ length: 6 }).map((_, i) => (
          <Skeleton key={i} className='h-24 w-full rounded-xl' />
        ))}
      </div>
      <Skeleton className='h-12 w-full rounded-xl' />
      <div className='grid grid-cols-1 gap-4 lg:grid-cols-3'>
        <Skeleton className='h-80 w-full rounded-xl lg:col-span-2' />
        <Skeleton className='h-80 w-full rounded-xl lg:col-span-1' />
      </div>
      <div className='grid grid-cols-1 gap-4 lg:grid-cols-3'>
        <Skeleton className='h-80 w-full rounded-xl lg:col-span-2' />
        <Skeleton className='h-80 w-full rounded-xl lg:col-span-1' />
      </div>
      <div className='grid grid-cols-1 gap-4 lg:grid-cols-3'>
        <Skeleton className='h-72 w-full rounded-xl lg:col-span-2' />
        <Skeleton className='h-72 w-full rounded-xl lg:col-span-1' />
      </div>
    </div>
  )
}
