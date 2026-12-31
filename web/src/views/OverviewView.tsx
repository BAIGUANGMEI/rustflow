import { useEffect, useMemo, useState } from 'react';
import { keepPreviousData, useQueries, useQuery } from '@tanstack/react-query';
import { Activity, CalendarClock, CheckCircle2, Layers, Server, Webhook, Zap } from 'lucide-react';
import { api, shouldPausePoll } from '../lib/api';
import {
  classifyRunPhase,
  formatClock,
  formatDateShort,
  formatDurationMs,
  formatIsoWithOffset,
  formatRelTime,
  formatScheduleLabel,
  runDurationMs,
} from '../lib/format';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import { ThroughputChart, type TimeWindow } from '../components/charts/ThroughputChart';
import { DurationChart } from '../components/charts/DurationChart';
import { StateDonut } from '../components/charts/StateDonut';
import { IdChip, QueryErrorBanner, RunTimingCell, SegmentedControl, StateBadge } from '../components/ui/Primitives';

const WINDOWS: TimeWindow[] = ['1h', '6h', '24h', '7d', 'all'];

export function OverviewView() {
  const { t, lang } = useI18n();
  const {
    refreshMs,
    authModalOpen,
    navigate,
    openRunDrawer,
    liveEvents,
    setSelectedEventId,
    setWebhookModalOpen,
    resolvedTimeZone,
    timeZoneOffset,
  } = useWorkbench();

  const [windowKey, setWindowKey] = useState<TimeWindow>('all');
  const [nowTick, setNowTick] = useState(() => Date.now());

  const pausePoll = (error: unknown) => shouldPausePoll(authModalOpen, error);

  const statsQ = useQuery({
    queryKey: ['stats'],
    queryFn: api.stats,
    refetchInterval: (query) => (pausePoll(query.state.error) ? false : refreshMs || false),
  });
  const runsQ = useQuery({
    queryKey: ['flow-runs', 'overview'],
    queryFn: () => api.listFlowRuns({ limit: 100, offset: 0 }),
    refetchInterval: (query) => (pausePoll(query.state.error) ? false : refreshMs || false),
    placeholderData: keepPreviousData,
  });
  const flowsQ = useQuery({
    queryKey: ['flows'],
    queryFn: () => api.listFlows(200),
    staleTime: 20_000,
  });
  const poolsQ = useQuery({
    queryKey: ['work-pools'],
    queryFn: () => api.listWorkPools(50),
    staleTime: 15_000,
  });
  const upcomingQ = useQuery({
    queryKey: ['upcoming-deployments'],
    queryFn: () => api.listUpcomingDeployments(8, 168),
    refetchInterval: (query) =>
      pausePoll(query.state.error) ? false : refreshMs ? Math.max(refreshMs * 3, 15_000) : false,
  });
  const autosQ = useQuery({
    queryKey: ['automations'],
    queryFn: () => api.listAutomations(100),
    staleTime: 20_000,
  });

  const pools = poolsQ.data?.work_pools ?? [];
  const workerQueries = useQueries({
    queries: pools.map((p) => ({
      queryKey: ['workers', p.id],
      queryFn: () => api.listWorkers(p.id),
      refetchInterval: (query: { state: { error: unknown } }) =>
        pausePoll(query.state.error) ? false : refreshMs ? Math.max(refreshMs * 2, 10_000) : false,
    })),
  });

  const allRuns = runsQ.data?.flow_runs ?? [];
  const flows = flowsQ.data?.flows ?? [];
  const flowNameById = useMemo(
    () => new Map(flows.map((f) => [f.id, `${f.namespace}/${f.name}`])),
    [flows]
  );

  const filteredRuns = useMemo(() => {
    if (windowKey === 'all') return allRuns;
    const msMap: Record<Exclude<TimeWindow, 'all'>, number> = {
      '1h': 3600_000,
      '6h': 6 * 3600_000,
      '24h': 24 * 3600_000,
      '7d': 7 * 24 * 3600_000,
    };
    const cutoff = Date.now() - msMap[windowKey];
    return allRuns.filter((r) => {
      const ts = Date.parse(r.start_time || r.created_at);
      return !Number.isNaN(ts) && ts >= cutoff;
    });
  }, [allRuns, windowKey]);

  const metrics = statsQ.data?.metrics;
  const completedCount = filteredRuns.filter((r) => r.state_type === 'completed').length;
  const failedCount = filteredRuns.filter((r) => r.state_type === 'failed').length;
  const crashedCount = filteredRuns.filter((r) => r.state_type === 'crashed').length;
  const activeCount = filteredRuns.filter((r) => classifyRunPhase(r.state_type) === 'active').length;
  const upcomingCount = filteredRuns.filter((r) => classifyRunPhase(r.state_type) === 'upcoming').length;
  const pastCount = filteredRuns.filter((r) => classifyRunPhase(r.state_type) === 'past').length;
  const successRate = filteredRuns.length
    ? `${Math.round((completedCount / filteredRuns.length) * 100)}%`
    : '—';

  useEffect(() => {
    setNowTick(Date.now());
  }, [runsQ.dataUpdatedAt]);

  useEffect(() => {
    if (activeCount === 0 && upcomingCount === 0) return;
    setNowTick(Date.now());
    const id = window.setInterval(() => setNowTick(Date.now()), 1000);
    return () => window.clearInterval(id);
  }, [activeCount, upcomingCount]);

  const onlineWorkers = workerQueries.reduce((acc, q) => {
    const workers = q.data?.workers ?? [];
    return acc + workers.filter((w) => w.status === 'online').length;
  }, 0);

  const enabledRules = (autosQ.data?.automations ?? []).filter((a) => a.enabled).length;
  const upcoming = upcomingQ.data?.upcoming ?? [];

  return (
    <div className="flex flex-col gap-5">
      {(statsQ.error || runsQ.error || flowsQ.error || poolsQ.error || upcomingQ.error || autosQ.error) && (
        <QueryErrorBanner
          error={statsQ.error || runsQ.error || flowsQ.error || poolsQ.error || upcomingQ.error || autosQ.error}
          onRetry={() => {
            void statsQ.refetch();
            void runsQ.refetch();
            void flowsQ.refetch();
            void poolsQ.refetch();
            void upcomingQ.refetch();
            void autosQ.refetch();
          }}
        />
      )}
      {/* KPI Bar + Window switcher */}
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-1.5 text-[12px] text-[var(--text-muted)]">
          <span>{t('ov.window')}:</span>
          <SegmentedControl
            size="xs"
            ariaLabel={t('ov.window')}
            value={windowKey}
            onChange={setWindowKey}
            options={WINDOWS.map((w) => ({ value: w, label: w.toUpperCase() }))}
          />
        </div>
        <div className="flex items-center gap-2">
          <button
            type="button"
            className="rf-btn rf-btn-ghost rf-btn-sm bg-[var(--surface)]"
            onClick={() => setWebhookModalOpen(true)}
          >
            <Webhook className="h-3.5 w-3.5 text-[var(--accent)]" />
            <span>{t('btn.testWebhook')}</span>
          </button>
        </div>
      </div>

      {/* 4 KPI Cards */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <div className="rf-card flex flex-col gap-2 p-4">
          <div className="flex items-center justify-between">
            <span className="text-[11.5px] font-medium text-[var(--text-muted)]">
              {t('ov.kpiFlowRuns')}
            </span>
            <Layers className="h-4 w-4 text-[var(--accent)]" />
          </div>
          <div className="text-[28px] font-bold leading-none tracking-tight tnum text-[var(--text)]">
            {windowKey === 'all'
              ? Math.max(metrics?.flow_runs_created ?? 0, allRuns.length)
              : filteredRuns.length}
          </div>
          <div className="flex flex-wrap items-center gap-2 text-[11.5px] text-[var(--text-muted)]">
            <span className="font-semibold text-[var(--ok)]">{successRate} {t('ov.successRate')}</span>
            <span>·</span>
            <span>{activeCount} {t('ov.active')}</span>
            {(failedCount > 0 || crashedCount > 0) && (
              <>
                <span>·</span>
                <span className="text-[var(--bad)]">
                  {failedCount} {t('ov.failed')} / {crashedCount} {t('ov.crashed')}
                </span>
              </>
            )}
          </div>
        </div>

        <div className="rf-card flex flex-col gap-2 p-4">
          <div className="flex items-center justify-between">
            <span className="text-[11.5px] font-medium text-[var(--text-muted)]">
              {t('ov.kpiTaskRuns')}
            </span>
            <CheckCircle2 className="h-4 w-4 text-[var(--ok)]" />
          </div>
          <div className="text-[28px] font-bold leading-none tracking-tight tnum text-[var(--text)]">
            {metrics?.task_runs_created ?? 0}
          </div>
          <div className="flex items-center gap-2 text-[11.5px] text-[var(--text-muted)]">
            <span className="text-[var(--ok)]">{metrics?.task_runs_completed ?? 0} {t('ov.completed')}</span>
            <span>·</span>
            <span className="text-[var(--bad)]">{metrics?.task_runs_failed ?? 0} {t('ov.failed')}</span>
          </div>
        </div>

        <div className="rf-card flex flex-col gap-2 p-4">
          <div className="flex items-center justify-between">
            <span className="text-[11.5px] font-medium text-[var(--text-muted)]">
              {t('ov.kpiEvents')}
            </span>
            <Activity className="h-4 w-4 text-[var(--info)]" />
          </div>
          <div className="text-[28px] font-bold leading-none tracking-tight tnum text-[var(--text)]">
            {Math.max(metrics?.events_ingested ?? 0, liveEvents.length)}
          </div>
          <div className="flex items-center gap-2 text-[11.5px] text-[var(--text-muted)]">
            <span>{metrics?.webhook_requests ?? 0} {t('ov.webhooks')}</span>
            <span>·</span>
            <span>{liveEvents.length} buffered</span>
          </div>
        </div>

        <div className="rf-card flex flex-col gap-2 p-4">
          <div className="flex items-center justify-between">
            <span className="text-[11.5px] font-medium text-[var(--text-muted)]">
              {t('ov.kpiAutomations')}
            </span>
            <Zap className="h-4 w-4 text-[var(--violet)]" />
          </div>
          <div className="text-[28px] font-bold leading-none tracking-tight tnum text-[var(--text)]">
            {metrics?.automations_triggered ?? 0}
          </div>
          <div className="flex items-center gap-2 text-[11.5px] text-[var(--text-muted)]">
            <span>{enabledRules} {t('ov.enabledRules')}</span>
            <span>·</span>
            <span>{pools.length} {t('ov.poolsCount')} / {onlineWorkers} {t('ov.workersOnline')}</span>
          </div>
        </div>
      </div>

      {/* Throughput + Donut */}
      <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
        <div className="rf-card flex flex-col gap-3 p-4 xl:col-span-8">
          <div>
            <h2 className="text-[13.5px] font-semibold text-[var(--text)]">{t('ov.throughputTitle')}</h2>
            <p className="text-[11.5px] text-[var(--text-muted)]">{t('ov.throughputSub')}</p>
          </div>
          <ThroughputChart runs={filteredRuns} window={windowKey} timeZone={resolvedTimeZone} />
        </div>

        <div className="rf-card flex flex-col gap-3 p-4 xl:col-span-4">
          <div>
            <h2 className="text-[13.5px] font-semibold text-[var(--text)]">{t('ov.distTitle')}</h2>
            <p className="text-[11.5px] text-[var(--text-muted)]">{t('ov.distSub')}</p>
          </div>
          <div className="flex flex-1 items-center">
            <StateDonut
              runs={filteredRuns}
              onSelectState={(st) => navigate('runs', { runsPreset: { state_type: st } })}
            />
          </div>
        </div>
      </div>

      {/* Duration timeline */}
      <div className="rf-card flex flex-col gap-3 p-4">
        <div>
          <h2 className="text-[13.5px] font-semibold text-[var(--text)]">{t('ov.durationTitle')}</h2>
          <p className="text-[11.5px] text-[var(--text-muted)]">{t('ov.durationSub')}</p>
        </div>
        <DurationChart
          runs={filteredRuns}
          flowNameById={flowNameById}
          onInspect={openRunDrawer}
        />
      </div>

      {/* Recent Runs + Upcoming + Pools + Live Feed */}
      <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
        <div className="rf-card overflow-hidden xl:col-span-8">
          <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[var(--border)] px-4 py-3">
            <div className="flex flex-wrap items-center gap-2">
              <h2 className="text-[13.5px] font-semibold text-[var(--text)]">{t('ov.recentRuns')}</h2>
              <span className="inline-flex items-center gap-1 rounded-full bg-[var(--accent-soft)] px-2 py-0.5 font-mono-code text-[10.5px] font-semibold tnum text-[var(--accent)]">
                {activeCount} {t('phase.active')}
              </span>
              <span className="inline-flex items-center gap-1 rounded-full bg-[var(--info-soft)] px-2 py-0.5 font-mono-code text-[10.5px] font-semibold tnum text-[var(--info)]">
                {upcomingCount} {t('phase.upcoming')}
              </span>
              <span className="inline-flex items-center gap-1 rounded-full bg-[var(--neutral-soft)] px-2 py-0.5 font-mono-code text-[10.5px] font-semibold tnum text-[var(--text-secondary)]">
                {pastCount} {t('phase.past')}
              </span>
              <span className="rounded-md border border-[var(--border)] bg-[var(--surface-2)] px-1.5 py-0.5 font-mono-code text-[10px] text-[var(--text-muted)]">
                {t('ov.latestRunsScope')}
              </span>
              <span className="rounded-md border border-[var(--border)] bg-[var(--surface-2)] px-1.5 py-0.5 font-mono-code text-[10px] text-[var(--text-muted)]">
                {timeZoneOffset}
              </span>
            </div>
            <button
              type="button"
              onClick={() => navigate('runs')}
              className="cursor-pointer text-[12px] font-medium text-[var(--accent)] hover:underline"
            >
              {t('btn.viewAll')}
            </button>
          </div>
          <div className="overflow-x-auto">
            <table className="rf-table">
              <thead>
                <tr>
                  <th>{t('col.run')}</th>
                  <th>{t('col.flow')}</th>
                  <th>{t('col.state')}</th>
                  <th>{t('col.duration')}</th>
                  <th>{t('col.timeline')}</th>
                </tr>
              </thead>
              <tbody>
                {filteredRuns.length === 0 ? (
                  <tr>
                    <td colSpan={5} className="py-8 text-center text-[var(--text-muted)]">
                      {t('runs.empty')}
                    </td>
                  </tr>
                ) : (
                  filteredRuns.slice(0, 10).map((r) => {
                    const phase = classifyRunPhase(r.state_type);
                    const trClass =
                      phase === 'active'
                        ? 'bg-[var(--accent-soft)]/25 hover:bg-[var(--accent-soft)]/40'
                        : phase === 'upcoming'
                          ? 'bg-[var(--info-soft)]/20 hover:bg-[var(--info-soft)]/35'
                          : '';
                    const firstTdBorder =
                      phase === 'active'
                        ? 'border-l-[3px] border-l-[var(--accent)]'
                        : phase === 'upcoming'
                          ? 'border-l-[3px] border-l-[var(--info)]'
                          : 'border-l-[3px] border-l-transparent';
                    return (
                      <tr
                        key={r.id}
                        className={`rf-row-click ${trClass}`}
                        onClick={() => openRunDrawer(r.id)}
                      >
                        <td className={firstTdBorder}>
                          <button
                            type="button"
                            onClick={(e) => {
                              e.stopPropagation();
                              openRunDrawer(r.id);
                            }}
                            className="cursor-pointer text-left font-medium text-[var(--text)] hover:text-[var(--accent)] hover:underline focus-visible:outline-none focus-visible:underline"
                          >
                            {r.name}
                          </button>
                          <div className="mt-0.5">
                            <IdChip id={r.id} />
                          </div>
                        </td>
                        <td className="font-mono-code text-[11.5px] text-[var(--text-secondary)]">
                          {flowNameById.get(r.flow_id) ?? r.flow_id.slice(0, 8)}
                        </td>
                        <td>
                          <StateBadge state={r.state_type} />
                        </td>
                        <td
                          className={`font-mono-code tnum ${
                            phase === 'active'
                              ? 'font-medium text-[var(--accent)]'
                              : 'text-[var(--text-secondary)]'
                          }`}
                        >
                          {phase === 'upcoming' && !r.start_time
                            ? '—'
                            : formatDurationMs(runDurationMs(r, nowTick))}
                        </td>
                        <td>
                          <RunTimingCell run={r} nowMs={nowTick} />
                        </td>
                      </tr>
                    );
                  })
                )}
              </tbody>
            </table>
          </div>
        </div>

        <div className="flex flex-col gap-4 xl:col-span-4">
          {/* Upcoming scheduled runs */}
          <div className="rf-card overflow-hidden">
            <div className="flex items-center justify-between border-b border-[var(--border)] px-4 py-3">
              <div className="flex items-center gap-2">
                <CalendarClock className="h-4 w-4 text-[var(--info)]" />
                <h2 className="text-[13.5px] font-semibold text-[var(--text)]">
                  {t('ov.upcomingTitle')}
                </h2>
              </div>
              <button
                type="button"
                onClick={() => navigate('deployments')}
                className="cursor-pointer text-[11.5px] text-[var(--accent)] hover:underline"
              >
                {t('nav.deployments')}
              </button>
            </div>
            <div className="divide-y divide-[var(--border-subtle)]">
              {upcoming.length === 0 ? (
                <div className="px-4 py-5 text-center text-[12px] text-[var(--text-muted)]">
                  {t('ov.noUpcoming')}
                </div>
              ) : (
                upcoming.slice(0, 5).map((u, idx) => (
                  <div
                    key={`${u.deployment_id}-${u.scheduled_time}-${idx}`}
                    className="flex items-center justify-between gap-2 px-4 py-2.5"
                  >
                    <div className="min-w-0">
                      <div className="truncate text-[12.5px] font-medium text-[var(--text)]">
                        {u.deployment_name}
                      </div>
                      <div className="truncate font-mono-code text-[10.5px] text-[var(--text-muted)]">
                        {formatScheduleLabel(u.schedule)}
                      </div>
                    </div>
                    <div
                      className="shrink-0 text-right"
                      title={formatIsoWithOffset(u.scheduled_time, resolvedTimeZone)}
                    >
                      <span className="inline-block rounded-md bg-[var(--info-soft)] px-2 py-0.5 font-mono-code text-[11px] font-medium text-[var(--info)]">
                        {formatRelTime(u.scheduled_time, lang)}
                      </span>
                      <div className="mt-0.5 font-mono-code text-[10px] tnum text-[var(--text-muted)]">
                        {formatDateShort(u.scheduled_time, resolvedTimeZone)}
                      </div>
                    </div>
                  </div>
                ))
              )}
            </div>
          </div>

          {/* Pool health */}
          <div className="rf-card overflow-hidden">
            <div className="flex items-center justify-between border-b border-[var(--border)] px-4 py-3">
              <div className="flex items-center gap-2">
                <Server className="h-4 w-4 text-[var(--ok)]" />
                <h2 className="text-[13.5px] font-semibold text-[var(--text)]">
                  {t('ov.workerHealth')}
                </h2>
              </div>
              <button
                type="button"
                onClick={() => navigate('pools')}
                className="cursor-pointer text-[11.5px] text-[var(--accent)] hover:underline"
              >
                {t('nav.pools')}
              </button>
            </div>
            <div className="divide-y divide-[var(--border-subtle)]">
              {pools.length === 0 ? (
                <div className="px-4 py-5 text-center text-[12px] text-[var(--text-muted)]">
                  {t('pools.empty')}
                </div>
              ) : (
                pools.slice(0, 5).map((p, idx) => {
                  const workers = workerQueries[idx]?.data?.workers ?? [];
                  const live = workers.filter((w) => w.status === 'online').length;
                  const draining = workers.filter((w) => w.status === 'draining').length;
                  const onlineBadgeClass =
                    live > 0
                      ? 'bg-[var(--ok-soft)] text-[var(--ok)]'
                      : 'bg-[var(--neutral-soft)] text-[var(--text-muted)]';
                  return (
                    <div key={p.id} className="flex items-center justify-between px-4 py-2.5">
                      <div className="min-w-0">
                        <div className="truncate font-medium text-[var(--text)]">{p.name}</div>
                        <div className="font-mono-code text-[10.5px] text-[var(--text-muted)]">
                          {p.pool_type}
                        </div>
                      </div>
                      <div className="flex items-center gap-1.5 text-[11px]">
                        {p.paused ? (
                          <span className="rounded-full bg-[var(--warn-soft)] px-2 py-0.5 font-semibold text-[var(--warn)]">
                            {t('label.paused')}
                          </span>
                        ) : (
                          <>
                            {draining > 0 && (
                              <span className="rounded-full bg-[var(--warn-soft)] px-2 py-0.5 font-mono-code font-semibold text-[var(--warn)]">
                                {draining} {t('label.draining')}
                              </span>
                            )}
                            <span
                              className={`rounded-full px-2 py-0.5 font-mono-code font-semibold ${onlineBadgeClass}`}
                            >
                              {live}/{workers.length} {t('label.online')}
                            </span>
                          </>
                        )}
                      </div>
                    </div>
                  );
                })
              )}
            </div>
          </div>

          {/* Live event mini-feed */}
          <div className="rf-card overflow-hidden">
            <div className="flex items-center justify-between border-b border-[var(--border)] px-4 py-3">
              <h2 className="text-[13.5px] font-semibold text-[var(--text)]">{t('ov.liveFeed')}</h2>
              <button
                type="button"
                onClick={() => navigate('events')}
                className="cursor-pointer text-[11.5px] text-[var(--accent)] hover:underline"
              >
                {t('ov.fullStream')}
              </button>
            </div>
            <div className="divide-y divide-[var(--border-subtle)]">
              {liveEvents.length === 0 ? (
                <div className="px-4 py-5 text-center text-[12px] text-[var(--text-muted)]">
                  {t('events.empty')}
                </div>
              ) : (
                liveEvents.slice(0, 6).map((ev) => (
                  <button
                    key={ev.id}
                    type="button"
                    onClick={() => {
                      setSelectedEventId(ev.id);
                      navigate('events');
                    }}
                    className="flex w-full cursor-pointer items-center justify-between gap-2 px-4 py-2 text-left hover:bg-[var(--surface-hover)]"
                  >
                    <span className="truncate font-mono-code text-[11.5px] text-[var(--text-secondary)]">
                      {ev.name}
                    </span>
                    <span
                      className="shrink-0 font-mono-code text-[10.5px] text-[var(--text-muted)] tnum"
                      title={formatIsoWithOffset(ev.occurred_at, resolvedTimeZone)}
                    >
                      {formatClock(ev.occurred_at, resolvedTimeZone)}
                    </span>
                  </button>
                ))
              )}
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
