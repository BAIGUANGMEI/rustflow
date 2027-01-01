import { useEffect, useMemo, useState } from 'react';
import { keepPreviousData, useQuery, useQueryClient } from '@tanstack/react-query';
import { Ban, ChevronLeft, ChevronRight, RotateCcw } from 'lucide-react';
import { api, getConnectionSignal, shouldPausePoll } from '../lib/api';
import { lookupQueries } from '../lib/lookupQueries';
import {
  classifyRunPhase,
  formatDurationMs,
  RUN_FILTER_STATES,
  runDurationMs,
  stateMeta,
  TERMINAL_STATES,
  type RunPhase,
} from '../lib/format';
import { usePoolSummaries } from '../lib/workPools';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { FlowRun, StateType } from '../types/api';
import {
  EmptyState,
  IdChip,
  Modal,
  QueryErrorBanner,
  RunPhaseTag,
  RunTimingCell,
  SegmentedControl,
  Select,
  StateBadge,
} from '../components/ui/Primitives';

const PHASE_ORDER: RunPhase[] = ['active', 'upcoming', 'past'];

function parseMsOrNull(iso: string | null | undefined): number | null {
  if (!iso) return null;
  const ms = Date.parse(iso);
  return Number.isNaN(ms) ? null : ms;
}

function compareByPhase(phase: RunPhase, a: FlowRun, b: FlowRun): number {
  if (phase === 'active') {
    const ta = parseMsOrNull(a.start_time || a.created_at) ?? 0;
    const tb = parseMsOrNull(b.start_time || b.created_at) ?? 0;
    return tb - ta;
  }
  if (phase === 'upcoming') {
    const ta = parseMsOrNull(a.scheduled_start_time || a.created_at);
    const tb = parseMsOrNull(b.scheduled_start_time || b.created_at);
    if (ta == null && tb == null) return 0;
    if (ta == null) return 1;
    if (tb == null) return -1;
    return ta - tb;
  }
  const ta = parseMsOrNull(a.end_time || a.start_time || a.created_at) ?? 0;
  const tb = parseMsOrNull(b.end_time || b.start_time || b.created_at) ?? 0;
  return tb - ta;
}

function phaseRowAccent(phase: RunPhase): { tr: string; firstTd: string } {
  if (phase === 'active') {
    return {
      tr: 'bg-[var(--accent-soft)]/25 hover:bg-[var(--accent-soft)]/40',
      firstTd: 'border-l-[3px] border-l-[var(--accent)]',
    };
  }
  if (phase === 'upcoming') {
    return {
      tr: 'bg-[var(--info-soft)]/20 hover:bg-[var(--info-soft)]/35',
      firstTd: 'border-l-[3px] border-l-[var(--info)]',
    };
  }
  return {
    tr: '',
    firstTd: 'border-l-[3px] border-l-transparent',
  };
}

export function FlowRunsView() {
  const { t } = useI18n();
  const queryClient = useQueryClient();
  const {
    refreshMs,
    authModalOpen,
    openRunDrawer,
    runsPreset,
    clearRunsPreset,
    toast,
    timeZoneOffset,
  } = useWorkbench();

  const [phaseFilter, setPhaseFilter] = useState<'all' | RunPhase>('all');
  const [viewMode, setViewMode] = useState<'grouped' | 'flat'>('grouped');
  const [stateType, setStateType] = useState<StateType | ''>('');
  const [flowId, setFlowId] = useState('');
  const [deploymentId, setDeploymentId] = useState('');
  const [workPoolId, setWorkPoolId] = useState('');
  const [workQueueId, setWorkQueueId] = useState('');
  const [search, setSearch] = useState('');
  const [limit, setLimit] = useState(50);
  const [offset, setOffset] = useState(0);
  const [selectedIds, setSelectedIds] = useState<Set<string>>(() => new Set());
  const [bulkOpen, setBulkOpen] = useState(false);
  const [bulkReason, setBulkReason] = useState('bulk cancelled via Web UI');
  const [bulkBusy, setBulkBusy] = useState(false);
  const [nowTick, setNowTick] = useState(() => Date.now());

  useEffect(() => {
    if (!runsPreset) return;
    if (runsPreset.state_type !== undefined) {
      setStateType(runsPreset.state_type);
      setPhaseFilter('all');
    }
    if (runsPreset.flow_id !== undefined) setFlowId(runsPreset.flow_id);
    if (runsPreset.deployment_id !== undefined) setDeploymentId(runsPreset.deployment_id);
    if (runsPreset.work_pool_id !== undefined) setWorkPoolId(runsPreset.work_pool_id);
    if (runsPreset.work_queue_id !== undefined) setWorkQueueId(runsPreset.work_queue_id);
    setOffset(0);
    clearRunsPreset();
  }, [clearRunsPreset, runsPreset]);

  const flowsQ = useQuery({ ...lookupQueries.flows, staleTime: 20_000 });
  const depsQ = useQuery({
    ...lookupQueries.deployments,
    staleTime: 20_000,
  });
  const poolsQ = usePoolSummaries();
  const queuesQ = useQuery({
    queryKey: ['work-queues', workPoolId],
    queryFn: () => api.listWorkQueues(workPoolId),
    enabled: Boolean(workPoolId),
    staleTime: 15_000,
  });

  const runsQ = useQuery({
    queryKey: [
      'flow-runs',
      {
        stateType,
        phase: phaseFilter !== 'all' && !stateType ? phaseFilter : '',
        flowId,
        deploymentId,
        workPoolId,
        workQueueId,
        limit,
        offset,
      },
    ],
    queryFn: () =>
      api.listFlowRuns({
        state_type: stateType || undefined,
        phase: phaseFilter !== 'all' && !stateType ? phaseFilter : undefined,
        flow_id: flowId || undefined,
        deployment_id: deploymentId || undefined,
        work_pool_id: workPoolId || undefined,
        work_queue_id: workQueueId || undefined,
        limit,
        offset,
      }),
    refetchInterval: (query) =>
      shouldPausePoll(authModalOpen, query.state.error) ? false : refreshMs || false,
    placeholderData: keepPreviousData,
  });

  const flowMap = useMemo(
    () => new Map((flowsQ.data?.flows ?? []).map((f) => [f.id, `${f.namespace}/${f.name}`])),
    [flowsQ.data]
  );
  const depMap = useMemo(
    () => new Map((depsQ.data?.deployments ?? []).map((d) => [d.id, d.name])),
    [depsQ.data]
  );
  const poolMap = useMemo(
    () => new Map((poolsQ.data ?? []).map((p) => [p.id, p.name])),
    [poolsQ.data]
  );

  const rawRuns = runsQ.data?.flow_runs ?? [];
  const searchFilteredRuns = useMemo(() => {
    const q = search.trim().toLowerCase();
    if (!q) return rawRuns;
    return rawRuns.filter((r) => {
      const fName = flowMap.get(r.flow_id) ?? '';
      const dName = r.deployment_id ? (depMap.get(r.deployment_id) ?? '') : '';
      return `${r.name} ${r.id} ${fName} ${dName}`.toLowerCase().includes(q);
    });
  }, [depMap, flowMap, rawRuns, search]);

  const groupedByPhase = useMemo(() => {
    const buckets: Record<RunPhase, FlowRun[]> = { active: [], upcoming: [], past: [] };
    for (const r of searchFilteredRuns) {
      buckets[classifyRunPhase(r.state_type)].push(r);
    }
    buckets.active.sort((a, b) => compareByPhase('active', a, b));
    buckets.upcoming.sort((a, b) => compareByPhase('upcoming', a, b));
    buckets.past.sort((a, b) => compareByPhase('past', a, b));
    return buckets;
  }, [searchFilteredRuns]);

  const activeCount = groupedByPhase.active.length;
  const includesPaused = groupedByPhase.upcoming.some((run) => run.state_type === 'paused');
  const upcomingLabel = t(includesPaused ? 'phase.queuedOrPaused' : 'phase.upcoming');
  const upcomingCount = groupedByPhase.upcoming.length;
  const pastCount = groupedByPhase.past.length;

  useEffect(() => {
    setNowTick(Date.now());
  }, [runsQ.dataUpdatedAt]);

  useEffect(() => {
    if (activeCount === 0 && upcomingCount === 0) return;
    setNowTick(Date.now());
    const id = window.setInterval(() => setNowTick(Date.now()), 1000);
    return () => window.clearInterval(id);
  }, [activeCount, upcomingCount]);

  useEffect(() => {
    setSelectedIds(new Set());
  }, [phaseFilter, stateType, flowId, deploymentId, workPoolId, workQueueId, search, offset, limit]);

  const runs = useMemo(() => {
    if (phaseFilter === 'all') return searchFilteredRuns;
    return groupedByPhase[phaseFilter];
  }, [groupedByPhase, phaseFilter, searchFilteredRuns]);

  const useGroupedSections = viewMode === 'grouped' && phaseFilter === 'all' && !stateType;

  const toggleSelect = (id: string) => {
    setSelectedIds((prev) => {
      const next = new Set(prev);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });
  };

  const allChecked = runs.length > 0 && runs.every((r) => selectedIds.has(r.id));
  const toggleAll = () => {
    if (allChecked) {
      setSelectedIds(new Set());
    } else {
      setSelectedIds(new Set(runs.map((r) => r.id)));
    }
  };

  const selectedCancellable = runs.filter(
    (r) => selectedIds.has(r.id) && !TERMINAL_STATES.has(r.state_type)
  );

  const runBulkCancel = async () => {
    const session = getConnectionSignal();
    setBulkBusy(true);
    let ok = 0;
    let fail = 0;
    const reason = bulkReason.trim() || 'bulk cancelled via Web UI';
    for (const r of selectedCancellable) {
      if (session.aborted) return;
      try {
        await api.cancelFlowRun(r.id, reason);
        ok += 1;
      } catch {
        fail += 1;
      }
    }
    if (session.aborted) return;
    setBulkBusy(false);
    setBulkOpen(false);
    setSelectedIds(new Set());
    toast(`${t('runs.bulkResult')}: ${ok} cancelled${fail ? `, ${fail} failed` : ''}`, fail ? 'warn' : 'ok');
    queryClient.invalidateQueries({ queryKey: ['flow-runs'] });
  };

  const resetFilters = () => {
    setPhaseFilter('all');
    setStateType('');
    setFlowId('');
    setDeploymentId('');
    setWorkPoolId('');
    setWorkQueueId('');
    setSearch('');
    setOffset(0);
  };

  const renderRunRow = (r: FlowRun) => {
    const phase = classifyRunPhase(r.state_type);
    const accent = phaseRowAccent(phase);
    const durationVal =
      phase === 'upcoming' && !r.start_time ? '—' : formatDurationMs(runDurationMs(r, nowTick));
    return (
      <tr key={r.id} className={`rf-row-click ${accent.tr}`} onClick={() => openRunDrawer(r.id)}>
        <td className={accent.firstTd} onClick={(e) => e.stopPropagation()}>
          <input
            type="checkbox"
            aria-label={`Select run ${r.name}`}
            checked={selectedIds.has(r.id)}
            onChange={() => toggleSelect(r.id)}
            className="h-3.5 w-3.5 cursor-pointer accent-[var(--accent)]"
          />
        </td>
        <td>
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
          {flowMap.get(r.flow_id) ?? r.flow_id.slice(0, 8)}
        </td>
        <td className="text-[12px] text-[var(--text-secondary)]">
          {r.deployment_id ? (depMap.get(r.deployment_id) ?? r.deployment_id.slice(0, 8)) : '—'}
        </td>
        <td className="font-mono-code text-[11.5px] text-[var(--text-muted)]">
          {r.work_pool_id ? (poolMap.get(r.work_pool_id) ?? r.work_pool_id.slice(0, 8)) : '—'}
        </td>
        <td>
          <StateBadge state={r.state_type} />
        </td>
        <td
          className={`font-mono-code tnum ${
            phase === 'active' ? 'font-medium text-[var(--accent)]' : 'text-[var(--text-secondary)]'
          }`}
        >
          {durationVal}
        </td>
        <td>
          <RunTimingCell run={r} nowMs={nowTick} />
        </td>
      </tr>
    );
  };

  return (
    <div className="flex flex-col gap-4">
      {(runsQ.error || flowsQ.error || depsQ.error || poolsQ.error) && (
        <QueryErrorBanner
          error={runsQ.error || flowsQ.error || depsQ.error || poolsQ.error}
          onRetry={() => {
            void runsQ.refetch();
            void flowsQ.refetch();
            void depsQ.refetch();
            void poolsQ.refetch();
          }}
        />
      )}
      {/* Multi-facet Filter Panel */}
      <div className="rf-card flex flex-col gap-3 p-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <SegmentedControl
            size="sm"
            ariaLabel={t('col.phase')}
            value={phaseFilter}
            onChange={(next) => {
              setPhaseFilter(next);
              setStateType('');
              setOffset(0);
            }}
            options={[
              {
                value: 'all',
                label:
                  phaseFilter === 'all' && !stateType
                    ? `${t('phase.all')} (${searchFilteredRuns.length})`
                    : t('phase.all'),
              },
              {
                value: 'active',
                label: (
                  <span className="inline-flex items-center gap-1.5">
                    <span className="h-1.5 w-1.5 rounded-full bg-[var(--accent)]" />
                    <span>
                      {phaseFilter === 'all' || phaseFilter === 'active'
                        ? `${t('phase.active')} (${activeCount})`
                        : t('phase.active')}
                    </span>
                  </span>
                ),
              },
              {
                value: 'upcoming',
                label: (
                  <span className="inline-flex items-center gap-1.5">
                    <span className="h-1.5 w-1.5 rounded-full bg-[var(--info)]" />
                    <span>
                      {phaseFilter === 'all' || phaseFilter === 'upcoming'
                        ? `${upcomingLabel} (${upcomingCount})`
                        : upcomingLabel}
                    </span>
                  </span>
                ),
              },
              {
                value: 'past',
                label: (
                  <span className="inline-flex items-center gap-1.5">
                    <span className="h-1.5 w-1.5 rounded-full bg-[var(--text-muted)]" />
                    <span>
                      {phaseFilter === 'all' || phaseFilter === 'past'
                        ? `${t('phase.past')} (${pastCount})`
                        : t('phase.past')}
                    </span>
                  </span>
                ),
              },
            ]}
          />

          <div className="flex items-center gap-2">
            <SegmentedControl
              size="xs"
              ariaLabel="View mode"
              value={viewMode}
              onChange={setViewMode}
              options={[
                { value: 'grouped', label: t('phase.grouped') },
                { value: 'flat', label: t('phase.flat') },
              ]}
            />
            <span className="rounded-md border border-[var(--border)] bg-[var(--surface-2)] px-2 py-0.5 font-mono-code text-[10.5px] font-medium text-[var(--text-secondary)]">
              {timeZoneOffset}
            </span>
          </div>
        </div>

        <div className="flex flex-wrap items-center gap-1.5">
          {RUN_FILTER_STATES.map((st) => {
            const active = stateType === st && (st !== '' || phaseFilter === 'all');
            const meta = st ? stateMeta(st) : null;
            return (
              <button
                key={st || 'all'}
                type="button"
                aria-pressed={active}
                onClick={() => {
                  setStateType(st);
                  setPhaseFilter('all');
                  setOffset(0);
                }}
                className={`rf-btn rf-btn-xs ${active ? 'rf-btn-toggle-active' : 'rf-btn-toggle'}`}
              >
                {meta && (
                  <span
                    className="h-1.5 w-1.5 shrink-0 rounded-full"
                    style={{ background: meta.color }}
                  />
                )}
                <span>{meta ? meta.label : t('label.allStates')}</span>
              </button>
            );
          })}
        </div>

        <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2 lg:grid-cols-5">
          <Select
            ariaLabel={t('col.flow')}
            className="w-full"
            value={flowId}
            onValueChange={(val) => {
              setFlowId(val);
              setOffset(0);
            }}
            options={[
              { value: '', label: t('label.allFlows') },
              ...(flowsQ.data?.flows ?? []).map((f) => ({
                value: f.id,
                label: `${f.namespace}/${f.name}`,
              })),
            ]}
          />

          <Select
            ariaLabel={t('col.deployment')}
            className="w-full"
            value={deploymentId}
            onValueChange={(val) => {
              setDeploymentId(val);
              setOffset(0);
            }}
            options={[
              { value: '', label: t('label.allDeployments') },
              ...(depsQ.data?.deployments ?? []).map((d) => ({
                value: d.id,
                label: d.name,
              })),
            ]}
          />

          <Select
            ariaLabel={t('col.pool')}
            className="w-full"
            value={workPoolId}
            onValueChange={(val) => {
              setWorkPoolId(val);
              setWorkQueueId('');
              setOffset(0);
            }}
            options={[
              { value: '', label: t('label.allPools') },
              ...(poolsQ.data ?? []).map((p) => ({
                value: p.id,
                label: p.name,
              })),
            ]}
          />

          <Select
            ariaLabel={t('col.queue')}
            className="w-full"
            value={workQueueId}
            disabled={!workPoolId}
            onValueChange={(val) => {
              setWorkQueueId(val);
              setOffset(0);
            }}
            options={[
              { value: '', label: t('label.allQueues') },
              ...(queuesQ.data?.work_queues ?? []).map((q) => ({
                value: q.id,
                label: `${q.name} (P${q.priority})`,
              })),
            ]}
          />

          <div className="flex gap-1.5">
            <input
              type="search"
              className="rf-input"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder={t('runs.searchPlaceholder')}
            />
            <button
              type="button"
              className="rf-btn rf-btn-ghost rf-btn-icon shrink-0"
              onClick={resetFilters}
              title={t('btn.resetFilters')}
              aria-label={t('btn.resetFilters')}
            >
              <RotateCcw className="h-3.5 w-3.5" />
            </button>
          </div>
        </div>
      </div>

      {/* Bulk action bar */}
      {selectedIds.size > 0 && (
        <div className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-[var(--accent)]/40 bg-[var(--accent-soft)] px-4 py-2.5 text-[12.5px]">
          <span className="font-medium text-[var(--text)]">
            {selectedIds.size} {t('label.selected')} ({selectedCancellable.length} cancellable)
          </span>
          <div className="flex items-center gap-2">
            <button
              type="button"
              className="rf-btn rf-btn-ghost rf-btn-xs"
              onClick={() => setSelectedIds(new Set())}
            >
              {t('btn.clear')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-danger rf-btn-xs"
              disabled={selectedCancellable.length === 0}
              onClick={() => setBulkOpen(true)}
            >
              <Ban className="h-3 w-3" />
              <span>{t('btn.bulkCancel')}</span>
            </button>
          </div>
        </div>
      )}

      {/* Table */}
      <div className="rf-card overflow-hidden">
        <div className="overflow-x-auto">
          <table className="rf-table">
            <thead>
              <tr>
                <th className="w-10">
                  <input
                    type="checkbox"
                    aria-label="Select all runs"
                    checked={allChecked}
                    onChange={toggleAll}
                    className="h-3.5 w-3.5 cursor-pointer accent-[var(--accent)]"
                  />
                </th>
                <th>{t('col.run')}</th>
                <th>{t('col.flow')}</th>
                <th>{t('col.deployment')}</th>
                <th>{t('col.pool')}</th>
                <th>{t('col.state')}</th>
                <th>{t('col.duration')}</th>
                <th>{t('col.timeline')}</th>
              </tr>
            </thead>
            <tbody>
              {runs.length === 0 ? (
                <tr>
                  <td colSpan={8}>
                    <EmptyState message={t('runs.empty')} />
                  </td>
                </tr>
              ) : useGroupedSections ? (
                PHASE_ORDER.flatMap((phase) => {
                  const items = groupedByPhase[phase];
                  if (items.length === 0) return [];
                  return [
                    <tr key={`section-${phase}`} data-phase-section={phase} className="bg-[var(--surface-2)]">
                      <td colSpan={8} className="border-y border-[var(--border)] px-3 py-1.5">
                        <div className="flex items-center gap-2">
                          <RunPhaseTag phase={phase} includesPaused={includesPaused} />
                          <span className="font-mono-code text-[11px] tnum text-[var(--text-muted)]">
                            {items.length}
                          </span>
                        </div>
                      </td>
                    </tr>,
                    ...items.map((r) => renderRunRow(r)),
                  ];
                })
              ) : (
                runs.map((r) => renderRunRow(r))
              )}
            </tbody>
          </table>
        </div>

        {/* Pagination */}
        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-[var(--border)] bg-[var(--surface-2)] px-4 py-2.5 text-[12px]">
          <div className="flex items-center gap-2 text-[var(--text-muted)]">
            <span>
              {t('runs.page')} {Math.floor(offset / limit) + 1} · {rawRuns.length} rows
            </span>
            <Select
              ariaLabel="Page size"
              size="sm"
              className="min-w-[102px]"
              value={String(limit)}
              onValueChange={(val) => {
                setLimit(Number(val));
                setOffset(0);
              }}
              options={[
                { value: '25', label: '25 / page' },
                { value: '50', label: '50 / page' },
                { value: '100', label: '100 / page' },
              ]}
            />
          </div>
          <div className="flex items-center gap-1.5">
            <button
              type="button"
              className="rf-btn rf-btn-ghost rf-btn-xs"
              disabled={offset === 0}
              onClick={() => setOffset((o) => Math.max(0, o - limit))}
            >
              <ChevronLeft className="h-3.5 w-3.5" />
              <span>{t('btn.prev')}</span>
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-ghost rf-btn-xs"
              disabled={rawRuns.length < limit}
              onClick={() => setOffset((o) => o + limit)}
            >
              <span>{t('btn.next')}</span>
              <ChevronRight className="h-3.5 w-3.5" />
            </button>
          </div>
        </div>
      </div>

      {/* Bulk Cancel Confirm Modal */}
      <Modal
        open={bulkOpen}
        title={t('runs.bulkCancelTitle')}
        onClose={() => setBulkOpen(false)}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setBulkOpen(false)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-danger"
              disabled={bulkBusy || selectedCancellable.length === 0}
              onClick={() => void runBulkCancel()}
            >
              {t('btn.bulkCancel')} ({selectedCancellable.length})
            </button>
          </>
        }
      >
        <div className="flex flex-col gap-3">
          <p className="m-0 text-[12.5px] text-[var(--text-secondary)]">
            {t('runs.bulkCancelDesc')}
          </p>
          <input
            className="rf-input"
            value={bulkReason}
            onChange={(e) => setBulkReason(e.target.value)}
          />
        </div>
      </Modal>
    </div>
  );
}
