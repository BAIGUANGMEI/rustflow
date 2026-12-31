import { useEffect, useMemo, useState } from 'react';
import { keepPreviousData, useQuery, useQueryClient } from '@tanstack/react-query';
import { Ban, ChevronLeft, ChevronRight, RotateCcw } from 'lucide-react';
import { api } from '../lib/api';
import {
  formatDurationMs,
  formatRelTime,
  RUN_FILTER_STATES,
  runDurationMs,
  stateMeta,
  TERMINAL_STATES,
} from '../lib/format';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { StateType } from '../types/api';
import { EmptyState, IdChip, Modal, Select, StateBadge } from '../components/ui/Primitives';

export function FlowRunsView() {
  const { t, lang } = useI18n();
  const queryClient = useQueryClient();
  const { refreshMs, openRunDrawer, runsPreset, clearRunsPreset, toast } = useWorkbench();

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

  useEffect(() => {
    if (!runsPreset) return;
    if (runsPreset.state_type !== undefined) setStateType(runsPreset.state_type);
    if (runsPreset.flow_id !== undefined) setFlowId(runsPreset.flow_id);
    if (runsPreset.deployment_id !== undefined) setDeploymentId(runsPreset.deployment_id);
    if (runsPreset.work_pool_id !== undefined) setWorkPoolId(runsPreset.work_pool_id);
    if (runsPreset.work_queue_id !== undefined) setWorkQueueId(runsPreset.work_queue_id);
    setOffset(0);
    clearRunsPreset();
  }, [clearRunsPreset, runsPreset]);

  const flowsQ = useQuery({ queryKey: ['flows'], queryFn: () => api.listFlows(200), staleTime: 20_000 });
  const depsQ = useQuery({
    queryKey: ['deployments'],
    queryFn: () => api.listDeployments(200),
    staleTime: 20_000,
  });
  const poolsQ = useQuery({
    queryKey: ['work-pools'],
    queryFn: () => api.listWorkPools(100),
    staleTime: 20_000,
  });
  const queuesQ = useQuery({
    queryKey: ['work-queues', workPoolId],
    queryFn: () => api.listWorkQueues(workPoolId),
    enabled: Boolean(workPoolId),
    staleTime: 15_000,
  });

  const runsQ = useQuery({
    queryKey: ['flow-runs', { stateType, flowId, deploymentId, workPoolId, workQueueId, limit, offset }],
    queryFn: () =>
      api.listFlowRuns({
        state_type: stateType || undefined,
        flow_id: flowId || undefined,
        deployment_id: deploymentId || undefined,
        work_pool_id: workPoolId || undefined,
        work_queue_id: workQueueId || undefined,
        limit,
        offset,
      }),
    refetchInterval: refreshMs || false,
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
    () => new Map((poolsQ.data?.work_pools ?? []).map((p) => [p.id, p.name])),
    [poolsQ.data]
  );

  const rawRuns = runsQ.data?.flow_runs ?? [];
  const runs = useMemo(() => {
    const q = search.trim().toLowerCase();
    if (!q) return rawRuns;
    return rawRuns.filter((r) => {
      const fName = flowMap.get(r.flow_id) ?? '';
      const dName = r.deployment_id ? (depMap.get(r.deployment_id) ?? '') : '';
      return `${r.name} ${r.id} ${fName} ${dName}`.toLowerCase().includes(q);
    });
  }, [depMap, flowMap, rawRuns, search]);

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
    setBulkBusy(true);
    let ok = 0;
    let fail = 0;
    const reason = bulkReason.trim() || 'bulk cancelled via Web UI';
    for (const r of selectedCancellable) {
      try {
        await api.cancelFlowRun(r.id, reason);
        ok += 1;
      } catch {
        fail += 1;
      }
    }
    setBulkBusy(false);
    setBulkOpen(false);
    setSelectedIds(new Set());
    toast(`${t('runs.bulkResult')}: ${ok} cancelled${fail ? `, ${fail} failed` : ''}`, fail ? 'warn' : 'ok');
    queryClient.invalidateQueries({ queryKey: ['flow-runs'] });
  };

  const resetFilters = () => {
    setStateType('');
    setFlowId('');
    setDeploymentId('');
    setWorkPoolId('');
    setWorkQueueId('');
    setSearch('');
    setOffset(0);
  };

  return (
    <div className="flex flex-col gap-4">
      {/* Multi-facet Filter Panel */}
      <div className="rf-card flex flex-col gap-3 p-4">
        <div className="flex flex-wrap items-center gap-1.5">
          {RUN_FILTER_STATES.map((st) => {
            const active = stateType === st;
            const meta = st ? stateMeta(st) : null;
            return (
              <button
                key={st || 'all'}
                type="button"
                aria-pressed={active}
                onClick={() => {
                  setStateType(st);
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
              ...(poolsQ.data?.work_pools ?? []).map((p) => ({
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
                <th>{t('col.when')}</th>
              </tr>
            </thead>
            <tbody>
              {runs.length === 0 ? (
                <tr>
                  <td colSpan={8}>
                    <EmptyState message={t('runs.empty')} />
                  </td>
                </tr>
              ) : (
                runs.map((r) => (
                  <tr key={r.id} className="rf-row-click" onClick={() => openRunDrawer(r.id)}>
                    <td onClick={(e) => e.stopPropagation()}>
                      <input
                        type="checkbox"
                        aria-label={`Select run ${r.name}`}
                        checked={selectedIds.has(r.id)}
                        onChange={() => toggleSelect(r.id)}
                        className="h-3.5 w-3.5 cursor-pointer accent-[var(--accent)]"
                      />
                    </td>
                    <td>
                      <div className="font-medium text-[var(--text)]">{r.name}</div>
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
                    <td className="font-mono-code tnum text-[var(--text-secondary)]">
                      {formatDurationMs(runDurationMs(r))}
                    </td>
                    <td className="font-mono-code text-[11.5px] text-[var(--text-muted)]">
                      {formatRelTime(r.start_time || r.created_at, lang)}
                    </td>
                  </tr>
                ))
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
