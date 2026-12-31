import { useEffect, useMemo, useState } from 'react';
import { keepPreviousData, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { CalendarClock, History, Layers, Pencil, Play, Plus, Trash2 } from 'lucide-react';
import { api } from '../lib/api';
import {
  effectiveSchedules,
  formatIsoWithOffset,
  formatPullStepBadge,
  formatScheduleLabel,
} from '../lib/format';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type {
  CollisionStrategy,
  Deployment,
  MisfirePolicy,
  PullStep,
  Schedule,
} from '../types/api';
import {
  ConfirmModal,
  EmptyState,
  IdChip,
  Modal,
  QueryErrorBanner,
  Select,
  SwitchToggle,
} from '../components/ui/Primitives';
import { SchemaParamForm } from '../components/forms/SchemaParamForm';
import { PullStepsBuilder } from '../components/forms/PullStepsBuilder';
import { seedParamsFromSchema } from '../lib/schemaForm';

interface ScheduleDraft {
  kind: 'cron' | 'interval' | 'rrule';
  value: string;
  timezone: string;
  anchor_time?: string | null;
}

function toScheduleDrafts(dep: Deployment | null): ScheduleDraft[] {
  if (!dep) return [];
  return effectiveSchedules(dep).map((s) => {
    if (s.kind === 'cron') return { kind: 'cron', value: s.expression, timezone: s.timezone || 'UTC' };
    if (s.kind === 'interval') {
      return { kind: 'interval', value: String(s.seconds), timezone: 'UTC', anchor_time: s.anchor_time ?? null };
    }
    return { kind: 'rrule', value: s.rrule, timezone: s.timezone || 'UTC' };
  });
}

interface ParsedSchedules {
  schedules: Schedule[];
  error?: { key: 'dep.emptySchedule' | 'dep.invalidInterval'; index: number };
}

// The server stores the step as a signed 64-bit number of microseconds.
const MAX_INTERVAL_SECONDS = 9_223_372_036_854;

function parseSchedules(drafts: ScheduleDraft[]): ParsedSchedules {
  const out: Schedule[] = [];
  for (const [index, d] of drafts.entries()) {
    const v = d.value.trim();
    if (!v) return { schedules: [], error: { key: 'dep.emptySchedule', index } };
    if (d.kind === 'cron') out.push({ kind: 'cron', expression: v, timezone: d.timezone.trim() || 'UTC' });
    else if (d.kind === 'interval') {
      const secs = Number(v);
      if (!/^\d+$/.test(v) || secs < 1 || secs > MAX_INTERVAL_SECONDS) {
        return { schedules: [], error: { key: 'dep.invalidInterval', index } };
      }
      out.push({ kind: 'interval', seconds: secs, anchor_time: d.anchor_time ?? null });
    } else {
      out.push({ kind: 'rrule', rrule: v, timezone: d.timezone.trim() || 'UTC' });
    }
  }
  return { schedules: out };
}

export function DeploymentsView() {
  const { t } = useI18n();
  const queryClient = useQueryClient();
  const { navigate, openRunDrawer, toast, resolvedTimeZone } = useWorkbench();

  const flowsQ = useQuery({ queryKey: ['flows'], queryFn: () => api.listFlows(200), placeholderData: keepPreviousData });
  const depsQ = useQuery({
    queryKey: ['deployments'],
    queryFn: () => api.listDeployments(200),
    placeholderData: keepPreviousData,
  });
  const poolsQ = useQuery({ queryKey: ['work-pools'], queryFn: () => api.listWorkPools(100), staleTime: 20_000 });
  const blocksQ = useQuery({ queryKey: ['blocks'], queryFn: () => api.listBlocks(200), staleTime: 20_000 });

  const pools = poolsQ.data?.work_pools ?? [];
  const flows = flowsQ.data?.flows ?? [];
  const deps = depsQ.data?.deployments ?? [];
  const flowMap = useMemo(() => new Map(flows.map((f) => [f.id, `${f.namespace}/${f.name}`])), [flows]);
  const poolMap = useMemo(() => new Map(pools.map((p) => [p.id, p.name])), [pools]);

  // Deployment Modal state
  const [depModalOpen, setDepModalOpen] = useState(false);
  const [editingDep, setEditingDep] = useState<Deployment | null>(null);
  const [dName, setDName] = useState('');
  const [dFlowId, setDFlowId] = useState('');
  const [dPoolId, setDPoolId] = useState('');
  const [dQueueId, setDQueueId] = useState('');
  const [dCap, setDCap] = useState('');
  const [dCollision, setDCollision] = useState<CollisionStrategy>('enqueue');
  const [dMisfirePolicy, setDMisfirePolicy] = useState<MisfirePolicy>('catch_up_latest');
  const [dCatchupWindow, setDCatchupWindow] = useState('');
  const [dLateExpiration, setDLateExpiration] = useState('');
  const [dEntrypoint, setDEntrypoint] = useState('');
  const [dWorkingDir, setDWorkingDir] = useState('');
  const [dSchedules, setDSchedules] = useState<ScheduleDraft[]>([]);
  const { schedules, error: invalidSchedule } = useMemo(() => parseSchedules(dSchedules), [dSchedules]);
  const scheduleError = invalidSchedule
    ? t(invalidSchedule.key, { row: String(invalidSchedule.index + 1), max: String(MAX_INTERVAL_SECONDS) })
    : '';
  const updateSchedule = (index: number, changes: Partial<ScheduleDraft>) =>
    setDSchedules((prev) => prev.map((row, i) => (i === index ? { ...row, ...changes } : row)));
  const [dParamsRaw, setDParamsRaw] = useState('{}');
  const [dPullSteps, setDPullSteps] = useState<PullStep[]>([]);
  const [dPullStepsErr, setDPullStepsErr] = useState('');
  const [dPaused, setDPaused] = useState(false);
  const [previewOcc, setPreviewOcc] = useState<string[]>([]);
  const [previewErr, setPreviewErr] = useState('');
  const [previewLoading, setPreviewLoading] = useState(false);

  // Trigger Modal state
  const [triggerDep, setTriggerDep] = useState<Deployment | null>(null);
  const [confirmDeleteDep, setConfirmDeleteDep] = useState<Deployment | null>(null);
  const [trigName, setTrigName] = useState('');
  const [trigParams, setTrigParams] = useState<Record<string, unknown>>({});
  const [trigErrors, setTrigErrors] = useState<string[]>([]);

  // Backfill Modal state
  const [backfillDep, setBackfillDep] = useState<Deployment | null>(null);
  const [bfStart, setBfStart] = useState('');
  const [bfEnd, setBfEnd] = useState('');
  const [bfMax, setBfMax] = useState(24);
  const [bfParams, setBfParams] = useState('{}');

  // Flow Modal state
  const [flowModalOpen, setFlowModalOpen] = useState(false);
  const [fNs, setFNs] = useState('default');
  const [fName, setFName] = useState('');
  const [fLabels, setFLabels] = useState('');

  const openDepModal = (dep: Deployment | null) => {
    setEditingDep(dep);
    setDName(dep?.name ?? '');
    setDFlowId(dep?.flow_id ?? flows[0]?.id ?? '');
    setDPoolId(dep?.work_pool_id ?? '');
    setDQueueId(dep?.work_queue_id ?? '');
    setDCap(dep?.concurrency_limit != null ? String(dep.concurrency_limit) : '');
    setDCollision(dep?.collision_strategy ?? 'enqueue');
    setDMisfirePolicy(dep?.misfire_policy ?? 'catch_up_latest');
    setDCatchupWindow(dep?.catchup_window_secs != null ? String(dep.catchup_window_secs) : '');
    setDLateExpiration(dep?.late_run_expiration_secs != null ? String(dep.late_run_expiration_secs) : '');
    setDEntrypoint(dep?.entrypoint ?? '');
    setDWorkingDir(dep?.working_dir ?? '');
    setDSchedules(toScheduleDrafts(dep));
    setDParamsRaw(JSON.stringify(dep?.parameters ?? {}, null, 2));
    setDPullSteps(dep?.pull_steps ?? []);
    setDPullStepsErr('');
    setDPaused(dep?.paused ?? false);
    setPreviewOcc([]);
    setPreviewErr('');
    setDepModalOpen(true);
  };

  // Live schedule preview via POST /api/v1/schedules/preview
  useEffect(() => {
    if (!depModalOpen) return;
    setPreviewOcc([]);
    setPreviewErr('');
    setPreviewLoading(schedules.length > 0);
    if (!schedules.length) return;
    const controller = new AbortController();
    const { signal } = controller;
    const timer = window.setTimeout(async () => {
      try {
        const res = await api.previewSchedules(schedules, 5, editingDep?.created_at, signal);
        if (!signal.aborted) setPreviewOcc(res.occurrences);
      } catch (err) {
        if (!signal.aborted) setPreviewErr((err as Error).message);
      } finally {
        if (!signal.aborted) setPreviewLoading(false);
      }
    }, 400);
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [schedules, depModalOpen, editingDep?.created_at]);

  const saveDepMut = useMutation({
    mutationFn: async () => {
      const parsedParams = JSON.parse(dParamsRaw || '{}') as unknown;
      if (!parsedParams || typeof parsedParams !== 'object' || Array.isArray(parsedParams)) {
        throw new Error('Parameters must be a JSON object');
      }
      const parameters = parsedParams as Record<string, unknown>;
      if (scheduleError) throw new Error(scheduleError);
      if (dPullStepsErr) throw new Error(dPullStepsErr);
      let concurrencyLimit: number | null = null;
      if (dCap.trim() !== '') {
        const parsed = Number(dCap);
        if (!Number.isInteger(parsed) || parsed < 1) {
          throw new Error('Concurrency limit must be an integer >= 1');
        }
        concurrencyLimit = parsed;
      }
      let catchupWindowSecs: number | null = null;
      if (dCatchupWindow.trim() !== '') {
        const parsed = Number(dCatchupWindow);
        if (!Number.isInteger(parsed) || parsed < 0) {
          throw new Error('Catch-up window must be a non-negative integer');
        }
        catchupWindowSecs = parsed;
      }
      let lateRunExpirationSecs: number | null = null;
      if (dLateExpiration.trim() !== '') {
        const parsed = Number(dLateExpiration);
        if (!Number.isInteger(parsed) || parsed < 0) {
          throw new Error('Late run expiration must be a non-negative integer');
        }
        lateRunExpirationSecs = parsed;
      }
      return api.upsertDeployment({
        flow_id: dFlowId,
        work_pool_id: dPoolId || null,
        work_queue_id: dQueueId || null,
        name: dName.trim(),
        schedule: schedules[0] ?? null,
        schedules,
        parameters,
        parameter_schema: editingDep?.parameter_schema ?? {},
        concurrency_limit: concurrencyLimit,
        collision_strategy: dCollision,
        misfire_policy: dMisfirePolicy,
        catchup_window_secs: catchupWindowSecs,
        late_run_expiration_secs: lateRunExpirationSecs,
        entrypoint: dEntrypoint.trim() || null,
        working_dir: dWorkingDir.trim() || null,
        pull_steps: dPullSteps,
        paused: dPaused,
      });
    },
    onSuccess: () => {
      toast(t('label.saved'), 'ok');
      setDepModalOpen(false);
      queryClient.invalidateQueries({ queryKey: ['deployments'] });
      queryClient.invalidateQueries({ queryKey: ['upcoming-deployments'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const togglePausedMut = useMutation({
    mutationFn: (dep: Deployment) =>
      api.upsertDeployment({
        flow_id: dep.flow_id,
        work_pool_id: dep.work_pool_id,
        work_queue_id: dep.work_queue_id,
        name: dep.name,
        schedule: dep.schedule,
        schedules: effectiveSchedules(dep),
        parameters: dep.parameters ?? {},
        parameter_schema: dep.parameter_schema ?? {},
        concurrency_limit: dep.concurrency_limit,
        collision_strategy: dep.collision_strategy,
        misfire_policy: dep.misfire_policy ?? 'catch_up_latest',
        catchup_window_secs: dep.catchup_window_secs ?? null,
        late_run_expiration_secs: dep.late_run_expiration_secs ?? null,
        entrypoint: dep.entrypoint,
        working_dir: dep.working_dir,
        pull_steps: dep.pull_steps ?? [],
        paused: !dep.paused,
      }),
    onSuccess: () => {
      toast(t('label.saved'), 'ok');
      queryClient.invalidateQueries({ queryKey: ['deployments'] });
      queryClient.invalidateQueries({ queryKey: ['upcoming-deployments'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const deleteDepMut = useMutation({
    mutationFn: (id: string) => api.deleteDeployment(id),
    onSuccess: () => {
      toast(t('label.deleted'), 'ok');
      queryClient.invalidateQueries({ queryKey: ['deployments'] });
      queryClient.invalidateQueries({ queryKey: ['upcoming-deployments'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const triggerMut = useMutation({
    mutationFn: () =>
      api.triggerDeployment(triggerDep!.id, {
        name: trigName.trim() || undefined,
        parameters: trigParams,
      }),
    onSuccess: (res) => {
      toast(`Triggered ${res.flow_run.name}`, 'ok');
      setTriggerDep(null);
      queryClient.invalidateQueries({ queryKey: ['flow-runs'] });
      openRunDrawer(res.flow_run.id);
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const backfillMut = useMutation({
    mutationFn: async () => {
      const parsedParams = JSON.parse(bfParams || '{}') as unknown;
      if (!parsedParams || typeof parsedParams !== 'object' || Array.isArray(parsedParams)) {
        throw new Error('Backfill parameters must be a JSON object');
      }
      const parameters = parsedParams as Record<string, unknown>;
      return api.backfillDeployment(backfillDep!.id, {
        start_time: bfStart.trim(),
        end_time: bfEnd.trim(),
        max_runs: bfMax,
        parameters,
      });
    },
    onSuccess: (res) => {
      toast(`Scheduled ${res.count} backfill runs`, 'ok');
      setBackfillDep(null);
      queryClient.invalidateQueries({ queryKey: ['flow-runs'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const saveFlowMut = useMutation({
    mutationFn: async () => {
      const identity = { namespace: fNs.trim(), name: fName.trim() };
      if (!fLabels.trim()) return api.upsertFlow(identity);
      let parsedLabels: unknown;
      try {
        parsedLabels = JSON.parse(fLabels);
      } catch {
        throw new Error(t('dep.flowLabelsInvalid'));
      }
      if (!parsedLabels || typeof parsedLabels !== 'object' || Array.isArray(parsedLabels)) {
        throw new Error(t('dep.flowLabelsInvalid'));
      }
      const labels = parsedLabels as Record<string, unknown>;
      return api.upsertFlow({ ...identity, labels });
    },
    onSuccess: () => {
      toast(t('label.saved'), 'ok');
      setFlowModalOpen(false);
      queryClient.invalidateQueries({ queryKey: ['flows'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const openBackfill = (dep: Deployment) => {
    const now = new Date();
    setBfStart(`${new Date(now.getTime() - 24 * 3600_000).toISOString().slice(0, 19)}Z`);
    setBfEnd(`${now.toISOString().slice(0, 19)}Z`);
    setBfMax(24);
    setBfParams(JSON.stringify(dep.parameters ?? {}, null, 2));
    setBackfillDep(dep);
  };

  const queuesQ = useQuery({
    queryKey: ['work-queues', dPoolId],
    queryFn: () => api.listWorkQueues(dPoolId),
    enabled: depModalOpen && Boolean(dPoolId),
    staleTime: 20_000,
  });
  const selectedPoolQueues = queuesQ.data?.work_queues ?? [];

  return (
    <div className="flex flex-col gap-5">
      {(depsQ.error || flowsQ.error || poolsQ.error || blocksQ.error) && (
        <QueryErrorBanner
          error={depsQ.error || flowsQ.error || poolsQ.error || blocksQ.error}
          onRetry={() => {
            void depsQ.refetch();
            void flowsQ.refetch();
            void poolsQ.refetch();
            void blocksQ.refetch();
          }}
        />
      )}
      {/* Deployments table */}
      <div className="rf-card overflow-hidden">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[var(--border)] px-4 py-3">
          <div className="flex items-center gap-2">
            <Layers className="h-4 w-4 text-[var(--accent)]" />
            <h2 className="text-[13.5px] font-semibold text-[var(--text)]">
              Deployments ({deps.length})
            </h2>
          </div>
          <button
            type="button"
            className="rf-btn rf-btn-primary rf-btn-sm"
            onClick={() => openDepModal(null)}
          >
            <Plus className="h-3.5 w-3.5" />
            <span>{t('btn.newDeployment')}</span>
          </button>
        </div>

        <div className="overflow-x-auto">
          <table className="rf-table">
            <thead>
              <tr>
                <th>{t('label.name')}</th>
                <th>{t('col.flow')}</th>
                <th>{t('col.pool')}</th>
                <th>{t('col.schedule')}</th>
                <th>{t('col.pullSteps')}</th>
                <th>{t('col.policy')}</th>
                <th>{t('label.active')}</th>
                <th>{t('label.actions')}</th>
              </tr>
            </thead>
            <tbody>
              {deps.length === 0 ? (
                <tr>
                  <td colSpan={8}>
                    <EmptyState message={t('dep.empty')} />
                  </td>
                </tr>
              ) : (
                deps.map((dep) => {
                  const scheds = effectiveSchedules(dep);
                  return (
                    <tr key={dep.id}>
                      <td>
                        <div className="font-semibold text-[var(--text)]">{dep.name}</div>
                        <div className="mt-0.5 flex flex-wrap items-center gap-1.5">
                          <IdChip id={dep.id} />
                          <span className="font-mono-code text-[10.5px] text-[var(--text-muted)]">
                            v{dep.version}
                          </span>
                        </div>
                      </td>
                      <td className="font-mono-code text-[11.5px] text-[var(--text-secondary)]">
                        {flowMap.get(dep.flow_id) ?? dep.flow_id.slice(0, 8)}
                      </td>
                      <td className="font-mono-code text-[11.5px] text-[var(--text-muted)]">
                        {dep.work_pool_id ? (poolMap.get(dep.work_pool_id) ?? dep.work_pool_id.slice(0, 8)) : '—'}
                      </td>
                      <td>
                        <div className="flex flex-wrap gap-1">
                          {scheds.length === 0 ? (
                            <span className="rounded-md bg-[var(--neutral-soft)] px-2 py-0.5 text-[11px] text-[var(--text-muted)]">
                              {t('label.manual')}
                            </span>
                          ) : (
                            scheds.map((s, idx) => (
                              <span
                                key={idx}
                                className="rounded-md bg-[var(--info-soft)] px-2 py-0.5 font-mono-code text-[10.5px] text-[var(--info)]"
                              >
                                {formatScheduleLabel(s)}
                              </span>
                            ))
                          )}
                        </div>
                      </td>
                      <td>
                        <div className="flex max-w-[220px] flex-wrap gap-1">
                          {dep.pull_steps?.length > 0 ? (
                            dep.pull_steps.map((ps, idx) => (
                              <span
                                key={idx}
                                className="rounded-md bg-[var(--violet-soft)] px-1.5 py-0.5 font-mono-code text-[10.5px] text-[var(--violet)]"
                              >
                                {formatPullStepBadge(ps)}
                              </span>
                            ))
                          ) : dep.entrypoint ? (
                            <span className="truncate font-mono-code text-[11px] text-[var(--text-secondary)]" title={dep.entrypoint}>
                              {dep.entrypoint}
                            </span>
                          ) : (
                            <span className="text-[var(--text-muted)]">—</span>
                          )}
                        </div>
                      </td>
                      <td className="font-mono-code text-[11px] text-[var(--text-muted)]">
                        <div>
                          {dep.concurrency_limit != null
                            ? `${dep.concurrency_limit} · ${dep.collision_strategy}`
                            : t('label.unlimited')}
                        </div>
                        <div className="mt-0.5 flex flex-wrap gap-1">
                          <span className="rounded bg-[var(--surface-3)] px-1.5 py-0.5 text-[10px] text-[var(--text-secondary)]">
                            {dep.misfire_policy ?? 'catch_up_latest'}
                            {dep.catchup_window_secs != null ? ` · ${dep.catchup_window_secs}s` : ''}
                            {dep.late_run_expiration_secs != null
                              ? dep.late_run_expiration_secs === 0
                                ? ' · exp off'
                                : ` · exp ${dep.late_run_expiration_secs}s`
                              : ''}
                          </span>
                        </div>
                      </td>
                      <td>
                        <SwitchToggle
                          checked={!dep.paused}
                          tone="ok"
                          loading={togglePausedMut.isPending && togglePausedMut.variables?.id === dep.id}
                          label={`Toggle ${dep.name}`}
                          onChange={() => togglePausedMut.mutate(dep)}
                        />
                      </td>
                      <td>
                        <div className="flex items-center gap-1">
                          <button
                            type="button"
                            className="rf-btn rf-btn-primary rf-btn-xs"
                            onClick={() => {
                              setTriggerDep(dep);
                              setTrigName('');
                              setTrigParams({
                                ...seedParamsFromSchema(dep.parameter_schema),
                                ...(dep.parameters ?? {}),
                              });
                              setTrigErrors([]);
                            }}
                          >
                            <Play className="h-3 w-3" />
                            <span>{t('btn.run')}</span>
                          </button>
                          {scheds.length > 0 && (
                            <button
                              type="button"
                              className="rf-btn rf-btn-ghost rf-btn-xs rf-btn-icon"
                              onClick={() => openBackfill(dep)}
                              title={t('btn.backfill')}
                              aria-label={t('btn.backfill')}
                            >
                              <History className="h-3 w-3" />
                            </button>
                          )}
                          <button
                            type="button"
                            className="rf-btn rf-btn-ghost rf-btn-xs rf-btn-icon"
                            onClick={() => openDepModal(dep)}
                            title={t('btn.edit')}
                            aria-label={t('btn.edit')}
                          >
                            <Pencil className="h-3 w-3" />
                          </button>
                          <button
                            type="button"
                            className="rf-btn rf-btn-danger rf-btn-xs rf-btn-icon"
                            onClick={() => setConfirmDeleteDep(dep)}
                            title={t('btn.delete')}
                            aria-label={t('btn.delete')}
                          >
                            <Trash2 className="h-3 w-3" />
                          </button>
                        </div>
                      </td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </div>

      {/* Flows table */}
      <div className="rf-card overflow-hidden">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[var(--border)] px-4 py-3">
          <h2 className="text-[13.5px] font-semibold text-[var(--text)]">
            {t('dep.flowsTitle')} ({flows.length})
          </h2>
          <button
            type="button"
            className="rf-btn rf-btn-ghost rf-btn-sm"
            onClick={() => {
              setFNs('default');
              setFName('');
              setFLabels('');
              setFlowModalOpen(true);
            }}
          >
            <Plus className="h-3.5 w-3.5" />
            <span>{t('btn.newFlow')}</span>
          </button>
        </div>

        <div className="overflow-x-auto">
          <table className="rf-table">
            <thead>
              <tr>
                <th>{t('label.namespace')}</th>
                <th>{t('label.name')}</th>
                <th>{t('dep.depsCount')}</th>
                <th>{t('label.labels')}</th>
                <th>{t('label.updated')}</th>
                <th>{t('label.actions')}</th>
              </tr>
            </thead>
            <tbody>
              {flows.length === 0 ? (
                <tr>
                  <td colSpan={6}>
                    <EmptyState message={t('dep.flowsEmpty')} />
                  </td>
                </tr>
              ) : (
                flows.map((f) => {
                  const cnt = deps.filter((d) => d.flow_id === f.id).length;
                  return (
                    <tr key={f.id}>
                      <td className="font-mono-code text-[11.5px] text-[var(--text-muted)]">{f.namespace}</td>
                      <td className="font-semibold text-[var(--text)]">{f.name}</td>
                      <td className="font-mono-code tnum">{cnt}</td>
                      <td className="max-w-[260px] truncate font-mono-code text-[11px] text-[var(--text-muted)]">
                        {Object.keys(f.labels || {}).length ? JSON.stringify(f.labels) : '—'}
                      </td>
                      <td
                        className="font-mono-code text-[11px] text-[var(--text-muted)]"
                        title={formatIsoWithOffset(f.updated_at, resolvedTimeZone)}
                      >
                        {formatIsoWithOffset(f.updated_at, resolvedTimeZone)}
                      </td>
                      <td>
                        <button
                          type="button"
                          className="rf-btn rf-btn-ghost rf-btn-xs"
                          onClick={() => navigate('runs', { runsPreset: { flow_id: f.id } })}
                        >
                          {t('nav.runs')} →
                        </button>
                      </td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </div>

      {/* Deployment Edit/Create Modal */}
      <Modal
        open={depModalOpen}
        title={editingDep ? `${t('dep.modalEdit')}: ${editingDep.name}` : t('dep.modalCreate')}
        xl
        onClose={() => setDepModalOpen(false)}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setDepModalOpen(false)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-primary"
              disabled={saveDepMut.isPending || !dName.trim() || !dFlowId || Boolean(dPullStepsErr || scheduleError)}
              onClick={() => saveDepMut.mutate()}
            >
              {t('btn.save')}
            </button>
          </>
        }
      >
        <div className="flex flex-col gap-4">
          {dPoolId && queuesQ.error && (
            <QueryErrorBanner error={queuesQ.error} onRetry={() => void queuesQ.refetch()} />
          )}
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-3">
            <div>
              <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('dep.flow')}</label>
              <Select
                ariaLabel={t('dep.flow')}
                className="w-full"
                placeholder="Select flow…"
                disabled={Boolean(editingDep)}
                value={dFlowId}
                onValueChange={setDFlowId}
                options={flows.map((f) => ({
                  value: f.id,
                  label: `${f.namespace}/${f.name}`,
                }))}
              />
            </div>
            <div>
              <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('label.name')}</label>
              <input
                aria-label={t('label.name')}
                className="rf-input font-mono-code disabled:opacity-60"
                disabled={Boolean(editingDep)}
                value={dName}
                onChange={(e) => setDName(e.target.value)}
              />
            </div>
            <div>
              <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('dep.workPool')}</label>
              <Select
                ariaLabel={t('dep.workPool')}
                className="w-full"
                value={dPoolId}
                onValueChange={(val) => {
                  setDPoolId(val);
                  setDQueueId('');
                }}
                options={[
                  { value: '', label: '—' },
                  ...pools.map((p) => ({ value: p.id, label: p.name })),
                ]}
              />
            </div>
            <div>
              <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('dep.workQueue')}</label>
              <Select
                ariaLabel={t('dep.workQueue')}
                className="w-full"
                disabled={!dPoolId || queuesQ.isLoading}
                value={dQueueId}
                onValueChange={setDQueueId}
                options={[
                  { value: '', label: '—' },
                  ...(dQueueId && !selectedPoolQueues.some((q) => q.id === dQueueId)
                    ? [{ value: dQueueId, label: dQueueId }]
                    : []),
                  ...selectedPoolQueues.map((q) => ({
                    value: q.id,
                    label: `${q.name} (P${q.priority})`,
                  })),
                ]}
              />
            </div>
            <div>
              <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('dep.concurrencyLimit')}</label>
              <input
                type="number"
                min={1}
                step={1}
                className="rf-input font-mono-code"
                value={dCap}
                placeholder={t('label.unlimited')}
                onChange={(e) => setDCap(e.target.value)}
              />
            </div>
            <div>
              <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('dep.collisionStrategy')}</label>
              <Select
                ariaLabel={t('dep.collisionStrategy')}
                className="w-full"
                value={dCollision}
                onValueChange={(val) => setDCollision(val as CollisionStrategy)}
                options={[
                  { value: 'enqueue', label: 'enqueue' },
                  { value: 'cancel_new', label: 'cancel_new' },
                  { value: 'cancel_old', label: 'cancel_old' },
                ]}
              />
            </div>
            <div>
              <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('dep.entrypoint')}</label>
              <input
                className="rf-input font-mono-code"
                value={dEntrypoint}
                placeholder="flows/etl.py:daily_etl"
                onChange={(e) => setDEntrypoint(e.target.value)}
              />
            </div>
            <div className="sm:col-span-2">
              <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('dep.workingDir')}</label>
              <input
                className="rf-input font-mono-code"
                value={dWorkingDir}
                placeholder="/opt/flows"
                onChange={(e) => setDWorkingDir(e.target.value)}
              />
            </div>
            <div>
              <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('dep.misfirePolicy')}</label>
              <Select
                ariaLabel={t('dep.misfirePolicy')}
                className="w-full"
                value={dMisfirePolicy}
                onValueChange={(val) => setDMisfirePolicy(val as MisfirePolicy)}
                options={[
                  { value: 'catch_up_latest', label: t('dep.misfireCatchUpLatest') },
                  { value: 'catch_up_all', label: t('dep.misfireCatchUpAll') },
                  { value: 'skip', label: t('dep.misfireSkip') },
                ]}
              />
            </div>
            <div>
              <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('dep.catchupWindow')}</label>
              <input
                type="number"
                min={0}
                aria-label={t('dep.catchupWindow')}
                className="rf-input font-mono-code"
                value={dCatchupWindow}
                placeholder={t('dep.serverDefault')}
                onChange={(e) => setDCatchupWindow(e.target.value)}
              />
            </div>
            <div>
              <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('dep.lateExpiration')}</label>
              <input
                type="number"
                min={0}
                aria-label={t('dep.lateExpiration')}
                className="rf-input font-mono-code"
                value={dLateExpiration}
                placeholder={t('dep.serverDefault')}
                onChange={(e) => setDLateExpiration(e.target.value)}
              />
            </div>
          </div>

          {/* Multi-schedules + live preview */}
          <div className="rounded-xl border border-[var(--border)] bg-[var(--surface-2)] p-3.5">
            <div className="mb-2 flex items-center justify-between">
              <span className="text-[12px] font-semibold text-[var(--text)]">{t('dep.schedules')}</span>
              <button
                type="button"
                className="rf-btn rf-btn-ghost rf-btn-xs bg-[var(--surface)]"
                onClick={() =>
                  setDSchedules((prev) => [
                    ...prev,
                    { kind: 'cron', value: '0 * * * *', timezone: resolvedTimeZone },
                  ])
                }
              >
                <Plus className="h-3 w-3" />
                <span>{t('btn.addSchedule')}</span>
              </button>
            </div>
            <div className="flex flex-col gap-2">
              {dSchedules.map((s, idx) => (
                <div key={idx} className="grid grid-cols-1 items-start gap-2 sm:grid-cols-12">
                  <Select
                    ariaLabel={t('dep.scheduleKind')}
                    className="w-full sm:col-span-2"
                    value={s.kind}
                    onValueChange={(val) => updateSchedule(idx, { kind: val as ScheduleDraft['kind'] })}
                    options={[
                      { value: 'cron', label: 'cron' },
                      { value: 'interval', label: 'interval (s)' },
                      { value: 'rrule', label: 'rrule' },
                    ]}
                  />
                  {s.kind === 'rrule' ? (
                    <textarea
                      className="rf-input font-mono-code sm:col-span-6"
                      rows={2}
                      aria-label="RRULE"
                      aria-invalid={invalidSchedule?.index === idx}
                      spellCheck={false}
                      value={s.value}
                      placeholder="FREQ=DAILY;BYHOUR=9"
                      onChange={(e) => updateSchedule(idx, { value: e.target.value })}
                    />
                  ) : (
                    <input
                      className="rf-input font-mono-code sm:col-span-6"
                      aria-label={t(s.kind === 'cron' ? 'dep.cronExpression' : 'dep.intervalSeconds')}
                      aria-invalid={invalidSchedule?.index === idx}
                      inputMode={s.kind === 'interval' ? 'numeric' : 'text'}
                      value={s.value}
                      placeholder={s.kind === 'cron' ? '*/5 * * * *' : '300'}
                      onChange={(e) => updateSchedule(idx, { value: e.target.value })}
                    />
                  )}
                  <input
                    className="rf-input font-mono-code sm:col-span-3"
                    aria-label={t('sidebar.timezone')}
                    value={s.timezone}
                    disabled={s.kind === 'interval'}
                    placeholder="UTC"
                    onChange={(e) => updateSchedule(idx, { timezone: e.target.value })}
                  />
                  <button
                    type="button"
                    className="rf-btn rf-btn-danger rf-btn-icon sm:col-span-1"
                    onClick={() => setDSchedules((prev) => prev.filter((_, i) => i !== idx))}
                    aria-label={t('dep.removeSchedule')}
                    title={t('dep.removeSchedule')}
                  >
                    <Trash2 className="h-3.5 w-3.5" />
                  </button>
                </div>
              ))}
            </div>

            <div className="mt-3 rounded-lg border border-[var(--border)] bg-[var(--surface)] px-3 py-2 text-[11.5px]">
              <div className="mb-1 flex items-center gap-1.5 font-semibold text-[var(--text-secondary)]">
                <CalendarClock className="h-3.5 w-3.5 text-[var(--info)]" />
                <span>{t('dep.previewTitle')}</span>
              </div>
              {scheduleError ? (
                <div role="alert" className="text-[var(--bad)]">{scheduleError}</div>
              ) : previewLoading ? (
                <div className="text-[var(--text-muted)]">{t('dep.previewLoading')}</div>
              ) : previewErr ? (
                <div className="text-[var(--bad)]">{previewErr}</div>
              ) : previewOcc.length === 0 ? (
                <div className="text-[var(--text-muted)]">
                  {t(dSchedules.length ? 'dep.previewNoRuns' : 'dep.previewEmpty')}
                </div>
              ) : (
                <div className="flex flex-wrap gap-1.5">
                  {previewOcc.map((ts) => (
                    <span
                      key={ts}
                      className="rounded-md bg-[var(--info-soft)] px-2 py-0.5 font-mono-code text-[11px] text-[var(--info)]"
                    >
                      {formatIsoWithOffset(ts, resolvedTimeZone)}
                    </span>
                  ))}
                </div>
              )}
            </div>
          </div>

          {/* Pull Steps Visual Builder */}
          <div>
            <label className="mb-1.5 block text-[12px] font-semibold text-[var(--text)]">
              {t('dep.pullSteps')}
            </label>
            <PullStepsBuilder
              steps={dPullSteps}
              onChange={setDPullSteps}
              onErrorChange={setDPullStepsErr}
              blocks={blocksQ.data?.blocks ?? []}
            />
          </div>

          {/* Default Params */}
          <div>
            <label className="mb-1 block text-[11.5px] font-medium text-[var(--text-secondary)]">
              {t('dep.defaultParams')}
            </label>
            <textarea
              rows={4}
              className="rf-input font-mono-code text-[12px]"
              value={dParamsRaw}
              onChange={(e) => setDParamsRaw(e.target.value)}
            />
          </div>

          <label className="flex cursor-pointer items-center gap-2 text-[12.5px] text-[var(--text-secondary)]">
            <SwitchToggle
              checked={!dPaused}
              onChange={(active) => setDPaused(!active)}
              tone="ok"
              label={t('label.active')}
            />
            <span>{dPaused ? t('label.paused') : t('label.active')}</span>
          </label>
        </div>
      </Modal>

      {/* Trigger Deployment Modal */}
      <Modal
        open={Boolean(triggerDep)}
        title={`${t('dep.triggerTitle')}: ${triggerDep?.name ?? ''}`}
        wide
        onClose={() => setTriggerDep(null)}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setTriggerDep(null)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-primary"
              disabled={triggerMut.isPending || trigErrors.length > 0}
              onClick={() => triggerMut.mutate()}
            >
              <Play className="h-3.5 w-3.5" />
              <span>{t('btn.run')}</span>
            </button>
          </>
        }
      >
        <div className="flex flex-col gap-3">
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">
              Run Name ({t('label.optional')})
            </label>
            <input
              className="rf-input font-mono-code"
              value={trigName}
              placeholder={`${triggerDep?.name ?? 'dep'}-manual`}
              onChange={(e) => setTrigName(e.target.value)}
            />
          </div>
          <SchemaParamForm
            schema={triggerDep?.parameter_schema}
            value={trigParams}
            onChange={setTrigParams}
            onErrorsChange={setTrigErrors}
          />
        </div>
      </Modal>

      {/* Backfill Modal */}
      <Modal
        open={Boolean(backfillDep)}
        title={`${t('dep.backfillTitle')}: ${backfillDep?.name ?? ''}`}
        onClose={() => setBackfillDep(null)}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setBackfillDep(null)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-primary"
              disabled={backfillMut.isPending}
              onClick={() => backfillMut.mutate()}
            >
              {t('btn.backfill')}
            </button>
          </>
        }
      >
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('dep.backfillStart')}</label>
            <input className="rf-input font-mono-code" value={bfStart} onChange={(e) => setBfStart(e.target.value)} />
          </div>
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('dep.backfillEnd')}</label>
            <input className="rf-input font-mono-code" value={bfEnd} onChange={(e) => setBfEnd(e.target.value)} />
          </div>
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('dep.backfillMax')}</label>
            <input
              type="number"
              min={1}
              max={500}
              className="rf-input font-mono-code"
              value={bfMax}
              onChange={(e) => setBfMax(Number(e.target.value || 24))}
            />
          </div>
          <div className="sm:col-span-2">
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('dep.defaultParams')}</label>
            <textarea
              rows={4}
              className="rf-input font-mono-code"
              value={bfParams}
              onChange={(e) => setBfParams(e.target.value)}
            />
          </div>
        </div>
      </Modal>

      {/* Register Flow Modal */}
      <Modal
        open={flowModalOpen}
        title={t('dep.flowModalTitle')}
        onClose={() => setFlowModalOpen(false)}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setFlowModalOpen(false)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-primary"
              disabled={saveFlowMut.isPending || !fNs.trim() || !fName.trim()}
              onClick={() => saveFlowMut.mutate()}
            >
              {t('btn.save')}
            </button>
          </>
        }
      >
        <div className="flex flex-col gap-3">
          <div className="grid grid-cols-2 gap-3">
            <div>
              <label htmlFor="flow-namespace" className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('label.namespace')}</label>
              <input id="flow-namespace" className="rf-input font-mono-code" value={fNs} onChange={(e) => setFNs(e.target.value)} />
            </div>
            <div>
              <label htmlFor="flow-name" className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('label.name')}</label>
              <input id="flow-name" className="rf-input font-mono-code" value={fName} onChange={(e) => setFName(e.target.value)} />
            </div>
          </div>
          <div>
            <label htmlFor="flow-labels" className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('label.labels')} (JSON)</label>
            <textarea
              id="flow-labels"
              aria-describedby="flow-labels-hint"
              rows={3}
              className="rf-input font-mono-code"
              value={fLabels}
              onChange={(e) => setFLabels(e.target.value)}
            />
            <p id="flow-labels-hint" className="mt-1 text-[11.5px] text-[var(--text-secondary)]">
              {t('dep.flowLabelsHint')}
            </p>
          </div>
        </div>
      </Modal>

      <ConfirmModal
        open={Boolean(confirmDeleteDep)}
        title={t('confirm.deleteTitle')}
        message={t('confirm.deleteMessage', { name: confirmDeleteDep?.name ?? '' })}
        pending={deleteDepMut.isPending}
        onCancel={() => setConfirmDeleteDep(null)}
        onConfirm={() => {
          if (confirmDeleteDep) {
            deleteDepMut.mutate(confirmDeleteDep.id);
            setConfirmDeleteDep(null);
          }
        }}
      />
    </div>
  );
}
