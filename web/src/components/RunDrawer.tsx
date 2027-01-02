import { lazy, useEffect, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Ban,
  GanttChart,
  GitFork,
  Maximize2,
  Minimize2,
  Plus,
  RefreshCw,
  Table2,
  X,
} from 'lucide-react';
import { suspendedWait, waitPath } from '../lib/waits';
import { RunDiagnostics } from './RunDiagnostics';
import { SuspendedWait } from './SuspendedWait';
import { api, buildAuthHeaders, shouldPausePoll } from '../lib/api';
import { streamSse } from '../lib/sse';
import {
  classifyRunPhase,
  formatDurationMs,
  formatIsoWithOffset,
  getRunPrimaryTime,
  runDurationMs,
  shortId,
  TERMINAL_STATES,
} from '../lib/format';
import { useDialogFocus } from '../lib/useDialogFocus';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { ArtifactKind, LogEntry } from '../types/api';
import {
  CodeBlock,
  ConfirmModal,
  EmptyState,
  IdChip,
  Modal,
  QueryErrorBanner,
  RunPhaseTag,
  SegmentedControl,
  Select,
  StateBadge,
} from './ui/Primitives';
import { Deferred } from './ui/Deferred';
import { TaskGanttChart } from './dag/TaskGanttChart';
import { LogConsole } from './logs/LogConsole';
import { ArtifactCard } from './artifacts/ArtifactCard';

const TaskDagCanvas = lazy(() =>
  import('./dag/TaskDagCanvas').then((m) => ({ default: m.TaskDagCanvas }))
);

type DrawerTab = 'tasks' | 'logs' | 'artifacts' | 'transitions' | 'details';

export function RunDrawer() {
  const { t } = useI18n();
  const queryClient = useQueryClient();
  const { drawerRunId, closeRunDrawer, openRunDrawer, auth, authModalOpen, toast, resolvedTimeZone } =
    useWorkbench();

  const panel = useDialogFocus<HTMLElement>(Boolean(drawerRunId));
  const [tab, setTab] = useState<DrawerTab>('tasks');
  const [tasksMode, setTasksMode] = useState<'dag' | 'gantt' | 'table'>('dag');
  const [expanded, setExpanded] = useState(false);
  const [logTaskId, setLogTaskId] = useState('');
  const [logLevel, setLogLevel] = useState('ALL');
  const [logSearch, setLogSearch] = useState('');
  const [liveLogsActive, setLiveLogsActive] = useState(false);
  const [streamedLogs, setStreamedLogs] = useState<LogEntry[]>([]);
  const [cancelOpen, setCancelOpen] = useState(false);
  const [confirmDeleteArtId, setConfirmDeleteArtId] = useState<string | null>(null);
  const [cancelReason, setCancelReason] = useState('cancelled via Web UI');
  const [artifactModalOpen, setArtifactModalOpen] = useState(false);
  const [artKind, setArtKind] = useState<ArtifactKind>('markdown');
  const [artKey, setArtKey] = useState('');
  const [artDesc, setArtDesc] = useState('');
  const [artData, setArtData] = useState('# Report\n\n- status: ok');

  useEffect(() => {
    setTab('tasks');
    setLogSearch('');
    setLogLevel('ALL');
    setLogTaskId('');
    setLiveLogsActive(false);
    setStreamedLogs([]);
    setCancelOpen(false);
    setArtifactModalOpen(false);
    setConfirmDeleteArtId(null);
  }, [drawerRunId]);

  const detailQ = useQuery({
    queryKey: ['flow-run', drawerRunId],
    queryFn: () => api.getFlowRun(drawerRunId!),
    enabled: Boolean(drawerRunId),
    refetchInterval: (query) => {
      if (shouldPausePoll(authModalOpen, query.state.error)) return false;
      const st = query.state.data?.flow_run.state_type;
      return st && !TERMINAL_STATES.has(st) ? 2500 : false;
    },
  });

  const transitionsQ = useQuery({
    queryKey: ['flow-run-transitions', drawerRunId],
    queryFn: () => api.getFlowRunTransitions(drawerRunId!),
    enabled: Boolean(drawerRunId) && tab === 'transitions',
  });

  const logsQ = useQuery({
    queryKey: ['flow-run-logs', drawerRunId, logTaskId],
    queryFn: () => api.getFlowRunLogs(drawerRunId!, { limit: 500, task_run_id: logTaskId || undefined }),
    enabled: Boolean(drawerRunId) && tab === 'logs',
    refetchInterval: (query) => {
      if (shouldPausePoll(authModalOpen, query.state.error)) return false;
      const st = detailQ.data?.flow_run.state_type;
      return !liveLogsActive && st && !TERMINAL_STATES.has(st) && query.state.status !== 'error'
        ? 2500
        : false;
    },
  });

  const subflowsQ = useQuery({
    queryKey: ['flow-runs', 'subflows', drawerRunId],
    queryFn: () => api.listFlowRuns({ root_flow_run_id: drawerRunId!, limit: 50 }),
    enabled: Boolean(drawerRunId) && tab === 'details',
  });

  // Fetch-based SSE log tail scoped to this run (supports Basic/Bearer Auth cleanly)
  useEffect(() => {
    if (!drawerRunId || !liveLogsActive || tab !== 'logs') return;
    const controller = new AbortController();
    const qs = new URLSearchParams({ flow_run_id: drawerRunId });
    if (logTaskId) qs.set('task_run_id', logTaskId);

    void streamSse(`/api/v1/logs/stream?${qs.toString()}`, {
      headers: buildAuthHeaders(auth),
      signal: controller.signal,
      onMessage: (frame) => {
        try {
          const entry = JSON.parse(frame.data) as LogEntry;
          setStreamedLogs((prev) => {
            if (prev.some((x) => x.id === entry.id)) return prev;
            return [...prev, entry].slice(-500);
          });
        } catch {
          // ignore
        }
      },
      onError: (err, fatal) => {
        if (fatal) {
          setLiveLogsActive(false);
          toast(`Log stream rejected: ${(err as Error).message}`, 'bad');
        }
      },
    });
    return () => controller.abort();
  }, [auth, drawerRunId, liveLogsActive, logTaskId, tab, toast]);

  const cancelMut = useMutation({
    mutationFn: () => api.cancelFlowRun(drawerRunId!, cancelReason.trim() || 'cancelled via Web UI'),
    onSuccess: () => {
      toast(t('label.cancelled'), 'ok');
      setCancelOpen(false);
      queryClient.invalidateQueries({ queryKey: ['flow-run', drawerRunId] });
      queryClient.invalidateQueries({ queryKey: ['flow-runs'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const createArtMut = useMutation({
    mutationFn: async () => {
      let data: unknown = artData;
      if (artKind !== 'markdown') {
        data = JSON.parse(artData);
      } else {
        data = { markdown: artData };
      }
      return api.createArtifact({
        key: artKey.trim() || null,
        kind: artKind,
        flow_run_id: drawerRunId,
        description: artDesc.trim() || null,
        data,
      });
    },
    onSuccess: () => {
      toast(t('label.saved'), 'ok');
      setArtifactModalOpen(false);
      queryClient.invalidateQueries({ queryKey: ['flow-run', drawerRunId] });
      queryClient.invalidateQueries({ queryKey: ['artifacts'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const deleteArtMut = useMutation({
    mutationFn: (id: string) => api.deleteArtifact(id),
    onSuccess: () => {
      toast(t('label.deleted'), 'ok');
      queryClient.invalidateQueries({ queryKey: ['flow-run', drawerRunId] });
      queryClient.invalidateQueries({ queryKey: ['artifacts'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  if (!drawerRunId) return null;

  const flowRun = detailQ.data?.flow_run ?? null;
  const primaryTime = flowRun ? getRunPrimaryTime(flowRun) : null;
  const primaryLabel = primaryTime
    ? t(
        primaryTime.kind === 'scheduled'
          ? 'time.scheduled'
          : primaryTime.kind === 'started'
            ? 'time.started'
            : primaryTime.kind === 'ended'
              ? 'time.ended'
              : 'time.created'
      )
    : '';
  const taskRuns = detailQ.data?.task_runs ?? [];
  const artifacts = detailQ.data?.artifacts ?? [];
  const transitions = transitionsQ.data?.transitions ?? [];
  const subflows = (subflowsQ.data?.flow_runs ?? []).filter((r) => r.id !== drawerRunId);

  const mergedLogs = (() => {
    const map = new Map<string, LogEntry>();
    for (const l of logsQ.data?.logs ?? []) map.set(l.id, l);
    for (const l of streamedLogs) map.set(l.id, l);
    return Array.from(map.values()).sort((a, b) => a.timestamp.localeCompare(b.timestamp));
  })();

  const handleOpenTaskLogs = (taskId: string) => {
    setLogSearch('');
    setLogLevel('ALL');
    setLogTaskId(taskId);
    setTab('logs');
  };

  const wait = suspendedWait(flowRun);
  const canCancel = flowRun && !TERMINAL_STATES.has(flowRun.state_type);

  const tabs: Array<{ id: DrawerTab; label: string; count?: number }> = [
    { id: 'tasks', label: t('drawer.tabTasks'), count: taskRuns.length },
    { id: 'logs', label: t('drawer.tabLogs'), count: mergedLogs.length || undefined },
    { id: 'artifacts', label: t('drawer.tabArtifacts'), count: artifacts.length },
    { id: 'transitions', label: t('drawer.tabTransitions') },
    { id: 'details', label: t('drawer.tabDetails') },
  ];

  return (
    <div className="fixed inset-0 z-40 flex justify-end">
      <div
        className="absolute inset-0 backdrop-blur-[1.5px]"
        style={{ background: 'var(--backdrop)' }}
        onClick={closeRunDrawer}
      />

      <aside
        ref={panel}
        tabIndex={-1}
        role="dialog"
        aria-modal="true"
        className={`rf-drawer-enter relative z-10 flex h-full flex-col border-l border-[var(--border-strong)] bg-[var(--surface)] shadow-[var(--shadow-lg)] transition-[width] duration-200 ${
          expanded ? 'w-[94vw] max-w-[1380px]' : 'w-full max-w-[820px]'
        }`}
        aria-label={t('a11y.inspector')}
      >
        {/* Drawer Header */}
        <div className="grid shrink-0 grid-cols-[minmax(0,1fr)_auto] items-start gap-x-3 gap-y-2 border-b border-[var(--border)] px-4 py-3 sm:px-5 sm:py-4">
          <div className="contents">
            <div className="flex flex-wrap items-center gap-2">
              <h2 className="truncate text-lg font-semibold text-[var(--text)]">
                {flowRun?.name ?? shortId(drawerRunId)}
              </h2>
              {flowRun && flowRun.state_type !== 'paused' && <RunPhaseTag phase={classifyRunPhase(flowRun.state_type)} />}
              {flowRun && <StateBadge state={flowRun.state_type} />}
            </div>
            <div className="col-span-full flex flex-wrap items-center gap-x-2.5 gap-y-1 text-caption text-[var(--text-muted)] sm:col-span-1">
              <IdChip id={drawerRunId} />
              {flowRun && (
                <>
                  <span className="font-mono-code tnum">
                    {formatDurationMs(runDurationMs(flowRun))}
                  </span>
                  {primaryTime?.iso && (
                    <>
                      <span>·</span>
                      <span className="font-mono-code">
                        {primaryLabel}: {formatIsoWithOffset(primaryTime.iso, resolvedTimeZone)}
                      </span>
                    </>
                  )}
                  <span>·</span>
                  <span className="font-mono-code">v{flowRun.version}</span>
                </>
              )}
            </div>
          </div>

          <div className="col-start-2 row-start-1 flex items-center gap-2 sm:row-span-2 sm:row-start-1">
            {canCancel && (
              <button
                type="button"
                className="rf-btn rf-btn-danger rf-btn-sm"
                onClick={() => setCancelOpen(true)}
              >
                <Ban className="h-3.5 w-3.5" />
                <span>{t('btn.cancel')}</span>
              </button>
            )}
            <button
              type="button"
              onClick={() => void detailQ.refetch()}
              className="rf-btn rf-btn-ghost rf-btn-sm rf-btn-icon"
              title={t('btn.refresh')}
              aria-label={t('btn.refresh')}
            >
              <RefreshCw className={`h-3.5 w-3.5 ${detailQ.isFetching ? 'animate-spin' : ''}`} />
            </button>
            <button
              type="button"
              onClick={() => setExpanded((e) => !e)}
              className="rf-btn rf-btn-ghost rf-btn-sm rf-btn-icon hidden sm:inline-flex"
              title={expanded ? t('btn.collapse') : t('btn.expand')}
              aria-label={expanded ? t('btn.collapse') : t('btn.expand')}
            >
              {expanded ? <Minimize2 className="h-3.5 w-3.5" /> : <Maximize2 className="h-3.5 w-3.5" />}
            </button>
            <button
              type="button"
              onClick={closeRunDrawer}
              data-initial-focus
              aria-label={t('a11y.closeDrawer')}
              title={t('btn.close')}
              className="rf-btn rf-btn-ghost rf-btn-sm rf-btn-icon border-transparent"
            >
              <X className="h-4 w-4" />
            </button>
          </div>
        </div>

        {/* Tabs */}
        <div className="flex shrink-0 items-center gap-1 overflow-x-auto border-b border-[var(--border)] bg-[var(--surface-2)] px-2 sm:px-4">
          {tabs.map((item) => {
            const active = tab === item.id;
            return (
              <button
                key={item.id}
                type="button"
                aria-pressed={active}
                onClick={() => setTab(item.id)}
                className={`flex min-h-11 shrink-0 cursor-pointer items-center gap-1.5 border-b-2 px-3 py-2.5 text-sm font-medium transition-colors ${
                  active
                    ? 'border-[var(--accent)] text-[var(--text)]'
                    : 'border-transparent text-[var(--text-muted)] hover:text-[var(--text-secondary)]'
                }`}
              >
                <span>{item.label}</span>
                {item.count != null && item.count > 0 && (
                  <span className="rounded bg-[var(--surface-3)] px-1.5 py-0.5 font-mono-code text-xs tnum text-[var(--text-secondary)]">
                    {item.count}
                  </span>
                )}
              </button>
            );
          })}
        </div>

        {/* Drawer Body */}
        <div className="min-h-0 flex-1 overflow-y-auto p-4 sm:p-5">
          {flowRun && !detailQ.isError && tab === 'tasks' && (
            <RunDiagnostics key={flowRun.id} run={flowRun} tasks={taskRuns} openLogs={handleOpenTaskLogs} />
          )}
          {wait && !detailQ.isError && <SuspendedWait key={waitPath(wait)} target={wait} />}
          {detailQ.isLoading && !flowRun ? (
            <div className="py-12 text-center text-[var(--text-muted)]">{t('label.loading')}</div>
          ) : detailQ.error ? (
            <div className="rounded-lg border border-[var(--bad)]/40 bg-[var(--bad-soft)] p-3 text-[var(--bad)]">
              {(detailQ.error as Error).message}
            </div>
          ) : tab === 'tasks' ? (
            <div className="flex flex-col gap-3">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <span className="text-caption font-medium text-[var(--text-secondary)]">
                  {t('drawer.taskCount', { n: String(taskRuns.length) })}
                </span>
                <SegmentedControl
                  size="xs"
                  ariaLabel="Tasks view mode"
                  value={tasksMode}
                  onChange={setTasksMode}
                  options={[
                    {
                      value: 'dag',
                      label: (
                        <>
                          <GitFork className="h-3 w-3" />
                          <span>{t('drawer.modeDag')}</span>
                        </>
                      ),
                    },
                    {
                      value: 'gantt',
                      label: (
                        <>
                          <GanttChart className="h-3 w-3" />
                          <span>{t('drawer.modeGantt')}</span>
                        </>
                      ),
                    },
                    {
                      value: 'table',
                      label: (
                        <>
                          <Table2 className="h-3 w-3" />
                          <span>{t('drawer.modeTable')}</span>
                        </>
                      ),
                    },
                  ]}
                />
              </div>

              {taskRuns.length === 0 ? (
                <EmptyState message={t('drawer.noTasks')} />
              ) : tasksMode === 'dag' ? (
                <Deferred>
                  <TaskDagCanvas key={drawerRunId} taskRuns={taskRuns} onOpenTaskLogs={handleOpenTaskLogs} />
                </Deferred>
              ) : tasksMode === 'gantt' ? (
                <TaskGanttChart
                  key={drawerRunId}
                  flowRun={flowRun}
                  taskRuns={taskRuns}
                  onOpenTaskLogs={handleOpenTaskLogs}
                />
              ) : (
                <div className="overflow-x-auto rounded-xl border border-[var(--border)]">
                  <table className="rf-table">
                    <thead>
                      <tr>
                        <th>{t('col.task')}</th>
                        <th>{t('col.state')}</th>
                        <th>{t('col.attempt')}</th>
                        <th>{t('col.duration')}</th>
                        <th>{t('label.actions')}</th>
                      </tr>
                    </thead>
                    <tbody>
                      {taskRuns.map((tr) => (
                        <tr key={tr.id}>
                          <td>
                            <div className="font-medium text-[var(--text)]">{tr.name}</div>
                            <div className="font-mono-code text-xs text-[var(--text-muted)]">
                              {tr.task_key}
                            </div>
                          </td>
                          <td>
                            <StateBadge state={tr.state_type} />
                          </td>
                          <td className="font-mono-code tnum">{tr.attempt}</td>
                          <td className="font-mono-code tnum text-[var(--text-secondary)]">
                            {formatDurationMs(runDurationMs(tr))}
                          </td>
                          <td>
                            <button
                              type="button"
                              className="rf-btn rf-btn-ghost rf-btn-xs"
                              onClick={() => handleOpenTaskLogs(tr.id)}
                            >
                              {t('drawer.openLogs')}
                            </button>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </div>
          ) : tab === 'logs' ? (
            <div className="flex flex-col gap-2">
              {logsQ.error && (
                <QueryErrorBanner error={logsQ.error} onRetry={() => void logsQ.refetch()} />
              )}
              <LogConsole
                logs={mergedLogs}
                tasks={taskRuns}
                selectedTaskId={logTaskId}
                onSelectTaskId={setLogTaskId}
                levelFilter={logLevel}
                onLevelFilter={setLogLevel}
                searchValue={logSearch}
                onSearchChange={setLogSearch}
                liveActive={liveLogsActive}
                onToggleLive={() => setLiveLogsActive((a) => !a)}
                downloadName={`rustflow-${drawerRunId}.log`}
                heightClass="h-[58vh]"
              />
            </div>
          ) : tab === 'artifacts' ? (
            <div className="flex flex-col gap-3">
              <div className="flex justify-end">
                <button
                  type="button"
                  className="rf-btn rf-btn-primary rf-btn-sm"
                  onClick={() => setArtifactModalOpen(true)}
                >
                  <Plus className="h-3.5 w-3.5" />
                  <span>{t('btn.newArtifact')}</span>
                </button>
              </div>
              {artifacts.length === 0 ? (
                <EmptyState message={t('drawer.noArtifacts')} />
              ) : (
                artifacts.map((art) => (
                  <ArtifactCard
                    key={art.id}
                    artifact={art}
                    onDelete={(id) => setConfirmDeleteArtId(id)}
                  />
                ))
              )}
            </div>
          ) : tab === 'transitions' ? (
            transitionsQ.error ? (
              <QueryErrorBanner error={transitionsQ.error} onRetry={() => void transitionsQ.refetch()} />
            ) : transitionsQ.isLoading ? (
              <div className="py-10 text-center text-[var(--text-muted)]">{t('label.loading')}</div>
            ) : transitions.length === 0 ? (
              <EmptyState message={t('drawer.noTransitions')} />
            ) : (
              <div className="flex flex-col gap-2">
                {transitions.map((tr, idx) => {
                  const prev = idx > 0 ? Date.parse(transitions[idx - 1].occurred_at) : null;
                  const delta = prev != null ? Date.parse(tr.occurred_at) - prev : null;
                  return (
                    <div
                      key={tr.id}
                      className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-[var(--border)] bg-[var(--surface-2)] px-3.5 py-2.5"
                    >
                      <div className="flex flex-wrap items-center gap-2">
                        {tr.from_state ? <StateBadge state={tr.from_state} /> : <span className="text-xs text-[var(--text-muted)]">init</span>}
                        <span className="text-[var(--text-muted)]">→</span>
                        <StateBadge state={tr.to_state} />
                        {tr.reason && (
                          <span className="text-caption text-[var(--text-secondary)]">{tr.reason}</span>
                        )}
                      </div>
                      <div className="flex items-center gap-2 font-mono-code text-xs text-[var(--text-muted)]">
                        {delta != null && delta >= 0 && (
                          <span className="rounded bg-[var(--surface-3)] px-1.5 py-0.5 tnum">
                            +{formatDurationMs(delta)}
                          </span>
                        )}
                        <span title={formatIsoWithOffset(tr.occurred_at, resolvedTimeZone)}>
                          {formatIsoWithOffset(tr.occurred_at, resolvedTimeZone)}
                        </span>
                      </div>
                    </div>
                  );
                })}
              </div>
            )
          ) : (
            <div className="flex flex-col gap-4">
              {flowRun && (
                <div className="grid grid-cols-1 gap-2 rounded-xl border border-[var(--border)] bg-[var(--surface-2)] p-3.5 sm:grid-cols-2">
                  {[
                    { label: t('time.scheduled'), iso: flowRun.scheduled_start_time },
                    { label: t('time.started'), iso: flowRun.start_time },
                    { label: t('time.ended'), iso: flowRun.end_time },
                    { label: t('time.created'), iso: flowRun.created_at },
                  ].map((item) => (
                    <div key={item.label} className="flex flex-col gap-0.5">
                      <span className="text-xs font-semibold uppercase tracking-wider text-[var(--text-muted)]">
                        {item.label}
                      </span>
                      <span className="font-mono-code text-caption tnum text-[var(--text)]">
                        {item.iso
                          ? formatIsoWithOffset(item.iso, resolvedTimeZone)
                          : '—'}
                      </span>
                    </div>
                  ))}
                </div>
              )}

              {flowRun?.state_message && (
                <div className="rounded-xl border border-[var(--border)] bg-[var(--surface-2)] p-3.5">
                  <div className="mb-1 text-xs font-semibold uppercase tracking-wider text-[var(--text-muted)]">
                    {t('drawer.stateMessage')}
                  </div>
                  <div className="font-mono-code text-caption text-[var(--text)]">
                    {flowRun.state_message}
                  </div>
                </div>
              )}

              <div>
                <div className="mb-1.5 text-caption font-semibold text-[var(--text-secondary)]">
                  {t('drawer.parameters')}
                </div>
                <CodeBlock value={flowRun?.parameters ?? {}} maxHeight="220px" />
              </div>

              <div>
                <div className="mb-1.5 text-caption font-semibold text-[var(--text-secondary)]">
                  {t('drawer.stateDetails')}
                </div>
                <CodeBlock value={flowRun?.state_details ?? {}} maxHeight="180px" />
              </div>

              <div>
                <div className="mb-1.5 text-caption font-semibold text-[var(--text-secondary)]">
                  {t('drawer.subflows')} ({subflows.length})
                </div>
                {subflowsQ.error ? (
                  <QueryErrorBanner error={subflowsQ.error} onRetry={() => void subflowsQ.refetch()} />
                ) : subflows.length === 0 ? (
                  <div className="rounded-xl border border-[var(--border)] bg-[var(--surface-2)] p-3 text-caption text-[var(--text-muted)]">
                    {t('drawer.noSubflows')}
                  </div>
                ) : (
                  <div className="flex flex-col gap-1.5">
                    {subflows.map((sf) => (
                      <button
                        key={sf.id}
                        type="button"
                        onClick={() => openRunDrawer(sf.id)}
                        className="flex cursor-pointer items-center justify-between rounded-lg border border-[var(--border)] bg-[var(--surface-2)] px-3 py-2 text-left hover:bg-[var(--surface-hover)]"
                      >
                        <span className="truncate font-medium text-[var(--text)]">{sf.name}</span>
                        <StateBadge state={sf.state_type} />
                      </button>
                    ))}
                  </div>
                )}
              </div>
            </div>
          )}
        </div>
      </aside>

      {/* Cancel modal */}
      <ConfirmModal
        open={Boolean(confirmDeleteArtId)}
        title={t('confirm.deleteTitle')}
        message={t('confirm.deleteMessage', { name: confirmDeleteArtId ?? '' })}
        pending={deleteArtMut.isPending}
        onCancel={() => setConfirmDeleteArtId(null)}
        onConfirm={() => {
          if (confirmDeleteArtId) {
            deleteArtMut.mutate(confirmDeleteArtId);
            setConfirmDeleteArtId(null);
          }
        }}
      />
      <Modal
        open={cancelOpen}
        title={t('btn.cancel')}
        onClose={() => setCancelOpen(false)}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setCancelOpen(false)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-danger"
              disabled={cancelMut.isPending}
              onClick={() => cancelMut.mutate()}
            >
              {t('btn.cancel')}
            </button>
          </>
        }
      >
        <div className="flex flex-col gap-2">
          <div className="font-mono-code text-caption text-[var(--text-muted)]">{drawerRunId}</div>
          <label className="text-caption font-medium text-[var(--text-secondary)]">
            {t('label.reason')}
          </label>
          <input
            className="rf-input"
            value={cancelReason}
            onChange={(e) => setCancelReason(e.target.value)}
          />
        </div>
      </Modal>

      {/* Create Artifact Modal */}
      <Modal
        open={artifactModalOpen}
        title={t('artifacts.modalTitle')}
        onClose={() => setArtifactModalOpen(false)}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setArtifactModalOpen(false)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-primary"
              disabled={createArtMut.isPending}
              onClick={() => createArtMut.mutate()}
            >
              {t('btn.create')}
            </button>
          </>
        }
      >
        <div className="flex flex-col gap-3">
          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className="mb-1 block text-caption text-[var(--text-secondary)]">Kind</label>
              <Select
                ariaLabel="Artifact kind"
                className="w-full"
                value={artKind}
                onValueChange={(val) => {
                  const k = val as ArtifactKind;
                  setArtKind(k);
                  if (k === 'markdown') setArtData('# Report\n\n- status: ok');
                  else if (k === 'progress') setArtData('{\n  "progress": 65,\n  "description": "Running"\n}');
                  else if (k === 'link') setArtData('{\n  "link": "https://example.com",\n  "link_text": "Open report"\n}');
                  else if (k === 'table') setArtData('[{"metric":"rows","value":1200}]');
                  else setArtData('{\n  "ok": true\n}');
                }}
                options={[
                  { value: 'markdown', label: 'markdown' },
                  { value: 'table', label: 'table' },
                  { value: 'link', label: 'link' },
                  { value: 'progress', label: 'progress' },
                  { value: 'json', label: 'json' },
                ]}
              />
            </div>
            <div>
              <label className="mb-1 block text-caption text-[var(--text-secondary)]">Key</label>
              <input
                className="rf-input font-mono-code"
                value={artKey}
                placeholder="daily-summary"
                onChange={(e) => setArtKey(e.target.value)}
              />
            </div>
          </div>
          <div>
            <label className="mb-1 block text-caption text-[var(--text-secondary)]">
              {t('label.description')}
            </label>
            <input
              className="rf-input"
              value={artDesc}
              onChange={(e) => setArtDesc(e.target.value)}
            />
          </div>
          <div>
            <label className="mb-1 block text-caption text-[var(--text-secondary)]">
              {artKind === 'markdown' ? 'Markdown' : 'Data (JSON)'}
            </label>
            <textarea
              rows={6}
              className="rf-input font-mono-code"
              value={artData}
              onChange={(e) => setArtData(e.target.value)}
            />
          </div>
        </div>
      </Modal>
    </div>
  );
}
