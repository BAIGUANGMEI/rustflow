import { useState } from 'react';
import { useMutation, useQueries, useQuery, useQueryClient } from '@tanstack/react-query';
import { Pencil, Plus, Server, Trash2 } from 'lucide-react';
import { api, shouldPausePoll } from '../lib/api';
import { formatRelTime } from '../lib/format';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { WorkPool, WorkQueue } from '../types/api';
import { PageNav } from '../components/ui/PageNav';
import {
  CodeBlock,
  ConfirmModal,
  EmptyState,
  Modal,
  QueryErrorBanner,
  Select,
  SwitchToggle,
} from '../components/ui/Primitives';

const PAGE_SIZE = 5;

const POOL_PRESETS: Record<string, Record<string, unknown>> = {
  process: {
    command: ['python', '-m', 'rustflow', 'execute'],
    env: { PYTHONUNBUFFERED: '1' },
  },
  docker: {
    image: 'python:3.12-slim',
    command: ['python', '-m', 'pipeline'],
    env: { PYTHONUNBUFFERED: '1' },
  },
  kubernetes: {
    namespace: 'rustflow-workers',
    service_account: 'rustflow-worker',
    image: 'ghcr.io/example/rustflow-worker:latest',
  },
};

export function WorkPoolsView() {
  const { t, lang } = useI18n();
  const queryClient = useQueryClient();
  const { refreshMs, authModalOpen, navigate, selectedPoolName, toast } = useWorkbench();
  const [pageStart, setPageStart] = useState(0);
  const focused = selectedPoolName !== undefined;
  const offset = focused ? 0 : pageStart;

  const poolsQ = useQuery({
    queryKey: ['work-pools', 'page', offset, selectedPoolName],
    queryFn: ({ signal }) => api.listWorkPools(focused ? 1 : PAGE_SIZE + 1, offset, selectedPoolName, signal),
  });

  // The extra row decides whether another page exists. Only poll the visible rows.
  const rows = poolsQ.data?.work_pools ?? [];
  const pools = focused ? rows.filter((pool) => pool.name === selectedPoolName) : rows.slice(0, PAGE_SIZE);
  const hasNext = !focused && rows.length > PAGE_SIZE;
  const workerQueries = useQueries({
    queries: pools.map((p) => ({
      queryKey: ['workers', p.id],
      queryFn: ({ signal }: { signal: AbortSignal }) => api.listWorkers(p.id, signal),
      refetchInterval: (query: { state: { error: unknown } }) =>
        shouldPausePoll(authModalOpen, query.state.error)
          ? false
          : refreshMs
            ? Math.max(refreshMs * 2, 10_000)
            : false,
    })),
  });
  const queueQueries = useQueries({
    queries: pools.map((p) => ({
      queryKey: ['work-queues', p.id],
      queryFn: ({ signal }: { signal: AbortSignal }) => api.listWorkQueues(p.id, signal),
      refetchInterval: (query: { state: { error: unknown } }) =>
        shouldPausePoll(authModalOpen, query.state.error)
          ? false
          : refreshMs
            ? Math.max(refreshMs * 2, 10_000)
            : false,
    })),
  });

  // Pool Modal
  const [poolModalOpen, setPoolModalOpen] = useState(false);
  const [editingPool, setEditingPool] = useState<WorkPool | null>(null);
  const [pName, setPName] = useState('');
  const [pType, setPType] = useState('process');
  const [pTemplate, setPTemplate] = useState('{}');
  const [pPaused, setPPaused] = useState(false);

  // Queue Modal
  const [queuePool, setQueuePool] = useState<WorkPool | null>(null);
  const [editingQueue, setEditingQueue] = useState<WorkQueue | null>(null);
  const [qName, setQName] = useState('');
  const [qPriority, setQPriority] = useState(1);
  const [qCap, setQCap] = useState('');
  const [qDesc, setQDesc] = useState('');
  const [qPaused, setQPaused] = useState(false);
  const [confirmDeleteQueue, setConfirmDeleteQueue] = useState<WorkQueue | null>(null);

  const openPoolModal = (pool: WorkPool | null) => {
    setEditingPool(pool);
    setPName(pool?.name ?? '');
    setPType(pool?.pool_type ?? 'process');
    setPTemplate(JSON.stringify(pool?.base_job_template ?? POOL_PRESETS.process, null, 2));
    setPPaused(pool?.paused ?? false);
    setPoolModalOpen(true);
  };

  const savePoolMut = useMutation({
    mutationFn: async () => {
      const parsed = JSON.parse(pTemplate || '{}') as unknown;
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
        throw new Error('Base job template must be a JSON object');
      }
      const base_job_template = parsed as Record<string, unknown>;
      return api.upsertWorkPool({
        name: pName.trim(),
        pool_type: pType,
        base_job_template,
        paused: pPaused,
      });
    },
    onSuccess: ({ work_pool }) => {
      toast(t('label.saved'), 'ok');
      setPoolModalOpen(false);
      if (!editingPool) navigate('pools', { poolName: work_pool.name });
      queryClient.invalidateQueries({ queryKey: ['work-pools'] });
      queryClient.invalidateQueries({ queryKey: ['overview'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const togglePoolMut = useMutation({
    mutationFn: (p: WorkPool) =>
      api.upsertWorkPool({
        name: p.name,
        pool_type: p.pool_type,
        base_job_template: p.base_job_template ?? {},
        paused: !p.paused,
      }),
    onSuccess: () => {
      toast(t('label.saved'), 'ok');
      queryClient.invalidateQueries({ queryKey: ['work-pools'] });
      queryClient.invalidateQueries({ queryKey: ['overview'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const saveQueueMut = useMutation({
    mutationFn: async (vars: {
      poolId: string;
      name: string;
      priority: number;
      capRaw: string;
      paused: boolean;
      description: string | null;
    }) => {
      if (!Number.isInteger(vars.priority) || vars.priority < 1) {
        throw new Error('Queue priority must be an integer >= 1');
      }
      let concurrency_limit: number | null = null;
      if (vars.capRaw.trim() !== '') {
        const cap = Number(vars.capRaw);
        if (!Number.isInteger(cap) || cap < 0) {
          throw new Error('Queue concurrency limit must be a non-negative integer');
        }
        concurrency_limit = cap;
      }
      return api.upsertWorkQueue(vars.poolId, {
        name: vars.name,
        priority: vars.priority,
        concurrency_limit,
        paused: vars.paused,
        description: vars.description,
      });
    },
    onSuccess: (_res, vars) => {
      toast(t('label.saved'), 'ok');
      queryClient.invalidateQueries({ queryKey: ['work-queues', vars.poolId] });
      setQueuePool(null);
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const toggleQueueMut = useMutation({
    mutationFn: (q: WorkQueue) =>
      api.upsertWorkQueue(q.work_pool_id, {
        name: q.name,
        priority: q.priority,
        concurrency_limit: q.concurrency_limit,
        paused: !q.paused,
        description: q.description,
      }),
    onSuccess: (_res, q) => {
      toast(t('label.saved'), 'ok');
      queryClient.invalidateQueries({ queryKey: ['work-queues', q.work_pool_id] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const deleteQueueMut = useMutation({
    mutationFn: (q: WorkQueue) => api.deleteWorkQueue(q.id),
    onSuccess: (_res, q) => {
      toast(t('label.deleted'), 'ok');
      queryClient.invalidateQueries({ queryKey: ['work-queues', q.work_pool_id] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  return (
    <div className="flex flex-col gap-4">
      {poolsQ.error && (
        <QueryErrorBanner error={poolsQ.error} onRetry={() => void poolsQ.refetch()} />
      )}
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2 text-sm text-[var(--text-muted)]">
          {focused ? (
            <button type="button" className="rf-btn rf-btn-ghost rf-btn-sm" onClick={() => navigate('pools')}>
              {t('label.allPools')}
            </button>
          ) : (
            <PageNav offset={offset} pageSize={PAGE_SIZE} hasNext={hasNext} onChange={setPageStart} />
          )}
          {poolsQ.data && (
            <span>
              {(hasNext || offset > 0) && `${t('label.onPage')} · `}
              {pools.length} {t('ov.poolsCount')}
            </span>
          )}
        </div>
        <button type="button" className="rf-btn rf-btn-primary rf-btn-sm" onClick={() => openPoolModal(null)}>
          <Plus className="h-3.5 w-3.5" />
          <span>{t('btn.newPool')}</span>
        </button>
      </div>

      {poolsQ.isPending ? (
        <div role="status" className="p-4 text-[var(--text-muted)]">{t('label.loading')}</div>
      ) : !poolsQ.data ? null : pools.length === 0 ? (
        <div className="rf-card">
          <EmptyState icon={<Server className="h-5 w-5" />} message={t('pools.empty')} />
        </div>
      ) : (
        pools.map((pool, idx) => {
          const workers = workerQueries[idx]?.data?.workers ?? [];
          const queues = queueQueries[idx]?.data?.work_queues ?? [];
          return (
            <div key={pool.id} className="rf-card overflow-hidden">
              <div className="flex flex-wrap items-center justify-between gap-3 border-b border-[var(--border)] bg-[var(--surface-2)] px-4 py-3">
                <div className="flex min-w-0 flex-wrap items-center gap-2.5">
                  <Server className="h-4 w-4 text-[var(--accent)]" />
                  <span className="wrap-anywhere text-base font-semibold text-[var(--text)]">{pool.name}</span>
                  <span className="rounded-md bg-[var(--info-soft)] px-2 py-0.5 font-mono-code text-xs font-semibold text-[var(--info)]">
                    {pool.pool_type}
                  </span>
                  {pool.paused && (
                    <span className="rounded-full bg-[var(--warn-soft)] px-2 py-0.5 text-xs font-semibold text-[var(--warn)]">
                      {t('label.paused')}
                    </span>
                  )}
                </div>

                <div className="flex flex-wrap items-center gap-2">
                  <button
                    type="button"
                    className="rf-btn rf-btn-ghost rf-btn-xs"
                    onClick={() => navigate('runs', { runsPreset: { work_pool_id: pool.id } })}
                  >
                    {t('nav.runs')} →
                  </button>
                  <button
                    type="button"
                    className="rf-btn rf-btn-ghost rf-btn-xs"
                    onClick={() => {
                      setEditingQueue(null);
                      setQueuePool(pool);
                      setQName('');
                      setQPriority(1);
                      setQCap('');
                      setQDesc('');
                      setQPaused(false);
                    }}
                  >
                    <Plus className="h-3 w-3" />
                    <span>{t('btn.newQueue')}</span>
                  </button>
                  <button
                    type="button"
                    className="rf-btn rf-btn-ghost rf-btn-xs rf-btn-icon"
                    title={t('btn.edit')}
                    aria-label={t('btn.edit')}
                    onClick={() => openPoolModal(pool)}
                  >
                    <Pencil className="h-3 w-3" />
                  </button>
                  <SwitchToggle
                    checked={!pool.paused}
                    tone="ok"
                    loading={togglePoolMut.isPending && togglePoolMut.variables?.id === pool.id}
                    label={`Toggle ${pool.name}`}
                    onChange={() => togglePoolMut.mutate(pool)}
                  />
                </div>
              </div>

              <div className="grid grid-cols-1 gap-4 p-4 lg:grid-cols-12">
                {/* Queues */}
                <div className="flex flex-col gap-2 lg:col-span-5">
                  <div className="text-caption font-semibold uppercase tracking-wider text-[var(--text-muted)]">
                    {t('pools.queues')} ({queueQueries[idx]?.data ? queues.length : '—'})
                  </div>
                  {queueQueries[idx]?.error && (
                    <QueryErrorBanner error={queueQueries[idx].error} onRetry={() => void queueQueries[idx].refetch()} />
                  )}
                  {queueQueries[idx]?.isPending ? (
                    <span className="text-caption text-[var(--text-muted)]">{t('label.loading')}</span>
                  ) : !queueQueries[idx]?.data ? null : queues.length === 0 ? (
                    <div className="rounded-lg border border-dashed border-[var(--border)] p-3 text-caption text-[var(--text-muted)]">
                      {t('pools.noQueues')}
                    </div>
                  ) : (
                    <div className="flex flex-col gap-1.5">
                      {queues.map((q) => (
                        <div
                          key={q.id}
                          className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-[var(--border)] bg-[var(--surface-2)] px-3 py-2"
                        >
                          <div className="min-w-0">
                            <div className="flex flex-wrap items-center gap-2">
                              <span className="font-mono-code text-caption font-semibold text-[var(--text)]">
                                {q.name}
                              </span>
                              <span className="rounded bg-[var(--surface-3)] px-1.5 py-0.5 font-mono-code text-xs text-[var(--text-secondary)]">
                                P{q.priority}
                              </span>
                              {q.concurrency_limit != null && (
                                <span className="font-mono-code text-xs text-[var(--text-muted)]">
                                  cap:{q.concurrency_limit}
                                </span>
                              )}
                            </div>
                          </div>
                          <div className="flex items-center gap-1.5">
                            <SwitchToggle
                              checked={!q.paused}
                              tone="ok"
                              size="sm"
                              loading={toggleQueueMut.isPending && toggleQueueMut.variables?.id === q.id}
                              label={`Toggle ${q.name}`}
                              onChange={() => toggleQueueMut.mutate(q)}
                            />
                            <button
                              type="button"
                              className="rf-btn rf-btn-ghost rf-btn-xs rf-btn-icon"
                              title={t('btn.edit')}
                              aria-label={t('btn.edit')}
                              onClick={() => {
                                setEditingQueue(q);
                                setQueuePool(pool);
                                setQName(q.name);
                                setQPriority(q.priority);
                                setQCap(q.concurrency_limit != null ? String(q.concurrency_limit) : '');
                                setQDesc(q.description ?? '');
                                setQPaused(q.paused);
                              }}
                            >
                              <Pencil className="h-3 w-3" />
                            </button>
                            <button
                              type="button"
                              className="rf-btn rf-btn-danger rf-btn-xs rf-btn-icon"
                              title={t('btn.delete')}
                              aria-label={t('btn.delete')}
                              onClick={() => setConfirmDeleteQueue(q)}
                            >
                              <Trash2 className="h-3 w-3" />
                            </button>
                          </div>
                        </div>
                      ))}
                    </div>
                  )}
                </div>

                {/* Workers */}
                <div className="flex flex-col gap-2 lg:col-span-4">
                  <div className="text-caption font-semibold uppercase tracking-wider text-[var(--text-muted)]">
                    {t('pools.workers')} ({workerQueries[idx]?.data ? workers.length : '—'})
                  </div>
                  {workerQueries[idx]?.error && (
                    <QueryErrorBanner error={workerQueries[idx].error} onRetry={() => void workerQueries[idx].refetch()} />
                  )}
                  {workerQueries[idx]?.isPending ? (
                    <span className="text-caption text-[var(--text-muted)]">{t('label.loading')}</span>
                  ) : !workerQueries[idx]?.data ? null : workers.length === 0 ? (
                    <div className="rounded-lg border border-dashed border-[var(--border)] p-3 text-caption text-[var(--text-muted)]">
                      {t('pools.noWorkers')}
                    </div>
                  ) : (
                    <div className="flex flex-col gap-1.5">
                      {workers.map((w) => {
                        const isOnline = w.status === 'online';
                        const isDraining = w.status === 'draining';
                        const isOffline = !isOnline && !isDraining;
                        const dotClass = isOffline
                          ? 'bg-[var(--text-muted)]'
                          : isDraining
                            ? 'bg-[var(--warn)] rf-pulse'
                            : 'bg-[var(--ok)] rf-pulse';
                        return (
                          <div
                            key={w.id}
                            className="flex items-center justify-between gap-2 rounded-lg border border-[var(--border)] bg-[var(--surface-2)] px-3 py-2"
                          >
                            <div className="flex min-w-0 items-center gap-2">
                              <span className={`h-2 w-2 shrink-0 rounded-full ${dotClass}`} />
                              <span className="truncate font-mono-code text-caption text-[var(--text)]">
                                {w.name}
                              </span>
                            </div>
                            <div className="flex shrink-0 items-center gap-1.5">
                              {isDraining && (
                                <span className="rounded-full bg-[var(--warn-soft)] px-1.5 py-0.5 text-xs font-semibold text-[var(--warn)]">
                                  {t('label.draining')}
                                </span>
                              )}
                              {isOffline && (
                                <span className="rounded-full bg-[var(--neutral-soft)] px-1.5 py-0.5 text-xs font-semibold text-[var(--text-muted)]">
                                  {t('label.offline')}
                                </span>
                              )}
                              <span className="font-mono-code text-xs text-[var(--text-muted)]">
                                {formatRelTime(w.last_heartbeat_at, lang)}
                              </span>
                            </div>
                          </div>
                        );
                      })}
                    </div>
                  )}
                </div>

                {/* Template */}
                <div className="flex flex-col gap-2 lg:col-span-3">
                  <div className="text-caption font-semibold uppercase tracking-wider text-[var(--text-muted)]">
                    {t('pools.template')}
                  </div>
                  <CodeBlock value={pool.base_job_template ?? {}} maxHeight="140px" />
                </div>
              </div>
            </div>
          );
        })
      )}

      {/* Pool Modal */}
      <Modal
        open={poolModalOpen}
        title={`${t('pools.modalPool')}${editingPool ? `: ${editingPool.name}` : ''}`}
        wide
        onClose={() => setPoolModalOpen(false)}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setPoolModalOpen(false)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-primary"
              disabled={savePoolMut.isPending || !pName.trim()}
              onClick={() => savePoolMut.mutate()}
            >
              {t('btn.save')}
            </button>
          </>
        }
      >
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <div>
            <label className="mb-1 block text-caption text-[var(--text-secondary)]">{t('label.name')}</label>
            <input
              className="rf-input font-mono-code"
              value={pName}
              disabled={Boolean(editingPool)}
              onChange={(e) => setPName(e.target.value)}
            />
          </div>
          <div>
            <label className="mb-1 block text-caption text-[var(--text-secondary)]">{t('pools.poolType')}</label>
            <Select
              ariaLabel={t('pools.poolType')}
              className="w-full"
              value={pType}
              onValueChange={(val) => {
                setPType(val);
                if (!editingPool) setPTemplate(JSON.stringify(POOL_PRESETS[val] ?? {}, null, 2));
              }}
              options={[
                { value: 'process', label: 'process' },
                { value: 'docker', label: 'docker' },
                { value: 'kubernetes', label: 'kubernetes' },
              ]}
            />
          </div>
          <div className="sm:col-span-2">
            <label className="mb-1 block text-caption text-[var(--text-secondary)]">{t('pools.template')} (JSON)</label>
            <textarea
              rows={8}
              className="rf-input font-mono-code"
              value={pTemplate}
              onChange={(e) => setPTemplate(e.target.value)}
            />
          </div>
          <label className="flex cursor-pointer items-center gap-2 text-caption">
            <SwitchToggle
              checked={!pPaused}
              onChange={(active) => setPPaused(!active)}
              tone="ok"
              label={t('label.active')}
            />
            <span>{pPaused ? t('label.paused') : t('label.active')}</span>
          </label>
        </div>
      </Modal>

      {/* Queue Modal */}
      <Modal
        open={Boolean(queuePool)}
        title={`${editingQueue ? t('pools.editQueue') : t('pools.modalQueue')} — ${queuePool?.name ?? ''}`}
        onClose={() => {
          setQueuePool(null);
          setEditingQueue(null);
        }}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setQueuePool(null)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-primary"
              disabled={saveQueueMut.isPending || !qName.trim() || !queuePool}
              onClick={() => {
                if (!queuePool) return;
                saveQueueMut.mutate({
                  poolId: queuePool.id,
                  name: qName.trim(),
                  priority: qPriority,
                  capRaw: qCap,
                  paused: qPaused,
                  description: qDesc.trim() || null,
                });
              }}
            >
              {t('btn.save')}
            </button>
          </>
        }
      >
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <div>
            <label className="mb-1 block text-caption text-[var(--text-secondary)]">{t('label.name')}</label>
            <input
              className="rf-input font-mono-code"
              value={qName}
              disabled={Boolean(editingQueue)}
              onChange={(e) => setQName(e.target.value)}
            />
          </div>
          <div>
            <label className="mb-1 block text-caption text-[var(--text-secondary)]">{t('pools.priority')}</label>
            <input
              type="number"
              min={1}
              className="rf-input font-mono-code"
              value={qPriority}
              onChange={(e) => setQPriority(Number(e.target.value || 1))}
            />
          </div>
          <div>
            <label className="mb-1 block text-caption text-[var(--text-secondary)]">{t('pools.cap')}</label>
            <input
              type="number"
              min={0}
              className="rf-input font-mono-code"
              value={qCap}
              placeholder={t('label.unlimited')}
              onChange={(e) => setQCap(e.target.value)}
            />
          </div>
          <div>
            <label className="mb-1 block text-caption text-[var(--text-secondary)]">{t('label.description')}</label>
            <input className="rf-input" value={qDesc} onChange={(e) => setQDesc(e.target.value)} />
          </div>
          <label className="flex cursor-pointer items-center gap-2 text-caption">
            <SwitchToggle
              checked={!qPaused}
              onChange={(active) => setQPaused(!active)}
              tone="ok"
              label={t('label.active')}
            />
            <span>{qPaused ? t('label.paused') : t('label.active')}</span>
          </label>
        </div>
      </Modal>

      <ConfirmModal
        open={Boolean(confirmDeleteQueue)}
        title={t('confirm.deleteTitle')}
        message={t('confirm.deleteMessage', { name: confirmDeleteQueue?.name ?? '' })}
        pending={deleteQueueMut.isPending}
        onCancel={() => setConfirmDeleteQueue(null)}
        onConfirm={() => {
          if (confirmDeleteQueue) {
            deleteQueueMut.mutate(confirmDeleteQueue);
            setConfirmDeleteQueue(null);
          }
        }}
      />
    </div>
  );
}
