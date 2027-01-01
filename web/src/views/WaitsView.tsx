import { WaitActions } from '../components/WaitActions';
import { useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { ChevronLeft, ChevronRight, Clock3, Inbox, Radio, RefreshCw, Stamp } from 'lucide-react';
import { useWorkbench } from '../context/WorkbenchContext';
import { useI18n } from '../i18n';
import { ApiError, apiRequest, shouldPausePoll } from '../lib/api';
import { formatDurationMs } from '../lib/format';
import {
  listWaits, pageSize, waitPath,
  type WaitKind, type WaitRecord, type WaitSummary, type WaitTarget,
} from '../lib/waits';

const kinds = ['all', 'approval', 'signal', 'timer'] as const;
const icons = { all: Inbox, approval: Stamp, signal: Radio, timer: Clock3 };
const color = { approval: 'var(--violet)', timer: 'var(--text-secondary)', signal: 'var(--info)' };

function LoadError({ error, retry }: { error: unknown; retry: () => void }) {
  const { t } = useI18n();
  const { setAuthModalOpen } = useWorkbench();
  const denied = error instanceof ApiError && [401, 403].includes(error.status);
  return (
    <div role="alert" className="flex flex-wrap items-center gap-3 p-5">
      {t(denied ? 'wait.denied' : 'wait.error')}
      <button className="rf-btn rf-btn-secondary" onClick={denied ? () => setAuthModalOpen(true) : retry}>
        {t(denied ? 'auth.title' : 'btn.retry')}
      </button>
    </div>
  );
}

function useWaitDate() {
  const { lang, t } = useI18n();
  const { resolvedTimeZone } = useWorkbench();
  const fmt = new Intl.DateTimeFormat(lang, {
    timeZone: resolvedTimeZone, dateStyle: 'medium', timeStyle: 'medium',
  });
  return (ms: number | null) => ms === null ? t('wait.none') : fmt.format(ms);
}

function WaitDetail({ target, close }: { target: WaitTarget; close: () => void }) {
  const { t } = useI18n();
  const { authVersion, authModalOpen, refreshMs } = useWorkbench();
  const date = useWaitDate();
  const detail = useQuery({
    queryKey: ['waits', authVersion, 'detail', target.execution_id, target.key],
    queryFn: ({ signal }) => apiRequest<WaitRecord>(waitPath(target), { signal }),
    gcTime: 0,
    refetchInterval: (q) => shouldPausePoll(authModalOpen, q.state.error)
      || (q.state.data && q.state.data.status !== 'waiting') ? false : refreshMs || false,
  });
  const record = detail.data;
  return (
    <section className="min-w-0 space-y-5 p-5">
      <button className="rf-btn rf-btn-ghost rf-btn-sm" onClick={close}>
        <ChevronLeft className="size-4" />{t('wait.back')}
      </button>
      {detail.isError ? <LoadError error={detail.error} retry={detail.refetch} />
        : !record ? <p role="status">{t('wait.loading')}</p> : (
        <>
          <div>
            <div className="mb-1 text-xs font-medium text-[var(--text-secondary)]">
              {t(`wait.${record.spec.kind}`)} · {t(`wait.${record.status}`)}
            </div>
            <h2 className="break-all text-lg font-semibold">{target.key}</h2>
          </div>
          {record.spec.prompt && (
            <div className="border-l-2 border-[var(--violet)] pl-4">
              <h3 className="mb-2 text-xs font-medium text-[var(--text-secondary)]">{t('wait.prompt')}</h3>
              <p className="whitespace-pre-wrap wrap-anywhere">{record.spec.prompt}</p>
            </div>
          )}
          <dl className="grid grid-cols-[auto_minmax(0,1fr)] gap-x-5 gap-y-3 text-sm [&_dt]:text-[var(--text-secondary)]">
            <dt>{t('wait.execution')}</dt><dd className="break-all font-mono-code">{target.execution_id}</dd>
            <dt>{t('wait.version')}</dt><dd className="break-all font-mono-code">{record.spec.version}</dd>
            <dt>{t('wait.opened')}</dt><dd>{date(record.created_ms)}</dd>
            <dt>{t('wait.until')}</dt><dd>{date(record.deadline_ms)}</dd>
            {record.outcome && <><dt>{t('wait.actor')}</dt><dd className="break-all">{record.outcome.actor}</dd></>}
          </dl>
          {record.status === 'waiting' && <WaitActions target={target} record={record} />}
        </>
      )}
    </section>
  );
}

export function WaitsView() {
  const { authVersion } = useWorkbench();
  return <WaitInbox key={authVersion} />;
}

function WaitInbox() {
  const { t } = useI18n();
  const date = useWaitDate();
  const { authVersion, authModalOpen, refreshMs } = useWorkbench();
  const client = useQueryClient();
  const [filter, setFilter] = useState<WaitKind | 'all'>('all');
  const [pages, setPages] = useState<WaitTarget[]>([]);
  const [target, select] = useState<WaitTarget | null>(null);
  const after = pages.at(-1);
  const poll = (q: { state: { error: unknown } }) =>
    shouldPausePoll(authModalOpen, q.state.error) ? false as const : refreshMs || false as const;
  const page = useQuery({
    queryKey: ['waits', authVersion, 'list', filter, after],
    queryFn: ({ signal }) => listWaits(filter, after, signal),
    refetchInterval: poll,
    gcTime: 0,
  });
  const summary = useQuery({
    queryKey: ['waits', authVersion, 'summary'],
    queryFn: ({ signal }) => apiRequest<WaitSummary>('/api/v1/waits/summary', { signal }),
    refetchInterval: poll,
    gcTime: 0,
  });
  const stats = summary.isError ? undefined : summary.data;
  const counts = stats && {
    all: stats.approvals + stats.signals + stats.timers, approval: stats.approvals,
    signal: stats.signals, timer: stats.timers,
  };
  const rows = (page.data?.waits ?? []).slice(0, pageSize);
  const next = rows.at(-1);
  const reset = (cursor: WaitTarget[]) => { setPages(cursor); select(null); };
  if (page.isError) return <LoadError error={page.error} retry={page.refetch} />;
  return (
    <div className="rf-card overflow-hidden text-sm">
      <div className="flex flex-wrap items-center gap-1 border-b border-[var(--border)] px-3 py-3">
        {kinds.map((kind) => {
          const Icon = icons[kind];
          return (
            <button key={kind} aria-pressed={filter === kind}
              className={`rf-btn rf-btn-sm ${filter === kind ? 'rf-btn-toggle-active' : 'rf-btn-ghost'}`}
              onClick={() => { setFilter(kind); reset([]); }}>
              <Icon className="size-4" />{t(`wait.${kind}`)}
              {counts && <span className="font-mono-code tabular-nums">{counts[kind]}</span>}
            </button>
          );
        })}
        <button className="rf-btn rf-btn-icon rf-btn-ghost ml-auto" aria-label={t('btn.refresh')}
          onClick={() => void client.invalidateQueries({ queryKey: ['waits'] })}>
          <RefreshCw className={`size-4 ${page.isFetching ? 'animate-spin' : ''}`} />
        </button>
      </div>
      <div className="flex flex-wrap gap-x-6 gap-y-1 border-b border-[var(--border)] bg-[var(--surface-2)] px-5 py-3 text-xs text-[var(--text-secondary)]">
        {stats ? <>
          <span>{t('wait.oldest')} <b>{formatDurationMs(stats.oldest_pending_ms)}</b></span>
          <span>{t('wait.ready')} <b>{stats.ready_runs}</b></span>
          <span>{t('wait.blocked')} <b>{stats.blocked_runs}</b></span>
          {stats.blocked_runs > 0 && <span className="text-[var(--warn)]">{t('wait.blockedHint')}</span>}
        </> : summary.isError ? t('wait.summaryError') : t('wait.loading')}
      </div>
      <div className="grid min-h-80 lg:grid-cols-[minmax(0,4fr)_minmax(0,5fr)]">
        <div className={`min-w-0 flex-col lg:flex lg:border-r lg:border-[var(--border)] ${target ? 'hidden' : 'flex'}`}>
          <div className="flex-1 lg:max-h-[58vh] lg:overflow-y-auto">
            {page.isPending ? <p className="p-5" role="status">{t('wait.loading')}</p>
              : !rows.length && <p className="p-5">{t('wait.empty')}</p>}
            {rows.map((row) => {
              const Icon = icons[row.kind];
              const active = row.execution_id === target?.execution_id && row.key === target.key;
              return (
                <button key={waitPath(row)} aria-pressed={active} onClick={() => select(row)}
                  className={`flex w-full items-start gap-3 border-b border-l-2 border-b-[var(--border-subtle)] px-4 py-3 text-left hover:bg-[var(--surface-hover)] ${active ? 'border-l-[var(--accent)] bg-[var(--accent-soft)]' : 'border-l-transparent'}`}>
                  <Icon className="mt-1 size-4 shrink-0" style={{ color: color[row.kind] }} />
                  <span className="min-w-0 flex-1">
                    <span className="block truncate font-semibold" title={row.key}>{row.key}</span>
                    <span className="block truncate font-mono-code text-xs text-[var(--text-secondary)]" title={row.execution_id}>{row.execution_id}</span>
                    <span className="mt-1 block text-xs text-[var(--text-secondary)]">
                      {t(`wait.${row.kind}`)} · {date(row.deadline_ms)}
                    </span>
                  </span>
                  <ChevronRight className="size-4 shrink-0 self-center text-[var(--text-muted)]" />
                </button>
              );
            })}
          </div>
          <div className="flex items-center justify-between border-t border-[var(--border)] p-3 text-xs">
            <button className="rf-btn rf-btn-sm rf-btn-ghost" disabled={!pages.length}
              onClick={() => reset(pages.slice(0, -1))}>{t('btn.prev')}</button>
            {t('wait.page', { n: String(pages.length + 1) })}
            <button className="rf-btn rf-btn-sm rf-btn-ghost" disabled={(page.data?.waits.length ?? 0) <= pageSize}
              onClick={() => next && reset([...pages, { execution_id: next.execution_id, key: next.key }])}>
              {t('btn.next')}
            </button>
          </div>
        </div>
        {target ? <WaitDetail key={waitPath(target)} target={target} close={() => select(null)} /> : (
          <div className="hidden place-content-center space-y-2 p-8 text-center text-[var(--text-secondary)] lg:grid">
            <Inbox className="mx-auto size-8" strokeWidth={1.5} />
            <p className="font-semibold">{t('wait.choose')}</p>
            <p className="text-xs">{t('wait.privacy')}</p>
          </div>
        )}
      </div>
    </div>
  );
}
