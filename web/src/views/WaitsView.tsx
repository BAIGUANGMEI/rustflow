import { LoadError, useWaitDate, WaitDetail } from '../components/WaitDetail';
import { useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { ChevronRight, Clock3, Inbox, Radio, RefreshCw, Search, Stamp } from 'lucide-react';
import { useWorkbench } from '../context/WorkbenchContext';
import { useI18n } from '../i18n';
import { apiRequest, shouldPausePoll } from '../lib/api';
import { formatDurationMs } from '../lib/format';
import {
  listWaits, pageSize, validKey, waitPath,
  type WaitKind, type WaitSummary, type WaitTarget,
} from '../lib/waits';

const kinds = ['all', 'approval', 'signal', 'timer'] as const;
const icons = { all: Inbox, approval: Stamp, signal: Radio, timer: Clock3 };
const color = { approval: 'var(--violet)', timer: 'var(--text-secondary)', signal: 'var(--info)' };

export function WaitsView() {
  const { authVersion } = useWorkbench();
  return <WaitInbox key={authVersion} />;
}

function WaitLookup({ onOpen }: { onOpen: (target: WaitTarget) => void }) {
  const { t } = useI18n();
  const [execution, setExecution] = useState('');
  const [key, setKey] = useState('');
  const [invalid, setInvalid] = useState(false);
  return (
    <form className="flex flex-wrap items-end gap-3 border-b border-[var(--border)] p-4" autoComplete="off"
      onSubmit={(e) => {
        e.preventDefault();
        const target = { execution_id: execution.trim(), key: key.trim() };
        if (!validKey(target.execution_id) || !validKey(target.key)) { setInvalid(true); return; }
        onOpen(target);
      }}>
      <label className="min-w-0 flex-1 basis-48">
        {t('wait.execution')}
        <input className="rf-input mt-1" value={execution} onChange={(e) => setExecution(e.target.value)} />
      </label>
      <label className="min-w-0 flex-1 basis-40">
        {t('wait.key')}
        <input className="rf-input mt-1" value={key} onChange={(e) => setKey(e.target.value)} />
      </label>
      <button type="submit" className="rf-btn rf-btn-primary">{t('wait.open')}</button>
      {invalid && <p role="alert" className="w-full text-[var(--bad)]">{t('wait.badKey')}</p>}
    </form>
  );
}

function WaitInbox() {
  const { t } = useI18n();
  const date = useWaitDate();
  const { authVersion, authModalOpen, refreshMs } = useWorkbench();
  const client = useQueryClient();
  const [filter, setFilter] = useState<WaitKind | 'all'>('all');
  const [pages, setPages] = useState<WaitTarget[]>([]);
  const [target, select] = useState<WaitTarget | null>(null);
  const [lookup, setLookup] = useState(false);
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
      <div className="flex flex-wrap items-center gap-2 border-b border-[var(--border)] p-3 sm:p-4">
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
        <button className="rf-btn rf-btn-ghost rf-btn-sm ml-auto" aria-expanded={lookup}
          onClick={() => setLookup((show) => !show)}>
          <Search className="size-4" />{t('wait.find')}
        </button>
        <button className="rf-btn rf-btn-icon rf-btn-ghost" aria-label={t('btn.refresh')}
          onClick={() => void client.invalidateQueries({ queryKey: ['waits'] })}>
          <RefreshCw className={`size-4 ${page.isFetching ? 'animate-spin' : ''}`} />
        </button>
      </div>
      {lookup && <WaitLookup onOpen={(match) => { select(match); setLookup(false); }} />}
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
