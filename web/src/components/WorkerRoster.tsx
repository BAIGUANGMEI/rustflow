import { useState } from 'react';
import type { GpuReport, Worker } from '../types/api';
import { WorkerDevices } from './WorkerDevices';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import { formatIsoWithOffset, formatRelTime } from '../lib/format';
import { PageNav } from './ui/PageNav';

const PAGE = 12;
const states = ['all', 'online', 'draining', 'offline'] as const;
const status = (worker: Worker) =>
  worker.status === 'online' || worker.status === 'draining' ? worker.status : 'offline';

export function WorkerRoster({ workers, gpu }: { workers: Worker[]; gpu?: GpuReport | null }) {
  const { t, lang } = useI18n();
  const { resolvedTimeZone } = useWorkbench();
  const [filter, setFilter] = useState<typeof states[number]>('all');
  const [query, setQuery] = useState('');
  const [offset, setOffset] = useState(0);
  const counts = { all: workers.length, online: 0, draining: 0, offline: 0 };
  const needle = query.trim().toLowerCase();
  const matches = workers.filter((w) => {
    const state = status(w);
    counts[state]++;
    return (filter === 'all' || filter === state)
      && (!needle || w.name.toLowerCase().includes(needle) || w.id.toLowerCase().includes(needle));
  });
  const start = Math.min(offset, Math.max(0, Math.floor((matches.length - 1) / PAGE) * PAGE));
  return (
    <div className="space-y-2">
      <div className="flex flex-wrap gap-1.5">
        {states.map((state) => (
          <button type="button" key={state} aria-pressed={state === filter}
            className={state === filter ? 'rf-btn rf-btn-xs rf-btn-toggle-active' : 'rf-btn rf-btn-xs rf-btn-ghost'}
            onClick={() => { setOffset(0); setFilter(state); }}>
            {t(`label.${state}`)} · {counts[state]}
          </button>
        ))}
      </div>
      <input className="rf-input" type="search" value={query}
        placeholder={t('ops.workerSearch')} aria-label={t('ops.workerSearch')}
        onChange={(event) => { setQuery(event.target.value); setOffset(0); }} />
      {matches.length === 0 && <p role="status" className="text-caption">{t('ops.empty')}</p>}
      {matches.slice(start, start + PAGE).map((worker) => {
        const state = status(worker);
        const color = state === 'online' ? 'var(--ok)' : state === 'draining' ? 'var(--warn)' : 'var(--text-muted)';
        return (
          <div key={worker.id} className="flex flex-wrap items-center gap-2 rounded-lg border border-[var(--border)] bg-[var(--surface-2)] px-3 py-2.5">
            <span className="h-2 w-2 shrink-0 rounded-full" style={{ backgroundColor: color }} />
            <span className="mr-auto break-all font-mono-code text-caption" title={worker.id}>{worker.name}</span>
            <span className="text-caption font-medium" style={{ color }}>{t(`label.${state}`)}</span>
            <time className="text-caption text-[var(--text-muted)]" dateTime={worker.last_heartbeat_at}
              title={formatIsoWithOffset(worker.last_heartbeat_at, resolvedTimeZone)}>
              {formatRelTime(worker.last_heartbeat_at, lang)}
            </time>
            {gpu && <WorkerDevices worker={worker} gpu={gpu} />}
          </div>
        );
      })}
      {matches.length > PAGE && <PageNav offset={start} pageSize={PAGE}
        hasNext={start + PAGE < matches.length} onChange={setOffset} />}
    </div>
  );
}
