import { useEffect, useState } from 'react';
import type { FlowRun, TaskRun } from '../../types/api';
import { formatDurationMs, runDurationMs, stateMeta, TERMINAL_STATES } from '../../lib/format';
import { useI18n } from '../../i18n';

const PAGE_SIZE = 50;

export function TaskGanttChart({ flowRun, taskRuns, onOpenTaskLogs }: {
  flowRun: FlowRun | null;
  taskRuns: TaskRun[];
  onOpenTaskLogs: (taskId: string) => void;
}) {
  const { t, lang } = useI18n();
  const [query, setQuery] = useState('');
  const [slowFirst, setSlowFirst] = useState(false);
  const [offset, setOffset] = useState(0);
  const [now, setNow] = useState(Date.now);
  const live = taskRuns.some((task) => task.start_time && !task.end_time && !TERMINAL_STATES.has(task.state_type));
  useEffect(() => {
    if (!live) return;
    const timer = window.setInterval(() => setNow(Date.now()), 1000);
    return () => window.clearInterval(timer);
  }, [live]);

  // Keep one scale across pages and searches. Queued tasks have no execution interval.
  let start = Date.parse(flowRun?.start_time ?? '');
  let end = Date.parse(flowRun?.end_time ?? '');
  const needle = query.trim().toLowerCase();
  const rows = [];
  for (const task of taskRuns) {
    const at = Date.parse(task.start_time ?? '');
    const duration = runDurationMs(task, now);
    if (Number.isFinite(at)) {
      start = Number.isFinite(start) ? Math.min(start, at) : at;
      const until = at + (duration ?? 0);
      end = Number.isFinite(end) ? Math.max(end, until) : until;
    }
    if (!needle || `${task.name} ${task.task_key} ${task.id}`.toLowerCase().includes(needle)) {
      rows.push({ task, at, duration });
    }
  }
  if (slowFirst) rows.sort((a, b) => (b.duration ?? -1) - (a.duration ?? -1));
  const span = Number.isFinite(end - start) ? Math.max(1, end - start) : null;
  const first = Math.min(offset, Math.max(0, Math.floor((rows.length - 1) / PAGE_SIZE) * PAGE_SIZE));
  const page = rows.slice(first, first + PAGE_SIZE);

  return (
    <section aria-label={t('drawer.modeGantt')} className="space-y-3">
      <div className="flex flex-wrap items-center gap-2">
        <input className="rf-input min-w-0 flex-1 basis-44" type="search" value={query}
          onChange={(event) => { setQuery(event.target.value); setOffset(0); }}
          aria-label={t('graph.search')} placeholder={t('graph.search')} />
        <button type="button" className={`rf-btn rf-btn-sm ${slowFirst ? 'rf-btn-primary' : 'rf-btn-ghost'}`}
          aria-pressed={slowFirst} onClick={() => { setSlowFirst(!slowFirst); setOffset(0); }}>
          {t('graph.slow')}
        </button>
      </div>
      <div className="overflow-hidden rounded-xl border border-[var(--border)]">
        {span !== null && (
          <div className="flex justify-between bg-[var(--surface-2)] px-3 py-2 font-mono-code text-xs text-[var(--text-muted)]">
            {[0, 0.25, 0.5, 0.75, 1].map((frac) => (
              <span key={frac}>{frac ? '+' + formatDurationMs(span * frac) : '0ms'}</span>
            ))}
          </div>
        )}
        {page.length === 0 && <p role="status" className="p-5 text-center">{t('graph.empty')}</p>}
        {page.map(({ task, at, duration }) => {
          const state = stateMeta(task.state_type, lang);
          return (
            <button key={task.id} type="button" onClick={() => onOpenTaskLogs(task.id)}
              title={t('diag.taskLogs', { name: task.name })}
              className="block w-full cursor-pointer space-y-2 border-t border-[var(--border)] px-3 py-3 text-left hover:bg-[var(--surface-hover)]">
              <span className="flex flex-wrap items-baseline gap-x-3 gap-y-1 text-caption">
                <span className="mr-auto min-w-0 break-all font-semibold">{task.name}</span>
                {task.attempt > 1 && <span>{t('col.attempt')} {task.attempt}</span>}
                <span style={{ color: state.textColor }}>{state.label}</span>
                <span className="font-mono-code tnum">{duration == null ? '—' : formatDurationMs(duration)}</span>
              </span>
              <span className="relative block h-2.5 overflow-hidden rounded bg-[var(--surface-3)]">
                {span !== null && duration != null && (
                  <span className="absolute inset-y-0 min-w-0.5 rounded"
                    style={{ left: `${Math.min(99.5, (at - start) * 100 / span)}%`,
                      width: `${duration * 100 / span}%`, background: state.color }} />
                )}
              </span>
            </button>
          );
        })}
      </div>
      {rows.length > PAGE_SIZE && (
        <div className="flex items-center justify-end gap-2 text-caption">
          <span className="mr-auto tnum">{first + 1}–{first + page.length} / {rows.length}</span>
          <button type="button" className="rf-btn rf-btn-sm" disabled={!first}
            onClick={() => setOffset(first - PAGE_SIZE)}>{t('btn.prev')}</button>
          <button type="button" className="rf-btn rf-btn-sm" disabled={first + PAGE_SIZE >= rows.length}
            onClick={() => setOffset(first + PAGE_SIZE)}>{t('btn.next')}</button>
        </div>
      )}
    </section>
  );
}
