import { useEffect, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Search } from 'lucide-react';
import { api, buildAuthHeaders } from '../lib/api';
import { streamSse } from '../lib/sse';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { LogEntry } from '../types/api';
import { LogConsole } from '../components/logs/LogConsole';

export function GlobalLogsView() {
  const { t } = useI18n();
  const { auth, openRunDrawer, toast } = useWorkbench();

  const [mode, setMode] = useState<'history' | 'live'>('history');
  const [level, setLevel] = useState('ALL');
  const [q, setQ] = useState('');
  const [runId, setRunId] = useState('');
  const [applied, setApplied] = useState({ level: 'ALL', q: '', runId: '' });
  const [liveLogs, setLiveLogs] = useState<LogEntry[]>([]);

  const logsQ = useQuery({
    queryKey: ['global-logs', applied],
    queryFn: () =>
      api.queryLogs({
        level: applied.level !== 'ALL' ? applied.level : undefined,
        q: applied.q.trim() || undefined,
        flow_run_id: applied.runId.trim() || undefined,
        limit: 400,
      }),
    enabled: mode === 'history',
  });

  useEffect(() => {
    if (mode !== 'live') return;
    const controller = new AbortController();
    const qs = new URLSearchParams();
    if (applied.level !== 'ALL') qs.set('level', applied.level);
    if (applied.q.trim()) qs.set('q', applied.q.trim());
    if (applied.runId.trim()) qs.set('flow_run_id', applied.runId.trim());

    void streamSse(`/api/v1/logs/stream${qs.toString() ? `?${qs.toString()}` : ''}`, {
      headers: buildAuthHeaders(auth),
      signal: controller.signal,
      onMessage: (frame) => {
        try {
          const entry = JSON.parse(frame.data) as LogEntry;
          setLiveLogs((prev) => {
            if (prev.some((x) => x.id === entry.id)) return prev;
            return [...prev, entry].slice(-500);
          });
        } catch {
          // ignore
        }
      },
      onError: (err, fatal) => {
        if (fatal) {
          toast(`Log stream rejected: ${(err as Error).message}`, 'bad');
        }
      },
    });
    return () => controller.abort();
  }, [applied, auth, mode, toast]);

  const applySearch = () => setApplied({ level, q, runId });

  const logs =
    mode === 'live'
      ? liveLogs
      : [...(logsQ.data?.logs ?? [])].sort((a, b) => a.timestamp.localeCompare(b.timestamp));

  return (
    <div className="rf-card flex flex-col gap-4 p-4">
      <div className="flex flex-wrap items-center justify-between gap-2.5">
        <div className="inline-flex rounded-lg border border-[var(--border)] bg-[var(--surface-2)] p-0.5">
          <button
            type="button"
            onClick={() => setMode('history')}
            className={`rf-btn rf-btn-xs ${mode === 'history' ? 'rf-btn-primary' : 'border-transparent bg-transparent text-[var(--text-secondary)]'}`}
          >
            {t('label.history')}
          </button>
          <button
            type="button"
            onClick={() => setMode('live')}
            className={`rf-btn rf-btn-xs ${mode === 'live' ? 'rf-btn-primary' : 'border-transparent bg-transparent text-[var(--text-secondary)]'}`}
          >
            {t('label.liveSse')}
          </button>
        </div>

        <form
          className="flex flex-wrap items-center gap-2"
          onSubmit={(e) => {
            e.preventDefault();
            applySearch();
          }}
        >
          <input
            className="rf-input h-8 w-52 py-0 font-mono-code text-[11.5px]"
            value={runId}
            onChange={(e) => setRunId(e.target.value)}
            placeholder={t('logs.runIdPlaceholder')}
          />
          <button type="submit" className="rf-btn rf-btn-primary rf-btn-sm h-8">
            <Search className="h-3.5 w-3.5" />
            <span>{t('btn.query')}</span>
          </button>
        </form>
      </div>

      <LogConsole
        logs={logs}
        levelFilter={level}
        onLevelFilter={(next) => {
          setLevel(next);
          setApplied((prev) => ({ ...prev, level: next }));
        }}
        searchValue={q}
        onSearchChange={setQ}
        liveActive={mode === 'live'}
        onToggleLive={() => setMode((m) => (m === 'live' ? 'history' : 'live'))}
        onClear={mode === 'live' ? () => setLiveLogs([]) : undefined}
        showRunId
        onOpenRun={openRunDrawer}
        downloadName="rustflow-global.log"
        heightClass="h-[62vh]"
      />
    </div>
  );
}
