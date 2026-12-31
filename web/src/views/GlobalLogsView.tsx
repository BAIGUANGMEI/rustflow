import { useEffect, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Search } from 'lucide-react';
import { api, buildAuthHeaders } from '../lib/api';
import { streamSse } from '../lib/sse';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { LogEntry } from '../types/api';
import { LogConsole } from '../components/logs/LogConsole';
import { QueryErrorBanner, SegmentedControl } from '../components/ui/Primitives';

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
    setLiveLogs([]);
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
        <SegmentedControl
          size="xs"
          ariaLabel="Log viewer mode"
          value={mode}
          onChange={setMode}
          options={[
            { value: 'history', label: t('label.history') },
            { value: 'live', label: t('label.liveSse') },
          ]}
        />

        <form
          className="flex flex-wrap items-center gap-2"
          onSubmit={(e) => {
            e.preventDefault();
            applySearch();
          }}
        >
          <input
            className="rf-input h-[32px] w-52 py-0 font-mono-code text-[11.5px]"
            value={runId}
            onChange={(e) => setRunId(e.target.value)}
            placeholder={t('logs.runIdPlaceholder')}
          />
          <button type="submit" className="rf-btn rf-btn-primary">
            <Search className="h-3.5 w-3.5" />
            <span>{t('btn.query')}</span>
          </button>
        </form>
      </div>

      {mode === 'history' && logsQ.error && (
        <QueryErrorBanner error={logsQ.error} onRetry={() => void logsQ.refetch()} />
      )}

      <LogConsole
        logs={logs}
        levelFilter={level}
        onLevelFilter={(next) => {
          setLevel(next);
          setApplied((prev) => ({ ...prev, level: next }));
        }}
        searchValue={q}
        onSearchChange={(next) => {
          setQ(next);
          if (next === '') setApplied((prev) => ({ ...prev, q: '' }));
        }}
        onSearchSubmit={applySearch}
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
