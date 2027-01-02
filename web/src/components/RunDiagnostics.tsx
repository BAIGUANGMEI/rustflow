import { useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { AlertTriangle, History } from 'lucide-react';
import { api } from '../lib/api';
import { formatIsoWithOffset } from '../lib/format';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { FlowRun, TaskRun } from '../types/api';
import { ConfirmModal, QueryErrorBanner } from './ui/Primitives';

function failed(run: FlowRun | TaskRun) {
  return run.state_type === 'failed' || run.state_type === 'crashed';
}

export function RunDiagnostics({ run, tasks, openLogs }: {
  run: FlowRun;
  tasks: TaskRun[];
  openLogs: (taskId: string) => void;
}) {
  const { t } = useI18n();
  const errors = tasks.filter(failed);
  const execution = run.parameters?.execution_id;
  const [showAll, setShowAll] = useState(false);
  const canInspect = typeof execution === 'string' && /^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,159}$/.test(execution);

  return (
    <>
      {(failed(run) || errors.length > 0) && (
        <section className="mb-4 space-y-2 rounded-xl border border-[var(--bad)]/30 bg-[var(--bad-soft)] p-4">
          <div className="flex flex-wrap items-center gap-2">
            <AlertTriangle size={17} className="text-[var(--bad)]" />
            <h3 className="mr-auto font-semibold">{t('diag.failed', { n: String(errors.length) })}</h3>
            <button type="button" className="rf-btn rf-btn-sm" onClick={() => openLogs('')}>
              {t('diag.runLogs')}
            </button>
          </div>
          {failed(run) && run.state_message && (
            <p className="max-h-24 overflow-auto whitespace-pre-wrap break-words text-sm">{run.state_message}</p>
          )}
          <div className="max-h-64 overflow-auto">
            {(showAll ? errors : errors.slice(0, 3)).map((task) => (
              <div className="flex items-center gap-2 border-t border-[var(--border)] py-2" key={task.id}>
                <div className="min-w-0 flex-1">
                  <div className="break-words font-medium">{task.name} · {t('col.attempt')} {task.attempt}</div>
                  <div className="line-clamp-2 break-words text-caption text-[var(--text-secondary)]">
                    {task.state_message || task.task_key}
                  </div>
                </div>
                <button className="rf-btn rf-btn-sm shrink-0" type="button"
                  aria-label={t('diag.taskLogs', { name: task.name })} onClick={() => openLogs(task.id)}>
                  {t('drawer.tabLogs')}
                </button>
              </div>
            ))}
          </div>
          {errors.length > 3 && (
            <button type="button" className="rf-btn rf-btn-ghost rf-btn-sm" aria-expanded={showAll}
              onClick={() => setShowAll(!showAll)}>{t(showAll ? 'diag.less' : 'diag.more')}</button>
          )}
        </section>
      )}
      {canInspect && <ExecutionHistory run={run} execution={execution} />}
    </>
  );
}

const PAGE_SIZE = 6;

function ExecutionHistory({ run, execution }: { run: FlowRun; execution: string }) {
  const { t } = useI18n();
  const { resolvedTimeZone, openRunDrawer } = useWorkbench();
  const client = useQueryClient();
  const [expanded, setExpanded] = useState(false);
  const [confirm, setConfirm] = useState(false);
  const [cursors, setCursors] = useState<string[]>([]);
  const after = cursors.at(-1);
  const history = useQuery({
    queryKey: ['checkpoints', execution, after],
    queryFn: () => api.listCheckpoints(execution, PAGE_SIZE + 1, after),
    enabled: expanded,
    retry: false,
    gcTime: 0,
  });
  const resume = useMutation({
    mutationFn: () => api.resumeFlowRun(run.id, execution),
    retry: false,
    onSuccess: () => {
      void client.invalidateQueries({ queryKey: ['flow-runs'] });
    },
    onSettled: () => setConfirm(false),
  });
  const entries = history.data?.checkpoints ?? [];
  const canResume = failed(run) && Boolean(run.deployment_id) && !run.parent_task_run_id
    && entries.length > 0 && !history.error;

  return (
    <section className="rf-card mb-4 p-3">
      <button type="button" className="rf-btn rf-btn-ghost w-full justify-start"
        aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>
        <History size={16} className="shrink-0" />
        <span>{t('diag.checkpoints')}</span>
        <span className="truncate font-mono-code text-caption text-[var(--text-muted)]">{execution}</span>
        <span aria-hidden className="ml-auto">{expanded ? '−' : '+'}</span>
      </button>
      {expanded && (
        <div className="mt-2 space-y-3">
          {history.isPending ? <p role="status">{t('label.loading')}</p> : history.error ? (
            <QueryErrorBanner error={history.error} onRetry={() => void history.refetch()} />
          ) : entries.length === 0 ? <p>{t('diag.empty')}</p> : (
            <ul>
              {entries.slice(0, PAGE_SIZE).map((entry) => (
                <li key={entry.step} className="flex flex-wrap items-center gap-2 border-t border-[var(--border)] py-2">
                  <code className="mr-auto break-all">{entry.step}</code>
                  <span className="tnum">v{entry.revision}</span>
                  <time className="text-caption text-[var(--text-muted)]">
                    {formatIsoWithOffset(new Date(entry.updated_at_ms).toISOString(), resolvedTimeZone)}
                  </time>
                </li>
              ))}
            </ul>
          )}
          <div className="flex flex-wrap gap-2">
            {after && <button type="button" className="rf-btn rf-btn-sm"
              onClick={() => setCursors(cursors.slice(0, -1))}>{t('btn.prev')}</button>}
            {entries.length > PAGE_SIZE && <button type="button" className="rf-btn rf-btn-sm"
              onClick={() => setCursors([...cursors, entries[PAGE_SIZE - 1].step])}>{t('btn.next')}</button>}
            {resume.data ? (
              <button type="button" className="rf-btn rf-btn-primary ml-auto"
                onClick={() => openRunDrawer(resume.data.flow_run.id)}>{t('diag.openAttempt')}</button>
            ) : canResume && (
              <button type="button" className="rf-btn rf-btn-primary ml-auto"
                onClick={() => setConfirm(true)} disabled={resume.isPending}>{t('diag.resume')}</button>
            )}
          </div>
          {resume.error && <p role="alert" className="text-[var(--bad)]">{resume.error.message}</p>}
        </div>
      )}
      <ConfirmModal open={confirm && canResume} title={t('diag.resume')} danger={false}
        confirmLabel={t('diag.resume')} message={t('diag.explain', { execution })}
        pending={resume.isPending} onCancel={() => setConfirm(false)} onConfirm={() => resume.mutate()} />
    </section>
  );
}
