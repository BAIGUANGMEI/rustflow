import { useQuery } from '@tanstack/react-query';
import { ChevronLeft } from 'lucide-react';
import { useWorkbench } from '../context/WorkbenchContext';
import { useI18n } from '../i18n';
import { ApiError, apiRequest, shouldPausePoll } from '../lib/api';
import { waitPath, type WaitRecord, type WaitTarget } from '../lib/waits';
import { WaitActions } from './WaitActions';

export function LoadError({ error, retry }: { error: unknown; retry: () => void }) {
  const { t } = useI18n();
  const { setAuthModalOpen } = useWorkbench();
  const denied = error instanceof ApiError && [401, 403].includes(error.status);
  if (error instanceof ApiError && error.status === 404) return <p role="alert">{t('wait.missing')}</p>;
  return (
    <div role="alert" className="flex flex-wrap items-center gap-3 p-5">
      {t(denied ? 'wait.denied' : 'wait.error')}
      <button className="rf-btn rf-btn-secondary" onClick={denied ? () => setAuthModalOpen(true) : retry}>
        {t(denied ? 'auth.title' : 'btn.retry')}
      </button>
    </div>
  );
}

export function useWaitDate() {
  const { lang, t } = useI18n();
  const { resolvedTimeZone } = useWorkbench();
  const fmt = new Intl.DateTimeFormat(lang, {
    timeZone: resolvedTimeZone, dateStyle: 'medium', timeStyle: 'medium',
  });
  return (ms: number | null) => ms === null ? t('wait.none') : fmt.format(ms);
}

export function WaitDetail({ target, close }: { target: WaitTarget; close?: () => void }) {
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
      {close && <button className="rf-btn rf-btn-ghost rf-btn-sm" onClick={close}>
        <ChevronLeft className="size-4" />{t('wait.back')}
      </button>}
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
            {record.outcome && <>
              <dt>{t('wait.actor')}</dt><dd className="break-all">{record.outcome.actor}</dd>
              <dt>{t('wait.request')}</dt><dd className="break-all font-mono-code">{record.outcome.request_id}</dd>
              {record.outcome.recorded_ms != null && <><dt>{t('wait.recorded')}</dt><dd>{date(record.outcome.recorded_ms)}</dd></>}
            </>}
          </dl>
          {record.status === 'waiting' && <WaitActions target={target} record={record} />}
        </>
      )}
    </section>
  );
}
