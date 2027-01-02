import { useQuery } from '@tanstack/react-query';
import { ArrowUpRight, Inbox, Radio } from 'lucide-react';
import { useWorkbench } from '../context/WorkbenchContext';
import { api, apiRequest, shouldPausePoll, type DeliveryStatus } from '../lib/api';
import type { WaitSummary } from '../lib/waits';
import { useI18n } from '../i18n';

export function OperationsSummary() {
  const { t } = useI18n();
  const { authVersion, authModalOpen, refreshMs } = useWorkbench();
  const session = useQuery({ queryKey: ['whoami'], queryFn: api.whoami, staleTime: 30_000 });
  const user = session.data?.principal;
  const canInspect = user?.role === 'admin' || user?.role === 'operator';
  const canReview = user?.role === 'admin' && user.workspace === '*';
  const poll = (q: { state: { error: unknown } }) =>
    !refreshMs || shouldPausePoll(authModalOpen, q.state.error) ? false as const : Math.max(15_000, refreshMs);
  const waits = useQuery({
    queryKey: ['waits', authVersion, 'summary'],
    queryFn: ({ signal }) => apiRequest<WaitSummary>('/api/v1/waits/summary', { signal }),
    enabled: canInspect,
    refetchInterval: poll,
    gcTime: 0,
    retry: false,
  });
  const delivery = useQuery({
    queryKey: ['deliveries', 'summary'],
    queryFn: ({ signal }) => apiRequest<DeliveryStatus>('/api/v1/deliveries?limit=0', { signal }),
    enabled: canReview,
    refetchInterval: poll,
    gcTime: 0,
    retry: false,
  });
  if (!canInspect) return null;
  const jobs = delivery.data?.queues ? Object.values(delivery.data.queues) : [];
  const dead = jobs.reduce((sum, lane) => sum + lane.dead, 0);
  const pending = jobs.reduce((sum, lane) => sum + lane.pending, 0);
  const link = 'rf-card relative flex min-w-0 flex-wrap items-center gap-x-4 gap-y-2 px-4 py-3 text-caption hover:border-[var(--accent)]';
  const heading = 'mr-auto max-sm:w-full flex items-center gap-2 font-semibold text-[var(--text)]';
  const unknown = (loading: boolean) => <span className="text-[var(--text-muted)]">
    {t(loading ? 'label.loading' : 'ops.unavailable')}
  </span>;
  return (
    <div className={canReview ? 'grid gap-4 xl:grid-cols-2' : 'grid'}>
      <a className={link} href="#waits">
        <span className={heading}><Inbox size={16} />{t('nav.waits')}</span>
        {waits.data && !waits.error ? <>
          <span>{t('wait.approval')} <b>{waits.data.approvals}</b></span>
          <span>{t('wait.signal')} <b>{waits.data.signals}</b></span>
          <span>{t('wait.timer')} <b>{waits.data.timers}</b></span>
          <span className={waits.data.blocked_runs ? 'text-[var(--warn)]' : ''}>
            {t('wait.blocked')} <b>{waits.data.blocked_runs}</b>
          </span>
        </> : unknown(waits.isPending)}
        <ArrowUpRight size={16} className="text-[var(--accent)] max-sm:absolute max-sm:right-4 max-sm:top-3" />
      </a>
      {canReview && (
        <a className={link} href="#events?view=delivery">
          <span className={heading}><Radio size={16} />{t('delivery.title')}</span>
          {jobs.length === 3 && !delivery.error ? <>
            <span>{t('delivery.pending')} <b>{pending}</b></span>
            <span className={dead ? 'text-[var(--bad)]' : ''}>{t('delivery.dead')} <b>{dead}</b></span>
          </> : unknown(delivery.isPending)}
          <ArrowUpRight size={16} className="text-[var(--accent)] max-sm:absolute max-sm:right-4 max-sm:top-3" />
        </a>
      )}
    </div>
  );
}
