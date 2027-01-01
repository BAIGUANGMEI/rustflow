import { useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { api, type DeadLetter } from '../lib/api';
import { useI18n, type TranslationKey } from '../i18n';
import { QueryErrorBanner } from '../components/ui/Primitives';

const stages = ['publish', 'evaluate', 'action'] as const;

const failureLabels = new Map<string, TranslationKey>([
  ['broker publication failed', 'delivery.publishFailed'],
  ['evaluation failed', 'delivery.evaluationFailed'],
  ['invalid action configuration', 'delivery.invalidConfig'],
  ['invalid action snapshot', 'delivery.invalidSnapshot'],
  ['action target not found', 'delivery.missingTarget'],
  ['action storage error', 'delivery.storageError'],
  ['action execution failed or result unknown', 'delivery.uncertain'],
]);

export function DeliveryPanel() {
  const { t, lang } = useI18n();
  const describe = (message: string | null) => {
    const label = message && failureLabels.get(message);
    return label ? t(label) : message;
  };
  const client = useQueryClient();
  const [cursor, setCursor] = useState(0);
  const [review, setReview] = useState<DeadLetter | null>(null);
  const [reason, setReason] = useState('');
  const status = useQuery({
    queryKey: ['deliveries', cursor],
    queryFn: () => api.deliveries(cursor),
    refetchInterval: review ? false : 10000,
  });
  const replay = useMutation({
    mutationFn: (job: DeadLetter) => api.replayDelivery(job, reason.trim()),
    retry: false,
    onSuccess: async () => {
      setReview(null);
      setReason('');
      await client.invalidateQueries({ queryKey: ['deliveries'] });
    },
  });
  const rows = status.data?.dead_letters ?? [];
  const reset = () => { setReason(''); setReview(null); replay.reset(); };
  if (status.error) return <QueryErrorBanner error={status.error} onRetry={() => void status.refetch()} />;
  if (!status.data) return <div role="status">{t('label.loading')}</div>;

  return (
    <section className="rf-card min-w-0 overflow-hidden text-[13px]" aria-label={t('delivery.title')}>
      <div className="overflow-x-auto">
        <table className="w-full text-right text-xs tabular-nums sm:text-[13px]">
          <thead className="bg-[var(--surface-2)] text-[var(--text-secondary)]">
            <tr>{(['queue', 'pending', 'age', 'dead'] as const).map((key) => (
              <th key={key} scope="col" className="px-1.5 sm:px-4 py-3 font-medium first:text-left">{t(`delivery.${key}`)}</th>
            ))}</tr>
          </thead>
          <tbody>{stages.map((stage) => {
            const depth = status.data.queues[stage];
            return (
              <tr key={stage} className="border-b border-[var(--border)]">
                <th scope="row" className="px-1.5 sm:px-4 py-3 text-left font-medium">{t(`delivery.${stage}`)}</th>
                <td className="px-1.5 sm:px-4">{depth.pending.toLocaleString(lang)}</td>
                <td className="px-1.5 sm:px-4">{depth.pending ? Math.ceil(depth.oldest_age_ms / 1000) + ' s' : '—'}</td>
                <td className={depth.dead ? 'px-1.5 sm:px-4 font-semibold text-[var(--bad)]' : 'px-1.5 sm:px-4'}>{depth.dead}</td>
              </tr>
            );
          })}</tbody>
        </table>
      </div>
      <div className="flex items-center justify-between gap-3 p-4">
        <h2 className="font-semibold">{t('delivery.dead')}</h2>
        <button className="rf-btn rf-btn-ghost" disabled={replay.isPending} onClick={() => { reset(); void status.refetch(); }}>{t('btn.refresh')}</button>
      </div>
      {replay.isSuccess && <p className="px-4 pb-4 text-[var(--ok)]" role="status">{t('delivery.success')}</p>}
      {!rows.length && <p className="px-4 pb-5 text-[var(--text-secondary)]">{t('delivery.empty')}</p>}
      {rows.map((job) => (
        <article key={job.kind + job.job_id} className="border-t border-[var(--border)] p-4">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="min-w-0 flex-1 basis-56">
              <div className="font-medium">{t(`delivery.${job.kind}`)} · {describe(job.last_error)}</div>
              <div className="mt-1 break-all font-mono-code text-xs text-[var(--text-secondary)]">{job.job_id}</div>
              <div className="mt-1 text-xs text-[var(--text-secondary)]">
                {new Date(job.created_ms).toLocaleString(lang)} · {t('delivery.attempts')} {job.attempts}
              </div>
            </div>
            <button className="rf-btn rf-btn-ghost" disabled={replay.isPending}
              onClick={() => { reset(); setReview(job); }}>{t('delivery.review')}</button>
          </div>
          {review?.job_id === job.job_id && review.kind === job.kind && review.replays === job.replays && (
            <form className="mt-3 grid gap-3 border-l-2 border-[var(--warn)] bg-[var(--bg-subtle)] p-3"
              onSubmit={(e) => { e.preventDefault(); if (reason.trim() && !replay.isPending) replay.mutate(review); }}>
              <p>{t('delivery.warning')}</p>
              <input aria-label={t('delivery.reason')} placeholder={t('delivery.reason')} required
                value={reason} disabled={replay.isPending} onChange={(e) => setReason(e.target.value)} className="rf-input w-full" />
              {replay.isError && <p role="alert">{t('delivery.error')}</p>}
              <div className="flex flex-wrap gap-2">
                <button className="rf-btn rf-btn-primary" disabled={!reason.trim() || new TextEncoder().encode(reason.trim()).length > 512 || replay.isPending || replay.isError}>{t('delivery.retry')}</button>
                <button className="rf-btn rf-btn-ghost" type="button" disabled={replay.isPending} onClick={reset}>{t('btn.cancel')}</button>
              </div>
            </form>
          )}
        </article>
      ))}
      {(cursor > 0 || rows.length === 25) && (
        <div className="flex justify-end gap-3 p-4">
          {cursor > 0 && <button disabled={replay.isPending} className="rf-btn" onClick={() => { reset(); setCursor(0); }}>{t('delivery.back')}</button>}
          {rows.length === 25 && <button disabled={replay.isPending} className="rf-btn" onClick={() => { reset(); setCursor(rows[24].seq); }}>{t('btn.next')}</button>}
        </div>
      )}
    </section>
  );
}
