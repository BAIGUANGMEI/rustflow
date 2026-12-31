import { useState } from 'react';
import { keepPreviousData, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Gauge, Pencil, Plus } from 'lucide-react';
import { api } from '../lib/api';
import { formatIsoShort } from '../lib/format';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { ConcurrencyLimit } from '../types/api';
import { EmptyState, Modal, QueryErrorBanner, SwitchToggle } from '../components/ui/Primitives';

export function ConcurrencyView() {
  const { t } = useI18n();
  const queryClient = useQueryClient();
  const { toast, resolvedTimeZone, timeZoneOffset } = useWorkbench();

  const limitsQ = useQuery({
    queryKey: ['concurrency-limits'],
    queryFn: () => api.listConcurrencyLimits(100),
    placeholderData: keepPreviousData,
  });

  const [modalOpen, setModalOpen] = useState(false);
  const [editing, setEditing] = useState<ConcurrencyLimit | null>(null);
  const [tag, setTag] = useState('');
  const [maxSlots, setMaxSlots] = useState(4);
  const [decay, setDecay] = useState(0);
  const [active, setActive] = useState(true);

  const openModal = (lim: ConcurrencyLimit | null) => {
    setEditing(lim);
    setTag(lim?.tag ?? '');
    setMaxSlots(lim?.max_slots ?? 4);
    setDecay(lim?.slot_decay_per_second ?? 0);
    setActive(lim?.active ?? true);
    setModalOpen(true);
  };

  const saveMut = useMutation({
    mutationFn: () =>
      api.upsertConcurrencyLimit({
        tag: tag.trim(),
        max_slots: maxSlots,
        slot_decay_per_second: decay,
        active,
      }),
    onSuccess: () => {
      toast(t('label.saved'), 'ok');
      setModalOpen(false);
      queryClient.invalidateQueries({ queryKey: ['concurrency-limits'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const toggleMut = useMutation({
    mutationFn: (lim: ConcurrencyLimit) =>
      api.upsertConcurrencyLimit({
        tag: lim.tag,
        max_slots: lim.max_slots,
        slot_decay_per_second: lim.slot_decay_per_second,
        active: !lim.active,
      }),
    onSuccess: () => {
      toast(t('label.saved'), 'ok');
      queryClient.invalidateQueries({ queryKey: ['concurrency-limits'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const limits = limitsQ.data?.limits ?? [];

  return (
    <div className="rf-card overflow-hidden">
      <div className="flex items-center justify-between border-b border-[var(--border)] px-4 py-3">
        <div className="flex items-center gap-2">
          <Gauge className="h-4 w-4 text-[var(--accent)]" />
          <h2 className="text-[13.5px] font-semibold text-[var(--text)]">
            {t('nav.concurrency')} ({limits.length})
          </h2>
        </div>
        <button type="button" className="rf-btn rf-btn-primary rf-btn-sm" onClick={() => openModal(null)}>
          <Plus className="h-3.5 w-3.5" />
          <span>{t('btn.newLimit')}</span>
        </button>
      </div>

      {limitsQ.error && (
        <div className="p-3">
          <QueryErrorBanner error={limitsQ.error} onRetry={() => void limitsQ.refetch()} />
        </div>
      )}

      <div className="overflow-x-auto">
        <table className="rf-table">
          <thead>
            <tr>
              <th>{t('col.tag')}</th>
              <th>{t('col.utilization')}</th>
              <th>{t('col.decay')}</th>
              <th>{t('label.active')}</th>
              <th>{t('label.updated')}</th>
              <th>{t('label.actions')}</th>
            </tr>
          </thead>
          <tbody>
            {limits.length === 0 ? (
              <tr>
                <td colSpan={6}>
                  <EmptyState message={t('conc.empty')} />
                </td>
              </tr>
            ) : (
              limits.map((lim) => {
                const pct = lim.max_slots > 0 ? Math.min(100, Math.round((lim.active_slots / lim.max_slots) * 100)) : 0;
                const barColor = pct >= 90 ? 'var(--bad)' : pct >= 60 ? 'var(--warn)' : 'var(--ok)';
                return (
                  <tr key={lim.id}>
                    <td className="font-mono-code font-semibold text-[var(--text)]">{lim.tag}</td>
                    <td>
                      <div className="flex w-52 items-center gap-2.5">
                        <div className="h-2 flex-1 overflow-hidden rounded-full bg-[var(--surface-3)]">
                          <div className="h-full rounded-full transition-all" style={{ width: `${pct}%`, background: barColor }} />
                        </div>
                        <span className="font-mono-code text-[11.5px] tnum text-[var(--text-secondary)]">
                          {lim.active_slots}/{lim.max_slots}
                        </span>
                      </div>
                    </td>
                    <td className="font-mono-code text-[11.5px] tnum text-[var(--text-secondary)]">
                      {lim.slot_decay_per_second > 0 ? `${lim.slot_decay_per_second}/s` : '—'}
                    </td>
                    <td>
                      <SwitchToggle
                        checked={lim.active}
                        tone="ok"
                        loading={toggleMut.isPending && toggleMut.variables?.id === lim.id}
                        label={`Toggle ${lim.tag}`}
                        onChange={() => toggleMut.mutate(lim)}
                      />
                    </td>
                    <td
                      className="font-mono-code text-[11px] text-[var(--text-muted)]"
                      title={`${formatIsoShort(lim.updated_at, resolvedTimeZone)} ${timeZoneOffset}`}
                    >
                      {formatIsoShort(lim.updated_at, resolvedTimeZone)}
                    </td>
                    <td>
                      <button type="button" className="rf-btn rf-btn-ghost rf-btn-xs" onClick={() => openModal(lim)}>
                        <Pencil className="h-3 w-3" />
                        <span>{t('btn.edit')}</span>
                      </button>
                    </td>
                  </tr>
                );
              })
            )}
          </tbody>
        </table>
      </div>

      <Modal
        open={modalOpen}
        title={`${t('conc.modalTitle')}${editing ? `: ${editing.tag}` : ''}`}
        onClose={() => setModalOpen(false)}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setModalOpen(false)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-primary"
              disabled={saveMut.isPending || !tag.trim()}
              onClick={() => saveMut.mutate()}
            >
              {t('btn.save')}
            </button>
          </>
        }
      >
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <div className="sm:col-span-2">
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('col.tag')}</label>
            <input
              className="rf-input font-mono-code"
              value={tag}
              disabled={Boolean(editing)}
              onChange={(e) => setTag(e.target.value)}
            />
          </div>
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('conc.maxSlots')}</label>
            <input
              type="number"
              min={0}
              className="rf-input font-mono-code"
              value={maxSlots}
              onChange={(e) => setMaxSlots(Number(e.target.value || 0))}
            />
          </div>
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('conc.decay')}</label>
            <input
              type="number"
              min={0}
              step={0.1}
              className="rf-input font-mono-code"
              value={decay}
              onChange={(e) => setDecay(Number(e.target.value || 0))}
            />
          </div>
          <label className="flex cursor-pointer items-center gap-2 text-[12px]">
            <SwitchToggle checked={active} onChange={setActive} tone="ok" label={t('label.active')} />
            <span>{t('label.active')}</span>
          </label>
        </div>
      </Modal>
    </div>
  );
}
