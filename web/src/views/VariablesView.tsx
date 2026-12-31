import { useState } from 'react';
import { keepPreviousData, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Eye, EyeOff, Lock, Pencil, Plus, Trash2, Variable as VarIcon } from 'lucide-react';
import { api } from '../lib/api';
import { formatIsoShort } from '../lib/format';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { Variable } from '../types/api';
import {
  ConfirmModal,
  CopyButton,
  EmptyState,
  Modal,
  QueryErrorBanner,
  SwitchToggle,
} from '../components/ui/Primitives';

export function VariablesView() {
  const { t } = useI18n();
  const queryClient = useQueryClient();
  const { toast, resolvedTimeZone, timeZoneOffset } = useWorkbench();

  const varsQ = useQuery({
    queryKey: ['variables'],
    queryFn: () => api.listVariables(200),
    placeholderData: keepPreviousData,
  });

  const [revealed, setRevealed] = useState<Record<string, unknown>>({});
  const [modalOpen, setModalOpen] = useState(false);
  const [editing, setEditing] = useState<Variable | null>(null);
  const [keyInput, setKeyInput] = useState('');
  const [valInput, setValInput] = useState('');
  const [descInput, setDescInput] = useState('');
  const [isSecret, setIsSecret] = useState(false);
  const [valDirty, setValDirty] = useState(false);
  const [openedUnrevealedSecret, setOpenedUnrevealedSecret] = useState(false);
  const [confirmDeleteKey, setConfirmDeleteKey] = useState<string | null>(null);

  const openModal = (v: Variable | null) => {
    setEditing(v);
    setKeyInput(v?.key ?? '');
    setDescInput(v?.description ?? '');
    setIsSecret(v?.is_secret ?? false);
    setValDirty(false);
    const unrevealed = Boolean(v && v.is_secret && revealed[v.key] === undefined);
    setOpenedUnrevealedSecret(unrevealed);
    if (!v) {
      setValInput('');
    } else if (v.is_secret) {
      const rv = revealed[v.key];
      setValInput(
        rv !== undefined ? (typeof rv === 'string' ? rv : JSON.stringify(rv, null, 2)) : ''
      );
    } else {
      setValInput(typeof v.value === 'string' ? v.value : JSON.stringify(v.value, null, 2));
    }
    setModalOpen(true);
  };

  const toggleReveal = async (v: Variable) => {
    if (revealed[v.key] !== undefined) {
      setRevealed((prev) => {
        const next = { ...prev };
        delete next[v.key];
        return next;
      });
      return;
    }
    try {
      const res = await api.getVariable(v.key);
      setRevealed((prev) => ({ ...prev, [v.key]: res.variable.value }));
    } catch (err) {
      toast((err as Error).message, 'bad');
    }
  };

  const saveMut = useMutation({
    mutationFn: async () => {
      let parsed: unknown;
      if (
        editing &&
        editing.is_secret &&
        (openedUnrevealedSecret ? valInput === '' : !valDirty)
      ) {
        if (revealed[editing.key] !== undefined) {
          parsed = revealed[editing.key];
        } else {
          const existing = await api.getVariable(editing.key);
          parsed = existing.variable.value;
        }
      } else if (editing && !editing.is_secret && !valDirty) {
        // Preserve original value type (e.g. string "123") when only metadata changed.
        parsed = editing.value;
      } else {
        try {
          parsed = JSON.parse(valInput);
        } catch {
          parsed = valInput;
        }
      }
      return api.upsertVariable({
        key: keyInput.trim(),
        value: parsed,
        is_secret: isSecret,
        description: descInput.trim() || null,
      });
    },
    onSuccess: () => {
      toast(t('label.saved'), 'ok');
      setRevealed((prev) => {
        const next = { ...prev };
        delete next[keyInput.trim()];
        return next;
      });
      setModalOpen(false);
      queryClient.invalidateQueries({ queryKey: ['variables'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const deleteMut = useMutation({
    mutationFn: (key: string) => api.deleteVariable(key),
    onSuccess: (_res, key) => {
      toast(t('label.deleted'), 'ok');
      setRevealed((prev) => {
        const next = { ...prev };
        delete next[key];
        return next;
      });
      queryClient.invalidateQueries({ queryKey: ['variables'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const vars = varsQ.data?.variables ?? [];

  return (
    <div className="rf-card overflow-hidden">
      <div className="flex items-center justify-between border-b border-[var(--border)] px-4 py-3">
        <div className="flex items-center gap-2">
          <VarIcon className="h-4 w-4 text-[var(--accent)]" />
          <h2 className="text-[13.5px] font-semibold text-[var(--text)]">
            {t('nav.variables')} ({vars.length})
          </h2>
        </div>
        <button type="button" className="rf-btn rf-btn-primary rf-btn-sm" onClick={() => openModal(null)}>
          <Plus className="h-3.5 w-3.5" />
          <span>{t('btn.newVariable')}</span>
        </button>
      </div>

      {varsQ.error && (
        <div className="p-3">
          <QueryErrorBanner error={varsQ.error} onRetry={() => void varsQ.refetch()} />
        </div>
      )}

      <div className="overflow-x-auto">
        <table className="rf-table">
          <thead>
            <tr>
              <th>{t('col.key')}</th>
              <th>{t('col.value')}</th>
              <th>{t('label.description')}</th>
              <th>{t('label.updated')}</th>
              <th>{t('label.actions')}</th>
            </tr>
          </thead>
          <tbody>
            {vars.length === 0 ? (
              <tr>
                <td colSpan={5}>
                  <EmptyState message={t('vars.empty')} />
                </td>
              </tr>
            ) : (
              vars.map((v) => {
                const shownVal = revealed[v.key] !== undefined ? revealed[v.key] : v.value;
                const formatted = typeof shownVal === 'string' ? shownVal : JSON.stringify(shownVal);
                return (
                  <tr key={v.key}>
                    <td className="whitespace-nowrap">
                      <div className="flex items-center gap-1.5 font-mono-code font-semibold text-[var(--text)]">
                        {v.is_secret && <Lock className="h-3 w-3 text-[var(--warn)]" />}
                        <span>{v.key}</span>
                      </div>
                    </td>
                    <td className="max-w-[320px] truncate font-mono-code text-[11.5px] text-[var(--text-secondary)]">
                      {formatted}
                    </td>
                    <td className="max-w-[200px] truncate text-[var(--text-secondary)]">
                      {v.description || '—'}
                    </td>
                    <td
                      className="whitespace-nowrap font-mono-code text-[11px] text-[var(--text-muted)]"
                      title={`${formatIsoShort(v.updated_at, resolvedTimeZone)} ${timeZoneOffset}`}
                    >
                      {formatIsoShort(v.updated_at, resolvedTimeZone)}
                    </td>
                    <td className="whitespace-nowrap">
                      <div className="flex items-center gap-1">
                        {v.is_secret && (
                          <button
                            type="button"
                            className="rf-btn rf-btn-ghost rf-btn-xs rf-btn-icon"
                            title={revealed[v.key] !== undefined ? t('btn.hide') : t('btn.reveal')}
                            aria-label={revealed[v.key] !== undefined ? t('btn.hide') : t('btn.reveal')}
                            onClick={() => void toggleReveal(v)}
                          >
                            {revealed[v.key] !== undefined ? <EyeOff className="h-3 w-3" /> : <Eye className="h-3 w-3" />}
                          </button>
                        )}
                        <CopyButton text={formatted} />
                        <button
                          type="button"
                          className="rf-btn rf-btn-ghost rf-btn-xs rf-btn-icon"
                          title={t('btn.edit')}
                          aria-label={t('btn.edit')}
                          onClick={() => openModal(v)}
                        >
                          <Pencil className="h-3 w-3" />
                        </button>
                        <button
                          type="button"
                          className="rf-btn rf-btn-danger rf-btn-xs rf-btn-icon"
                          title={t('btn.delete')}
                          aria-label={t('btn.delete')}
                          onClick={() => setConfirmDeleteKey(v.key)}
                        >
                          <Trash2 className="h-3 w-3" />
                        </button>
                      </div>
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
        title={editing ? `${t('vars.modalEdit')}: ${editing.key}` : t('vars.modalCreate')}
        onClose={() => setModalOpen(false)}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setModalOpen(false)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-primary"
              disabled={saveMut.isPending || !keyInput.trim()}
              onClick={() => saveMut.mutate()}
            >
              {t('btn.save')}
            </button>
          </>
        }
      >
        <div className="flex flex-col gap-3">
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('col.key')}</label>
            <input
              className="rf-input font-mono-code"
              value={keyInput}
              disabled={Boolean(editing)}
              onChange={(e) => setKeyInput(e.target.value)}
            />
          </div>
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('col.value')}</label>
            <textarea
              rows={4}
              aria-label={t('col.value')}
              className="rf-input font-mono-code text-[12px]"
              value={valInput}
              placeholder={editing?.is_secret ? t('vars.overwriteHint') : 'value or {"k":"v"}'}
              onChange={(e) => {
                setValInput(e.target.value);
                setValDirty(true);
              }}
            />
          </div>
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('label.description')}</label>
            <input className="rf-input" value={descInput} onChange={(e) => setDescInput(e.target.value)} />
          </div>
          <label className="flex cursor-pointer items-center gap-2 text-[12px] text-[var(--text-secondary)]">
            <SwitchToggle checked={isSecret} onChange={setIsSecret} tone="warn" label={t('label.secret')} />
            <span>{t('vars.isSecret')}</span>
          </label>
        </div>
      </Modal>

      <ConfirmModal
        open={Boolean(confirmDeleteKey)}
        title={t('confirm.deleteTitle')}
        message={t('confirm.deleteMessage', { name: confirmDeleteKey ?? '' })}
        pending={deleteMut.isPending}
        onCancel={() => setConfirmDeleteKey(null)}
        onConfirm={() => {
          if (confirmDeleteKey) {
            deleteMut.mutate(confirmDeleteKey);
            setConfirmDeleteKey(null);
          }
        }}
      />
    </div>
  );
}
