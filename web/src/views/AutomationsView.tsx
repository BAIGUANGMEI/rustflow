import { useEffect, useMemo, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Pencil, Plus, Trash2, Webhook, Zap } from 'lucide-react';
import { api } from '../lib/api';
import { lookupQueries } from '../lib/lookupQueries';
import { formatIsoShort, summarizeAction, summarizeTrigger } from '../lib/format';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { ActionSpec, Automation, TriggerSpec } from '../types/api';
import {
  ConfirmModal,
  EmptyState,
  Modal,
  QueryErrorBanner,
  Select,
  SwitchToggle,
} from '../components/ui/Primitives';
import { AUTOMATION_PRESETS, AutomationBuilder } from '../components/forms/AutomationBuilder';
import { PageNav } from '../components/ui/PageNav';

const PAGE_SIZE = 20;

export function AutomationsView() {
  const { t } = useI18n();
  const queryClient = useQueryClient();
  const { setWebhookModalOpen, toast, resolvedTimeZone, timeZoneOffset } = useWorkbench();

  const [offset, setOffset] = useState(0);
  const autosQ = useQuery({
    queryKey: ['automations', offset],
    queryFn: ({ signal }) => api.listAutomations(PAGE_SIZE + 1, offset, signal),
  });
  // A deletion here or in another client can empty the final page.
  useEffect(() => {
    if (offset && autosQ.isSuccess && !autosQ.isFetching && autosQ.data.automations.length === 0) {
      setOffset(offset - PAGE_SIZE);
    }
  }, [offset, autosQ.isFetching, autosQ.isSuccess, autosQ.data]);
  const depsQ = useQuery({
    ...lookupQueries.deployments,
    staleTime: 20_000,
  });

  const deps = depsQ.data?.deployments ?? [];
  const depMap = useMemo(() => new Map(deps.map((d) => [d.id, d.name])), [deps]);

  const [modalOpen, setModalOpen] = useState(false);
  const [editing, setEditing] = useState<Automation | null>(null);
  const [name, setName] = useState('');
  const [enabled, setEnabled] = useState(true);
  const [trigger, setTrigger] = useState<TriggerSpec>(AUTOMATION_PRESETS.reactive_failure.trigger);
  const [actions, setActions] = useState<ActionSpec[]>(AUTOMATION_PRESETS.reactive_failure.actions);
  const [builderErr, setBuilderErr] = useState('');
  const [presetKey, setPresetKey] = useState('');
  const [confirmDelete, setConfirmDelete] = useState<Automation | null>(null);

  const openModal = (auto: Automation | null) => {
    setEditing(auto);
    setBuilderErr('');
    setPresetKey('');
    if (auto) {
      setName(auto.name);
      setEnabled(auto.enabled);
      setTrigger(auto.trigger_spec);
      setActions(Array.isArray(auto.actions_spec) ? auto.actions_spec : []);
    } else {
      const preset = AUTOMATION_PRESETS.reactive_failure;
      setName(preset.name);
      setEnabled(true);
      setTrigger(preset.trigger);
      setActions(preset.actions);
    }
    setModalOpen(true);
  };

  const saveMut = useMutation({
    mutationFn: () => api.upsertAutomation({ name: name.trim(), enabled, trigger, actions }),
    onSuccess: () => {
      toast(t('label.saved'), 'ok');
      setModalOpen(false);
      if (!editing) setOffset(0);
      queryClient.invalidateQueries({ queryKey: ['automations'] });
      queryClient.invalidateQueries({ queryKey: ['overview'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const toggleMut = useMutation({
    mutationFn: (auto: Automation) =>
      api.upsertAutomation({
        name: auto.name,
        enabled: !auto.enabled,
        trigger: auto.trigger_spec,
        actions: auto.actions_spec,
      }),
    onSuccess: () => {
      toast(t('label.saved'), 'ok');
      queryClient.invalidateQueries({ queryKey: ['automations'] });
      queryClient.invalidateQueries({ queryKey: ['overview'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const deleteMut = useMutation({
    mutationFn: (id: string) => api.deleteAutomation(id),
    onSuccess: () => {
      toast(t('label.deleted'), 'ok');
      queryClient.invalidateQueries({ queryKey: ['automations'] });
      queryClient.invalidateQueries({ queryKey: ['overview'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const rows = autosQ.data?.automations ?? [];
  const automations = rows.slice(0, PAGE_SIZE);
  const hasNext = rows.length > PAGE_SIZE;

  return (
    <div className="flex flex-col gap-4">
      {(autosQ.error || depsQ.error) && (
        <QueryErrorBanner
          error={autosQ.error || depsQ.error}
          onRetry={() => {
            void autosQ.refetch();
            void depsQ.refetch();
          }}
        />
      )}
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2 text-[12.5px] text-[var(--text-muted)]">
          <PageNav offset={offset} pageSize={PAGE_SIZE} hasNext={hasNext} onChange={setOffset} />
          {autosQ.data && (
            <span>
              {(offset > 0 || hasNext) && `${t('label.onPage')} · `}
              {automations.filter((a) => a.enabled).length} / {automations.length} {t('ov.enabledRules')}
            </span>
          )}
        </div>
        <div className="flex items-center gap-2">
          <button
            type="button"
            className="rf-btn rf-btn-ghost rf-btn-sm bg-[var(--surface)]"
            onClick={() => setWebhookModalOpen(true)}
          >
            <Webhook className="h-3.5 w-3.5 text-[var(--accent)]" />
            <span>{t('btn.testWebhook')}</span>
          </button>
          <button
            type="button"
            className="rf-btn rf-btn-primary rf-btn-sm"
            onClick={() => openModal(null)}
          >
            <Plus className="h-3.5 w-3.5" />
            <span>{t('btn.newAutomation')}</span>
          </button>
        </div>
      </div>

      {autosQ.isPending || (offset > 0 && autosQ.isSuccess && automations.length === 0) ? (
        <div role="status" className="p-4 text-[var(--text-muted)]">{t('label.loading')}</div>
      ) : !autosQ.data ? null : automations.length === 0 ? (
        <div className="rf-card">
          <EmptyState icon={<Zap className="h-5 w-5" />} message={t('auto.empty')} />
        </div>
      ) : (
        <div className="grid grid-cols-1 gap-4 xl:grid-cols-2">
          {automations.map((auto) => (
            <div key={auto.id} className="rf-card flex flex-col gap-3 p-4">
              <div className="flex items-start justify-between gap-2">
                <div className="min-w-0">
                  <div className="flex items-center gap-2">
                    <Zap className={`h-4 w-4 shrink-0 ${auto.enabled ? 'text-[var(--accent)]' : 'text-[var(--text-muted)]'}`} />
                    <span className="truncate font-semibold text-[var(--text)]">{auto.name}</span>
                  </div>
                  <div
                    className="mt-0.5 font-mono-code text-[10.5px] text-[var(--text-muted)]"
                    title={`${formatIsoShort(auto.updated_at, resolvedTimeZone)} ${timeZoneOffset}`}
                  >
                    {t('label.updated')}: {formatIsoShort(auto.updated_at, resolvedTimeZone)}
                  </div>
                </div>
                <div className="flex shrink-0 items-center gap-1.5">
                  <SwitchToggle
                    checked={auto.enabled}
                    tone="ok"
                    loading={toggleMut.isPending && toggleMut.variables?.id === auto.id}
                    label={`Toggle ${auto.name}`}
                    onChange={() => toggleMut.mutate(auto)}
                  />
                  <button
                    type="button"
                    className="rf-btn rf-btn-ghost rf-btn-xs rf-btn-icon"
                    title={t('btn.edit')}
                    aria-label={t('btn.edit')}
                    onClick={() => openModal(auto)}
                  >
                    <Pencil className="h-3 w-3" />
                  </button>
                  <button
                    type="button"
                    className="rf-btn rf-btn-danger rf-btn-xs rf-btn-icon"
                    title={t('btn.delete')}
                    aria-label={t('btn.delete')}
                    onClick={() => setConfirmDelete(auto)}
                  >
                    <Trash2 className="h-3 w-3" />
                  </button>
                </div>
              </div>

              <div className="flex flex-col gap-2 rounded-lg border border-[var(--border-subtle)] bg-[var(--surface-2)] p-3 text-[12px]">
                <div className="flex items-start gap-2">
                  <span className="shrink-0 rounded bg-[var(--accent-soft)] px-1.5 py-0.5 text-[10px] font-bold uppercase text-[var(--accent)]">
                    {t('auto.when')}
                  </span>
                  <span className="font-mono-code text-[11.5px] text-[var(--text-secondary)]">
                    {summarizeTrigger(auto.trigger_spec)}
                  </span>
                </div>
                <div className="flex items-start gap-2">
                  <span className="shrink-0 rounded bg-[var(--ok-soft)] px-1.5 py-0.5 text-[10px] font-bold uppercase text-[var(--ok)]">
                    {t('auto.do')}
                  </span>
                  <div className="flex flex-col gap-1 font-mono-code text-[11.5px] text-[var(--text-secondary)]">
                    {(auto.actions_spec || []).map((act, idx) => (
                      <span key={idx}>{summarizeAction(act, depMap)}</span>
                    ))}
                  </div>
                </div>
              </div>
            </div>
          ))}
        </div>
      )}

      <Modal
        open={modalOpen}
        title={`${t('auto.modalTitle')}${editing ? `: ${editing.name}` : ''}`}
        wide
        onClose={() => setModalOpen(false)}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setModalOpen(false)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-primary"
              disabled={saveMut.isPending || !name.trim() || Boolean(builderErr)}
              onClick={() => saveMut.mutate()}
            >
              {t('btn.save')}
            </button>
          </>
        }
      >
        <div className="flex flex-col gap-3">
          <div className="flex flex-wrap items-end gap-3">
            <div className="min-w-[200px] flex-1">
              <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('label.name')}</label>
              <input
                className="rf-input font-mono-code"
                value={name}
                disabled={Boolean(editing)}
                onChange={(e) => setName(e.target.value)}
              />
            </div>
            {!editing && (
              <Select
                ariaLabel={t('auto.presets')}
                className="min-w-[190px]"
                placeholder={t('auto.presets')}
                value={presetKey}
                onValueChange={(val) => {
                  setPresetKey(val);
                  const p = AUTOMATION_PRESETS[val];
                  if (p) {
                    setName(p.name);
                    setTrigger(p.trigger);
                    setActions(p.actions);
                  }
                }}
                options={[
                  { value: 'reactive_failure', label: 'Alert on flow failure' },
                  { value: 'proactive_sla', label: 'SLA watchdog (5m)' },
                  { value: 'webhook_burst', label: 'Webhook burst threshold' },
                ]}
              />
            )}
            <label className="flex cursor-pointer items-center gap-2 pb-1.5 text-[12px]">
              <SwitchToggle checked={enabled} onChange={setEnabled} tone="ok" label={t('label.enabled')} />
              <span>{t('label.enabled')}</span>
            </label>
          </div>

          <AutomationBuilder
            trigger={trigger}
            actions={actions}
            deployments={deps}
            onChangeTrigger={setTrigger}
            onChangeActions={setActions}
            onErrorChange={setBuilderErr}
          />
        </div>
      </Modal>

      <ConfirmModal
        open={Boolean(confirmDelete)}
        title={t('confirm.deleteTitle')}
        message={t('confirm.deleteMessage', { name: confirmDelete?.name ?? '' })}
        pending={deleteMut.isPending}
        onCancel={() => setConfirmDelete(null)}
        onConfirm={() => {
          if (confirmDelete) {
            deleteMut.mutate(confirmDelete.id);
            setConfirmDelete(null);
          }
        }}
      />
    </div>
  );
}
