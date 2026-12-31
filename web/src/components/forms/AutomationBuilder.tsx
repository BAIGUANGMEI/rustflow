import { useEffect, useRef, useState } from 'react';
import { Plus, Trash2 } from 'lucide-react';
import type { ActionSpec, Deployment, TriggerSpec } from '../../types/api';
import { useI18n } from '../../i18n';

type Unit = 'ms' | 's' | 'm' | 'h';

function decomposeMs(ms: number): { val: number; unit: Unit } {
  if (ms >= 3600_000 && ms % 3600_000 === 0) return { val: ms / 3600_000, unit: 'h' };
  if (ms >= 60_000 && ms % 60_000 === 0) return { val: ms / 60_000, unit: 'm' };
  if (ms >= 1000 && ms % 1000 === 0) return { val: ms / 1000, unit: 's' };
  return { val: ms, unit: 'ms' };
}

function toMs(val: number, unit: Unit): number {
  const n = Math.max(1, Number.isFinite(val) ? val : 1);
  if (unit === 'h') return Math.round(n * 3600_000);
  if (unit === 'm') return Math.round(n * 60_000);
  if (unit === 's') return Math.round(n * 1000);
  return Math.round(n);
}

export const AUTOMATION_PRESETS: Record<
  string,
  { name: string; trigger: TriggerSpec; actions: ActionSpec[] }
> = {
  reactive_failure: {
    name: 'alert-on-flow-failure',
    trigger: {
      kind: 'reactive',
      event_name_prefix: 'rustflow.flow-run.failed',
      resource_kind: 'flow_run',
      threshold: 1,
      within_ms: 60_000,
    },
    actions: [{ kind: 'log_alert', level: 'error', message: 'Flow run entered Failed state' }],
  },
  proactive_sla: {
    name: 'flow-sla-watchdog',
    trigger: {
      kind: 'proactive',
      after_event_prefix: 'rustflow.flow-run.running',
      expect_event_prefix: 'rustflow.flow-run.completed',
      resource_kind: 'flow_run',
      within_ms: 300_000,
    },
    actions: [{ kind: 'log_alert', level: 'warn', message: 'SLA exceeded 5m' }],
  },
  webhook_burst: {
    name: 'webhook-burst-alert',
    trigger: {
      kind: 'reactive',
      event_name_prefix: 'rustflow.webhook.deploy-trigger',
      threshold: 2,
      within_ms: 60_000,
    },
    actions: [{ kind: 'log_alert', level: 'info', message: 'Webhook threshold reached' }],
  },
};

function defaultAction(kind: ActionSpec['kind'], deployments: Deployment[]): ActionSpec {
  if (kind === 'trigger_deployment') {
    return { kind: 'trigger_deployment', deployment_id: deployments[0]?.id ?? '', parameters: {} };
  }
  if (kind === 'cancel_flow_run') {
    return { kind: 'cancel_flow_run', reason: 'cancelled by automation' };
  }
  if (kind === 'webhook') {
    return { kind: 'webhook', url: 'https://example.com/hook', headers: {} };
  }
  return { kind: 'log_alert', level: 'warn', message: 'Automation triggered' };
}

export function AutomationBuilder({
  trigger,
  actions,
  deployments,
  onChangeTrigger,
  onChangeActions,
  onErrorChange,
}: {
  trigger: TriggerSpec;
  actions: ActionSpec[];
  deployments: Deployment[];
  onChangeTrigger: (next: TriggerSpec) => void;
  onChangeActions: (next: ActionSpec[]) => void;
  onErrorChange?: (err: string) => void;
}) {
  const { t } = useI18n();
  const [mode, setMode] = useState<'visual' | 'json'>('visual');
  const [rawTrigger, setRawTrigger] = useState(() => JSON.stringify(trigger, null, 2));
  const [rawActions, setRawActions] = useState(() => JSON.stringify(actions, null, 2));
  const [jsonErr, setJsonErr] = useState('');
  const skipNextSync = useRef(false);

  useEffect(() => {
    if (skipNextSync.current) {
      skipNextSync.current = false;
      return;
    }
    setRawTrigger(JSON.stringify(trigger, null, 2));
    setRawActions(JSON.stringify(actions, null, 2));
    setJsonErr('');
  }, [actions, mode, trigger]);

  useEffect(() => {
    onErrorChange?.(jsonErr);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [jsonErr]);

  const win = decomposeMs(trigger.within_ms || 60_000);

  const switchTriggerKind = (kind: TriggerSpec['kind']) => {
    if (kind === trigger.kind) return;
    if (kind === 'reactive') {
      onChangeTrigger({
        kind: 'reactive',
        event_name_prefix: 'rustflow.flow-run.failed',
        resource_kind: 'flow_run',
        threshold: 1,
        within_ms: trigger.within_ms || 60_000,
        group_by_resource: false,
      });
    } else {
      onChangeTrigger({
        kind: 'proactive',
        after_event_prefix: 'rustflow.flow-run.running',
        expect_event_prefix: 'rustflow.flow-run.completed',
        resource_kind: 'flow_run',
        within_ms: trigger.within_ms || 300_000,
      });
    }
  };

  const updateAction = (idx: number, next: ActionSpec) => {
    onChangeActions(actions.map((a, i) => (i === idx ? next : a)));
  };

  const applyRawJson = (nextTrig: string, nextActs: string) => {
    setRawTrigger(nextTrig);
    setRawActions(nextActs);
    try {
      const tp = JSON.parse(nextTrig) as TriggerSpec;
      const ap = JSON.parse(nextActs) as ActionSpec[];
      if (!tp || typeof tp !== 'object' || !Array.isArray(ap)) {
        setJsonErr(t('label.invalidJson'));
        return;
      }
      setJsonErr('');
      skipNextSync.current = true;
      onChangeTrigger(tp);
      onChangeActions(ap);
    } catch {
      setJsonErr(t('label.invalidJson'));
    }
  };

  return (
    <div className="flex flex-col gap-3">
      <div className="flex items-center justify-end gap-1">
        <button
          type="button"
          onClick={() => !jsonErr && setMode('visual')}
          className={`rf-btn rf-btn-xs ${mode === 'visual' ? 'rf-btn-primary' : 'rf-btn-ghost'}`}
        >
          {t('btn.visualMode')}
        </button>
        <button
          type="button"
          onClick={() => setMode('json')}
          className={`rf-btn rf-btn-xs ${mode === 'json' ? 'rf-btn-primary' : 'rf-btn-ghost'}`}
        >
          {t('btn.jsonMode')}
        </button>
      </div>

      {mode === 'json' ? (
        <div className="flex flex-col gap-3">
          <div>
            <label className="mb-1 block text-[11.5px] font-medium text-[var(--text-secondary)]">
              Trigger (JSON)
            </label>
            <textarea
              rows={6}
              className="rf-input font-mono-code text-[11.5px]"
              value={rawTrigger}
              onChange={(e) => applyRawJson(e.target.value, rawActions)}
            />
          </div>
          <div>
            <label className="mb-1 block text-[11.5px] font-medium text-[var(--text-secondary)]">
              Actions (JSON array)
            </label>
            <textarea
              rows={6}
              className="rf-input font-mono-code text-[11.5px]"
              value={rawActions}
              onChange={(e) => applyRawJson(rawTrigger, e.target.value)}
            />
          </div>
          {jsonErr && <div className="text-[11.5px] text-[var(--bad)]">{jsonErr}</div>}
        </div>
      ) : (
        <>
          {/* Trigger section */}
          <div className="rounded-xl border border-[var(--border)] bg-[var(--surface-2)] p-3.5">
            <div className="mb-2.5 flex flex-wrap items-center justify-between gap-2">
              <span className="rounded bg-[var(--accent-soft)] px-2 py-0.5 text-[10.5px] font-bold uppercase tracking-wider text-[var(--accent)]">
                {t('auto.when')}
              </span>
              <div className="flex items-center gap-1">
                <button
                  type="button"
                  onClick={() => switchTriggerKind('reactive')}
                  className={`rf-btn rf-btn-xs ${trigger.kind === 'reactive' ? 'rf-btn-primary' : 'rf-btn-ghost'}`}
                >
                  {t('auto.reactive')}
                </button>
                <button
                  type="button"
                  onClick={() => switchTriggerKind('proactive')}
                  className={`rf-btn rf-btn-xs ${trigger.kind === 'proactive' ? 'rf-btn-primary' : 'rf-btn-ghost'}`}
                >
                  {t('auto.proactive')}
                </button>
              </div>
            </div>

            {trigger.kind === 'reactive' ? (
              <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2">
                <div className="sm:col-span-2">
                  <label className="text-[11px] text-[var(--text-muted)]">{t('auto.eventPrefix')}</label>
                  <input
                    className="rf-input font-mono-code"
                    value={trigger.event_name_prefix}
                    onChange={(e) => onChangeTrigger({ ...trigger, event_name_prefix: e.target.value })}
                  />
                </div>
                <div>
                  <label className="text-[11px] text-[var(--text-muted)]">{t('auto.resourceKind')}</label>
                  <input
                    className="rf-input font-mono-code"
                    value={trigger.resource_kind ?? ''}
                    placeholder="flow_run / webhook"
                    onChange={(e) => onChangeTrigger({ ...trigger, resource_kind: e.target.value || null })}
                  />
                </div>
                <div>
                  <label className="text-[11px] text-[var(--text-muted)]">{t('auto.threshold')}</label>
                  <input
                    type="number"
                    min={1}
                    className="rf-input font-mono-code"
                    value={trigger.threshold}
                    onChange={(e) =>
                      onChangeTrigger({ ...trigger, threshold: Math.max(1, Number(e.target.value || 1)) })
                    }
                  />
                </div>
                <div>
                  <label className="text-[11px] text-[var(--text-muted)]">{t('auto.windowDuration')}</label>
                  <div className="flex gap-1.5">
                    <input
                      type="number"
                      min={1}
                      className="rf-input font-mono-code"
                      value={win.val}
                      onChange={(e) =>
                        onChangeTrigger({ ...trigger, within_ms: toMs(Number(e.target.value), win.unit) })
                      }
                    />
                    <select
                      className="rf-select w-20"
                      value={win.unit}
                      onChange={(e) =>
                        onChangeTrigger({ ...trigger, within_ms: toMs(win.val, e.target.value as Unit) })
                      }
                    >
                      <option value="ms">ms</option>
                      <option value="s">s</option>
                      <option value="m">m</option>
                      <option value="h">h</option>
                    </select>
                  </div>
                </div>
                <label className="flex cursor-pointer items-center gap-2 self-end pb-1.5 text-[12px] text-[var(--text-secondary)]">
                  <input
                    type="checkbox"
                    checked={Boolean(trigger.group_by_resource)}
                    onChange={(e) => onChangeTrigger({ ...trigger, group_by_resource: e.target.checked })}
                    className="h-3.5 w-3.5 accent-[var(--accent)]"
                  />
                  <span>{t('auto.groupByResource')}</span>
                </label>
              </div>
            ) : (
              <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2">
                <div>
                  <label className="text-[11px] text-[var(--text-muted)]">{t('auto.afterPrefix')}</label>
                  <input
                    className="rf-input font-mono-code"
                    value={trigger.after_event_prefix}
                    onChange={(e) => onChangeTrigger({ ...trigger, after_event_prefix: e.target.value })}
                  />
                </div>
                <div>
                  <label className="text-[11px] text-[var(--text-muted)]">{t('auto.expectPrefix')}</label>
                  <input
                    className="rf-input font-mono-code"
                    value={trigger.expect_event_prefix}
                    onChange={(e) => onChangeTrigger({ ...trigger, expect_event_prefix: e.target.value })}
                  />
                </div>
                <div>
                  <label className="text-[11px] text-[var(--text-muted)]">{t('auto.resourceKind')}</label>
                  <input
                    className="rf-input font-mono-code"
                    value={trigger.resource_kind ?? ''}
                    placeholder="flow_run"
                    onChange={(e) => onChangeTrigger({ ...trigger, resource_kind: e.target.value || null })}
                  />
                </div>
                <div>
                  <label className="text-[11px] text-[var(--text-muted)]">{t('auto.windowDuration')}</label>
                  <div className="flex gap-1.5">
                    <input
                      type="number"
                      min={1}
                      className="rf-input font-mono-code"
                      value={win.val}
                      onChange={(e) =>
                        onChangeTrigger({ ...trigger, within_ms: toMs(Number(e.target.value), win.unit) })
                      }
                    />
                    <select
                      className="rf-select w-20"
                      value={win.unit}
                      onChange={(e) =>
                        onChangeTrigger({ ...trigger, within_ms: toMs(win.val, e.target.value as Unit) })
                      }
                    >
                      <option value="ms">ms</option>
                      <option value="s">s</option>
                      <option value="m">m</option>
                      <option value="h">h</option>
                    </select>
                  </div>
                </div>
              </div>
            )}
          </div>

          {/* Actions section */}
          <div className="rounded-xl border border-[var(--border)] bg-[var(--surface-2)] p-3.5">
            <div className="mb-2.5 flex flex-wrap items-center justify-between gap-2">
              <span className="rounded bg-[var(--ok-soft)] px-2 py-0.5 text-[10.5px] font-bold uppercase tracking-wider text-[var(--ok)]">
                {t('auto.do')} ({actions.length})
              </span>
              <button
                type="button"
                onClick={() => onChangeActions([...actions, defaultAction('log_alert', deployments)])}
                className="rf-btn rf-btn-ghost rf-btn-xs bg-[var(--surface)]"
              >
                <Plus className="h-3 w-3" />
                <span>{t('btn.addAction')}</span>
              </button>
            </div>

            <div className="flex flex-col gap-2">
              {actions.map((act, idx) => (
                <div key={idx} className="rounded-lg border border-[var(--border)] bg-[var(--surface)] p-3">
                  <div className="mb-2 flex items-center justify-between gap-2">
                    <select
                      className="rf-select h-7 py-0 text-[11.5px]"
                      value={act.kind}
                      onChange={(e) => updateAction(idx, defaultAction(e.target.value as ActionSpec['kind'], deployments))}
                    >
                      <option value="log_alert">log_alert</option>
                      <option value="webhook">webhook</option>
                      <option value="trigger_deployment">trigger_deployment</option>
                      <option value="cancel_flow_run">cancel_flow_run</option>
                    </select>
                    <button
                      type="button"
                      disabled={actions.length <= 1}
                      onClick={() => onChangeActions(actions.filter((_, i) => i !== idx))}
                      className="rf-btn rf-btn-danger rf-btn-xs"
                      aria-label="Remove action"
                    >
                      <Trash2 className="h-3 w-3" />
                    </button>
                  </div>

                  {act.kind === 'log_alert' && (
                    <div className="grid grid-cols-1 gap-2 sm:grid-cols-3">
                      <select
                        className="rf-select"
                        value={act.level}
                        onChange={(e) => updateAction(idx, { ...act, level: e.target.value })}
                      >
                        <option value="info">info</option>
                        <option value="warn">warn</option>
                        <option value="error">error</option>
                      </select>
                      <input
                        className="rf-input sm:col-span-2"
                        value={act.message}
                        placeholder={t('auto.actionMessage')}
                        onChange={(e) => updateAction(idx, { ...act, message: e.target.value })}
                      />
                    </div>
                  )}

                  {act.kind === 'webhook' && (
                    <div className="flex flex-col gap-2">
                      <input
                        className="rf-input font-mono-code"
                        value={act.url}
                        placeholder="https://hooks.slack.com/..."
                        onChange={(e) => updateAction(idx, { ...act, url: e.target.value })}
                      />
                      <div className="flex flex-col gap-1">
                        {Object.entries(act.headers ?? {}).map(([hk, hv], hIdx) => (
                          <div key={hIdx} className="flex gap-1.5">
                            <input
                              className="rf-input font-mono-code"
                              value={hk}
                              placeholder="Header"
                              onChange={(e) => {
                                const entries = Object.entries(act.headers ?? {});
                                entries[hIdx] = [e.target.value, hv];
                                updateAction(idx, { ...act, headers: Object.fromEntries(entries) });
                              }}
                            />
                            <input
                              className="rf-input font-mono-code"
                              value={hv}
                              placeholder="Value"
                              onChange={(e) => {
                                updateAction(idx, {
                                  ...act,
                                  headers: { ...(act.headers ?? {}), [hk]: e.target.value },
                                });
                              }}
                            />
                            <button
                              type="button"
                              className="rf-btn rf-btn-ghost rf-btn-xs"
                              onClick={() => {
                                const nextH = { ...(act.headers ?? {}) };
                                delete nextH[hk];
                                updateAction(idx, { ...act, headers: nextH });
                              }}
                            >
                              <Trash2 className="h-3 w-3" />
                            </button>
                          </div>
                        ))}
                        <button
                          type="button"
                          className="rf-btn rf-btn-ghost rf-btn-xs self-start"
                          onClick={() => {
                            const existing = act.headers ?? {};
                            let n = 1;
                            while (`X-Custom-${n}` in existing) n += 1;
                            updateAction(idx, {
                              ...act,
                              headers: { ...existing, [`X-Custom-${n}`]: '' },
                            });
                          }}
                        >
                          <Plus className="h-3 w-3" />
                          <span>{t('btn.addHeader')}</span>
                        </button>
                      </div>
                    </div>
                  )}

                  {act.kind === 'trigger_deployment' && (
                    <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                      <select
                        className="rf-select"
                        value={act.deployment_id}
                        onChange={(e) => updateAction(idx, { ...act, deployment_id: e.target.value })}
                      >
                        <option value="">Select deployment…</option>
                        {deployments.map((d) => (
                          <option key={d.id} value={d.id}>
                            {d.name}
                          </option>
                        ))}
                      </select>
                      <input
                        className="rf-input font-mono-code"
                        value={act.name_prefix ?? ''}
                        placeholder="name_prefix (optional)"
                        onChange={(e) => updateAction(idx, { ...act, name_prefix: e.target.value || null })}
                      />
                    </div>
                  )}

                  {act.kind === 'cancel_flow_run' && (
                    <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                      <input
                        className="rf-input font-mono-code"
                        value={act.flow_run_id ?? ''}
                        placeholder="flow_run_id (blank = triggering run)"
                        onChange={(e) => updateAction(idx, { ...act, flow_run_id: e.target.value || null })}
                      />
                      <input
                        className="rf-input"
                        value={act.reason ?? ''}
                        placeholder={t('auto.actionReason')}
                        onChange={(e) => updateAction(idx, { ...act, reason: e.target.value || null })}
                      />
                    </div>
                  )}
                </div>
              ))}
            </div>
          </div>
        </>
      )}
    </div>
  );
}
