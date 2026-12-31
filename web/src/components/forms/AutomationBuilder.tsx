import { useEffect, useRef, useState } from 'react';
import { Plus, Trash2 } from 'lucide-react';
import type { ActionSpec, Deployment, TriggerSpec } from '../../types/api';
import { useI18n } from '../../i18n';
import { SegmentedControl, Select } from '../ui/Primitives';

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

const VALID_TRIGGER_KINDS = new Set(['reactive', 'proactive']);
const VALID_ACTION_KINDS = new Set([
  'log_alert',
  'webhook',
  'trigger_deployment',
  'cancel_flow_run',
]);

function WebhookHeadersEditor({
  headers,
  onChange,
  addLabel,
}: {
  headers: Record<string, string>;
  onChange: (next: Record<string, string>) => void;
  addLabel: string;
}) {
  const [rows, setRows] = useState<Array<[string, string]>>(() => Object.entries(headers));
  const lastSerializedRef = useRef<string>(JSON.stringify(headers));

  useEffect(() => {
    const incoming = JSON.stringify(headers);
    if (incoming !== lastSerializedRef.current) {
      lastSerializedRef.current = incoming;
      setRows(Object.entries(headers));
    }
  }, [headers]);

  const commitRows = (nextRows: Array<[string, string]>) => {
    setRows(nextRows);
    const nextObj: Record<string, string> = {};
    for (const [k, v] of nextRows) {
      const trimmed = k.trim();
      if (trimmed) nextObj[trimmed] = v;
    }
    lastSerializedRef.current = JSON.stringify(nextObj);
    onChange(nextObj);
  };

  return (
    <div className="flex flex-col gap-1">
      {rows.map(([hk, hv], hIdx) => (
        <div key={hIdx} className="flex gap-1.5">
          <input
            className="rf-input font-mono-code"
            value={hk}
            placeholder="Header"
            onChange={(e) => {
              const nextRows = rows.map((row, idx): [string, string] =>
                idx === hIdx ? [e.target.value, row[1]] : row
              );
              commitRows(nextRows);
            }}
          />
          <input
            className="rf-input font-mono-code"
            value={hv}
            placeholder="Value"
            onChange={(e) => {
              const nextRows = rows.map((row, idx): [string, string] =>
                idx === hIdx ? [row[0], e.target.value] : row
              );
              commitRows(nextRows);
            }}
          />
          <button
            type="button"
            className="rf-btn rf-btn-ghost rf-btn-xs"
            onClick={() => commitRows(rows.filter((_, idx) => idx !== hIdx))}
          >
            <Trash2 className="h-3 w-3" />
          </button>
        </div>
      ))}
      <button
        type="button"
        className="rf-btn rf-btn-ghost rf-btn-xs self-start"
        onClick={() => {
          const existing = new Set(rows.map(([k]) => k));
          let n = 1;
          while (existing.has(`X-Custom-${n}`)) n += 1;
          commitRows([...rows, [`X-Custom-${n}`, '']]);
        }}
      >
        <Plus className="h-3 w-3" />
        <span>{addLabel}</span>
      </button>
    </div>
  );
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
      const tp = JSON.parse(nextTrig) as unknown;
      const ap = JSON.parse(nextActs) as unknown;
      if (
        !tp ||
        typeof tp !== 'object' ||
        Array.isArray(tp) ||
        !VALID_TRIGGER_KINDS.has(String((tp as Record<string, unknown>).kind))
      ) {
        setJsonErr('Trigger must be a JSON object with kind "reactive" or "proactive"');
        return;
      }
      if (
        !Array.isArray(ap) ||
        ap.some(
          (a) =>
            !a ||
            typeof a !== 'object' ||
            Array.isArray(a) ||
            !VALID_ACTION_KINDS.has(String((a as Record<string, unknown>).kind))
        )
      ) {
        setJsonErr(
          'Actions must be an array of objects with kind in log_alert, webhook, trigger_deployment, cancel_flow_run'
        );
        return;
      }
      setJsonErr('');
      skipNextSync.current = true;
      onChangeTrigger(tp as TriggerSpec);
      onChangeActions(ap as ActionSpec[]);
    } catch {
      setJsonErr(t('label.invalidJson'));
    }
  };

  return (
    <div className="flex flex-col gap-3">
      <div className="flex items-center justify-end">
        <SegmentedControl
          size="xs"
          ariaLabel="Automation editor mode"
          value={mode}
          onChange={(next) => {
            if (next === 'visual' && jsonErr) return;
            setMode(next);
          }}
          options={[
            { value: 'visual', label: t('btn.visualMode') },
            { value: 'json', label: t('btn.jsonMode') },
          ]}
        />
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
              <SegmentedControl
                size="xs"
                ariaLabel={t('auto.triggerKind')}
                value={trigger.kind}
                onChange={switchTriggerKind}
                options={[
                  { value: 'reactive', label: t('auto.reactive') },
                  { value: 'proactive', label: t('auto.proactive') },
                ]}
              />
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
                    <Select
                      ariaLabel="Window unit"
                      className="w-20 shrink-0"
                      value={win.unit}
                      onValueChange={(u) =>
                        onChangeTrigger({ ...trigger, within_ms: toMs(win.val, u as Unit) })
                      }
                      options={[
                        { value: 'ms', label: 'ms' },
                        { value: 's', label: 's' },
                        { value: 'm', label: 'm' },
                        { value: 'h', label: 'h' },
                      ]}
                    />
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
                    <Select
                      ariaLabel="Window unit"
                      className="w-20 shrink-0"
                      value={win.unit}
                      onValueChange={(u) =>
                        onChangeTrigger({ ...trigger, within_ms: toMs(win.val, u as Unit) })
                      }
                      options={[
                        { value: 'ms', label: 'ms' },
                        { value: 's', label: 's' },
                        { value: 'm', label: 'm' },
                        { value: 'h', label: 'h' },
                      ]}
                    />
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
                    <Select
                      ariaLabel={t('auto.actionKind')}
                      size="sm"
                      className="min-w-[172px]"
                      value={act.kind}
                      onValueChange={(k) =>
                        updateAction(idx, defaultAction(k as ActionSpec['kind'], deployments))
                      }
                      options={[
                        { value: 'log_alert', label: 'log_alert' },
                        { value: 'webhook', label: 'webhook' },
                        { value: 'trigger_deployment', label: 'trigger_deployment' },
                        { value: 'cancel_flow_run', label: 'cancel_flow_run' },
                      ]}
                    />
                    <button
                      type="button"
                      disabled={actions.length <= 1}
                      onClick={() => onChangeActions(actions.filter((_, i) => i !== idx))}
                      className="rf-btn rf-btn-danger rf-btn-xs rf-btn-icon"
                      aria-label="Remove action"
                      title="Remove action"
                    >
                      <Trash2 className="h-3 w-3" />
                    </button>
                  </div>

                  {act.kind === 'log_alert' && (
                    <div className="grid grid-cols-1 gap-2 sm:grid-cols-3">
                      <Select
                        ariaLabel={t('auto.actionLevel')}
                        className="w-full"
                        value={act.level}
                        onValueChange={(lvl) => updateAction(idx, { ...act, level: lvl })}
                        options={[
                          { value: 'info', label: 'info' },
                          { value: 'warn', label: 'warn' },
                          { value: 'error', label: 'error' },
                        ]}
                      />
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
                      <WebhookHeadersEditor
                        headers={act.headers ?? {}}
                        onChange={(nextHeaders) => updateAction(idx, { ...act, headers: nextHeaders })}
                        addLabel={t('btn.addHeader')}
                      />
                    </div>
                  )}

                  {act.kind === 'trigger_deployment' && (
                    <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                      <Select
                        ariaLabel={t('auto.actionDeployment')}
                        className="w-full"
                        placeholder="Select deployment…"
                        value={act.deployment_id}
                        onValueChange={(id) => updateAction(idx, { ...act, deployment_id: id })}
                        options={deployments.map((d) => ({ value: d.id, label: d.name }))}
                      />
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
