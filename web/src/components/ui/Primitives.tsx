import React, { useEffect } from 'react';
import * as Switch from '@radix-ui/react-switch';
import { Check, Copy, X } from 'lucide-react';
import {
  classifyRunPhase,
  formatDateShort,
  formatIsoWithOffset,
  formatRelTime,
  getRunPrimaryTime,
  shortId,
  stateMeta,
  type RunPhase,
} from '../../lib/format';
import type { FlowRun } from '../../types/api';
import { useDialogFocus } from '../../lib/useDialogFocus';
import { useI18n } from '../../i18n';
import { type ToastItem, useWorkbench } from '../../context/WorkbenchContext';

export { Select, type SelectOption, type SelectProps } from './Select';

export function hasOpenRadixPopup(): boolean {
  return Boolean(
    document.querySelector('[data-radix-popper-content-wrapper], [role="listbox"][data-state="open"]')
  );
}

export function StateBadge({ state }: { state: string | null | undefined }) {
  const { lang } = useI18n();
  const m = stateMeta(state, lang);
  return (
    <span
      className="inline-flex items-center gap-1.5 rounded-full px-2 py-0.5 text-xs font-semibold tracking-tight whitespace-nowrap"
      style={{ background: m.softBg, color: m.textColor }}
    >
      <span
        className={`h-1.5 w-1.5 rounded-full ${m.pulse ? 'rf-pulse' : ''}`}
        style={{ background: m.color }}
      />
      {m.label}
    </span>
  );
}

const PHASE_META: Record<
  RunPhase,
  {
    color: string;
    softBg: string;
    textColor: string;
    pulse?: boolean;
    labelKey: 'phase.active' | 'phase.upcoming' | 'phase.past';
  }
> = {
  active: {
    color: 'var(--accent)',
    softBg: 'var(--accent-soft)',
    textColor: 'var(--accent)',
    pulse: true,
    labelKey: 'phase.active',
  },
  upcoming: {
    color: 'var(--info)',
    softBg: 'var(--info-soft)',
    textColor: 'var(--info)',
    labelKey: 'phase.upcoming',
  },
  past: {
    color: 'var(--text-muted)',
    softBg: 'var(--neutral-soft)',
    textColor: 'var(--text-secondary)',
    labelKey: 'phase.past',
  },
};

export function RunPhaseTag({ phase, includesPaused }: { phase: RunPhase; includesPaused?: boolean }) {
  const { t } = useI18n();
  const meta = PHASE_META[phase];
  return (
    <span
      data-run-phase={phase}
      className="inline-flex items-center gap-1.5 rounded-full px-2 py-0.5 text-xs font-semibold tracking-tight whitespace-nowrap"
      style={{ background: meta.softBg, color: meta.textColor }}
    >
      <span
        className={`h-1.5 w-1.5 rounded-full ${meta.pulse ? 'rf-pulse' : ''}`}
        style={{ background: meta.color }}
      />
      {t(includesPaused && phase === 'upcoming' ? 'phase.queuedOrPaused' : meta.labelKey)}
    </span>
  );
}

export function RunTimingCell({
  run,
  nowMs,
}: {
  run: Pick<FlowRun, 'state_type' | 'scheduled_start_time' | 'start_time' | 'end_time' | 'created_at'>;
  nowMs?: number;
}) {
  const { t, lang } = useI18n();
  const { resolvedTimeZone } = useWorkbench();
  const phase = classifyRunPhase(run.state_type);
  const primary = getRunPrimaryTime(run);

  if (!primary.iso) return <span className="text-[var(--text-muted)]">—</span>;

  const currentNow = nowMs ?? Date.now();
  const primaryMs = Date.parse(primary.iso);
  const isOverdue =
    run.state_type === 'scheduled' && !Number.isNaN(primaryMs) && primaryMs < currentNow - 1000;

  const labelKey =
    primary.kind === 'scheduled'
      ? 'time.scheduled'
      : primary.kind === 'started'
        ? 'time.started'
        : primary.kind === 'ended'
          ? 'time.ended'
          : 'time.created';
  const label = t(labelKey);

  const badgeStyle = isOverdue
    ? { background: 'var(--warn-soft)', color: 'var(--warn)' }
    : phase === 'active'
      ? { background: 'var(--accent-soft)', color: 'var(--accent)' }
      : phase === 'upcoming'
        ? { background: 'var(--info-soft)', color: 'var(--info)' }
        : { background: 'var(--neutral-soft)', color: 'var(--text-muted)' };

  const relColor = isOverdue
    ? 'text-[var(--warn)]'
    : phase === 'active'
      ? 'text-[var(--accent)]'
      : phase === 'upcoming'
        ? 'text-[var(--info)]'
        : 'text-[var(--text-secondary)]';

  const fullTitle = `${label}: ${formatIsoWithOffset(primary.iso, resolvedTimeZone)}`;

  return (
    <div className="min-w-[132px]" title={fullTitle}>
      <div className="flex items-center gap-1.5">
        <span
          className="rounded px-1.5 py-0.5 text-xs font-semibold uppercase tracking-wide whitespace-nowrap"
          style={badgeStyle}
        >
          {isOverdue ? t('time.overdue') : label}
        </span>
        <span className={`font-mono-code text-caption font-medium tnum whitespace-nowrap ${relColor}`}>
          {formatRelTime(primary.iso, lang, currentNow)}
        </span>
      </div>
      <div className="mt-0.5 font-mono-code text-xs tnum text-[var(--text-muted)] whitespace-nowrap">
        {formatDateShort(primary.iso, resolvedTimeZone)}
      </div>
    </div>
  );
}

export function IdChip({ id, label }: { id: string | null | undefined; label?: string }) {
  const { toast } = useWorkbench();
  const { t } = useI18n();
  const [copied, setCopied] = React.useState(false);

  if (!id) return <span className="text-[var(--text-muted)]">—</span>;

  const handleCopy = async (e: React.MouseEvent) => {
    e.stopPropagation();
    try {
      await navigator.clipboard.writeText(id);
    } catch {
      const ta = document.createElement('textarea');
      ta.value = id;
      document.body.appendChild(ta);
      ta.select();
      document.execCommand('copy');
      ta.remove();
    }
    setCopied(true);
    toast(t('btn.copied'), 'ok');
    window.setTimeout(() => setCopied(false), 1200);
  };

  return (
    <button
      type="button"
      onClick={handleCopy}
      title={id}
      className="inline-flex min-h-7 items-center gap-1.5 rounded-md border border-[var(--border)] bg-[var(--surface-2)] px-2 py-0.5 font-mono-code text-xs text-[var(--text-secondary)] hover:border-[var(--border-strong)] hover:text-[var(--text)] cursor-pointer transition-colors max-sm:min-h-9"
    >
      <span>{label ?? shortId(id)}</span>
      {copied ? <Check className="h-3 w-3 text-[var(--ok)]" /> : <Copy className="h-3 w-3 opacity-70" />}
    </button>
  );
}

export function CopyButton({ text, label }: { text: string; label?: string }) {
  const { toast } = useWorkbench();
  const { t } = useI18n();
  const [copied, setCopied] = React.useState(false);

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(text);
    } catch {
      const ta = document.createElement('textarea');
      ta.value = text;
      document.body.appendChild(ta);
      ta.select();
      document.execCommand('copy');
      ta.remove();
    }
    setCopied(true);
    toast(t('btn.copied'), 'ok');
    window.setTimeout(() => setCopied(false), 1200);
  };

  return (
    <button type="button" className="rf-btn rf-btn-ghost rf-btn-xs" onClick={handleCopy}>
      {copied ? <Check className="h-3 w-3 text-[var(--ok)]" /> : <Copy className="h-3 w-3" />}
      <span>{label ?? (copied ? t('btn.copied') : t('btn.copy'))}</span>
    </button>
  );
}

export function CodeBlock({
  value,
  maxHeight = '280px',
  showCopy = true,
}: {
  value: unknown;
  maxHeight?: string;
  showCopy?: boolean;
}) {
  const text = typeof value === 'string' ? value : JSON.stringify(value ?? {}, null, 2);
  return (
    <div className="relative rounded-lg border border-[var(--console-border)] bg-[var(--console-bg)]">
      {showCopy && (
        <div className="absolute right-2 top-2 z-10">
          <CopyButton text={text} />
        </div>
      )}
      <pre
        className="m-0 overflow-auto p-3 pr-16 font-mono-code text-caption leading-relaxed text-slate-200"
        style={{ maxHeight }}
      >
        {text}
      </pre>
    </div>
  );
}

export function Modal({
  open,
  title,
  onClose,
  wide = false,
  xl = false,
  footer,
  children,
}: {
  open: boolean;
  title: string;
  onClose: () => void;
  wide?: boolean;
  xl?: boolean;
  footer?: React.ReactNode;
  children: React.ReactNode;
}) {
  const { t } = useI18n();
  const panel = useDialogFocus<HTMLDivElement>(open);
  useEffect(() => {
    if (!open) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape' && !e.defaultPrevented) {
        if (hasOpenRadixPopup() || Array.from(document.querySelectorAll('[role="dialog"]')).at(-1) !== panel.current) return;
        e.preventDefault();
        e.stopPropagation();
        e.stopImmediatePropagation();
        onClose();
      }
    };
    window.addEventListener('keydown', onKey, true);
    return () => window.removeEventListener('keydown', onKey, true);
  }, [open, onClose]);

  if (!open) return null;

  const widthClass = xl ? 'max-w-5xl' : wide ? 'max-w-3xl' : 'max-w-lg';

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center p-4"
      ref={panel}
      tabIndex={-1}
      role="dialog"
      aria-modal="true"
      aria-label={title}
    >
      <div
        className="absolute inset-0 backdrop-blur-[2px]"
        style={{ background: 'var(--backdrop)' }}
        onClick={onClose}
      />
      <div
        className={`relative z-10 flex max-h-[90vh] w-full flex-col rounded-2xl border border-[var(--border-strong)] bg-[var(--surface)] shadow-[var(--shadow-lg)] ${widthClass}`}
      >
        <div className="flex items-center justify-between border-b border-[var(--border)] px-5 py-3.5">
          <h2 className="text-base font-semibold text-[var(--text)]">{title}</h2>
          <button
            type="button"
            onClick={onClose}
            aria-label={t('btn.close')}
            className="rf-btn rf-btn-icon rf-btn-sm text-[var(--text-muted)] hover:bg-[var(--surface-hover)] hover:text-[var(--text)]"
          >
            <X className="h-4 w-4" />
          </button>
        </div>
        <div className="flex-1 overflow-y-auto px-5 py-4">{children}</div>
        {footer && (
          <div className="flex flex-wrap items-center justify-end gap-3 border-t border-[var(--border)] px-5 py-4">
            {footer}
          </div>
        )}
      </div>
    </div>
  );
}

export function EmptyState({
  icon,
  message,
  action,
}: {
  icon?: React.ReactNode;
  message: string;
  action?: React.ReactNode;
}) {
  return (
    <div className="flex flex-col items-center justify-center gap-2.5 px-6 py-10 text-center">
      {icon && (
        <div className="flex h-10 w-10 items-center justify-center rounded-xl border border-[var(--border)] bg-[var(--surface-2)] text-[var(--text-muted)]">
          {icon}
        </div>
      )}
      <p className="max-w-md text-sm text-[var(--text-muted)]">{message}</p>
      {action}
    </div>
  );
}

const SWITCH_TONE_CLASSES: Record<'accent' | 'ok' | 'warn', string> = {
  accent: 'data-[state=checked]:border-[var(--accent)] data-[state=checked]:bg-[var(--accent)]',
  ok: 'data-[state=checked]:border-[var(--ok)] data-[state=checked]:bg-[var(--ok)]',
  warn: 'data-[state=checked]:border-[var(--warn)] data-[state=checked]:bg-[var(--warn)]',
};

export function SwitchToggle({
  checked,
  onChange,
  label,
  disabled = false,
  loading = false,
  size = 'md',
  tone = 'accent',
}: {
  checked: boolean;
  onChange: (next: boolean) => void;
  label?: string;
  disabled?: boolean;
  loading?: boolean;
  size?: 'sm' | 'md';
  tone?: 'accent' | 'ok' | 'warn';
}) {
  const isDisabled = disabled || loading;
  const trackSize = size === 'sm' ? 'h-[16px] w-[28px] p-[2px]' : 'h-[20px] w-[36px] p-[2px]';
  const thumbSize =
    size === 'sm'
      ? 'h-[10px] w-[10px] data-[state=checked]:translate-x-[12px]'
      : 'h-[14px] w-[14px] data-[state=checked]:translate-x-[16px]';

  return (
    <Switch.Root
      checked={checked}
      onCheckedChange={onChange}
      aria-label={label}
      aria-busy={loading || undefined}
      disabled={isDisabled}
      onClick={(e) => e.stopPropagation()}
      className={`relative inline-flex shrink-0 cursor-pointer items-center rounded-full border border-[var(--border-strong)] bg-[var(--surface-3)] transition-colors hover:border-[var(--text-muted)] focus-visible:outline-none focus-visible:shadow-[0_0_0_2px_var(--surface),0_0_0_4px_var(--accent-ring)] disabled:cursor-not-allowed disabled:opacity-45 ${trackSize} ${SWITCH_TONE_CLASSES[tone]} ${loading ? 'rf-pulse' : ''}`}
    >
      <Switch.Thumb
        className={`pointer-events-none block translate-x-0 rounded-full bg-white shadow-sm transition-transform duration-150 ${thumbSize}`}
      />
    </Switch.Root>
  );
}

export function SegmentedControl<T extends string>({
  options,
  value,
  onChange,
  size = 'xs',
  fullWidth = false,
  ariaLabel,
  className = '',
}: {
  options: Array<{ value: T; label: React.ReactNode; title?: string; disabled?: boolean }>;
  value: T;
  onChange: (next: T) => void;
  size?: 'xs' | 'sm';
  fullWidth?: boolean;
  ariaLabel?: string;
  className?: string;
}) {
  const itemSize = size === 'sm' ? 'rf-control-sm px-3' : 'rf-control-xs px-2.5';

  return (
    <div
      role="group"
      aria-label={ariaLabel}
      className={`rf-segmented ${fullWidth ? 'flex w-full' : ''} ${className}`}
    >
      {options.map((opt) => {
        const active = value === opt.value;
        return (
          <button
            key={opt.value}
            type="button"
            title={opt.title}
            disabled={opt.disabled}
            aria-pressed={active}
            onClick={() => onChange(opt.value)}
            className={`rf-segmented-btn ${itemSize} ${fullWidth ? 'flex-1' : ''} ${active ? 'rf-segmented-btn-active' : ''}`}
          >
            {opt.label}
          </button>
        );
      })}
    </div>
  );
}

import { ApiError } from '../../lib/api';

export function QueryErrorBanner({
  error,
  onRetry,
  className = '',
}: {
  error: unknown;
  onRetry?: () => void;
  className?: string;
}) {
  const { t } = useI18n();
  const { setAuthModalOpen } = useWorkbench();
  if (!error) return null;
  const status = error instanceof ApiError ? error.status : null;
  const message = error instanceof Error ? error.message : String(error);
  const needsAuth = status === 401 || status === 403;

  return (
    <div
      role="alert"
      className={`flex flex-wrap items-center justify-between gap-2 rounded-xl border border-[var(--bad)]/40 bg-[var(--bad-soft)] px-3.5 py-2.5 text-caption text-[var(--bad)] ${className}`}
    >
      <div className="min-w-0 flex-1">
        {status != null && (
          <span className="mr-1.5 rounded bg-[var(--bad)]/15 px-1.5 py-0.5 font-mono-code text-xs font-semibold">
            HTTP {status}
          </span>
        )}
        <span className="text-[var(--text)]">{message}</span>
      </div>
      <div className="flex shrink-0 items-center gap-1.5">
        {needsAuth && (
          <button
            type="button"
            className="rf-btn rf-btn-ghost rf-btn-xs"
            onClick={() => setAuthModalOpen(true)}
          >
            {t('btn.configureAuth')}
          </button>
        )}
        {onRetry && (
          <button
            type="button"
            className="rf-btn rf-btn-ghost rf-btn-xs"
            onClick={onRetry}
          >
            {t('btn.retry')}
          </button>
        )}
      </div>
    </div>
  );
}

export function ConfirmModal({
  open,
  title,
  message,
  confirmLabel,
  danger = true,
  pending = false,
  onConfirm,
  onCancel,
}: {
  open: boolean;
  title: string;
  message: string;
  confirmLabel?: string;
  danger?: boolean;
  pending?: boolean;
  onConfirm: () => void;
  onCancel: () => void;
}) {
  const { t } = useI18n();
  return (
    <Modal
      open={open}
      title={title}
      onClose={onCancel}
      footer={
        <>
          <button type="button" className="rf-btn rf-btn-ghost" onClick={onCancel} disabled={pending}>
            {t('btn.cancel')}
          </button>
          <button
            type="button"
            className={`rf-btn ${danger ? 'rf-btn-danger' : 'rf-btn-primary'}`}
            onClick={onConfirm}
            disabled={pending}
          >
            {confirmLabel ?? t('btn.confirm')}
          </button>
        </>
      }
    >
      <p className="m-0 text-sm leading-relaxed text-[var(--text-secondary)]">{message}</p>
    </Modal>
  );
}

const toastColors = {
  ok: 'border-[var(--ok)]/40 text-[var(--ok)]',
  bad: 'border-[var(--bad)]/40 text-[var(--bad)]',
  warn: 'border-[var(--warn)]/40 text-[var(--warn)]',
  info: 'border-[var(--info)]/40 text-[var(--info)]',
};

function ToastNotice({ item, dismiss }: { item: ToastItem; dismiss: (id: number) => void }) {
  useEffect(() => {
    const timer = window.setTimeout(() => dismiss(item.id), 3400);
    return () => window.clearTimeout(timer);
  }, [item.id, dismiss]);

  return (
    <button
      type="button"
      onClick={() => dismiss(item.id)}
      className={`pointer-events-auto flex max-w-sm cursor-pointer items-center gap-2 rounded-xl border bg-[var(--surface)] px-3.5 py-2.5 text-left text-sm font-medium shadow-[var(--shadow-lg)] ${toastColors[item.kind]}`}
    >
      <span className="h-2 w-2 shrink-0 rounded-full bg-current" />
      <span className="text-[var(--text)]">{item.message}</span>
    </button>
  );
}

export function ToastStack() {
  const { toasts, dismissToast } = useWorkbench();
  if (!toasts.length) return null;

  return (
    <div
      role="status"
      aria-live="polite"
      aria-atomic="false"
      className="pointer-events-none fixed bottom-4 right-4 z-[80] flex flex-col gap-2"
    >
      {toasts.map((item) => (
        <ToastNotice key={item.id} item={item} dismiss={dismissToast} />
      ))}
    </div>
  );
}
