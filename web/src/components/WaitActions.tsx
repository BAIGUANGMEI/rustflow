import { useRef, useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useWorkbench } from '../context/WorkbenchContext';
import { useI18n, type TranslationKey } from '../i18n';
import { api, apiRequest, ApiError, getConnectionSignal } from '../lib/api';
import { waitPath, type WaitRecord, type WaitTarget } from '../lib/waits';

type Action = 'approve' | 'reject' | 'cancel' | 'send';

function requestId() {
  // crypto.randomUUID is unavailable for some HTTP intranet deployments.
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (n) => n.toString(16).padStart(2, '0')).join('');
}

function payload(action: Action, text: string): { error: TranslationKey } | { data: object } {
  if (action === 'send') {
    try {
      const value: unknown = JSON.parse(text, (_, item) => {
        if (typeof item === 'number' && (!Number.isFinite(item) || (Number.isInteger(item) && !Number.isSafeInteger(item)))) {
          throw new RangeError();
        }
        return item;
      });
      return { data: { value } };
    } catch (err) {
      return { error: err instanceof RangeError ? 'wait.badNumber' : 'wait.invalid' };
    }
  }
  if (new TextEncoder().encode(text).byteLength > 4096) return { error: 'wait.limit' };
  if (action === 'cancel') {
    return text.trim() ? { data: { reason: text } } : { error: 'wait.required' };
  }
  return { data: { approve: action === 'approve', comment: text || null } };
}

export function WaitActions({ target, record }: { target: WaitTarget; record: WaitRecord }) {
  const { t } = useI18n();
  const { authVersion, setAuthModalOpen, toast } = useWorkbench();
  const client = useQueryClient();
  const { data, isError } = useQuery({
    queryKey: ['whoami', authVersion], queryFn: api.whoami,
  });
  const [action, choose] = useState<Action | null>(null);
  const [text, edit] = useState('');
  const [error, report] = useState<TranslationKey | null>(null);
  const [busy, setBusy] = useState(false);
  const lock = useRef(false);
  const retryId = useRef<string | null>(null);
  const { kind, version } = record.spec;
  const signed = !isError && data && !data.principal.is_anonymous && data.principal.role !== 'viewer';

  function open(next: Action | null) {
    if (lock.current) return;
    choose(next);
    edit('');
    report(null);
    retryId.current = null;
  }

  async function submit() {
    if (lock.current || !action) return;
    const input = payload(action, text);
    if ('error' in input) { report(input.error); return; }
    const suffix = action === 'send' ? 'signal' : action === 'cancel' ? 'cancel' : 'decision';
    const session = getConnectionSignal();
    const request_id = retryId.current ?? requestId();
    const key = ['waits', authVersion, 'detail', target.execution_id, target.key];
    lock.current = true;
    setBusy(true);
    report(null);
    try {
      const updated = await apiRequest<WaitRecord>(waitPath(target) + '/' + suffix, {
        method: 'POST', body: { ...input.data, request_id, version },
        signal: AbortSignal.timeout(15000),
      });
      await client.cancelQueries({ queryKey: key });
      if (session.aborted) return;
      client.setQueryData(key, updated);
      if (updated.outcome) toast(t('wait.completed', { actor: updated.outcome.actor }));
      void client.invalidateQueries({ queryKey: ['waits', authVersion] });
    } catch (err) {
      if (session.aborted) return;
      if (err instanceof ApiError && err.status === 409) {
        toast(t('wait.conflict'), 'warn');
        report('wait.conflict');
        void client.invalidateQueries({ queryKey: ['waits', authVersion] });
      } else if (err instanceof ApiError && err.status >= 400 && err.status < 500) {
        report('wait.failed');
      } else {
        retryId.current = request_id;
        report('wait.unknown');
      }
    } finally {
      lock.current = false;
      setBusy(false);
    }
  }

  if (!action) return (
    <div className="flex flex-wrap gap-2 border-t border-[var(--border)] pt-4">
      {kind === 'signal' && <button className="rf-btn rf-btn-primary" onClick={() => open('send')}>{t('wait.send')}</button>}
      {kind === 'approval' && signed && <>
        <button className="rf-btn rf-btn-primary" onClick={() => open('approve')}>{t('wait.approve')}</button>
        <button className="rf-btn rf-btn-secondary" onClick={() => open('reject')}>{t('wait.reject')}</button>
      </>}
      {signed ? <button className="rf-btn rf-btn-ghost" onClick={() => open('cancel')}>{t('wait.cancel')}</button>
        : (data || isError) && <button className="rf-btn rf-btn-ghost" onClick={() => setAuthModalOpen(true)}>{t('wait.signIn')}</button>}
    </div>
  );

  const field = action === 'cancel' ? 'wait.reason' : action === 'send' ? 'wait.payload' : 'wait.comment';
  const destructive = action === 'cancel' || action === 'reject';
  return (
    <div className="space-y-3 border-t border-[var(--border)] pt-4">
      <p className="text-xs text-[var(--text-secondary)]">{t('wait.final')}</p>
      <code className="block break-all">{target.execution_id} / {target.key}</code>
      <label className="block">{t(field)}
        <textarea className="rf-input mt-2" rows={3} value={text} disabled={busy || Boolean(retryId.current)}
          onChange={(e) => { edit(e.target.value); report(null); }} />
      </label>
      {error && <p role="alert" className="text-[var(--bad)]">{t(error)}</p>}
      <div className="flex flex-wrap gap-2">
        <button className={`rf-btn ${destructive ? 'rf-btn-danger' : 'rf-btn-primary'}`}
          disabled={busy || (action !== 'send' && !signed)} onClick={() => void submit()}>
          {busy ? t('wait.pending') : retryId.current ? t('btn.retry') : t('wait.confirm', { action: t(`wait.${action}`) })}
        </button>
        <button className="rf-btn rf-btn-secondary" disabled={busy} onClick={() => open(null)}>{t('wait.dismiss')}</button>
      </div>
    </div>
  );
}
