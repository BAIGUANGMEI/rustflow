import { useEffect, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { api, EMPTY_AUTH } from '../lib/api';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { AuthConfig } from '../types/api';
import { CodeBlock, CopyButton, Modal } from './ui/Primitives';

export function AuthModal() {
  const { t } = useI18n();
  const { auth, setAuth, authModalOpen, setAuthModalOpen, toast } = useWorkbench();
  const [draft, setDraft] = useState<AuthConfig>(auth);

  useEffect(() => {
    if (authModalOpen) setDraft(auth);
  }, [auth, authModalOpen]);

  const handleSave = () => {
    const trimmedKey = draft.apiKey.trim();
    const trimmedUser = draft.username.trim();
    const hasBearer = draft.mode === 'bearer' && Boolean(trimmedKey);
    const hasBasic = draft.mode === 'basic' && Boolean(trimmedUser || draft.password);
    const mode: AuthConfig['mode'] = hasBearer ? 'bearer' : hasBasic ? 'basic' : 'none';
    setAuth({
      mode,
      apiKey: mode === 'bearer' ? trimmedKey : '',
      username: mode === 'basic' ? trimmedUser : '',
      password: mode === 'basic' ? draft.password : '',
      workspace: draft.workspace.trim(),
    });
    toast(t('label.saved'), 'ok');
    setAuthModalOpen(false);
  };

  const handleClear = () => {
    setAuth({ ...EMPTY_AUTH });
    toast(t('btn.clear'), 'info');
    setAuthModalOpen(false);
  };

  return (
    <Modal
      open={authModalOpen}
      title={t('auth.title')}
      onClose={() => setAuthModalOpen(false)}
      footer={
        <>
          <button type="button" className="rf-btn rf-btn-ghost" onClick={handleClear}>
            {t('btn.clear')}
          </button>
          <button type="button" className="rf-btn rf-btn-primary" onClick={handleSave}>
            {t('btn.saveReconnect')}
          </button>
        </>
      }
    >
      <div className="flex flex-col gap-4">
        <div>
          <label className="mb-1.5 block text-[11.5px] font-medium text-[var(--text-secondary)]">
            {t('auth.mode')}
          </label>
          <div className="grid grid-cols-3 gap-1.5 rounded-xl border border-[var(--border)] bg-[var(--surface-2)] p-1">
            {(['none', 'bearer', 'basic'] as const).map((m) => (
              <button
                key={m}
                type="button"
                onClick={() => setDraft((d) => ({ ...d, mode: m }))}
                className={`rf-btn rf-btn-sm ${
                  draft.mode === m ? 'rf-btn-primary' : 'border-transparent bg-transparent text-[var(--text-secondary)] hover:text-[var(--text)]'
                }`}
              >
                {m === 'none'
                  ? t('auth.modeNone')
                  : m === 'bearer'
                    ? t('auth.modeBearer')
                    : t('auth.modeBasic')}
              </button>
            ))}
          </div>
        </div>

        {draft.mode === 'bearer' && (
          <div className="flex flex-col gap-1.5">
            <label htmlFor="auth-apikey" className="text-[11.5px] font-medium text-[var(--text-secondary)]">
              {t('auth.apiKeyLabel')}
            </label>
            <input
              id="auth-apikey"
              type="password"
              className="rf-input font-mono-code"
              value={draft.apiKey}
              placeholder={t('auth.apiKeyPlaceholder')}
              onChange={(e) => setDraft((d) => ({ ...d, apiKey: e.target.value }))}
            />
            <span className="text-[11px] text-[var(--text-muted)]">{t('auth.apiKeyHint')}</span>
          </div>
        )}

        {draft.mode === 'basic' && (
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="flex flex-col gap-1">
              <label htmlFor="auth-username" className="text-[11.5px] font-medium text-[var(--text-secondary)]">
                {t('auth.username')}
              </label>
              <input
                id="auth-username"
                type="text"
                className="rf-input font-mono-code"
                value={draft.username}
                autoComplete="username"
                onChange={(e) => setDraft((d) => ({ ...d, username: e.target.value }))}
              />
            </div>
            <div className="flex flex-col gap-1">
              <label htmlFor="auth-password" className="text-[11.5px] font-medium text-[var(--text-secondary)]">
                {t('auth.password')}
              </label>
              <input
                id="auth-password"
                type="password"
                className="rf-input font-mono-code"
                value={draft.password}
                autoComplete="current-password"
                onChange={(e) => setDraft((d) => ({ ...d, password: e.target.value }))}
              />
            </div>
            <span className="text-[11px] text-[var(--text-muted)] sm:col-span-2">
              {t('auth.basicHint')}
            </span>
          </div>
        )}

        <div className="flex flex-col gap-1.5">
          <label htmlFor="auth-workspace" className="text-[11.5px] font-medium text-[var(--text-secondary)]">
            {t('label.workspace')} ({t('label.optional')})
          </label>
          <input
            id="auth-workspace"
            type="text"
            className="rf-input font-mono-code"
            value={draft.workspace}
            placeholder={t('auth.workspacePlaceholder')}
            onChange={(e) => setDraft((d) => ({ ...d, workspace: e.target.value }))}
          />
          <span className="text-[11px] text-[var(--text-muted)]">{t('auth.workspaceHint')}</span>
        </div>
      </div>
    </Modal>
  );
}

export function MetricsModal() {
  const { t } = useI18n();
  const { metricsModalOpen, setMetricsModalOpen } = useWorkbench();

  const metricsQ = useQuery({
    queryKey: ['metrics-text'],
    queryFn: api.metricsText,
    enabled: metricsModalOpen,
    staleTime: 0,
  });

  return (
    <Modal
      open={metricsModalOpen}
      title={t('metrics.title')}
      wide
      onClose={() => setMetricsModalOpen(false)}
      footer={
        <>
          {metricsQ.data && <CopyButton text={metricsQ.data} />}
          <button type="button" className="rf-btn rf-btn-ghost" onClick={() => void metricsQ.refetch()}>
            {t('btn.refresh')}
          </button>
          <button type="button" className="rf-btn rf-btn-primary" onClick={() => setMetricsModalOpen(false)}>
            {t('btn.close')}
          </button>
        </>
      }
    >
      {metricsQ.isLoading ? (
        <div className="py-8 text-center text-[var(--text-muted)]">{t('label.loading')}</div>
      ) : metricsQ.error ? (
        <div className="rounded-lg border border-[var(--bad)]/40 bg-[var(--bad-soft)] p-3 text-[var(--bad)]">
          {(metricsQ.error as Error).message}
        </div>
      ) : (
        <CodeBlock value={metricsQ.data ?? ''} maxHeight="520px" showCopy={false} />
      )}
    </Modal>
  );
}

export function WebhookModal() {
  const { t } = useI18n();
  const { webhookModalOpen, setWebhookModalOpen, toast } = useWorkbench();
  const [slug, setSlug] = useState('deploy-trigger');
  const [payload, setPayload] = useState('{\n  "source": "workbench",\n  "env": "staging"\n}');
  const [sending, setSending] = useState(false);

  const send = async () => {
    let parsed: unknown;
    try {
      parsed = JSON.parse(payload || '{}');
    } catch {
      toast(t('label.invalidJson'), 'bad');
      return;
    }
    if (!slug.trim()) {
      toast('Slug is required', 'warn');
      return;
    }
    setSending(true);
    try {
      await api.sendWebhook(slug.trim(), parsed);
      toast(`Webhook sent → /webhooks/${slug.trim()}`, 'ok');
      setWebhookModalOpen(false);
    } catch (err) {
      toast(`Webhook failed: ${(err as Error).message}`, 'bad');
    } finally {
      setSending(false);
    }
  };

  return (
    <Modal
      open={webhookModalOpen}
      title={t('auto.webhookTitle')}
      onClose={() => setWebhookModalOpen(false)}
      footer={
        <>
          <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setWebhookModalOpen(false)}>
            {t('btn.close')}
          </button>
          <button type="button" className="rf-btn rf-btn-primary" disabled={sending} onClick={() => void send()}>
            {t('btn.send')}
          </button>
        </>
      }
    >
      <div className="flex flex-col gap-3">
        <div>
          <label className="mb-1 block text-[11.5px] font-medium text-[var(--text-secondary)]">
            {t('auto.webhookSlug')}
          </label>
          <input
            className="rf-input font-mono-code"
            value={slug}
            onChange={(e) => setSlug(e.target.value)}
          />
          <div className="mt-1 font-mono-code text-[11px] text-[var(--text-muted)]">
            POST /webhooks/{slug || '<slug>'}
          </div>
        </div>
        <div>
          <label className="mb-1 block text-[11.5px] font-medium text-[var(--text-secondary)]">
            {t('auto.webhookPayload')}
          </label>
          <textarea
            rows={6}
            className="rf-input font-mono-code text-[12px]"
            value={payload}
            onChange={(e) => setPayload(e.target.value)}
          />
        </div>
      </div>
    </Modal>
  );
}
