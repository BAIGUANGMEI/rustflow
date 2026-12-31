import { useEffect, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { KeyRound, Plus, RefreshCw, ShieldCheck, Trash2 } from 'lucide-react';
import { ApiError, api } from '../lib/api';
import { formatIsoShort, formatTimestampOrBuiltin } from '../lib/format';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { Role } from '../types/api';
import {
  ConfirmModal,
  CopyButton,
  EmptyState,
  Modal,
  QueryErrorBanner,
  Select,
} from '../components/ui/Primitives';

export function AccessView() {
  const { t } = useI18n();
  const queryClient = useQueryClient();
  const {
    auth,
    setAuth,
    setAuthModalOpen,
    setSuppressAutoAuthModal,
    toast,
    resolvedTimeZone,
    timeZoneOffset,
  } = useWorkbench();

  const [auditActor, setAuditActor] = useState('');
  const [auditMethod, setAuditMethod] = useState('');
  const [wsOpen, setWsOpen] = useState(false);
  const [wsName, setWsName] = useState('');
  const [wsDesc, setWsDesc] = useState('');
  const [keyOpen, setKeyOpen] = useState(false);
  const [keyName, setKeyName] = useState('');
  const [keyRole, setKeyRole] = useState<Role>('operator');
  const [keyWs, setKeyWs] = useState('default');
  const [createdKey, setCreatedKey] = useState<{ apiKey: string; role: string; workspace: string } | null>(null);
  const [confirmDeleteWs, setConfirmDeleteWs] = useState<string | null>(null);
  const [confirmRevokeKey, setConfirmRevokeKey] = useState<{ id: string; name: string } | null>(null);

  const whoamiQ = useQuery({ queryKey: ['whoami'], queryFn: api.whoami });
  const wsQ = useQuery({ queryKey: ['workspaces'], queryFn: api.listWorkspaces });
  const keysQ = useQuery({ queryKey: ['api-keys'], queryFn: api.listApiKeys, retry: false });
  const auditQ = useQuery({
    queryKey: ['audit-logs', { auditActor, auditMethod }],
    queryFn: () =>
      api.listAuditLogs({
        actor: auditActor.trim() || undefined,
        method: auditMethod || undefined,
        limit: 150,
      }),
    retry: false,
  });

  const saveWsMut = useMutation({
    mutationFn: () => api.upsertWorkspace({ name: wsName.trim(), description: wsDesc.trim() || null }),
    onSuccess: () => {
      toast(t('label.saved'), 'ok');
      setWsOpen(false);
      queryClient.invalidateQueries({ queryKey: ['workspaces'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const deleteWsMut = useMutation({
    mutationFn: (name: string) => api.deleteWorkspace(name),
    onSuccess: () => {
      toast(t('label.deleted'), 'ok');
      queryClient.invalidateQueries({ queryKey: ['workspaces'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const createKeyMut = useMutation({
    mutationFn: () =>
      api.createApiKey({ name: keyName.trim(), role: keyRole, workspace: keyWs.trim() || 'default' }),
    onMutate: () => {
      setSuppressAutoAuthModal(true);
    },
    onSuccess: (res) => {
      setKeyOpen(false);
      setCreatedKey({ apiKey: res.api_key, role: res.record.role, workspace: res.record.workspace });
    },
    onError: (err) => {
      setSuppressAutoAuthModal(false);
      toast((err as Error).message, 'bad');
    },
  });

  useEffect(() => {
    setSuppressAutoAuthModal(createKeyMut.isPending || Boolean(createdKey));
    return () => setSuppressAutoAuthModal(false);
  }, [createKeyMut.isPending, createdKey, setSuppressAutoAuthModal]);

  const closeCreatedKeyModal = () => {
    setCreatedKey(null);
    queryClient.invalidateQueries({ queryKey: ['api-keys'] });
  };

  const revokeKeyMut = useMutation({
    mutationFn: (id: string) => api.revokeApiKey(id),
    onSuccess: () => {
      toast('API key revoked', 'ok');
      queryClient.invalidateQueries({ queryKey: ['api-keys'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const p = whoamiQ.data?.principal;
  const workspaces = wsQ.data?.workspaces ?? [];
  const apiKeys = keysQ.data?.api_keys ?? [];
  const auditLogs = auditQ.data?.audit_logs ?? [];

  const roleColor =
    p?.role === 'admin'
      ? 'bg-[var(--ok-soft)] text-[var(--ok)]'
      : p?.role === 'operator'
        ? 'bg-[var(--info-soft)] text-[var(--info)]'
        : 'bg-[var(--neutral-soft)] text-[var(--text-secondary)]';

  return (
    <div className="flex flex-col gap-5">
      {(whoamiQ.error || wsQ.error) && (
        <QueryErrorBanner
          error={whoamiQ.error || wsQ.error}
          onRetry={() => {
            void whoamiQ.refetch();
            void wsQ.refetch();
          }}
        />
      )}
      {/* Identity Banner */}
      <div className="rf-card flex flex-wrap items-center justify-between gap-3 px-5 py-3.5">
        <div className="flex flex-wrap items-center gap-2.5 text-[12.5px]">
          <ShieldCheck className="h-4 w-4 text-[var(--accent)]" />
          <strong className="text-[var(--text)]">{t('access.identity')}:</strong>
          <span className="font-mono-code text-[var(--text)]">{p?.actor ?? '—'}</span>
          {p && (
            <>
              <span className={`rounded-full px-2 py-0.5 font-mono-code text-[11px] font-semibold ${roleColor}`}>
                {p.role}
              </span>
              <span className="rounded-md bg-[var(--surface-3)] px-2 py-0.5 font-mono-code text-[11px] text-[var(--text-secondary)]">
                ws: {p.workspace}
              </span>
              <span className="rounded-md bg-[var(--surface-3)] px-2 py-0.5 font-mono-code text-[11px] text-[var(--text-muted)]">
                {p.is_anonymous ? t('label.openMode') : t('label.authenticated')}
              </span>
            </>
          )}
        </div>
        <button type="button" className="rf-btn rf-btn-ghost rf-btn-sm" onClick={() => setAuthModalOpen(true)}>
          <KeyRound className="h-3.5 w-3.5" />
          <span>{t('btn.switchCreds')}</span>
        </button>
      </div>

      {/* Workspaces & API Keys */}
      <div className="grid grid-cols-1 gap-4 xl:grid-cols-2">
        <div className="rf-card overflow-hidden">
          <div className="flex items-center justify-between border-b border-[var(--border)] px-4 py-3">
            <h2 className="text-[13.5px] font-semibold text-[var(--text)]">
              {t('access.workspaces')} ({workspaces.length})
            </h2>
            <button
              type="button"
              className="rf-btn rf-btn-primary rf-btn-xs"
              onClick={() => {
                setWsName('');
                setWsDesc('');
                setWsOpen(true);
              }}
            >
              <Plus className="h-3 w-3" />
              <span>{t('btn.newWorkspace')}</span>
            </button>
          </div>
          <div className="overflow-x-auto">
            <table className="rf-table">
              <thead>
                <tr>
                  <th>{t('label.name')}</th>
                  <th>{t('label.description')}</th>
                  <th>{t('label.updated')}</th>
                  <th>{t('label.actions')}</th>
                </tr>
              </thead>
              <tbody>
                {workspaces.map((ws) => (
                  <tr key={ws.name}>
                    <td className="font-mono-code font-semibold text-[var(--text)]">{ws.name}</td>
                    <td className="text-[var(--text-secondary)]">{ws.description || '—'}</td>
                    <td className="font-mono-code text-[11px] text-[var(--text-muted)]">
                      {formatTimestampOrBuiltin(ws.updated_at, t('label.builtin'), resolvedTimeZone)}
                    </td>
                    <td>
                      <div className="flex items-center gap-1">
                        <button
                          type="button"
                          className="rf-btn rf-btn-ghost rf-btn-xs"
                          onClick={() => {
                            setAuth({ ...auth, workspace: ws.name });
                            toast(`Workspace → ${ws.name}`, 'ok');
                          }}
                        >
                          {t('access.useWorkspace')}
                        </button>
                        {ws.name !== 'default' && (
                          <button
                            type="button"
                            className="rf-btn rf-btn-danger rf-btn-xs rf-btn-icon"
                            title={t('btn.delete')}
                            aria-label={t('btn.delete')}
                            onClick={() => setConfirmDeleteWs(ws.name)}
                          >
                            <Trash2 className="h-3 w-3" />
                          </button>
                        )}
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="rf-card overflow-hidden">
          <div className="flex items-center justify-between border-b border-[var(--border)] px-4 py-3">
            <h2 className="text-[13.5px] font-semibold text-[var(--text)]">
              {t('access.apiKeys')} ({apiKeys.length})
            </h2>
            <button
              type="button"
              className="rf-btn rf-btn-primary rf-btn-xs"
              onClick={() => {
                setKeyName('');
                const openMode = Boolean(p?.is_anonymous);
                setKeyRole(openMode ? 'admin' : 'operator');
                setKeyWs(openMode ? '*' : 'default');
                setKeyOpen(true);
              }}
            >
              <Plus className="h-3 w-3" />
              <span>{t('btn.newKey')}</span>
            </button>
          </div>
          <div className="overflow-x-auto">
            {keysQ.error ? (
              keysQ.error instanceof ApiError && keysQ.error.status === 403 ? (
                <EmptyState message={t('access.adminRequired')} />
              ) : (
                <div className="p-3">
                  <QueryErrorBanner error={keysQ.error} onRetry={() => void keysQ.refetch()} />
                </div>
              )
            ) : apiKeys.length === 0 ? (
              <EmptyState message={t('access.noKeys')} />
            ) : (
              <table className="rf-table">
                <thead>
                  <tr>
                    <th>{t('label.name')}</th>
                    <th>{t('col.prefix')}</th>
                    <th>{t('label.role')}</th>
                    <th>{t('label.workspace')}</th>
                    <th>{t('label.status')}</th>
                    <th>{t('label.actions')}</th>
                  </tr>
                </thead>
                <tbody>
                  {apiKeys.map((k) => (
                    <tr key={k.id}>
                      <td className="font-medium text-[var(--text)]">{k.name}</td>
                      <td className="font-mono-code text-[11px] text-[var(--text-secondary)]">{k.key_prefix}…</td>
                      <td>
                        <span className="rounded-md bg-[var(--surface-3)] px-1.5 py-0.5 font-mono-code text-[10.5px]">
                          {k.role}
                        </span>
                      </td>
                      <td className="font-mono-code text-[11px]">{k.workspace}</td>
                      <td>
                        {k.revoked ? (
                          <span className="rounded-full bg-[var(--bad-soft)] px-2 py-0.5 text-[10.5px] font-semibold text-[var(--bad)]">
                            {t('label.revoked')}
                          </span>
                        ) : (
                          <span className="rounded-full bg-[var(--ok-soft)] px-2 py-0.5 text-[10.5px] font-semibold text-[var(--ok)]">
                            {t('label.active')}
                          </span>
                        )}
                      </td>
                      <td>
                        {k.revoked ? (
                          '—'
                        ) : (
                          <button
                            type="button"
                            className="rf-btn rf-btn-danger rf-btn-xs"
                            onClick={() => setConfirmRevokeKey({ id: k.id, name: k.name })}
                          >
                            {t('btn.revoke')}
                          </button>
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        </div>
      </div>

      {/* Audit Logs */}
      <div className="rf-card overflow-hidden">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[var(--border)] px-4 py-3">
          <h2 className="text-[13.5px] font-semibold text-[var(--text)]">
            {t('access.auditLogs')} ({auditLogs.length})
          </h2>
          <div className="flex items-center gap-2">
            <input
              className="rf-input h-[28px] min-h-[28px] w-40 py-0 font-mono-code text-[11.5px]"
              value={auditActor}
              onChange={(e) => setAuditActor(e.target.value)}
              placeholder={t('col.actor')}
            />
            <Select
              ariaLabel="Audit HTTP method"
              size="sm"
              className="min-w-[122px]"
              value={auditMethod}
              onValueChange={setAuditMethod}
              options={[
                { value: '', label: 'All methods' },
                { value: 'POST', label: 'POST' },
                { value: 'DELETE', label: 'DELETE' },
                { value: 'GET', label: 'GET' },
              ]}
            />
            <button
              type="button"
              className="rf-btn rf-btn-ghost rf-btn-sm rf-btn-icon"
              title={t('btn.refresh')}
              aria-label={t('btn.refresh')}
              onClick={() => void auditQ.refetch()}
            >
              <RefreshCw className="h-3 w-3" />
            </button>
          </div>
        </div>

        <div className="overflow-x-auto">
          {auditQ.error ? (
            auditQ.error instanceof ApiError && auditQ.error.status === 403 ? (
              <EmptyState message={t('access.adminRequired')} />
            ) : (
              <div className="p-3">
                <QueryErrorBanner error={auditQ.error} onRetry={() => void auditQ.refetch()} />
              </div>
            )
          ) : auditLogs.length === 0 ? (
            <EmptyState message={t('access.noAudit')} />
          ) : (
            <table className="rf-table">
              <thead>
                <tr>
                  <th>{t('label.time')}</th>
                  <th>{t('col.actor')}</th>
                  <th>{t('label.role')}</th>
                  <th>{t('label.workspace')}</th>
                  <th>{t('col.request')}</th>
                  <th>{t('label.status')}</th>
                </tr>
              </thead>
              <tbody>
                {auditLogs.map((a) => (
                  <tr key={a.id}>
                    <td
                      className="whitespace-nowrap font-mono-code text-[11px] text-[var(--text-muted)]"
                      title={`${formatIsoShort(a.occurred_at, resolvedTimeZone)} ${timeZoneOffset}`}
                    >
                      {formatIsoShort(a.occurred_at, resolvedTimeZone)}
                    </td>
                    <td className="font-mono-code text-[11.5px]">{a.actor}</td>
                    <td>
                      <span className="rounded bg-[var(--surface-3)] px-1.5 py-0.5 font-mono-code text-[10.5px]">
                        {a.role}
                      </span>
                    </td>
                    <td className="font-mono-code text-[11px]">{a.workspace}</td>
                    <td className="max-w-[340px] truncate font-mono-code text-[11.5px]" title={a.detail || ''}>
                      <strong>{a.method}</strong> {a.path}
                    </td>
                    <td>
                      <span
                        className={`rounded-md px-1.5 py-0.5 font-mono-code text-[11px] font-semibold tnum ${
                          a.status_code >= 400
                            ? 'bg-[var(--bad-soft)] text-[var(--bad)]'
                            : 'bg-[var(--ok-soft)] text-[var(--ok)]'
                        }`}
                      >
                        {a.status_code}
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      </div>

      {/* Workspace Modal */}
      <Modal
        open={wsOpen}
        title={t('access.modalWs')}
        onClose={() => setWsOpen(false)}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setWsOpen(false)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-primary"
              disabled={saveWsMut.isPending || !wsName.trim()}
              onClick={() => saveWsMut.mutate()}
            >
              {t('btn.save')}
            </button>
          </>
        }
      >
        <div className="flex flex-col gap-3">
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('label.name')}</label>
            <input className="rf-input font-mono-code" value={wsName} onChange={(e) => setWsName(e.target.value)} />
          </div>
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('label.description')}</label>
            <input className="rf-input" value={wsDesc} onChange={(e) => setWsDesc(e.target.value)} />
          </div>
        </div>
      </Modal>

      {/* Create Key Modal */}
      <Modal
        open={keyOpen}
        title={t('access.modalKey')}
        onClose={() => setKeyOpen(false)}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setKeyOpen(false)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-primary"
              disabled={createKeyMut.isPending || !keyName.trim()}
              onClick={() => createKeyMut.mutate()}
            >
              {t('btn.create')}
            </button>
          </>
        }
      >
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <div className="sm:col-span-2">
            {p?.is_anonymous && (
              <div className="mb-2 rounded-lg border border-[var(--warn)]/40 bg-[var(--warn-soft)] px-3 py-2 text-[11.5px] text-[var(--warn)]">
                {t('access.openModeAdminHint')}
              </div>
            )}
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('label.name')}</label>
            <input aria-label={t('label.name')} className="rf-input" value={keyName} onChange={(e) => setKeyName(e.target.value)} />
          </div>
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('label.role')}</label>
            <Select
              ariaLabel={t('label.role')}
              className="w-full"
              value={keyRole}
              onValueChange={(val) => setKeyRole(val as Role)}
              options={[
                { value: 'viewer', label: 'viewer' },
                { value: 'operator', label: 'operator' },
                { value: 'admin', label: 'admin' },
              ]}
            />
          </div>
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('label.workspace')}</label>
            <input className="rf-input font-mono-code" value={keyWs} onChange={(e) => setKeyWs(e.target.value)} />
          </div>
        </div>
      </Modal>

      {/* Created Key Once Modal */}
      <Modal
        open={Boolean(createdKey)}
        title={t('access.keyOnceTitle')}
        onClose={closeCreatedKeyModal}
        footer={
          <>
            {createdKey && <CopyButton text={createdKey.apiKey} />}
            {createdKey && (
              <button
                type="button"
                className="rf-btn rf-btn-ghost"
                onClick={() => {
                  const nextWs = createdKey.workspace === '*' ? auth.workspace || 'default' : createdKey.workspace;
                  setAuth({
                    mode: 'bearer',
                    apiKey: createdKey.apiKey,
                    username: '',
                    password: '',
                    workspace: nextWs,
                  });
                  setCreatedKey(null);
                  toast(t('label.saved'), 'ok');
                }}
              >
                {t('access.useKeyNow')}
              </button>
            )}
            <button type="button" className="rf-btn rf-btn-primary" onClick={closeCreatedKeyModal}>
              {t('btn.done')}
            </button>
          </>
        }
      >
        <div className="flex flex-col gap-3">
          <p className="m-0 text-[12px] text-[var(--text-secondary)]">{t('access.keyOnceHint')}</p>
          <div className="break-all rounded-xl border border-[var(--accent)]/40 bg-[var(--console-bg)] p-3 font-mono-code text-[12.5px] text-orange-300">
            {createdKey?.apiKey}
          </div>
          <div className="text-[12px] text-[var(--text-muted)]">
            {t('label.role')}: <strong>{createdKey?.role}</strong> · {t('label.workspace')}:{' '}
            <strong className="font-mono-code">{createdKey?.workspace}</strong>
          </div>
        </div>
      </Modal>

      <ConfirmModal
        open={Boolean(confirmDeleteWs)}
        title={t('confirm.deleteTitle')}
        message={t('confirm.deleteMessage', { name: confirmDeleteWs ?? '' })}
        pending={deleteWsMut.isPending}
        onCancel={() => setConfirmDeleteWs(null)}
        onConfirm={() => {
          if (confirmDeleteWs) {
            deleteWsMut.mutate(confirmDeleteWs);
            setConfirmDeleteWs(null);
          }
        }}
      />

      <ConfirmModal
        open={Boolean(confirmRevokeKey)}
        title={t('confirm.revokeTitle')}
        message={t('confirm.revokeMessage', { name: confirmRevokeKey?.name ?? '' })}
        confirmLabel={t('btn.revoke')}
        pending={revokeKeyMut.isPending}
        onCancel={() => setConfirmRevokeKey(null)}
        onConfirm={() => {
          if (confirmRevokeKey) {
            revokeKeyMut.mutate(confirmRevokeKey.id);
            setConfirmRevokeKey(null);
          }
        }}
      />
    </div>
  );
}
