import { useState } from 'react';
import { keepPreviousData, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Plus, Sparkles } from 'lucide-react';
import { api } from '../lib/api';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { ArtifactKind } from '../types/api';
import { ArtifactCard } from '../components/artifacts/ArtifactCard';
import { ConfirmModal, EmptyState, Modal, QueryErrorBanner, Select } from '../components/ui/Primitives';

const KINDS: Array<ArtifactKind | ''> = ['', 'markdown', 'table', 'link', 'progress', 'json'];

export function ArtifactsView() {
  const { t } = useI18n();
  const queryClient = useQueryClient();
  const { openRunDrawer, toast } = useWorkbench();

  const [kind, setKind] = useState<ArtifactKind | ''>('');
  const [keyFilter, setKeyFilter] = useState('');
  const [runIdFilter, setRunIdFilter] = useState('');
  const [createOpen, setCreateOpen] = useState(false);

  const [newKind, setNewKind] = useState<ArtifactKind>('markdown');
  const [newKey, setNewKey] = useState('');
  const [newRunId, setNewRunId] = useState('');
  const [newDesc, setNewDesc] = useState('');
  const [newData, setNewData] = useState('# Summary\n\nEverything passed.');
  const [confirmDeleteId, setConfirmDeleteId] = useState<string | null>(null);

  const artifactsQ = useQuery({
    queryKey: ['artifacts', { kind, keyFilter, runIdFilter }],
    queryFn: () =>
      api.listArtifacts({
        kind: kind || undefined,
        key: keyFilter.trim() || undefined,
        flow_run_id: runIdFilter.trim() || undefined,
        limit: 100,
      }),
    placeholderData: keepPreviousData,
  });

  const deleteMut = useMutation({
    mutationFn: (id: string) => api.deleteArtifact(id),
    onSuccess: () => {
      toast(t('label.deleted'), 'ok');
      queryClient.invalidateQueries({ queryKey: ['artifacts'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const createMut = useMutation({
    mutationFn: async () => {
      const data = newKind === 'markdown' ? { markdown: newData } : JSON.parse(newData);
      return api.createArtifact({
        key: newKey.trim() || null,
        kind: newKind,
        flow_run_id: newRunId.trim() || null,
        description: newDesc.trim() || null,
        data,
      });
    },
    onSuccess: () => {
      toast(t('label.saved'), 'ok');
      setCreateOpen(false);
      queryClient.invalidateQueries({ queryKey: ['artifacts'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const artifacts = artifactsQ.data?.artifacts ?? [];

  return (
    <div className="flex flex-col gap-4">
      {artifactsQ.error && (
        <QueryErrorBanner error={artifactsQ.error} onRetry={() => void artifactsQ.refetch()} />
      )}
      <div className="rf-card flex flex-wrap items-center justify-between gap-3 p-4">
        <div className="flex flex-wrap items-center gap-1.5">
          {KINDS.map((k) => (
            <button
              key={k || 'all'}
              type="button"
              aria-pressed={kind === k}
              onClick={() => setKind(k)}
              className={`rf-btn rf-btn-xs ${kind === k ? 'rf-btn-toggle-active' : 'rf-btn-toggle'}`}
            >
              {k || t('label.allKinds')}
            </button>
          ))}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <input
            className="rf-input h-[28px] min-h-[28px] w-40 py-0 text-[12px]"
            value={keyFilter}
            onChange={(e) => setKeyFilter(e.target.value)}
            placeholder={t('artifacts.keyFilter')}
          />
          <input
            className="rf-input h-[28px] min-h-[28px] w-48 py-0 font-mono-code text-[11.5px]"
            value={runIdFilter}
            onChange={(e) => setRunIdFilter(e.target.value)}
            placeholder={t('artifacts.runIdFilter')}
          />
          <button
            type="button"
            className="rf-btn rf-btn-primary rf-btn-sm"
            onClick={() => setCreateOpen(true)}
          >
            <Plus className="h-3.5 w-3.5" />
            <span>{t('btn.newArtifact')}</span>
          </button>
        </div>
      </div>

      {artifacts.length === 0 ? (
        <div className="rf-card">
          <EmptyState
            icon={<Sparkles className="h-5 w-5" />}
            message={t('artifacts.empty')}
            action={
              <button
                type="button"
                className="rf-btn rf-btn-primary rf-btn-sm"
                onClick={() => setCreateOpen(true)}
              >
                <Plus className="h-3.5 w-3.5" />
                <span>{t('btn.newArtifact')}</span>
              </button>
            }
          />
        </div>
      ) : (
        <div className="grid grid-cols-1 gap-4 xl:grid-cols-2">
          {artifacts.map((art) => (
            <ArtifactCard
              key={art.id}
              artifact={art}
              onOpenRun={openRunDrawer}
              onDelete={(id) => setConfirmDeleteId(id)}
            />
          ))}
        </div>
      )}

      <Modal
        open={createOpen}
        title={t('artifacts.modalTitle')}
        onClose={() => setCreateOpen(false)}
        footer={
          <>
            <button type="button" className="rf-btn rf-btn-ghost" onClick={() => setCreateOpen(false)}>
              {t('btn.close')}
            </button>
            <button
              type="button"
              className="rf-btn rf-btn-primary"
              disabled={createMut.isPending}
              onClick={() => createMut.mutate()}
            >
              {t('btn.create')}
            </button>
          </>
        }
      >
        <div className="flex flex-col gap-3">
          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">Kind</label>
              <Select
                ariaLabel="Artifact kind"
                className="w-full"
                value={newKind}
                onValueChange={(val) => {
                  const k = val as ArtifactKind;
                  setNewKind(k);
                  if (k === 'markdown') setNewData('# Summary\n\nEverything passed.');
                  else if (k === 'table') setNewData('[{"stage":"extract","rows":4200},{"stage":"load","rows":4198}]');
                  else if (k === 'link') setNewData('{"link":"https://github.com/BAIGUANGMEI/rustflow","link_text":"Repository"}');
                  else if (k === 'progress') setNewData('{"progress":78.5,"description":"Backfill progress"}');
                  else setNewData('{"status":"ok","rows":4198}');
                }}
                options={[
                  { value: 'markdown', label: 'markdown' },
                  { value: 'table', label: 'table' },
                  { value: 'link', label: 'link' },
                  { value: 'progress', label: 'progress' },
                  { value: 'json', label: 'json' },
                ]}
              />
            </div>
            <div>
              <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">Key</label>
              <input
                className="rf-input font-mono-code"
                value={newKey}
                placeholder="etl-report"
                onChange={(e) => setNewKey(e.target.value)}
              />
            </div>
          </div>
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">
              Flow Run ID ({t('label.optional')})
            </label>
            <input
              className="rf-input font-mono-code"
              value={newRunId}
              onChange={(e) => setNewRunId(e.target.value)}
            />
          </div>
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">
              {t('label.description')}
            </label>
            <input className="rf-input" value={newDesc} onChange={(e) => setNewDesc(e.target.value)} />
          </div>
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">
              {newKind === 'markdown' ? 'Markdown' : 'Data (JSON)'}
            </label>
            <textarea
              rows={6}
              className="rf-input font-mono-code text-[12px]"
              value={newData}
              onChange={(e) => setNewData(e.target.value)}
            />
          </div>
        </div>
      </Modal>

      <ConfirmModal
        open={Boolean(confirmDeleteId)}
        title={t('confirm.deleteTitle')}
        message={t('confirm.deleteMessage', { name: confirmDeleteId ?? '' })}
        pending={deleteMut.isPending}
        onCancel={() => setConfirmDeleteId(null)}
        onConfirm={() => {
          if (confirmDeleteId) {
            deleteMut.mutate(confirmDeleteId);
            setConfirmDeleteId(null);
          }
        }}
      />
    </div>
  );
}
