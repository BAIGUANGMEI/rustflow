import { useRef, useState } from 'react';
import { keepPreviousData, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Blocks, Eye, EyeOff, Lock, Pencil, Plus, Trash2 } from 'lucide-react';
import { api } from '../lib/api';
import { formatIsoShort } from '../lib/format';
import { resolveSchemaProp, seedParamsFromSchema } from '../lib/schemaForm';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { BlockDocument } from '../types/api';
import { ConfirmModal, EmptyState, Modal, QueryErrorBanner, Select } from '../components/ui/Primitives';

export function BlocksView() {
  const { t } = useI18n();
  const queryClient = useQueryClient();
  const { toast, resolvedTimeZone, timeZoneOffset } = useWorkbench();

  const typesQ = useQuery({ queryKey: ['block-types'], queryFn: api.listBlockTypes, staleTime: 60_000 });
  const blocksQ = useQuery({
    queryKey: ['blocks'],
    queryFn: () => api.listBlocks(200),
    placeholderData: keepPreviousData,
  });

  const blockTypes = typesQ.data?.block_types ?? [];
  const blocks = blocksQ.data?.blocks ?? [];

  const [revealed, setRevealed] = useState<Record<string, Record<string, unknown>>>({});
  const [modalOpen, setModalOpen] = useState(false);
  const [editing, setEditing] = useState<BlockDocument | null>(null);
  const [slug, setSlug] = useState('');
  const [name, setName] = useState('');
  const [desc, setDesc] = useState('');
  const [formData, setFormData] = useState<Record<string, unknown>>({});
  const [loadingEdit, setLoadingEdit] = useState(false);
  const [jsonTexts, setJsonTexts] = useState<Record<string, string>>({});
  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [confirmDelete, setConfirmDelete] = useState<BlockDocument | null>(null);
  const editReqSeq = useRef(0);

  const seedJsonTexts = (data: Record<string, unknown>, schema?: Record<string, unknown> | null) => {
    const schemaProps = (schema?.properties ?? {}) as Record<string, unknown>;
    const texts: Record<string, string> = {};
    for (const [k, spec] of Object.entries(schemaProps)) {
      const info = resolveSchemaProp(spec, schema);
      if (info.type === 'object' || info.type === 'array' || info.type === 'any') {
        const val = data[k] !== undefined ? data[k] : info.defaultValue;
        texts[k] = val !== undefined ? JSON.stringify(val, null, 2) : '';
      }
    }
    setJsonTexts(texts);
    setFieldErrors({});
  };

  const openModal = (typeSlug?: string, doc?: BlockDocument) => {
    const chosen = doc?.block_type_slug || typeSlug || blockTypes[0]?.slug || 'secret-credential';
    const btSchema = blockTypes.find((bt) => bt.slug === chosen)?.schema;
    const reqId = ++editReqSeq.current;
    setEditing(doc ?? null);
    setSlug(chosen);
    setName(doc?.name ?? '');
    setDesc(doc?.description ?? '');
    setFieldErrors({});
    if (doc) {
      const cached = revealed[`${doc.block_type_slug}/${doc.name}`];
      if (cached) {
        setFormData({ ...cached });
        seedJsonTexts(cached, btSchema);
        setLoadingEdit(false);
      } else {
        const clean: Record<string, unknown> = {};
        for (const [k, v] of Object.entries(doc.data ?? {})) {
          if (v !== '********') clean[k] = v;
        }
        setFormData(clean);
        seedJsonTexts(clean, btSchema);
        setLoadingEdit(true);
        void api
          .getBlock(doc.block_type_slug, doc.name)
          .then((res) => {
            if (editReqSeq.current !== reqId) return;
            const full = res.block.data ?? {};
            setRevealed((prev) => ({ ...prev, [`${doc.block_type_slug}/${doc.name}`]: full }));
            setFormData({ ...full });
            seedJsonTexts(full, btSchema);
            setLoadingEdit(false);
          })
          .catch((err) => {
            if (editReqSeq.current !== reqId) return;
            setLoadingEdit(false);
            toast((err as Error).message, 'bad');
            setModalOpen(false);
          });
      }
    } else {
      const seeded = seedParamsFromSchema(btSchema);
      setFormData(seeded);
      seedJsonTexts(seeded, btSchema);
      setLoadingEdit(false);
    }
    setModalOpen(true);
  };

  const toggleReveal = async (b: BlockDocument) => {
    const key = `${b.block_type_slug}/${b.name}`;
    if (revealed[key]) {
      setRevealed((prev) => {
        const next = { ...prev };
        delete next[key];
        return next;
      });
      return;
    }
    try {
      const res = await api.getBlock(b.block_type_slug, b.name);
      setRevealed((prev) => ({ ...prev, [key]: res.block.data }));
    } catch (err) {
      toast((err as Error).message, 'bad');
    }
  };

  const saveMut = useMutation({
    mutationFn: () =>
      api.upsertBlock({
        block_type_slug: slug,
        name: name.trim(),
        description: desc.trim() || null,
        data: formData,
      }),
    onSuccess: () => {
      toast(t('label.saved'), 'ok');
      const k = `${slug}/${name.trim()}`;
      setRevealed((prev) => {
        const next = { ...prev };
        delete next[k];
        return next;
      });
      setModalOpen(false);
      queryClient.invalidateQueries({ queryKey: ['blocks'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const deleteMut = useMutation({
    mutationFn: (b: BlockDocument) => api.deleteBlock(b.block_type_slug, b.name),
    onSuccess: (_res, b) => {
      toast(t('label.deleted'), 'ok');
      setRevealed((prev) => {
        const next = { ...prev };
        delete next[`${b.block_type_slug}/${b.name}`];
        return next;
      });
      queryClient.invalidateQueries({ queryKey: ['blocks'] });
    },
    onError: (err) => toast((err as Error).message, 'bad'),
  });

  const activeType = blockTypes.find((bt) => bt.slug === slug);
  const props = (activeType?.schema?.properties ?? {}) as Record<string, unknown>;
  const required = new Set(Array.isArray(activeType?.schema?.required) ? (activeType.schema.required as string[]) : []);
  const secretFields = new Set(activeType?.secret_fields ?? []);

  return (
    <div className="flex flex-col gap-5">
      {(typesQ.error || blocksQ.error) && (
        <QueryErrorBanner
          error={typesQ.error || blocksQ.error}
          onRetry={() => {
            void typesQ.refetch();
            void blocksQ.refetch();
          }}
        />
      )}
      {/* Catalog */}
      <div className="rf-card p-4">
        <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="text-[13.5px] font-semibold text-[var(--text)]">
              {t('blocks.typesTitle')} ({blockTypes.length})
            </h2>
            <p className="text-[11.5px] text-[var(--text-muted)]">{t('blocks.typesSub')}</p>
          </div>
          <button type="button" className="rf-btn rf-btn-primary rf-btn-sm" onClick={() => openModal()}>
            <Plus className="h-3.5 w-3.5" />
            <span>{t('btn.newBlock')}</span>
          </button>
        </div>

        <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2 lg:grid-cols-4">
          {blockTypes.map((bt) => (
            <button
              key={bt.slug}
              type="button"
              onClick={() => openModal(bt.slug)}
              className="flex cursor-pointer flex-col gap-1 rounded-xl border border-[var(--border)] bg-[var(--surface-2)] p-3 text-left transition-colors hover:border-[var(--accent)]/50 hover:bg-[var(--surface-hover)]"
            >
              <div className="flex items-center justify-between gap-2">
                <span className="truncate text-[12.5px] font-semibold text-[var(--text)]">
                  {bt.display_name}
                </span>
                {bt.secret_fields.length > 0 && <Lock className="h-3 w-3 shrink-0 text-[var(--warn)]" />}
              </div>
              <span className="font-mono-code text-[10.5px] text-[var(--info)]">{bt.slug}</span>
              {bt.description && (
                <span className="line-clamp-2 text-[11px] text-[var(--text-muted)]">{bt.description}</span>
              )}
            </button>
          ))}
        </div>
      </div>

      {/* Saved blocks */}
      <div className="rf-card overflow-hidden">
        <div className="flex items-center gap-2 border-b border-[var(--border)] px-4 py-3">
          <Blocks className="h-4 w-4 text-[var(--accent)]" />
          <h2 className="text-[13.5px] font-semibold text-[var(--text)]">
            {t('blocks.savedTitle')} ({blocks.length})
          </h2>
        </div>

        <div className="overflow-x-auto">
          <table className="rf-table">
            <thead>
              <tr>
                <th>{t('col.type')}</th>
                <th>{t('label.name')}</th>
                <th>{t('label.description')}</th>
                <th>{t('col.value')}</th>
                <th>{t('label.updated')}</th>
                <th>{t('label.actions')}</th>
              </tr>
            </thead>
            <tbody>
              {blocks.length === 0 ? (
                <tr>
                  <td colSpan={6}>
                    <EmptyState message={t('blocks.empty')} />
                  </td>
                </tr>
              ) : (
                blocks.map((b) => {
                  const key = `${b.block_type_slug}/${b.name}`;
                  const shown = revealed[key] ?? b.data;
                  return (
                    <tr key={b.id}>
                      <td className="whitespace-nowrap">
                        <span className="rounded-md bg-[var(--info-soft)] px-2 py-0.5 font-mono-code text-[11px] font-medium text-[var(--info)]">
                          {b.block_type_slug}
                        </span>
                      </td>
                      <td className="whitespace-nowrap font-mono-code font-semibold text-[var(--text)]">
                        {b.name}
                      </td>
                      <td className="max-w-[200px] truncate text-[var(--text-secondary)]">
                        {b.description || '—'}
                      </td>
                      <td className="max-w-[300px] truncate font-mono-code text-[11px] text-[var(--text-secondary)]" title={JSON.stringify(shown)}>
                        {JSON.stringify(shown)}
                      </td>
                      <td
                        className="whitespace-nowrap font-mono-code text-[11px] text-[var(--text-muted)]"
                        title={`${formatIsoShort(b.updated_at, resolvedTimeZone)} ${timeZoneOffset}`}
                      >
                        {formatIsoShort(b.updated_at, resolvedTimeZone)}
                      </td>
                      <td className="whitespace-nowrap">
                        <div className="flex items-center gap-1">
                          <button
                            type="button"
                            className="rf-btn rf-btn-ghost rf-btn-xs rf-btn-icon"
                            title={revealed[key] ? t('btn.hide') : t('btn.reveal')}
                            aria-label={revealed[key] ? t('btn.hide') : t('btn.reveal')}
                            onClick={() => void toggleReveal(b)}
                          >
                            {revealed[key] ? <EyeOff className="h-3 w-3" /> : <Eye className="h-3 w-3" />}
                          </button>
                          <button
                            type="button"
                            className="rf-btn rf-btn-ghost rf-btn-xs rf-btn-icon"
                            title={t('btn.edit')}
                            aria-label={t('btn.edit')}
                            onClick={() => openModal(b.block_type_slug, b)}
                          >
                            <Pencil className="h-3 w-3" />
                          </button>
                          <button
                            type="button"
                            className="rf-btn rf-btn-danger rf-btn-xs rf-btn-icon"
                            title={t('btn.delete')}
                            aria-label={t('btn.delete')}
                            onClick={() => setConfirmDelete(b)}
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
      </div>

      <Modal
        open={modalOpen}
        title={editing ? `${t('blocks.modalEdit')}: ${slug}/${editing.name}` : t('blocks.modalCreate')}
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
              disabled={saveMut.isPending || loadingEdit || !name.trim() || Object.keys(fieldErrors).length > 0}
              onClick={() => saveMut.mutate()}
            >
              {loadingEdit ? t('label.loading') : t('btn.save')}
            </button>
          </>
        }
      >
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('blocks.blockType')}</label>
            <Select
              ariaLabel={t('blocks.blockType')}
              className="w-full"
              value={slug}
              disabled={Boolean(editing)}
              onValueChange={(nextSlug) => {
                const nextSchema = blockTypes.find((bt) => bt.slug === nextSlug)?.schema;
                const seeded = seedParamsFromSchema(nextSchema);
                setSlug(nextSlug);
                setFormData(seeded);
                seedJsonTexts(seeded, nextSchema);
              }}
              options={blockTypes.map((bt) => ({
                value: bt.slug,
                label: `${bt.display_name} (${bt.slug})`,
              }))}
            />
          </div>
          <div>
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('blocks.blockName')}</label>
            <input
              className="rf-input font-mono-code"
              value={name}
              disabled={Boolean(editing)}
              placeholder="prod-postgres"
              onChange={(e) => setName(e.target.value)}
            />
          </div>
          <div className="sm:col-span-2">
            <label className="mb-1 block text-[11.5px] text-[var(--text-secondary)]">{t('label.description')}</label>
            <input className="rf-input" value={desc} onChange={(e) => setDesc(e.target.value)} />
          </div>

          {Object.entries(props).map(([k, spec]) => {
            const info = resolveSchemaProp(spec, activeType?.schema);
            const isSec = secretFields.has(k);
            const req = required.has(k);
            const val = formData[k] !== undefined ? formData[k] : (info.defaultValue ?? '');
            if (info.enumValues) {
              const serialized = formData[k] !== undefined ? JSON.stringify(formData[k]) : info.defaultValue !== undefined ? JSON.stringify(info.defaultValue) : '';
              const valid = info.enumValues.some((ev) => JSON.stringify(ev) === serialized);
              return (
                <div key={k}>
                  <label className="mb-1 flex items-center gap-1.5 text-[11.5px] text-[var(--text-secondary)]">
                    <span>{k}{req ? <span className="text-[var(--bad)]"> *</span> : null}</span>
                  </label>
                  <Select
                    ariaLabel={k}
                    className="w-full"
                    placeholder={req ? 'Select…' : '—'}
                    value={valid ? serialized : ''}
                    onValueChange={(nextVal) => {
                      if (nextVal === '') {
                        setFormData((d) => {
                          const next = { ...d };
                          delete next[k];
                          return next;
                        });
                      } else {
                        setFormData((d) => ({ ...d, [k]: JSON.parse(nextVal) }));
                      }
                    }}
                    options={[
                      ...(!req ? [{ value: '', label: '—' }] : []),
                      ...info.enumValues.map((ev) => ({
                        value: JSON.stringify(ev),
                        label: String(ev),
                      })),
                    ]}
                  />
                </div>
              );
            }
            if (info.type === 'boolean') {
              return (
                <label key={k} className="flex cursor-pointer items-center gap-2 text-[12px]">
                  <input
                    type="checkbox"
                    checked={Boolean(val)}
                    onChange={(e) => setFormData((d) => ({ ...d, [k]: e.target.checked }))}
                    className="h-3.5 w-3.5 accent-[var(--accent)]"
                  />
                  <span>{k}{req ? ' *' : ''}</span>
                </label>
              );
            }
            if (info.type === 'object' || info.type === 'array' || info.type === 'any') {
              const rawText =
                jsonTexts[k] !== undefined
                  ? jsonTexts[k]
                  : val !== '' && val !== undefined
                    ? JSON.stringify(val, null, 2)
                    : '';
              return (
                <div key={k} className="sm:col-span-2">
                  <label className="mb-1 flex items-center gap-1.5 text-[11.5px] text-[var(--text-secondary)]">
                    <span>{k} ({info.type === 'any' ? 'json' : info.type}){req ? <span className="text-[var(--bad)]"> *</span> : null}</span>
                    {isSec && (
                      <span className="rounded bg-[var(--warn-soft)] px-1.5 py-0.5 text-[9.5px] font-semibold uppercase text-[var(--warn)]">
                        {t('label.secret')}
                      </span>
                    )}
                  </label>
                  <textarea
                    rows={3}
                    aria-label={k}
                    className="rf-input font-mono-code text-[12px]"
                    value={rawText}
                    onChange={(e) => {
                      const txt = e.target.value;
                      setJsonTexts((prev) => ({ ...prev, [k]: txt }));
                      const trimmed = txt.trim();
                      if (!trimmed) {
                        setFieldErrors((prev) => {
                          const next = { ...prev };
                          delete next[k];
                          return next;
                        });
                        setFormData((d) => {
                          const next = { ...d };
                          delete next[k];
                          return next;
                        });
                        return;
                      }
                      try {
                        const parsed = JSON.parse(trimmed);
                        setFieldErrors((prev) => {
                          const next = { ...prev };
                          delete next[k];
                          return next;
                        });
                        setFormData((d) => ({ ...d, [k]: parsed }));
                      } catch {
                        setFieldErrors((prev) => ({ ...prev, [k]: `${k}: ${t('label.invalidJson')}` }));
                      }
                    }}
                  />
                  {fieldErrors[k] && (
                    <div className="mt-1 text-[11px] text-[var(--bad)]">{fieldErrors[k]}</div>
                  )}
                </div>
              );
            }
            return (
              <div key={k}>
                <label className="mb-1 flex items-center gap-1.5 text-[11.5px] text-[var(--text-secondary)]">
                  <span>{k}{req ? <span className="text-[var(--bad)]"> *</span> : null}</span>
                  {isSec && (
                    <span className="rounded bg-[var(--warn-soft)] px-1.5 py-0.5 text-[9.5px] font-semibold uppercase text-[var(--warn)]">
                      {t('label.secret')}
                    </span>
                  )}
                </label>
                <input
                  type={isSec ? 'password' : info.type === 'integer' || info.type === 'number' ? 'number' : 'text'}
                  className="rf-input font-mono-code"
                  aria-label={k}
                  value={String(val ?? '')}
                  onChange={(e) =>
                    setFormData((d) => ({
                      ...d,
                      [k]:
                        info.type === 'integer' || info.type === 'number'
                          ? e.target.value === '' ? undefined : Number(e.target.value)
                          : e.target.value,
                    }))
                  }
                />
              </div>
            );
          })}
        </div>
      </Modal>

      <ConfirmModal
        open={Boolean(confirmDelete)}
        title={t('confirm.deleteTitle')}
        message={t('confirm.deleteMessage', {
          name: confirmDelete ? `${confirmDelete.block_type_slug}/${confirmDelete.name}` : '',
        })}
        pending={deleteMut.isPending}
        onCancel={() => setConfirmDelete(null)}
        onConfirm={() => {
          if (confirmDelete) {
            deleteMut.mutate(confirmDelete);
            setConfirmDelete(null);
          }
        }}
      />
    </div>
  );
}
