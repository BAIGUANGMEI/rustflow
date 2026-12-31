import { useMemo } from 'react';
import { ExternalLink, FileCode, FileText, Link2, Table2, Trash2, TrendingUp } from 'lucide-react';
import type { Artifact, ArtifactKind } from '../../types/api';
import { renderSafeMarkdown } from '../../lib/markdown';
import { formatIsoShort, shortId } from '../../lib/format';
import { useI18n } from '../../i18n';
import { useWorkbench } from '../../context/WorkbenchContext';
import { CodeBlock } from '../ui/Primitives';

const KIND_META: Record<ArtifactKind, { icon: typeof FileText; color: string; bg: string }> = {
  markdown: { icon: FileText, color: 'var(--info)', bg: 'var(--info-soft)' },
  table: { icon: Table2, color: 'var(--ok)', bg: 'var(--ok-soft)' },
  link: { icon: Link2, color: 'var(--violet)', bg: 'var(--violet-soft)' },
  progress: { icon: TrendingUp, color: 'var(--accent)', bg: 'var(--accent-soft)' },
  json: { icon: FileCode, color: 'var(--warn)', bg: 'var(--warn-soft)' },
};

function ArtifactBody({ artifact }: { artifact: Artifact }) {
  const d = artifact.data;
  const safeMd = useMemo(() => {
    if (artifact.kind !== 'markdown') return '';
    const raw =
      typeof d === 'string'
        ? d
        : d && typeof d === 'object' && 'markdown' in d
          ? String((d as Record<string, unknown>).markdown ?? '')
          : JSON.stringify(d, null, 2);
    return renderSafeMarkdown(raw);
  }, [artifact.kind, d]);

  if (artifact.kind === 'markdown') {
    return (
      <div
        className="rf-markdown overflow-x-auto"
        dangerouslySetInnerHTML={{ __html: safeMd }}
      />
    );
  }

  if (artifact.kind === 'table') {
    let cols: string[] = [];
    let rows: unknown[] = [];
    if (Array.isArray(d)) {
      rows = d;
      if (d[0] && typeof d[0] === 'object' && !Array.isArray(d[0])) {
        cols = Object.keys(d[0] as Record<string, unknown>);
      }
    } else if (d && typeof d === 'object') {
      const obj = d as Record<string, unknown>;
      if (Array.isArray(obj.rows)) {
        rows = obj.rows;
        cols = Array.isArray(obj.columns)
          ? obj.columns.map(String)
          : rows[0] && typeof rows[0] === 'object' && !Array.isArray(rows[0])
            ? Object.keys(rows[0] as Record<string, unknown>)
            : [];
      }
    }
    if (!rows.length) return <CodeBlock value={d} maxHeight="220px" />;
    return (
      <div className="max-h-[280px] overflow-auto rounded-lg border border-[var(--border)]">
        <table className="rf-table">
          {cols.length > 0 && (
            <thead className="sticky top-0 z-10">
              <tr>
                {cols.map((c) => (
                  <th key={c}>{c}</th>
                ))}
              </tr>
            </thead>
          )}
          <tbody>
            {rows.map((row, rIdx) => {
              if (Array.isArray(row)) {
                return (
                  <tr key={rIdx}>
                    {row.map((cell, cIdx) => (
                      <td key={cIdx} className="font-mono-code text-[11.5px]">
                        {typeof cell === 'object' ? JSON.stringify(cell) : String(cell ?? '')}
                      </td>
                    ))}
                  </tr>
                );
              }
              const rec = (row ?? {}) as Record<string, unknown>;
              const keys = cols.length ? cols : Object.keys(rec);
              return (
                <tr key={rIdx}>
                  {keys.map((k) => (
                    <td key={k} className="font-mono-code text-[11.5px]">
                      {typeof rec[k] === 'object' ? JSON.stringify(rec[k]) : String(rec[k] ?? '')}
                    </td>
                  ))}
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    );
  }

  if (artifact.kind === 'link') {
    const obj = d && typeof d === 'object' ? (d as Record<string, unknown>) : null;
    const rawHref = String(obj ? (obj.link ?? obj.url ?? '') : (d ?? ''));
    const safeHref = /^https?:\/\//i.test(rawHref) ? rawHref : '';
    const label = String((obj && (obj.link_text ?? obj.label)) || rawHref || 'Link');
    return safeHref ? (
      <a
        href={safeHref}
        target="_blank"
        rel="noopener noreferrer"
        className="flex items-center justify-between gap-3 rounded-xl border border-[var(--border)] bg-[var(--surface-2)] px-3.5 py-2.5 text-[12.5px] font-medium text-[var(--info)] transition-colors hover:border-[var(--info)]/50 hover:bg-[var(--surface-hover)]"
      >
        <div className="min-w-0">
          <div className="truncate font-semibold">{label}</div>
          <div className="truncate font-mono-code text-[11px] text-[var(--text-muted)]">{rawHref}</div>
        </div>
        <ExternalLink className="h-4 w-4 shrink-0" />
      </a>
    ) : (
      <div className="font-mono-code text-[12px] text-[var(--text-muted)]">{rawHref || '—'}</div>
    );
  }

  if (artifact.kind === 'progress') {
    const obj = d && typeof d === 'object' ? (d as Record<string, unknown>) : null;
    const rawVal = Number(typeof d === 'number' ? d : (obj?.progress ?? 0));
    const pct = Math.max(0, Math.min(100, Number.isFinite(rawVal) ? rawVal : 0));
    const desc = String(obj?.description ?? '');
    const showInnerDesc = desc && desc !== artifact.description;
    return (
      <div className="flex flex-col gap-2">
        <div className="flex items-center justify-between text-[12px]">
          <span className="text-[var(--text-secondary)]">
            {showInnerDesc ? desc : artifact.description ? '' : 'Progress'}
          </span>
          <span className="font-mono-code font-semibold tnum text-[var(--text)]">
            {pct.toFixed(1)}%
          </span>
        </div>
        <div className="h-2.5 w-full overflow-hidden rounded-full bg-[var(--surface-3)]">
          <div
            className="h-full rounded-full bg-gradient-to-r from-orange-500 to-emerald-500 transition-all duration-300"
            style={{ width: `${pct}%` }}
          />
        </div>
      </div>
    );
  }

  return <CodeBlock value={d} maxHeight="260px" />;
}

export function ArtifactCard({
  artifact,
  onOpenRun,
  onDelete,
}: {
  artifact: Artifact;
  onOpenRun?: (runId: string) => void;
  onDelete?: (artifactId: string) => void;
}) {
  const { t } = useI18n();
  const { resolvedTimeZone, timeZoneOffset } = useWorkbench();
  const meta = KIND_META[artifact.kind] || KIND_META.json;
  const Icon = meta.icon;

  return (
    <div className="rf-card flex flex-col overflow-hidden">
      <div className="flex items-center justify-between gap-2 border-b border-[var(--border-subtle)] bg-[var(--surface-2)] px-4 py-2.5">
        <div className="flex min-w-0 items-center gap-2">
          <span
            className="inline-flex shrink-0 items-center gap-1 rounded-md px-2 py-0.5 text-[10.5px] font-semibold uppercase tracking-wide"
            style={{ background: meta.bg, color: meta.color }}
          >
            <Icon className="h-3 w-3" />
            {artifact.kind}
          </span>
          <span className="truncate font-mono-code text-[12.5px] font-semibold text-[var(--text)]">
            {artifact.key || shortId(artifact.id)}
          </span>
        </div>
        <div className="flex shrink-0 items-center gap-1.5">
          <span
            className="hidden font-mono-code text-[10.5px] text-[var(--text-muted)] sm:inline"
            title={`${formatIsoShort(artifact.created_at, resolvedTimeZone)} ${timeZoneOffset}`}
          >
            {formatIsoShort(artifact.created_at, resolvedTimeZone)}
          </span>
          {artifact.flow_run_id && onOpenRun && (
            <button
              type="button"
              onClick={() => onOpenRun(artifact.flow_run_id!)}
              className="rf-btn rf-btn-ghost rf-btn-xs"
            >
              {t('artifacts.openRun')}
            </button>
          )}
          {onDelete && (
            <button
              type="button"
              onClick={() => onDelete(artifact.id)}
              aria-label={t('btn.delete')}
              className="flex h-6 w-6 cursor-pointer items-center justify-center rounded-md text-[var(--text-muted)] hover:bg-[var(--bad-soft)] hover:text-[var(--bad)]"
            >
              <Trash2 className="h-3.5 w-3.5" />
            </button>
          )}
        </div>
      </div>

      <div className="flex flex-col gap-2.5 p-4">
        {artifact.description && (
          <p className="m-0 text-[12px] text-[var(--text-secondary)]">{artifact.description}</p>
        )}
        <ArtifactBody artifact={artifact} />
      </div>
    </div>
  );
}
