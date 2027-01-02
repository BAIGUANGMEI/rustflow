import { useI18n } from '../../i18n';

interface PageNavProps {
  offset: number;
  pageSize: number;
  hasNext: boolean;
  onChange: (offset: number) => void;
}

export function PageNav({ offset, pageSize, hasNext, onChange }: PageNavProps) {
  const { t } = useI18n();
  if (offset === 0 && !hasNext) return null;
  return (
    <nav className="flex items-center gap-2 text-caption text-[var(--text-muted)]" aria-label={t('label.pages')}>
      <button
        type="button"
        className="rf-btn rf-btn-ghost rf-btn-sm"
        disabled={offset === 0}
        onClick={() => onChange(Math.max(0, offset - pageSize))}
      >
        {t('btn.prev')}
      </button>
      <span aria-live="polite">{t('label.pageNumber', { page: String(Math.floor(offset / pageSize) + 1) })}</span>
      <button
        type="button"
        className="rf-btn rf-btn-ghost rf-btn-sm"
        disabled={!hasNext}
        onClick={() => onChange(offset + pageSize)}
      >
        {t('btn.next')}
      </button>
    </nav>
  );
}
