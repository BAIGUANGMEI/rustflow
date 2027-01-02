import type { FlowRun, StateType } from '../../types/api';
import { stateMeta } from '../../lib/format';
import { useI18n } from '../../i18n';

export function StateDonut({
  runs,
  onSelectState,
}: {
  runs: FlowRun[];
  onSelectState?: (state: StateType) => void;
}) {
  const { t, lang } = useI18n();
  const counts: Record<string, number> = {};
  for (const r of runs) {
    counts[r.state_type] = (counts[r.state_type] || 0) + 1;
  }
  const entries = Object.entries(counts).sort((a, b) => b[1] - a[1]);
  const total = runs.length;
  const completed = counts.completed || 0;
  const pct = total > 0 ? Math.round((completed / total) * 100) : 0;

  const size = 132;
  const cx = size / 2;
  const cy = size / 2;
  const radius = 49;
  const stroke = 14;
  const circ = 2 * Math.PI * radius;

  let offset = 0;

  return (
    <div className="flex w-full flex-wrap items-center justify-center gap-3">
      <svg viewBox={`0 0 ${size} ${size}`} className="size-28 shrink-0" role="img" aria-label="State distribution">
        {total === 0 ? (
          <circle
            cx={cx}
            cy={cy}
            r={radius}
            fill="none"
            stroke="var(--surface-3)"
            strokeWidth={stroke}
          />
        ) : (
          entries.map(([st, count]) => {
            const seg = (count / total) * circ;
            const dash = `${Math.max(2, seg - 1.5).toFixed(2)} ${circ.toFixed(2)}`;
            const cur = offset;
            offset += seg;
            return (
              <circle
                key={st}
                cx={cx}
                cy={cy}
                r={radius}
                fill="none"
                stroke={stateMeta(st).color}
                strokeWidth={stroke}
                strokeDasharray={dash}
                strokeDashoffset={-cur}
                transform={`rotate(-90 ${cx} ${cy})`}
                className={onSelectState ? 'cursor-pointer transition-opacity hover:opacity-80' : ''}
                onClick={() => onSelectState?.(st as StateType)}
              />
            );
          })
        )}
        <text
          x={cx}
          y={cy - 4}
          textAnchor="middle"
          fill="var(--text)"
          fontSize={22}
          fontWeight={700}
        >
          {total > 0 ? `${pct}%` : '—'}
        </text>
        <text x={cx} y={cy + 14} textAnchor="middle" fill="var(--text-muted)" fontSize={10}>
          {completed}/{total} {t('label.total')}
        </text>
      </svg>

      <div className="flex min-w-0 flex-[1_1_12rem] flex-col gap-1">
        {entries.length === 0 ? (
          <div className="text-sm text-[var(--text-muted)]">{t('label.noData')}</div>
        ) : (
          entries.map(([st, count]) => {
            const m = stateMeta(st, lang);
            const p = Math.round((count / total) * 100);
            return (
              <button
                key={st}
                type="button"
                onClick={() => onSelectState?.(st as StateType)}
                className="flex min-h-[var(--control-sm)] cursor-pointer items-center justify-between gap-2 rounded-lg px-2 py-1 text-caption whitespace-nowrap transition-colors hover:bg-[var(--surface-hover)]"
              >
                <span className="flex min-w-0 items-center gap-2">
                  <span className="h-2.5 w-2.5 shrink-0 rounded-sm" style={{ background: m.color }} />
                  <span className="truncate font-medium text-[var(--text-secondary)]" title={m.label}>{m.label}</span>
                </span>
                <span className="flex shrink-0 items-center gap-2.5 font-mono-code tnum">
                  <span className="font-semibold text-[var(--text)]">{count}</span>
                  <span className="w-8 text-right text-xs text-[var(--text-muted)]">{p}%</span>
                </span>
              </button>
            );
          })
        )}
      </div>
    </div>
  );
}
