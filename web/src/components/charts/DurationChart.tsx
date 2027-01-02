import React, { useState } from 'react';
import type { FlowRun } from '../../types/api';
import { formatDurationMs, runDurationMs, stateMeta } from '../../lib/format';
import { useI18n } from '../../i18n';
import { useChartWidth } from './useChartWidth';

export function DurationChart({
  runs,
  flowNameById,
  onInspect,
}: {
  runs: FlowRun[];
  flowNameById: Map<string, string>;
  onInspect: (runId: string) => void;
}) {
  const { t, lang } = useI18n();
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);
  const { containerRef, width: W } = useChartWidth();

  const items = runs.slice(0, 18).reverse();
  if (!items.length) {
    return (
      <div className="flex h-[200px] items-center justify-center text-sm text-[var(--text-muted)]">
        {t('label.noData')}
      </div>
    );
  }

  const H = 200;
  const padL = 64;
  const padR = 14;
  const padT = 14;
  const padB = 34;
  const innerW = W - padL - padR;
  const innerH = H - padT - padB;

  const durations = items.map((r) => runDurationMs(r) ?? 0);
  const maxVal = Math.max(100, ...durations) * 1.15;
  const slotW = innerW / items.length;
  const barW = Math.min(34, slotW * 0.65);
  const labelStep = Math.max(1, Math.ceil(96 / slotW));
  const hovered = hoverIdx != null ? items[hoverIdx] : null;

  return (
    <div ref={containerRef} className="relative">
      <svg viewBox={`0 0 ${W} ${H}`} className="h-[200px] w-full" role="group" aria-label={t('ov.durationTitle')}>
        {[0, 0.25, 0.5, 0.75, 1].map((frac, i) => {
          const y = padT + innerH * (1 - frac);
          return (
            <React.Fragment key={i}>
              <line
                x1={padL}
                y1={y}
                x2={W - padR}
                y2={y}
                stroke="var(--grid-line)"
                strokeDasharray={i === 0 ? undefined : '3 3'}
              />
              <text x={padL - 8} y={y + 3.5} textAnchor="end" fill="var(--text-muted)" fontSize={12}>
                {i === 0 ? '0' : formatDurationMs(maxVal * frac)}
              </text>
            </React.Fragment>
          );
        })}

        {items.map((r, idx) => {
          const dMs = durations[idx];
          const barH = dMs > 0 ? Math.max(6, (dMs / maxVal) * innerH) : 4;
          const x = padL + idx * slotW + (slotW - barW) / 2;
          const y = padT + innerH - barH;
          const m = stateMeta(r.state_type, lang);
          const lbl = r.name.length > 9 ? `${r.name.slice(0, 8)}…` : r.name;
          return (
            <g
              key={r.id}
              className="cursor-pointer"
              role="button"
              tabIndex={0}
              aria-label={`${r.name} · ${m.label} · ${formatDurationMs(dMs)}`}
              onKeyDown={(event) => {
                if (event.key === 'Enter' || event.key === ' ') {
                  event.preventDefault();
                  onInspect(r.id);
                }
              }}
              onFocus={() => setHoverIdx(idx)}
              onBlur={() => setHoverIdx(null)}
              onClick={() => onInspect(r.id)}
              onMouseEnter={() => setHoverIdx(idx)}
              onMouseLeave={() => setHoverIdx(null)}
            >
              <rect
                x={padL + idx * slotW}
                y={padT + innerH - Math.max(32, barH)}
                width={slotW}
                height={Math.max(32, barH)}
                fill="transparent"
              />
              <rect
                x={x}
                y={y}
                width={barW}
                height={barH}
                rx={4}
                fill={m.color}
                opacity={hoverIdx == null || hoverIdx === idx ? (dMs > 0 ? 0.92 : 0.45) : 0.45}
              />
              {idx % labelStep === 0 && (
                <text
                  x={Math.min(x + barW / 2, W - 48)}
                  y={padT + innerH + 20}
                  textAnchor="middle"
                  fill="var(--text-muted)"
                  fontSize={12}
                >
                  {lbl}
                </text>
              )}
            </g>
          );
        })}
      </svg>

      {hovered && (
        <div className="pointer-events-none absolute right-2 top-0 rounded-lg border border-[var(--border-strong)] bg-[var(--surface-2)] px-2.5 py-1.5 text-xs shadow-[var(--shadow-md)]">
          <div className="font-semibold text-[var(--text)]">{hovered.name}</div>
          <div className="text-[var(--text-muted)]">
            {flowNameById.get(hovered.flow_id) ?? hovered.flow_id.slice(0, 8)} ·{' '}
            {stateMeta(hovered.state_type, lang).label} ·{' '}
            <span className="font-mono-code text-[var(--text)]">
              {formatDurationMs(runDurationMs(hovered))}
            </span>
          </div>
        </div>
      )}
    </div>
  );
}
