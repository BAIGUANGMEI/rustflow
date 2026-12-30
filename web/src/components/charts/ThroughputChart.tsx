import React, { useMemo, useState } from 'react';
import type { FlowRun } from '../../types/api';
import { useI18n } from '../../i18n';

export type TimeWindow = '1h' | '6h' | '24h' | '7d' | 'all';

interface Bucket {
  label: string;
  completed: number;
  failed: number;
  other: number;
  total: number;
}

const WINDOW_CONFIG: Record<Exclude<TimeWindow, 'all'>, { ms: number; buckets: number }> = {
  '1h': { ms: 3600_000, buckets: 12 },
  '6h': { ms: 6 * 3600_000, buckets: 12 },
  '24h': { ms: 24 * 3600_000, buckets: 12 },
  '7d': { ms: 7 * 24 * 3600_000, buckets: 14 },
};

function fmtTick(ts: number, window: TimeWindow): string {
  const d = new Date(ts);
  if (window === '7d' || window === 'all') {
    return `${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
  }
  return `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}`;
}

export function ThroughputChart({ runs, window }: { runs: FlowRun[]; window: TimeWindow }) {
  const { t } = useI18n();
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);

  const buckets = useMemo<Bucket[]>(() => {
    if (!runs.length) return [];
    const now = Date.now();
    let start: number;
    let end = now;
    let count: number;

    if (window === 'all') {
      const timestamps = runs
        .map((r) => Date.parse(r.start_time || r.created_at))
        .filter((n) => !Number.isNaN(n));
      if (!timestamps.length) return [];
      start = Math.min(...timestamps);
      end = Math.max(start + 60_000, ...timestamps, now);
      count = 12;
    } else {
      const cfg = WINDOW_CONFIG[window];
      start = now - cfg.ms;
      count = cfg.buckets;
    }

    const span = Math.max(60_000, end - start);
    const step = span / count;
    const out: Bucket[] = Array.from({ length: count }, (_, i) => ({
      label: fmtTick(start + step * i, window),
      completed: 0,
      failed: 0,
      other: 0,
      total: 0,
    }));

    for (const r of runs) {
      const ts = Date.parse(r.start_time || r.created_at);
      if (Number.isNaN(ts) || ts < start) continue;
      const idx = Math.min(count - 1, Math.max(0, Math.floor((ts - start) / step)));
      const b = out[idx];
      if (r.state_type === 'completed') b.completed += 1;
      else if (r.state_type === 'failed' || r.state_type === 'crashed') b.failed += 1;
      else b.other += 1;
      b.total += 1;
    }
    return out;
  }, [runs, window]);

  if (!buckets.length || buckets.every((b) => b.total === 0)) {
    return (
      <div className="flex h-[210px] items-center justify-center text-[12.5px] text-[var(--text-muted)]">
        {t('label.noData')}
      </div>
    );
  }

  const W = 680;
  const H = 210;
  const padL = 36;
  const padR = 12;
  const padT = 16;
  const padB = 30;
  const innerW = W - padL - padR;
  const innerH = H - padT - padB;
  const maxVal = Math.max(2, ...buckets.map((b) => b.total));
  const yTicks = Math.min(4, maxVal);
  const slotW = innerW / buckets.length;
  const barW = Math.min(34, Math.max(10, slotW * 0.56));
  const hovered = hoverIdx != null ? buckets[hoverIdx] : null;

  return (
    <div className="relative">
      <svg viewBox={`0 0 ${W} ${H}`} className="h-[210px] w-full" role="img" aria-label="Execution throughput">
        {Array.from({ length: yTicks + 1 }, (_, i) => {
          const frac = i / yTicks;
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
              <text
                x={padL - 8}
                y={y + 3.5}
                textAnchor="end"
                fill="var(--text-muted)"
                fontSize={10}
              >
                {Math.round(maxVal * frac)}
              </text>
            </React.Fragment>
          );
        })}

        {buckets.map((b, idx) => {
          const x = padL + idx * slotW + (slotW - barW) / 2;
          const hComp = (b.completed / maxVal) * innerH;
          const hFail = (b.failed / maxVal) * innerH;
          const hOther = (b.other / maxVal) * innerH;
          const yComp = padT + innerH - hComp;
          const yFail = yComp - hFail;
          const yOther = yFail - hOther;
          const showLabel = buckets.length <= 10 || idx % 2 === 0 || idx === buckets.length - 1;

          return (
            <g
              key={idx}
              className="cursor-pointer"
              onMouseEnter={() => setHoverIdx(idx)}
              onMouseLeave={() => setHoverIdx(null)}
            >
              <rect
                x={padL + idx * slotW}
                y={padT}
                width={slotW}
                height={innerH}
                fill={hoverIdx === idx ? 'var(--surface-hover)' : 'transparent'}
                opacity={0.45}
                rx={4}
              />
              {hComp > 0 && (
                <rect x={x} y={yComp} width={barW} height={hComp} rx={3} fill="#10b981" />
              )}
              {hFail > 0 && (
                <rect x={x} y={yFail} width={barW} height={hFail} rx={3} fill="#f43f5e" />
              )}
              {hOther > 0 && (
                <rect x={x} y={yOther} width={barW} height={hOther} rx={3} fill="#f97316" />
              )}
              {showLabel && (
                <text
                  x={x + barW / 2}
                  y={padT + innerH + 16}
                  textAnchor="middle"
                  fill="var(--text-muted)"
                  fontSize={9.5}
                >
                  {b.label}
                </text>
              )}
            </g>
          );
        })}
      </svg>
      <div className="mt-1 flex flex-wrap items-center justify-between gap-2 px-1 text-[11px] text-[var(--text-muted)]">
        <div className="flex items-center gap-3">
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2 w-2 rounded-sm bg-[#10b981]" />
            Completed
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2 w-2 rounded-sm bg-[#f43f5e]" />
            Failed / Crashed
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2 w-2 rounded-sm bg-[#f97316]" />
            Active / Queued
          </span>
        </div>
        {hovered && (
          <span className="font-mono-code text-[var(--text-secondary)]">
            {hovered.label}: {hovered.completed} ok · {hovered.failed} err · {hovered.other} other
          </span>
        )}
      </div>
    </div>
  );
}
