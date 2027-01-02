import React, { useMemo, useState } from 'react';
import type { RunActivity } from '../../types/api';
import { formatChartTick } from '../../lib/format';
import { useI18n } from '../../i18n';
import { useChartWidth } from './useChartWidth';

export type TimeWindow = '1h' | '6h' | '24h' | '7d' | 'all';

interface Bucket {
  label: string;
  completed: number;
  failed: number;
  other: number;
  total: number;
}

export function ThroughputChart({
  activity,
  window,
  timeZone,
}: {
  activity?: RunActivity;
  window: TimeWindow;
  timeZone?: string;
}) {
  const { t } = useI18n();
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);
  const { containerRef, width: W } = useChartWidth();

  const buckets = useMemo<Bucket[]>(() => {
    if (!activity?.buckets) return [];
    const start = Date.parse(activity.created_from);
    return activity.buckets.map((counts, i) => {
      const completed = counts.completed ?? 0;
      const failed = (counts.failed ?? 0) + (counts.crashed ?? 0);
      const total = Object.values(counts).reduce((sum, n) => sum + n, 0);
      return {
        label: formatChartTick(start + (activity.bucket_us * i) / 1000, window, timeZone),
        completed, failed, other: total - completed - failed, total,
      };
    });
  }, [activity, timeZone, window]);

  if (!buckets.length || buckets.every((b) => b.total === 0)) {
    return (
      <div className="flex h-[210px] items-center justify-center text-sm text-[var(--text-muted)]">
        {t('label.noData')}
      </div>
    );
  }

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
  const labelStep = Math.max(1, Math.ceil(56 / slotW));
  const barW = Math.min(34, Math.max(10, slotW * 0.56));
  const hovered = hoverIdx != null ? buckets[hoverIdx] : null;

  return (
    <div ref={containerRef} className="relative">
      <svg viewBox={`0 0 ${W} ${H}`} className="h-[210px] w-full" role="img" aria-label={t('ov.throughputTitle')}>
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
                fontSize={12}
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
          const showLabel = idx % labelStep === 0;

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
                  fontSize={12}
                >
                  {b.label}
                </text>
              )}
            </g>
          );
        })}
      </svg>
      <div className="mt-1 flex flex-wrap items-center justify-between gap-2 px-1 text-xs text-[var(--text-muted)]">
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2 w-2 rounded-sm bg-[#10b981]" />
            {t('ov.completed')}
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2 w-2 rounded-sm bg-[#f43f5e]" />
            {t('ov.failureSeries')}
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2 w-2 rounded-sm bg-[#f97316]" />
            {t('ov.activeSeries')}
          </span>
        </div>
        {hovered && (
          <span className="font-mono-code text-[var(--text-secondary)]">
            {hovered.label} · {hovered.completed} {t('ov.completed')} · {hovered.failed} {t('ov.failureSeries')} · {hovered.other} {t('ov.activeSeries')}
          </span>
        )}
      </div>
    </div>
  );
}
