import React, { useState } from 'react';
import type { FlowRun, TaskRun } from '../../types/api';
import { formatDurationMs, runDurationMs, stateMeta } from '../../lib/format';
import { useI18n } from '../../i18n';

export function TaskGanttChart({
  flowRun,
  taskRuns,
  onOpenTaskLogs,
}: {
  flowRun: FlowRun | null;
  taskRuns: TaskRun[];
  onOpenTaskLogs: (taskId: string) => void;
}) {
  const { t, lang } = useI18n();
  const [hovered, setHovered] = useState<TaskRun | null>(null);

  if (!taskRuns.length) {
    return (
      <div className="rounded-xl border border-[var(--border)] bg-[var(--surface-2)] py-10 text-center text-sm text-[var(--text-muted)]">
        {t('drawer.noTasks')}
      </div>
    );
  }

  const times: number[] = [];
  if (flowRun?.start_time) times.push(Date.parse(flowRun.start_time));
  if (flowRun?.end_time) times.push(Date.parse(flowRun.end_time));
  for (const tr of taskRuns) {
    if (tr.start_time) times.push(Date.parse(tr.start_time));
    if (tr.end_time) times.push(Date.parse(tr.end_time));
    if (tr.created_at) times.push(Date.parse(tr.created_at));
  }
  const minT = Math.min(...times);
  const maxT = Math.max(minT + 50, ...times);
  const span = Math.max(50, maxT - minT);

  const rowH = 34;
  const padT = 26;
  const padB = 12;
  const labelW = 190;
  const W = 740;
  const plotW = W - labelW - 24;
  const H = padT + taskRuns.length * rowH + padB;

  return (
    <div className="relative overflow-x-auto rounded-xl border border-[var(--border)] bg-[var(--surface-2)] p-3">
      <svg viewBox={`0 0 ${W} ${H}`} className="w-full min-w-[540px]" role="img" aria-label="Task execution Gantt timeline">
        {[0, 0.25, 0.5, 0.75, 1].map((frac, i) => {
          const x = labelW + plotW * frac;
          return (
            <React.Fragment key={i}>
              <line
                x1={x}
                y1={padT - 6}
                x2={x}
                y2={H - padB}
                stroke="var(--grid-line)"
                strokeDasharray={i === 0 ? undefined : '3 3'}
              />
              <text
                x={x}
                y={14}
                textAnchor={i === 0 ? 'start' : i === 4 ? 'end' : 'middle'}
                fill="var(--text-muted)"
                fontSize={10}
              >
                {i === 0 ? '0ms' : `+${formatDurationMs(span * frac)}`}
              </text>
            </React.Fragment>
          );
        })}

        {taskRuns.map((tr, idx) => {
          const y = padT + idx * rowH;
          const s = tr.start_time ? Date.parse(tr.start_time) : Date.parse(tr.created_at);
          const e = tr.end_time ? Date.parse(tr.end_time) : Math.min(maxT, s + Math.max(10, span * 0.08));
          const x = labelW + ((Math.max(minT, s) - minT) / span) * plotW;
          const w = Math.max(8, ((Math.max(e, s + 2) - Math.max(minT, s)) / span) * plotW);
          const m = stateMeta(tr.state_type);
          const label = tr.name.length > 24 ? `${tr.name.slice(0, 23)}…` : tr.name;
          const dur = runDurationMs(tr);
          const durText =
            dur != null ? formatDurationMs(dur) : tr.cache_key && tr.state_type === 'completed' ? 'cached' : '—';
          const textInside = x + w + 62 > W;
          return (
            <g
              key={tr.id}
              className="cursor-pointer"
              onClick={() => onOpenTaskLogs(tr.id)}
              onMouseEnter={() => setHovered(tr)}
              onMouseLeave={() => setHovered(null)}
            >
              <text x={4} y={y + 20} fill="var(--text)" fontSize={11.5} fontWeight={550}>
                {label}
              </text>
              <rect x={labelW} y={y + 7} width={plotW} height={18} rx={4} fill="var(--surface-3)" opacity={0.65} />
              <rect
                x={x}
                y={y + 7}
                width={Math.min(w, labelW + plotW - x)}
                height={18}
                rx={4}
                fill={m.color}
                opacity={0.92}
              />
              <text
                x={textInside ? x + 6 : Math.min(W - 8, x + w + 6)}
                y={y + 20}
                fill={textInside ? '#ffffff' : 'var(--text-secondary)'}
                fontSize={10}
              >
                {durText}
                {tr.attempt > 1 ? ` · ×${tr.attempt}` : ''}
              </text>
            </g>
          );
        })}
      </svg>

      {hovered && (
        <div className="pointer-events-none absolute right-3 top-2 rounded-lg border border-[var(--border-strong)] bg-[var(--surface)] px-2.5 py-1.5 text-xs shadow-[var(--shadow-md)]">
          <div className="font-semibold text-[var(--text)]">{hovered.name}</div>
          <div className="font-mono-code text-[var(--text-muted)]">
            {stateMeta(hovered.state_type, lang).label} · {lang === 'zh' ? `第 ${hovered.attempt} 次尝试 · 点击查看日志` : `attempt ${hovered.attempt} · click for logs`}
          </div>
        </div>
      )}
    </div>
  );
}
