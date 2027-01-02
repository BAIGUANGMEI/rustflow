import type {
  ActionSpec,
  Deployment,
  PullStep,
  Schedule,
  StateType,
  TriggerSpec,
} from '../types/api';
import { getActiveTimeZone, getTimeZoneOffsetLabel, resolveTimeZone } from './timezone';
import { stateNames } from '../i18n/zh';
import type { Lang } from '../i18n';

export type RunPhase = 'active' | 'upcoming' | 'past';

export interface RunPrimaryTime {
  kind: 'scheduled' | 'started' | 'ended' | 'created';
  iso: string | null;
}

const dateFormatterCache = new Map<string, Intl.DateTimeFormat>();

function getDateParts(d: Date, timeZone?: string): {
  year: string;
  month: string;
  day: string;
  hour: string;
  minute: string;
  second: string;
} {
  const resolved = resolveTimeZone(timeZone ?? getActiveTimeZone());
  let fmt = dateFormatterCache.get(resolved);
  if (!fmt) {
    fmt = new Intl.DateTimeFormat('en-CA', {
      timeZone: resolved,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hourCycle: 'h23',
    });
    dateFormatterCache.set(resolved, fmt);
  }
  const parts = fmt.formatToParts(d);
  const pick = (type: Intl.DateTimeFormatPartTypes) => parts.find((p) => p.type === type)?.value ?? '00';
  const rawHour = pick('hour');
  return {
    year: pick('year'),
    month: pick('month'),
    day: pick('day'),
    hour: rawHour === '24' ? '00' : rawHour,
    minute: pick('minute'),
    second: pick('second'),
  };
}

export function classifyRunPhase(stateType: StateType): RunPhase {
  if (stateType === 'running' || stateType === 'cancelling') return 'active';
  if (TERMINAL_STATES.has(stateType)) return 'past';
  return 'upcoming';
}

export function getRunPrimaryTime(run: {
  state_type: StateType;
  scheduled_start_time?: string | null;
  start_time?: string | null;
  end_time?: string | null;
  created_at?: string | null;
}): RunPrimaryTime {
  const phase = classifyRunPhase(run.state_type);
  if (run.state_type === 'paused' && run.start_time) return { kind: 'started', iso: run.start_time };
  if (phase === 'upcoming') {
    if (run.scheduled_start_time) return { kind: 'scheduled', iso: run.scheduled_start_time };
    return { kind: 'created', iso: run.created_at ?? null };
  }
  if (phase === 'active') {
    if (run.start_time) return { kind: 'started', iso: run.start_time };
    return { kind: 'created', iso: run.created_at ?? null };
  }
  if (run.end_time) return { kind: 'ended', iso: run.end_time };
  if (run.start_time) return { kind: 'started', iso: run.start_time };
  return { kind: 'created', iso: run.created_at ?? null };
}

export interface StateMeta {
  color: string;
  softBg: string;
  textColor: string;
  label: string;
  pulse?: boolean;
}

export const STATE_META: Record<StateType, StateMeta> = {
  scheduled: {
    color: '#38bdf8',
    softBg: 'var(--info-soft)',
    textColor: 'var(--info)',
    label: 'Scheduled',
  },
  pending: {
    color: '#818cf8',
    softBg: 'var(--violet-soft)',
    textColor: 'var(--violet)',
    label: 'Pending',
  },
  running: {
    color: '#f97316',
    softBg: 'var(--accent-soft)',
    textColor: 'var(--accent)',
    label: 'Running',
    pulse: true,
  },
  paused: {
    color: '#94a3b8',
    softBg: 'var(--neutral-soft)',
    textColor: 'var(--text-secondary)',
    label: 'Paused',
  },
  awaiting_retry: {
    color: '#f59e0b',
    softBg: 'var(--warn-soft)',
    textColor: 'var(--warn)',
    label: 'AwaitingRetry',
  },
  awaiting_concurrency_slot: {
    color: '#eab308',
    softBg: 'var(--warn-soft)',
    textColor: 'var(--warn)',
    label: 'AwaitingSlot',
  },
  cancelling: {
    color: '#fb7185',
    softBg: 'var(--bad-soft)',
    textColor: 'var(--bad)',
    label: 'Cancelling',
    pulse: true,
  },
  completed: {
    color: '#10b981',
    softBg: 'var(--ok-soft)',
    textColor: 'var(--ok)',
    label: 'Completed',
  },
  failed: {
    color: '#f43f5e',
    softBg: 'var(--bad-soft)',
    textColor: 'var(--bad)',
    label: 'Failed',
  },
  crashed: {
    color: '#e11d48',
    softBg: 'var(--bad-soft)',
    textColor: 'var(--bad)',
    label: 'Crashed',
  },
  cancelled: {
    color: '#64748b',
    softBg: 'var(--neutral-soft)',
    textColor: 'var(--text-muted)',
    label: 'Cancelled',
  },
};

export const TERMINAL_STATES = new Set<StateType>([
  'completed',
  'failed',
  'crashed',
  'cancelled',
]);

export const RUN_FILTER_STATES: Array<StateType | ''> = [
  '',
  'running',
  'cancelling',
  'scheduled',
  'pending',
  'paused',
  'awaiting_retry',
  'awaiting_concurrency_slot',
  'completed',
  'failed',
  'crashed',
  'cancelled',
];

export function stateMeta(st: string | null | undefined, lang: Lang = 'en'): StateMeta {
  if (st && Object.hasOwn(STATE_META, st)) {
    const key = st as StateType;
    const meta = STATE_META[key];
    return lang === 'zh' ? { ...meta, label: stateNames[key] } : meta;
  }
  return {
    color: '#94a3b8',
    softBg: 'var(--neutral-soft)',
    textColor: 'var(--text-secondary)',
    label: st || (lang === 'zh' ? '未知' : 'Unknown'),
  };
}

export function shortId(id: string | null | undefined): string {
  if (!id) return '—';
  return id.length > 10 ? `${id.slice(0, 8)}…` : id;
}

export function formatDurationMs(ms: number | null | undefined): string {
  if (ms == null || Number.isNaN(ms) || ms < 0) return '—';
  if (ms < 1000) return `${Math.round(ms)}ms`;
  if (ms < 60000) return `${(ms / 1000).toFixed(ms < 10000 ? 2 : 1)}s`;
  const mins = Math.floor(ms / 60000);
  const secs = Math.floor((ms % 60000) / 1000);
  if (mins < 60) return `${mins}m ${secs}s`;
  const hrs = Math.floor(mins / 60);
  return `${hrs}h ${mins % 60}m`;
}

export function runDurationMs(
  r: {
    start_time?: string | null;
    end_time?: string | null;
    state_type: StateType;
  },
  nowMs: number = Date.now()
): number | null {
  if (!r.start_time) return null;
  const start = Date.parse(r.start_time);
  if (Number.isNaN(start)) return null;
  const end = r.end_time
    ? Date.parse(r.end_time)
    : TERMINAL_STATES.has(r.state_type)
      ? null
      : nowMs;
  if (end == null || Number.isNaN(end)) return null;
  return Math.max(0, end - start);
}

export function formatRelTime(
  iso: string | null | undefined,
  lang: 'en' | 'zh' = 'en',
  nowMs: number = Date.now()
): string {
  if (!iso) return '—';
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) return iso;
  const diff = Math.round((nowMs - ts) / 1000);
  if (diff < -1) {
    const ahead = Math.abs(diff);
    if (ahead < 60) return lang === 'zh' ? `${ahead}秒后` : `in ${ahead}s`;
    if (ahead < 3600) return lang === 'zh' ? `${Math.floor(ahead / 60)}分钟后` : `in ${Math.floor(ahead / 60)}m`;
    if (ahead < 86400) return lang === 'zh' ? `${Math.floor(ahead / 3600)}小时后` : `in ${Math.floor(ahead / 3600)}h`;
    return lang === 'zh' ? `${Math.floor(ahead / 86400)}天后` : `in ${Math.floor(ahead / 86400)}d`;
  }
  if (diff < 5) return lang === 'zh' ? '刚刚' : 'just now';
  if (diff < 60) return lang === 'zh' ? `${diff}秒前` : `${diff}s ago`;
  if (diff < 3600) return lang === 'zh' ? `${Math.floor(diff / 60)}分钟前` : `${Math.floor(diff / 60)}m ago`;
  if (diff < 86400) return lang === 'zh' ? `${Math.floor(diff / 3600)}小时前` : `${Math.floor(diff / 3600)}h ago`;
  return lang === 'zh' ? `${Math.floor(diff / 86400)}天前` : `${Math.floor(diff / 86400)}d ago`;
}

export function formatIsoShort(iso: string | null | undefined, timeZone?: string): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  const p = getDateParts(d, timeZone);
  return `${p.year}-${p.month}-${p.day} ${p.hour}:${p.minute}:${p.second}`;
}

export function formatIsoWithOffset(iso: string | null | undefined, timeZone?: string): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  const resolved = resolveTimeZone(timeZone ?? getActiveTimeZone());
  const p = getDateParts(d, resolved);
  const offset = getTimeZoneOffsetLabel(resolved, d);
  return `${p.year}-${p.month}-${p.day} ${p.hour}:${p.minute}:${p.second} ${offset}`;
}

export function formatDateShort(iso: string | null | undefined, timeZone?: string): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  const p = getDateParts(d, timeZone);
  return `${p.month}-${p.day} ${p.hour}:${p.minute}:${p.second}`;
}

export function formatTimestampOrBuiltin(
  iso: string | null | undefined,
  builtinLabel = 'Built-in',
  timeZone?: string
): string {
  if (!iso) return '—';
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) return iso;
  if (ts <= 86400_000) return builtinLabel;
  return formatIsoShort(iso, timeZone);
}

export function formatClock(iso: string | null | undefined, timeZone?: string): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  const p = getDateParts(d, timeZone);
  const ms = String(d.getMilliseconds()).padStart(3, '0');
  return `${p.hour}:${p.minute}:${p.second}.${ms}`;
}

export function formatChartTick(ts: number, window: string, timeZone?: string): string {
  const d = new Date(ts);
  if (Number.isNaN(d.getTime())) return String(ts);
  const p = getDateParts(d, timeZone);
  if (window === '7d' || window === 'all') return `${p.month}-${p.day}`;
  return `${p.hour}:${p.minute}`;
}

export function effectiveSchedules(dep: Deployment): Schedule[] {
  if (Array.isArray(dep.schedules) && dep.schedules.length > 0) return dep.schedules;
  return dep.schedule ? [dep.schedule] : [];
}

export function formatScheduleLabel(sched: Schedule): string {
  if (sched.kind === 'cron') return `cron: ${sched.expression} (${sched.timezone || 'UTC'})`;
  if (sched.kind === 'interval') return `every ${sched.seconds}s`;
  return `rrule: ${sched.rrule}`;
}

export function formatPullStepBadge(step: PullStep): string {
  if (step.kind === 'git_clone') return `git:${step.branch || step.commit?.slice(0, 7) || 'HEAD'}`;
  if (step.kind === 's3_pull') return `s3:${step.bucket || step.s3_bucket_block || 'bucket'}`;
  if (step.kind === 'http_archive') return 'http_archive';
  return `cwd:${step.directory}`;
}

export function summarizeTrigger(spec: TriggerSpec | null | undefined): string {
  if (!spec) return '—';
  if (spec.kind === 'reactive') {
    const parts = [
      spec.event_name_prefix,
      `≥ ${spec.threshold ?? 1}`,
      `in ${formatDurationMs(spec.within_ms)}`,
    ];
    if (spec.resource_kind) parts.push(`kind=${spec.resource_kind}`);
    if (spec.group_by_resource) parts.push('group_by=resource');
    return parts.join(' · ');
  }
  const parts = [
    `after ${spec.after_event_prefix}`,
    `expect ${spec.expect_event_prefix}`,
    `within ${formatDurationMs(spec.within_ms)}`,
  ];
  if (spec.resource_kind) parts.push(`kind=${spec.resource_kind}`);
  return parts.join(' · ');
}

export function summarizeAction(act: ActionSpec, depNameById?: Map<string, string>): string {
  if (act.kind === 'trigger_deployment') {
    const label = depNameById?.get(act.deployment_id) ?? shortId(act.deployment_id);
    return `trigger_deployment (${label})`;
  }
  if (act.kind === 'cancel_flow_run') {
    return `cancel_flow_run${act.reason ? `: ${act.reason}` : ''}`;
  }
  if (act.kind === 'webhook') {
    return `webhook → ${act.url}`;
  }
  return `log_alert [${act.level}]: ${act.message}`;
}
