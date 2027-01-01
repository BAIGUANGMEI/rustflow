import { apiRequest } from './api';

export type WaitKind = 'approval' | 'signal' | 'timer';
export type WaitTarget = { execution_id: string; key: string };
type Clock = { created_ms: number; deadline_ms: number | null };
export type WaitRow = WaitTarget & Clock & { kind: WaitKind };
export type WaitRecord = Clock & {
  spec: { kind: WaitKind; version: string; prompt?: string };
  status: 'waiting' | 'timed_out' | 'cancelled' | 'elapsed' | 'approved' | 'rejected' | 'signalled';
  outcome?: { actor: string; request_id: string; recorded_ms?: number };
};
export type WaitSummary = {
  approvals: number;
  signals: number;
  timers: number;
  ready_runs: number;
  blocked_runs: number;
  oldest_pending_ms: number;
};

export const pageSize = 20;
export const waitPath = (target: WaitTarget) =>
  '/api/v1/waits/' + encodeURIComponent(target.execution_id) + '/' + encodeURIComponent(target.key);

export function listWaits(kind: WaitKind | 'all', after: WaitTarget | undefined, signal: AbortSignal) {
  const params = new URLSearchParams({ limit: String(pageSize + 1) });
  if (kind !== 'all') params.set('kind', kind);
  if (after) {
    params.set('after_execution', after.execution_id);
    params.set('after_key', after.key);
  }
  return apiRequest<{ waits: WaitRow[] }>('/api/v1/waits?' + params, { signal });
}
