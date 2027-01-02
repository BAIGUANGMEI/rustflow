import { useEffect, useState } from 'react';
import type { FlowRunsQueryParams, StateType } from '../types/api';
import { RUN_FILTER_STATES } from './format';

export type RunsNavPreset = Omit<FlowRunsQueryParams, 'state_types' | 'root_flow_run_id'> & {
  view?: 'flat' | 'grouped';
};

export function readRunSearch(hash: string): RunsNavPreset {
  const params = new URLSearchParams(hash.split('?')[1] ?? '');
  const filters: RunsNavPreset = {};
  const state = params.get('state_type') as StateType | null;
  const phase = params.get('phase');
  if (state && RUN_FILTER_STATES.includes(state)) filters.state_type = state;
  else if (phase === 'active' || phase === 'upcoming' || phase === 'past') filters.phase = phase;
  for (const key of ['flow_id', 'deployment_id', 'work_pool_id', 'work_queue_id'] as const) {
    const id = params.get(key);
    if (id && /^[\w-]{1,64}$/.test(id)) filters[key] = id;
  }
  const from = params.get('created_from');
  const before = params.get('created_before');
  if (from && before && Date.parse(from) <= Date.parse(before) && from !== before) {
    filters.created_from = from;
    filters.created_before = before;
  }
  if (params.get('view') === 'flat') filters.view = 'flat';
  const q = params.get('q')?.trim().slice(0, 256);
  if (q) filters.q = q;
  const limit = Number(params.get('limit'));
  if ([25, 50, 100].includes(limit)) filters.limit = limit;
  const offset = Number(params.get('offset'));
  if (offset > 0 && offset <= 0xffffffff && offset % (filters.limit ?? 50) === 0) filters.offset = offset;
  return filters;
}

export function runSearchSuffix(filters: RunsNavPreset) {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(filters)) {
    if (!value || (key === 'limit' && value === 50) || (key === 'view' && value === 'grouped')) continue;
    params.set(key, String(value));
  }
  return params.size ? `?${params}` : '';
}

export function useRunSearch(input: string) {
  const [query, setQuery] = useState(input.trim());
  useEffect(() => {
    const timer = window.setTimeout(() => setQuery(input.trim()), 250);
    return () => window.clearTimeout(timer);
  }, [input]);
  return query;
}
