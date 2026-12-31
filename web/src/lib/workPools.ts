import { useQuery } from '@tanstack/react-query';
import type { WorkPoolSummary } from '../types/api';
import { apiRequest } from './api';

const PAGE_SIZE = 500;

// Keep selectors independent of the template-bearing pages used for administration.
export async function loadPoolSummaries(signal: AbortSignal): Promise<WorkPoolSummary[]> {
  const pools = new Map<string, WorkPoolSummary>();
  for (let offset = 0; ; offset += PAGE_SIZE) {
    signal.throwIfAborted();
    const { work_pools } = await apiRequest<{ work_pools: WorkPoolSummary[] }>(
      `/api/v1/work-pools?summary=true&limit=${PAGE_SIZE}&offset=${offset}`,
      { signal }
    );
    const previousSize = pools.size;
    // Older servers also return the job template. Keep it out of this cache.
    for (const { id, name, pool_type, paused } of work_pools) {
      pools.set(id, { id, name, pool_type, paused });
    }
    if (work_pools.length < PAGE_SIZE) return Array.from(pools.values());
    if (previousSize === pools.size) throw new Error('The work pool list repeated a full page.');
  }
}

export function usePoolSummaries(enabled = true) {
  return useQuery({
    queryKey: ['work-pools', 'summaries'],
    queryFn: ({ signal }) => loadPoolSummaries(signal),
    enabled,
    staleTime: 20_000,
  });
}
