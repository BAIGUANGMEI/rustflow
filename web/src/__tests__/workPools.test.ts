import { afterEach, expect, it, vi } from 'vitest';
import { loadPoolSummaries } from '../lib/workPools';

afterEach(() => vi.restoreAllMocks());

function pool(i: number) {
  return { id: String(i), name: 'pool-' + i, pool_type: 'process', paused: false };
}

it('loads all summary pages, drops templates from old servers and de-duplicates overlapping rows', async () => {
  const requests: URL[] = [];
  vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
    const url = new URL(String(input), 'http://localhost');
    requests.push(url);
    const offset = Number(url.searchParams.get('offset'));
    const limit = Number(url.searchParams.get('limit'));
    const work_pools = offset === 0
      ? Array.from({ length: limit }, (_, i) => ({ ...pool(i), base_job_template: { env: {} } }))
      : [pool(offset - 1), pool(offset)];
    return Response.json({ work_pools });
  });
  const result = await loadPoolSummaries(new AbortController().signal);
  expect(requests).toHaveLength(2);
  const size = Number(requests[0].searchParams.get('limit'));
  expect(requests.map((r) => r.searchParams.get('summary'))).toEqual(['true', 'true']);
  expect(requests.map((r) => Number(r.searchParams.get('offset')))).toEqual([0, size]);
  expect(result).toHaveLength(size + 1);
  expect(result[0]).toEqual(pool(0));
  expect(result.at(-1)).toEqual(pool(size));
});

it('stops when a server ignores the offset', async () => {
  const fetch = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
    const limit = Number(new URL(String(input), 'http://localhost').searchParams.get('limit'));
    return Response.json({ work_pools: Array.from({ length: limit }, (_, i) => pool(i)) });
  });
  await expect(loadPoolSummaries(new AbortController().signal)).rejects.toThrow('repeated');
  expect(fetch).toHaveBeenCalledTimes(2);
});

it('cancels the list without sending further requests', async () => {
  const abort = new AbortController();
  const fetch = vi.spyOn(globalThis, 'fetch').mockImplementation(async () => {
    abort.abort();
    return Response.json({ work_pools: [] });
  });
  await expect(loadPoolSummaries(abort.signal)).rejects.toMatchObject({ name: 'AbortError' });
  expect(fetch).toHaveBeenCalledTimes(1);
});
