import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { I18nProvider } from '../i18n';
import { WaitsView } from '../views/WaitsView';

vi.mock('../context/WorkbenchContext', () => ({
  useWorkbench: () => ({
    authVersion: 1, refreshMs: 0, authModalOpen: false, resolvedTimeZone: 'UTC',
    auth: { mode: 'bearer' }, setAuthModalOpen: vi.fn(),
  }),
}));

const response = (data: unknown, status = 200) => new Response(JSON.stringify(data), { status });
const summary = { approvals: 21, timers: 0, signals: 0, ready_runs: 1, blocked_runs: 0, oldest_pending_ms: 10 };
const rows = Array.from({ length: 21 }, (_, i) => ({
  kind: 'approval', key: 'step-' + i, execution_id: 'flow:1', created_ms: 1, deadline_ms: null,
}));
const record = {
  spec: { kind: 'approval', version: 'v1', prompt: 'Review request' },
  created_ms: 1, deadline_ms: null, status: 'waiting',
};

function mount() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(<QueryClientProvider client={client}><I18nProvider><WaitsView /></I18nProvider></QueryClientProvider>);
}

afterEach(() => { vi.unstubAllGlobals(); });

it('paginates metadata, opens a single request and resets the cursor on filter changes', async () => {
  const get = vi.fn(async (url: string) => {
    if (url.endsWith('/summary')) return response(summary);
    if (url.includes('/flow%3A1/')) return response(record);
    return response({ waits: url.includes('after_key=') ? rows.slice(20) : rows });
  });
  vi.stubGlobal('fetch', get);
  mount();
  const first = await screen.findByText('step-0');
  expect(screen.queryByText('step-20')).toBeNull();
  expect(get.mock.calls.some(([url]) => url.includes('/flow%3A1/'))).toBe(false);
  fireEvent.click(first);
  expect(await screen.findByText('Review request')).toBeVisible();
  fireEvent.click(screen.getByText('Back to waits'));
  fireEvent.click(screen.getByText('Next'));
  expect(await screen.findByText('step-20')).toBeVisible();
  expect(get.mock.calls.at(-1)?.[0]).toContain('after_execution=flow%3A1&after_key=step-19');
  fireEvent.click(screen.getByRole('button', { name: /Approval 21/ }));
  await waitFor(() => expect(get.mock.calls.at(-1)?.[0]).toMatch(/\?limit=21&kind=approval$/));
});

it('explains operator access without presenting an empty queue', async () => {
  vi.stubGlobal('fetch', async () => response({ error: 'forbidden' }, 403));
  mount();
  expect(await screen.findByRole('alert')).toHaveTextContent('operator');
  expect(screen.queryByText(/No pending waits/)).toBeNull();
});
