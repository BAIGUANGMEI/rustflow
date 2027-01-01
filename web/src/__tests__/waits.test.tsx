import { suspendedWait } from '../lib/waits';
import { SuspendedWait } from '../components/SuspendedWait';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { I18nProvider } from '../i18n';
import { WaitsView } from '../views/WaitsView';

vi.mock('../context/WorkbenchContext', () => ({
  useWorkbench: () => ({
    authVersion: 1, refreshMs: 0, authModalOpen: false, resolvedTimeZone: 'UTC',
    auth: { mode: 'bearer' }, setAuthModalOpen: vi.fn(), toast: vi.fn(),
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
    if (url.endsWith('/whoami')) return response({ principal: { is_anonymous: true } });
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

function mockActions(post: (body: Record<string, unknown>) => Response, kind = 'approval') {
  let resolved = false;
  vi.stubGlobal('fetch', async (url: string, options: RequestInit) => {
    if (url.endsWith('/summary')) return response(summary);
    if (url.endsWith('/whoami')) return response({ principal: { role: 'operator', is_anonymous: false } });
    if (options.method === 'POST') {
      const result = post(JSON.parse(String(options.body)));
      resolved = result.ok || result.status === 409;
      return result;
    }
    if (url.includes('/flow%3A1/')) return response({
      ...record, spec: { ...record.spec, kind }, status: resolved ? 'approved' : 'waiting',
    });
    return response({ waits: resolved ? [] : [{ ...rows[0], kind }] });
  });
  mount();
}

it('requires confirmation and reuses the immutable request after a network failure', async () => {
  const bodies: Record<string, unknown>[] = [];
  mockActions((body) => {
    bodies.push(body);
    if (bodies.length === 1) throw new TypeError('lost response');
    return response({ ...record, status: 'approved' });
  });
  fireEvent.click(await screen.findByText('step-0'));
  fireEvent.click(await screen.findByText('Approve'));
  expect(bodies).toHaveLength(0);
  fireEvent.change(screen.getByRole('textbox'), { target: { value: 'Checked' } });
  fireEvent.click(screen.getByText('Confirm Approve'));
  const retry = await screen.findByText('Retry');
  expect(screen.getByRole('textbox')).toBeDisabled();
  fireEvent.click(retry);
  await screen.findByText(/· Approved/);
  expect(bodies).toHaveLength(2);
  expect(bodies[1]).toEqual(bodies[0]);
  expect(bodies[1]).toMatchObject({ approve: true, version: 'v1', comment: 'Checked', request_id: expect.any(String) });
});

it('validates a reason locally and reconciles a conflicting operator decision', async () => {
  const post = vi.fn(() => response({ error: 'stale' }, 409));
  mockActions(post);
  fireEvent.click(await screen.findByText('step-0'));
  fireEvent.click(await screen.findByText('Cancel wait'));
  fireEvent.click(screen.getByText('Confirm Cancel wait'));
  expect(screen.getByRole('alert')).toHaveTextContent('reason');
  expect(post).not.toHaveBeenCalled();
  fireEvent.change(screen.getByRole('textbox'), { target: { value: 'Stopped' } });
  fireEvent.click(screen.getByText('Confirm Cancel wait'));
  await screen.findByText(/· Approved/);
  expect(screen.queryByText('Cancel wait')).toBeNull();
  expect(post).toHaveBeenCalledTimes(1);
});

it('preserves falsy JSON and refuses a signal that would lose integer precision', async () => {
  const post = vi.fn(() => response({ ...record, status: 'signalled' }));
  mockActions(post, 'signal');
  fireEvent.click(await screen.findByText('step-0'));
  fireEvent.click(await screen.findByText('Send signal'));
  for (const value of ['{', '9007199254740993', '1e999']) {
    fireEvent.change(screen.getByRole('textbox'), { target: { value } });
    fireEvent.click(screen.getByText('Confirm Send signal'));
    expect(screen.getByRole('alert')).toBeVisible();
  }
  expect(post).not.toHaveBeenCalled();
  fireEvent.change(screen.getByRole('textbox'), { target: { value: 'false' } });
  fireEvent.click(screen.getByText('Confirm Send signal'));
  await waitFor(() => expect(post).toHaveBeenCalledWith(expect.objectContaining({ value: false })));
});

it('exposes only valid suspended root deployments and waits for deliberate inspection', async () => {
  const run = {
    state_type: 'paused' as const, parameters: { execution_id: 'flow:1' }, state_details: { rustflow_wait: 'step-0' },
    deployment_id: 'dep', work_pool_id: 'pool', parent_task_run_id: null,
  };
  const target = suspendedWait(run);
  expect(target).toEqual({ execution_id: 'flow:1', key: 'step-0' });
  expect(suspendedWait(null)).toBeNull();
  expect(suspendedWait({ ...run, state_type: 'cancelled' })).toBeNull();
  expect(suspendedWait({ ...run, parent_task_run_id: 'other' })).toBeNull();
  expect(suspendedWait({ ...run, deployment_id: null })).toBeNull();
  expect(suspendedWait({ ...run, parameters: { execution_id: '..' } })).toBeNull();
  expect(suspendedWait({ ...run, state_details: { rustflow_wait: '/invalid' } })).toBeNull();

  const get = vi.fn(async (url: string) =>
    response(url.includes('whoami') ? { principal: { is_anonymous: true } } : record));
  vi.stubGlobal('fetch', get);
  render(<QueryClientProvider client={new QueryClient()}><I18nProvider>
    <SuspendedWait target={target!} />
  </I18nProvider></QueryClientProvider>);
  expect(get).not.toHaveBeenCalled();
  fireEvent.click(screen.getByText('Inspect wait'));
  expect(await screen.findByText('Review request')).toBeVisible();
  expect(get.mock.calls[0][0]).toEqual('/api/v1/waits/flow%3A1/step-0');
  fireEvent.click(screen.getByText('Hide wait'));
  expect(screen.queryByText('Review request')).toBeNull();
});

it('looks up a resolved wait by both keys and never adds them to browser history', async () => {
  const url = location.href;
  const get = vi.fn(async (path: string) => {
    if (path.endsWith('/summary')) return response(summary);
    if (path.includes('/flow%3A1/')) return response({
      ...record, status: 'approved', outcome: { actor: 'reviewer', request_id: 'original', recorded_ms: 1234 },
    });
    return response({ waits: [] });
  });
  vi.stubGlobal('fetch', get);
  mount();
  fireEvent.click(screen.getByText('Find wait'));
  const execution = screen.getByLabelText('Execution ID');
  fireEvent.change(execution, { target: { value: '..' } });
  fireEvent.change(screen.getByLabelText('Wait key'), { target: { value: 'step-0' } });
  fireEvent.click(screen.getByText('Open wait'));
  expect(screen.getByRole('alert')).toBeVisible();
  expect(get.mock.calls).toHaveLength(2);
  fireEvent.change(execution, { target: { value: 'flow:1' } });
  fireEvent.click(screen.getByText('Open wait'));
  expect(await screen.findByText('original')).toBeVisible();
  expect(screen.getByText('reviewer')).toBeVisible();
  expect(screen.queryByText('Cancel wait')).toBeNull();
  expect(location.href).toEqual(url);
});
