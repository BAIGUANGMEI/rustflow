import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { WorkbenchProvider, useWorkbench } from '../context/WorkbenchContext';
import { I18nProvider } from '../i18n';
import { ToastStack } from '../components/ui/Primitives';
import { api, EMPTY_AUTH, setApiClientAuth, setOnUnauthorized } from '../lib/api';
import { VariablesView } from '../views/VariablesView';
import { FlowRunsView } from '../views/FlowRunsView';

beforeEach(() => {
  sessionStorage.clear();
  localStorage.clear();
  localStorage.setItem('rf_workspace_pref', 'alpha');
  window.history.replaceState(null, '', '#variables');
  vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
    const path = String(input);
    const workspace = new Headers(init?.headers).get('X-Rustflow-Workspace');
    if (path.includes('/events/stream')) {
      return new Promise<Response>((_, reject) => {
        init?.signal?.addEventListener('abort', () => reject(new DOMException('Aborted', 'AbortError')));
      });
    }
    if (path.includes('/variables')) {
      const variable = { key: 'token', description: `workspace ${workspace}`, is_secret: true, updated_at: '' };
      return Response.json(path.endsWith('/token')
        ? { variable: { ...variable, value: `sample-${workspace}` } }
        : { variables: [{ ...variable, value: '********' }] });
    }
    if (path.includes('/flow-runs?')) {
      const flow_runs = ['one', 'two'].map((id) => ({
        id, name: id, flow_id: 'flow', state_type: 'running', state_name: 'Running', created_at: '',
      }));
      return Response.json({ flow_runs });
    }
    return Response.json({ events: [], flows: [], work_pools: [], deployments: [] });
  });
});

afterEach(() => {
  vi.restoreAllMocks();
  setOnUnauthorized(null);
  setApiClientAuth(EMPTY_AUTH);
  sessionStorage.clear();
  localStorage.clear();
  window.history.replaceState(null, '', '/');
});

function Switcher({ showRuns }: { showRuns: boolean }) {
  const { auth, setAuth, openRunDrawer, drawerRunId, navigate, runsPreset } = useWorkbench();
  return <>
    <button onClick={() => setAuth({ ...auth, workspace: 'beta' })}>Switch workspace</button>
    <button onClick={() => setAuth({ ...auth, mode: 'bearer', apiKey: 'sample-key' })}>Switch user</button>
    <button onClick={() => {
      navigate('runs', { runsPreset: { flow_id: 'previous-flow' } });
      openRunDrawer('previous-run');
    }}>Inspect run</button>
    <span>{drawerRunId}</span><span>{runsPreset?.flow_id}</span>
    {showRuns ? <FlowRunsView /> : <VariablesView />}
  </>;
}

it('releases toast timers on dismissal, eviction, workspace changes and unmount', () => {
  function Notices() {
    const { toast, setAuth, auth } = useWorkbench();
    return <>
      <button onClick={() => toast('one')}>Add one</button>
      <button onClick={() => toast('two')}>Add two</button>
      <button onClick={() => { for (let i = 0; i < 8; i++) toast(`item ${i}`); }}>Add many</button>
      <button onClick={() => setAuth({ ...auth, workspace: 'beta' })}>Switch</button>
      <ToastStack />
    </>;
  }
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
  try {
    const { unmount } = render(
      <QueryClientProvider client={new QueryClient()}>
        <WorkbenchProvider><Notices /></WorkbenchProvider>
      </QueryClientProvider>
    );
    // Drain zero-delay history and query notifications before counting active timers.
    act(() => vi.advanceTimersByTime(0));
    const baseline = vi.getTimerCount();
    fireEvent.click(screen.getByText('Add one'));
    act(() => vi.advanceTimersByTime(3000));
    fireEvent.click(screen.getByText('Add two'));
    act(() => vi.advanceTimersByTime(400));
    expect(screen.queryByText('one')).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'two' }));
    expect(vi.getTimerCount()).toBe(baseline);
    fireEvent.click(screen.getByText('Add many'));
    expect(screen.getAllByText(/^item /)).toHaveLength(5);
    expect(vi.getTimerCount()).toBe(baseline + 5);
    fireEvent.click(screen.getByText('Switch'));
    act(() => vi.advanceTimersByTime(0));
    expect(vi.getTimerCount()).toBe(baseline);
    fireEvent.click(screen.getByText('Add one'));
    expect(vi.getTimerCount()).toBe(baseline + 1);
    unmount();
    expect(vi.getTimerCount()).toBe(0);
  } finally {
    vi.useRealTimers();
  }
});

function renderWorkspace(showRuns = false) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={client}>
      <I18nProvider>
        <WorkbenchProvider><Switcher showRuns={showRuns} /></WorkbenchProvider>
      </I18nProvider>
    </QueryClientProvider>
  );
}

it.each(['workspace', 'user'])('forgets revealed values and open editors on a %s switch', async (change) => {
  renderWorkspace();
  fireEvent.click(await screen.findByRole('button', { name: 'Reveal' }));
  expect(await screen.findByText('sample-alpha')).toBeInTheDocument();
  fireEvent.click(screen.getByRole('button', { name: 'Edit' }));
  expect(screen.getByRole('dialog')).toBeInTheDocument();
  fireEvent.click(screen.getByText(`Switch ${change}`));
  const next = change === 'workspace' ? 'beta' : 'alpha';
  expect(await screen.findByText(`workspace ${next}`)).toBeInTheDocument();
  expect(screen.queryAllByText('sample-alpha')).toHaveLength(0);
  expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  fireEvent.click(await screen.findByRole('button', { name: 'Reveal' }));
  expect(await screen.findByText(`sample-${next}`)).toBeInTheDocument();
});

it('drops the previous workspace run selection and preset from state and URL', async () => {
  renderWorkspace();
  await screen.findByText('workspace alpha');
  fireEvent.click(screen.getByText('Inspect run'));
  expect(window.location.hash).toBe('#runs/previous-run?flow_id=previous-flow');
  fireEvent.click(screen.getByText('Switch workspace'));
  await screen.findByText('workspace beta');
  expect(screen.queryByText('previous-run')).not.toBeInTheDocument();
  expect(screen.queryByText('previous-flow')).not.toBeInTheDocument();
  expect(window.location.hash).toBe('#runs');
});

it.each([200, 401])('discards a late HTTP %i after reconnecting', async (status) => {
  const prompt = vi.fn();
  setOnUnauthorized(prompt);
  setApiClientAuth({ ...EMPTY_AUTH, workspace: 'alpha' });
  let finish!: (response: Response) => void;
  const pending = new Promise<Response>((resolve) => { finish = resolve; });
  // A response may already be buffered when the connection is closed.
  vi.mocked(fetch).mockImplementationOnce(() => pending);
  const read = api.getVariable('token');
  setApiClientAuth({ ...EMPTY_AUTH, workspace: 'beta' });
  finish(Response.json({ variable: { value: 'sample-alpha' } }, { status }));
  await expect(read).rejects.toMatchObject({ name: 'AbortError' });
  expect(prompt).not.toHaveBeenCalled();
  expect(vi.mocked(fetch).mock.calls[0][1]?.signal?.aborted).toBe(true);
  expect((await api.getVariable('token')).variable.value).toBe('sample-beta');
});

it('does not send the rest of a bulk operation under the next workspace', async () => {
  let finish!: () => void;
  const pending = new Promise<void>((resolve) => { finish = resolve; });
  const cancel = vi.spyOn(api, 'cancelFlowRun').mockImplementation(async () => {
    await pending;
    throw new DOMException('Aborted', 'AbortError');
  });
  renderWorkspace(true);
  fireEvent.click(await screen.findByLabelText('Select run one'));
  fireEvent.click(screen.getByLabelText('Select run two'));
  fireEvent.click(screen.getByRole('button', { name: /Cancel Selected/i }));
  fireEvent.click(screen.getByRole('button', { name: /Cancel Selected \(2\)/i }));
  await waitFor(() => expect(cancel).toHaveBeenCalledTimes(1));
  fireEvent.click(screen.getByText('Switch workspace'));
  await act(async () => {
    finish();
    await pending;
  });
  expect(cancel).toHaveBeenCalledTimes(1);
  expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
});
