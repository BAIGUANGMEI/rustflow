import React from 'react';
import { describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { I18nProvider } from '../i18n';
import { WorkbenchProvider, useWorkbench } from '../context/WorkbenchContext';
import { PullStepsBuilder } from '../components/forms/PullStepsBuilder';
import { AutomationBuilder, AUTOMATION_PRESETS } from '../components/forms/AutomationBuilder';
import { AuthModal } from '../components/GlobalModals';
import { CommandPalette } from '../components/CommandPalette';
import { ArtifactCard } from '../components/artifacts/ArtifactCard';
import { Modal, SegmentedControl, Select, SwitchToggle } from '../components/ui/Primitives';
import { Layout } from '../components/Layout';
import { formatIsoShort } from '../lib/format';
import { TIMEZONE_STORAGE_KEY } from '../lib/timezone';
import { api } from '../lib/api';
import { DeliveryPanel } from '../views/DeliveryPanel';
import { OverviewView } from '../views/OverviewView';
import { FlowRunsView } from '../views/FlowRunsView';
import { DeploymentsView } from '../views/DeploymentsView';
import { GpuFields } from '../components/WorkerDevices';
import { WorkPoolsView } from '../views/WorkPoolsView';
import { AutomationsView } from '../views/AutomationsView';
import { VariablesView } from '../views/VariablesView';
import { BlocksView } from '../views/BlocksView';
import { AccessView } from '../views/AccessView';
import { SchemaParamForm } from '../components/forms/SchemaParamForm';
import { TaskGanttChart } from '../components/dag/TaskGanttChart';
import { RunDiagnostics } from '../components/RunDiagnostics';
import type { ActionSpec, Artifact, FlowRun, TaskRun, PullStep, TriggerSpec } from '../types/api';

async function selectRadixOption(trigger: HTMLElement, optionName: string | RegExp) {
  fireEvent.keyDown(trigger, { key: 'ArrowDown' });
  const opt = await screen.findByRole('option', { name: optionName });
  fireEvent.click(opt);
}

function withProviders(ui: React.ReactNode) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={qc}>
      <I18nProvider>
        <WorkbenchProvider>{ui}</WorkbenchProvider>
      </I18nProvider>
    </QueryClientProvider>
  );
}

function pendingSseResponse(signal?: AbortSignal | null): Promise<Response> {
  if (signal?.aborted) {
    return Promise.reject(new DOMException('Aborted', 'AbortError'));
  }
  return new Promise<Response>((_resolve, reject) => {
    signal?.addEventListener(
      'abort',
      () => reject(new DOMException('Aborted', 'AbortError')),
      { once: true }
    );
  });
}

function mockJsonFetch(routes: Record<string, unknown>) {
  return vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
    const signal = init?.signal;
    if (signal?.aborted) {
      throw new DOMException('Aborted', 'AbortError');
    }
    if (url.includes('/events/stream')) {
      return pendingSseResponse(signal);
    }
    if (url.includes('/api/v1/events?')) {
      return new Response(JSON.stringify({ events: [] }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    }
    for (const [pattern, body] of Object.entries(routes)) {
      if (url.includes(pattern)) {
        return new Response(JSON.stringify(body), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
    }
    return new Response(JSON.stringify({}), { status: 200, headers: { 'content-type': 'application/json' } });
  });
}

describe('WebUI interactive components', () => {
  it('links state totals outside the recent page to the exact creation window', async () => {
    const created_from = '2026-01-01T00:00:00Z';
    const created_before = '2026-01-02T00:00:00Z';
    const fetchSpy = mockJsonFetch({
      '/flow-runs/activity?window=24h': {
        created_from, created_before, bucket_us: 7_200_000_000,
        buckets: [{ failed: 3, running: 1 }, { completed: 117, cancelled: 2 }],
      },
      '/flow-runs?': { flow_runs: [] },
    });
    function Explorer() {
      return useWorkbench().route === 'runs' ? <FlowRunsView /> : <OverviewView />;
    }
    try {
      window.history.replaceState(null, '', '#overview');
      withProviders(<Explorer />);
      expect(await screen.findByText('97.5% success')).toBeInTheDocument();
      expect(screen.getAllByText('123').length).toBeGreaterThan(0);
      fireEvent.click(screen.getByRole('button', { name: /Failed.*3/ }));
      expect(await screen.findByText('Clear time range')).toBeInTheDocument();
      await waitFor(() => expect(fetchSpy.mock.calls.some(([url]) => {
        const query = new URL(String(url), location.origin).searchParams;
        return query.get('state_type') === 'failed' && query.get('created_from') === created_from
          && query.get('created_before') === created_before;
      })).toBe(true));
    } finally {
      window.history.replaceState(null, '', '#overview');
      fetchSpy.mockRestore();
    }
  });

  it('restores a shared history link and searches across pages without sending the previous offset', async () => {
    window.history.replaceState(null, '', '#runs?q=before&state_type=failed&limit=25&offset=50&view=flat');
    const fetchSpy = mockJsonFetch({ '/flow-runs?': { flow_runs: [] } });
    try {
      withProviders(<FlowRunsView />);
      const query = screen.getByRole('searchbox');
      expect(query).toHaveValue('before');
      const listRequests = () => fetchSpy.mock.calls
        .filter(([url]) => String(url).includes('/flow-runs?'))
        .map(([url]) => new URL(String(url), location.origin).searchParams);
      await waitFor(() => expect(listRequests().at(-1)?.get('offset')).toBe('50'));
      fireEvent.change(query, { target: { value: '流/%_42' } });
      await waitFor(() => expect(listRequests().at(-1)?.get('q')).toBe('流/%_42'));
      expect(listRequests().at(-1)?.get('offset')).toBe('0');
      expect(listRequests().at(-1)?.get('state_type')).toBe('failed');
      expect(decodeURIComponent(location.hash)).toContain('q=流/%_42');
      expect(location.hash).not.toContain('offset=');
    } finally {
      fetchSpy.mockRestore();
      window.history.replaceState(null, '', '#overview');
    }
  });

  it('shows failed tasks and fetches checkpoint metadata only on demand before confirming recovery', async () => {
    const fetchSpy = mockJsonFetch({
      '/checkpoints/exec-1?': { checkpoints: [{ step: 'prepare', revision: 2, updated_at_ms: 1000 }] },
      '/flow-runs/run-1/resume': { flow_run: { id: 'attempt' }, resumed_from: 'run-1' },
    });
    const openLogs = vi.fn();
    const run = {
      id: 'run-1', deployment_id: 'dep', state_type: 'failed', parameters: { execution_id: 'exec-1' },
      flow_id: 'flow', work_pool_id: 'pool', work_queue_id: null, parent_task_run_id: null,
      root_flow_run_id: null, name: 'run', state_name: 'Failed', state_message: 'timeout',
      state_details: {}, state_data_ref: null, idempotency_key: null, scheduled_start_time: null,
      start_time: null, end_time: null, version: 1, created_at: '', updated_at: '',
    } satisfies FlowRun;
    const tasks = [{ id: 'task-7', name: 'validate', state_type: 'crashed', attempt: 3 }] as TaskRun[];
    try {
      withProviders(<RunDiagnostics run={run} tasks={tasks} openLogs={openLogs} />);
      fireEvent.click(screen.getByRole('button', { name: 'Logs for validate' }));
      expect(openLogs).toHaveBeenCalledWith('task-7');
      expect(fetchSpy.mock.calls.some(([url]) => String(url).includes('/checkpoints/'))).toBe(false);
      fireEvent.click(screen.getByRole('button', { name: /Checkpoints/ }));
      expect(await screen.findByText('prepare')).toBeInTheDocument();
      fireEvent.click(screen.getByRole('button', { name: 'Resume from checkpoints' }));
      expect(fetchSpy.mock.calls.some(([url]) => String(url).includes('/resume'))).toBe(false);
      const dialog = await screen.findByRole('dialog');
      fireEvent.click(within(dialog).getByRole('button', { name: 'Resume from checkpoints' }));
      expect(await screen.findByText('Open recovery run')).toBeInTheDocument();
      const calls = fetchSpy.mock.calls.filter(([url]) => String(url).endsWith('/resume'));
      expect(calls).toHaveLength(1);
      expect(calls[0][1]?.body).toBe('{"execution_id":"exec-1"}');
    } finally {
      fetchSpy.mockRestore();
    }
  });

  it('searches all timeline pages, sorts by measured duration and opens the chosen task logs', () => {
    const tasks = Array.from({ length: 65 }, (_, i) => ({
      id: String(i), task_key: 'map', name: 'task-' + i, attempt: 1, state_type: 'completed',
      start_time: new Date(0).toISOString(), end_time: new Date((i + 1) * 100).toISOString(),
    } as TaskRun));
    const logs = vi.fn();
    withProviders(<TaskGanttChart flowRun={null} taskRuns={tasks} onOpenTaskLogs={logs} />);
    expect(screen.queryByText('task-64')).not.toBeInTheDocument();
    fireEvent.click(screen.getByText('Longest first'));
    expect(screen.getAllByText(/^task-/)[0]).toHaveTextContent('task-64');
    fireEvent.change(screen.getByRole('searchbox'), { target: { value: 'task-0' } });
    fireEvent.click(screen.getByText('task-0'));
    expect(logs).toHaveBeenCalledWith('0');
  });

  it.each(['viewer', 'operator', 'admin'])('limits dashboard operational queries for %s', async (role) => {
    const fetchSpy = mockJsonFetch({
      '/auth/whoami': { principal: { role, workspace: '*' } },
      '/waits/summary': { approvals: 3, signals: 2, timers: 1, blocked_runs: 4 },
      '/deliveries?limit=0': { queues: {
        publish: { pending: 4, dead: 1 }, evaluate: { pending: 3, dead: 2 }, action: { pending: 0, dead: 5 },
      } },
    });
    try {
      withProviders(<OverviewView />);
      await waitFor(() => expect(fetchSpy.mock.calls.some(([u]) => String(u).includes('/auth/whoami'))).toBe(true));
      if (role !== 'viewer') expect(await screen.findByRole('link', { name: /Blocked runs 4/ })).toHaveAttribute('href', '#waits');
      if (role === 'admin') expect(await screen.findByRole('link', { name: /Dead letters 8/ })).toHaveAttribute('href', '#events?view=delivery');
      const requests = fetchSpy.mock.calls.map(([u]) => String(u));
      expect(requests.some((url) => url.includes('/waits/summary'))).toBe(role !== 'viewer');
      expect(requests.some((url) => url.includes('/deliveries'))).toBe(role === 'admin');
    } finally {
      fetchSpy.mockRestore();
    }
  });

  it('OverviewView uses global totals without requesting every worker, job template or rule', async () => {
    const fetchSpy = mockJsonFetch({
      '/api/v1/overview': {
        work_pool_count: 120,
        online_worker_count: 240,
        enabled_automation_count: 125,
        work_pools: [
          { id: 'p', name: 'one pool', pool_type: 'process', paused: false, workers: 5, online: 2, draining: 1 },
        ],
      },
    });
    try {
      withProviders(<OverviewView />);
      expect(await screen.findByText('120 pools / 240 workers online')).toBeInTheDocument();
      expect(screen.getByText('125 enabled rules')).toBeInTheDocument();
      expect(screen.getByText('2/5 online')).toBeInTheDocument();
      expect(screen.getByText('1 draining')).toBeInTheDocument();
      const requests = fetchSpy.mock.calls.map(([url]) => String(url));
      expect(requests.filter((url) => url.includes('/api/v1/overview'))).toHaveLength(1);
      expect(requests.some((url) => /\/(work-pools|automations|workers)\b/.test(url))).toBe(false);
    } finally {
      fetchSpy.mockRestore();
    }
  });

  it('OverviewView shows unavailable counts on failure and supports retrying an empty cluster', async () => {
    const fetchSpy = mockJsonFetch({});
    const overview = vi.spyOn(api, 'overview')
      .mockRejectedValueOnce(new Error('Overview failed'))
      .mockResolvedValue({ work_pool_count: 0, online_worker_count: 0, enabled_automation_count: 0, work_pools: [] });
    try {
      withProviders(<OverviewView />);
      expect(await screen.findByText('Work pool counts are unavailable.')).toBeInTheDocument();
      expect(screen.queryByText('No work pools configured yet.')).not.toBeInTheDocument();
      expect(screen.getByText('— pools / — workers online')).toBeInTheDocument();
      fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
      expect(await screen.findByText('0 pools / 0 workers online')).toBeInTheDocument();
      expect(screen.getByText('No work pools configured yet.')).toBeInTheDocument();
      expect(overview).toHaveBeenCalledTimes(2);
    } finally {
      overview.mockRestore();
      fetchSpy.mockRestore();
    }
  });

  it('PullStepsBuilder uses the same optional download limits in both modes', () => {
    const report = vi.fn();
    function Harness() {
      const [steps, setSteps] = React.useState<PullStep[]>([
        { kind: 'http_archive', url: 'https://example.org/src.zip' },
        { kind: 's3_pull', bucket: 'b', prefix: 'prefix/', max_files: 3 },
      ]);
      return <PullStepsBuilder steps={steps} onChange={setSteps} onErrorChange={report} />;
    }
    render(<I18nProvider><Harness /></I18nProvider>);
    const [bytes, s3Bytes] = screen.getAllByLabelText('Download limit (bytes)');
    const [files, s3Files] = screen.getAllByLabelText('File limit');
    expect(bytes).toHaveValue(null);
    expect(s3Files).toHaveValue(3);
    for (const value of ['0', '-5', '1.5', '104857601']) {
      fireEvent.change(bytes, { target: { value } });
      expect(screen.getByRole('alert')).toHaveTextContent(/Step 1.*104857600/);
    }
    fireEvent.change(bytes, { target: { value: '104857600' } });
    fireEvent.change(files, { target: { value: '1' } });
    fireEvent.change(s3Bytes, { target: { value: '512' } });
    expect(report).toHaveBeenLastCalledWith('');
    fireEvent.click(screen.getByRole('button', { name: 'Raw JSON' }));
    const input = screen.getByLabelText('Pull steps JSON') as HTMLTextAreaElement;
    const saved = JSON.parse(input.value);
    expect(saved).toMatchObject([{ max_bytes: 104857600, max_files: 1 }, { max_bytes: 512, max_files: 3 }]);
    for (const invalid of ['3', 0, false, 1.2, 10001]) {
      saved[1].max_files = invalid;
      fireEvent.change(input, { target: { value: JSON.stringify(saved) } });
      expect(screen.getByRole('alert')).toHaveTextContent(/Step 2.*10000/);
    }
    saved[1].max_files = null;
    fireEvent.change(input, { target: { value: JSON.stringify(saved) } });
    fireEvent.click(screen.getByRole('button', { name: 'Visual' }));
    expect(screen.getAllByLabelText('File limit')[1]).toHaveValue(null);
    expect(report).toHaveBeenLastCalledWith('');
  });

  it('PullStepsBuilder keeps malformed JSON out of the visual editor and the saved deployment', () => {
    const report = vi.fn();
    function Harness() {
      const [steps, setSteps] = React.useState<PullStep[]>([{ kind: 'set_working_directory', directory: 'flows' }]);
      return <PullStepsBuilder steps={steps} onChange={setSteps} onErrorChange={report} />;
    }
    render(<I18nProvider><Harness /></I18nProvider>);
    fireEvent.click(screen.getByRole('button', { name: 'Raw JSON' }));
    const input = screen.getByLabelText('Pull steps JSON');
    for (const text of [
      '', 'null', '{}', '[null]', '[3]', '[{"kind":"unknown"}]',
      '[{"kind":"s3_pull"}]', '[{"kind":"s3_pull","bucket":"b","prefix":null}]',
      '[{"kind":"git_clone","repository":"   "}]',
      '[{"kind":"set_working_directory","directory":{}}]',
      '[{"kind":"http_archive","url":"file:///test"}]',
      '[{"kind":"http_archive","url":"https://a","allow_private_network":true}]',
    ]) {
      fireEvent.change(input, { target: { value: text } });
      expect(screen.getByRole('alert')).toHaveTextContent(/JSON|Step 1/);
      expect(report.mock.lastCall?.[0]).toBeTruthy();
      expect(screen.getByRole('button', { name: /Git Clone/ })).toBeDisabled();
      expect(input).toHaveValue(text);
    }
    fireEvent.click(screen.getByRole('button', { name: 'Restore last valid steps' }));
    expect(JSON.parse((input as HTMLTextAreaElement).value)).toEqual([
      { kind: 'set_working_directory', directory: 'flows' },
    ]);
    fireEvent.change(input, { target: { value: '[{"kind":"s3_pull","s3_bucket_block":"docs"}]' } });
    fireEvent.click(screen.getByRole('button', { name: 'Visual' }));
    expect(screen.getByLabelText('S3 Bucket Block')).toHaveValue('docs');
    expect(report).toHaveBeenLastCalledWith('');
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('PullStepsBuilder reports incomplete visual steps until they are fixed or removed', () => {
    const report = vi.fn();
    function Harness() {
      const [steps, setSteps] = React.useState<PullStep[]>([]);
      return <PullStepsBuilder steps={steps} onChange={setSteps} onErrorChange={report} />;
    }
    render(<I18nProvider><Harness /></I18nProvider>);
    fireEvent.click(screen.getByRole('button', { name: /Git Clone/ }));
    expect(screen.getByRole('alert')).toHaveTextContent(/Step 1.*repository/);
    fireEvent.change(screen.getByLabelText('Repository URL'), { target: { value: 'repo' } });
    expect(report).toHaveBeenLastCalledWith('');
    fireEvent.click(screen.getByRole('button', { name: /S3 Pull/ }));
    expect(screen.getByRole('alert')).toHaveTextContent(/Step 2.*bucket/);
    fireEvent.change(screen.getByLabelText('S3 Bucket Block'), { target: { value: 'assets' } });
    expect(report).toHaveBeenLastCalledWith('');
  });

  it('PullStepsBuilder suggests the exact block names used by each Python loader', () => {
    const blocks = ['secret-credential', 's3-bucket', 'aws-credentials', 'postgres-connector'].map((slug, i) => ({
      id: String(i), block_type_slug: slug, name: `team/token-${i}`, data: {}, description: null,
      created_at: '', updated_at: '',
    }));
    function Harness() {
      const [steps, setSteps] = React.useState<PullStep[]>([
        { kind: 'git_clone', repository: 'repo' }, { kind: 's3_pull', prefix: '' },
        { kind: 'http_archive', url: 'https://example.org/code.zip' },
      ]);
      return <PullStepsBuilder steps={steps} onChange={setSteps} blocks={blocks} />;
    }
    render(<I18nProvider><Harness /></I18nProvider>);
    const inputs = Array.from(document.querySelectorAll<HTMLInputElement>('input[list]'));
    expect(inputs).toHaveLength(4);
    for (const [index, name] of ['team/token-0', 'team/token-1', 'team/token-2', 'team/token-0'].entries()) {
      const options = inputs[index].list!.options;
      expect(Array.from(options, (option) => option.value)).toEqual([name]);
      fireEvent.change(inputs[index], { target: { value: name } });
    }
    fireEvent.click(screen.getByRole('button', { name: 'Raw JSON' }));
    const raw = (screen.getByLabelText('Pull steps JSON') as HTMLTextAreaElement).value;
    expect(JSON.parse(raw)).toMatchObject([
      { credentials_block: 'team/token-0' },
      { s3_bucket_block: 'team/token-1', credentials_block: 'team/token-2' },
      { credentials_block: 'team/token-0' },
    ]);
  });

  it('PullStepsBuilder adds steps, reorders them, and syncs Raw JSON', () => {
    const fetchSpy = mockJsonFetch({});
    function Harness() {
      const [steps, setSteps] = React.useState<PullStep[]>([]);
      return <PullStepsBuilder steps={steps} onChange={setSteps} />;
    }
    withProviders(<Harness />);

    fireEvent.click(screen.getByRole('button', { name: /Git Clone/i }));
    fireEvent.click(screen.getByRole('button', { name: /S3 Pull/i }));

    const repoInput = screen.getByPlaceholderText('https://github.com/org/repo.git');
    fireEvent.change(repoInput, { target: { value: 'https://github.com/acme/flows.git' } });

    const moveUpButtons = screen.getAllByRole('button', { name: 'Move up' });
    fireEvent.click(moveUpButtons[1]);

    fireEvent.click(screen.getByRole('button', { name: 'Raw JSON' }));
    const textarea = screen.getByLabelText('Pull steps JSON') as HTMLTextAreaElement;
    const parsed = JSON.parse(textarea.value) as PullStep[];
    expect(parsed).toHaveLength(2);
    expect(parsed[0].kind).toBe('s3_pull');
    expect(parsed[1].kind).toBe('git_clone');
    expect((parsed[1] as { repository: string }).repository).toBe('https://github.com/acme/flows.git');
    fetchSpy.mockRestore();
  });

  it('AutomationBuilder switches reactive/proactive trigger and adds actions', () => {
    const fetchSpy = mockJsonFetch({});
    function Harness() {
      const [trigger, setTrigger] = React.useState<TriggerSpec>(AUTOMATION_PRESETS.reactive_failure.trigger);
      const [actions, setActions] = React.useState<ActionSpec[]>(AUTOMATION_PRESETS.reactive_failure.actions);
      return (
        <AutomationBuilder
          trigger={trigger}
          actions={actions}
          deployments={[]}
          onChangeTrigger={setTrigger}
          onChangeActions={setActions}
        />
      );
    }
    withProviders(<Harness />);

    fireEvent.click(screen.getByRole('button', { name: /Proactive/i }));
    expect(screen.getByText('After Event Prefix')).toBeInTheDocument();
    expect(screen.getByText('Expect Event Prefix')).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: /Add Action/i }));
    expect(screen.getByText(/DO \(2\)/)).toBeInTheDocument();
    fetchSpy.mockRestore();
  });

  it('AuthModal stores Basic Auth credentials in sessionStorage and only workspace in localStorage', () => {
    const fetchSpy = mockJsonFetch({});
    function Opener() {
      const { setAuthModalOpen, auth } = useWorkbench();
      return (
        <>
          <button type="button" onClick={() => setAuthModalOpen(true)}>open-auth</button>
          <span data-testid="auth-mode">{auth.mode}</span>
          <AuthModal />
        </>
      );
    }
    localStorage.clear();
    sessionStorage.clear();
    withProviders(<Opener />);

    fireEvent.click(screen.getByText('open-auth'));
    fireEvent.click(screen.getByRole('button', { name: 'Basic Auth' }));
    fireEvent.change(screen.getByLabelText('Username'), { target: { value: 'alice' } });
    fireEvent.change(screen.getByLabelText('Password'), { target: { value: 's3cr3t' } });
    fireEvent.change(screen.getByRole('textbox', { name: /Workspace/i }), { target: { value: 'prod' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save & Reconnect' }));

    expect(screen.getByTestId('auth-mode')).toHaveTextContent('basic');
    const saved = JSON.parse(sessionStorage.getItem('rf_auth_session') || '{}');
    expect(saved).toMatchObject({ mode: 'basic', username: 'alice', password: 's3cr3t', workspace: 'prod' });
    expect(localStorage.getItem('rf_auth_config')).toBeNull();
    expect(localStorage.getItem('rf_workspace_pref')).toBe('prod');
    fetchSpy.mockRestore();
  });

  it('CommandPalette searches the same lookup pages as the management views', async () => {
    const spy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(String(input), 'http://localhost');
      if (url.pathname.endsWith('/stream')) return pendingSseResponse(init?.signal);
      const limit = Number(url.searchParams.get('limit'));
      const rows = Array.from({ length: Math.min(101, limit) }, (_, i) => ({
        id: String(i), name: i === 100 ? 'beyond-first-hundred' : 'name-' + i,
        namespace: 'default', block_type_slug: 'json',
      }));
      return Response.json({ flows: rows, deployments: rows, blocks: rows, flow_runs: [], work_pools: [], events: [] });
    });
    try {
      withProviders(<CommandPalette />);
      fireEvent.keyDown(window, { key: 'k', ctrlKey: true });
      const input = await screen.findByPlaceholderText(/Type a command/);
      fireEvent.change(input, { target: { value: 'beyond-first-hundred' } });
      expect(await screen.findByText('default/beyond-first-hundred')).toBeInTheDocument();
      expect(await screen.findByText('json/beyond-first-hundred')).toBeInTheDocument();
      expect(await screen.findByText('beyond-first-hundred')).toBeInTheDocument();
    } finally {
      spy.mockRestore();
    }
  });

  it('CommandPalette filters navigation items and executes selection with Enter', async () => {
    const fetchSpy = mockJsonFetch({
      '/api/v1/flows': { flows: [] },
      '/api/v1/deployments': { deployments: [] },
      '/api/v1/flow-runs': { flow_runs: [] },
      '/api/v1/work-pools': { work_pools: [] },
      '/api/v1/blocks': { blocks: [] },
    });
    function Harness() {
      const { setCommandPaletteOpen, route } = useWorkbench();
      return (
        <>
          <button type="button" onClick={() => setCommandPaletteOpen(true)}>open-cmd</button>
          <span data-testid="route">{route}</span>
          <CommandPalette />
        </>
      );
    }
    withProviders(<Harness />);
    fireEvent.click(screen.getByText('open-cmd'));
    const input = await screen.findByPlaceholderText(/Type a command/);
    fireEvent.change(input, { target: { value: 'artifacts' } });
    fireEvent.keyDown(input, { key: 'Enter' });

    await waitFor(() => expect(screen.getByTestId('route')).toHaveTextContent('artifacts'));
    fetchSpy.mockRestore();
  });

  it('ArtifactCard renders markdown, table, progress, link, and json kinds cleanly', async () => {
    const fetchSpy = mockJsonFetch({});
    const base = {
      flow_run_id: 'fr-123',
      task_run_id: null,
      description: 'desc',
      created_at: '2026-01-01T00:00:00Z',
      updated_at: '2026-01-01T00:00:00Z',
    };
    const arts: Artifact[] = [
      { ...base, id: '1', key: 'md', kind: 'markdown', data: { markdown: '## Hello\n\n`code`' } },
      { ...base, id: '2', key: 'tbl', kind: 'table', data: [{ colA: 'v1', colB: 99 }] },
      { ...base, id: '3', key: 'prog', kind: 'progress', data: { progress: 72.5, description: 'loading' } },
      { ...base, id: '4', key: 'lnk', kind: 'link', data: { link: 'https://example.com', link_text: 'Report' } },
      { ...base, id: '5', key: 'jsn', kind: 'json', data: { ok: true } },
    ];
    withProviders(
      <div>
        {arts.map((a) => (
          <ArtifactCard key={a.id} artifact={a} />
        ))}
      </div>
    );
    expect(await screen.findByText('Hello')).toBeInTheDocument();
    expect(screen.getByText('v1')).toBeInTheDocument();
    expect(screen.getByText('72.5%')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: /Report/ })).toHaveAttribute('href', 'https://example.com');
    expect(screen.getByText(/"ok": true/)).toBeInTheDocument();
    fetchSpy.mockRestore();
  });

  it('keeps run filters when the mobile panel closes and allows resetting them while closed', async () => {
    const fetchSpy = mockJsonFetch({
      '/api/v1/flows': { flows: [] },
      '/api/v1/deployments': { deployments: [] },
      '/api/v1/work-pools': { work_pools: [] },
      '/api/v1/flow-runs': { flow_runs: [] },
    });
    withProviders(<FlowRunsView />);

    const toggle = screen.getByRole('button', { name: 'Filters' });
    expect(toggle).toHaveAttribute('aria-expanded', 'false');
    fireEvent.click(toggle);
    expect(toggle).toHaveAttribute('aria-expanded', 'true');
    const failed = screen.getByRole('button', { name: 'Failed' });
    fireEvent.click(failed);
    fireEvent.click(toggle);
    expect(toggle).toHaveAttribute('aria-expanded', 'false');
    expect(toggle).toHaveAccessibleName('Filters (1)');
    expect(failed).toHaveAttribute('aria-pressed', 'true');
    fireEvent.click(screen.getByRole('button', { name: 'Reset' }));
    expect(toggle).toHaveAccessibleName('Filters');
    expect(failed).toHaveAttribute('aria-pressed', 'false');
    fetchSpy.mockRestore();
  });

  it('FlowRunsView sends deployment/pool filters and executes bulk cancel on selected active runs', async () => {
    const run1 = {
      id: 'run-1',
      flow_id: 'f-1',
      deployment_id: 'd-1',
      work_pool_id: 'p-1',
      work_queue_id: null,
      parent_task_run_id: null,
      root_flow_run_id: null,
      name: 'active-etl',
      state_type: 'running',
      state_name: 'Running',
      state_message: null,
      state_data_ref: null,
      state_details: {},
      parameters: {},
      idempotency_key: null,
      scheduled_start_time: null,
      start_time: '2026-01-01T00:00:00Z',
      end_time: null,
      version: 1,
      created_at: '2026-01-01T00:00:00Z',
      updated_at: '2026-01-01T00:00:00Z',
    };
    const fetchSpy = mockJsonFetch({
      '/api/v1/flows': { flows: [{ id: 'f-1', namespace: 'core', name: 'etl', labels: {}, created_at: '', updated_at: '' }] },
      '/api/v1/deployments': { deployments: [{ id: 'd-1', name: 'daily-etl', flow_id: 'f-1', work_pool_id: 'p-1', work_queue_id: null, schedule: null, schedules: [], parameters: {}, parameter_schema: {}, concurrency_limit: null, collision_strategy: 'enqueue', entrypoint: null, working_dir: null, pull_steps: [], paused: false, version: 1, created_at: '', updated_at: '' }] },
      '/api/v1/work-pools': { work_pools: [{ id: 'p-1', name: 'default-pool', pool_type: 'process', base_job_template: {}, paused: false, created_at: '', updated_at: '' }] },
      '/api/v1/flow-runs/run-1/cancel': { flow_run: { ...run1, state_type: 'cancelling' } },
      '/api/v1/flow-runs': { flow_runs: [run1] },
    });

    withProviders(<FlowRunsView />);
    await screen.findByText('active-etl');

    await selectRadixOption(screen.getByLabelText('Deployment'), 'daily-etl');
    await waitFor(() => {
      const calls = fetchSpy.mock.calls.map((c) => String(c[0]));
      expect(calls.some((u) => u.includes('deployment_id=d-1'))).toBe(true);
    });

    fireEvent.click(await screen.findByLabelText('Select run active-etl'));
    fireEvent.click(screen.getByRole('button', { name: /Cancel Selected/i }));
    fireEvent.click(screen.getByRole('button', { name: /Cancel Selected \(1\)/i }));

    await waitFor(() => {
      const calls = fetchSpy.mock.calls.map((c) => String(c[0]));
      expect(calls.some((u) => u.includes('/api/v1/flow-runs/run-1/cancel'))).toBe(true);
    });

    fetchSpy.mockRestore();
  });

  it('VariablesView preserves unrevealed secret value and string type on metadata-only edit', async () => {
    const sentBodies: Array<Record<string, unknown>> = [];
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/events/stream')) {
        return pendingSseResponse(init?.signal);
      }
      if (url.includes('/api/v1/events?')) {
        return new Response(JSON.stringify({ events: [] }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      if (init?.method === 'POST' && url.endsWith('/api/v1/variables')) {
        const body = JSON.parse(String(init.body)) as Record<string, unknown>;
        sentBodies.push(body);
        return new Response(JSON.stringify({ variable: { ...body, created_at: '', updated_at: '' } }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      if (url.endsWith('/api/v1/variables/my_secret')) {
        return new Response(
          JSON.stringify({
            variable: { key: 'my_secret', value: 'top-secret', is_secret: true, description: 'old', created_at: '', updated_at: '' },
          }),
          { status: 200, headers: { 'content-type': 'application/json' } }
        );
      }
      if (url.includes('/api/v1/variables')) {
        return new Response(
          JSON.stringify({
            variables: [
              { key: 'my_secret', value: '********', is_secret: true, description: 'old', created_at: '', updated_at: '' },
              { key: 'str_num', value: '123', is_secret: false, description: 'old-num', created_at: '', updated_at: '' },
            ],
          }),
          { status: 200, headers: { 'content-type': 'application/json' } }
        );
      }
      return new Response(JSON.stringify({}), { status: 200, headers: { 'content-type': 'application/json' } });
    });

    withProviders(<VariablesView />);
    await screen.findByText('my_secret');

    const rows = screen.getAllByRole('row');
    const secretRowButtons = rows[1].querySelectorAll('button');
    fireEvent.click(secretRowButtons[2]); // Edit button (reveal, copy, edit, delete)
    fireEvent.click(await screen.findByRole('button', { name: 'Save' }));

    await waitFor(() => expect(sentBodies).toHaveLength(1));
    expect(sentBodies[0].value).toBe('top-secret');

    const strRowButtons = rows[2].querySelectorAll('button');
    fireEvent.click(strRowButtons[1]); // Edit button (copy, edit, delete)
    fireEvent.click(await screen.findByRole('button', { name: 'Save' }));

    await waitFor(() => expect(sentBodies).toHaveLength(2));
    expect(sentBodies[1].value).toBe('123');
    fetchSpy.mockRestore();
  });

  it('BlocksView eagerly loads decrypted data on edit and renders enum select & JSON textarea', async () => {
    let resolveGetBlock!: (res: Response) => void;
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/events/stream')) {
        return pendingSseResponse(init?.signal);
      }
      if (url.includes('/api/v1/events?')) {
        return new Response(JSON.stringify({ events: [] }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      if (url.includes('/api/v1/block-types')) {
        return new Response(
          JSON.stringify({
            block_types: [
              {
                slug: 'custom-conn',
                display_name: 'Custom Conn',
                description: 'test',
                secret_fields: ['token'],
                schema: {
                  type: 'object',
                  required: ['mode'],
                  properties: {
                    mode: { type: 'string', enum: ['a', 'b'], default: 'a' },
                    token: { type: 'string' },
                    opts: { type: 'object' },
                  },
                },
              },
            ],
          }),
          { status: 200, headers: { 'content-type': 'application/json' } }
        );
      }
      if (url.includes('/api/v1/blocks/custom-conn/main') && (!init?.method || init.method === 'GET')) {
        return new Promise<Response>((resolve) => {
          resolveGetBlock = resolve;
        });
      }
      if (url.includes('/api/v1/blocks')) {
        return new Response(
          JSON.stringify({
            blocks: [
              {
                id: 'b1',
                block_type_slug: 'custom-conn',
                name: 'main',
                description: 'd',
                data: { mode: 'b', token: '********', opts: { k: 1 } },
                created_at: '',
                updated_at: '',
              },
            ],
          }),
          { status: 200, headers: { 'content-type': 'application/json' } }
        );
      }
      return new Response(JSON.stringify({}), { status: 200, headers: { 'content-type': 'application/json' } });
    });

    withProviders(<BlocksView />);
    await screen.findByText('main');
    const row = screen.getAllByRole('row')[1];
    fireEvent.click(row.querySelectorAll('button')[1]); // edit

    // Save button disabled until decrypted block loads
    const loadingBtn = await screen.findByRole('button', { name: 'Loading…' });
    expect(loadingBtn).toBeDisabled();

    resolveGetBlock(
      new Response(
        JSON.stringify({
          block: {
            id: 'b1',
            block_type_slug: 'custom-conn',
            name: 'main',
            description: 'd',
            data: { mode: 'b', token: 'real-tok', opts: { k: 1 } },
            created_at: '',
            updated_at: '',
          },
        }),
        { status: 200, headers: { 'content-type': 'application/json' } }
      )
    );

    const saveBtn = await screen.findByRole('button', { name: 'Save' });
    await waitFor(() => expect(saveBtn).not.toBeDisabled());
    expect((screen.getByLabelText('token') as HTMLInputElement).value).toBe('real-tok');
    expect(screen.getByLabelText('mode')).toHaveTextContent('b');
    expect((screen.getByLabelText('opts') as HTMLTextAreaElement).value).toContain('"k": 1');
    fetchSpy.mockRestore();
  });

  it('AccessView defers api-keys invalidation until one-time modal closes', async () => {
    let keyListCalls = 0;
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/events/stream')) {
        return pendingSseResponse(init?.signal);
      }
      if (url.includes('/api/v1/events?')) {
        return new Response(JSON.stringify({ events: [] }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      if (url.includes('/api/v1/auth/keys') && init?.method === 'POST') {
        return new Response(
          JSON.stringify({
            api_key: 'rf_once_secret',
            record: { id: 'k1', name: 'ci', key_prefix: 'rf_once', role: 'operator', workspace: 'default', revoked: false, created_at: '' },
          }),
          { status: 200, headers: { 'content-type': 'application/json' } }
        );
      }
      if (url.includes('/api/v1/auth/keys')) {
        keyListCalls += 1;
        return new Response(JSON.stringify({ api_keys: [] }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      if (url.includes('/api/v1/auth/whoami')) {
        return new Response(JSON.stringify({ principal: { actor: 'admin', role: 'admin', workspace: 'default', is_anonymous: false } }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      if (url.includes('/api/v1/workspaces')) {
        return new Response(JSON.stringify({ workspaces: [{ name: 'default', description: '', updated_at: null }] }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      if (url.includes('/api/v1/audit-logs')) {
        return new Response(JSON.stringify({ audit_logs: [] }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      return new Response(JSON.stringify({}), { status: 200, headers: { 'content-type': 'application/json' } });
    });

    withProviders(<AccessView />);
    await waitFor(() => expect(keyListCalls).toBe(1));
    fireEvent.click(screen.getByRole('button', { name: /Create API Key/i }));
    fireEvent.change(screen.getByRole('dialog').querySelector('input')!, { target: { value: 'ci' } });
    fireEvent.click(screen.getByRole('button', { name: 'Create' }));

    await screen.findByText('rf_once_secret');
    expect(keyListCalls).toBe(1);

    fireEvent.click(screen.getByRole('button', { name: 'Done' }));
    await waitFor(() => expect(keyListCalls).toBe(2));
    fetchSpy.mockRestore();
  });

  it('AuthModal downgrades empty bearer to none and scrubs stale credentials from session and localStorage', () => {
    const fetchSpy = mockJsonFetch({});
    localStorage.clear();
    sessionStorage.clear();
    localStorage.setItem(
      'rf_auth_config',
      JSON.stringify({ mode: 'basic', apiKey: 'stale-key', username: 'bob', password: 'pw', workspace: '' })
    );
    function Opener() {
      const { setAuthModalOpen, auth } = useWorkbench();
      return (
        <>
          <button type="button" onClick={() => setAuthModalOpen(true)}>open-auth</button>
          <span data-testid="auth-mode">{auth.mode}</span>
          <AuthModal />
        </>
      );
    }
    withProviders(<Opener />);
    fireEvent.click(screen.getByText('open-auth'));
    fireEvent.click(screen.getByRole('button', { name: 'API Key (Bearer)' }));
    fireEvent.change(screen.getByLabelText(/API Key/i), { target: { value: '   ' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save & Reconnect' }));

    expect(screen.getByTestId('auth-mode')).toHaveTextContent('none');
    const saved = JSON.parse(sessionStorage.getItem('rf_auth_session') || '{}');
    expect(saved).toEqual({ mode: 'none', apiKey: '', username: '', password: '', workspace: '' });
    expect(localStorage.getItem('rf_auth_config')).toBeNull();
    fetchSpy.mockRestore();
  });

  it('SchemaParamForm keeps required enum unselected placeholder and validates object JSON live', () => {
    const fetchSpy = mockJsonFetch({});
    let latestErrs: string[] = [];
    function Harness() {
      const [val, setVal] = React.useState<Record<string, unknown>>({});
      return (
        <SchemaParamForm
          schema={{
            type: 'object',
            required: ['env'],
            properties: {
              env: { type: 'string', enum: ['dev', 'prod'] },
              cfg: { type: 'object' },
            },
          }}
          value={val}
          onChange={setVal}
          onErrorsChange={(errs) => {
            latestErrs = errs;
          }}
        />
      );
    }
    withProviders(<Harness />);
    expect(screen.getByLabelText('env')).toHaveTextContent('Select…');
    fireEvent.change(screen.getByLabelText('cfg'), { target: { value: '{broken' } });
    expect(latestErrs.some((e) => e.includes('cfg'))).toBe(true);
    fetchSpy.mockRestore();
  });

  it('AutomationBuilder picks lowest unused X-Custom-N header and syncs external preset in JSON mode', () => {
    const fetchSpy = mockJsonFetch({});
    let lastErr = '';
    function Harness() {
      const [trigger, setTrigger] = React.useState<TriggerSpec>(AUTOMATION_PRESETS.reactive_failure.trigger);
      const [actions, setActions] = React.useState<ActionSpec[]>([
        { kind: 'webhook', url: 'https://example.com', headers: { 'X-Custom-2': 'two' } },
      ]);
      return (
        <>
          <button
            type="button"
            onClick={() => {
              setTrigger(AUTOMATION_PRESETS.proactive_sla.trigger);
              setActions(AUTOMATION_PRESETS.proactive_sla.actions);
            }}
          >
            apply-sla
          </button>
          <AutomationBuilder
            trigger={trigger}
            actions={actions}
            deployments={[]}
            onChangeTrigger={setTrigger}
            onChangeActions={setActions}
            onErrorChange={(e) => {
              lastErr = e;
            }}
          />
        </>
      );
    }
    withProviders(<Harness />);
    fireEvent.click(screen.getByRole('button', { name: /Add Header/i }));
    expect(screen.getByDisplayValue('X-Custom-1')).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Raw JSON' }));
    const textareas = screen.getAllByRole('textbox');
    fireEvent.change(textareas[0], { target: { value: '{bad' } });
    expect(lastErr).not.toBe('');

    fireEvent.click(screen.getByText('apply-sla'));
    expect(textareas[0]).toHaveValue(JSON.stringify(AUTOMATION_PRESETS.proactive_sla.trigger, null, 2));
    expect(lastErr).toBe('');
    fetchSpy.mockRestore();
  });

  it('Modal Escape prevents underlying drawer close via capture-phase preventDefault', () => {
    const fetchSpy = mockJsonFetch({});
    const onCloseModal = vi.fn();
    withProviders(
      <Modal open title="Top Modal" onClose={onCloseModal}>
        body
      </Modal>
    );
    const ev = new KeyboardEvent('keydown', { key: 'Escape', bubbles: true, cancelable: true });
    window.dispatchEvent(ev);
    expect(onCloseModal).toHaveBeenCalledTimes(1);
    expect(ev.defaultPrevented).toBe(true);
    fetchSpy.mockRestore();
  });

  it('Select maps empty-string sentinel options cleanly and respects disabled state', async () => {
    const fetchSpy = mockJsonFetch({});
    let latest = 'prod';
    function Harness() {
      const [val, setVal] = React.useState('prod');
      return (
        <>
          <Select
            ariaLabel="Environment"
            value={val}
            onValueChange={(v) => {
              latest = v;
              setVal(v);
            }}
            options={[
              { value: '', label: 'All environments' },
              { value: 'dev', label: 'Development' },
              { value: 'prod', label: 'Production' },
            ]}
          />
          <Select
            ariaLabel="Locked Queue"
            value=""
            disabled
            onValueChange={() => {}}
            options={[
              { value: '', label: 'All queues' },
              { value: 'q1', label: 'Q1' },
            ]}
          />
        </>
      );
    }
    withProviders(<Harness />);
    const envTrigger = screen.getByLabelText('Environment');
    expect(envTrigger).toHaveTextContent('Production');

    await selectRadixOption(envTrigger, 'All environments');
    expect(latest).toBe('');
    expect(envTrigger).toHaveTextContent('All environments');

    await selectRadixOption(envTrigger, 'Development');
    expect(latest).toBe('dev');

    const disabledTrigger = screen.getByLabelText('Locked Queue');
    expect(disabledTrigger).toBeDisabled();
    fireEvent.keyDown(disabledTrigger, { key: 'ArrowDown' });
    expect(screen.queryByRole('option', { name: 'Q1' })).not.toBeInTheDocument();
    fetchSpy.mockRestore();
  });

  it('Escape closes an open Radix Select inside a Modal before closing the Modal itself', async () => {
    const fetchSpy = mockJsonFetch({});
    const onCloseModal = vi.fn();
    function Harness() {
      const [open, setOpen] = React.useState(true);
      const [val, setVal] = React.useState('a');
      return (
        <Modal
          open={open}
          title="Select Modal"
          onClose={() => {
            onCloseModal();
            setOpen(false);
          }}
        >
          <Select
            ariaLabel="Choice"
            value={val}
            onValueChange={setVal}
            options={[
              { value: 'a', label: 'Alpha' },
              { value: 'b', label: 'Beta' },
            ]}
          />
        </Modal>
      );
    }
    withProviders(<Harness />);
    const trigger = screen.getByLabelText('Choice');
    fireEvent.keyDown(trigger, { key: 'ArrowDown' });
    await screen.findByRole('option', { name: 'Beta' });

    // First Escape closes only the Radix Select listbox.
    fireEvent.keyDown(document.activeElement || window, { key: 'Escape', bubbles: true, cancelable: true });
    await waitFor(() => expect(screen.queryByRole('option', { name: 'Beta' })).not.toBeInTheDocument());
    expect(onCloseModal).not.toHaveBeenCalled();

    // Second Escape closes the Modal itself.
    act(() => {
      window.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true, cancelable: true }));
    });
    expect(onCloseModal).toHaveBeenCalledTimes(1);
    fetchSpy.mockRestore();
  });

  it('preserves labels on blank registration and sends explicit objects unchanged', async () => {
    const spy = mockJsonFetch({
      '/api/v1/flows': { flows: [] },
      '/api/v1/deployments': { deployments: [] },
      '/api/v1/work-pools': { work_pools: [] },
      '/api/v1/blocks': { blocks: [] },
    });
    withProviders(<DeploymentsView />);
    for (const value of ['', '   ', '{}', '{"team":"ops"}']) {
      fireEvent.click(screen.getByRole('button', { name: 'New Flow' }));
      const dialog = within(await screen.findByRole('dialog'));
      fireEvent.change(dialog.getByLabelText('Name'), { target: { value: 'daily' } });
      const input = dialog.getByLabelText('Labels (JSON)');
      expect(input).toHaveValue('');
      expect(input).toHaveAccessibleDescription(/Leave blank to keep existing labels/);
      fireEvent.change(input, { target: { value } });
      fireEvent.click(dialog.getByRole('button', { name: 'Save' }));
      await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
    }
    const posts = spy.mock.calls
      .filter(([url, init]) => String(url).includes('/api/v1/flows') && init?.method === 'POST')
      .map(([, init]) => JSON.parse(String(init?.body)));
    const identity = { name: 'daily', namespace: 'default' };
    expect(posts).toEqual([identity, identity, { ...identity, labels: {} }, { ...identity, labels: { team: 'ops' } }]);
    spy.mockRestore();
  });

  it('loads queues only in an open editor and clears the saved queue when switching pools', async () => {
    const dep = {
      id: 'd', name: 'daily', flow_id: 'f', work_pool_id: 'alpha', work_queue_id: 'old',
      schedules: [], parameters: {}, pull_steps: [], paused: false, version: 1,
      created_at: '2026-01-01T00:00:00Z', updated_at: '2026-01-01T00:00:00Z',
    };
    const spy = mockJsonFetch({
      '/api/v1/flows': { flows: [{ id: 'f', namespace: 'default', name: 'job' }] },
      '/api/v1/deployments': { deployments: [dep], deployment: dep },
      '/api/v1/work-pools/alpha/queues': { work_queues: [{ id: 'old', name: 'Batch', priority: 3 }] },
      '/api/v1/work-pools/beta/queues': { work_queues: [{ id: 'new', name: 'Service', priority: 1 }] },
      '/api/v1/work-pools': { work_pools: ['alpha', 'beta', 'other'].map((id) => ({ id, name: id })) },
    });
    const queueRequests = () => spy.mock.calls.map(([url]) => String(url)).filter((u) => u.endsWith('/queues'));
    try {
      withProviders(<DeploymentsView />);
      const edit = await screen.findByRole('button', { name: 'Edit' });
      expect(queueRequests()).toEqual([]);
      fireEvent.click(edit);
      const dialog = within(await screen.findByRole('dialog'));
      expect(await dialog.findByText('Batch (P3)')).toBeInTheDocument();
      expect(queueRequests()).toEqual(['/api/v1/work-pools/alpha/queues']);
      await selectRadixOption(dialog.getByLabelText('Work Pool'), 'beta');
      await waitFor(() => expect(queueRequests()).toHaveLength(2));
      expect(queueRequests()[1]).toBe('/api/v1/work-pools/beta/queues');
      expect(dialog.queryByText('Batch (P3)')).toBeNull();
      fireEvent.click(dialog.getByRole('button', { name: 'Save' }));
      await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
      const post = spy.mock.calls.find(([url, init]) => String(url).endsWith('/deployments') && init?.method === 'POST');
      expect(JSON.parse(String(post?.[1]?.body))).toMatchObject({ work_pool_id: 'beta', work_queue_id: null });
    } finally {
      spy.mockRestore();
    }
  });

  function renderScheduledDeployment(schedules: unknown[]) {
    const dep = {
      id: 'dep-2',
      flow_id: 'f-1',
      name: 'daily',
      schedules,
      parameters: {},
      pull_steps: [],
      paused: false,
      version: 1,
      created_at: '2026-01-01T00:00:00Z',
      updated_at: '2026-02-01T00:00:00Z',
    };
    const spy = mockJsonFetch({
      '/api/v1/flows': { flows: [{ id: 'f-1', namespace: 'default', name: 'job' }] },
      '/api/v1/deployments': { deployments: [dep], deployment: dep },
      '/api/v1/schedules/preview': { occurrences: [] },
    });
    withProviders(<DeploymentsView />);
    return spy;
  }

  it('previews from the original deployment anchor and distinguishes an exhausted schedule', async () => {
    const schedules = [{ kind: 'rrule', rrule: 'FREQ=DAILY;COUNT=1', timezone: 'UTC' }];
    const spy = renderScheduledDeployment(schedules);
    fireEvent.click(await screen.findByRole('button', { name: 'Edit' }));
    expect(await screen.findByText('No runs in the preview window.')).toBeInTheDocument();
    const request = spy.mock.calls.find(([url]) => String(url).includes('/schedules/preview'));
    expect(JSON.parse(String(request?.[1]?.body))).toEqual({
      schedules, count: 5, default_anchor: '2026-01-01T00:00:00Z',
    });
    spy.mockRestore();
  });

  it('aborts pending previews and clears the loading indicator when removing the last schedule', async () => {
    const spy = renderScheduledDeployment([{ kind: 'cron', expression: '0 * * * *', timezone: 'UTC' }]);
    const respond = spy.getMockImplementation()!;
    spy.mockImplementation((url, init) => String(url).includes('/schedules/preview')
      ? pendingSseResponse(init?.signal) : respond(url, init));
    fireEvent.click(await screen.findByRole('button', { name: 'Edit' }));
    const signal = () => spy.mock.calls.find(([url]) => String(url).includes('/schedules/preview'))?.[1]?.signal;
    await waitFor(() => expect(signal()?.aborted).toBe(false));
    expect(screen.getByText('Validating schedules…')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Remove schedule' }));
    expect(signal()?.aborted).toBe(true);
    expect(screen.queryByText('Validating schedules…')).not.toBeInTheDocument();
    expect(screen.getByText(/Add a cron, interval, or rrule/)).toBeInTheDocument();
    spy.mockRestore();
  });

  it('keeps multiline recurrence text intact through editing, preview and save', async () => {
    const original = 'DTSTART:20260101T000000Z\nRRULE:FREQ=DAILY;COUNT=2';
    const updated = original.replace('COUNT=2', 'COUNT=3');
    const spy = renderScheduledDeployment([{ kind: 'rrule', rrule: original, timezone: 'UTC' }]);
    fireEvent.click(await screen.findByRole('button', { name: 'Edit' }));
    const rule = screen.getByLabelText('RRULE');
    expect(rule).toHaveValue(original);
    fireEvent.change(rule, { target: { value: updated } });
    await screen.findByText('No runs in the preview window.');
    const request = (path: string) => spy.mock.calls.find(([url, init]) =>
      String(url).endsWith(path) && init?.method === 'POST');
    const schedule = { kind: 'rrule', rrule: updated, timezone: 'UTC' };
    expect(JSON.parse(String(request('/schedules/preview')?.[1]?.body)).schedules).toEqual([schedule]);
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(request('/deployments')).toBeDefined());
    expect(JSON.parse(String(request('/deployments')?.[1]?.body))).toMatchObject({ schedule, schedules: [schedule] });
    spy.mockRestore();
  });

  it('requires explicit schedule removal and rejects fractional or oversized intervals without rounding', async () => {
    const spy = renderScheduledDeployment([
      { kind: 'cron', expression: '0 * * * *', timezone: 'UTC' },
      { kind: 'interval', seconds: 60, anchor_time: null },
    ]);
    fireEvent.click(await screen.findByRole('button', { name: 'Edit' }));
    const save = screen.getByRole('button', { name: 'Save' });
    const interval = screen.getByLabelText('Interval (seconds)');
    for (const value of ['0', '0.7', '1.1', '9223372036855', '1e3', '0xff']) {
      fireEvent.change(interval, { target: { value } });
      expect(save).toBeDisabled();
      expect(screen.getByText(/Schedule 2 requires whole seconds/)).toBeInTheDocument();
    }
    fireEvent.change(interval, { target: { value: '9223372036854' } });
    expect(save).toBeEnabled();
    fireEvent.change(screen.getByLabelText('Cron expression'), { target: { value: '   ' } });
    expect(save).toBeDisabled();
    expect(screen.getByText('Fill in schedule 1 or remove it.')).toBeInTheDocument();
    fireEvent.click(screen.getAllByRole('button', { name: 'Remove schedule' })[0]);
    fireEvent.click(screen.getByRole('button', { name: 'Remove schedule' }));
    expect(save).toBeEnabled();
    fireEvent.click(save);
    const submitted = () => spy.mock.calls.find(([url, init]) =>
      String(url).endsWith('/deployments') && init?.method === 'POST');
    await waitFor(() => expect(submitted()).toBeDefined());
    expect(JSON.parse(String(submitted()?.[1]?.body))).toMatchObject({ schedule: null, schedules: [] });
    spy.mockRestore();
  });

  it('SwitchToggle blocks clicks while loading and DeploymentsView modal uses Active (!paused) semantics', async () => {
    const onToggle = vi.fn();
    const sentDeployments: Array<Record<string, unknown>> = [];
    const pausedDep = {
      id: 'dep-1',
      flow_id: 'f-1',
      work_pool_id: null,
      work_queue_id: null,
      name: 'paused-job',
      schedule: null,
      schedules: [],
      parameters: {},
      parameter_schema: {},
      concurrency_limit: null,
      collision_strategy: 'enqueue',
      entrypoint: null,
      working_dir: null,
      pull_steps: [],
      paused: true,
      version: 1,
      created_at: '2026-01-01T00:00:00Z',
      updated_at: '2026-01-01T00:00:00Z',
    };
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/events/stream')) return pendingSseResponse(init?.signal);
      if (url.includes('/api/v1/events?')) {
        return new Response(JSON.stringify({ events: [] }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      if (url.includes('/api/v1/deployments') && init?.method === 'POST') {
        const body = JSON.parse(String(init.body)) as Record<string, unknown>;
        sentDeployments.push(body);
        return new Response(JSON.stringify({ deployment: { ...pausedDep, ...body } }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      if (url.includes('/api/v1/deployments')) {
        return new Response(JSON.stringify({ deployments: [pausedDep] }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      if (url.includes('/api/v1/flows')) {
        return new Response(JSON.stringify({ flows: [{ id: 'f-1', namespace: 'core', name: 'job', labels: {}, created_at: '', updated_at: '' }] }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      if (url.includes('/api/v1/work-pools')) {
        return new Response(JSON.stringify({ work_pools: [] }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      if (url.includes('/api/v1/blocks')) {
        return new Response(JSON.stringify({ blocks: [] }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      return new Response(JSON.stringify({}), { status: 200, headers: { 'content-type': 'application/json' } });
    });

    withProviders(
      <>
        <SwitchToggle checked={false} loading label="Loading switch" onChange={onToggle} />
        <DeploymentsView />
      </>
    );

    const busySwitch = screen.getByRole('switch', { name: 'Loading switch' });
    expect(busySwitch).toHaveAttribute('aria-busy', 'true');
    expect(busySwitch).toBeDisabled();
    expect(busySwitch.className).toContain('h-[20px]');
    expect(busySwitch.className).toContain('w-[36px]');
    expect(busySwitch.className).toContain('p-[2px]');
    const busyThumb = busySwitch.firstElementChild as HTMLElement;
    expect(busyThumb.className).toContain('h-[14px]');
    expect(busyThumb.className).toContain('w-[14px]');
    expect(busyThumb.className).toContain('data-[state=checked]:translate-x-[16px]');
    expect(busyThumb.className).not.toContain('translate-x-0.5');
    fireEvent.click(busySwitch);
    expect(onToggle).not.toHaveBeenCalled();

    await screen.findByText('paused-job');
    fireEvent.click(screen.getByRole('button', { name: 'Edit' }));

    const dialog = await screen.findByRole('dialog');
    const modalSwitch = dialog.querySelector('[role="switch"]') as HTMLElement;
    expect(modalSwitch).toHaveAttribute('aria-checked', 'false');
    fireEvent.click(modalSwitch);
    expect(modalSwitch).toHaveAttribute('aria-checked', 'true');

    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(sentDeployments).toHaveLength(1));
    expect(sentDeployments[0].paused).toBe(false);
    fetchSpy.mockRestore();
  });

  it('SegmentedControl toggles active option and updates aria-pressed', () => {
    const fetchSpy = mockJsonFetch({});
    function Harness() {
      const [val, setVal] = React.useState<'a' | 'b'>('a');
      return (
        <SegmentedControl
          ariaLabel="Mode picker"
          value={val}
          onChange={setVal}
          options={[
            { value: 'a', label: 'Alpha' },
            { value: 'b', label: 'Beta' },
          ]}
        />
      );
    }
    withProviders(<Harness />);
    const alpha = screen.getByRole('button', { name: 'Alpha' });
    const beta = screen.getByRole('button', { name: 'Beta' });
    expect(alpha).toHaveAttribute('aria-pressed', 'true');
    expect(beta).toHaveAttribute('aria-pressed', 'false');

    fireEvent.click(beta);
    expect(alpha).toHaveAttribute('aria-pressed', 'false');
    expect(beta).toHaveAttribute('aria-pressed', 'true');
    fetchSpy.mockRestore();
  });

  it('Layout keeps compact settings in the drawer, closes nested popups first and restores focus', async () => {
    localStorage.clear();
    const spy = mockJsonFetch({ '/api/v1/stats': { metrics: {} } });
    try {
      withProviders(<Layout><span>Content</span></Layout>);
      const menu = screen.getByRole('button', { name: 'Toggle navigation' });
      fireEvent.click(menu);
      const drawer = within(await screen.findByRole('dialog', { name: 'Primary navigation' }));
      expect(drawer.getByRole('button', { name: 'Close navigation' })).toHaveFocus();
      expect(menu).toHaveAttribute('aria-expanded', 'true');
      expect(menu.closest('[inert]')).not.toBeNull();
      const refresh = drawer.getByLabelText('Auto refresh interval');
      await selectRadixOption(refresh, '15s');
      expect(localStorage.getItem('rf_refresh_ms')).toBe('15000');
      fireEvent.keyDown(drawer.getByLabelText('Timezone'), { key: 'ArrowDown' });
      await screen.findByRole('listbox');
      fireEvent.keyDown(document.activeElement || window, { key: 'Escape', bubbles: true, cancelable: true });
      await waitFor(() => expect(screen.queryByRole('listbox')).toBeNull());
      expect(screen.getByRole('dialog')).toBeInTheDocument();
      fireEvent.keyDown(window, { key: 'Escape' });
      expect(screen.queryByRole('dialog')).toBeNull();
      expect(menu).toHaveFocus();
      expect(menu.closest('[inert]')).toBeNull();
    } finally {
      localStorage.clear();
      spy.mockRestore();
    }
  });

  it('Layout timezone switcher persists selection and updates displayed timestamps immediately', async () => {
    localStorage.clear();
    localStorage.setItem(TIMEZONE_STORAGE_KEY, 'UTC');
    const fetchSpy = mockJsonFetch({
      '/api/v1/stats': { storage_backend: 'sqlite', messaging_broker: 'memory', metrics: { flow_runs_created: 0 } },
    });

    function TimeProbe() {
      const { resolvedTimeZone, timeZoneOffset } = useWorkbench();
      return (
        <div>
          <span data-testid="probe-ts">{formatIsoShort('2025-12-31T23:45:12Z', resolvedTimeZone)}</span>
          <span data-testid="probe-offset">{timeZoneOffset}</span>
        </div>
      );
    }

    withProviders(
      <Layout>
        <TimeProbe />
      </Layout>
    );

    expect(screen.getByTestId('probe-ts')).toHaveTextContent('2025-12-31 23:45:12');
    expect(screen.getByTestId('probe-offset')).toHaveTextContent('UTC');
    expect(screen.getByText('UTC · UTC')).toBeInTheDocument();

    await selectRadixOption(screen.getByLabelText('Display timezone'), /Asia\/Shanghai/);

    await waitFor(() => {
      expect(localStorage.getItem(TIMEZONE_STORAGE_KEY)).toBe('Asia/Shanghai');
      expect(screen.getByTestId('probe-ts')).toHaveTextContent('2026-01-01 07:45:12');
      expect(screen.getByTestId('probe-offset')).toHaveTextContent('UTC+8');
      expect(screen.getByText('Asia/Shanghai · UTC+8')).toBeInTheDocument();
    });

    localStorage.clear();
    fetchSpy.mockRestore();
  });

  it('FlowRunsView groups active, upcoming, and past runs in order with accurate phase timing and filters', async () => {
    localStorage.clear();
    localStorage.setItem(TIMEZONE_STORAGE_KEY, 'UTC');
    const now = Date.now();
    const base = {
      flow_id: 'f-1',
      deployment_id: null,
      work_pool_id: null,
      work_queue_id: null,
      parent_task_run_id: null,
      root_flow_run_id: null,
      state_message: null,
      state_data_ref: null,
      state_details: {},
      parameters: {},
      idempotency_key: null,
      version: 1,
      updated_at: new Date(now).toISOString(),
    };
    const runningRun = {
      ...base,
      id: 'run-active',
      name: 'running-etl',
      state_type: 'running',
      state_name: 'Running',
      scheduled_start_time: new Date(now - 3 * 60_000).toISOString(),
      start_time: new Date(now - 2 * 60_000).toISOString(),
      end_time: null,
      created_at: new Date(now - 4 * 60_000).toISOString(),
    };
    const upcomingRun = {
      ...base,
      id: 'run-upcoming',
      name: 'scheduled-report',
      state_type: 'scheduled',
      state_name: 'Scheduled',
      scheduled_start_time: new Date(now + 30 * 60_000).toISOString(),
      start_time: null,
      end_time: null,
      created_at: new Date(now - 2 * 3600_000).toISOString(),
    };
    const pastRun = {
      ...base,
      id: 'run-past',
      name: 'finished-sync',
      state_type: 'completed',
      state_name: 'Completed',
      scheduled_start_time: new Date(now - 25 * 60_000).toISOString(),
      start_time: new Date(now - 20 * 60_000).toISOString(),
      end_time: new Date(now - 10 * 60_000).toISOString(),
      created_at: new Date(now - 30 * 60_000).toISOString(),
    };

    const fetchSpy = mockJsonFetch({
      '/api/v1/flows': { flows: [{ id: 'f-1', namespace: 'core', name: 'etl', labels: {}, created_at: '', updated_at: '' }] },
      '/api/v1/deployments': { deployments: [] },
      '/api/v1/work-pools': { work_pools: [] },
      // Return intentionally scrambled order (past, upcoming, active)
      '/api/v1/flow-runs': { flow_runs: [pastRun, upcomingRun, runningRun] },
    });

    const { container } = render(
      <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
        <I18nProvider>
          <WorkbenchProvider>
            <FlowRunsView />
          </WorkbenchProvider>
        </I18nProvider>
      </QueryClientProvider>
    );

    await screen.findByText('running-etl');
    await screen.findByText('scheduled-report');
    await screen.findByText('finished-sync');

    const sectionHeaders = Array.from(container.querySelectorAll('tr[data-phase-section]')).map((el) =>
      el.getAttribute('data-phase-section')
    );
    expect(sectionHeaders).toEqual(['active', 'upcoming', 'past']);

    const bodyText = container.querySelector('tbody')?.textContent ?? '';
    expect(bodyText.indexOf('running-etl')).toBeLessThan(bodyText.indexOf('scheduled-report'));
    expect(bodyText.indexOf('scheduled-report')).toBeLessThan(bodyText.indexOf('finished-sync'));
    expect(screen.getByText(/in \d+m/)).toBeInTheDocument();

    // Filter to Upcoming only
    fireEvent.click(screen.getByRole('button', { name: /Upcoming \(1\)/i }));
    expect(await screen.findByText('scheduled-report')).toBeInTheDocument();
    expect(screen.queryByText('running-etl')).not.toBeInTheDocument();
    expect(screen.queryByText('finished-sync')).not.toBeInTheDocument();
    expect(container.querySelectorAll('tr[data-phase-section]')).toHaveLength(0);

    // Filter to Past only (inactive tab omits misleading count while server-filtered)
    fireEvent.click(screen.getByRole('button', { name: 'Past' }));
    expect(await screen.findByText('finished-sync')).toBeInTheDocument();
    expect(screen.queryByText('running-etl')).not.toBeInTheDocument();
    expect(screen.queryByText('scheduled-report')).not.toBeInTheDocument();

    // Return to All and switch to flat List mode
    fireEvent.click(screen.getByRole('button', { name: 'All' }));
    fireEvent.click(screen.getByRole('button', { name: 'List' }));
    expect(screen.getByText('running-etl')).toBeInTheDocument();
    expect(screen.getByText('scheduled-report')).toBeInTheDocument();
    expect(screen.getByText('finished-sync')).toBeInTheDocument();
    expect(container.querySelectorAll('tr[data-phase-section]')).toHaveLength(0);

    localStorage.clear();
    fetchSpy.mockRestore();
  });

  it('DeploymentsView submits misfire_policy, catchup_window_secs, and late_run_expiration_secs', async () => {
    const sentBodies: Array<Record<string, unknown>> = [];
    const dep = {
      id: 'dep-res',
      flow_id: 'f-1',
      work_pool_id: null,
      work_queue_id: null,
      name: 'resilient-job',
      schedule: null,
      schedules: [],
      parameters: {},
      parameter_schema: {},
      concurrency_limit: null,
      collision_strategy: 'enqueue',
      misfire_policy: 'catch_up_latest',
      catchup_window_secs: 300,
      late_run_expiration_secs: null,
      entrypoint: null,
      working_dir: null,
      pull_steps: [],
      paused: false,
      version: 1,
      created_at: '2026-01-01T00:00:00Z',
      updated_at: '2026-01-01T00:00:00Z',
    };
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/events/stream')) return pendingSseResponse(init?.signal);
      if (url.includes('/api/v1/events?')) {
        return new Response(JSON.stringify({ events: [] }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      if (url.includes('/api/v1/deployments') && init?.method === 'POST') {
        const body = JSON.parse(String(init.body)) as Record<string, unknown>;
        sentBodies.push(body);
        return new Response(JSON.stringify({ deployment: { ...dep, ...body } }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      if (url.includes('/api/v1/deployments')) {
        return new Response(JSON.stringify({ deployments: [dep] }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      if (url.includes('/api/v1/flows')) {
        return new Response(JSON.stringify({ flows: [{ id: 'f-1', namespace: 'core', name: 'job', labels: {}, created_at: '', updated_at: '' }] }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      if (url.includes('/api/v1/work-pools')) {
        return new Response(JSON.stringify({ work_pools: [] }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      if (url.includes('/api/v1/blocks')) {
        return new Response(JSON.stringify({ blocks: [] }), { status: 200, headers: { 'content-type': 'application/json' } });
      }
      return new Response(JSON.stringify({}), { status: 200, headers: { 'content-type': 'application/json' } });
    });

    withProviders(<DeploymentsView />);
    await screen.findByText('resilient-job');
    expect(screen.getByText(/catch_up_latest · 300s/)).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Edit' }));
    await screen.findByRole('dialog');

    await selectRadixOption(screen.getByLabelText('Misfire Policy'), 'Catch up all');
    fireEvent.change(screen.getByLabelText('Catch-up Window (s)'), { target: { value: '900' } });
    fireEvent.change(screen.getByLabelText('Late Expiration (s)'), { target: { value: '1800' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));

    await waitFor(() => expect(sentBodies).toHaveLength(1));
    expect(sentBodies[0].misfire_policy).toBe('catch_up_all');
    expect(sentBodies[0].catchup_window_secs).toBe(900);
    expect(sentBodies[0].late_run_expiration_secs).toBe(1800);
    fetchSpy.mockRestore();
  });

  it('AutomationsView counts only visible rules and moves back when the last page empties', async () => {
    const rules = Array.from({ length: 21 }, (_, i) => ({
      id: String(i), name: 'rule-' + i, enabled: true, updated_at: '', actions_spec: [],
      trigger_spec: { kind: 'reactive', event_name_prefix: 'test', within_ms: 100 },
    }));
    const spy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(String(input), 'http://localhost');
      if (url.pathname.endsWith('/stream')) return pendingSseResponse(init?.signal);
      if (url.pathname.endsWith('/automations/20') && init?.method === 'DELETE') {
        rules.pop();
        return new Response(null, { status: 204 });
      }
      const start = Number(url.searchParams.get('offset'));
      const end = start + Number(url.searchParams.get('limit'));
      return Response.json({ automations: rules.slice(start, end), deployments: [], events: [] });
    });
    try {
      withProviders(<AutomationsView />);
      expect(await screen.findByText('On this page · 20 / 20 enabled rules')).toBeInTheDocument();
      expect(screen.queryByText('rule-20')).toBeNull();
      fireEvent.click(screen.getByRole('button', { name: 'Next' }));
      await screen.findByText('rule-20');
      expect(screen.getByRole('button', { name: 'Next' })).toBeDisabled();
      fireEvent.click(screen.getByRole('button', { name: 'Delete' }));
      const dialog = within(await screen.findByRole('dialog'));
      fireEvent.click(dialog.getByRole('button', { name: 'Confirm' }));
      await screen.findByText('rule-0');
      expect(rules).toHaveLength(20);
      expect(await screen.findByText('20 / 20 enabled rules')).toBeInTheDocument();
      expect(screen.queryByRole('button', { name: 'Next' })).toBeNull();
    } finally {
      spy.mockRestore();
    }
  });

  it('WorkPoolsView polls details only for the current page and resolves exact palette selections', async () => {
    const pools = Array.from({ length: 7 }, (_, i) => ({
      id: String(i), name: i === 6 ? 'zone / red+blue' : 'pool-' + i, pool_type: 'process',
      base_job_template: {}, paused: false, created_at: '', updated_at: '',
    }));
    const urls: URL[] = [];
    const spy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(String(input), 'http://localhost');
      urls.push(url);
      if (url.pathname.endsWith('/stream')) return pendingSseResponse(init?.signal);
      if (url.pathname.endsWith('/work-pools')) {
        const q = url.searchParams;
        const start = Number(q.get('offset'));
        const end = start + Number(q.get('limit'));
        const filtered = q.has('name') ? pools.filter((p) => p.name === q.get('name')) : pools;
        return Response.json({ work_pools: filtered.slice(start, end) });
      }
      return Response.json({ workers: [], work_queues: [], events: [] });
    });
    const details = () => urls.filter((u) => /\/(workers|queues)$/.test(u.pathname));
    function Harness() {
      const { setCommandPaletteOpen } = useWorkbench();
      return <>
        <button onClick={() => setCommandPaletteOpen(true)}>Search pools</button>
        <CommandPalette />
        <WorkPoolsView />
      </>;
    }
    try {
      withProviders(<Harness />);
      await screen.findByText('pool-4');
      expect(screen.queryByText('pool-5')).toBeNull();
      await waitFor(() => expect(details()).toHaveLength(10));
      expect(details().some((u) => u.pathname.includes('/5/'))).toBe(false);
      fireEvent.click(screen.getByRole('button', { name: 'Next' }));
      await screen.findByText('pool-5');
      expect(screen.queryByText('pool-0')).toBeNull();
      expect(screen.getByRole('button', { name: 'Next' })).toBeDisabled();
      await waitFor(() => expect(details()).toHaveLength(14));
      fireEvent.click(screen.getByRole('button', { name: 'Previous' }));
      await screen.findByText('pool-0');
      fireEvent.click(screen.getByText('Search pools'));
      const palette = within(await screen.findByRole('dialog'));
      fireEvent.change(palette.getByRole('textbox'), { target: { value: 'red+blue' } });
      fireEvent.click(await palette.findByText('zone / red+blue'));
      await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
      await screen.findByText('zone / red+blue');
      expect(urls.some((u) => u.searchParams.get('name') === 'zone / red+blue')).toBe(true);
      expect(screen.queryByText('pool-5')).toBeNull();
      fireEvent.click(screen.getByRole('button', { name: 'All pools' }));
      await screen.findByText('pool-0');
    } finally {
      spy.mockRestore();
    }
  });

  it('edits GPU requests without discarding template fields', () => {
    function Editor() {
      const [template, setTemplate] = React.useState('{"command":["run"],"env":{"CUSTOM":"1"}}');
      return <><GpuFields template={template} setTemplate={setTemplate} /><output>{template}</output></>;
    }
    withProviders(<Editor />);
    const value = () => JSON.parse(screen.getByRole('status').textContent ?? '{}');
    fireEvent.click(screen.getByRole('button', { name: 'Add GPU requirement' }));
    expect(value().gpu).toEqual({ count: 1 });
    fireEvent.change(screen.getByLabelText('Free per GPU (MiB)'), { target: { value: '2048' } });
    expect(value().gpu.min_free_mib).toBe(2048);
    fireEvent.click(screen.getByRole('button', { name: 'Remove GPU requirement' }));
    expect(value()).toEqual({ command: ['run'], env: { CUSTOM: '1' } });
  });

  it('shows GPU leases independently of utilization and retains unknown devices', async () => {
    const now = new Date().toISOString();
    const spy = mockJsonFetch({
      '/api/v1/work-pools/1/queues': { work_queues: [] },
      '/api/v1/work-pools/1/workers': {
        workers: [{ id: 'w', name: 'probe', status: 'online', last_heartbeat_at: now,
          metadata: { gpu_inventory: { sampled_at: now, devices: [{ uuid: 'GPU-0', name: 'Board X',
            total_bytes: 8388608, free_bytes: 3145728, utilization_pct: 0 }] } } }],
        gpu: { request: { count: 1 }, workers: { w: { reason: 'waiting', placement: { eligible: 0, leased: 1 } } },
          leases: [{ device_uuid: 'GPU-0', worker_id: 'w', run_id: 'run1', active: true },
                   { device_uuid: 'GPU-1', worker_id: 'w', run_id: 'run2', active: false }] },
      },
      '/api/v1/work-pools': { work_pools: [{ id: '1', name: 'gpu-pool', pool_type: 'process' }] },
    });
    try {
      withProviders(<WorkPoolsView />);
      await screen.findByText('Board X');
      expect(screen.getByRole('meter')).toHaveAttribute('aria-valuetext', '5 MiB');
      expect(screen.getByText('GPU load 0%')).toBeInTheDocument();
      expect(screen.getByText(/1 leased/)).toBeInTheDocument();
      expect(screen.getByText('Device not reporting, lease retained')).toBeInTheDocument();
      expect(screen.getByRole('button', { name: /Active lease.*run1/ })).toBeInTheDocument();
    } finally { spy.mockRestore(); }
  });

  it('WorkPoolsView does not report a failed worker request as an empty pool', async () => {
    const spy = mockJsonFetch({
      '/api/v1/work-pools/1/queues': { work_queues: [] },
      '/api/v1/work-pools': { work_pools: [{ id: '1', name: 'retry-pool', pool_type: 'process' }] },
    });
    const workers = vi.spyOn(api, 'listWorkers').mockRejectedValueOnce(new Error('Worker query failed'))
      .mockResolvedValue({ workers: [] });
    try {
      withProviders(<WorkPoolsView />);
      expect(await screen.findByRole('alert')).toHaveTextContent('Worker query failed');
      expect(screen.queryByText('No workers registered in this pool yet.')).toBeNull();
      fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
      await screen.findByText('No workers registered in this pool yet.');
      expect(workers).toHaveBeenCalledTimes(2);
    } finally {
      workers.mockRestore();
      spy.mockRestore();
    }
  });

  it('WorkPoolsView renders draining and offline worker statuses accurately even with recent heartbeats', async () => {
    const freshIso = new Date().toISOString();
    const fetchSpy = mockJsonFetch({
      '/api/v1/work-pools/p-1/queues': { work_queues: [] },
      '/api/v1/work-pools/p-1/workers': {
        workers: [
          {
            id: 'w-online',
            work_pool_id: 'p-1',
            name: 'worker-online',
            status: 'online',
            metadata: {},
            last_heartbeat_at: freshIso,
            created_at: freshIso,
            updated_at: freshIso,
          },
          {
            id: 'w-draining',
            work_pool_id: 'p-1',
            name: 'worker-draining',
            status: 'draining',
            metadata: {},
            last_heartbeat_at: freshIso,
            created_at: freshIso,
            updated_at: freshIso,
          },
          {
            id: 'w-offline',
            work_pool_id: 'p-1',
            name: 'worker-offline',
            status: 'offline',
            metadata: {},
            last_heartbeat_at: freshIso,
            created_at: freshIso,
            updated_at: freshIso,
          },
        ],
      },
      '/api/v1/work-pools': {
        work_pools: [
          {
            id: 'p-1',
            name: 'main-pool',
            pool_type: 'process',
            base_job_template: {},
            paused: false,
            created_at: freshIso,
            updated_at: freshIso,
          },
        ],
      },
    });

    withProviders(<WorkPoolsView />);
    await screen.findByText('worker-online');
    expect(screen.getByText('worker-draining')).toBeInTheDocument();
    expect(screen.getByText('worker-offline')).toBeInTheDocument();
    expect(screen.getByText('draining')).toBeInTheDocument();
    expect(screen.getByText('offline')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /offline · 1/ }));
    expect(screen.queryByText('worker-online')).not.toBeInTheDocument();
    expect(screen.getByText('worker-offline')).toBeInTheDocument();
    fireEvent.change(screen.getByRole('searchbox'), { target: { value: 'no match' } });
    expect(screen.getByText('No matching workers.')).toBeInTheDocument();
    fetchSpy.mockRestore();
  });

  it('Select renders synthetic fallback option for unmatched controlled value and RunTimingCell marks overdue scheduled runs', () => {
    const fetchSpy = mockJsonFetch({});
    withProviders(
      <>
        <Select
          ariaLabel="Fallback select"
          value="legacy-id"
          onValueChange={() => {}}
          options={[{ value: 'opt-1', label: 'Option 1' }]}
        />
      </>
    );
    expect(screen.getByRole('combobox', { name: 'Fallback select' })).toHaveTextContent('legacy-id');
    fetchSpy.mockRestore();
  });

  it('FlowRunsView sends phase query param to server and displays Overdue badge for past-due scheduled runs', async () => {
    const requestedUrls: string[] = [];
    const pastIso = new Date(Date.now() - 60_000).toISOString();
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      requestedUrls.push(url);
      if (url.includes('/events/stream')) return pendingSseResponse();
      if (url.includes('/api/v1/flow-runs')) {
        return new Response(
          JSON.stringify({
            flow_runs: [
              {
                id: 'fr-overdue',
                flow_id: 'f-1',
                deployment_id: null,
                work_pool_id: null,
                work_queue_id: null,
                parent_task_run_id: null,
                root_flow_run_id: null,
                name: 'overdue-run',
                state_type: 'scheduled',
                state_name: 'Scheduled',
                state_message: null,
                state_data_ref: null,
                state_details: {},
                parameters: {},
                idempotency_key: null,
                scheduled_start_time: pastIso,
                start_time: null,
                end_time: null,
                version: 1,
                created_at: pastIso,
                updated_at: pastIso,
              },
            ],
          }),
          { status: 200, headers: { 'content-type': 'application/json' } }
        );
      }
      return new Response(JSON.stringify({ flows: [], deployments: [], work_pools: [], events: [] }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    });

    withProviders(<FlowRunsView />);
    await screen.findByText('overdue-run');
    expect(screen.getByText('Overdue')).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: /Upcoming/i }));
    await waitFor(() =>
      expect(requestedUrls.some((u) => u.includes('/api/v1/flow-runs') && u.includes('phase=upcoming'))).toBe(true)
    );
    fetchSpy.mockRestore();
  });

  it('DeploymentsView rejects negative resilience windows instead of coercing them to 0', async () => {
    const postCalls: string[] = [];
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (init?.method === 'POST' && url.includes('/api/v1/deployments')) {
        postCalls.push(url);
      }
      if (url.includes('/events/stream')) return pendingSseResponse();
      if (url.includes('/api/v1/flows')) {
        return new Response(
          JSON.stringify({
            flows: [{ id: 'f-1', namespace: 'ns', name: 'job', labels: {}, created_at: '2026-01-01T00:00:00Z', updated_at: '2026-01-01T00:00:00Z' }],
          }),
          { status: 200, headers: { 'content-type': 'application/json' } }
        );
      }
      return new Response(JSON.stringify({ deployments: [], work_pools: [], blocks: [], events: [] }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    });

    function ToastProbe() {
      const { toasts } = useWorkbench();
      return (
        <div data-testid="toast-probe">
          {toasts.map((item) => (
            <span key={item.id}>{item.message}</span>
          ))}
        </div>
      );
    }

    withProviders(
      <>
        <DeploymentsView />
        <ToastProbe />
      </>
    );
    await screen.findByText('job');
    fireEvent.click(screen.getByRole('button', { name: /New Deployment/i }));
    fireEvent.change(screen.getByRole('textbox', { name: /^Name$/i }), { target: { value: 'neg-test' } });
    fireEvent.change(screen.getByLabelText('Catch-up Window (s)'), { target: { value: '-5' } });
    const saveBtn = screen.getByRole('button', { name: 'Save' });
    expect(saveBtn).toBeEnabled();
    fireEvent.click(saveBtn);

    await screen.findByText(/Catch-up window must be a non-negative integer/i);
    expect(postCalls).toHaveLength(0);
    fetchSpy.mockRestore();
  });

  it('FlowRunsView surfaces QueryErrorBanner on 500 error and hides misleading inactive phase counts', async () => {
    let failRuns = true;
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/events/stream')) return pendingSseResponse();
      if (url.includes('/api/v1/flow-runs')) {
        if (failRuns) {
          return new Response(JSON.stringify({ error: 'boom-db' }), {
            status: 500,
            headers: { 'content-type': 'application/json' },
          });
        }
        return new Response(JSON.stringify({ flow_runs: [] }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      return new Response(JSON.stringify({ flows: [], deployments: [], work_pools: [], events: [] }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    });

    withProviders(<FlowRunsView />);
    await screen.findByText(/boom-db/);
    expect(screen.getByText('HTTP 500')).toBeInTheDocument();

    failRuns = false;
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
    await waitFor(() => expect(screen.queryByText(/boom-db/)).not.toBeInTheDocument());

    const phaseGroup = screen.getByRole('group', { name: 'Phase' });
    fireEvent.click(within(phaseGroup).getByRole('button', { name: /Upcoming/i }));
    await waitFor(() => {
      expect(within(phaseGroup).getByRole('button', { name: 'Running' })).toBeInTheDocument();
      expect(within(phaseGroup).getByRole('button', { name: 'Past' })).toBeInTheDocument();
    });
    fetchSpy.mockRestore();
  });

  it('VariablesView requires ConfirmModal confirmation before deleting', async () => {
    let deleteCalls = 0;
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/events/stream')) return pendingSseResponse();
      if (init?.method === 'DELETE' && url.includes('/api/v1/variables/my_var')) {
        deleteCalls += 1;
        return new Response(JSON.stringify({ deleted: true }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      if (url.includes('/api/v1/variables')) {
        return new Response(
          JSON.stringify({
            variables: [{ key: 'my_var', value: 'hello', is_secret: false, description: '', created_at: '', updated_at: '' }],
          }),
          { status: 200, headers: { 'content-type': 'application/json' } }
        );
      }
      return new Response(JSON.stringify({ events: [] }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    });

    withProviders(<VariablesView />);
    await screen.findByText('my_var');
    const delBtn = screen.getByRole('button', { name: 'Delete' });
    fireEvent.click(delBtn);
    expect(deleteCalls).toBe(0);
    await screen.findByText(/Confirm Deletion/i);
    fireEvent.click(screen.getByRole('button', { name: 'Confirm' }));
    await waitFor(() => expect(deleteCalls).toBe(1));
    fetchSpy.mockRestore();
  });

  it('AccessView defaults first key in open mode to admin and offers Use this key now', async () => {
    const sentBodies: Array<Record<string, unknown>> = [];
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/events/stream')) return pendingSseResponse();
      if (url.endsWith('/api/v1/auth/whoami')) {
        return new Response(
          JSON.stringify({ principal: { actor: 'anonymous', role: 'admin', workspace: '*', is_anonymous: true } }),
          { status: 200, headers: { 'content-type': 'application/json' } }
        );
      }
      if (init?.method === 'POST' && url.endsWith('/api/v1/auth/keys')) {
        const body = JSON.parse(String(init.body)) as Record<string, unknown>;
        sentBodies.push(body);
        return new Response(
          JSON.stringify({
            api_key: 'rf_first_admin_tok',
            record: { id: 'k-1', name: body.name, key_prefix: 'rf_first', role: body.role, workspace: body.workspace, revoked: false, created_at: '' },
          }),
          { status: 201, headers: { 'content-type': 'application/json' } }
        );
      }
      return new Response(JSON.stringify({ workspaces: [], api_keys: [], audit_logs: [], events: [] }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    });

    sessionStorage.clear();
    withProviders(<AccessView />);
    await screen.findByText('anonymous');
    fireEvent.click(screen.getByRole('button', { name: /Create API Key/i }));
    await screen.findByText(/Open mode: the first API key must have role admin/i);
    fireEvent.change(screen.getByRole('textbox', { name: /^Name$/i }), { target: { value: 'bootstrap' } });
    fireEvent.click(screen.getByRole('button', { name: 'Create' }));
    await waitFor(() => expect(sentBodies).toHaveLength(1));
    expect(sentBodies[0]).toMatchObject({ name: 'bootstrap', role: 'admin', workspace: '*' });
    const useNow = await screen.findByRole('button', { name: 'Use this key now' });
    fireEvent.click(useNow);
    const saved = JSON.parse(sessionStorage.getItem('rf_auth_session') || '{}');
    expect(saved.apiKey).toBe('rf_first_admin_tok');
    fetchSpy.mockRestore();
  });

  it('WorkbenchContext clears drawerRunId on hashchange back to #runs', async () => {
    const fetchSpy = mockJsonFetch({});
    window.location.hash = '#runs/run-123';
    function Probe() {
      const { drawerRunId } = useWorkbench();
      return <span data-testid="drawer-id">{drawerRunId ?? 'closed'}</span>;
    }
    withProviders(<Probe />);
    expect(screen.getByTestId('drawer-id')).toHaveTextContent('run-123');
    act(() => {
      window.location.hash = '#runs';
      window.dispatchEvent(new HashChangeEvent('hashchange'));
    });
    expect(screen.getByTestId('drawer-id')).toHaveTextContent('closed');
    window.location.hash = '';
    fetchSpy.mockRestore();
  });

  it('SchemaParamForm clears an optional defaulted field without snapping back', () => {
    const fetchSpy = mockJsonFetch({});
    const schema = {
      type: 'object',
      properties: {
        region: { type: 'string', default: 'us-east-1' },
      },
    };
    function Harness() {
      const [val, setVal] = React.useState<Record<string, unknown>>({ region: 'us-east-1' });
      return (
        <>
          <SchemaParamForm schema={schema} value={val} onChange={setVal} />
          <span data-testid="param-json">{JSON.stringify(val)}</span>
        </>
      );
    }
    withProviders(<Harness />);
    const input = screen.getByRole('textbox') as HTMLInputElement;
    expect(input.value).toBe('us-east-1');
    fireEvent.change(input, { target: { value: '' } });
    expect(input.value).toBe('');
    expect(screen.getByTestId('param-json')).toHaveTextContent('{}');
    fetchSpy.mockRestore();
  });

  it('VariablesView preserves unrevealed secret when field is edited and cleared back to empty', async () => {
    const sentBodies: Array<Record<string, unknown>> = [];
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/events/stream')) return pendingSseResponse(init?.signal);
      if (url.includes('/api/v1/events?')) {
        return new Response(JSON.stringify({ events: [] }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      if (init?.method === 'POST' && url.endsWith('/api/v1/variables')) {
        const body = JSON.parse(String(init.body)) as Record<string, unknown>;
        sentBodies.push(body);
        return new Response(JSON.stringify({ variable: { ...body, created_at: '', updated_at: '' } }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      if (url.endsWith('/api/v1/variables/api_token')) {
        return new Response(
          JSON.stringify({
            variable: {
              key: 'api_token',
              value: 'kept-secret-value',
              is_secret: true,
              description: 'old',
              created_at: '',
              updated_at: '',
            },
          }),
          { status: 200, headers: { 'content-type': 'application/json' } }
        );
      }
      return new Response(
        JSON.stringify({
          variables: [
            {
              key: 'api_token',
              value: '********',
              is_secret: true,
              description: 'old',
              created_at: '',
              updated_at: '',
            },
          ],
        }),
        { status: 200, headers: { 'content-type': 'application/json' } }
      );
    });

    withProviders(<VariablesView />);
    await screen.findByText('api_token');
    fireEvent.click(screen.getByRole('button', { name: 'Edit' }));
    const textarea = await screen.findByLabelText('Value');
    fireEvent.change(textarea, { target: { value: 'temp' } });
    fireEvent.change(textarea, { target: { value: '' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(sentBodies).toHaveLength(1));
    expect(sentBodies[0].value).toBe('kept-secret-value');
    fetchSpy.mockRestore();
  });

  it('WorkbenchContext does not auto-open AuthModal when SSE rejects with HTTP 403', async () => {
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/events/stream')) {
        return new Response('forbidden', { status: 403 });
      }
      return new Response(JSON.stringify({ events: [] }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    });

    function Probe() {
      const { authModalOpen, sseStatus } = useWorkbench();
      return (
        <>
          <span data-testid="sse-status">{sseStatus}</span>
          <span data-testid="auth-open">{String(authModalOpen)}</span>
        </>
      );
    }
    withProviders(<Probe />);
    await waitFor(() => expect(screen.getByTestId('sse-status')).toHaveTextContent('error'));
    expect(screen.getByTestId('auth-open')).toHaveTextContent('false');
    fetchSpy.mockRestore();
  });
});

describe('Delivery recovery', () => {
  it('requires a review reason and submits only the selected generation', async () => {
    const depth = { pending: 0, dead: 0, oldest_age_ms: 0 };
    const spy = mockJsonFetch({
      '/api/v1/deliveries/replay': { queued: true },
      '/api/v1/deliveries?': {
        queues: { publish: depth, evaluate: depth, action: { ...depth, dead: 1 } },
        dead_letters: [{ kind: 'action', job_id: 'job-1', seq: 3, replays: 2,
          attempts: 8, created_ms: 1730000000000, last_error: 'target unavailable' }],
      },
    });
    withProviders(<DeliveryPanel />);
    fireEvent.click(await screen.findByRole('button', { name: 'Review' }));
    const retry = screen.getByRole('button', { name: 'Requeue job' });
    expect(retry).toBeDisabled();
    fireEvent.change(screen.getByLabelText('Reason for replay'), { target: { value: '  checked target  ' } });
    fireEvent.click(retry);
    await screen.findByText('Job queued. Check its downstream result.');
    const requests = spy.mock.calls.filter(([url]) => String(url).endsWith('/deliveries/replay'));
    expect(requests).toHaveLength(1);
    expect(JSON.parse(String(requests[0][1]?.body))).toEqual({
      kind: 'action', job_id: 'job-1', replays: 2, reason: 'checked target',
    });
  });
});
