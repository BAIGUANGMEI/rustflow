import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { fireEvent, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { WorkbenchProvider, useWorkbench } from '../context/WorkbenchContext';
import { I18nProvider } from '../i18n';
import { VariablesView } from '../views/VariablesView';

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
    return Response.json({ events: [] });
  });
});

afterEach(() => {
  vi.restoreAllMocks();
  sessionStorage.clear();
  localStorage.clear();
  window.history.replaceState(null, '', '/');
});

function Switcher() {
  const { auth, setAuth, openRunDrawer, drawerRunId, navigate, runsPreset } = useWorkbench();
  return <>
    <button onClick={() => setAuth({ ...auth, workspace: 'beta' })}>Switch workspace</button>
    <button onClick={() => setAuth({ ...auth, mode: 'bearer', apiKey: 'sample-key' })}>Switch user</button>
    <button onClick={() => {
      navigate('runs', { runsPreset: { flow_id: 'previous-flow' } });
      openRunDrawer('previous-run');
    }}>Inspect run</button>
    <span>{drawerRunId}</span><span>{runsPreset?.flow_id}</span>
    <VariablesView />
  </>;
}

function renderWorkspace() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={client}>
      <I18nProvider>
        <WorkbenchProvider><Switcher /></WorkbenchProvider>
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
  expect(window.location.hash).toBe('#runs/previous-run');
  fireEvent.click(screen.getByText('Switch workspace'));
  await screen.findByText('workspace beta');
  expect(screen.queryByText('previous-run')).not.toBeInTheDocument();
  expect(screen.queryByText('previous-flow')).not.toBeInTheDocument();
  expect(window.location.hash).toBe('#runs');
});
