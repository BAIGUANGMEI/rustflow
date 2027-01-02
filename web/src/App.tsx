import { lazy, type ComponentType } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { ApiError } from './lib/api';
import { I18nProvider } from './i18n';
import { WorkbenchProvider, useWorkbench } from './context/WorkbenchContext';
import { Layout } from './components/Layout';
import { Deferred } from './components/ui/Deferred';
import type { RouteId } from './types/api';
import { ToastStack } from './components/ui/Primitives';
import { OverviewView } from './views/OverviewView';

const CommandPalette = lazy(() => import('./components/CommandPalette').then((m) => ({ default: m.CommandPalette })));
const AuthModal = lazy(() => import('./components/GlobalModals').then((m) => ({ default: m.AuthModal })));
const MetricsModal = lazy(() => import('./components/GlobalModals').then((m) => ({ default: m.MetricsModal })));
const WebhookModal = lazy(() => import('./components/GlobalModals').then((m) => ({ default: m.WebhookModal })));
const RunDrawer = lazy(() => import('./components/RunDrawer').then((m) => ({ default: m.RunDrawer })));
const views = {
  overview: OverviewView,
  waits: lazy(() => import('./views/WaitsView').then((m) => ({ default: m.WaitsView }))),
  runs: lazy(() => import('./views/FlowRunsView').then((m) => ({ default: m.FlowRunsView }))),
  artifacts: lazy(() => import('./views/ArtifactsView').then((m) => ({ default: m.ArtifactsView }))),
  logs: lazy(() => import('./views/GlobalLogsView').then((m) => ({ default: m.GlobalLogsView }))),
  events: lazy(() => import('./views/EventsView').then((m) => ({ default: m.EventsView }))),
  deployments: lazy(() => import('./views/DeploymentsView').then((m) => ({ default: m.DeploymentsView }))),
  pools: lazy(() => import('./views/WorkPoolsView').then((m) => ({ default: m.WorkPoolsView }))),
  concurrency: lazy(() => import('./views/ConcurrencyView').then((m) => ({ default: m.ConcurrencyView }))),
  automations: lazy(() => import('./views/AutomationsView').then((m) => ({ default: m.AutomationsView }))),
  blocks: lazy(() => import('./views/BlocksView').then((m) => ({ default: m.BlocksView }))),
  variables: lazy(() => import('./views/VariablesView').then((m) => ({ default: m.VariablesView }))),
  access: lazy(() => import('./views/AccessView').then((m) => ({ default: m.AccessView }))),
} satisfies Record<RouteId, ComponentType>;

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      retry: (failureCount, error) =>
        !(error instanceof ApiError && (error.status === 401 || error.status === 403)) &&
        failureCount < 1,
      refetchOnWindowFocus: false,
      staleTime: 2_000,
    },
  },
});

function ActiveView() {
  const { route } = useWorkbench();
  const View = views[route];
  return (
    <Deferred key={route}>
      <View />
    </Deferred>
  );
}

function ActiveDrawer() {
  const { drawerRunId, closeRunDrawer } = useWorkbench();
  if (!drawerRunId) return null;
  return (
    <Deferred key={drawerRunId} onClose={closeRunDrawer}>
      <RunDrawer />
    </Deferred>
  );
}

function ActiveDialogs() {
  const {
    commandPaletteOpen, setCommandPaletteOpen,
    authModalOpen, setAuthModalOpen,
    metricsModalOpen, setMetricsModalOpen,
    webhookModalOpen, setWebhookModalOpen,
  } = useWorkbench();
  return (
    <>
      {commandPaletteOpen && (
        <Deferred onClose={() => setCommandPaletteOpen(false)}><CommandPalette /></Deferred>
      )}
      {authModalOpen && <Deferred onClose={() => setAuthModalOpen(false)}><AuthModal /></Deferred>}
      {metricsModalOpen && <Deferred onClose={() => setMetricsModalOpen(false)}><MetricsModal /></Deferred>}
      {webhookModalOpen && <Deferred onClose={() => setWebhookModalOpen(false)}><WebhookModal /></Deferred>}
    </>
  );
}

export function App() {
  return (
    <QueryClientProvider client={queryClient}>
      <I18nProvider>
        <WorkbenchProvider>
          <Layout>
            <ActiveView />
          </Layout>
          <ActiveDrawer />
          <ActiveDialogs />
          <ToastStack />
        </WorkbenchProvider>
      </I18nProvider>
    </QueryClientProvider>
  );
}
