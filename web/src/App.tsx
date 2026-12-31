import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { ApiError } from './lib/api';
import { I18nProvider } from './i18n';
import { WorkbenchProvider, useWorkbench } from './context/WorkbenchContext';
import { Layout } from './components/Layout';
import { CommandPalette } from './components/CommandPalette';
import { AuthModal, MetricsModal, WebhookModal } from './components/GlobalModals';
import { RunDrawer } from './components/RunDrawer';
import { ToastStack } from './components/ui/Primitives';
import { OverviewView } from './views/OverviewView';
import { FlowRunsView } from './views/FlowRunsView';
import { ArtifactsView } from './views/ArtifactsView';
import { GlobalLogsView } from './views/GlobalLogsView';
import { EventsView } from './views/EventsView';
import { DeploymentsView } from './views/DeploymentsView';
import { WorkPoolsView } from './views/WorkPoolsView';
import { ConcurrencyView } from './views/ConcurrencyView';
import { AutomationsView } from './views/AutomationsView';
import { BlocksView } from './views/BlocksView';
import { VariablesView } from './views/VariablesView';
import { AccessView } from './views/AccessView';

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
  switch (route) {
    case 'overview':
      return <OverviewView />;
    case 'runs':
      return <FlowRunsView />;
    case 'artifacts':
      return <ArtifactsView />;
    case 'logs':
      return <GlobalLogsView />;
    case 'events':
      return <EventsView />;
    case 'deployments':
      return <DeploymentsView />;
    case 'pools':
      return <WorkPoolsView />;
    case 'concurrency':
      return <ConcurrencyView />;
    case 'automations':
      return <AutomationsView />;
    case 'blocks':
      return <BlocksView />;
    case 'variables':
      return <VariablesView />;
    case 'access':
      return <AccessView />;
    default:
      return <OverviewView />;
  }
}

export function App() {
  return (
    <QueryClientProvider client={queryClient}>
      <I18nProvider>
        <WorkbenchProvider>
          <Layout>
            <ActiveView />
          </Layout>
          <RunDrawer />
          <CommandPalette />
          <AuthModal />
          <MetricsModal />
          <WebhookModal />
          <ToastStack />
        </WorkbenchProvider>
      </I18nProvider>
    </QueryClientProvider>
  );
}
