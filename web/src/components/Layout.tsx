import React, { useEffect, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import {
  Activity,
  BarChart3,
  Blocks,
  FileCode2,
  Gauge,
  KeyRound,
  Layers,
  LayoutDashboard,
  Menu,
  Moon,
  PlayCircle,
  RefreshCw,
  ScrollText,
  Search,
  Server,
  ShieldCheck,
  Sparkles,
  Sun,
  Variable,
  X,
  Zap,
} from 'lucide-react';
import { ApiError, api } from '../lib/api';
import { buildTimeZoneOptions } from '../lib/timezone';
import { useI18n, type TranslationKey } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { RouteId } from '../types/api';
import { Select } from './ui/Primitives';

interface NavDef {
  id: RouteId;
  section: 'monitor' | 'operate';
  labelKey: TranslationKey;
  icon: React.ComponentType<{ className?: string }>;
}

export const NAV_ITEMS: NavDef[] = [
  { id: 'overview', section: 'monitor', labelKey: 'nav.overview', icon: LayoutDashboard },
  { id: 'runs', section: 'monitor', labelKey: 'nav.runs', icon: PlayCircle },
  { id: 'artifacts', section: 'monitor', labelKey: 'nav.artifacts', icon: Sparkles },
  { id: 'logs', section: 'monitor', labelKey: 'nav.logs', icon: ScrollText },
  { id: 'events', section: 'monitor', labelKey: 'nav.events', icon: Activity },
  { id: 'deployments', section: 'operate', labelKey: 'nav.deployments', icon: Layers },
  { id: 'pools', section: 'operate', labelKey: 'nav.pools', icon: Server },
  { id: 'concurrency', section: 'operate', labelKey: 'nav.concurrency', icon: Gauge },
  { id: 'automations', section: 'operate', labelKey: 'nav.automations', icon: Zap },
  { id: 'blocks', section: 'operate', labelKey: 'nav.blocks', icon: Blocks },
  { id: 'variables', section: 'operate', labelKey: 'nav.variables', icon: Variable },
  { id: 'access', section: 'operate', labelKey: 'nav.access', icon: ShieldCheck },
];

export function Layout({ children }: { children: React.ReactNode }) {
  const { t, lang, toggleLang } = useI18n();
  const {
    theme,
    toggleTheme,
    route,
    navigate,
    auth,
    refreshMs,
    setRefreshMs,
    timeZone,
    resolvedTimeZone,
    timeZoneOffset,
    setTimeZone,
    setCommandPaletteOpen,
    authModalOpen,
    setAuthModalOpen,
    setMetricsModalOpen,
    sseStatus,
    liveEvents,
    manualRefreshAll,
  } = useWorkbench();
  const [sidebarOpen, setSidebarOpen] = useState(false);

  useEffect(() => {
    if (!sidebarOpen) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setSidebarOpen(false);
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [sidebarOpen]);

  const statsQuery = useQuery({
    queryKey: ['stats'],
    queryFn: api.stats,
    refetchInterval: (query) => {
      const err = query.state.error;
      if (authModalOpen || (err instanceof ApiError && (err.status === 401 || err.status === 403))) {
        return false;
      }
      return refreshMs || false;
    },
    staleTime: 2500,
  });

  const stats = statsQuery.data;
  const hasCreds =
    (auth.mode === 'bearer' && Boolean(auth.apiKey.trim())) ||
    (auth.mode === 'basic' && Boolean(auth.username.trim() || auth.password));
  const authActive = hasCreds || Boolean(auth.workspace.trim());

  const sseMeta: Record<string, { color: string; bg: string; pulse?: boolean }> = {
    live: { color: 'var(--ok)', bg: 'var(--ok-soft)', pulse: true },
    connecting: { color: 'var(--info)', bg: 'var(--info-soft)', pulse: true },
    reconnecting: { color: 'var(--warn)', bg: 'var(--warn-soft)', pulse: true },
    paused: { color: 'var(--text-muted)', bg: 'var(--neutral-soft)' },
    error: { color: 'var(--bad)', bg: 'var(--bad-soft)' },
  };
  const sm = sseMeta[sseStatus] || sseMeta.connecting;

  const titleKey = `title.${route}` as TranslationKey;
  const subKey = `sub.${route}` as TranslationKey;

  const handleNav = (id: RouteId) => {
    navigate(id);
    setSidebarOpen(false);
  };

  const renderSection = (section: 'monitor' | 'operate') => (
    <div className="mb-4">
      <div className="mb-1.5 px-3 text-[10.5px] font-semibold uppercase tracking-[0.08em] text-[var(--text-muted)]">
        {t(section === 'monitor' ? 'section.monitor' : 'section.operate')}
      </div>
      <div className="flex flex-col gap-0.5">
        {NAV_ITEMS.filter((item) => item.section === section).map((item) => {
          const Icon = item.icon;
          const active = route === item.id;
          let badge: string | number | null = null;
          if (item.id === 'events' && liveEvents.length > 0) badge = liveEvents.length;
          else if (item.id === 'runs' && stats?.metrics.flow_runs_created) {
            badge = stats.metrics.flow_runs_created;
          }
          return (
            <button
              key={item.id}
              type="button"
              onClick={() => handleNav(item.id)}
              className={`group flex w-full cursor-pointer items-center gap-2.5 rounded-lg px-2.5 py-2 text-left text-[12.5px] font-medium transition-colors ${
                active
                  ? 'bg-[var(--accent-soft)] text-[var(--accent)]'
                  : 'text-[var(--text-secondary)] hover:bg-[var(--surface-hover)] hover:text-[var(--text)]'
              }`}
            >
              <Icon
                className={`h-4 w-4 shrink-0 ${
                  active ? 'text-[var(--accent)]' : 'text-[var(--text-muted)] group-hover:text-[var(--text-secondary)]'
                }`}
              />
              <span className="flex-1 truncate">{t(item.labelKey)}</span>
              {badge != null && (
                <span
                  className={`rounded-md px-1.5 py-0.5 font-mono-code text-[10px] tnum ${
                    active
                      ? 'bg-[var(--accent)]/15 text-[var(--accent)]'
                      : 'bg-[var(--surface-3)] text-[var(--text-muted)]'
                  }`}
                >
                  {badge}
                </span>
              )}
            </button>
          );
        })}
      </div>
    </div>
  );

  const sidebarContent = (
    <div className="flex h-full flex-col">
      <div className="flex h-14 items-center justify-between border-b border-[var(--border-subtle)] px-4">
        <button
          type="button"
          onClick={() => handleNav('overview')}
          className="flex cursor-pointer items-center gap-2.5 text-left"
        >
          <span className="flex h-7 w-7 items-center justify-center rounded-lg bg-gradient-to-br from-orange-500 to-orange-600 shadow-sm">
            <svg viewBox="0 0 28 28" className="h-5 w-5" fill="none" aria-hidden="true">
              <path
                d="M8 9.5h7.2a3.3 3.3 0 0 1 0 6.6H11v3.4"
                stroke="#fff"
                strokeWidth="2.4"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
              <path d="M14.6 16.1 19 20.5" stroke="#fff" strokeWidth="2.4" strokeLinecap="round" />
              <circle cx="20" cy="9.5" r="2.2" fill="#fff" />
            </svg>
          </span>
          <div className="leading-tight">
            <div className="text-[14px] font-bold tracking-tight text-[var(--text)]">rustflow</div>
            <div className="text-[10px] font-medium text-[var(--text-muted)]">
              {t('brand.subtitle')}
            </div>
          </div>
        </button>
        <button
          type="button"
          onClick={() => setSidebarOpen(false)}
          className="rf-btn rf-btn-ghost rf-btn-icon rf-btn-sm border-transparent lg:hidden"
          aria-label="Close navigation"
        >
          <X className="h-4 w-4" />
        </button>
      </div>

      <nav className="flex-1 overflow-y-auto px-3 py-4" aria-label="Primary navigation">
        {renderSection('monitor')}
        {renderSection('operate')}
      </nav>

      <div className="border-t border-[var(--border-subtle)] p-3">
        <div className="rounded-xl border border-[var(--border)] bg-[var(--surface)] p-3">
          <div className="mb-2 flex items-center justify-between">
            <span className="text-[10.5px] font-semibold uppercase tracking-wider text-[var(--text-muted)]">
              {t('sidebar.runtime')}
            </span>
            <span
              className="inline-flex items-center gap-1.5 rounded-full px-2 py-0.5 text-[10px] font-semibold"
              style={{ background: sm.bg, color: sm.color }}
            >
              <span
                className={`h-1.5 w-1.5 rounded-full ${sm.pulse ? 'rf-pulse' : ''}`}
                style={{ background: sm.color }}
              />
              {t(`sse.${sseStatus}` as TranslationKey)}
            </span>
          </div>
          <div className="space-y-1 text-[11.5px]">
            <div className="flex items-center justify-between">
              <span className="text-[var(--text-muted)]">{t('sidebar.storage')}</span>
              <span className="font-mono-code font-medium text-[var(--text-secondary)]">
                {stats?.storage_backend ?? '—'}
              </span>
            </div>
            <div className="flex items-center justify-between">
              <span className="text-[var(--text-muted)]">{t('sidebar.broker')}</span>
              <span className="font-mono-code font-medium text-[var(--text-secondary)]">
                {stats?.messaging_broker ?? '—'}
              </span>
            </div>
            <div className="flex items-center justify-between gap-2">
              <span className="text-[var(--text-muted)]">{t('sidebar.timezone')}</span>
              <span
                className="truncate font-mono-code font-medium text-[var(--text-secondary)]"
                title={`${resolvedTimeZone} (${timeZoneOffset})`}
              >
                {resolvedTimeZone} · {timeZoneOffset}
              </span>
            </div>
            <div className="pt-1.5 md:hidden">
              <Select
                id="mobile-display-timezone-select"
                ariaLabel={t('sidebar.timezone')}
                size="sm"
                value={timeZone}
                onValueChange={setTimeZone}
                className="w-full"
                contentClassName="w-[228px]"
                options={buildTimeZoneOptions(timeZone, lang)}
              />
            </div>
          </div>
          <div className="mt-2.5 flex flex-col gap-1 border-t border-[var(--border-subtle)] pt-2">
            <button
              type="button"
              onClick={() => setMetricsModalOpen(true)}
              className="flex cursor-pointer items-center gap-2 rounded-md px-2 py-1 text-[11.5px] text-[var(--text-secondary)] hover:bg-[var(--surface-hover)] hover:text-[var(--text)]"
            >
              <BarChart3 className="h-3.5 w-3.5 text-[var(--text-muted)]" />
              <span>{t('sidebar.metrics')}</span>
            </button>
            <a
              href="/docs"
              className="flex items-center gap-2 rounded-md px-2 py-1 text-[11.5px] text-[var(--text-secondary)] hover:bg-[var(--surface-hover)] hover:text-[var(--text)]"
            >
              <FileCode2 className="h-3.5 w-3.5 text-[var(--text-muted)]" />
              <span>{t('sidebar.apiDocs')}</span>
            </a>
          </div>
        </div>
      </div>
    </div>
  );

  return (
    <div className="flex h-full overflow-hidden bg-[var(--bg)]">
      {/* Desktop Sidebar */}
      <aside className="hidden w-[236px] shrink-0 border-r border-[var(--border)] bg-[var(--bg-sidebar)] lg:block">
        {sidebarContent}
      </aside>

      {/* Mobile Drawer Sidebar */}
      {sidebarOpen && (
        <div
          className="fixed inset-0 z-40 flex lg:hidden"
          role="dialog"
          aria-modal="true"
          aria-label={t('nav.overview')}
        >
          <div
            className="fixed inset-0 backdrop-blur-[2px]"
            style={{ background: 'var(--backdrop)' }}
            onClick={() => setSidebarOpen(false)}
          />
          <aside className="relative z-10 h-full w-[252px] border-r border-[var(--border)] bg-[var(--bg-sidebar)] shadow-[var(--shadow-lg)]">
            {sidebarContent}
          </aside>
        </div>
      )}

      {/* Main Column */}
      <div className="flex min-w-0 flex-1 flex-col overflow-hidden">
        <header
          className="sticky top-0 z-20 flex h-14 shrink-0 items-center justify-between gap-3 border-b border-[var(--border)] px-4 backdrop-blur-md lg:px-6"
          style={{ background: 'var(--bg-topbar)' }}
        >
          <div className="flex min-w-0 items-center gap-3">
            <button
              type="button"
              onClick={() => setSidebarOpen(true)}
              aria-label={t('sidebar.collapse')}
              className="rf-btn rf-btn-ghost rf-btn-icon bg-[var(--surface)] lg:hidden"
            >
              <Menu className="h-4 w-4" />
            </button>
            <div className="min-w-0">
              <h1 className="truncate text-[15px] font-semibold tracking-tight text-[var(--text)]">
                {t(titleKey)}
              </h1>
              <p className="hidden truncate text-[11.5px] text-[var(--text-muted)] md:block">
                {t(subKey)}
              </p>
            </div>
          </div>

          <div className="flex shrink-0 items-center gap-2">
            <button
              type="button"
              onClick={() => setCommandPaletteOpen(true)}
              aria-label={t('topbar.search')}
              className="flex h-[32px] w-8 cursor-pointer items-center justify-center gap-2 rounded-lg border border-[var(--border)] bg-[var(--surface)] px-0 text-[12px] text-[var(--text-muted)] transition-colors hover:border-[var(--border-strong)] hover:text-[var(--text-secondary)] sm:w-56 sm:justify-start sm:px-2.5"
            >
              <Search className="h-3.5 w-3.5 shrink-0" />
              <span className="hidden flex-1 truncate text-left sm:inline">{t('topbar.search')}</span>
              <kbd className="hidden rounded border border-[var(--border)] bg-[var(--surface-2)] px-1.5 py-0.5 font-mono-code text-[10px] sm:inline">
                Ctrl K
              </kbd>
            </button>

            <Select
              id="auto-refresh-select"
              ariaLabel="Auto refresh interval"
              size="md"
              value={String(refreshMs)}
              onValueChange={(v) => setRefreshMs(Number(v))}
              className="hidden min-w-[78px] sm:inline-flex"
              options={[
                { value: '0', label: t('topbar.off') },
                { value: '3000', label: '3s' },
                { value: '5000', label: '5s' },
                { value: '15000', label: '15s' },
                { value: '30000', label: '30s' },
              ]}
            />

            <Select
              id="display-timezone-select"
              ariaLabel={t('topbar.timezone')}
              size="md"
              value={timeZone}
              onValueChange={setTimeZone}
              className="hidden min-w-[84px] max-w-[128px] md:inline-flex"
              contentClassName="w-[270px]"
              options={buildTimeZoneOptions(timeZone, lang)}
            />

            <button
              type="button"
              onClick={manualRefreshAll}
              title={t('topbar.refresh')}
              aria-label={t('topbar.refresh')}
              className="rf-btn rf-btn-ghost rf-btn-icon bg-[var(--surface)]"
            >
              <RefreshCw className={`h-3.5 w-3.5 ${statsQuery.isFetching ? 'animate-spin' : ''}`} />
            </button>

            <button
              type="button"
              onClick={() => setAuthModalOpen(true)}
              className={`rf-btn ${
                authActive
                  ? 'border-[var(--ok)]/40 bg-[var(--ok-soft)] text-[var(--ok)] hover:border-[var(--ok)]/60'
                  : 'rf-btn-ghost bg-[var(--surface)]'
              }`}
              title={t('auth.title')}
            >
              <KeyRound className="h-3.5 w-3.5" />
              <span className="hidden md:inline">
                {auth.workspace
                  ? auth.workspace
                  : authActive
                    ? t('topbar.authActive')
                    : t('topbar.auth')}
              </span>
            </button>

            <button
              type="button"
              onClick={toggleLang}
              className="rf-btn rf-btn-ghost bg-[var(--surface)] font-medium"
              title="Switch language"
            >
              {lang === 'en' ? '中文' : 'EN'}
            </button>

            <button
              type="button"
              onClick={toggleTheme}
              title={t('topbar.theme')}
              aria-label={t('topbar.theme')}
              className="rf-btn rf-btn-ghost rf-btn-icon bg-[var(--surface)]"
            >
              {theme === 'dark' ? <Sun className="h-3.5 w-3.5" /> : <Moon className="h-3.5 w-3.5" />}
            </button>
          </div>
        </header>

        <main className="flex-1 overflow-y-auto px-4 py-5 lg:px-6">
          <div className="mx-auto flex w-full max-w-[1440px] flex-col gap-5">{children}</div>
        </main>
      </div>
    </div>
  );
}
