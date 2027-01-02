import React, { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import {
  api,
  buildAuthHeaders,
  loadStoredAuth,
  saveStoredAuth,
  setApiClientAuth,
  setOnUnauthorized,
} from '../lib/api';
import { streamSse } from '../lib/sse';
import {
  getTimeZoneOffsetLabel,
  isValidTimeZone,
  LOCAL_TIMEZONE,
  loadStoredTimeZone,
  resolveTimeZone,
  saveStoredTimeZone,
  setActiveTimeZone,
} from '../lib/timezone';
import type { AuthConfig, EventRecord, RouteId } from '../types/api';
import { readRunSearch, runSearchSuffix, type RunsNavPreset } from '../lib/runSearch';
export type { RunsNavPreset } from '../lib/runSearch';

export type Theme = 'dark' | 'light';
export type SseStatus = 'connecting' | 'live' | 'reconnecting' | 'paused' | 'error';

export interface ToastItem {
  id: number;
  message: string;
  kind: 'ok' | 'bad' | 'warn' | 'info';
}

const VALID_ROUTES = new Set<RouteId>([
  'overview',
  'runs',
  'waits',
  'artifacts',
  'logs',
  'events',
  'deployments',
  'pools',
  'concurrency',
  'automations',
  'blocks',
  'variables',
  'access',
]);

function parseHashRoute(): { route: RouteId; runId: string | null } {
  const raw = window.location.hash.split('?')[0].replace(/^#/, '').trim();
  if (!raw) return { route: 'overview', runId: null };
  if (raw.startsWith('runs/')) {
    const id = raw.slice(5).trim();
    return { route: 'runs', runId: id || null };
  }
  if (VALID_ROUTES.has(raw as RouteId)) {
    return { route: raw as RouteId, runId: null };
  }
  return { route: 'overview', runId: null };
}

function loadTheme(): Theme {
  try {
    const saved = localStorage.getItem('rf_theme');
    if (saved === 'light' || saved === 'dark') return saved;
  } catch {
    // ignore
  }
  return 'dark';
}

function loadRefreshMs(): number {
  try {
    const raw = localStorage.getItem('rf_refresh_ms');
    const n = raw != null ? Number(raw) : 5000;
    if ([0, 3000, 5000, 15000, 30000].includes(n)) return n;
  } catch {
    // ignore
  }
  return 5000;
}

interface NavigationOptions {
  runId?: string | null;
  runsPreset?: RunsNavPreset;
  poolName?: string;
}

interface WorkbenchContextValue {
  theme: Theme;
  toggleTheme: () => void;
  auth: AuthConfig;
  authVersion: number;
  setAuth: (next: AuthConfig) => void;
  refreshMs: number;
  setRefreshMs: (ms: number) => void;
  timeZone: string;
  resolvedTimeZone: string;
  timeZoneOffset: string;
  setTimeZone: (tz: string) => void;
  route: RouteId;
  navigate: (route: RouteId, opts?: NavigationOptions) => void;
  selectedPoolName: string | undefined;
  runsPreset: RunsNavPreset | null;
  clearRunsPreset: () => void;
  drawerRunId: string | null;
  openRunDrawer: (runId: string) => void;
  closeRunDrawer: () => void;
  commandPaletteOpen: boolean;
  setCommandPaletteOpen: (open: boolean) => void;
  authModalOpen: boolean;
  setAuthModalOpen: (open: boolean) => void;
  setSuppressAutoAuthModal: (suppress: boolean) => void;
  metricsModalOpen: boolean;
  setMetricsModalOpen: (open: boolean) => void;
  webhookModalOpen: boolean;
  setWebhookModalOpen: (open: boolean) => void;
  selectedEventId: string | null;
  setSelectedEventId: (id: string | null) => void;
  liveEvents: EventRecord[];
  clearLiveEvents: () => void;
  eventsPaused: boolean;
  toggleEventsPaused: () => void;
  sseStatus: SseStatus;
  toasts: ToastItem[];
  toast: (message: string, kind?: ToastItem['kind']) => void;
  dismissToast: (id: number) => void;
  manualRefreshAll: () => void;
}

const WorkbenchContext = createContext<WorkbenchContextValue | null>(null);

const SSE_URL =
  document.documentElement.dataset.sseUrl || '/api/v1/events/stream';

export function WorkbenchProvider({ children }: { children: React.ReactNode }) {
  const queryClient = useQueryClient();
  const [theme, setTheme] = useState<Theme>(loadTheme);
  const [auth, setAuthState] = useState<AuthConfig>(() => {
    const loaded = loadStoredAuth();
    setApiClientAuth(loaded);
    return loaded;
  });
  const [refreshMs, setRefreshMsState] = useState<number>(loadRefreshMs);
  const [timeZone, setTimeZoneState] = useState<string>(() => {
    const loaded = loadStoredTimeZone();
    setActiveTimeZone(loaded);
    return loaded;
  });
  const resolvedTimeZone = useMemo(() => resolveTimeZone(timeZone), [timeZone]);
  const timeZoneOffset = useMemo(() => getTimeZoneOffsetLabel(resolvedTimeZone), [resolvedTimeZone]);
  const [route, setRoute] = useState<RouteId>(() => parseHashRoute().route);
  const [drawerRunId, setDrawerRunId] = useState<string | null>(() => parseHashRoute().runId);
  const [runsPreset, setRunsPreset] = useState<RunsNavPreset | null>(null);
  const [selectedPoolName, setSelectedPoolName] = useState<string>();
  const [commandPaletteOpen, setCommandPaletteOpen] = useState(false);
  const [authModalOpen, setAuthModalOpen] = useState(false);
  const [metricsModalOpen, setMetricsModalOpen] = useState(false);
  const [webhookModalOpen, setWebhookModalOpen] = useState(false);
  const [selectedEventId, setSelectedEventId] = useState<string | null>(null);
  const [liveEvents, setLiveEvents] = useState<EventRecord[]>([]);
  const [eventsPaused, setEventsPaused] = useState(false);
  const [sseStatus, setSseStatus] = useState<SseStatus>('connecting');
  const [toasts, setToasts] = useState<ToastItem[]>([]);
  const [authVersion, setAuthVersion] = useState(0);

  const toastSeqRef = useRef(1);
  const authPromptedRef = useRef(false);
  const suppressAutoAuthRef = useRef(false);
  const drawerRunIdRef = useRef<string | null>(drawerRunId);
  const eventsPausedRef = useRef(eventsPaused);
  drawerRunIdRef.current = drawerRunId;
  eventsPausedRef.current = eventsPaused;

  const setSuppressAutoAuthModal = useCallback((suppress: boolean) => {
    suppressAutoAuthRef.current = suppress;
  }, []);

  const toast = useCallback((message: string, kind: ToastItem['kind'] = 'ok') => {
    const id = toastSeqRef.current++;
    setToasts((prev) => [...prev.slice(-4), { id, message, kind }]);
  }, []);

  const dismissToast = useCallback((id: number) => {
    setToasts((prev) => prev.filter((item) => item.id !== id));
  }, []);

  useEffect(() => {
    document.documentElement.setAttribute('data-theme', theme);
    try {
      localStorage.setItem('rf_theme', theme);
    } catch {
      // ignore
    }
  }, [theme]);

  const toggleTheme = useCallback(() => {
    setTheme((prev) => (prev === 'dark' ? 'light' : 'dark'));
  }, []);

  const setRefreshMs = useCallback((ms: number) => {
    setRefreshMsState(ms);
    try {
      localStorage.setItem('rf_refresh_ms', String(ms));
    } catch {
      // ignore
    }
  }, []);

  const setTimeZone = useCallback((tz: string) => {
    const normalized = isValidTimeZone(tz) ? tz : LOCAL_TIMEZONE;
    setActiveTimeZone(normalized);
    saveStoredTimeZone(normalized);
    setTimeZoneState(normalized);
  }, []);

  const setAuth = useCallback(
    (next: AuthConfig) => {
      setAuthState(next);
      setApiClientAuth(next);
      saveStoredAuth(next);
      authPromptedRef.current = false;
      suppressAutoAuthRef.current = false;
      setToasts([]);
      setLiveEvents([]);
      setSelectedEventId(null);
      setCommandPaletteOpen(false);
      setMetricsModalOpen(false);
      setWebhookModalOpen(false);
      setRunsPreset(null);
      setSelectedPoolName(undefined);
      // Preserve a deep link when initially signing in to its workspace.
      if ((drawerRunIdRef.current || route === 'runs') && (auth.workspace !== next.workspace || auth.mode !== 'none')) {
        setDrawerRunId(null);
        window.history.replaceState(null, '', `#${route}`);
      }
      setAuthVersion((v) => v + 1);
      queryClient.clear();
    },
    [auth, queryClient, route]
  );

  useEffect(() => {
    setOnUnauthorized(() => {
      if (!suppressAutoAuthRef.current && !authPromptedRef.current) {
        authPromptedRef.current = true;
        setAuthModalOpen(true);
      }
    });
    return () => setOnUnauthorized(null);
  }, []);

  const navigate = useCallback(
    (nextRoute: RouteId, opts?: NavigationOptions) => {
      setRoute(nextRoute);
      setSelectedPoolName(nextRoute === 'pools' ? opts?.poolName : undefined);
      setRunsPreset(nextRoute === 'runs' ? opts?.runsPreset ?? {} : null);
      setDrawerRunId(opts?.runId ?? null);
      const suffix = nextRoute === 'runs' ? runSearchSuffix(opts?.runsPreset ?? {}) : '';
      const nextHash = (opts?.runId ? `#runs/${opts.runId}` : `#${nextRoute}`) + suffix;
      if (window.location.hash !== nextHash) window.history.pushState(null, '', nextHash);
    },
    []
  );

  const openRunDrawer = useCallback((runId: string) => {
    setDrawerRunId(runId);
    const hash = window.location.hash;
    const suffix = hash.startsWith('#runs') && hash.includes('?') ? hash.slice(hash.indexOf('?')) : '';
    const nextHash = `#runs/${runId}${suffix}`;
    if (hash === nextHash) return;
    if (hash.startsWith('#runs/')) window.history.replaceState(window.history.state, '', nextHash);
    else window.history.pushState({ runOrigin: hash || '#overview' }, '', nextHash);
  }, []);

  const closeRunDrawer = useCallback(() => {
    setDrawerRunId(null);
    const hash = window.location.hash;
    const suffix = route === 'runs' && hash.includes('?') ? hash.slice(hash.indexOf('?')) : '';
    const nextHash = `#${route}${suffix}`;
    if (window.history.state?.runOrigin === nextHash) window.history.back();
    else if (hash !== nextHash) window.history.replaceState(null, '', nextHash);
  }, [route]);

  const clearRunsPreset = useCallback(() => setRunsPreset(null), []);
  const clearLiveEvents = useCallback(() => {
    setLiveEvents([]);
    setSelectedEventId(null);
  }, []);
  const toggleEventsPaused = useCallback(() => setEventsPaused((p) => !p), []);

  const manualRefreshAll = useCallback(() => {
    queryClient.invalidateQueries();
  }, [queryClient]);

  useEffect(() => {
    const onHash = () => {
      const parsed = parseHashRoute();
      setRoute(parsed.route);
      setRunsPreset(parsed.route === 'runs' ? readRunSearch(window.location.hash) : null);
      setSelectedPoolName(undefined);
      setDrawerRunId(parsed.runId);
    };
    window.addEventListener('hashchange', onHash);
    return () => window.removeEventListener('hashchange', onHash);
  }, []);

  // Global keyboard shortcuts: Ctrl/Cmd+K, /, r, Escape
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      const target = e.target as HTMLElement | null;
      const tag = (target?.tagName || '').toLowerCase();
      const role = target?.getAttribute?.('role') ?? '';
      const typing =
        tag === 'input' ||
        tag === 'textarea' ||
        tag === 'select' ||
        role === 'combobox' ||
        role === 'listbox' ||
        role === 'option' ||
        Boolean(target?.isContentEditable);
      const popupOpen = Boolean(
        document.querySelector(
          '[data-radix-popper-content-wrapper], [role="dialog"], [role="listbox"][data-state="open"]'
        )
      );

      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault();
        setCommandPaletteOpen((open) => !open);
        return;
      }
      if (!typing && !popupOpen && e.key === '/') {
        e.preventDefault();
        setCommandPaletteOpen(true);
        return;
      }
      if (!typing && !popupOpen && e.key === 'r' && !e.ctrlKey && !e.metaKey && !e.altKey) {
        manualRefreshAll();
        return;
      }
      if (e.key === 'Escape') {
        if (e.defaultPrevented) return;
        if (document.querySelector('[data-radix-popper-content-wrapper], [role="listbox"][data-state="open"]')) return;
        if (commandPaletteOpen) setCommandPaletteOpen(false);
        else if (authModalOpen) setAuthModalOpen(false);
        else if (metricsModalOpen) setMetricsModalOpen(false);
        else if (webhookModalOpen) setWebhookModalOpen(false);
        else if (drawerRunId) closeRunDrawer();
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [
    authModalOpen,
    closeRunDrawer,
    commandPaletteOpen,
    drawerRunId,
    manualRefreshAll,
    metricsModalOpen,
    webhookModalOpen,
  ]);

  // Seed recent persisted events once per auth context so Overview & Events show data immediately
  useEffect(() => {
    let cancelled = false;
    api
      .listEvents({ limit: 50 })
      .then((res) => {
        if (cancelled || !Array.isArray(res?.events) || res.events.length === 0) return;
        setLiveEvents((prev) => {
          const seen = new Set(prev.map((e) => e.id));
          const merged = [...prev];
          for (const ev of res.events) {
            if (!seen.has(ev.id)) {
              seen.add(ev.id);
              merged.push(ev);
            }
          }
          return merged.slice(0, 300);
        });
      })
      .catch(() => {
        // ignore initial seed failures (e.g. unauthenticated before login)
      });
    return () => {
      cancelled = true;
    };
  }, [auth, authVersion]);

  // Global fetch-based SSE stream + debounced selective query invalidation
  useEffect(() => {
    const controller = new AbortController();
    const pendingKeys = new Set<string>();
    const pendingRunIds = new Set<string>();
    let debounceTimer: number | null = null;

    const flushInvalidations = () => {
      debounceTimer = null;
      for (const k of pendingKeys) {
        queryClient.invalidateQueries({ queryKey: [k] });
      }
      for (const id of pendingRunIds) {
        queryClient.invalidateQueries({ queryKey: ['flow-run', id] });
        queryClient.invalidateQueries({ queryKey: ['flow-run-transitions', id] });
      }
      pendingKeys.clear();
      pendingRunIds.clear();
    };

    const scheduleInvalidation = (ev: EventRecord) => {
      if (ev.name.startsWith('rustflow.flow-run.')) {
        pendingKeys.add('stats');
        pendingKeys.add('flow-runs');
        if (drawerRunIdRef.current && ev.resource_id === drawerRunIdRef.current) {
          pendingRunIds.add(ev.resource_id);
        }
      } else if (ev.name.startsWith('rustflow.task-run.')) {
        pendingKeys.add('stats');
        if (drawerRunIdRef.current) {
          pendingRunIds.add(drawerRunIdRef.current);
        }
      } else if (ev.name.startsWith('rustflow.worker.')) {
        pendingKeys.add('workers');
        pendingKeys.add('overview');
      } else if (ev.name.startsWith('rustflow.automation.')) {
        pendingKeys.add('stats');
        pendingKeys.add('automations');
        pendingKeys.add('overview');
      } else if (ev.name.startsWith('rustflow.webhook.')) {
        pendingKeys.add('stats');
      }
      if (pendingKeys.size > 0 || pendingRunIds.size > 0) {
        if (debounceTimer == null) {
          debounceTimer = window.setTimeout(flushInvalidations, 450);
        }
      }
    };

    setSseStatus('connecting');
    void streamSse(SSE_URL, {
      headers: buildAuthHeaders(auth),
      signal: controller.signal,
      onOpen: () => setSseStatus('live'),
      onError: (_err, fatal, status) => {
        if (fatal) {
          setSseStatus('error');
          if (status === 401 && !suppressAutoAuthRef.current && !authPromptedRef.current) {
            authPromptedRef.current = true;
            setAuthModalOpen(true);
          }
        } else {
          setSseStatus('reconnecting');
        }
      },
      onMessage: (frame) => {
        try {
          const ev = JSON.parse(frame.data) as EventRecord;
          if (!ev || !ev.id) return;
          if (!eventsPausedRef.current) {
            setLiveEvents((prev) => {
              if (prev.some((x) => x.id === ev.id)) return prev;
              return [ev, ...prev].slice(0, 300);
            });
          }
          scheduleInvalidation(ev);
        } catch {
          // ignore malformed frames
        }
      },
    });

    return () => {
      controller.abort();
      if (debounceTimer != null) window.clearTimeout(debounceTimer);
    };
  }, [auth, authVersion, queryClient]);

  const effectiveSseStatus: SseStatus = eventsPaused ? 'paused' : sseStatus;

  const value = useMemo<WorkbenchContextValue>(
    () => ({
      theme,
      toggleTheme,
      auth,
      authVersion,
      setAuth,
      refreshMs,
      setRefreshMs,
      timeZone,
      resolvedTimeZone,
      timeZoneOffset,
      setTimeZone,
      route,
      navigate,
      selectedPoolName,
      runsPreset,
      clearRunsPreset,
      drawerRunId,
      openRunDrawer,
      closeRunDrawer,
      commandPaletteOpen,
      setCommandPaletteOpen,
      authModalOpen,
      setAuthModalOpen,
      setSuppressAutoAuthModal,
      metricsModalOpen,
      setMetricsModalOpen,
      webhookModalOpen,
      setWebhookModalOpen,
      selectedEventId,
      setSelectedEventId,
      liveEvents,
      clearLiveEvents,
      eventsPaused,
      toggleEventsPaused,
      sseStatus: effectiveSseStatus,
      toasts,
      toast,
      dismissToast,
      manualRefreshAll,
    }),
    [
      auth,
      authVersion,
      authModalOpen,
      clearLiveEvents,
      clearRunsPreset,
      closeRunDrawer,
      commandPaletteOpen,
      dismissToast,
      drawerRunId,
      effectiveSseStatus,
      eventsPaused,
      liveEvents,
      manualRefreshAll,
      metricsModalOpen,
      navigate,
      openRunDrawer,
      refreshMs,
      resolvedTimeZone,
      route,
      runsPreset,
      selectedEventId,
      selectedPoolName,
      setAuth,
      setRefreshMs,
      setSuppressAutoAuthModal,
      setTimeZone,
      theme,
      timeZone,
      timeZoneOffset,
      toast,
      toasts,
      toggleEventsPaused,
      toggleTheme,
      webhookModalOpen,
    ]
  );

  // Query eviction alone leaves revealed values, form drafts and selected rows
  // in component state. Give each connection a fresh set of view instances.
  return <WorkbenchContext.Provider key={authVersion} value={value}>{children}</WorkbenchContext.Provider>;
}

export function useWorkbench(): WorkbenchContextValue {
  const ctx = useContext(WorkbenchContext);
  if (!ctx) throw new Error('useWorkbench must be used within WorkbenchProvider');
  return ctx;
}
