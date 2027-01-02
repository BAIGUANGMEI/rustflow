import React, { useEffect, useMemo, useRef, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import {
  ArrowRight,
  BarChart3,
  Blocks,
  FileCode2,
  KeyRound,
  Languages,
  Layers,
  PlayCircle,
  Search,
  Server,
  SunMoon,
  Webhook,
} from 'lucide-react';
import { api } from '../lib/api';
import { lookupQueries } from '../lib/lookupQueries';
import { usePoolSummaries } from '../lib/workPools';
import { useDialogFocus } from '../lib/useDialogFocus';
import { useRunSearch } from '../lib/runSearch';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import { NAV_ITEMS } from './Layout';
import { stateMeta } from '../lib/format';

interface PaletteItem {
  id: string;
  group: string;
  label: string;
  hint?: string;
  icon: React.ReactNode;
  run: () => void;
  keywords?: string;
}

export function CommandPalette() {
  const { t, lang, toggleLang } = useI18n();
  const {
    commandPaletteOpen,
    setCommandPaletteOpen,
    navigate,
    openRunDrawer,
    toggleTheme,
    setAuthModalOpen,
    setMetricsModalOpen,
    setWebhookModalOpen,
  } = useWorkbench();

  const [query, setQuery] = useState('');
  const [activeIdx, setActiveIdx] = useState(0);
  const panel = useDialogFocus<HTMLDivElement>(commandPaletteOpen);
  const selected = useRef<HTMLButtonElement>(null);

  const flowsQ = useQuery({
    ...lookupQueries.flows,
    enabled: commandPaletteOpen,
    staleTime: 15_000,
  });
  const depsQ = useQuery({
    ...lookupQueries.deployments,
    enabled: commandPaletteOpen,
    staleTime: 15_000,
  });
  const runQuery = useRunSearch(query);
  const runsQ = useQuery({
    queryKey: ['flow-runs', 'palette', runQuery],
    queryFn: () => api.listFlowRuns({ limit: 25, offset: 0, q: runQuery }),
    enabled: commandPaletteOpen,
    staleTime: 10_000,
  });
  const poolsQ = usePoolSummaries(commandPaletteOpen);
  const blocksQ = useQuery({
    ...lookupQueries.blocks,
    enabled: commandPaletteOpen,
    staleTime: 15_000,
  });

  useEffect(() => {
    if (commandPaletteOpen) {
      setQuery('');
      setActiveIdx(0);
    }
  }, [commandPaletteOpen]);

  const items = useMemo<PaletteItem[]>(() => {
    const close = () => setCommandPaletteOpen(false);
    const list: PaletteItem[] = [];

    for (const nav of NAV_ITEMS) {
      const Icon = nav.icon;
      list.push({
        id: `nav:${nav.id}`,
        group: t('cmd.groupViews'),
        label: t(nav.labelKey),
        hint: `#${nav.id}`,
        icon: <Icon className="h-4 w-4" />,
        run: () => {
          navigate(nav.id);
          close();
        },
        keywords: `${nav.id} ${nav.section}`,
      });
    }

    list.push(
      {
        id: 'act:theme',
        group: t('cmd.groupActions'),
        label: t('cmd.toggleTheme'),
        icon: <SunMoon className="h-4 w-4" />,
        run: () => {
          toggleTheme();
          close();
        },
        keywords: 'dark light theme color',
      },
      {
        id: 'act:lang',
        group: t('cmd.groupActions'),
        label: t('cmd.toggleLang'),
        icon: <Languages className="h-4 w-4" />,
        run: () => {
          toggleLang();
          close();
        },
        keywords: 'language english chinese zh en',
      },
      {
        id: 'act:auth',
        group: t('cmd.groupActions'),
        label: t('cmd.openAuth'),
        icon: <KeyRound className="h-4 w-4" />,
        run: () => {
          close();
          setAuthModalOpen(true);
        },
        keywords: 'auth login bearer basic api key workspace',
      },
      {
        id: 'act:webhook',
        group: t('cmd.groupActions'),
        label: t('cmd.openWebhook'),
        icon: <Webhook className="h-4 w-4" />,
        run: () => {
          close();
          setWebhookModalOpen(true);
        },
        keywords: 'webhook trigger test event',
      },
      {
        id: 'act:metrics',
        group: t('cmd.groupActions'),
        label: t('cmd.openMetrics'),
        icon: <BarChart3 className="h-4 w-4" />,
        run: () => {
          close();
          setMetricsModalOpen(true);
        },
        keywords: 'prometheus metrics scrape',
      },
      {
        id: 'act:docs',
        group: t('cmd.groupActions'),
        label: t('cmd.openDocs'),
        icon: <FileCode2 className="h-4 w-4" />,
        run: () => {
          close();
          window.location.href = '/docs';
        },
        keywords: 'openapi swagger api docs',
      }
    );

    for (const d of depsQ.data?.deployments || []) {
      list.push({
        id: `dep:${d.id}`,
        group: t('cmd.groupDeployments'),
        label: d.name,
        hint: d.entrypoint || (d.paused ? t('label.paused') : t('label.active')),
        icon: <Layers className="h-4 w-4" />,
        run: () => {
          navigate('runs', { runsPreset: { deployment_id: d.id } });
          close();
        },
        keywords: `${d.name} ${d.entrypoint || ''}`,
      });
    }

    for (const f of flowsQ.data?.flows || []) {
      list.push({
        id: `flow:${f.id}`,
        group: t('cmd.groupFlows'),
        label: `${f.namespace}/${f.name}`,
        hint: f.id.slice(0, 8),
        icon: <ArrowRight className="h-4 w-4" />,
        run: () => {
          navigate('runs', { runsPreset: { flow_id: f.id } });
          close();
        },
        keywords: `${f.namespace} ${f.name}`,
      });
    }

    for (const r of runsQ.data?.flow_runs || []) {
      const m = stateMeta(r.state_type, lang);
      list.push({
        id: `run:${r.id}`,
        group: t('cmd.groupRuns'),
        label: r.name,
        hint: `${m.label} · ${r.id.slice(0, 8)}`,
        icon: <PlayCircle className="h-4 w-4" style={{ color: m.color }} />,
        run: () => {
          close();
          navigate('runs');
          openRunDrawer(r.id);
        },
        keywords: `${r.name} ${r.id} ${r.state_type} ${runQuery}`,
      });
    }

    for (const p of poolsQ.data || []) {
      list.push({
        id: `pool:${p.id}`,
        group: t('cmd.groupPools'),
        label: p.name,
        hint: p.pool_type,
        icon: <Server className="h-4 w-4" />,
        run: () => {
          navigate('pools', { poolName: p.name });
          close();
        },
        keywords: `${p.name} ${p.pool_type}`,
      });
    }

    for (const b of blocksQ.data?.blocks || []) {
      list.push({
        id: `block:${b.id}`,
        group: t('cmd.groupBlocks'),
        label: `${b.block_type_slug}/${b.name}`,
        hint: b.description || undefined,
        icon: <Blocks className="h-4 w-4" />,
        run: () => {
          navigate('blocks');
          close();
        },
        keywords: `${b.block_type_slug} ${b.name} ${b.description || ''}`,
      });
    }

    return list;
  }, [
    blocksQ.data,
    depsQ.data,
    flowsQ.data,
    navigate,
    openRunDrawer,
    poolsQ.data,
    runsQ.data,
    runQuery,
    setAuthModalOpen,
    setCommandPaletteOpen,
    setMetricsModalOpen,
    setWebhookModalOpen,
    t,
    lang,
    toggleLang,
    toggleTheme,
  ]);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return items.slice(0, 32);
    return items
      .filter((it) => {
        const hay = `${it.group} ${it.label} ${it.hint || ''} ${it.keywords || ''}`.toLowerCase();
        return hay.includes(q);
      })
      .slice(0, 40);
  }, [items, query]);

  useEffect(() => {
    setActiveIdx(0);
  }, [query]);

  useEffect(() => {
    if (!commandPaletteOpen) return;
    if (activeIdx >= filtered.length && activeIdx > 0) setActiveIdx(0);
    else selected.current?.scrollIntoView?.({ block: 'nearest' });
  }, [commandPaletteOpen, activeIdx, filtered.length]);

  if (!commandPaletteOpen) return null;

  const onKeyDown = (e: React.KeyboardEvent) => {
    if (e.nativeEvent.isComposing) return;
    if (e.key === 'ArrowDown') {
      e.preventDefault();
      setActiveIdx((i) => Math.max(0, Math.min(filtered.length - 1, i + 1)));
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      setActiveIdx((i) => Math.max(0, i - 1));
    } else if (e.key === 'Enter') {
      e.preventDefault();
      filtered[activeIdx]?.run();
    } else if (e.key === 'Escape') {
      e.preventDefault();
      setCommandPaletteOpen(false);
    }
  };

  let lastGroup = '';

  return (
    <div
      className="fixed inset-0 z-[70] flex items-start justify-center px-4 pt-[12vh]"
      ref={panel}
      tabIndex={-1}
      role="dialog"
      aria-modal="true"
      aria-label={t('a11y.palette')}
    >
      <div
        className="absolute inset-0 backdrop-blur-[2px]"
        style={{ background: 'var(--backdrop)' }}
        onClick={() => setCommandPaletteOpen(false)}
      />
      <div className="relative z-10 w-full max-w-xl overflow-hidden rounded-2xl border border-[var(--border-strong)] bg-[var(--surface)] shadow-[var(--shadow-lg)]">
        <div className="flex items-center gap-2.5 border-b border-[var(--border)] px-4 py-3">
          <Search className="h-4 w-4 text-[var(--text-muted)]" />
          <input
            data-initial-focus
            aria-label={t('cmd.placeholder')}
            type="text"
            value={query}
            maxLength={256}
            onChange={(e) => setQuery(e.target.value)}
            onKeyDown={onKeyDown}
            placeholder={t('cmd.placeholder')}
            className="w-full bg-transparent text-base text-[var(--text)] outline-none placeholder:text-[var(--text-muted)]"
          />
          <kbd className="rounded border border-[var(--border)] bg-[var(--surface-2)] px-1.5 py-0.5 font-mono-code text-xs text-[var(--text-muted)]">
            Esc
          </kbd>
        </div>

        <span role="status" className="sr-only">
          {filtered[activeIdx] && `${activeIdx + 1} / ${filtered.length} · ${filtered[activeIdx].label}`}
        </span>
        <div className="max-h-[min(58dvh,420px)] overflow-y-auto p-2">
          {filtered.length === 0 ? (
            <div className="py-10 text-center text-sm text-[var(--text-muted)]">
              {t('cmd.empty')}
            </div>
          ) : (
            filtered.map((item, idx) => {
              const showHeader = item.group !== lastGroup;
              lastGroup = item.group;
              const isSelected = idx === activeIdx;
              return (
                <React.Fragment key={item.id}>
                  {showHeader && (
                    <div className="px-2.5 pb-1 pt-2.5 text-xs font-semibold uppercase tracking-[0.08em] text-[var(--text-muted)]">
                      {item.group}
                    </div>
                  )}
                  <button
                    type="button"
                    ref={isSelected ? selected : undefined}
                    aria-current={isSelected ? 'true' : undefined}
                    onMouseEnter={() => setActiveIdx(idx)}
                    onClick={item.run}
                    className={`flex min-h-11 w-full cursor-pointer items-center gap-2.5 rounded-lg px-2.5 py-2 text-left text-sm transition-colors ${
                      isSelected
                        ? 'bg-[var(--accent-soft)] text-[var(--text)]'
                        : 'text-[var(--text-secondary)] hover:bg-[var(--surface-hover)]'
                    }`}
                  >
                    <span className={isSelected ? 'text-[var(--accent)]' : 'text-[var(--text-muted)]'}>
                      {item.icon}
                    </span>
                    <span className="flex-1 truncate font-medium">{item.label}</span>
                    {item.hint && (
                      <span className="max-w-[180px] truncate font-mono-code text-xs text-[var(--text-muted)]">
                        {item.hint}
                      </span>
                    )}
                  </button>
                </React.Fragment>
              );
            })
          )}
        </div>
      </div>
    </div>
  );
}
