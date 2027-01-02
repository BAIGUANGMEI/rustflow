import { useMemo, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Pause, Play, Search, Trash2, Webhook } from 'lucide-react';
import { DeliveryPanel } from './DeliveryPanel';
import { api } from '../lib/api';
import { formatClock, formatIsoWithOffset } from '../lib/format';
import { useI18n } from '../i18n';
import { useWorkbench } from '../context/WorkbenchContext';
import type { EventRecord } from '../types/api';
import { CodeBlock, EmptyState, QueryErrorBanner, SegmentedControl } from '../components/ui/Primitives';

export function EventsView() {
  const { t } = useI18n();
  const {
    liveEvents,
    clearLiveEvents,
    eventsPaused,
    toggleEventsPaused,
    selectedEventId,
    setSelectedEventId,
    setWebhookModalOpen,
    openRunDrawer,
    resolvedTimeZone,
  } = useWorkbench();

  const { data: session } = useQuery({ queryKey: ['whoami'], queryFn: api.whoami });
  const canReview = session?.principal?.role === 'admin' && session.principal.workspace === '*';
  const [chosen, setMode] = useState<'live' | 'history' | 'delivery'>(() =>
    window.location.hash === '#events?view=delivery' ? 'delivery' : 'live'
  );
  const mode = chosen === 'delivery' && !canReview ? 'live' : chosen;
  const [prefix, setPrefix] = useState('');
  const [kind, setKind] = useState('');
  const [appliedHistory, setAppliedHistory] = useState({ prefix: '', kind: '' });

  const historyQ = useQuery({
    queryKey: ['events-history', appliedHistory],
    queryFn: () =>
      api.listEvents({
        name_prefix: appliedHistory.prefix.trim() || undefined,
        resource_kind: appliedHistory.kind.trim() || undefined,
        limit: 150,
      }),
    enabled: mode === 'history',
  });

  const events = useMemo<EventRecord[]>(() => {
    if (mode === 'history') return historyQ.data?.events ?? [];
    const p = prefix.trim().toLowerCase();
    const k = kind.trim().toLowerCase();
    return liveEvents.filter((ev) => {
      if (p && !ev.name.toLowerCase().startsWith(p)) return false;
      if (k && ev.resource_kind.toLowerCase() !== k) return false;
      return true;
    });
  }, [historyQ.data, kind, liveEvents, mode, prefix]);

  const selected = events.find((e) => e.id === selectedEventId) ?? events[0] ?? null;

  return (
    <div className="flex flex-col gap-4">
      {mode === 'history' && historyQ.error && (
        <QueryErrorBanner error={historyQ.error} onRetry={() => void historyQ.refetch()} />
      )}
      <div className="rf-card flex flex-wrap items-center justify-between gap-2.5 p-4">
        <div className="flex min-w-0 flex-wrap items-center gap-2">
          <SegmentedControl<'live' | 'history' | 'delivery'>
            size="xs"
            ariaLabel="Event stream mode"
            value={mode}
            onChange={setMode}
            options={[
              { value: 'live', label: t('label.liveSse') },
              { value: 'history', label: t('label.history') },
              ...(canReview ? [{ value: 'delivery' as const, label: t('delivery.title') }] : []),
            ]}
          />

          {mode !== 'delivery' && <>
          <input
            className="rf-input w-52 font-mono-code"
            value={prefix}
            onChange={(e) => setPrefix(e.target.value)}
            placeholder={t('events.prefixPlaceholder')}
          />
          <input
            className="rf-input w-40 font-mono-code"
            value={kind}
            onChange={(e) => setKind(e.target.value)}
            placeholder={t('events.kindPlaceholder')}
          />
          </>}
          {mode === 'history' && (
            <button
              type="button"
              className="rf-btn rf-btn-primary"
              onClick={() => setAppliedHistory({ prefix, kind })}
            >
              <Search className="h-3.5 w-3.5" />
              <span>{t('btn.query')}</span>
            </button>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          {mode === 'live' && (
            <>
              <button
                type="button"
                className="rf-btn rf-btn-ghost"
                onClick={toggleEventsPaused}
              >
                {eventsPaused ? <Play className="h-3.5 w-3.5" /> : <Pause className="h-3.5 w-3.5" />}
                <span>{eventsPaused ? t('btn.resume') : t('btn.pause')}</span>
              </button>
              <button
                type="button"
                className="rf-btn rf-btn-ghost rf-btn-icon"
                onClick={clearLiveEvents}
                title={t('btn.clear')}
                aria-label={t('btn.clear')}
              >
                <Trash2 className="h-3.5 w-3.5" />
              </button>
            </>
          )}
          <button
            type="button"
            className="rf-btn rf-btn-ghost"
            onClick={() => setWebhookModalOpen(true)}
          >
            <Webhook className="h-3.5 w-3.5 text-[var(--accent)]" />
            <span>{t('btn.testWebhook')}</span>
          </button>
        </div>
      </div>

      {mode === 'delivery' ? <DeliveryPanel /> : (
      <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
        <div className="rf-card overflow-hidden xl:col-span-7">
          <div className="max-h-[62vh] divide-y divide-[var(--border-subtle)] overflow-y-auto">
            {events.length === 0 ? (
              <EmptyState message={t('events.empty')} />
            ) : (
              events.map((ev) => {
                const active = selected?.id === ev.id;
                return (
                  <button
                    key={ev.id}
                    type="button"
                    onClick={() => setSelectedEventId(ev.id)}
                    className={`flex w-full cursor-pointer items-center justify-between gap-3 px-4 py-2.5 text-left transition-colors ${
                      active ? 'bg-[var(--accent-soft)]' : 'hover:bg-[var(--surface-hover)]'
                    }`}
                  >
                    <div className="min-w-0">
                      <div className="truncate font-mono-code text-caption font-medium text-[var(--text)]">
                        {ev.name}
                      </div>
                      <div className="truncate font-mono-code text-xs text-[var(--text-muted)]">
                        {ev.resource_kind}:{ev.resource_id}
                      </div>
                    </div>
                    <span
                      className="shrink-0 font-mono-code text-xs tnum text-[var(--text-muted)]"
                      title={formatIsoWithOffset(ev.occurred_at, resolvedTimeZone)}
                    >
                      {formatClock(ev.occurred_at, resolvedTimeZone)}
                    </span>
                  </button>
                );
              })
            )}
          </div>
        </div>

        <div className="rf-card flex flex-col gap-3 p-4 xl:col-span-5">
          {!selected ? (
            <EmptyState message={t('events.selectHint')} />
          ) : (
            <>
              <div className="flex flex-wrap items-start justify-between gap-2">
                <div className="min-w-0">
                  <div className="truncate font-mono-code text-sm font-semibold text-[var(--text)]">
                    {selected.name}
                  </div>
                  <div className="mt-1 font-mono-code text-xs text-[var(--text-muted)]">
                    {formatIsoWithOffset(selected.occurred_at, resolvedTimeZone)} · {selected.resource_kind}
                  </div>
                </div>
                {selected.resource_kind === 'flow_run' && selected.resource_id && (
                  <button
                    type="button"
                    className="rf-btn rf-btn-primary rf-btn-xs"
                    onClick={() => openRunDrawer(selected.resource_id)}
                  >
                    {t('events.openResource')}
                  </button>
                )}
              </div>
              <div className="rounded-lg border border-[var(--border)] bg-[var(--surface-2)] px-3 py-2 font-mono-code text-xs text-[var(--text-secondary)]">
                resource_id: {selected.resource_id}
              </div>
              <CodeBlock value={selected.payload} maxHeight="420px" />
            </>
          )}
        </div>
      </div>)}
    </div>
  );
}
