import { useEffect, useMemo, useRef, useState } from 'react';
import {
  ArrowDownToLine,
  ChevronDown,
  ChevronRight,
  Copy,
  Download,
  Radio,
  Trash2,
  WrapText,
} from 'lucide-react';
import type { LogEntry, TaskRun } from '../../types/api';
import { formatClock, formatIsoShort } from '../../lib/format';
import { useI18n } from '../../i18n';
import { useWorkbench } from '../../context/WorkbenchContext';
import { SegmentedControl, Select } from '../ui/Primitives';

const LEVELS = ['ALL', 'DEBUG', 'INFO', 'WARN', 'ERROR'] as const;

function levelColor(level: string): { text: string; bg: string } {
  const up = level.toUpperCase();
  if (up === 'ERROR' || up === 'CRITICAL') {
    return { text: '#fb7185', bg: 'rgba(244,63,94,0.16)' };
  }
  if (up === 'WARNING' || up === 'WARN') {
    return { text: '#fbbf24', bg: 'rgba(245,158,11,0.16)' };
  }
  if (up === 'DEBUG') {
    return { text: '#94a3b8', bg: 'rgba(148,163,184,0.14)' };
  }
  return { text: '#38bdf8', bg: 'rgba(56,189,248,0.15)' };
}

function loggerColor(logger: string): string {
  if (logger.startsWith('worker.process')) return '#fb923c';
  if (logger.startsWith('worker.docker')) return '#38bdf8';
  if (logger.startsWith('rustflow.runner')) return '#a78bfa';
  if (logger.startsWith('rustflow.pull')) return '#34d399';
  return '#94a3b8';
}

export function LogConsole({
  logs,
  tasks = [],
  selectedTaskId = '',
  onSelectTaskId,
  levelFilter = 'ALL',
  onLevelFilter,
  searchValue = '',
  onSearchChange,
  onSearchSubmit,
  liveActive = false,
  onToggleLive,
  onClear,
  downloadName = 'rustflow.log',
  heightClass = 'h-[440px]',
  onOpenRun,
  showRunId = false,
}: {
  logs: LogEntry[];
  tasks?: TaskRun[];
  selectedTaskId?: string;
  onSelectTaskId?: (taskId: string) => void;
  levelFilter?: string;
  onLevelFilter?: (level: string) => void;
  searchValue?: string;
  onSearchChange?: (q: string) => void;
  onSearchSubmit?: () => void;
  liveActive?: boolean;
  onToggleLive?: () => void;
  onClear?: () => void;
  downloadName?: string;
  heightClass?: string;
  onOpenRun?: (runId: string) => void;
  showRunId?: boolean;
}) {
  const { t } = useI18n();
  const { toast, resolvedTimeZone, timeZoneOffset } = useWorkbench();
  const [followTail, setFollowTail] = useState(true);
  const [wrapLines, setWrapLines] = useState(true);
  const [expanded, setExpanded] = useState<Set<string>>(() => new Set());
  const scrollRef = useRef<HTMLDivElement>(null);

  const filtered = useMemo(() => {
    const q = searchValue.trim().toLowerCase();
    return logs.filter((l) => {
      if (levelFilter && levelFilter !== 'ALL') {
        const up = l.level.toUpperCase();
        const want = levelFilter.toUpperCase();
        if (want === 'WARN' || want === 'WARNING') {
          if (up !== 'WARNING' && up !== 'WARN') return false;
        } else if (up !== want) {
          return false;
        }
      }
      if (selectedTaskId && l.task_run_id !== selectedTaskId) return false;
      if (q) {
        const hay = `${l.message} ${l.logger_name}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
  }, [levelFilter, logs, searchValue, selectedTaskId]);

  useEffect(() => {
    if (followTail && scrollRef.current) {
      scrollRef.current.scrollTop = scrollRef.current.scrollHeight;
    }
  }, [filtered.length, followTail]);

  const toggleExpand = (id: string) => {
    setExpanded((prev) => {
      const next = new Set(prev);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });
  };

  const formatAll = () =>
    filtered
      .map((l) => `${l.timestamp} [${l.level.toUpperCase()}] ${l.logger_name}: ${l.message}`)
      .join('\n');

  const copyText = async (text: string) => {
    try {
      await navigator.clipboard.writeText(text);
      toast(t('btn.copied'), 'ok');
    } catch {
      toast('Copy failed', 'bad');
    }
  };

  const downloadLog = () => {
    const blob = new Blob([formatAll()], { type: 'text/plain;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = downloadName;
    a.click();
    URL.revokeObjectURL(url);
  };

  return (
    <div className="flex flex-col gap-2.5">
      {/* Controls bar */}
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex min-w-0 flex-wrap items-center gap-2">
          {onLevelFilter && (
            <SegmentedControl
              size="xs"
              ariaLabel="Log level filter"
              value={levelFilter}
              onChange={onLevelFilter}
              options={LEVELS.map((lvl) => ({ value: lvl, label: lvl }))}
            />
          )}

          {tasks.length > 0 && onSelectTaskId && (
            <Select
              ariaLabel="Filter by task"
              size="sm"
              value={selectedTaskId}
              onValueChange={onSelectTaskId}
              className="min-w-[136px]"
              options={[
                { value: '', label: t('drawer.filterByTask') },
                ...tasks.map((task) => ({ value: task.id, label: task.name })),
              ]}
            />
          )}

          {onSearchChange && (
            <input
              type="search"
              value={searchValue}
              onChange={(e) => onSearchChange(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === 'Enter' && onSearchSubmit) {
                  e.preventDefault();
                  onSearchSubmit();
                }
              }}
              placeholder={t('logs.searchPlaceholder')}
              className="rf-input rf-control-sm w-48"
            />
          )}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          {onToggleLive && (
            <button
              type="button"
              onClick={onToggleLive}
              className={`rf-btn rf-btn-xs ${
                liveActive
                  ? 'border-[var(--ok)]/40 bg-[var(--ok-soft)] text-[var(--ok)]'
                  : 'rf-btn-toggle'
              }`}
            >
              <Radio className={`h-3 w-3 ${liveActive ? 'rf-pulse' : ''}`} />
              <span>{t('label.liveSse')}</span>
            </button>
          )}
          <button
            type="button"
            onClick={() => setFollowTail((f) => !f)}
            aria-pressed={followTail}
            className={`rf-btn rf-btn-xs ${followTail ? 'rf-btn-toggle-active' : 'rf-btn-toggle'}`}
          >
            <ArrowDownToLine className="h-3 w-3" />
            <span>{t('label.liveTail')}</span>
          </button>
          <button
            type="button"
            onClick={() => setWrapLines((w) => !w)}
            aria-pressed={wrapLines}
            className={`rf-btn rf-btn-xs ${wrapLines ? 'rf-btn-toggle-active' : 'rf-btn-toggle'}`}
          >
            <WrapText className="h-3 w-3" />
            <span>{t('label.wrapLines')}</span>
          </button>
          <button type="button" onClick={() => void copyText(formatAll())} className="rf-btn rf-btn-ghost rf-btn-xs">
            <Copy className="h-3 w-3" />
            <span>{t('btn.copy')}</span>
          </button>
          <button type="button" onClick={downloadLog} className="rf-btn rf-btn-ghost rf-btn-xs">
            <Download className="h-3 w-3" />
            <span>{t('btn.downloadLog')}</span>
          </button>
          {onClear && (
            <button
              type="button"
              onClick={onClear}
              title={t('btn.clear')}
              aria-label={t('btn.clear')}
              className="rf-btn rf-btn-ghost rf-btn-xs rf-btn-icon"
            >
              <Trash2 className="h-3 w-3" />
            </button>
          )}
        </div>
      </div>

      {/* Terminal viewport */}
      <div
        ref={scrollRef}
        className={`${heightClass} overflow-auto rounded-xl border border-[var(--console-border)] bg-[var(--console-bg)] p-2 font-mono-code text-caption leading-[1.6] text-slate-200`}
      >
        {filtered.length === 0 ? (
          <div className="flex h-full items-center justify-center text-caption text-slate-400">
            {liveActive ? t('logs.waitingStream') : t('logs.empty')}
          </div>
        ) : (
          filtered.map((entry) => {
            const lc = levelColor(entry.level);
            const multiline = entry.message.includes('\n') || entry.message.length > 260;
            const isOpen = expanded.has(entry.id);
            return (
              <div
                key={entry.id}
                className="group flex items-start gap-2 rounded px-2 py-1 hover:bg-slate-800/60 max-sm:flex-wrap max-sm:border-b max-sm:border-slate-800 max-sm:py-2"
              >
                <span
                  className="shrink-0 select-none text-xs text-slate-400 tnum"
                  title={`${formatIsoShort(entry.timestamp, resolvedTimeZone)} ${timeZoneOffset}`}
                >
                  {formatClock(entry.timestamp, resolvedTimeZone)}
                </span>
                <span
                  className="w-[54px] shrink-0 rounded px-1 text-center text-xs font-semibold uppercase"
                  style={{ color: lc.text, background: lc.bg }}
                >
                  {entry.level.slice(0, 5)}
                </span>
                <span
                  className="max-w-[140px] shrink-0 truncate text-xs"
                  style={{ color: loggerColor(entry.logger_name) }}
                  title={entry.logger_name}
                >
                  {entry.logger_name}
                </span>
                {showRunId && entry.flow_run_id && (
                  <button
                    type="button"
                    onClick={() => onOpenRun?.(entry.flow_run_id!)}
                    className="shrink-0 cursor-pointer rounded bg-slate-800 px-1.5 text-xs text-sky-400 hover:bg-slate-700"
                    title={entry.flow_run_id}
                  >
                    {entry.flow_run_id.slice(0, 8)}
                  </button>
                )}
                <div className="min-w-0 flex-1 max-sm:order-last max-sm:basis-full">
                  {multiline ? (
                    <button
                      type="button"
                      onClick={() => toggleExpand(entry.id)}
                      className="flex w-full cursor-pointer items-start gap-1 text-left"
                    >
                      {isOpen ? (
                        <ChevronDown className="mt-0.5 h-3 w-3 shrink-0 text-slate-400" />
                      ) : (
                        <ChevronRight className="mt-0.5 h-3 w-3 shrink-0 text-slate-400" />
                      )}
                      <span
                        className={
                          isOpen
                            ? 'whitespace-pre-wrap break-words text-slate-100'
                            : 'truncate text-slate-200'
                        }
                      >
                        {isOpen ? entry.message : entry.message.split('\n')[0]}
                      </span>
                    </button>
                  ) : (
                    <span
                      className={
                        wrapLines ? 'whitespace-pre-wrap break-words text-slate-200' : 'whitespace-pre text-slate-200'
                      }
                    >
                      {entry.message}
                    </span>
                  )}
                </div>
                <button
                  type="button"
                  onClick={() => void copyText(entry.message)}
                  className="ml-auto flex size-7 shrink-0 cursor-pointer items-center justify-center rounded text-slate-400 hover:text-slate-200 sm:-my-1 sm:opacity-0 sm:focus-visible:opacity-100 sm:group-hover:opacity-100"
                  title="Copy line"
                >
                  <Copy className="size-4" />
                </button>
              </div>
            );
          })
        )}
      </div>

      <div className="flex items-center justify-between text-xs text-[var(--text-muted)]">
        <span className="font-mono-code tnum">
          {filtered.length} / {logs.length} {t('label.lines')}
        </span>
        <span className="font-mono-code">{timeZoneOffset}</span>
      </div>
    </div>
  );
}
