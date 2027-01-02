import { useEffect, useMemo, useState } from 'react';
import {
  Background,
  Controls,
  Handle,
  MarkerType,
  MiniMap,
  Position,
  ReactFlow,
  type Edge,
  type Node,
  type NodeProps,
} from '@xyflow/react';
import { ArrowDown, ArrowRight, Maximize2, Minimize2, ScrollText, UnfoldVertical } from 'lucide-react';
import type { TaskRun } from '../../types/api';
import {
  computeDagLayout,
  foldParallelTasks,
  type DisplayTask,
  DAG_NODE_HEIGHT,
  DAG_NODE_WIDTH,
  traceLineage,
  type DagDirection,
} from '../../lib/dagLayout';
import { formatDurationMs, runDurationMs, stateMeta } from '../../lib/format';
import { useI18n } from '../../i18n';
import { useWorkbench } from '../../context/WorkbenchContext';
import { hasOpenRadixPopup, SegmentedControl } from '../ui/Primitives';

interface TaskNodeData extends Record<string, unknown> {
  task: DisplayTask;
  direction: DagDirection;
  dimmed: boolean;
  highlighted: boolean;
  onOpenLogs: (taskId: string) => void;
}

type TaskFlowNode = Node<TaskNodeData, 'taskNode'>;

function TaskNodeCard({ data }: NodeProps<TaskFlowNode>) {
  const { task, direction, dimmed, highlighted, onOpenLogs } = data;
  const { lang, t } = useI18n();
  const m = stateMeta(task.state_type, lang);
  const dur = runDurationMs(task);
  const durLabel =
    dur != null ? formatDurationMs(dur) : task.cache_key && task.state_type === 'completed' ? 'cached' : '—';

  const sourcePos = direction === 'LR' ? Position.Right : Position.Bottom;
  const targetPos = direction === 'LR' ? Position.Left : Position.Top;

  return (
    <div
      className="group relative flex flex-col justify-between rounded-xl border bg-[var(--surface)] px-3 py-2.5 shadow-[var(--shadow-sm)] transition-all"
      style={{
        width: DAG_NODE_WIDTH,
        height: DAG_NODE_HEIGHT,
        borderColor: highlighted ? m.color : 'var(--border-strong)',
        boxShadow: highlighted ? `0 0 0 2px ${m.softBg}, var(--shadow-md)` : undefined,
        opacity: dimmed ? 0.3 : 1,
      }}
    >
      <Handle
        type="target"
        position={targetPos}
        className="!h-2 !w-2 !border-[var(--surface)] !bg-[var(--border-strong)]"
      />

      <div className="flex items-center justify-between gap-2">
        <div className="flex min-w-0 items-center gap-2">
          <span
            className={`mt-0.5 h-2.5 w-2.5 shrink-0 rounded-full ${m.pulse ? 'rf-pulse' : ''}`}
            style={{ background: m.color }}
          />
          <span className="truncate text-caption font-semibold text-[var(--text)]" title={task.name}>
            {task.name}
          </span>
        </div>
        <button
          type="button"
          onClick={(e) => {
            e.stopPropagation();
            onOpenLogs(task.id);
          }}
          title={t(task.foldedCount ? 'graph.expand' : 'drawer.tabLogs')}
          aria-label={task.foldedCount ? t('graph.expand') : t('diag.taskLogs', { name: task.name })}
          className="flex size-8 shrink-0 cursor-pointer items-center justify-center rounded-md text-[var(--text-secondary)] hover:bg-[var(--surface-hover)] hover:text-[var(--text)]"
        >
          {task.foldedCount ? <UnfoldVertical size={16} /> : <ScrollText size={16} />}
        </button>
      </div>

      <div className="flex items-center justify-between text-xs">
        <span className="font-medium" style={{ color: m.textColor }}>
          {m.label}
        </span>
        <span className="flex items-center gap-1.5 font-mono-code tnum text-[var(--text-muted)]">
          {!task.foldedCount && task.attempt > 1 && (
            <span className="rounded bg-[var(--surface-3)] px-1 text-xs">×{task.attempt}</span>
          )}
          <span>{task.foldedCount ? t('graph.members', { n: String(task.foldedCount) }) : durLabel}</span>
        </span>
      </div>

      <Handle
        type="source"
        position={sourcePos}
        className="!h-2 !w-2 !border-[var(--surface)] !bg-[var(--border-strong)]"
      />
    </div>
  );
}

const NODE_TYPES = { taskNode: TaskNodeCard };
// Keep the zoom controls clear of the last row, including after a manual fit.
const FIT_OPTIONS = { padding: { x: 0.2, top: '24px', bottom: '76px' } } as const;

function DagInner({
  taskRuns,
  direction,
  onOpenTaskLogs,
  heightClass,
}: {
  taskRuns: DisplayTask[];
  direction: DagDirection;
  onOpenTaskLogs: (taskId: string) => void;
  heightClass: string;
}) {
  const { theme } = useWorkbench();
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [hoveredId, setHoveredId] = useState<string | null>(null);

  const focusId = hoveredId ?? selectedId;
  const layout = useMemo(() => computeDagLayout(taskRuns, direction), [taskRuns, direction]);
  const lineage = useMemo(
    () => (focusId ? traceLineage(taskRuns, focusId) : null),
    [taskRuns, focusId]
  );

  const nodes = useMemo<TaskFlowNode[]>(() => {
    return taskRuns.map((task) => {
      const pos = layout.positions.get(task.id) ?? { x: 0, y: 0 };
      const highlighted = Boolean(lineage && lineage.nodes.has(task.id));
      const dimmed = Boolean(lineage && !lineage.nodes.has(task.id));
      return {
        id: task.id,
        type: 'taskNode',
        position: pos,
        draggable: false,
        selectable: true,
        data: {
          task,
          direction,
          highlighted,
          dimmed,
          onOpenLogs: onOpenTaskLogs,
        },
      };
    });
  }, [direction, layout.positions, lineage, onOpenTaskLogs, taskRuns]);

  const edges = useMemo<Edge[]>(() => {
    const byId = new Map(taskRuns.map((t) => [t.id, t]));
    return layout.edges.map((e) => {
      const targetTask = byId.get(e.target);
      const isLineage = Boolean(lineage && lineage.edges.has(e.id));
      const isDim = Boolean(lineage && !lineage.edges.has(e.id));
      const running = targetTask?.state_type === 'running';
      const stroke = isLineage
        ? '#f97316'
        : running
          ? '#f97316'
          : theme === 'dark'
            ? '#475569'
            : '#94a3b8';

      return {
        id: e.id,
        source: e.source,
        target: e.target,
        type: 'smoothstep',
        animated: running || isLineage,
        style: {
          stroke,
          strokeWidth: isLineage ? 2.4 : 1.6,
          opacity: isDim ? 0.18 : 1,
        },
        markerEnd: {
          type: MarkerType.ArrowClosed,
          color: stroke,
          width: 14,
          height: 14,
        },
      };
    });
  }, [layout.edges, lineage, taskRuns, theme]);

  return (
    <div className={`${heightClass} w-full overflow-hidden rounded-xl border border-[var(--border)]`}>
      <ReactFlow
        key={direction}
        nodes={nodes}
        edges={edges}
        nodeTypes={NODE_TYPES}
        fitView
        fitViewOptions={FIT_OPTIONS}
        minZoom={0.25}
        maxZoom={2}
        colorMode={theme}
        onNodeMouseEnter={(_, node) => setHoveredId(node.id)}
        onNodeMouseLeave={() => setHoveredId(null)}
        onNodeClick={(_, node) => setSelectedId((prev) => (prev === node.id ? null : node.id))}
        onNodeDoubleClick={(_, node) => onOpenTaskLogs(node.id)}
        onPaneClick={() => setSelectedId(null)}
        proOptions={{ hideAttribution: true }}
      >
        <Background gap={22} size={1} />
        <Controls showInteractive={false} orientation="horizontal" fitViewOptions={FIT_OPTIONS} />
        {taskRuns.length >= 8 && (
          <MiniMap
            pannable
            zoomable
            style={{ width: 130, height: 80 }}
            nodeColor={(n) => stateMeta((n.data as TaskNodeData)?.task?.state_type).color}
            maskColor={theme === 'dark' ? 'rgba(7,11,20,0.65)' : 'rgba(241,245,249,0.65)'}
          />
        )}
      </ReactFlow>
    </div>
  );
}

export function TaskDagCanvas({
  taskRuns,
  onOpenTaskLogs,
}: {
  taskRuns: TaskRun[];
  onOpenTaskLogs: (taskId: string) => void;
}) {
  const { t } = useI18n();
  const [direction, setDirection] = useState<DagDirection>(() =>
    window.matchMedia('(min-width: 40rem)').matches ? 'LR' : 'TB'
  );
  const [fullscreen, setFullscreen] = useState(false);
  const [expanded, setExpanded] = useState<Set<string>>(() => new Set());
  const { visible, groupCount, folded } = useMemo(
    () => foldParallelTasks(taskRuns, expanded), [taskRuns, expanded]
  );
  const activate = (id: string) => {
    if (visible.some((task) => task.id === id && task.foldedCount)) {
      setExpanded((previous) => new Set([...previous, id]));
      return;
    }
    setFullscreen(false);
    onOpenTaskLogs(id);
  };

  useEffect(() => {
    if (!fullscreen) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape' && !e.defaultPrevented) {
        if (hasOpenRadixPopup()) return;
        e.preventDefault();
        e.stopPropagation();
        e.stopImmediatePropagation();
        setFullscreen(false);
      }
    };
    window.addEventListener('keydown', onKey, true);
    return () => window.removeEventListener('keydown', onKey, true);
  }, [fullscreen]);

  const hasEdges = useMemo(
    () => taskRuns.some((tr) => Array.isArray(tr.upstream_task_run_ids) && tr.upstream_task_run_ids.length > 0),
    [taskRuns]
  );

  if (!taskRuns.length) {
    return (
      <div className="rounded-xl border border-[var(--border)] bg-[var(--surface-2)] py-10 text-center text-sm text-[var(--text-muted)]">
        {t('drawer.noTasks')}
      </div>
    );
  }

  const toolbar = (
    <div className="flex flex-wrap items-center justify-between gap-2">
      <p className="m-0 text-caption text-[var(--text-muted)]">{t('drawer.dagHint')}</p>
      <div className="flex flex-wrap items-center gap-2">
        {groupCount > 0 && (
          <button type="button" className="rf-btn rf-btn-ghost rf-btn-xs"
            title={t('graph.groupHint')}
            onClick={() => setExpanded(folded ? new Set(['*']) : new Set())}>
            <UnfoldVertical size={15} />
            {t(folded ? 'graph.expandAll' : 'graph.fold', { n: String(folded) })}
          </button>
        )}
        <SegmentedControl
          size="xs"
          ariaLabel={t('graph.direction')}
          value={direction}
          onChange={setDirection}
          options={[
            {
              value: 'LR',
              label: (
                <>
                  <ArrowRight className="h-3 w-3" />
                  <span>{t('drawer.layoutLR')}</span>
                </>
              ),
            },
            {
              value: 'TB',
              label: (
                <>
                  <ArrowDown className="h-3 w-3" />
                  <span>{t('drawer.layoutTB')}</span>
                </>
              ),
            },
          ]}
        />
        <button
          type="button"
          onClick={() => setFullscreen((f) => !f)}
          className="rf-btn rf-btn-ghost rf-btn-xs"
        >
          {fullscreen ? <Minimize2 className="h-3 w-3" /> : <Maximize2 className="h-3 w-3" />}
          <span>{fullscreen ? t('btn.exitFullscreen') : t('btn.fullscreen')}</span>
        </button>
      </div>
    </div>
  );

  if (fullscreen) {
    return (
      <div className="fixed inset-0 z-[75] flex flex-col gap-3 bg-[var(--bg)] p-4">
        {toolbar}
        <div className="min-h-0 flex-1">
          <DagInner
            key={folded}
            taskRuns={visible}
            direction={direction}
            onOpenTaskLogs={activate}
            heightClass="h-full"
          />
        </div>
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-2.5">
      {toolbar}
      <DagInner
        key={folded}
        taskRuns={visible}
        direction={direction}
        onOpenTaskLogs={activate}
        heightClass="h-[380px]"
      />
      {!hasEdges && (
        <div className="rounded-lg border border-[var(--border-subtle)] bg-[var(--surface-2)] px-3 py-2 text-caption text-[var(--text-muted)]">
          {t('drawer.noEdges')}
        </div>
      )}
    </div>
  );
}
