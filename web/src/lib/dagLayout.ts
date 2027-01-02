import type { TaskRun } from '../types/api';

export type DagDirection = 'LR' | 'TB';

export interface DagPosition {
  x: number;
  y: number;
}

export interface DagLayoutResult {
  positions: Map<string, DagPosition>;
  depthById: Map<string, number>;
  edges: Array<{ id: string; source: string; target: string }>;
  hasEdges: boolean;
}

export interface LineageResult {
  ancestors: Set<string>;
  descendants: Set<string>;
  nodes: Set<string>;
  edges: Set<string>;
}

// Only fold successful siblings. Sequential loop iterations have distinct parents,
// and failed or active tasks must stay available for individual inspection.
export type DisplayTask = TaskRun & { foldedCount?: number };

export function foldParallelTasks(tasks: TaskRun[], expanded: ReadonlySet<string>) {
  const peers = new Map<string, TaskRun[]>();
  for (const task of tasks) {
    if (task.state_type !== 'completed' || !task.task_key) continue;
    const key = JSON.stringify([task.task_key, [...(task.upstream_task_run_ids ?? [])].sort()]);
    if (!peers.has(key)) peers.set(key, []);
    peers.get(key)!.push(task);
  }
  const groups = new Map<string, DisplayTask>();
  const destinations = new Map<string, string>();
  let groupCount = 0;
  for (const members of peers.values()) {
    if (members.length < 4) continue;
    groupCount++;
    const first = members[0];
    const id = 'group-' + first.id;
    if (expanded.has(id) || expanded.has('*')) continue;
    groups.set(first.id, { ...first, id, name: first.task_key, foldedCount: members.length });
    for (const item of members) destinations.set(item.id, id);
  }
  const visible: DisplayTask[] = [];
  for (const task of tasks) {
    const group = groups.get(task.id);
    if (!group && destinations.has(task.id)) continue;
    const upstream = new Set((task.upstream_task_run_ids ?? []).map((id) => destinations.get(id) ?? id));
    visible.push({ ...(group ?? task), upstream_task_run_ids: [...upstream] });
  }
  return { visible, groupCount, folded: groups.size };
}

const NODE_W = 236;
const NODE_H = 84;
const LAYER_GAP_LR = 76;
const ROW_GAP_LR = 26;
const LAYER_GAP_TB = 64;
const COL_GAP_TB = 34;

export function computeDagLayout(
  taskRuns: TaskRun[],
  direction: DagDirection = 'LR'
): DagLayoutResult {
  const byId = new Map(taskRuns.map((t) => [t.id, t]));
  const depthById = new Map<string, number>();
  const visiting = new Set<string>();
  const edges: Array<{ id: string; source: string; target: string }> = [];

  function depthOf(id: string): number {
    if (depthById.has(id)) return depthById.get(id)!;
    if (visiting.has(id)) return 0; // cycle guard
    visiting.add(id);
    const tr = byId.get(id);
    let maxParent = -1;
    if (tr && Array.isArray(tr.upstream_task_run_ids)) {
      for (const up of tr.upstream_task_run_ids) {
        if (up !== id && byId.has(up)) {
          maxParent = Math.max(maxParent, depthOf(up));
        }
      }
    }
    visiting.delete(id);
    const d = maxParent + 1;
    depthById.set(id, d);
    return d;
  }

  for (const tr of taskRuns) {
    depthOf(tr.id);
    if (Array.isArray(tr.upstream_task_run_ids)) {
      const seen = new Set<string>();
      for (const up of tr.upstream_task_run_ids) {
        if (up !== tr.id && byId.has(up) && !seen.has(up)) {
          seen.add(up);
          edges.push({ id: `${up}->${tr.id}`, source: up, target: tr.id });
        }
      }
    }
  }

  const layers = new Map<number, TaskRun[]>();
  for (const tr of taskRuns) {
    const d = depthById.get(tr.id) ?? 0;
    if (!layers.has(d)) layers.set(d, []);
    layers.get(d)!.push(tr);
  }

  // Barycenter ordering pass to minimize edge crossings within each layer
  const sortedDepths = Array.from(layers.keys()).sort((a, b) => a - b);
  const orderIndex = new Map<string, number>();

  for (const d of sortedDepths) {
    const list = layers.get(d)!;
    if (d === 0) {
      list.sort((a, b) => a.created_at.localeCompare(b.created_at) || a.name.localeCompare(b.name));
    } else {
      list.sort((a, b) => {
        const upA = (a.upstream_task_run_ids || []).filter((u) => orderIndex.has(u));
        const upB = (b.upstream_task_run_ids || []).filter((u) => orderIndex.has(u));
        const avgA = upA.length
          ? upA.reduce((acc, u) => acc + (orderIndex.get(u) ?? 0), 0) / upA.length
          : 0;
        const avgB = upB.length
          ? upB.reduce((acc, u) => acc + (orderIndex.get(u) ?? 0), 0) / upB.length
          : 0;
        return avgA - avgB || a.created_at.localeCompare(b.created_at);
      });
    }
    list.forEach((tr, idx) => orderIndex.set(tr.id, idx));
  }

  const maxCount = Math.max(1, ...Array.from(layers.values()).map((l) => l.length));
  const positions = new Map<string, DagPosition>();

  for (const d of sortedDepths) {
    const list = layers.get(d)!;
    if (direction === 'LR') {
      const totalH = list.length * NODE_H + (list.length - 1) * ROW_GAP_LR;
      const fullH = maxCount * NODE_H + (maxCount - 1) * ROW_GAP_LR;
      const startY = (fullH - totalH) / 2;
      const x = d * (NODE_W + LAYER_GAP_LR);
      list.forEach((tr, idx) => {
        positions.set(tr.id, { x, y: startY + idx * (NODE_H + ROW_GAP_LR) });
      });
    } else {
      const totalW = list.length * NODE_W + (list.length - 1) * COL_GAP_TB;
      const fullW = maxCount * NODE_W + (maxCount - 1) * COL_GAP_TB;
      const startX = (fullW - totalW) / 2;
      const y = d * (NODE_H + LAYER_GAP_TB);
      list.forEach((tr, idx) => {
        positions.set(tr.id, { x: startX + idx * (NODE_W + COL_GAP_TB), y });
      });
    }
  }

  return { positions, depthById, edges, hasEdges: edges.length > 0 };
}

export function traceLineage(taskRuns: TaskRun[], focusId: string): LineageResult {
  const upstreamById = new Map<string, string[]>();
  const downstreamById = new Map<string, string[]>();

  for (const tr of taskRuns) {
    if (!upstreamById.has(tr.id)) upstreamById.set(tr.id, []);
    if (!downstreamById.has(tr.id)) downstreamById.set(tr.id, []);
  }

  for (const tr of taskRuns) {
    for (const up of tr.upstream_task_run_ids || []) {
      if (up !== tr.id && upstreamById.has(up)) {
        upstreamById.get(tr.id)!.push(up);
        downstreamById.get(up)!.push(tr.id);
      }
    }
  }

  const ancestors = new Set<string>();
  const descendants = new Set<string>();
  const edges = new Set<string>();

  const upStack = [focusId];
  while (upStack.length > 0) {
    const cur = upStack.pop()!;
    for (const up of upstreamById.get(cur) || []) {
      edges.add(`${up}->${cur}`);
      if (!ancestors.has(up)) {
        ancestors.add(up);
        upStack.push(up);
      }
    }
  }

  const downStack = [focusId];
  while (downStack.length > 0) {
    const cur = downStack.pop()!;
    for (const down of downstreamById.get(cur) || []) {
      edges.add(`${cur}->${down}`);
      if (!descendants.has(down)) {
        descendants.add(down);
        downStack.push(down);
      }
    }
  }

  const nodes = new Set<string>([focusId, ...ancestors, ...descendants]);
  return { ancestors, descendants, nodes, edges };
}

export const DAG_NODE_WIDTH = NODE_W;
export const DAG_NODE_HEIGHT = NODE_H;
