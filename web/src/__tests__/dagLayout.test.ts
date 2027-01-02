import { describe, expect, it } from 'vitest';
import { computeDagLayout, foldParallelTasks, traceLineage } from '../lib/dagLayout';
import type { TaskRun } from '../types/api';

function makeTask(id: string, name: string, upstreams: string[] = []): TaskRun {
  return {
    id,
    flow_run_id: 'fr-1',
    task_key: name,
    name,
    cache_key: null,
    upstream_task_run_ids: upstreams,
    state_type: 'completed',
    state_name: 'Completed',
    state_message: null,
    state_data_ref: null,
    state_details: {},
    attempt: 1,
    start_time: '2026-01-01T00:00:00Z',
    end_time: '2026-01-01T00:00:01Z',
    version: 1,
    created_at: '2026-01-01T00:00:00Z',
    updated_at: '2026-01-01T00:00:01Z',
  };
}

describe('dagLayout', () => {
  it('folds successful siblings while retaining failures, sequential steps and downstream links', () => {
    const children = Array.from({ length: 250 }, (_, i) => makeTask(String(i), 'map', ['source']));
    const failed = makeTask('broken', 'map', ['source']);
    failed.state_type = 'failed';
    const tasks = [makeTask('source', 'seed'), ...children, failed, makeTask('next', 'map', ['0']),
      makeTask('join', 'reduce', [...children.map((t) => t.id), 'broken'])];
    const { visible, folded } = foldParallelTasks(tasks, new Set());
    expect(folded).toBe(1);
    expect(visible.map((task) => task.id)).toEqual(['source', 'group-0', 'broken', 'next', 'join']);
    expect(visible[1].foldedCount).toBe(250);
    expect(visible.at(-1)?.upstream_task_run_ids).toEqual(['group-0', 'broken']);
    expect(visible[3].upstream_task_run_ids).toEqual(['group-0']);
    expect(foldParallelTasks(tasks, new Set(['group-0'])).visible).toEqual(tasks);
    expect(traceLineage(visible, 'join').ancestors).toEqual(new Set(['source', 'group-0', 'broken']));
  });

  it('computes diamond graph topological depths and coordinates for LR and TB', () => {
    const tasks = [
      makeTask('a', 'extract'),
      makeTask('b', 'transform_users', ['a']),
      makeTask('c', 'transform_orders', ['a']),
      makeTask('d', 'load', ['b', 'c']),
    ];

    const lr = computeDagLayout(tasks, 'LR');
    expect(lr.hasEdges).toBe(true);
    expect(lr.depthById.get('a')).toBe(0);
    expect(lr.depthById.get('b')).toBe(1);
    expect(lr.depthById.get('c')).toBe(1);
    expect(lr.depthById.get('d')).toBe(2);
    expect(lr.edges).toHaveLength(4);
    expect(lr.positions.get('a')!.x).toBeLessThan(lr.positions.get('b')!.x);
    expect(lr.positions.get('b')!.x).toBe(lr.positions.get('c')!.x);
    expect(lr.positions.get('b')!.x).toBeLessThan(lr.positions.get('d')!.x);

    const tb = computeDagLayout(tasks, 'TB');
    expect(tb.positions.get('a')!.y).toBeLessThan(tb.positions.get('b')!.y);
    expect(tb.positions.get('b')!.y).toBe(tb.positions.get('c')!.y);
    expect(tb.positions.get('b')!.y).toBeLessThan(tb.positions.get('d')!.y);
  });

  it('guards against cycles and self-edges without infinite recursion', () => {
    const tasks = [
      makeTask('x', 'node_x', ['y', 'x']),
      makeTask('y', 'node_y', ['x']),
    ];
    const layout = computeDagLayout(tasks, 'LR');
    expect(layout.positions.size).toBe(2);
    expect(layout.edges.some((e) => e.source === 'x' && e.target === 'x')).toBe(false);
  });

  it('traces full upstream ancestors, downstream descendants, and lineage edges', () => {
    const tasks = [
      makeTask('root', 'root'),
      makeTask('mid1', 'mid1', ['root']),
      makeTask('mid2', 'mid2', ['root']),
      makeTask('leaf', 'leaf', ['mid1']),
      makeTask('isolated', 'isolated'),
    ];
    const lineage = traceLineage(tasks, 'mid1');
    expect(Array.from(lineage.ancestors)).toEqual(['root']);
    expect(Array.from(lineage.descendants)).toEqual(['leaf']);
    expect(lineage.nodes.has('isolated')).toBe(false);
    expect(lineage.nodes.has('mid2')).toBe(false);
    expect(lineage.edges.has('root->mid1')).toBe(true);
    expect(lineage.edges.has('mid1->leaf')).toBe(true);
    expect(lineage.edges.has('root->mid2')).toBe(false);
  });
});
