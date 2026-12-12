import type { GraphNode } from './index.ts';

export const NODE_WIDTH: number = 160;
export const NODE_HEIGHT: number = 56;
const STEP_X = NODE_WIDTH + 56;
const STEP_Y = NODE_HEIGHT + 16;
const PAD = 20;

interface Position {
  x: number;
  y: number;
}

interface Layout {
  positions: Map<number, Position>;
  width: number;
  height: number;
}

/** Longest dependency path first, with a final column for unresolved cycles. */
export function layoutGraph(nodes: readonly GraphNode[]): Layout {
  const outgoing = new Map(nodes.map((node) => [node.id, [] as number[]]));
  const remaining = new Map<number, number>();
  const depth = new Map<number, number>();
  const ready: number[] = [];
  for (const node of nodes) {
    let count = 0;
    for (const dep of node.dependencies) {
      const edges = outgoing.get(dep);
      if (!edges) continue;
      edges.push(node.id);
      count++;
    }
    if (count === 0) ready.push(node.id);
    remaining.set(node.id, count);
  }
  const columns: number[][] = [];
  for (const id of ready) {
    const level = depth.get(id) ?? 0;
    (columns[level] ??= []).push(id);
    for (const next of outgoing.get(id)!) {
      depth.set(next, Math.max(depth.get(next) ?? 0, level + 1));
      const count = remaining.get(next)! - 1;
      remaining.set(next, count);
      if (!count) ready.push(next);
    }
  }
  if (ready.length !== nodes.length) {
    columns.push(nodes.filter((n) => remaining.get(n.id)).map((n) => n.id));
  }

  const rows = columns.reduce((max, col) => Math.max(max, col.length), 0);
  const positions = new Map<number, Position>();
  columns.forEach((col, level) => {
    col.forEach((id, row) => {
      positions.set(id, {
        x: PAD + level * STEP_X,
        y: PAD + (row + (rows - col.length) / 2) * STEP_Y,
      });
    });
  });
  return {
    positions,
    width: PAD * 2 + Math.max(1, columns.length) * STEP_X - (STEP_X - NODE_WIDTH),
    height: PAD * 2 + Math.max(1, rows) * STEP_Y - (STEP_Y - NODE_HEIGHT),
  };
}
