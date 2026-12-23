import { createPanel } from './panel.ts';
import { registerInstrumentation } from '../core/instrumentation.ts';
import {
  F_DIRTY,
  F_DISPOSED,
  F_ERROR,
  F_HAS_VALUE,
  F_IS_EFFECT,
  F_PENDING,
  F_USER_EFFECT,
} from '../core/flags.ts';
import {
  AtomNode,
  ComputedNode,
  ScopeImpl,
  getCommittedValue,
  registerScopeCleanup,
  resolveScope,
  type DepNode,
  type EffectNode,
  type LayerIntentRecord,
} from '../core/internal.ts';
import type { ReactiveScope, ScopeOptions } from '../core/types.ts';

export type GraphNodeState = 'clean' | 'pending' | 'dirty' | 'error' | 'disposed';

export interface GraphNode {
  readonly id: number;
  readonly kind: 'atom' | 'computed' | 'effect' | 'subscription';
  readonly label?: string;
  readonly state: GraphNodeState;
  readonly version: number;
  readonly dependencies: readonly number[];
  readonly subscribers: readonly number[];
  /** Ordered layer sequence numbers, one entry per active intent on this atom. */
  readonly optimisticLayers: readonly number[];
  readonly value?: unknown;
  readonly committedValue?: unknown;
  readonly computeCount?: number;
  readonly lastDurationMs?: number;
}

export type DevtoolsEvent =
  | {
      readonly type: 'write';
      readonly timestamp: number;
      readonly nodeId: number;
      readonly label?: string;
      readonly prev?: unknown;
      readonly next?: unknown;
    }
  | {
      readonly type: 'compute';
      readonly timestamp: number;
      readonly nodeId: number;
      readonly label?: string;
      readonly changed: boolean;
      readonly durationMs: number;
    }
  | {
      readonly type: 'flush';
      readonly timestamp: number;
      readonly effectCount: number;
    }
  | {
      readonly type: 'error';
      readonly timestamp: number;
      readonly source: 'compute' | 'effect' | 'flushHook';
      readonly error: unknown;
    }
  | {
      readonly type: 'optimisticLayer';
      readonly timestamp: number;
      readonly phase: 'create' | 'update' | 'revert' | 'settle' | 'error';
      readonly layerId: number;
      readonly nodeId?: number;
      readonly label?: string;
    }
  | {
      readonly type: 'storeWrite';
      readonly timestamp: number;
      readonly nodeId?: number;
      readonly label?: string;
      readonly prev?: unknown;
      readonly next?: unknown;
    };

export interface DevtoolsOptions {
  /** Maximum number of recent events kept in the ring buffer (default: 256). */
  readonly maxEvents?: number;
  /** Include current/committed values in graph snapshots and write events (default: false). */
  readonly includeValues?: boolean;
  /** Allow editing primitive atom values from `mountDevtools` when `includeValues` is also true (default: false). */
  readonly editable?: boolean;
}

export interface DevtoolsHandle {
  inspectGraph(): readonly GraphNode[];
  events(): readonly DevtoolsEvent[];
  clearEvents(): void;
  toMermaid(): string;
  toDot(): string;
  dispose(): void;
}

export interface InspectableScope extends ReactiveScope {
  inspectGraph(): readonly GraphNode[];
  events(): readonly DevtoolsEvent[];
  clearEvents(): void;
  toMermaid(): string;
  toDot(): string;
}

function nodeState(flags: number): GraphNodeState {
  if ((flags & F_DISPOSED) !== 0) return 'disposed';
  if ((flags & F_ERROR) !== 0) return 'error';
  if ((flags & F_DIRTY) !== 0) return 'dirty';
  if ((flags & F_PENDING) !== 0) return 'pending';
  return 'clean';
}

function isInternalEffectBackingSub(sub: EffectNode): boolean {
  return (sub._d.d.flags & F_USER_EFFECT) !== 0;
}

function escapeMermaid(text: string): string {
  return text.replace(/"/g, '#quot;').replace(/\r?\n/g, ' ');
}

function escapeDot(text: string): string {
  return text.replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\r?\n/g, '\\n');
}

function formatGraphMermaid(nodes: readonly GraphNode[]): string {
  const lines: string[] = ['graph LR'];
  for (const node of nodes) {
    const caption = node.label ? `${node.label} (${node.kind})` : `${node.kind} #${node.id}`;
    lines.push(`  n${node.id}["${escapeMermaid(caption)}"]`);
  }
  for (const node of nodes) {
    for (const depId of node.dependencies) {
      lines.push(`  n${depId} --> n${node.id}`);
    }
  }
  return lines.join('\n');
}

function formatGraphDot(nodes: readonly GraphNode[]): string {
  const lines: string[] = ['digraph zwire {'];
  for (const node of nodes) {
    const caption = node.label
      ? `${escapeDot(node.label)}\\n(${node.kind})`
      : `${node.kind} #${node.id}`;
    const shape =
      node.kind === 'atom'
        ? 'box'
        : node.kind === 'computed'
          ? 'ellipse'
          : node.kind === 'effect'
            ? 'diamond'
            : 'note';
    lines.push(`  n${node.id} [label="${caption}", shape=${shape}];`);
  }
  for (const node of nodes) {
    for (const depId of node.dependencies) {
      lines.push(`  n${depId} -> n${node.id};`);
    }
  }
  lines.push('}');
  return lines.join('\n');
}

function isPrimitiveValue(value: unknown): value is string | number | boolean | null {
  return (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'number' ||
    typeof value === 'boolean'
  );
}

function attachDevtoolsInternal(
  scope?: ReactiveScope,
  options?: DevtoolsOptions,
): {
  readonly handle: DevtoolsHandle;
  setAtomValue(this: void, nodeId: number, value: unknown): boolean;
} {
  const sc = resolveScope(scope);
  const maxEvents = Math.max(0, Math.floor(options?.maxEvents ?? 256));
  const includeValues = options?.includeValues ?? false;

  const ids = new WeakMap<DepNode | EffectNode, number>();
  const labels = new WeakMap<DepNode, string | undefined>();
  const nodes = new Map<number, { ref: WeakRef<DepNode>; label?: string }>();
  const computeStats = new WeakMap<DepNode, { count: number; lastDurationMs: number }>();
  const reclaimed = new FinalizationRegistry<number>((id) => nodes.delete(id));
  let next = 0;

  let ring: DevtoolsEvent[] = [];
  let head = 0;
  let count = 0;
  let disposed = false;

  function idOf(node: DepNode | EffectNode): number {
    const existing = ids.get(node);
    if (existing !== undefined) return existing;
    const id = ++next;
    ids.set(node, id);
    return id;
  }

  function trackDep(node: DepNode, label?: string): number {
    const id = idOf(node);
    if (!nodes.has(id)) {
      nodes.set(id, { ref: new WeakRef(node), label });
      labels.set(node, label);
      reclaimed.register(node, id);
    } else if (label !== undefined) {
      const entry = nodes.get(id)!;
      entry.label = label;
      labels.set(node, label);
    }
    return id;
  }

  function pushEvent(ev: DevtoolsEvent): void {
    if (disposed || maxEvents === 0) return;
    if (count < maxEvents) {
      ring.push(ev);
      count++;
    } else {
      ring[head] = ev;
      head = (head + 1) % maxEvents;
    }
  }

  const detachInst = registerInstrumentation(sc, {
    onCreate(node, label) {
      trackDep(node, label);
    },
    onWrite(atom, prevBase, nextBase) {
      const nodeId = trackDep(atom, labels.get(atom));
      const label = labels.get(atom);
      pushEvent(
        includeValues
          ? {
              type: 'write',
              timestamp: Date.now(),
              nodeId,
              label,
              prev: prevBase,
              next: nextBase,
            }
          : {
              type: 'write',
              timestamp: Date.now(),
              nodeId,
              label,
            },
      );
    },
    onCompute(comp, changed, durationMs) {
      const nodeId = trackDep(comp, labels.get(comp));
      const prev = computeStats.get(comp);
      if (prev) {
        prev.count++;
        prev.lastDurationMs = durationMs;
      } else {
        computeStats.set(comp, { count: 1, lastDurationMs: durationMs });
      }
      pushEvent({
        type: 'compute',
        timestamp: Date.now(),
        nodeId,
        label: labels.get(comp),
        changed,
        durationMs,
      });
    },
    onFlush(effectCount) {
      pushEvent({
        type: 'flush',
        timestamp: Date.now(),
        effectCount,
      });
    },
    onError(error, source) {
      pushEvent({
        type: 'error',
        timestamp: Date.now(),
        source,
        error,
      });
    },
    onOptimisticLayer(phase, layerId, target) {
      if (target) {
        const nodeId = trackDep(target, labels.get(target));
        pushEvent({
          type: 'optimisticLayer',
          timestamp: Date.now(),
          phase,
          layerId,
          nodeId,
          label: labels.get(target),
        });
      } else {
        pushEvent({
          type: 'optimisticLayer',
          timestamp: Date.now(),
          phase,
          layerId,
        });
      }
    },
    needsSnapshot: () => includeValues,
    onStoreWrite(store, prevBase, nextBase) {
      const dep = store instanceof AtomNode || store instanceof ComputedNode ? store : undefined;
      const nodeId = dep ? trackDep(dep, labels.get(dep)) : undefined;
      const label = dep ? labels.get(dep) : undefined;
      pushEvent({
        type: 'storeWrite',
        timestamp: Date.now(),
        ...(nodeId !== undefined ? { nodeId, label } : {}),
        ...(includeValues ? { prev: prevBase, next: nextBase } : {}),
      });
    },
  });

  function clearAll(): void {
    nodes.clear();
    ring = [];
    head = 0;
    count = 0;
  }

  const unregCleanup = registerScopeCleanup(sc, clearAll);

  function discoverFromActiveSubscriptions(): void {
    if (sc.disposed) return;
    const stack: DepNode[] = [];
    for (let effect = sc._eh; effect; effect = effect._en) {
      const dep = effect._d.d;
      if (!nodes.has(idOf(dep))) {
        trackDep(dep);
        stack.push(dep);
      }
    }
    while (stack.length > 0) {
      const cur = stack.pop()!;
      if (cur instanceof ComputedNode) {
        for (let link = cur._deps; link; link = link.n) {
          const dep = link.d;
          if (!nodes.has(idOf(dep))) {
            trackDep(dep);
            stack.push(dep);
          }
        }
      }
    }
  }

  function inspectGraph(): GraphNode[] {
    if (disposed || sc.disposed) return [];
    discoverFromActiveSubscriptions();
    const result: GraphNode[] = [];
    for (const [id, { ref, label }] of nodes) {
      const node = ref.deref();
      if (!node) continue;
      const dependencies: number[] = [];
      const subscribers: number[] = [];
      if (node instanceof ComputedNode) {
        for (let link = node._deps; link; link = link.n) dependencies.push(idOf(link.d));
      }
      for (let link = node._subs; link; link = link.b) {
        if (
          (link.s.flags & F_IS_EFFECT) !== 0 &&
          isInternalEffectBackingSub(link.s as EffectNode)
        ) {
          continue;
        }
        subscribers.push(idOf(link.s));
      }
      const isAtom = node instanceof AtomNode;
      const intents = isAtom ? (node._ext?.intents as LayerIntentRecord[] | undefined) : undefined;
      const stats = isAtom ? undefined : computeStats.get(node);
      const entry: GraphNode = {
        id,
        label,
        kind: isAtom ? 'atom' : (node.flags & F_USER_EFFECT) !== 0 ? 'effect' : 'computed',
        state: nodeState(node.flags),
        version: node._version,
        dependencies,
        subscribers,
        optimisticLayers: intents?.map((intent) => intent.layer._seq) ?? [],
        ...(includeValues
          ? isAtom
            ? { value: node._val, committedValue: getCommittedValue(node) }
            : (node.flags & F_HAS_VALUE) !== 0
              ? { value: node._val }
              : {}
          : {}),
        ...(!isAtom
          ? {
              computeCount: stats?.count ?? 0,
              lastDurationMs: stats?.lastDurationMs ?? 0,
            }
          : {}),
      };
      result.push(entry);
    }
    for (let effect = sc._eh; effect; effect = effect._en) {
      if (isInternalEffectBackingSub(effect)) continue;
      result.push({
        id: idOf(effect),
        kind: 'subscription',
        state: nodeState(effect.flags),
        version: effect._d.v,
        dependencies: [idOf(effect._d.d)],
        subscribers: [],
        optimisticLayers: [],
      });
    }
    return result;
  }

  function events(): DevtoolsEvent[] {
    if (count === 0) return [];
    if (count < maxEvents || head === 0) return ring.slice(0, count);
    return [...ring.slice(head), ...ring.slice(0, head)];
  }

  function clearEvents(): void {
    ring = [];
    head = 0;
    count = 0;
  }

  function toMermaid(): string {
    return formatGraphMermaid(inspectGraph());
  }

  function toDot(): string {
    return formatGraphDot(inspectGraph());
  }

  function dispose(): void {
    if (disposed) return;
    disposed = true;
    detachInst();
    unregCleanup();
    clearAll();
  }

  function setAtomValue(nodeId: number, value: unknown): boolean {
    if (disposed || sc.disposed || !isPrimitiveValue(value)) return false;
    const node = nodes.get(nodeId)?.ref.deref();
    if (!(node instanceof AtomNode) || (node.flags & F_DISPOSED) !== 0) return false;
    if (!isPrimitiveValue(node._val)) return false;
    node.set(value);
    return true;
  }

  return {
    handle: {
      inspectGraph,
      events,
      clearEvents,
      toMermaid,
      toDot,
      dispose,
    },
    setAtomValue,
  };
}

/**
 * Attach DevTools graph inspection and bounded event recording to any existing `ReactiveScope`.
 * Nodes are tracked via `WeakRef` so attaching DevTools preserves normal garbage collection.
 */
export function attachDevtools(scope?: ReactiveScope, options?: DevtoolsOptions): DevtoolsHandle {
  return attachDevtoolsInternal(scope, options).handle;
}

/** Record node identities weakly so opening DevTools preserves normal GC behavior. */
export function createInspectableScope(
  options?: ScopeOptions,
  devtoolsOptions?: DevtoolsOptions,
): InspectableScope {
  const scope = new ScopeImpl(options);
  const dt = attachDevtools(scope, devtoolsOptions);
  return Object.assign(scope, {
    inspectGraph(): readonly GraphNode[] {
      return dt.inspectGraph();
    },
    events(): readonly DevtoolsEvent[] {
      return dt.events();
    },
    clearEvents(): void {
      dt.clearEvents();
    },
    toMermaid(): string {
      return dt.toMermaid();
    },
    toDot(): string {
      return dt.toDot();
    },
  });
}

export interface DevtoolsPanel {
  /** Take an immediate snapshot, including while the live view is paused. */
  refresh(): void;
  /** Remove only this panel and its recorder. Also runs on scope disposal. */
  dispose(): void;
}

/** Mount an isolated, frame-coalesced graph and event timeline in an existing DOM element. */
export function mountDevtools(
  container: HTMLElement,
  scope: ReactiveScope,
  options?: DevtoolsOptions,
): DevtoolsPanel {
  const sc = resolveScope(scope);
  if (sc.disposed) throw new Error('Cannot mount DevTools on a disposed scope');
  const includeValues = options?.includeValues ?? false;
  const { handle: recorder, setAtomValue } = attachDevtoolsInternal(scope, options);
  const panel = createPanel(
    container,
    recorder,
    includeValues,
    options?.editable && includeValues ? setAtomValue : undefined,
  );
  const schedule = panel.schedule;
  const detach = registerInstrumentation(sc, {
    onCreate: schedule,
    onWrite: schedule,
    onStoreWrite: schedule,
    needsSnapshot: () => false,
    onCompute: schedule,
    onOptimisticLayer: schedule,
    onFlush: schedule,
    onError: schedule,
  });
  const unregister = registerScopeCleanup(sc, dispose);
  function dispose(): void {
    unregister();
    detach();
    recorder.dispose();
    panel.dispose();
  }
  return { refresh: panel.refresh, dispose };
}
