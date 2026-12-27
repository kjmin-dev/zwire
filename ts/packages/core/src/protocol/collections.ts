import { TransactionHistory, isLocalChange, remember } from './history.ts';
import {
  ScopeImpl,
  endBatch,
  registerScopeCleanup,
  resolveScope,
  scheduleFlushHook,
} from '../core/internal.ts';
import type { ReactiveScope, Unsubscribe } from '../core/types.ts';
import { encodeCanonical, isPlainObject } from './wire.ts';

export type CollectionPatchOp = 'upsert' | 'delete' | 'clear';

export interface CollectionPatch {
  readonly collection: string;
  readonly op: CollectionPatchOp;
  readonly item?: unknown;
  readonly id?: unknown;
  readonly origin: 'local' | 'remote';
  readonly txId: string;
}

export type CollectionDelta<T = unknown, K = unknown> =
  | { readonly op: 'upsert'; readonly item: T }
  | { readonly op: 'delete'; readonly id: K }
  | { readonly op: 'clear' };

export interface SyncableCollection<T = any, K = any> {
  upsert(item: T): void;
  upsertMany?(items: Iterable<T>): void;
  delete(id: K): unknown;
  clear(): void;
  values?(): IterableIterator<T>;
  /** Every committed row, if `values()` leaves some out or includes uncommitted ones. */
  rows?(): IterableIterator<T>;
  subscribeChanges?(listener: (changes: readonly CollectionDelta<T, K>[]) => void): Unsubscribe;
}

export interface CollectionBinding<T = any, K = any> {
  readonly collection: SyncableCollection<T, K>;
  readonly getId?: (item: T) => K;
  readonly encodeItem?: (item: T) => unknown;
  readonly decodeItem?: (wire: unknown) => T;
  readonly encodeId?: (id: K) => unknown;
  readonly decodeId?: (wire: unknown) => K;
}

export interface CollectionSyncAdapter {
  push(patches: readonly CollectionPatch[]): void | Promise<void>;
  subscribe(onRemotePatches: (patches: readonly CollectionPatch[]) => void): Unsubscribe;
}

export interface CollectionSyncBridgeOptions {
  scope?: ReactiveScope;
  collections: Record<string, SyncableCollection | CollectionBinding>;
  filter?: (collection: string) => boolean;
  createTxId?: () => string;
  historySize?: number;
  onPushError?: (error: unknown, patches: readonly CollectionPatch[]) => void;
}

export interface CollectionSyncBridgeHandle {
  readonly pendingCount: number;
  flush(): void;
  dispose(): void;
}

export function decodeCollectionPatches(input: unknown): CollectionPatch[] {
  const raw: unknown = typeof input === 'string' ? JSON.parse(input) : input;
  if (!Array.isArray(raw)) throw new TypeError('Expected a CollectionPatch array');
  for (const entry of raw as unknown[]) {
    if (!isPlainObject(entry)) throw new TypeError('Invalid CollectionPatch');
    if (
      !Object.hasOwn(entry, 'collection') ||
      typeof entry.collection !== 'string' ||
      !entry.collection ||
      !Object.hasOwn(entry, 'txId') ||
      typeof entry.txId !== 'string' ||
      !entry.txId ||
      !Object.hasOwn(entry, 'origin') ||
      (entry.origin !== 'local' && entry.origin !== 'remote') ||
      !Object.hasOwn(entry, 'op')
    ) {
      throw new TypeError('Invalid CollectionPatch');
    }
    const keys = Object.keys(entry);
    if (entry.op === 'upsert') {
      if (keys.length !== 5 || !Object.hasOwn(entry, 'item')) {
        throw new TypeError('Invalid CollectionPatch');
      }
    } else if (entry.op === 'delete') {
      if (keys.length !== 5 || !Object.hasOwn(entry, 'id')) {
        throw new TypeError('Invalid CollectionPatch');
      }
    } else if (entry.op === 'clear') {
      if (keys.length !== 4) {
        throw new TypeError('Invalid CollectionPatch');
      }
    } else {
      throw new TypeError('Invalid CollectionPatch');
    }
  }
  return raw as CollectionPatch[];
}

export function encodeCollectionPatches(patches: readonly CollectionPatch[]): string {
  const validated = decodeCollectionPatches(patches);
  return encodeCanonical(validated);
}

export function normalizeCollectionBinding(
  entry: SyncableCollection | CollectionBinding,
): CollectionBinding {
  if ('collection' in entry) {
    return entry;
  }
  return { collection: entry };
}

function defaultWireIdOf(item: unknown): unknown {
  if (isPlainObject(item) && Object.hasOwn(item, 'id')) {
    return item.id;
  }
  return undefined;
}

function wireKey(id: unknown): string {
  return encodeCanonical(id);
}

export function coalesceCollectionDeltas(
  deltas: readonly CollectionDelta[],
  getId?: (item: unknown) => unknown,
): CollectionDelta[] {
  let cleared = false;
  const byKey = new Map<string, CollectionDelta>();
  const unkeyed: CollectionDelta[] = [];

  for (let i = 0; i < deltas.length; i++) {
    const d = deltas[i]!;
    if (d.op === 'clear') {
      cleared = true;
      byKey.clear();
      unkeyed.length = 0;
    } else if (d.op === 'upsert') {
      const id = getId ? getId(d.item) : defaultWireIdOf(d.item);
      if (id !== undefined) {
        const k = wireKey(id);
        byKey.delete(k);
        byKey.set(k, d);
      } else {
        unkeyed.push(d);
      }
    } else {
      const k = wireKey(d.id);
      byKey.delete(k);
      byKey.set(k, d);
    }
  }

  const out: CollectionDelta[] = [];
  if (cleared) out.push({ op: 'clear' });
  for (const d of byKey.values()) out.push(d);
  for (const d of unkeyed) out.push(d);
  return out;
}

export function materializeCollectionDeltas(
  pending: Map<string, CollectionDelta[]>,
  bindings: Map<string, CollectionBinding>,
  txId: string,
): CollectionPatch[] {
  const patches: CollectionPatch[] = [];
  for (const [collection, rawDeltas] of pending) {
    const binding = bindings.get(collection);
    for (const d of coalesceCollectionDeltas(rawDeltas, binding?.getId)) {
      if (d.op === 'clear') {
        patches.push({ collection, op: 'clear', origin: 'local', txId });
      } else if (d.op === 'upsert') {
        const item = binding?.encodeItem ? binding.encodeItem(d.item) : d.item;
        patches.push({ collection, op: 'upsert', item, origin: 'local', txId });
      } else {
        const id = binding?.encodeId ? binding.encodeId(d.id) : d.id;
        patches.push({ collection, op: 'delete', id, origin: 'local', txId });
      }
    }
  }
  pending.clear();
  return patches;
}

/** Every committed row, or undefined if the collection cannot tell. */
export function committedRows({ collection }: CollectionBinding): Iterable<unknown> | undefined {
  return collection.rows ? collection.rows() : collection.values?.();
}

/** Every committed row as it goes on the wire. */
export function encodeRows(binding: CollectionBinding): unknown[] | undefined {
  const rows = committedRows(binding);
  return rows && Array.from(rows, (row) => (binding.encodeItem ? binding.encodeItem(row) : row));
}

/** The change that `patch` makes, decoded. */
export function decodeCollectionPatch(
  binding: CollectionBinding,
  { op, item, id }: CollectionPatch,
): CollectionDelta {
  if (op === 'upsert') return { op, item: binding.decodeItem ? binding.decodeItem(item) : item };
  return op === 'delete' ? { op, id: binding.decodeId ? binding.decodeId(id) : id } : { op };
}

export function applyCollectionDelta(
  { collection }: CollectionBinding,
  delta: CollectionDelta,
): void {
  if (delta.op === 'clear') collection.clear();
  else if (delta.op === 'upsert') collection.upsert(delta.item);
  else collection.delete(delta.id);
}

export function applyCollectionPatchToBinding(
  binding: CollectionBinding,
  patch: CollectionPatch,
): void {
  applyCollectionDelta(binding, decodeCollectionPatch(binding, patch));
}

/** Tells rows apart by their wire id. */
export function rowKeyOf(id: unknown): string {
  return typeof id === 'string' ? `"${id}` : typeof id === 'number' ? `${id}` : wireKey(id);
}

/** Id of a row on the wire, or undefined if nothing tells it. */
export function wireIdOf(binding: CollectionBinding, item: unknown): unknown {
  const id = binding.getId ? binding.getId(item) : defaultWireIdOf(item);
  return id !== undefined && binding.encodeId ? binding.encodeId(id) : id;
}

export function createCollectionSyncBridge(
  scope: ReactiveScope,
  adapter: CollectionSyncAdapter,
  options: Omit<CollectionSyncBridgeOptions, 'scope'>,
): CollectionSyncBridgeHandle;
export function createCollectionSyncBridge(
  adapter: CollectionSyncAdapter,
  options: CollectionSyncBridgeOptions,
): CollectionSyncBridgeHandle;
export function createCollectionSyncBridge(
  scopeOrAdapter: ReactiveScope | CollectionSyncAdapter,
  adapterOrOptions: CollectionSyncAdapter | CollectionSyncBridgeOptions,
  maybeOptions?: Omit<CollectionSyncBridgeOptions, 'scope'>,
): CollectionSyncBridgeHandle {
  const hasScope = scopeOrAdapter instanceof ScopeImpl;
  const adapter = (hasScope ? adapterOrOptions : scopeOrAdapter) as CollectionSyncAdapter;
  const opts = (hasScope ? maybeOptions : adapterOrOptions) as CollectionSyncBridgeOptions;
  const sc = resolveScope(hasScope ? scopeOrAdapter : opts.scope);
  const filter = opts.filter;

  let txSeq = 0;
  let peer: string | undefined;
  const mkTxId =
    opts.createTxId ??
    (() => {
      peer ??= globalThis.crypto?.randomUUID?.() ?? `${Date.now()}-${Math.random()}`;
      return `${peer}:${++txSeq}`;
    });

  const bindings = new Map<string, CollectionBinding>();
  for (const [name, entry] of Object.entries(opts.collections)) {
    bindings.set(name, normalizeCollectionBinding(entry));
  }

  const pending = new Map<string, CollectionDelta[]>();
  const history = new TransactionHistory(opts.historySize);
  let disposed = false;

  const reportPushError = (err: unknown, patches: readonly CollectionPatch[]): void => {
    try {
      if (opts.onPushError) opts.onPushError(err, patches);
      else sc._inst?.onError?.(err, 'flushHook');
    } catch {
      // Isolate push error reporter failures.
    }
  };

  const flushPending = (): void => {
    if (disposed || pending.size === 0) return;
    const txId = mkTxId();
    remember(history.sent, txId, history.limit);
    const patches = materializeCollectionDeltas(pending, bindings, txId);
    if (patches.length === 0) return;
    let res: void | Promise<void>;
    if (opts.onPushError) {
      try {
        res = adapter.push(patches);
      } catch (err) {
        reportPushError(err, patches);
        return;
      }
    } else {
      res = adapter.push(patches);
    }
    if (typeof (res as PromiseLike<void> | undefined)?.then === 'function') {
      void Promise.resolve(res).catch((err: unknown) => {
        reportPushError(err, patches);
      });
    }
  };

  const unsubs: Unsubscribe[] = [];
  for (const [name, binding] of bindings) {
    if (binding.collection.subscribeChanges) {
      const unsub = binding.collection.subscribeChanges((changes) => {
        if (disposed || !isLocalChange(sc, history)) return;
        if (filter !== undefined && !filter(name)) return;
        let list = pending.get(name);
        if (!list) pending.set(name, (list = []));
        for (let i = 0; i < changes.length; i++) list.push(changes[i]!);
        scheduleFlushHook(sc, flushPending);
      });
      unsubs.push(unsub);
    }
  }

  let unsubRemote: Unsubscribe;
  try {
    unsubRemote = adapter.subscribe((patches) => {
      if (sc.disposed || disposed || !patches.length) return;
      const fresh = patches.filter(
        ({ txId }) => !history.sent.has(txId) && !history.received.has(txId),
      );
      if (!fresh.length) return;
      for (const txId of new Set(fresh.map((p) => p.txId))) {
        remember(history.received, txId, history.limit);
      }
      const prevOrigin = sc._origin;
      sc._batchDepth++;
      sc._origin = history;
      try {
        for (let i = 0; i < fresh.length; i++) {
          const patch = fresh[i]!;
          if (filter !== undefined && !filter(patch.collection)) continue;
          const binding = bindings.get(patch.collection);
          if (binding) applyCollectionPatchToBinding(binding, patch);
        }
      } catch (err) {
        for (const p of fresh) history.received.delete(p.txId);
        throw err;
      } finally {
        sc._origin = prevOrigin;
        endBatch(sc);
      }
    });
  } catch (err) {
    for (const u of unsubs) u();
    throw err;
  }

  const disposeBridge = (): void => {
    if (disposed) return;
    disposed = true;
    unregScope();
    pending.clear();
    sc._flushHooks?.delete(flushPending);
    for (const u of unsubs) u();
    unsubRemote();
  };

  const unregScope = registerScopeCleanup(sc, disposeBridge);
  if (sc.disposed) disposeBridge();

  return {
    get pendingCount(): number {
      let count = 0;
      for (const list of pending.values()) count += list.length;
      return count;
    },
    flush(): void {
      if (disposed) return;
      sc._flushHooks?.delete(flushPending);
      flushPending();
    },
    dispose: disposeBridge,
  };
}
