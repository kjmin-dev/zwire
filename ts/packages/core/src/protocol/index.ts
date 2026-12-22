import { TransactionHistory, remember } from './history.ts';
import {
  applyRemoteStatePatch,
  enqueueSetOrDelete,
  enqueueStoreDiff,
  materializePendingPatches,
  type PendingOp,
} from './patch_ops.ts';
import { registerInstrumentation } from '../core/instrumentation.ts';
import { F_EXTERNAL, F_MUTABLE } from '../core/flags.ts';
import {
  AtomNode,
  ComputedNode,
  ScopeImpl,
  emitAtom,
  endBatch,
  isDraftStoreTarget,
  isLiftedSignal,
  linkDep,
  linkFailed,
  registerScopeCleanup,
  resolveDepNode,
  resolveScope,
  runUntracked,
  scheduleFlushHook,
  type LiftedWritableSignal,
  type ScopeInstrumentation,
} from '../core/internal.ts';
import type {
  Computed,
  EqualityFn,
  ReactiveScope,
  ReadableSignal,
  Unsubscribe,
  WritableSignal,
} from '../core/types.ts';

export {
  dehydrate,
  deleteKeyed,
  hydratable,
  hydrate,
  type HydratableOptions,
  type HydratableSignalOptions,
  type HydratedState,
} from './ssr.ts';

export {
  coalesceCollectionDeltas,
  createCollectionSyncBridge,
  decodeCollectionPatches,
  encodeCollectionPatches,
  type CollectionBinding,
  type CollectionDelta,
  type CollectionPatch,
  type CollectionPatchOp,
  type CollectionSyncAdapter,
  type CollectionSyncBridgeHandle,
  type CollectionSyncBridgeOptions,
  type SyncableCollection,
} from './collections.ts';

export {
  WIRE_PROTOCOL_VERSION,
  WireNackError,
  decodeFrame,
  decodeWireMessage,
  encodeFrame,
  negotiateCapabilities,
  type AckFrame,
  type ErrorFrame,
  type HelloFrame,
  type NackFrame,
  type PatchFrame,
  type PingFrame,
  type PongFrame,
  type ResumeFrame,
  type SnapshotFrame,
  type WelcomeFrame,
  type WireCapability,
  type WireErrorCode,
  type WireFrame,
  type WireMessage,
  type WireSeq,
} from './frame.ts';

export {
  ReplayLog,
  createWireSession,
  type AckOptions,
  type BindOptimisticOptions,
  type NackOptions,
  type OptimisticLayerLike,
  type ReplaySinceResult,
  type SendErrorOptions,
  type SendOptimisticResult,
  type WireFrameAdapter,
  type WireSessionHandle,
  type WireSessionOptions,
  type WireSessionState,
} from './session.ts';

export interface ExternalSource<TView> {
  getSnapshot(): TView;
  subscribe(onUpdate: (nextView: TView) => void): Unsubscribe;
}

export type ExternalDeltaSource<TView> = ExternalSource<TView>;

export interface FromExternalSourceOptions<TView> {
  scope?: ReactiveScope;
  equals?: EqualityFn<TView>;
}

export type PatchOp = 'set' | 'delete' | 'fields';

export interface StatePatch {
  readonly key: string;
  readonly op?: PatchOp;
  readonly value?: unknown;
  readonly fields?: Record<string, unknown>;
  readonly deletes?: readonly string[];
  readonly origin: 'local' | 'remote';
  readonly txId: string;
}

export interface SyncAdapter {
  push(patches: readonly StatePatch[]): void | Promise<void>;
  subscribe(onRemotePatches: (patches: readonly StatePatch[]) => void): Unsubscribe;
}

export interface SyncBridgeOptions {
  scope?: ReactiveScope;
  atoms?: Record<string, WritableSignal<any>>;
  filter?: (key: string) => boolean;
  createTxId?: () => string;
  historySize?: number;
  fieldDeltas?: boolean;
  onDelete?: (key: string) => void;
  onPushError?: (error: unknown, patches: readonly StatePatch[]) => void;
}

export interface SyncBridgeHandle {
  readonly pendingCount: number;
  deleteKey(key: string): void;
  flush(): void;
  dispose(): void;
}

export interface WriteTraceEvent {
  readonly type: 'write';
  readonly scope: ReactiveScope;
  readonly target: ReadableSignal<unknown>;
  readonly key: string | undefined;
  readonly prevValue: unknown;
  readonly nextValue: unknown;
  readonly version: number;
}

export interface ComputeTraceEvent {
  readonly type: 'compute';
  readonly scope: ReactiveScope;
  readonly target: ReadableSignal<unknown>;
  readonly value: unknown;
  readonly changed: boolean;
  readonly durationMs: number;
  readonly version: number;
}

export interface FlushTraceEvent {
  readonly type: 'flush';
  readonly scope: ReactiveScope;
  readonly effectCount: number;
}

export interface OptimisticTraceEvent {
  readonly type: 'optimistic';
  readonly scope: ReactiveScope;
  readonly phase: 'create' | 'update' | 'revert' | 'settle' | 'error';
  readonly layerId: number;
  readonly target?: ReadableSignal<unknown>;
}

export interface InspectorHook {
  onOptimisticLayer?: (event: OptimisticTraceEvent) => void;
  onStoreWrite?: (event: WriteTraceEvent) => void;
  onWrite?: (event: WriteTraceEvent) => void;
  onCompute?: (event: ComputeTraceEvent) => void;
  onFlush?: (event: FlushTraceEvent) => void;
  onError?: (error: unknown, source: 'compute' | 'effect' | 'flushHook') => void;
}

class ExternalSourceNode<TView> extends AtomNode<TView> {
  declare _src: ExternalSource<TView>;
  declare _lv: boolean;
  declare _in: boolean;

  constructor(
    scope: ScopeImpl,
    source: ExternalSource<TView>,
    equals: EqualityFn<TView> | undefined,
  ) {
    super(scope, undefined as unknown as TView, {
      equals,
      onWatched: () => {
        if (scope.mode === 'ssr') return undefined;
        let active = true;
        this._lv = true;
        try {
          this._sync(source.getSnapshot());
          const unsub = source.subscribe((nextView) => {
            if (active) this._sync(nextView, true);
          });
          return () => {
            active = this._lv = false;
            unsub();
          };
        } catch (err) {
          active = this._lv = false;
          throw err;
        }
      },
    });
    this._src = source;
    this._lv = false;
    this._in = false;
    this.flags = (this.flags & ~F_MUTABLE) | F_EXTERNAL;
    this._scope._hasExt = true;
  }

  _sync(snap: TView, emit?: boolean): void {
    const eq = this._eq;
    if (this._in && (eq ? eq(this._val, snap) : Object.is(this._val, snap))) return;
    this._in = true;
    if (emit) emitAtom(this, snap);
    else {
      this._val = snap;
      this._version++;
    }
  }

  override get(): TView {
    const sc = this._scope;
    if (sc._draft) return sc._draft.readAtom(this);
    if (!this._lv) {
      try {
        this._sync(runUntracked(sc, () => this._src.getSnapshot()));
      } catch (err) {
        linkFailed(this);
        throw err;
      }
    }
    if (sc._sub) linkDep(this, sc._sub);
    return this._val;
  }

  override set(): void {
    throw new TypeError('Read-only');
  }

  override setValue(): void {
    this.set();
  }
}

export function fromExternalSource<TView>(
  source: ExternalSource<TView>,
  optionsOrScope?: FromExternalSourceOptions<TView> | ReactiveScope,
): Computed<TView> {
  const isScope = optionsOrScope instanceof ScopeImpl;
  const sc = resolveScope(
    isScope
      ? optionsOrScope
      : (optionsOrScope as FromExternalSourceOptions<TView> | undefined)?.scope,
  );
  const eq = isScope
    ? undefined
    : (optionsOrScope as FromExternalSourceOptions<TView> | undefined)?.equals;
  return new ExternalSourceNode<TView>(sc, source, eq);
}

function findSignalKey(sc: ScopeImpl, target: object): string | undefined {
  const keyed = sc._keyed;
  if (!keyed) return undefined;
  let reverse = keyed.reverse;
  if (!reverse) {
    reverse = keyed.reverse = new WeakMap();
    for (const [key, signal] of keyed) reverse.set(signal, key);
  }
  return reverse.get(target);
}

export function attachInspector(scope: ReactiveScope, inspector: InspectorHook): Unsubscribe;
export function attachInspector(inspector: InspectorHook): Unsubscribe;
export function attachInspector(
  scopeOrInspector: ReactiveScope | InspectorHook,
  maybeInspector?: InspectorHook,
): Unsubscribe {
  const isScope = scopeOrInspector instanceof ScopeImpl;
  const sc = isScope ? scopeOrInspector : resolveScope();
  const insp = (isScope ? maybeInspector : scopeOrInspector) as InspectorHook;

  const hooks: ScopeInstrumentation = {};
  if (insp.onWrite || insp.onStoreWrite) {
    const write = insp.onWrite;
    const storeWrite = insp.onStoreWrite;
    const event = (
      target: object,
      prevValue: unknown,
      nextValue: unknown,
      version: number,
    ): WriteTraceEvent => ({
      type: 'write',
      scope: sc,
      target: target as ReadableSignal<unknown>,
      key: findSignalKey(sc, target),
      prevValue,
      nextValue,
      version,
    });
    if (write) hooks.onWrite = (a, p, n, v) => write(event(a, p, n, v + 1));
    hooks.onStoreWrite = (s, p, n) => {
      const change = event(s, p, n, s._draftVersion('committed'));
      write?.(change);
      storeWrite?.(change);
    };
  }
  if (insp.onOptimisticLayer) {
    const trace = insp.onOptimisticLayer;
    hooks.onOptimisticLayer = (phase, layerId, target) =>
      trace({ type: 'optimistic', scope: sc, phase, layerId, target });
  }
  if (insp.onCompute) {
    const fn = insp.onCompute;
    hooks.onCompute = (c: ComputedNode<any>, changed, durationMs) =>
      fn({
        type: 'compute',
        scope: sc,
        target: c,
        value: c._val,
        changed,
        durationMs,
        version: c._version,
      });
  }
  if (insp.onFlush) {
    const fn = insp.onFlush;
    hooks.onFlush = (effectCount) => fn({ type: 'flush', scope: sc, effectCount });
  }
  if (insp.onError) hooks.onError = insp.onError;
  return registerInstrumentation(sc, hooks);
}

export function createSyncBridge(
  scope: ReactiveScope,
  adapter: SyncAdapter,
  options?: Omit<SyncBridgeOptions, 'scope'>,
): SyncBridgeHandle;
export function createSyncBridge(
  adapter: SyncAdapter,
  options?: SyncBridgeOptions,
): SyncBridgeHandle;
export function createSyncBridge(
  scopeOrAdapter: ReactiveScope | SyncAdapter,
  adapterOrOptions?: SyncAdapter | SyncBridgeOptions,
  maybeOptions?: Omit<SyncBridgeOptions, 'scope'>,
): SyncBridgeHandle {
  const hasScope = scopeOrAdapter instanceof ScopeImpl;
  const adapter = (hasScope ? adapterOrOptions : scopeOrAdapter) as SyncAdapter;
  const opts = (hasScope ? maybeOptions : adapterOrOptions) as SyncBridgeOptions | undefined;
  const sc = resolveScope(hasScope ? scopeOrAdapter : opts?.scope);
  const filter = opts?.filter;

  let txSeq = 0;
  let peer: string | undefined;
  const mkTxId =
    opts?.createTxId ??
    (() => {
      peer ??= globalThis.crypto?.randomUUID?.() ?? `${Date.now()}-${Math.random()}`;
      return `${peer}:${++txSeq}`;
    });

  let explicitByKey: Map<string, WritableSignal<any>> | undefined;
  let explicitByTarget: Map<object, string> | undefined;
  let derivedByRoot: Map<object, { key: string; sig: LiftedWritableSignal<any> }[]> | undefined;
  if (opts?.atoms) {
    explicitByKey = new Map();
    explicitByTarget = new Map();
    for (const [k, sig] of Object.entries(opts.atoms)) {
      const dep = resolveDepNode(sig);
      if (dep && dep._scope !== sc) throw new Error('different scope');
      explicitByKey.set(k, sig);
      if (sig instanceof AtomNode || isDraftStoreTarget(sig)) {
        explicitByTarget.set(sig, k);
      } else if (isLiftedSignal(sig)) {
        const rootSig = sig._rootSignal();
        let list = derivedByRoot?.get(rootSig);
        if (!list) (derivedByRoot ??= new Map()).set(rootSig, (list = []));
        list.push({ key: k, sig });
      }
    }
  }

  const pending = new Map<string, PendingOp>();
  const fieldDeltas = opts?.fieldDeltas === true;
  const history = new TransactionHistory(opts?.historySize);
  let applyingRemote = false;
  let disposed = false;

  const reportPushError = (err: unknown, patches: readonly StatePatch[]): void => {
    try {
      if (opts?.onPushError) opts.onPushError(err, patches);
      else sc._inst?.onError?.(err, 'flushHook');
    } catch {
      // Keep push error reporting isolated if an error reporter throws.
    }
  };

  const flushPending = (): void => {
    if (disposed || pending.size === 0) return;
    const txId = mkTxId();
    const patches = materializePendingPatches(pending, txId);
    pending.clear();
    if (patches.length === 0) return;
    remember(history.sent, txId, history.limit);
    let res: void | Promise<void>;
    if (opts?.onPushError) {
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

  const enqueueKey = (key: string, value: unknown): void => {
    if (filter !== undefined && !filter(key)) return;
    if (sc._tombstones !== undefined && value !== undefined) {
      if (sc._tombstones.delete(key) && sc._tombstones.size === 0) sc._tombstones = undefined;
    }
    enqueueSetOrDelete(pending, key, value);
    scheduleFlushHook(sc, flushPending);
  };

  const emitDerived = (root: object, prevBase: unknown, nextBase: unknown): void => {
    const list = derivedByRoot?.get(root);
    if (list) {
      for (const e of list) {
        const nv = e.sig._readFromRoot!(nextBase);
        if (!Object.is(e.sig._readFromRoot!(prevBase), nv)) enqueueKey(e.key, nv);
      }
    }
    if (sc._keyed) {
      for (const [k, sig] of sc._keyed) {
        if (sig instanceof AtomNode || isDraftStoreTarget(sig) || explicitByKey?.has(k)) continue;
        if (isLiftedSignal(sig) && sig._rootSignal() === root) {
          const nv = sig._readFromRoot(nextBase);
          if (!Object.is(sig._readFromRoot(prevBase), nv)) enqueueKey(k, nv);
        }
      }
    }
  };

  const onLocalWrite = (t: object, p: unknown, n: unknown): void => {
    if (disposed || applyingRemote || sc._hydrating) return;
    const key = explicitByTarget?.get(t) ?? findSignalKey(sc, t);
    if (key !== undefined) enqueueKey(key, n);
    emitDerived(t, p, n);
  };
  const onLocalStoreWrite = (t: object, p: unknown, n: unknown): void => {
    if (disposed || applyingRemote || sc._hydrating) return;
    const key = explicitByTarget?.get(t) ?? findSignalKey(sc, t);
    if (key !== undefined) {
      if (fieldDeltas) {
        if (filter === undefined || filter(key)) {
          if (sc._tombstones !== undefined) {
            if (sc._tombstones.delete(key) && sc._tombstones.size === 0) sc._tombstones = undefined;
          }
          if (enqueueStoreDiff(pending, key, p, n)) {
            scheduleFlushHook(sc, flushPending);
          }
        }
      } else {
        enqueueKey(key, n);
      }
    }
    emitDerived(t, p, n);
  };
  const unsubInst = registerInstrumentation(sc, {
    onWrite: onLocalWrite,
    onStoreWrite: onLocalStoreWrite,
  });

  function applyRemote(patches: readonly StatePatch[]): void {
    sc._batchDepth++;
    applyingRemote = true;
    try {
      for (const patch of patches) {
        const key = patch.key;
        if (filter && !filter(key)) continue;
        const target = explicitByKey?.get(key) ?? sc._keyed?.get(key);
        applyRemoteStatePatch(sc, patch, target, opts?.onDelete);
      }
    } finally {
      applyingRemote = false;
      endBatch(sc);
    }
  }

  let inbox: (readonly StatePatch[])[] | undefined;
  let unsubRemote: Unsubscribe;
  try {
    unsubRemote = adapter.subscribe((patches) => {
      if (sc.disposed || disposed || !patches.length) return;
      const accepted = history.accept(patches);
      if (!accepted.length) return;
      if (inbox) {
        inbox.push(accepted);
        return;
      }
      // User callbacks may synchronously deliver another transaction.
      inbox = [accepted];
      const errors: unknown[] = [];
      try {
        for (const batch of inbox) {
          if (disposed) break;
          try {
            applyRemote(batch);
          } catch (error) {
            for (const patch of batch) history.received.delete(patch.txId);
            errors.push(error);
          }
        }
      } finally {
        inbox = undefined;
      }
      if (errors.length) throw errors[0];
    });
  } catch (err) {
    unsubInst();
    throw err;
  }

  const disposeBridge = (): void => {
    if (disposed) return;
    disposed = true;
    unregScope();
    pending.clear();
    sc._flushHooks?.delete(flushPending);
    unsubInst();
    unsubRemote();
  };
  const unregScope = registerScopeCleanup(sc, disposeBridge);
  if (sc.disposed) disposeBridge();

  return {
    get pendingCount(): number {
      return pending.size;
    },
    deleteKey(key: string): void {
      if (disposed) return;
      if (filter !== undefined && !filter(key)) return;
      const hyd = sc._hydrated;
      if (hyd !== undefined && hyd.delete(key) && hyd.size === 0) sc._hydrated = undefined;
      (sc._tombstones ??= new Set()).add(key);
      pending.set(key, { kind: 'delete' });
      scheduleFlushHook(sc, flushPending);
    },
    flush(): void {
      if (disposed) return;
      sc._flushHooks?.delete(flushPending);
      flushPending();
    },
    dispose: disposeBridge,
  };
}
