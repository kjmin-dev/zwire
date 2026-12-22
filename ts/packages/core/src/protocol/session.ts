import { TransactionHistory, remember } from './history.ts';
import {
  applyCollectionPatchToBinding,
  coalesceCollectionDeltas,
  normalizeCollectionBinding,
  type CollectionBinding,
  type CollectionDelta,
  type CollectionPatch,
  type SyncableCollection,
} from './collections.ts';
import {
  applyRemoteStatePatch,
  enqueueSetOrDelete,
  enqueueStoreDiff,
  materializePendingPatches,
  type PendingOp,
} from './patch_ops.ts';
import { registerInstrumentation } from '../core/instrumentation.ts';
import {
  AtomNode,
  ScopeImpl,
  endBatch,
  isDraftStoreTarget,
  isLiftedSignal,
  registerScopeCleanup,
  resolveDepNode,
  resolveScope,
  scheduleFlushHook,
  type LiftedWritableSignal,
} from '../core/internal.ts';
import type { ReactiveScope, Unsubscribe, WritableSignal } from '../core/types.ts';
import {
  WIRE_PROTOCOL_VERSION,
  WireNackError,
  negotiateCapabilities,
  type AckFrame,
  type ErrorFrame,
  type NackFrame,
  type PatchFrame,
  type WireCapability,
  type WireErrorCode,
  type WireFrame,
  type WireSeq,
} from './frame.ts';
import type { StatePatch } from './index.ts';
import { dehydrate, hydrate } from './ssr.ts';

export interface OptimisticLayerLike {
  readonly active: boolean;
  settle(serverUpdate?: () => void): void;
  revert(): void;
}

const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);
const MAX_U64_BIGINT = 18446744073709551615n;

function toSeqBigInt(seq: WireSeq): bigint {
  if (typeof seq === 'bigint') {
    if (seq < 0n || seq > MAX_U64_BIGINT) {
      throw new RangeError(`WireSeq out of u64 range: ${seq}`);
    }
    return seq;
  }
  if (!Number.isSafeInteger(seq) || seq < 0) {
    throw new RangeError(`WireSeq must be a non-negative safe integer or u64 bigint: ${seq}`);
  }
  return BigInt(seq);
}

function toWireSeq(seq: bigint): WireSeq {
  return seq <= MAX_SAFE_BIGINT ? Number(seq) : seq;
}

export interface WireFrameAdapter {
  send(frame: WireFrame): void | Promise<void>;
  subscribe(onFrame: (frame: WireFrame) => void): Unsubscribe;
  /** Optional reconnect hook used by `createWireSession` when `autoResume !== false`. */
  onReconnect?(callback: () => void): Unsubscribe;
}

export type WireSessionState = 'idle' | 'handshaking' | 'ready' | 'resuming' | 'closed';

export type ReplaySinceResult =
  | { readonly kind: 'patches'; readonly frames: readonly PatchFrame[] }
  | { readonly kind: 'expired'; readonly headSeq: WireSeq };

export class ReplayLog {
  readonly maxEntries: number;
  private _headSeq: bigint;
  private readonly _entries: { readonly seq: bigint; readonly frame: PatchFrame }[];

  constructor(maxEntries = 256, initialSeq: WireSeq = 0) {
    if (!Number.isSafeInteger(maxEntries) || maxEntries < 1) {
      throw new RangeError('ReplayLog maxEntries must be a positive safe integer');
    }
    this.maxEntries = maxEntries;
    this._headSeq = toSeqBigInt(initialSeq);
    this._entries = [];
  }

  get headSeq(): WireSeq {
    return toWireSeq(this._headSeq);
  }

  get oldestSeq(): WireSeq | undefined {
    const first = this._entries[0];
    return first !== undefined ? toWireSeq(first.seq) : undefined;
  }

  get size(): number {
    return this._entries.length;
  }

  append(
    txId: string,
    patches: readonly StatePatch[],
    collections?: readonly CollectionPatch[],
  ): PatchFrame {
    const seqBig = this._headSeq + 1n;
    this._headSeq = seqBig;
    const seq = toWireSeq(seqBig);
    const frame: PatchFrame = {
      v: WIRE_PROTOCOL_VERSION,
      type: 'patch',
      seq,
      txId,
      ...(patches.length > 0 ? { patches: patches.map((p) => ({ ...p })) } : {}),
      ...(collections && collections.length > 0
        ? { collections: collections.map((c) => ({ ...c })) }
        : {}),
    };
    this._entries.push({ seq: seqBig, frame });
    if (this._entries.length > this.maxEntries) {
      this._entries.shift();
    }
    return frame;
  }

  since(afterSeq: WireSeq): ReplaySinceResult {
    const target = toSeqBigInt(afterSeq);
    if (target >= this._headSeq) {
      return { kind: 'patches', frames: [] };
    }
    const oldest = this._entries[0]?.seq;
    if (oldest === undefined || target + 1n < oldest) {
      return { kind: 'expired', headSeq: toWireSeq(this._headSeq) };
    }
    const out: PatchFrame[] = [];
    for (let i = 0; i < this._entries.length; i++) {
      const entry = this._entries[i]!;
      if (entry.seq > target) out.push(entry.frame);
    }
    return { kind: 'patches', frames: out };
  }
}

export interface BindOptimisticOptions {
  onAck?: (frame: AckFrame) => void;
  onNack?: (frame: NackFrame) => void;
}

export interface SendOptimisticResult {
  readonly txId: string;
  readonly ack: Promise<AckFrame>;
}

export interface AckOptions {
  seq?: WireSeq;
  patches?: readonly StatePatch[];
  collections?: readonly CollectionPatch[];
}

export interface NackOptions {
  reason?: string;
  seq?: WireSeq;
  retryable?: boolean;
  patches?: readonly StatePatch[];
  collections?: readonly CollectionPatch[];
}

export interface SendErrorOptions {
  recoverable?: boolean;
  txId?: string;
  seq?: WireSeq;
  details?: unknown;
}

export interface WireSessionOptions {
  scope?: ReactiveScope;
  role?: 'client' | 'server';
  peerId?: string;
  sessionId?: string;
  capabilities?: readonly WireCapability[];
  autoHandshake?: boolean;
  /** Automatically re-run `handshake(lastAppliedSeq)` when `adapter.onReconnect` fires (default: true). */
  autoResume?: boolean;
  atoms?: Record<string, WritableSignal<any>>;
  collections?: Record<string, SyncableCollection | CollectionBinding>;
  fieldDeltas?: boolean;
  filter?: (key: string) => boolean;
  createTxId?: () => string;
  historySize?: number;
  replayLog?: ReplayLog;
  initialSeq?: WireSeq;
  maxGapBuffer?: number;
  heartbeatMs?: number;
  heartbeatTimeoutMs?: number;
  onDelete?: (key: string) => void;
  onReady?: (capabilities: readonly WireCapability[], headSeq: WireSeq) => void;
  onGap?: (expectedSeq: WireSeq, receivedSeq: WireSeq) => void;
  onProtocolError?: (frame: ErrorFrame) => void;
  onHeartbeatTimeout?: () => void;
  onSendError?: (error: unknown, frame: WireFrame) => void;
}

export interface WireSessionHandle {
  readonly state: WireSessionState;
  readonly peerId: string;
  readonly negotiatedCapabilities: readonly WireCapability[];
  readonly lastAppliedSeq: WireSeq;
  readonly lastRttMs: number | undefined;
  readonly pendingCount: number;
  handshake(afterSeq?: WireSeq): void;
  resume(afterSeq?: WireSeq): void;
  ping(): void;
  sendSnapshot(): void;
  deleteKey(key: string): void;
  bindOptimistic(
    txId: string,
    layer: OptimisticLayerLike,
    options?: BindOptimisticOptions,
  ): Promise<AckFrame>;
  sendOptimistic(
    layer: OptimisticLayerLike,
    patches: readonly Omit<StatePatch, 'txId' | 'origin'>[],
    options?: BindOptimisticOptions,
  ): SendOptimisticResult;
  ack(txId: string, options?: AckOptions): void;
  nack(txId: string, code: WireErrorCode, options?: NackOptions): void;
  sendError(code: WireErrorCode, message: string, options?: SendErrorOptions): void;
  flush(): void;
  dispose(): void;
}

interface PendingOptimisticEntry {
  layer: OptimisticLayerLike;
  resolve: (frame: AckFrame) => void;
  reject: (err: unknown) => void;
  onAck?: (frame: AckFrame) => void;
  onNack?: (frame: NackFrame) => void;
}

const DEFAULT_CAPABILITIES: readonly WireCapability[] = [
  'ack',
  'collections',
  'fields',
  'heartbeat',
  'resume',
  'tombstone',
];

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

export function createWireSession(
  scope: ReactiveScope,
  adapter: WireFrameAdapter,
  options?: Omit<WireSessionOptions, 'scope'>,
): WireSessionHandle;
export function createWireSession(
  adapter: WireFrameAdapter,
  options?: WireSessionOptions,
): WireSessionHandle;
export function createWireSession(
  scopeOrAdapter: ReactiveScope | WireFrameAdapter,
  adapterOrOptions?: WireFrameAdapter | WireSessionOptions,
  maybeOptions?: Omit<WireSessionOptions, 'scope'>,
): WireSessionHandle {
  const hasScope = scopeOrAdapter instanceof ScopeImpl;
  const adapter = (hasScope ? adapterOrOptions : scopeOrAdapter) as WireFrameAdapter;
  const opts = (hasScope ? maybeOptions : adapterOrOptions) as WireSessionOptions | undefined;
  const sc = resolveScope(hasScope ? scopeOrAdapter : opts?.scope);

  const role = opts?.role ?? 'client';
  const localCapabilities: readonly WireCapability[] = opts?.capabilities ?? DEFAULT_CAPABILITIES;
  const filter = opts?.filter;
  const maxGapBuffer = Math.max(1, Math.floor(opts?.maxGapBuffer ?? 64));
  const peerId =
    opts?.peerId ?? globalThis.crypto?.randomUUID?.() ?? `peer_${Date.now()}_${Math.random()}`;

  let txSeq = 0;
  const mkTxId = opts?.createTxId ?? (() => `${peerId}:${++txSeq}`);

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

  let state: WireSessionState = 'idle';
  let negotiated: WireCapability[] = [];
  let lastAppliedSeq: bigint = opts?.initialSeq !== undefined ? toSeqBigInt(opts.initialSeq) : 0n;
  let lastRttMs: number | undefined;
  let resumeRequestedFor: bigint | undefined;
  let disposed = false;
  let applyingRemote = false;

  const pending = new Map<string, PendingOp>();
  const pendingCollections = new Map<string, CollectionDelta[]>();
  const collectionBindings = new Map<string, CollectionBinding>();
  if (opts?.collections) {
    for (const [name, entry] of Object.entries(opts.collections)) {
      collectionBindings.set(name, normalizeCollectionBinding(entry));
    }
  }
  const useFieldDeltas = (): boolean =>
    opts?.fieldDeltas !== undefined ? opts.fieldDeltas : negotiated.includes('fields');
  const history = new TransactionHistory(opts?.historySize);
  const gapBuffer = new Map<bigint, PatchFrame>();
  const pendingOptimistic = new Map<string, PendingOptimisticEntry>();

  let heartbeatTimer: ReturnType<typeof setInterval> | undefined;
  let pongTimer: ReturnType<typeof setTimeout> | undefined;
  let lastPingTs: number | undefined;
  let activeHeartbeatMs = opts?.heartbeatMs;

  const reportSendError = (err: unknown, frame: WireFrame): void => {
    try {
      if (opts?.onSendError) opts.onSendError(err, frame);
      else sc._inst?.onError?.(err, 'flushHook');
    } catch {
      // Isolate error reporter failures.
    }
  };

  const sendFrame = (frame: WireFrame): void => {
    if (disposed) return;
    let res: void | Promise<void>;
    try {
      res = adapter.send(frame);
    } catch (err) {
      reportSendError(err, frame);
      return;
    }
    if (typeof (res as PromiseLike<void> | undefined)?.then === 'function') {
      void Promise.resolve(res).catch((err: unknown) => {
        reportSendError(err, frame);
      });
    }
  };

  const clearHeartbeatTimers = (): void => {
    if (heartbeatTimer !== undefined) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = undefined;
    }
    if (pongTimer !== undefined) {
      clearTimeout(pongTimer);
      pongTimer = undefined;
    }
  };

  const sendPing = (): void => {
    if (disposed) return;
    const ts = Date.now();
    lastPingTs = ts;
    sendFrame({
      v: WIRE_PROTOCOL_VERSION,
      type: 'ping',
      ts,
      ...(lastAppliedSeq > 0n ? { seq: toWireSeq(lastAppliedSeq) } : {}),
    });
    const timeoutMs = opts?.heartbeatTimeoutMs ?? (activeHeartbeatMs ? activeHeartbeatMs * 2 : 0);
    if (timeoutMs > 0 && pongTimer === undefined) {
      pongTimer = setTimeout(() => {
        pongTimer = undefined;
        if (!disposed) opts?.onHeartbeatTimeout?.();
      }, timeoutMs);
      (pongTimer as { unref?: () => void }).unref?.();
    }
  };

  const startHeartbeat = (intervalMs: number | undefined): void => {
    clearHeartbeatTimers();
    if (!intervalMs || intervalMs <= 0 || disposed) return;
    activeHeartbeatMs = intervalMs;
    heartbeatTimer = setInterval(() => {
      sendPing();
    }, intervalMs);
    (heartbeatTimer as { unref?: () => void }).unref?.();
  };

  const applyPatches = (
    patches?: readonly StatePatch[],
    collections?: readonly CollectionPatch[],
  ): void => {
    if (!patches?.length && !collections?.length) return;
    sc._batchDepth++;
    applyingRemote = true;
    try {
      if (patches) {
        for (const patch of patches) {
          const key = patch.key;
          if (filter && !filter(key)) continue;
          const target = explicitByKey?.get(key) ?? sc._keyed?.get(key);
          applyRemoteStatePatch(sc, patch, target, opts?.onDelete);
        }
      }
      if (collections) {
        for (const cp of collections) {
          if (filter && !filter(cp.collection)) continue;
          const binding = collectionBindings.get(cp.collection);
          if (binding) applyCollectionPatchToBinding(binding, cp);
        }
      }
    } finally {
      applyingRemote = false;
      endBatch(sc);
    }
  };

  const applyPatchFrame = (frame: PatchFrame): void => {
    const rawPatches = frame.patches ?? [];
    const rawCols = frame.collections ?? [];
    const acceptedPatches = rawPatches.length ? history.accept(rawPatches) : [];
    const acceptedCols = rawCols.filter(
      ({ txId }) => !history.sent.has(txId) && !history.received.has(txId),
    );
    if (acceptedCols.length) {
      for (const txId of new Set(acceptedCols.map((c) => c.txId))) {
        remember(history.received, txId, history.limit);
      }
    }
    if (acceptedPatches.length || acceptedCols.length) {
      try {
        applyPatches(acceptedPatches, acceptedCols);
      } catch (err) {
        for (const p of acceptedPatches) history.received.delete(p.txId);
        for (const c of acceptedCols) history.received.delete(c.txId);
        throw err;
      }
    }
    if (frame.seq !== undefined) {
      const seqBig = toSeqBigInt(frame.seq);
      if (seqBig > lastAppliedSeq) lastAppliedSeq = seqBig;
    }
  };

  const drainGapBuffer = (): void => {
    for (;;) {
      const nextSeq = lastAppliedSeq + 1n;
      const buffered = gapBuffer.get(nextSeq);
      if (!buffered) break;
      gapBuffer.delete(nextSeq);
      applyPatchFrame(buffered);
    }
    if (gapBuffer.size === 0 && state === 'resuming') {
      state = 'ready';
      resumeRequestedFor = undefined;
    }
  };

  const flushPending = (): void => {
    if (disposed || (pending.size === 0 && pendingCollections.size === 0)) return;
    const txId = mkTxId();
    const patches = materializePendingPatches(pending, txId);
    pending.clear();

    const colPatches: CollectionPatch[] = [];
    for (const [name, rawDeltas] of pendingCollections) {
      const binding = collectionBindings.get(name);
      const coalesced = coalesceCollectionDeltas(rawDeltas, binding?.getId);
      for (let i = 0; i < coalesced.length; i++) {
        const d = coalesced[i]!;
        if (d.op === 'clear') {
          colPatches.push({ collection: name, op: 'clear', origin: 'local', txId });
        } else if (d.op === 'upsert') {
          const item = binding?.encodeItem ? binding.encodeItem(d.item) : d.item;
          colPatches.push({ collection: name, op: 'upsert', item, origin: 'local', txId });
        } else {
          const id = binding?.encodeId ? binding.encodeId(d.id) : d.id;
          colPatches.push({ collection: name, op: 'delete', id, origin: 'local', txId });
        }
      }
    }
    pendingCollections.clear();

    if (patches.length === 0 && colPatches.length === 0) return;
    remember(history.sent, txId, history.limit);

    const frame: PatchFrame = opts?.replayLog
      ? opts.replayLog.append(txId, patches, colPatches)
      : {
          v: WIRE_PROTOCOL_VERSION,
          type: 'patch',
          txId,
          ...(patches.length > 0 ? { patches } : {}),
          ...(colPatches.length > 0 ? { collections: colPatches } : {}),
        };
    if (frame.seq !== undefined) {
      const seqBig = toSeqBigInt(frame.seq);
      if (seqBig > lastAppliedSeq) lastAppliedSeq = seqBig;
    }
    sendFrame(frame);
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
      if (useFieldDeltas()) {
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

  const colUnsubs: Unsubscribe[] = [];
  for (const [name, binding] of collectionBindings) {
    if (binding.collection.subscribeChanges) {
      colUnsubs.push(
        binding.collection.subscribeChanges((changes) => {
          if (disposed || applyingRemote || sc._hydrating) return;
          if (filter !== undefined && !filter(name)) return;
          let list = pendingCollections.get(name);
          if (!list) pendingCollections.set(name, (list = []));
          for (let i = 0; i < changes.length; i++) list.push(changes[i]!);
          scheduleFlushHook(sc, flushPending);
        }),
      );
    }
  }

  const sendSnapshotFrame = (): void => {
    const seq = opts?.replayLog ? opts.replayLog.headSeq : toWireSeq(lastAppliedSeq);
    const raw = dehydrate(sc);
    let stateSnap = raw;
    if (filter) {
      stateSnap = {};
      for (const [k, v] of Object.entries(raw)) {
        if (filter(k)) stateSnap[k] = v;
      }
    }
    let collectionsSnap: Record<string, unknown[]> | undefined;
    if (collectionBindings.size > 0) {
      collectionsSnap = {};
      for (const [name, binding] of collectionBindings) {
        if (filter && !filter(name)) continue;
        if (binding.collection.values) {
          const rows: unknown[] = [];
          for (const item of binding.collection.values()) {
            rows.push(binding.encodeItem ? binding.encodeItem(item) : item);
          }
          collectionsSnap[name] = rows;
        }
      }
    }
    sendFrame({
      v: WIRE_PROTOCOL_VERSION,
      type: 'snapshot',
      seq,
      state: stateSnap,
      ...(collectionsSnap !== undefined && Object.keys(collectionsSnap).length > 0
        ? { collections: collectionsSnap }
        : {}),
    });
  };

  const handleResumeRequest = (afterSeq: WireSeq): void => {
    if (!opts?.replayLog) {
      sendSnapshotFrame();
      return;
    }
    const result = opts.replayLog.since(afterSeq);
    if (result.kind === 'patches') {
      for (const frame of result.frames) {
        sendFrame(frame);
      }
    } else {
      sendSnapshotFrame();
    }
  };

  const handleFrame = (frame: WireFrame): void => {
    if (disposed || sc.disposed) return;

    switch (frame.type) {
      case 'hello': {
        negotiated = negotiateCapabilities(localCapabilities, frame.capabilities);
        const headSeq = opts?.replayLog ? opts.replayLog.headSeq : toWireSeq(lastAppliedSeq);
        let resumed: boolean | undefined;
        let replayFrames: readonly PatchFrame[] | undefined;
        let needSnapshot = false;
        if (frame.afterSeq !== undefined && opts?.replayLog) {
          const res = opts.replayLog.since(frame.afterSeq);
          if (res.kind === 'patches') {
            resumed = true;
            replayFrames = res.frames;
          } else {
            resumed = false;
            needSnapshot = true;
          }
        }
        state = 'ready';
        sendFrame({
          v: WIRE_PROTOCOL_VERSION,
          type: 'welcome',
          peerId,
          capabilities: negotiated,
          seq: headSeq,
          ...(opts?.sessionId !== undefined ? { sessionId: opts.sessionId } : {}),
          ...(opts?.heartbeatMs !== undefined ? { heartbeatMs: opts.heartbeatMs } : {}),
          ...(resumed !== undefined ? { resumed } : {}),
        });
        if (replayFrames) {
          for (const pf of replayFrames) sendFrame(pf);
        } else if (needSnapshot) {
          sendSnapshotFrame();
        }
        opts?.onReady?.(negotiated, headSeq);
        break;
      }

      case 'welcome': {
        negotiated = negotiateCapabilities(localCapabilities, frame.capabilities);
        const headSeqBig = toSeqBigInt(frame.seq);
        if (frame.resumed !== true && lastAppliedSeq === 0n && headSeqBig > 0n) {
          lastAppliedSeq = headSeqBig;
        }
        state = 'ready';
        if (negotiated.includes('heartbeat')) {
          const interval =
            frame.heartbeatMs !== undefined ? Number(frame.heartbeatMs) : opts?.heartbeatMs;
          startHeartbeat(interval);
        }
        opts?.onReady?.(negotiated, toWireSeq(headSeqBig));
        break;
      }

      case 'patch': {
        if (frame.seq === undefined) {
          applyPatchFrame(frame);
          break;
        }
        const seqBig = toSeqBigInt(frame.seq);
        if (seqBig <= lastAppliedSeq) {
          // Duplicate or already applied frame; ignore idempotently.
          break;
        }
        if (seqBig === lastAppliedSeq + 1n) {
          applyPatchFrame(frame);
          drainGapBuffer();
        } else {
          // Gap detected!
          if (gapBuffer.size < maxGapBuffer) {
            gapBuffer.set(seqBig, frame);
          }
          state = 'resuming';
          opts?.onGap?.(toWireSeq(lastAppliedSeq + 1n), toWireSeq(seqBig));
          if (resumeRequestedFor !== lastAppliedSeq) {
            resumeRequestedFor = lastAppliedSeq;
            sendFrame({
              v: WIRE_PROTOCOL_VERSION,
              type: 'resume',
              afterSeq: toWireSeq(lastAppliedSeq),
              ...(opts?.sessionId !== undefined ? { sessionId: opts.sessionId } : {}),
            });
          }
        }
        break;
      }

      case 'snapshot': {
        const snapSeq = toSeqBigInt(frame.seq);
        applyingRemote = true;
        try {
          hydrate(sc, frame.state);
          if (frame.collections) {
            sc._batchDepth++;
            try {
              for (const [name, rows] of Object.entries(frame.collections)) {
                if (filter && !filter(name)) continue;
                const binding = collectionBindings.get(name);
                if (!binding) continue;
                binding.collection.clear();
                for (let i = 0; i < rows.length; i++) {
                  const item = binding.decodeItem ? binding.decodeItem(rows[i]) : rows[i];
                  binding.collection.upsert(item);
                }
              }
            } finally {
              endBatch(sc);
            }
          }
        } finally {
          applyingRemote = false;
        }
        lastAppliedSeq = snapSeq;
        for (const bufferedSeq of gapBuffer.keys()) {
          if (bufferedSeq <= snapSeq) gapBuffer.delete(bufferedSeq);
        }
        resumeRequestedFor = undefined;
        state = 'ready';
        drainGapBuffer();
        break;
      }

      case 'resume': {
        handleResumeRequest(frame.afterSeq);
        break;
      }

      case 'ack': {
        const entry = pendingOptimistic.get(frame.txId);
        if (entry) pendingOptimistic.delete(frame.txId);
        let gapReceived: bigint | undefined;
        if (frame.seq !== undefined) {
          const seqBig = toSeqBigInt(frame.seq);
          if (seqBig === lastAppliedSeq + 1n) {
            lastAppliedSeq = seqBig;
          } else if (seqBig > lastAppliedSeq + 1n) {
            gapReceived = seqBig;
          }
        }
        const patches = frame.patches;
        const cols = frame.collections;
        const applyAckPayloads = (): void => {
          const acceptedP = patches && patches.length > 0 ? history.accept(patches) : [];
          const acceptedC =
            cols && cols.length > 0
              ? cols.filter(({ txId }) => !history.sent.has(txId) && !history.received.has(txId))
              : [];
          if (acceptedC.length) {
            for (const txId of new Set(acceptedC.map((c) => c.txId))) {
              remember(history.received, txId, history.limit);
            }
          }
          if (acceptedP.length || acceptedC.length) applyPatches(acceptedP, acceptedC);
        };
        if (entry) {
          if (entry.layer.active) {
            if ((patches && patches.length > 0) || (cols && cols.length > 0)) {
              entry.layer.settle(applyAckPayloads);
            } else {
              entry.layer.settle();
            }
          } else {
            applyAckPayloads();
          }
          entry.onAck?.(frame);
          entry.resolve(frame);
        } else {
          applyAckPayloads();
        }
        if (gapReceived !== undefined) {
          state = 'resuming';
          opts?.onGap?.(toWireSeq(lastAppliedSeq + 1n), toWireSeq(gapReceived));
          if (resumeRequestedFor !== lastAppliedSeq) {
            resumeRequestedFor = lastAppliedSeq;
            sendFrame({
              v: WIRE_PROTOCOL_VERSION,
              type: 'resume',
              afterSeq: toWireSeq(lastAppliedSeq),
              ...(opts?.sessionId !== undefined ? { sessionId: opts.sessionId } : {}),
            });
          }
        } else {
          drainGapBuffer();
        }
        break;
      }

      case 'nack': {
        const entry = pendingOptimistic.get(frame.txId);
        if (entry) pendingOptimistic.delete(frame.txId);
        let gapReceived: bigint | undefined;
        if (frame.seq !== undefined) {
          const seqBig = toSeqBigInt(frame.seq);
          if (seqBig === lastAppliedSeq + 1n) {
            lastAppliedSeq = seqBig;
          } else if (seqBig > lastAppliedSeq + 1n) {
            gapReceived = seqBig;
          }
        }
        if (entry && entry.layer.active) {
          entry.layer.revert();
        }
        const patches = frame.patches;
        const cols = frame.collections;
        const acceptedP = patches && patches.length > 0 ? history.accept(patches) : [];
        const acceptedC =
          cols && cols.length > 0
            ? cols.filter(({ txId }) => !history.sent.has(txId) && !history.received.has(txId))
            : [];
        if (acceptedC.length) {
          for (const txId of new Set(acceptedC.map((c) => c.txId))) {
            remember(history.received, txId, history.limit);
          }
        }
        if (acceptedP.length || acceptedC.length) applyPatches(acceptedP, acceptedC);
        if (entry) {
          entry.onNack?.(frame);
          entry.reject(new WireNackError(frame));
        }
        if (gapReceived !== undefined) {
          state = 'resuming';
          opts?.onGap?.(toWireSeq(lastAppliedSeq + 1n), toWireSeq(gapReceived));
          if (resumeRequestedFor !== lastAppliedSeq) {
            resumeRequestedFor = lastAppliedSeq;
            sendFrame({
              v: WIRE_PROTOCOL_VERSION,
              type: 'resume',
              afterSeq: toWireSeq(lastAppliedSeq),
              ...(opts?.sessionId !== undefined ? { sessionId: opts.sessionId } : {}),
            });
          }
        } else {
          drainGapBuffer();
        }
        break;
      }

      case 'ping': {
        sendFrame({
          v: WIRE_PROTOCOL_VERSION,
          type: 'pong',
          ...(frame.ts !== undefined ? { ts: frame.ts } : {}),
          ...(lastAppliedSeq > 0n ? { seq: toWireSeq(lastAppliedSeq) } : {}),
        });
        break;
      }

      case 'pong': {
        if (pongTimer !== undefined) {
          clearTimeout(pongTimer);
          pongTimer = undefined;
        }
        if (frame.ts !== undefined) {
          const sentTs = Number(frame.ts);
          lastRttMs = Math.max(0, Date.now() - sentTs);
        } else if (lastPingTs !== undefined) {
          lastRttMs = Math.max(0, Date.now() - lastPingTs);
        }
        break;
      }

      case 'error': {
        if (opts?.onProtocolError) {
          opts.onProtocolError(frame);
        } else {
          sc._inst?.onError?.(
            new Error(`Wire error [${frame.code}]: ${frame.message}`),
            'flushHook',
          );
        }
        break;
      }
    }
  };

  let unsubRemote: Unsubscribe;
  try {
    unsubRemote = adapter.subscribe(handleFrame);
  } catch (err) {
    unsubInst();
    throw err;
  }

  const doHandshake = (afterSeq?: WireSeq): void => {
    if (disposed) return;
    state = 'handshaking';
    const seqArg =
      afterSeq !== undefined
        ? afterSeq
        : lastAppliedSeq > 0n
          ? toWireSeq(lastAppliedSeq)
          : undefined;
    sendFrame({
      v: WIRE_PROTOCOL_VERSION,
      type: 'hello',
      peerId,
      capabilities: [...localCapabilities].toSorted(),
      ...(seqArg !== undefined ? { afterSeq: seqArg } : {}),
      ...(opts?.sessionId !== undefined ? { sessionId: opts.sessionId } : {}),
    });
  };

  let unsubReconnect: Unsubscribe | undefined;
  if (role === 'client' && opts?.autoResume !== false && adapter.onReconnect) {
    unsubReconnect = adapter.onReconnect(() => {
      if (!disposed && !sc.disposed) {
        doHandshake(toWireSeq(lastAppliedSeq));
      }
    });
  }

  const disposeSession = (): void => {
    if (disposed) return;
    disposed = true;
    state = 'closed';
    clearHeartbeatTimers();
    unregScope();
    pending.clear();
    pendingCollections.clear();
    gapBuffer.clear();
    sc._flushHooks?.delete(flushPending);
    unsubInst();
    for (const u of colUnsubs) u();
    unsubReconnect?.();
    unsubRemote();
    for (const [txId, entry] of pendingOptimistic) {
      pendingOptimistic.delete(txId);
      entry.reject(new Error(`WireSession disposed while awaiting ACK for tx '${txId}'`));
    }
  };

  const unregScope = registerScopeCleanup(sc, disposeSession);
  if (sc.disposed) {
    disposeSession();
  } else if (role === 'client' && opts?.autoHandshake !== false) {
    doHandshake();
  }

  return {
    get state(): WireSessionState {
      return state;
    },
    get peerId(): string {
      return peerId;
    },
    get negotiatedCapabilities(): readonly WireCapability[] {
      return negotiated;
    },
    get lastAppliedSeq(): WireSeq {
      return toWireSeq(lastAppliedSeq);
    },
    get lastRttMs(): number | undefined {
      return lastRttMs;
    },
    get pendingCount(): number {
      let colCount = 0;
      for (const list of pendingCollections.values()) colCount += list.length;
      return pending.size + colCount;
    },
    handshake: doHandshake,
    resume(afterSeq?: WireSeq): void {
      if (disposed) return;
      const targetBig = afterSeq !== undefined ? toSeqBigInt(afterSeq) : lastAppliedSeq;
      const target = toWireSeq(targetBig);
      state = 'resuming';
      resumeRequestedFor = targetBig;
      sendFrame({
        v: WIRE_PROTOCOL_VERSION,
        type: 'resume',
        afterSeq: target,
        ...(opts?.sessionId !== undefined ? { sessionId: opts.sessionId } : {}),
      });
    },
    ping: sendPing,
    sendSnapshot: sendSnapshotFrame,
    deleteKey(key: string): void {
      if (disposed) return;
      if (filter !== undefined && !filter(key)) return;
      const hyd = sc._hydrated;
      if (hyd !== undefined && hyd.delete(key) && hyd.size === 0) sc._hydrated = undefined;
      (sc._tombstones ??= new Set()).add(key);
      pending.set(key, { kind: 'delete' });
      scheduleFlushHook(sc, flushPending);
    },
    bindOptimistic(
      txId: string,
      layer: OptimisticLayerLike,
      bindOpts?: BindOptimisticOptions,
    ): Promise<AckFrame> {
      if (disposed) {
        return Promise.reject(new Error('WireSession is disposed'));
      }
      return new Promise<AckFrame>((resolve, reject) => {
        pendingOptimistic.set(txId, {
          layer,
          resolve,
          reject,
          onAck: bindOpts?.onAck,
          onNack: bindOpts?.onNack,
        });
      });
    },
    sendOptimistic(
      layer: OptimisticLayerLike,
      rawPatches: readonly Omit<StatePatch, 'txId' | 'origin'>[],
      bindOpts?: BindOptimisticOptions,
    ): SendOptimisticResult {
      const txId = mkTxId();
      remember(history.sent, txId, history.limit);
      const patches: StatePatch[] = rawPatches.map((p) => ({
        ...p,
        origin: 'local',
        txId,
      }));
      const ackPromise = new Promise<AckFrame>((resolve, reject) => {
        if (disposed) {
          reject(new Error('WireSession is disposed'));
          return;
        }
        pendingOptimistic.set(txId, {
          layer,
          resolve,
          reject,
          onAck: bindOpts?.onAck,
          onNack: bindOpts?.onNack,
        });
      });
      if (!disposed) {
        sendFrame({
          v: WIRE_PROTOCOL_VERSION,
          type: 'patch',
          txId,
          patches,
          requiresAck: true,
        });
      }
      return { txId, ack: ackPromise };
    },
    ack(txId: string, ackOpts?: AckOptions): void {
      if (disposed) return;
      sendFrame({
        v: WIRE_PROTOCOL_VERSION,
        type: 'ack',
        txId,
        ...(ackOpts?.seq !== undefined ? { seq: ackOpts.seq } : {}),
        ...(ackOpts?.patches !== undefined ? { patches: ackOpts.patches } : {}),
        ...(ackOpts?.collections !== undefined ? { collections: ackOpts.collections } : {}),
      });
    },
    nack(txId: string, code: WireErrorCode, nackOpts?: NackOptions): void {
      if (disposed) return;
      sendFrame({
        v: WIRE_PROTOCOL_VERSION,
        type: 'nack',
        txId,
        code,
        ...(nackOpts?.reason !== undefined ? { reason: nackOpts.reason } : {}),
        ...(nackOpts?.seq !== undefined ? { seq: nackOpts.seq } : {}),
        ...(nackOpts?.retryable !== undefined ? { retryable: nackOpts.retryable } : {}),
        ...(nackOpts?.patches !== undefined ? { patches: nackOpts.patches } : {}),
        ...(nackOpts?.collections !== undefined ? { collections: nackOpts.collections } : {}),
      });
    },
    sendError(code: WireErrorCode, message: string, errOpts?: SendErrorOptions): void {
      if (disposed) return;
      sendFrame({
        v: WIRE_PROTOCOL_VERSION,
        type: 'error',
        code,
        message,
        recoverable: errOpts?.recoverable ?? true,
        ...(errOpts?.txId !== undefined ? { txId: errOpts.txId } : {}),
        ...(errOpts?.seq !== undefined ? { seq: errOpts.seq } : {}),
        ...(errOpts?.details !== undefined ? { details: errOpts.details } : {}),
      });
    },
    flush(): void {
      if (disposed) return;
      sc._flushHooks?.delete(flushPending);
      flushPending();
    },
    dispose: disposeSession,
  };
}
