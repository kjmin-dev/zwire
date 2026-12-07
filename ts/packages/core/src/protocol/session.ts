import { TransactionHistory, remember } from './history.ts';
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
  writeSignalBase,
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

export interface WireFrameAdapter {
  send(frame: WireFrame): void | Promise<void>;
  subscribe(onFrame: (frame: WireFrame) => void): Unsubscribe;
}

export type WireSessionState = 'idle' | 'handshaking' | 'ready' | 'resuming' | 'closed';

export type ReplaySinceResult =
  | { readonly kind: 'patches'; readonly frames: readonly PatchFrame[] }
  | { readonly kind: 'expired'; readonly headSeq: number };

export class ReplayLog {
  readonly maxEntries: number;
  private _headSeq: number;
  private readonly _entries: PatchFrame[];

  constructor(maxEntries = 256, initialSeq = 0) {
    if (!Number.isSafeInteger(maxEntries) || maxEntries < 1) {
      throw new RangeError('ReplayLog maxEntries must be a positive safe integer');
    }
    if (!Number.isSafeInteger(initialSeq) || initialSeq < 0) {
      throw new RangeError('ReplayLog initialSeq must be a non-negative safe integer');
    }
    this.maxEntries = maxEntries;
    this._headSeq = initialSeq;
    this._entries = [];
  }

  get headSeq(): number {
    return this._headSeq;
  }

  get oldestSeq(): number | undefined {
    const first = this._entries[0];
    return first !== undefined ? Number(first.seq) : undefined;
  }

  get size(): number {
    return this._entries.length;
  }

  append(txId: string, patches: readonly StatePatch[]): PatchFrame {
    const seq = ++this._headSeq;
    const frame: PatchFrame = {
      v: WIRE_PROTOCOL_VERSION,
      type: 'patch',
      seq,
      txId,
      patches: patches.map((p) => ({ ...p })),
    };
    this._entries.push(frame);
    if (this._entries.length > this.maxEntries) {
      this._entries.shift();
    }
    return frame;
  }

  since(afterSeq: WireSeq): ReplaySinceResult {
    const target = Number(afterSeq);
    if (target >= this._headSeq) {
      return { kind: 'patches', frames: [] };
    }
    const oldest = this.oldestSeq;
    if (oldest === undefined || target + 1 < oldest) {
      return { kind: 'expired', headSeq: this._headSeq };
    }
    const out: PatchFrame[] = [];
    for (let i = 0; i < this._entries.length; i++) {
      const entry = this._entries[i]!;
      if (Number(entry.seq) > target) out.push(entry);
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
}

export interface NackOptions {
  reason?: string;
  seq?: WireSeq;
  retryable?: boolean;
  patches?: readonly StatePatch[];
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
  atoms?: Record<string, WritableSignal<any>>;
  filter?: (key: string) => boolean;
  createTxId?: () => string;
  historySize?: number;
  replayLog?: ReplayLog;
  initialSeq?: number;
  maxGapBuffer?: number;
  heartbeatMs?: number;
  heartbeatTimeoutMs?: number;
  onReady?: (capabilities: readonly WireCapability[], headSeq: number) => void;
  onGap?: (expectedSeq: number, receivedSeq: number) => void;
  onProtocolError?: (frame: ErrorFrame) => void;
  onHeartbeatTimeout?: () => void;
  onSendError?: (error: unknown, frame: WireFrame) => void;
}

export interface WireSessionHandle {
  readonly state: WireSessionState;
  readonly peerId: string;
  readonly negotiatedCapabilities: readonly WireCapability[];
  readonly lastAppliedSeq: number;
  readonly lastRttMs: number | undefined;
  readonly pendingCount: number;
  handshake(afterSeq?: WireSeq): void;
  resume(afterSeq?: WireSeq): void;
  ping(): void;
  sendSnapshot(): void;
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

const DEFAULT_CAPABILITIES: readonly WireCapability[] = ['ack', 'heartbeat', 'resume'];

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
  let lastAppliedSeq = opts?.initialSeq ?? 0;
  let lastRttMs: number | undefined;
  let resumeRequestedFor: number | undefined;
  let disposed = false;
  let applyingRemote = false;

  const pending = new Map<string, unknown>();
  const history = new TransactionHistory(opts?.historySize);
  const gapBuffer = new Map<number, PatchFrame>();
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
      ...(lastAppliedSeq > 0 ? { seq: lastAppliedSeq } : {}),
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

  const applyPatches = (patches: readonly StatePatch[]): void => {
    if (!patches.length) return;
    sc._batchDepth++;
    applyingRemote = true;
    try {
      for (const patch of patches) {
        const key = patch.key;
        if (filter && !filter(key)) continue;
        const target = explicitByKey?.get(key) ?? sc._keyed?.get(key);
        if (target) {
          const hyd = sc._hydrated;
          if (hyd?.delete(key) && !hyd.size) sc._hydrated = undefined;
          writeSignalBase(sc, target, patch.value);
        } else {
          (sc._hydrated ??= new Map()).set(key, patch.value);
        }
      }
    } finally {
      applyingRemote = false;
      endBatch(sc);
    }
  };

  const applyPatchFrame = (frame: PatchFrame): void => {
    const accepted = history.accept(frame.patches);
    if (accepted.length) {
      try {
        applyPatches(accepted);
      } catch (err) {
        for (const p of accepted) history.received.delete(p.txId);
        throw err;
      }
    }
    if (frame.seq !== undefined) {
      const seqNum = Number(frame.seq);
      if (seqNum > lastAppliedSeq) lastAppliedSeq = seqNum;
    }
  };

  const drainGapBuffer = (): void => {
    for (;;) {
      const nextSeq = lastAppliedSeq + 1;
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
    if (disposed || pending.size === 0) return;
    const txId = mkTxId();
    remember(history.sent, txId, history.limit);
    const patches: StatePatch[] = [];
    for (const [key, value] of pending) patches.push({ key, value, origin: 'local', txId });
    pending.clear();

    const frame: PatchFrame = opts?.replayLog
      ? opts.replayLog.append(txId, patches)
      : { v: WIRE_PROTOCOL_VERSION, type: 'patch', txId, patches };
    if (frame.seq !== undefined && Number(frame.seq) > lastAppliedSeq) {
      lastAppliedSeq = Number(frame.seq);
    }
    sendFrame(frame);
  };

  const enqueueKey = (key: string, value: unknown): void => {
    if (filter !== undefined && !filter(key)) return;
    pending.set(key, value);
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

  const onLocal = (t: object, p: unknown, n: unknown): void => {
    if (disposed || applyingRemote || sc._hydrating) return;
    const key = explicitByTarget?.get(t) ?? findSignalKey(sc, t);
    if (key !== undefined) enqueueKey(key, n);
    emitDerived(t, p, n);
  };
  const unsubInst = registerInstrumentation(sc, { onWrite: onLocal, onStoreWrite: onLocal });

  const sendSnapshotFrame = (): void => {
    const seq = opts?.replayLog ? opts.replayLog.headSeq : lastAppliedSeq;
    const raw = dehydrate(sc);
    let stateSnap = raw;
    if (filter) {
      stateSnap = {};
      for (const [k, v] of Object.entries(raw)) {
        if (filter(k)) stateSnap[k] = v;
      }
    }
    sendFrame({
      v: WIRE_PROTOCOL_VERSION,
      type: 'snapshot',
      seq,
      state: stateSnap,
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
        const headSeq = opts?.replayLog ? opts.replayLog.headSeq : lastAppliedSeq;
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
        const headSeq = Number(frame.seq);
        if (frame.resumed !== true && lastAppliedSeq === 0 && headSeq > 0) {
          lastAppliedSeq = headSeq;
        }
        state = 'ready';
        if (negotiated.includes('heartbeat')) {
          const interval =
            frame.heartbeatMs !== undefined ? Number(frame.heartbeatMs) : opts?.heartbeatMs;
          startHeartbeat(interval);
        }
        opts?.onReady?.(negotiated, headSeq);
        break;
      }

      case 'patch': {
        if (frame.seq === undefined) {
          applyPatchFrame(frame);
          break;
        }
        const seqNum = Number(frame.seq);
        if (seqNum <= lastAppliedSeq) {
          // Duplicate or already applied frame; ignore idempotently.
          break;
        }
        if (seqNum === lastAppliedSeq + 1) {
          applyPatchFrame(frame);
          drainGapBuffer();
        } else {
          // Gap detected!
          if (gapBuffer.size < maxGapBuffer) {
            gapBuffer.set(seqNum, frame);
          }
          state = 'resuming';
          opts?.onGap?.(lastAppliedSeq + 1, seqNum);
          if (resumeRequestedFor !== lastAppliedSeq) {
            resumeRequestedFor = lastAppliedSeq;
            sendFrame({
              v: WIRE_PROTOCOL_VERSION,
              type: 'resume',
              afterSeq: lastAppliedSeq,
              ...(opts?.sessionId !== undefined ? { sessionId: opts.sessionId } : {}),
            });
          }
        }
        break;
      }

      case 'snapshot': {
        const snapSeq = Number(frame.seq);
        applyingRemote = true;
        try {
          hydrate(sc, frame.state);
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
        if (frame.seq !== undefined && Number(frame.seq) === lastAppliedSeq + 1) {
          lastAppliedSeq = Number(frame.seq);
        }
        if (entry) {
          const patches = frame.patches;
          if (entry.layer.active) {
            if (patches && patches.length > 0) {
              entry.layer.settle(() => {
                const accepted = history.accept(patches);
                if (accepted.length) applyPatches(accepted);
              });
            } else {
              entry.layer.settle();
            }
          } else if (patches && patches.length > 0) {
            const accepted = history.accept(patches);
            if (accepted.length) applyPatches(accepted);
          }
          entry.onAck?.(frame);
          entry.resolve(frame);
        } else if (frame.patches && frame.patches.length > 0) {
          const accepted = history.accept(frame.patches);
          if (accepted.length) applyPatches(accepted);
        }
        drainGapBuffer();
        break;
      }

      case 'nack': {
        const entry = pendingOptimistic.get(frame.txId);
        if (entry) pendingOptimistic.delete(frame.txId);
        if (frame.seq !== undefined && Number(frame.seq) === lastAppliedSeq + 1) {
          lastAppliedSeq = Number(frame.seq);
        }
        if (entry && entry.layer.active) {
          entry.layer.revert();
        }
        if (frame.patches && frame.patches.length > 0) {
          const accepted = history.accept(frame.patches);
          if (accepted.length) applyPatches(accepted);
        }
        if (entry) {
          entry.onNack?.(frame);
          entry.reject(new WireNackError(frame));
        }
        drainGapBuffer();
        break;
      }

      case 'ping': {
        sendFrame({
          v: WIRE_PROTOCOL_VERSION,
          type: 'pong',
          ...(frame.ts !== undefined ? { ts: frame.ts } : {}),
          ...(lastAppliedSeq > 0 ? { seq: lastAppliedSeq } : {}),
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
      afterSeq !== undefined ? afterSeq : lastAppliedSeq > 0 ? lastAppliedSeq : undefined;
    sendFrame({
      v: WIRE_PROTOCOL_VERSION,
      type: 'hello',
      peerId,
      capabilities: [...localCapabilities].toSorted(),
      ...(seqArg !== undefined ? { afterSeq: seqArg } : {}),
      ...(opts?.sessionId !== undefined ? { sessionId: opts.sessionId } : {}),
    });
  };

  const disposeSession = (): void => {
    if (disposed) return;
    disposed = true;
    state = 'closed';
    clearHeartbeatTimers();
    unregScope();
    pending.clear();
    gapBuffer.clear();
    sc._flushHooks?.delete(flushPending);
    unsubInst();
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
    get lastAppliedSeq(): number {
      return lastAppliedSeq;
    },
    get lastRttMs(): number | undefined {
      return lastRttMs;
    },
    get pendingCount(): number {
      return pending.size;
    },
    handshake: doHandshake,
    resume(afterSeq?: WireSeq): void {
      if (disposed) return;
      const target = afterSeq ?? lastAppliedSeq;
      state = 'resuming';
      resumeRequestedFor = Number(target);
      sendFrame({
        v: WIRE_PROTOCOL_VERSION,
        type: 'resume',
        afterSeq: target,
        ...(opts?.sessionId !== undefined ? { sessionId: opts.sessionId } : {}),
      });
    },
    ping: sendPing,
    sendSnapshot: sendSnapshotFrame,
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
