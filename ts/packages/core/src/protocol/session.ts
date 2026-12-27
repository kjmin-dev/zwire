import { RecentIds, TransactionHistory, isLocalChange, isLocalWrite, remember } from './history.ts';
import {
  applyCollectionPatchToBinding,
  decodeCollectionPatch,
  encodeRows,
  materializeCollectionDeltas,
  normalizeCollectionBinding,
  rowKeyOf,
  wireIdOf,
  type CollectionBinding,
  type CollectionDelta,
  type CollectionPatch,
  type SyncableCollection,
} from './collections.ts';
import {
  applyRemoteStatePatch,
  markTombstone,
  materializePendingPatches,
  mergeFields,
  trackLocalWrites,
  type PendingOp,
} from './patch_ops.ts';
import {
  ScopeImpl,
  defineProp,
  endBatch,
  registerScopeCleanup,
  resolveScope,
  scheduleFlushHook,
} from '../core/internal.ts';
import type { ReactiveScope, Unsubscribe, WritableSignal } from '../core/types.ts';
import {
  WIRE_PROTOCOL_VERSION,
  WireNackError,
  frameOf,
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
import {
  LOG_PREFIX,
  MAX_U64_BIGINT,
  isLogId,
  toSeqBigInt,
  toWireSeq,
  type ReplayLog,
} from './replay.ts';
import { dehydrate, hydrate, type HydratedState } from './ssr.ts';

export interface OptimisticLayerLike {
  readonly active: boolean;
  settle(serverUpdate?: () => void): void;
  revert(): void;
}

function seqOf(frame: { readonly seq?: WireSeq }): bigint | undefined {
  return frame.seq === undefined ? undefined : toSeqBigInt(frame.seq);
}

export interface WireFrameAdapter {
  send(frame: WireFrame): void | Promise<void>;
  subscribe(onFrame: (frame: WireFrame) => void): Unsubscribe;
  /** Optional reconnect hook used by `createWireSession` when `autoResume !== false`. */
  onReconnect?(callback: () => void): Unsubscribe;
  /**
   * Replaces the connection, if there is one. A session calls it when the peer does not answer its
   * heartbeat, as a dead connection can look open for minutes.
   */
  reconnect?(): void;
  /** Ends the connection. An authority calls it for a client that has gone silent. */
  close?(): void;
}

export type WireSessionState = 'idle' | 'handshaking' | 'ready' | 'resuming' | 'closed';

export interface BindOptimisticOptions {
  onAck?: (frame: AckFrame) => void;
  onNack?: (frame: NackFrame) => void;
}

export interface SendOptimisticOptions extends BindOptimisticOptions {
  /** Changes of rows to send with the patches, by the name of their bound collection. */
  collections?: Readonly<Record<string, readonly CollectionDelta<any, any>[]>>;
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
  /**
   * On a server, names the log that sequence numbers count in, sent as `log:<sessionId>`. It must
   * change whenever the `ReplayLog` does not continue the previous one, so that returning clients
   * get a snapshot instead of a replay. On a client, it is a label sent to servers that do not name
   * their log.
   */
  sessionId?: string;
  capabilities?: readonly WireCapability[];
  autoHandshake?: boolean;
  /** Automatically re-run `handshake()` when `adapter.onReconnect` fires (default: true). */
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
  /**
   * A plain write was refused. Its keys and rows have the values of the server again, except for
   * those that the server does not show to this client: they keep what was written.
   */
  onRejected?: (frame: NackFrame) => void;
  /**
   * The peer sent nothing for `heartbeatTimeoutMs` (twice the interval by default) after a `ping`.
   * The session replaces the connection then if the adapter has `reconnect()`.
   */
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
  /** Transactions sent but not answered yet. Plain writes count if the peer supports `"retry"`. */
  readonly unansweredCount: number;
  handshake(afterSeq?: WireSeq): void;
  resume(afterSeq?: WireSeq): void;
  /**
   * Sends every unanswered transaction again, under its id. After a reconnect the session does so
   * itself if the peer supports `"retry"`. Any other peer has to recognize repeated ids.
   */
  resend(): void;
  ping(): void;
  sendSnapshot(): void;
  deleteKey(key: string): void;
  /**
   * Settles or reverts `layer` with the answer to a transaction that was sent by other means. The
   * session does not know its contents, so an `ack` has to bring the committed values.
   */
  bindOptimistic(
    txId: string,
    layer: OptimisticLayerLike,
    options?: BindOptimisticOptions,
  ): Promise<AckFrame>;
  /**
   * Sends what `layer` shows as one transaction and settles or reverts the layer with its answer.
   * An `ack` commits `patches` and `options.collections`, unless something newer has arrived.
   */
  sendOptimistic(
    layer: OptimisticLayerLike,
    patches: readonly Omit<StatePatch, 'txId' | 'origin'>[],
    options?: SendOptimisticOptions,
  ): SendOptimisticResult;
  ack(txId: string, options?: AckOptions): void;
  nack(txId: string, code: WireErrorCode, options?: NackOptions): void;
  sendError(code: WireErrorCode, message: string, options?: SendErrorOptions): void;
  flush(): void;
  dispose(): void;
}

/** A value that reached a key, or one of its fields, after an in-flight transaction was sent. */
interface NewerMark {
  /** Its LSN, or the last one applied before it arrived. */
  readonly seq: bigint;
  readonly local: boolean;
  /** Committed by a transaction sent earlier, so it only counts if the LSNs say so. */
  readonly early: boolean;
  /** Current value of a field, or the change that made a row what it is. */
  readonly value?: unknown;
}

interface NewerValues {
  whole?: NewerMark;
  readonly fields: Map<string, NewerMark>;
}

/** Rows of one collection that a transaction changes, and what reached them since it was sent. */
interface SentRows {
  /** Undefined if it clears the collection, which concerns all of them. */
  keys: Set<string> | undefined;
  /** The collection was cleared or replaced. */
  whole?: NewerMark;
  readonly newer: Map<string, NewerMark>;
}

interface PendingOptimisticEntry {
  layer: OptimisticLayerLike;
  /** Confirmed as sent by a plain ack; emptied once the sequenced broadcast has been applied. */
  patches: readonly StatePatch[];
  /** Same for rows. */
  rows: readonly CollectionPatch[];
  readonly keys: ReadonlySet<string>;
  readonly newer: Map<string, NewerValues>;
  readonly sentRows: ReadonlyMap<string, SentRows>;
  /** Settled at this LSN, whose own frame may still arrive. */
  settledAt?: bigint;
  /** LSN of the broadcast that settled it. The answer, which may be lost, only completes it. */
  broadcastAt?: WireSeq;
  resolve: (frame: AckFrame) => void;
  reject: (err: unknown) => void;
  onAck?: (frame: AckFrame) => void;
  onNack?: (frame: NackFrame) => void;
}

const isLocal = (mark: NewerMark): boolean => mark.local;

/** A sent transaction that a lost connection may have swallowed. */
interface Unanswered {
  frame: PatchFrame;
  /** Made by plain writes, whose values are committed here already. */
  readonly plain: boolean;
  /** Handshake after which it was sent last. */
  epoch: number;
  /** Committed at this LSN, whose own frame is still missing. */
  at?: bigint;
  /** Transactions that were sent later but committed earlier, or before this one got lost. */
  overtakenBy?: PatchFrame[];
}

/** Rows of one collection that unanswered plain writes changed, and how often they were cleared. */
interface HeldRows {
  clears: number;
  readonly rows: Map<string, number>;
}

const DEFAULT_CAPABILITIES: readonly WireCapability[] = [
  'ack',
  'collections',
  'fields',
  'heartbeat',
  'resume',
  'retry',
  'tombstone',
];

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
  const sortedCapabilities = [...localCapabilities].toSorted();
  /** Only an authority remembers what it has decided. */
  const ownCapabilities = sortedCapabilities.filter((c) => c !== 'retry');
  const filter = opts?.filter;
  const isSynced = (key: string): boolean => filter === undefined || filter(key);
  const maxGapBuffer = Math.max(1, Math.floor(opts?.maxGapBuffer ?? 64));
  const peerId =
    opts?.peerId ?? globalThis.crypto?.randomUUID?.() ?? `peer_${Date.now()}_${Math.random()}`;

  let txSeq = 0;
  // An authority recognizes repeated ids, and `peerId` may outlive this session.
  const txPrefix = opts?.peerId ? `${peerId}:${Math.random().toString(36).slice(2, 10)}` : peerId;
  const mkTxId = opts?.createTxId ?? (() => `${txPrefix}:${++txSeq}`);

  let state: WireSessionState = 'idle';
  let negotiated: WireCapability[] = [];
  let lastAppliedSeq: bigint = opts?.initialSeq !== undefined ? toSeqBigInt(opts.initialSeq) : 0n;
  let lastRttMs: number | undefined;
  let resumeRequestedFor: bigint | undefined;
  /** Log that `lastAppliedSeq` counts in, once the peer has named it. Our own label until then. */
  let logId = opts?.sessionId;
  /** Applied LSN that only an ack or nack has accounted for. */
  let ackedSeq: bigint | undefined;
  let helloSeq = 0n;
  /** Head the peer last announced; undefined before the first `welcome`. */
  let headSeq: bigint | undefined;
  /** The peer's log is not the one we followed, so no sequenced frame applies before a snapshot. */
  let awaitingSnapshot = false;
  let disposed = false;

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
  /** Received transactions that came in an ack or nack. */
  const answered = new RecentIds();
  /** Transactions completed without their answer. */
  const completed = new RecentIds();
  /** Own transactions whose sequenced broadcast was not applied, being an echo. */
  const echoed = new RecentIds();
  const gapBuffer = new Map<bigint, PatchFrame>();
  const pendingOptimistic = new Map<string, PendingOptimisticEntry>();

  /** In the order they were sent. */
  const unanswered = new Map<string, Unanswered>();
  /** Patches of the plain writes among them, by key. */
  const heldKeys = new Map<string, StatePatch[]>();
  const heldRows = new Map<string, HeldRows>();
  let epoch = 0;
  /** What was sent before the last handshake waits for the stream to catch up. */
  let resendDue = false;

  let heartbeatTimer: ReturnType<typeof setInterval> | undefined;
  let pongTimer: ReturnType<typeof setTimeout> | undefined;
  let lastPingTs: number | undefined;
  let activeHeartbeatMs = opts?.heartbeatMs;

  // The highest LSN is ahead of every log, which always asks for a snapshot.
  const resumePoint = (): bigint => (awaitingSnapshot ? MAX_U64_BIGINT : lastAppliedSeq);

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

  /** Sends a v5 frame made of the defined entries of `body`. */
  const post = (body: Record<string, unknown> & { readonly type: WireFrame['type'] }): void => {
    sendFrame(frameOf({ v: WIRE_PROTOCOL_VERSION, ...body }));
  };

  /** Whether the peer confirms plain writes. Assumed while it may still introduce itself. */
  let confirms: boolean | undefined;
  const retries = (): boolean =>
    confirms ?? (state === 'handshaking' && localCapabilities.includes('retry'));

  const setConfirms = (value: boolean): void => {
    confirms = value;
    if (value) return;
    for (const [txId, { plain }] of unanswered) if (plain) release(txId);
  };

  /** Counts the plain writes of `patches` in (`by` 1) or out (-1). */
  const holdRows = (patches: readonly CollectionPatch[] | undefined, by: 1 | -1): void => {
    for (const patch of patches ?? []) {
      const name = patch.collection;
      let known = heldRows.get(name);
      if (!known) heldRows.set(name, (known = { clears: 0, rows: new Map() }));
      if (patch.op === 'clear') known.clears += by;
      else {
        const key = rowKeyOfPatch(patch);
        if (key === undefined) continue;
        const count = (known.rows.get(key) ?? 0) + by;
        if (count > 0) known.rows.set(key, count);
        else known.rows.delete(key);
      }
      if (!known.clears && !known.rows.size) heldRows.delete(name);
    }
  };

  const rowKeyOfPatch = (patch: CollectionPatch): string | undefined => {
    let { id } = patch;
    if (patch.op === 'upsert') {
      const binding = collectionBindings.get(patch.collection)!;
      const row = decodeCollectionPatch(binding, patch) as { readonly item: unknown };
      id = wireIdOf(binding, row.item);
    }
    return id === undefined ? undefined : rowKeyOf(id);
  };

  const hold = ({ patches = [], collections }: PatchFrame): void => {
    for (const patch of patches) {
      const known = heldKeys.get(patch.key);
      if (known) known.push(patch);
      else heldKeys.set(patch.key, [patch]);
    }
    holdRows(collections, 1);
  };

  const unhold = ({ patches = [], collections }: PatchFrame): void => {
    for (const patch of patches) {
      const known = heldKeys.get(patch.key)!;
      if (known.length > 1) known.splice(known.indexOf(patch), 1);
      else heldKeys.delete(patch.key);
    }
    holdRows(collections, -1);
  };

  /** Ends the wait of `txId` for an answer. Returns the transaction if it made plain writes. */
  const release = (txId: string, committed = true): Unanswered | undefined => {
    const sent = unanswered.get(txId);
    if (!sent) return undefined;
    let lost = false;
    if (committed) {
      for (const older of unanswered.values()) {
        if (older === sent) break;
        (older.overtakenBy ??= []).push(sent.frame);
        lost ||= older.epoch !== epoch;
      }
    }
    unanswered.delete(txId);
    if (sent.plain) unhold(sent.frame);
    if (lost) rebaseLost();
    return sent.plain ? sent : undefined;
  };

  /**
   * What is left to send of `frame` when the `newer` transactions got through and it did not:
   * applying it now must not undo them.
   */
  const rebaseFrame = (frame: PatchFrame, newer: readonly PatchFrame[]): PatchFrame => {
    const { txId } = frame;
    const patches = new Map(frame.patches?.map((p) => [p.key, p]));
    let rows = frame.collections ?? [];
    let same = true;
    for (const { patches: over = [], collections: overRows = [] } of newer) {
      for (const patch of over) {
        const { key, fields, deletes = [] } = patch;
        const old = patches.get(key);
        if (!old) continue;
        same = false;
        if (patch.op !== 'fields') patches.delete(key);
        else if (old.op !== 'fields') {
          patches.set(key, { key, value: mergeFields(old.value, patch), origin: 'local', txId });
        } else {
          const gone = new Set([...deletes, ...Object.keys(fields ?? {})]);
          const kept = Object.entries(old.fields ?? {}).filter(([f]) => !gone.has(f));
          const keptDeletes = (old.deletes ?? []).filter((f) => !gone.has(f));
          patches.set(key, {
            key,
            op: 'fields',
            fields: Object.fromEntries(kept),
            ...(keptDeletes.length ? { deletes: keptDeletes } : {}),
            origin: 'local',
            txId,
          });
          if (!kept.length && !keptDeletes.length) patches.delete(key);
        }
      }
      for (const patch of overRows) {
        const name = patch.collection;
        const key = patch.op === 'clear' ? undefined : rowKeyOfPatch(patch);
        const cleared = rows.some((r) => r.collection === name && r.op === 'clear');
        const kept = rows.filter(
          (r) =>
            r.collection !== name ||
            (patch.op !== 'clear' &&
              (r.op === 'clear' || key === undefined || rowKeyOfPatch(r) !== key)),
        );
        if (cleared && patch.op !== 'clear') kept.push({ ...patch, txId });
        else if (kept.length === rows.length) continue;
        same = false;
        rows = kept;
      }
    }
    if (same) return frame;
    const { patches: _, collections: __, ...rest } = frame;
    return {
      ...rest,
      ...(patches.size || !rows.length ? { patches: [...patches.values()] } : {}),
      ...(rows.length ? { collections: rows } : {}),
    };
  };

  /**
   * Rebases what will be sent again, so that it does not hide what the peer has by now either.
   * Returns whether that uncovered values, which only the peer knows.
   */
  const rebaseLost = (): boolean => {
    let changed = false;
    for (const [txId, sent] of unanswered) {
      if (sent.epoch === epoch || !sent.overtakenBy?.length) continue;
      const { frame } = sent;
      sent.frame = rebaseFrame(frame, sent.overtakenBy.splice(0));
      if (sent.frame === frame) continue;
      changed ||= sent.plain;
      const entry = pendingOptimistic.get(txId);
      if (entry) {
        entry.patches = sent.frame.patches ?? [];
        entry.rows = sent.frame.collections ?? [];
      }
    }
    if (changed) {
      // Later writes have to stay on top.
      heldKeys.clear();
      heldRows.clear();
      for (const { plain, frame } of unanswered.values()) if (plain) hold(frame);
    }
    return changed;
  };

  const sendAgain = (all: boolean): void => {
    resendDue = false;
    for (const [txId, entry] of pendingOptimistic) {
      // Its broadcast was the commit, and the answer that would have followed is lost.
      if (entry.broadcastAt !== undefined) complete(txId, entry);
    }
    rebaseLost();
    for (const sent of unanswered.values()) {
      if (sent.at !== undefined || (!all && sent.epoch === epoch)) continue;
      sent.epoch = epoch;
      sendFrame(sent.frame);
    }
  };

  /** Whatever the peer sends shows that the connection works, as does a new one. */
  const clearPongTimer = (): void => {
    if (pongTimer === undefined) return;
    clearTimeout(pongTimer);
    pongTimer = undefined;
  };

  const clearHeartbeatTimers = (): void => {
    if (heartbeatTimer !== undefined) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = undefined;
    }
    clearPongTimer();
  };

  const sendPing = (): void => {
    if (disposed) return;
    const ts = Date.now();
    lastPingTs = ts;
    post({
      type: 'ping',
      ts,
      seq: lastAppliedSeq > 0n ? toWireSeq(lastAppliedSeq) : undefined,
    });
    const timeoutMs = opts?.heartbeatTimeoutMs ?? (activeHeartbeatMs ? activeHeartbeatMs * 2 : 0);
    if (timeoutMs > 0 && pongTimer === undefined) {
      pongTimer = setTimeout(() => {
        pongTimer = undefined;
        if (disposed) return;
        try {
          opts?.onHeartbeatTimeout?.();
        } finally {
          // The callback may have disposed the session.
          if (!disposed) adapter.reconnect?.();
        }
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

  // Observer and callback errors surface once the frame is fully processed, so that they can
  // neither stall the stream nor pass for a failed apply.
  let held: [unknown] | undefined;
  const guard = (fn: () => void): void => {
    try {
      fn();
    } catch (err) {
      held ??= [err];
    }
  };

  /** Runs `fn` as one inbound batch. Throws only if `fn` itself failed. */
  const transact = (fn: () => void, quiet = false): void => {
    const prev = sc._origin;
    sc._batchDepth++;
    sc._origin = history;
    try {
      fn();
    } finally {
      if (!quiet) sc._origin = prev;
      guard(() => endBatch(sc));
      sc._origin = prev;
    }
  };

  const onDelete = opts?.onDelete && ((key: string) => guard(() => opts.onDelete!(key)));

  const write = (
    patches: readonly StatePatch[],
    collections: readonly CollectionPatch[],
    /** Whether they undo a plain write, so that the other unanswered ones go on top again. */
    undoes = false,
  ): void => {
    for (const patch of patches) {
      const key = patch.key;
      if (!isSynced(key)) continue;
      applyRemoteStatePatch(sc, patch, local.resolve(key), onDelete);
    }
    for (const cp of collections) {
      if (!isSynced(cp.collection)) continue;
      const binding = collectionBindings.get(cp.collection);
      const known = heldRows.get(cp.collection);
      // The peer orders unanswered plain writes after everything that it has sent so far.
      if (!binding) continue;
      if (!undoes && (known?.clears || known?.rows.has(rowKeyOfPatch(cp)!))) continue;
      applyCollectionPatchToBinding(binding, cp);
      if (cp.op === 'clear') writeHeldRows(cp.collection);
    }
    if (undoes)
      for (const name of new Set(collections.map((c) => c.collection))) writeHeldRows(name);
  };

  /** Puts the rows of unanswered plain writes back into a collection that was replaced. */
  const writeHeldRows = (name: string): void => {
    if (!heldRows.has(name)) return;
    for (const { plain, frame } of unanswered.values()) {
      for (const cp of (plain && frame.collections) || []) {
        if (cp.collection === name)
          applyCollectionPatchToBinding(collectionBindings.get(name)!, cp);
      }
    }
  };

  /** Drops replays and, unless the frame answers one of our transactions, our own echoes. */
  const accept = <P extends { readonly txId: string }>(
    items: readonly P[] | undefined,
    answer: boolean,
    seen: ReadonlySet<string> = history.received,
  ): readonly P[] =>
    items?.filter(({ txId }) => !seen.has(txId) && (answer || !history.sent.has(txId))) ?? [];

  const rememberAll = (items: readonly { readonly txId: string }[], answer = false): void => {
    for (const { txId } of items) {
      remember(history.received, txId, history.limit);
      if (answer) remember(answered, txId, history.limit);
    }
  };

  /** Records written values as newer than the other in-flight transactions, if `by` one of them. */
  const supersede = (
    patches: readonly StatePatch[],
    seq = lastAppliedSeq,
    local = false,
    by?: PendingOptimisticEntry,
  ): void => {
    let sentLater = false;
    for (const entry of pendingOptimistic.values()) {
      if (entry === by) {
        sentLater = true;
        continue;
      }
      for (const { key, op, value, fields, deletes } of patches) {
        if (!entry.keys.has(key)) continue;
        let marks = entry.newer.get(key);
        if (!marks) entry.newer.set(key, (marks = { fields: new Map() }));
        const known = marks.fields;
        const mark = (old?: NewerMark, current?: unknown): NewerMark => ({
          seq,
          local,
          early: sentLater && old?.early !== false,
          value: current,
        });
        if (op === 'fields') {
          for (const f of deletes ?? []) known.set(f, mark(known.get(f)));
          for (const f in fields) known.set(f, mark(known.get(f), fields[f]));
          continue;
        }
        for (const [f, old] of known) {
          if (by?.newer.get(key)?.fields.get(f)?.local) continue;
          if (sentLater)
            known.set(f, mark(old, (value as Record<string, unknown> | undefined)?.[f]));
          else known.delete(f);
        }
        marks.whole = mark(marks.whole);
      }
    }
  };

  /** Same as `supersede()` for rows. */
  const supersedeRows = (
    rows: readonly CollectionPatch[] = [],
    seq = lastAppliedSeq,
    local = false,
    by?: PendingOptimisticEntry,
  ): void => {
    if (!rows.length) return;
    const written = new Set<unknown>(rows);
    /** Whether `rows` only puts back what has outlived a `clear` of `by`. It stays that new. */
    const isBack = (name: string, key: string): boolean =>
      written.has(by?.sentRows.get(name)?.newer.get(key)?.value ?? null);
    let sentLater = false;
    for (const entry of pendingOptimistic.values()) {
      if (entry === by) {
        sentLater = true;
        continue;
      }
      if (!entry.sentRows.size) continue;
      const mark = (old?: NewerMark, value?: CollectionPatch): NewerMark => ({
        seq,
        local,
        early: sentLater && old?.early !== false,
        value,
      });
      for (const patch of rows) {
        const sent = entry.sentRows.get(patch.collection);
        if (!sent) continue;
        const { keys, newer } = sent;
        if (patch.op !== 'clear') {
          const key = rowKeyOfPatch(patch);
          if (key === undefined || keys?.has(key) === false) continue;
          if (!isBack(patch.collection, key)) newer.set(key, mark(newer.get(key), patch));
          continue;
        }
        for (const [key, old] of newer) {
          if (isBack(patch.collection, key)) continue;
          if (sentLater) newer.set(key, mark(old));
          else newer.delete(key);
        }
        sent.whole = mark(sent.whole);
      }
    }
  };

  /** Leaves out of `rows` what the marks of `entry` are newer than. */
  const rowsUnderNewer = (
    entry: PendingOptimisticEntry | undefined,
    rows: readonly CollectionPatch[],
    isNewer: (mark: NewerMark) => boolean,
  ): readonly CollectionPatch[] => {
    if (!entry?.sentRows.size) return rows;
    const out: CollectionPatch[] = [];
    for (const patch of rows) {
      const sent = entry.sentRows.get(patch.collection);
      if (sent?.whole && isNewer(sent.whole)) continue;
      if (patch.op !== 'clear') {
        const mark = sent?.newer.get(rowKeyOfPatch(patch)!);
        if (!mark || !isNewer(mark)) out.push(patch);
        continue;
      }
      out.push(patch);
      // Rows that were written since outlive it.
      for (const mark of sent?.newer.values() ?? []) {
        const row = mark.value as CollectionPatch | undefined;
        if (row?.op === 'upsert' && isNewer(mark)) out.push(row);
      }
    }
    return out;
  };

  /**
   * Leaves out of inbound `patches` what unsent and unanswered plain writes, or marks of `entry`,
   * are newer than.
   */
  const underNewer = (
    entry: PendingOptimisticEntry | undefined,
    patches: readonly StatePatch[],
    isNewer: (mark: NewerMark) => boolean,
    keys: ReadonlyMap<string, readonly StatePatch[]> = heldKeys,
  ): readonly StatePatch[] => {
    if (!entry && !pending.size && !heldKeys.size) return patches;
    const out: StatePatch[] = [];
    for (const patch of patches) {
      const { key, op, value, origin, txId } = patch;
      const marks = entry?.newer.get(key);
      const unsent = pending.get(key);
      const sent = keys.get(key) ?? [];
      if (
        (unsent && unsent.kind !== 'fields') ||
        (marks?.whole && isNewer(marks.whole)) ||
        sent.some((p) => p.op !== 'fields')
      ) {
        continue;
      }
      const over = new Map<string, unknown>();
      for (const [f, mark] of marks?.fields ?? []) if (isNewer(mark)) over.set(f, mark.value);
      for (const p of sent) {
        for (const f in p.fields) over.set(f, p.fields[f]);
        for (const f of p.deletes ?? []) over.set(f, undefined);
      }
      for (const [f, v] of unsent?.fields ?? []) over.set(f, v);
      for (const f of unsent?.deletes ?? []) over.set(f, undefined);
      if (!over.size) {
        out.push(patch);
        continue;
      }
      const fields: Record<string, unknown> = {};
      if (op === 'fields') {
        for (const f in patch.fields) if (!over.has(f)) defineProp(fields, f, patch.fields[f]);
        const deletes = patch.deletes?.filter((f) => !over.has(f));
        out.push({ key, op, fields, deletes, origin, txId });
        continue;
      }
      const deletes: string[] = [];
      for (const [f, v] of over) {
        if (v === undefined) deletes.push(f);
        else defineProp(fields, f, v);
      }
      out.push({ key, value: mergeFields(value, { fields, deletes }), origin, txId });
    }
    return out;
  };

  /** `patch` with the unanswered plain writes of its key on top. */
  const underHeld = (patch: StatePatch): StatePatch => {
    for (const p of heldKeys.get(patch.key) ?? []) {
      const { key, txId } = patch;
      patch =
        p.op === 'fields'
          ? { key, value: mergeFields(patch.value, p), origin: 'remote', txId }
          : { ...p, txId };
    }
    return patch;
  };

  /** Snapshot state below the unsent and unanswered plain writes. */
  const underLocal = (snapshot: HydratedState): HydratedState => {
    if (!pending.size && !heldKeys.size) return snapshot;
    const out = { ...snapshot };
    for (const key of [...pending.keys(), ...heldKeys.keys()]) {
      if (!Object.hasOwn(out, key)) continue;
      const [kept] = underNewer(
        undefined,
        [{ key, value: out[key], origin: 'remote', txId: '' }],
        isLocal,
      );
      if (kept) out[key] = kept.value;
      else delete out[key];
    }
    return out;
  };

  const advance = (seq: bigint | undefined): void => {
    if (seq === undefined) return;
    if (seq > lastAppliedSeq) lastAppliedSeq = seq;
    dropSettled(lastAppliedSeq);
  };

  const dropSettled = (until: bigint): void => {
    for (const [txId, { settledAt }] of pendingOptimistic) {
      if (settledAt !== undefined && settledAt <= until) pendingOptimistic.delete(txId);
    }
  };

  /** Bounds the transactions that wait for an answer although their broadcast settled them. */
  const completeUnanswered = (): void => {
    const waiting = [...pendingOptimistic].filter(([, e]) => e.broadcastAt !== undefined);
    if (waiting.length > history.limit) complete(...waiting[0]!);
  };

  const complete = (
    txId: string,
    { broadcastAt: seq, onAck, resolve }: PendingOptimisticEntry,
  ): void => {
    pendingOptimistic.delete(txId);
    remember(completed, txId, history.limit);
    const ack: AckFrame = { v: WIRE_PROTOCOL_VERSION, type: 'ack', txId, seq };
    guard(() => onAck?.(ack));
    resolve(ack);
  };

  const applyPatchFrame = (frame: PatchFrame): void => {
    const seq = seqOf(frame);
    // A sequenced broadcast of an in-flight transaction is its commit, not an echo.
    const entry = seq === undefined ? undefined : pendingOptimistic.get(frame.txId);
    const plain = seq !== undefined && !!release(frame.txId);
    // The LSN already identifies a sequenced frame, and a restarted peer may repeat its ids. Only
    // what an ack or nack delivered ahead of the broadcast is a replay.
    const seen = seq === undefined ? undefined : answered;
    const own = !!entry || plain;
    if (seq !== undefined && !own && history.sent.has(frame.txId)) {
      remember(echoed, frame.txId, history.limit);
    }
    const patches = accept(frame.patches, own, seen);
    const received = accept(frame.collections, own, seen);
    try {
      transact(() => {
        const written = underNewer(entry, patches, isLocal);
        const cols = rowsUnderNewer(entry, received, isLocal);
        const apply = (): void => write(written, cols);
        if (entry?.layer.active) entry.layer.settle(apply);
        else apply();
        if (entry) {
          entry.patches = [];
          entry.rows = [];
          entry.broadcastAt = frame.seq;
        }
        rememberAll(patches);
        rememberAll(received);
        supersede(written, seq, false, entry);
        supersedeRows(cols, seq, false, entry);
        advance(seq);
      });
    } catch (err) {
      // Its frame comes again and is not an echo then.
      if (plain) history.sent.delete(frame.txId);
      throw err;
    }
    if (entry) completeUnanswered();
  };

  const sendResume = (target: bigint): void => {
    state = 'resuming';
    resumeRequestedFor = target;
    post({
      type: 'resume',
      afterSeq: toWireSeq(target),
      sessionId: logId,
    });
  };

  const onSeqGap = (seq: bigint): void => {
    state = 'resuming';
    guard(() => opts?.onGap?.(toWireSeq(lastAppliedSeq + 1n), toWireSeq(seq)));
    if (resumeRequestedFor !== resumePoint()) sendResume(resumePoint());
  };

  const drainGapBuffer = (): void => {
    if (awaitingSnapshot) return;
    for (;;) {
      const nextSeq = lastAppliedSeq + 1n;
      const buffered = gapBuffer.get(nextSeq);
      if (!buffered) break;
      applyPatchFrame(buffered);
      gapBuffer.delete(nextSeq);
    }
    if (gapBuffer.size === 0 && state === 'resuming') {
      state = 'ready';
      resumeRequestedFor = undefined;
    }
  };

  /** Drops everything keyed by the numbering of a log that is no longer followed. */
  const forgetLog = (): void => {
    ackedSeq = undefined;
    history.received.clear();
    answered.clear();
    gapBuffer.clear();
    dropSettled(MAX_U64_BIGINT);
  };

  /** Continues from `seq`, which may be behind what was applied from a previous log. */
  const continueFrom = (seq: bigint): void => {
    if (seq < lastAppliedSeq) forgetLog();
    lastAppliedSeq = seq;
    advance(seq);
    for (const buffered of gapBuffer.keys()) {
      if (buffered <= seq) gapBuffer.delete(buffered);
    }
    awaitingSnapshot = false;
    resumeRequestedFor = undefined;
    state = 'ready';
  };

  /** Rows of a transaction that its answer does not bring itself. */
  const unnamedRows = (
    rows: readonly CollectionPatch[],
    named: readonly CollectionPatch[] = [],
  ): readonly CollectionPatch[] => {
    if (!rows.length || !named.length) return rows;
    return rows.filter((row) => {
      const id = row.op === 'clear' ? undefined : rowKeyOfPatch(row);
      return !named.some(
        (p) =>
          p.collection === row.collection &&
          (p.op === 'clear' || (id !== undefined && rowKeyOfPatch(p) === id)),
      );
    });
  };

  const settleFrame = (frame: AckFrame | NackFrame): void => {
    const entry = pendingOptimistic.get(frame.txId);
    const seq = seqOf(frame);
    const ahead = seq !== undefined && (awaitingSnapshot || seq > lastAppliedSeq + 1n);
    const sent = unanswered.get(frame.txId);
    if (ahead && sent?.plain && frame.type === 'ack') {
      // Its own frame brings the outcome, on top of the older ones that are still missing.
      sent.at = seq;
      if (state !== 'handshaking') onSeqGap(seq);
      return;
    }
    const plain = release(frame.txId, frame.type === 'ack');
    // The stream has already brought what was committed, and maybe newer values since. It did not
    // for an echo, for a rejected transaction, or while the frame at `seq` is still missing.
    const late =
      !entry &&
      !plain &&
      (seq === undefined
        ? completed.has(frame.txId)
        : seq <= lastAppliedSeq &&
          (completed.has(frame.txId) ||
            (frame.type === 'ack' && seq !== ackedSeq && !echoed.has(frame.txId))));
    let answer = late ? [] : accept(frame.patches, true);
    let cols = late ? [] : accept(frame.collections, true);
    if (plain?.overtakenBy && frame.type === 'ack') {
      // A later write was committed first, and this one has replaced it.
      const { patches = [], collections = [] } = plain.frame;
      const named = new Set(answer.map((p) => p.key));
      answer = [...patches.filter((p) => !named.has(p.key)), ...answer];
      cols = [...collections, ...cols];
    }
    try {
      transact(() => {
        const undoes = !!plain && frame.type === 'nack';
        let patches = undoes
          ? underNewer(undefined, answer.map(underHeld), isLocal, new Map())
          : underNewer(entry, answer, isLocal);
        let rows = rowsUnderNewer(entry, cols, isLocal);
        if (entry && frame.type === 'ack') {
          const confirmed = entry.patches.filter(
            ({ key }) => !frame.patches?.some((p) => p.key === key && p.op !== 'fields'),
          );
          const outlives = (mark: NewerMark): boolean =>
            mark.local || (seq === undefined ? !mark.early : mark.seq >= seq);
          patches = underNewer(entry, confirmed, outlives).concat(patches);
          rows = rowsUnderNewer(entry, unnamedRows(entry.rows, frame.collections), outlives).concat(
            rows,
          );
        }
        const apply = (): void => write(patches, rows, undoes);
        if (entry?.layer.active && frame.type === 'ack') {
          entry.layer.settle(apply);
        } else {
          if (entry?.layer.active) entry.layer.revert();
          apply();
        }
        supersede(patches, seq, false, entry);
        supersedeRows(rows, seq, false, entry);
        // Transactions committed after this one replace its values now, and older ones do not.
        if (plain && frame.type === 'ack') {
          supersede(plain.frame.patches ?? [], seq);
          supersedeRows(plain.frame.collections, seq);
        }
        if (ahead || seq === lastAppliedSeq + 1n) {
          // The frame at `seq`, if there is one, still brings whatever else was committed there.
          if (entry) entry.settledAt = seq;
          if (!ahead) {
            lastAppliedSeq = ackedSeq = seq;
            dropSettled(seq - 1n);
          }
        } else {
          rememberAll(answer, true);
          rememberAll(cols, true);
          pendingOptimistic.delete(frame.txId);
        }
      });
    } catch (err) {
      // The transaction ends here, so its broadcast is no longer an echo.
      pendingOptimistic.delete(frame.txId);
      history.sent.delete(frame.txId);
      entry?.reject(err);
      throw err;
    }
    if (entry) {
      const { onAck, onNack } = entry;
      entry.onAck = entry.onNack = undefined;
      if (frame.type === 'ack') {
        guard(() => onAck?.(frame));
        entry.resolve(frame);
      } else {
        guard(() => onNack?.(frame));
        entry.reject(new WireNackError(frame));
      }
    } else if (plain && frame.type === 'nack') {
      guard(() => {
        if (opts?.onRejected) opts.onRejected(frame);
        else sc._inst?.onError?.(new WireNackError(frame), 'flushHook');
      });
    }
    // The answer to an open handshake closes the gap, too.
    if (!ahead) drainGapBuffer();
    else if (state !== 'handshaking') onSeqGap(seq);
  };

  const flushPending = (): void => {
    if (disposed || (pending.size === 0 && pendingCollections.size === 0)) return;
    const txId = mkTxId();
    const patches = materializePendingPatches(pending, txId);
    pending.clear();

    const colPatches = materializeCollectionDeltas(pendingCollections, collectionBindings, txId);
    if (patches.length === 0 && colPatches.length === 0) return;
    remember(history.sent, txId, history.limit);
    supersede(patches, undefined, true);
    supersedeRows(colPatches, undefined, true);

    const frame: PatchFrame = opts?.replayLog
      ? opts.replayLog.append(txId, patches, colPatches)
      : {
          v: WIRE_PROTOCOL_VERSION,
          type: 'patch',
          txId,
          ...(patches.length > 0 ? { patches } : {}),
          ...(colPatches.length > 0 ? { collections: colPatches } : {}),
        };
    advance(seqOf(frame));
    if (frame.seq === undefined && retries()) {
      unanswered.set(txId, { frame, plain: true, epoch });
      hold(frame);
    }
    sendFrame(frame);
  };

  const local = trackLocalWrites(
    sc,
    opts?.atoms,
    pending,
    isSynced,
    useFieldDeltas,
    () => !disposed && isLocalWrite(sc, history),
    () => scheduleFlushHook(sc, flushPending),
  );
  const unsubInst = local.stop;

  const colUnsubs: Unsubscribe[] = [];
  for (const [name, binding] of collectionBindings) {
    if (binding.collection.subscribeChanges) {
      colUnsubs.push(
        binding.collection.subscribeChanges((changes) => {
          if (disposed || !isLocalChange(sc, history)) return;
          if (!isSynced(name)) return;
          let list = pendingCollections.get(name);
          if (!list) pendingCollections.set(name, (list = []));
          for (let i = 0; i < changes.length; i++) list.push(changes[i]!);
          scheduleFlushHook(sc, flushPending);
        }),
      );
    }
  }

  const ownHeadSeq = (): WireSeq =>
    opts?.replayLog ? opts.replayLog.headSeq : toWireSeq(lastAppliedSeq);

  const sendSnapshotFrame = (): void => {
    const values = dehydrate(sc);
    for (const k of Object.keys(values)) if (!isSynced(k)) delete values[k];
    let collections: Record<string, unknown[]> | undefined;
    for (const [name, binding] of collectionBindings) {
      const rows = isSynced(name) ? encodeRows(binding) : undefined;
      if (rows) (collections ??= {})[name] = rows;
    }
    post({ type: 'snapshot', seq: ownHeadSeq(), state: values, collections });
  };

  const sendWelcome = (
    resumed: boolean | undefined,
    capabilities: readonly WireCapability[] = negotiated,
  ): WireSeq => {
    const seq = ownHeadSeq();
    post({
      type: 'welcome',
      peerId,
      capabilities,
      seq,
      sessionId: ownLog,
      heartbeatMs: opts?.heartbeatMs,
      resumed,
    });
    return seq;
  };

  const ownLog = opts?.sessionId && LOG_PREFIX + opts.sessionId;
  /** Whether `sessionId` names a log other than ours; peers that name none are trusted. */
  const isForeignLog = (sessionId?: string): boolean =>
    !!ownLog && isLogId(sessionId) && sessionId !== ownLog;

  const handleFrame = (frame: WireFrame): void => {
    if (disposed || sc.disposed) return;
    clearPongTimer();
    // An authority introduces itself before it sends anything but answers.
    if (confirms === undefined && !/^(welcome|n?ack)$/.test(frame.type)) setConfirms(false);

    switch (frame.type) {
      case 'hello': {
        negotiated = negotiateCapabilities(localCapabilities, frame.capabilities).filter(
          (c) => c !== 'retry',
        );
        const foreign = isForeignLog(frame.sessionId);
        let resumed: boolean | undefined;
        let replay: readonly PatchFrame[] = [];
        if (frame.afterSeq !== undefined && (foreign || opts?.replayLog)) {
          const res = foreign ? undefined : opts?.replayLog?.since(frame.afterSeq);
          resumed = res?.kind === 'patches';
          if (res?.kind === 'patches') replay = res.frames;
        }
        state = 'ready';
        const seq = sendWelcome(resumed);
        for (const pf of replay) sendFrame(pf);
        if (resumed === false) sendSnapshotFrame();
        guard(() => opts?.onReady?.(negotiated, seq));
        break;
      }

      case 'welcome': {
        negotiated = negotiateCapabilities(localCapabilities, frame.capabilities);
        headSeq = toSeqBigInt(frame.seq);
        setConfirms((resendDue = negotiated.includes('retry')));
        const { sessionId, resumed } = frame;
        const named = isLogId(sessionId);
        const moved = named && isLogId(logId) && sessionId !== logId;
        if (named) logId = sessionId;
        state = 'ready';
        if (moved || (resumed !== undefined && headSeq < helloSeq)) {
          forgetLog();
          lastAppliedSeq = 0n;
          awaitingSnapshot = false;
          // This peer ignores log identity, so the whole log is the most it can be asked for.
          if (resumed !== false && helloSeq > 0n && (headSeq > 0n || resumed === undefined)) {
            sendResume(0n);
          }
        }
        if (resumed === false) {
          // Should the snapshot get lost, there is still nothing to resume from.
          awaitingSnapshot = true;
          state = 'resuming';
        }
        if (resumed === undefined && state === 'ready' && lastAppliedSeq === 0n) {
          lastAppliedSeq = headSeq;
        }
        if (negotiated.includes('heartbeat')) {
          const interval =
            frame.heartbeatMs !== undefined ? Number(frame.heartbeatMs) : opts?.heartbeatMs;
          startHeartbeat(interval);
        }
        guard(() => opts?.onReady?.(negotiated, frame.seq));
        break;
      }

      case 'patch': {
        const seq = seqOf(frame);
        if (seq === undefined) {
          applyPatchFrame(frame);
        } else if (awaitingSnapshot || seq > lastAppliedSeq + 1n) {
          if (gapBuffer.size < maxGapBuffer) gapBuffer.set(seq, frame);
          onSeqGap(seq);
        } else if (seq > lastAppliedSeq || (seq === lastAppliedSeq && seq === ackedSeq)) {
          ackedSeq = undefined;
          applyPatchFrame(frame);
          drainGapBuffer();
        }
        break;
      }

      case 'snapshot': {
        const seq = toSeqBigInt(frame.seq);
        for (const [txId, { at }] of unanswered) if (at !== undefined && at <= seq) release(txId);
        rebaseLost();
        transact(() => {
          hydrate(sc, underLocal(frame.state));
          for (const [name, rows] of Object.entries(frame.collections ?? {})) {
            if (!isSynced(name)) continue;
            const binding = collectionBindings.get(name);
            if (!binding) continue;
            const { collection } = binding;
            const items = binding.decodeItem ? rows.map((row) => binding.decodeItem!(row)) : rows;
            collection.clear();
            if (collection.upsertMany) collection.upsertMany(items);
            else for (const item of items) collection.upsert(item);
            writeHeldRows(name);
          }
          continueFrom(seq);
          supersede(
            Object.keys(frame.state).map((key) => ({ key, origin: 'remote', txId: '' })),
            seq,
          );
          supersedeRows(
            Object.keys(frame.collections ?? {}).map((collection) => ({
              collection,
              op: 'clear',
              origin: 'remote',
              txId: '',
            })),
            seq,
          );
        }, true);
        drainGapBuffer();
        break;
      }

      case 'resume': {
        const foreign = isForeignLog(frame.sessionId);
        const res = foreign ? undefined : opts?.replayLog?.since(frame.afterSeq);
        if (res?.kind === 'patches') {
          for (const pf of res.frames) sendFrame(pf);
        } else {
          // A snapshot cannot name its log, so introduce the new one first.
          if (foreign) sendWelcome(false, negotiated.length ? negotiated : ownCapabilities);
          sendSnapshotFrame();
        }
        break;
      }

      case 'ack':
      case 'nack':
        settleFrame(frame);
        break;

      case 'ping': {
        post({
          type: 'pong',
          ts: frame.ts,
          seq: lastAppliedSeq > 0n ? toWireSeq(lastAppliedSeq) : undefined,
        });
        break;
      }

      case 'pong': {
        if (frame.ts !== undefined) {
          const sentTs = Number(frame.ts);
          lastRttMs = Math.max(0, Date.now() - sentTs);
        } else if (lastPingTs !== undefined) {
          lastRttMs = Math.max(0, Date.now() - lastPingTs);
        }
        break;
      }

      case 'error': {
        const head = seqOf(frame) ?? (awaitingSnapshot ? headSeq : undefined);
        if (frame.code === 'RESUME_EXPIRED' && head !== undefined) {
          // No snapshot will come. Follow the live stream; refetching is up to the application.
          continueFrom(head);
          guard(drainGapBuffer);
        }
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
    unsubRemote = adapter.subscribe((frame) => {
      const outer = held;
      held = undefined;
      let error: [unknown] | undefined;
      try {
        handleFrame(frame);
        if (resendDue && state === 'ready' && lastAppliedSeq >= headSeq!) sendAgain(false);
      } finally {
        error = held;
        held = outer;
      }
      if (error) throw error[0];
    });
  } catch (err) {
    unsubInst();
    throw err;
  }

  const doHandshake = (afterSeq?: WireSeq): void => {
    if (disposed) return;
    state = 'handshaking';
    epoch++;
    clearPongTimer();
    if (rebaseLost()) {
      awaitingSnapshot = true;
      afterSeq = undefined;
    }
    helloSeq = afterSeq !== undefined ? toSeqBigInt(afterSeq) : resumePoint();
    // A request made on the previous connection may never be answered.
    resumeRequestedFor = undefined;
    post({
      type: 'hello',
      peerId,
      capabilities: sortedCapabilities,
      // Only a client that never followed a log has nothing to resume from.
      afterSeq:
        afterSeq !== undefined || helloSeq > 0n || headSeq !== undefined
          ? toWireSeq(helloSeq)
          : undefined,
      sessionId: logId,
    });
  };

  const track = (
    txId: string,
    layer: OptimisticLayerLike,
    patches: readonly StatePatch[],
    rows: readonly CollectionPatch[],
    bindOpts?: BindOptimisticOptions,
  ): Promise<AckFrame> => {
    const sentRows = new Map<string, SentRows>();
    for (const row of rows) {
      const { collection: name, op } = row;
      let sent = sentRows.get(name);
      if (!sent) sentRows.set(name, (sent = { keys: new Set(), newer: new Map() }));
      const key = op === 'clear' ? undefined : rowKeyOfPatch(row);
      if (op === 'clear') sent.keys = undefined;
      else if (key !== undefined) sent.keys?.add(key);
    }
    return new Promise((resolve, reject) => {
      pendingOptimistic.set(txId, {
        layer,
        patches,
        rows,
        keys: new Set(patches.map((p) => p.key)),
        newer: new Map(),
        sentRows,
        resolve,
        reject,
        onAck: bindOpts?.onAck,
        onNack: bindOpts?.onNack,
      });
    });
  };

  let unsubReconnect: Unsubscribe | undefined;
  if (role === 'client' && opts?.autoResume !== false && adapter.onReconnect) {
    unsubReconnect = adapter.onReconnect(() => {
      if (!disposed && !sc.disposed) {
        doHandshake();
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
    unanswered.clear();
    heldKeys.clear();
    heldRows.clear();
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
    get unansweredCount(): number {
      return unanswered.size;
    },
    handshake: doHandshake,
    resume(afterSeq?: WireSeq): void {
      if (disposed) return;
      sendResume(afterSeq !== undefined ? toSeqBigInt(afterSeq) : resumePoint());
    },
    resend(): void {
      if (!disposed) sendAgain(true);
    },
    ping: sendPing,
    sendSnapshot: sendSnapshotFrame,
    deleteKey(key: string): void {
      if (disposed) return;
      if (!isSynced(key)) return;
      markTombstone(sc, key);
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
      return track(txId, layer, [], [], bindOpts);
    },
    sendOptimistic(
      layer: OptimisticLayerLike,
      rawPatches: readonly Omit<StatePatch, 'txId' | 'origin'>[],
      sendOpts?: SendOptimisticOptions,
    ): SendOptimisticResult {
      const deltas = new Map<string, CollectionDelta[]>();
      for (const [name, changes] of Object.entries(sendOpts?.collections ?? {})) {
        if (!collectionBindings.has(name)) {
          throw new TypeError(`Collection '${name}' is not bound to this session`);
        }
        deltas.set(name, [...changes]);
      }
      const txId = mkTxId();
      if (disposed) return { txId, ack: Promise.reject(new Error('WireSession is disposed')) };
      remember(history.sent, txId, history.limit);
      const patches = rawPatches.map((p): StatePatch => ({ ...p, origin: 'local', txId }));
      const rows = materializeCollectionDeltas(deltas, collectionBindings, txId);
      const ack = track(txId, layer, patches, rows, sendOpts);
      const frame: PatchFrame = {
        v: WIRE_PROTOCOL_VERSION,
        type: 'patch',
        txId,
        ...(patches.length || !rows.length ? { patches } : {}),
        ...(rows.length ? { collections: rows } : {}),
        requiresAck: true,
      };
      unanswered.set(txId, { frame, plain: false, epoch });
      sendFrame(frame);
      return { txId, ack };
    },
    ack(txId: string, ackOpts?: AckOptions): void {
      if (disposed) return;
      post({
        type: 'ack',
        txId,
        seq: ackOpts?.seq,
        patches: ackOpts?.patches,
        collections: ackOpts?.collections,
      });
    },
    nack(txId: string, code: WireErrorCode, nackOpts?: NackOptions): void {
      if (disposed) return;
      post({
        type: 'nack',
        txId,
        code,
        reason: nackOpts?.reason,
        seq: nackOpts?.seq,
        retryable: nackOpts?.retryable,
        patches: nackOpts?.patches,
        collections: nackOpts?.collections,
      });
    },
    sendError(code: WireErrorCode, message: string, errOpts?: SendErrorOptions): void {
      if (disposed) return;
      post({
        type: 'error',
        code,
        message,
        recoverable: errOpts?.recoverable ?? true,
        txId: errOpts?.txId,
        seq: errOpts?.seq,
        details: errOpts?.details,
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
