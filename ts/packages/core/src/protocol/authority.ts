import {
  endBatch,
  readSignalCommitted,
  registerScopeCleanup,
  resolveScope,
  scheduleFlushHook,
} from '../core/internal.ts';
import type { ReactiveScope, Unsubscribe, WritableSignal } from '../core/types.ts';
import {
  applyCollectionDelta,
  decodeCollectionPatch,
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
  WIRE_PROTOCOL_VERSION,
  encodeFrame,
  frameOf,
  negotiateCapabilities,
  shareFrame,
  type NackFrame,
  type PatchFrame,
  type SnapshotFrame,
  type WireCapability,
  type WireErrorCode,
  type WireFrame,
  type WireSeq,
} from './frame.ts';
import type { StatePatch } from './index.ts';
import {
  applyRemoteStatePatch,
  enqueueSetOrDelete,
  materializePendingPatches,
  trackLocalWrites,
  type PendingOp,
} from './patch_ops.ts';
import { LOG_PREFIX, ReplayLog, isLogId } from './replay.ts';
import type { WireFrameAdapter } from './session.ts';
import { dehydrate, deleteKeyed, type HydratedState } from './ssr.ts';

export type { WireFrameAdapter } from './session.ts';

/** Collections that an authority can keep replicas of. */
export interface AuthorityCollection<T = any, K = any> extends SyncableCollection<T, K> {
  get?(id: K): T | undefined;
  subscribeChanges(listener: (changes: readonly CollectionDelta<T, K>[]) => void): Unsubscribe;
}

/** A transaction that a client sent and that is not decided yet. */
export interface WireTransaction {
  readonly txId: string;
  /** Connection that gets the answer: the latest one that sent the transaction. */
  readonly peer: WirePeerHandle;
  readonly patches: readonly StatePatch[];
  readonly collections: readonly CollectionPatch[];
  /**
   * Commits what the client sent or, if given, whatever `write` writes instead. Only the first
   * decision counts; returns whether this was it.
   */
  accept(write?: () => void): boolean;
  /** Commits nothing. The client gets back the values that the transaction would have changed. */
  reject(code: WireErrorCode, options?: RejectOptions): boolean;
}

export interface RejectOptions {
  readonly reason?: string;
  readonly retryable?: boolean;
}

export interface WireAuthorityOptions {
  /**
   * Names the log on the wire. Defaults to a random one, which is right unless the state and
   * `initialSeq` of an earlier authority are restored without losing a frame it has sent.
   */
  logId?: string;
  initialSeq?: WireSeq;
  /** Frames kept for clients that reconnect; older ones get a snapshot. Defaults to 1024. */
  replaySize?: number;
  /** Decided transactions kept to recognize repeated ones. Defaults to 8192. */
  historySize?: number;
  peerId?: string;
  capabilities?: readonly WireCapability[];
  /** Signals without a scope key, by wire key. */
  atoms?: Record<string, WritableSignal<any>>;
  collections?: Record<string, AuthorityCollection | CollectionBinding>;
  /** Keys and collections to share. Everything by default. */
  filter?: (key: string) => boolean;
  /** Send changes of an object as `op: "fields"`. Defaults to true. */
  fieldDeltas?: boolean;
  createTxId?: () => string;
  heartbeatMs?: number;
  /**
   * Decides on the transactions of clients, now or later. Without it, all of them are accepted. One
   * that throws, or whose promise rejects, rejects a transaction that it has not decided yet.
   */
  onTransaction?: (tx: WireTransaction) => void | Promise<void>;
  /** A transport failed to send `frame`, or `onTransaction` failed (without a `frame`). */
  onError?: (error: unknown, frame?: WireFrame) => void;
}

export interface WirePeerOptions {
  /**
   * Keys and collections that this peer may read and write. Peers that share one function also share
   * the frames encoded for them.
   */
  filter?: (key: string) => boolean;
}

export interface WirePeerHandle {
  /** Name the client gave itself; undefined before its `hello`. */
  readonly peerId: string | undefined;
  readonly negotiatedCapabilities: readonly WireCapability[];
  /** Whether it has introduced itself and gets every commit. */
  readonly ready: boolean;
  dispose(): void;
}

export interface WireAuthorityHandle {
  readonly logId: string;
  readonly headSeq: WireSeq;
  readonly peers: ReadonlySet<WirePeerHandle>;
  /** Serves the client at the other end of `adapter` until it is disposed. */
  connect(adapter: WireFrameAdapter, options?: WirePeerOptions): WirePeerHandle;
  deleteKey(key: string): void;
  /** Commits what was written in the running batch so far to the log. */
  flush(): void;
  dispose(): void;
}

type Filter = (key: string) => boolean;

/** Its LSN, if it changed anything, or why it was refused. */
type Outcome = WireSeq | undefined | Pick<NackFrame, 'code' | 'reason' | 'retryable'>;

interface Decision {
  readonly outcome: Outcome;
  /** Kept for clients whose ids may start over, which only the contents can tell from a repeat. */
  readonly sent: PatchFrame | undefined;
}

interface Peer extends WirePeerHandle {
  peerId: string | undefined;
  negotiatedCapabilities: readonly WireCapability[];
  ready: boolean;
  readonly filter: Filter | undefined;
  /** Commits it was brought up to date with when it introduced itself. */
  joined: number;
  send(frame: WireFrame): void;
}

interface Transaction extends WireTransaction {
  peer: Peer;
  /** Sent more than once, and maybe not with the same contents. */
  repeated: boolean;
}

/** A frame for all peers, or an answer to one, in the order of the log. */
interface Outgoing {
  /** Commits made when it was queued. */
  readonly commit: number;
  readonly frame?: PatchFrame;
  /** Has sent the transaction, and gets the answer instead of the frame. */
  readonly peer?: Peer;
  readonly sent?: PatchFrame;
  /** What to answer: that `sent` was committed as it is, or `frame`. By default, what is there now. */
  readonly outcome?: 'sent' | 'frame';
}

const CAPABILITIES: readonly WireCapability[] = [
  'ack',
  'collections',
  'fields',
  'heartbeat',
  'resume',
  'retry',
  'tombstone',
];

const idOf = (binding: CollectionBinding, item: unknown): unknown =>
  binding.getId ? binding.getId(item) : wireIdOf({ collection: binding.collection }, item);

const randomId = (): string =>
  globalThis.crypto?.randomUUID?.() ?? `${Date.now()}_${Math.random().toString(36).slice(2)}`;

/**
 * Makes `scope` the source of truth for any number of clients. Every commit gets one number in one
 * log, whoever made it and whether or not anybody is connected, and goes to all clients as one frame
 * that is encoded once. Clients repeat transactions whose answer they missed, and each is applied
 * once.
 */
export function createWireAuthority(
  scope: ReactiveScope,
  options: WireAuthorityOptions = {},
): WireAuthorityHandle {
  const sc = resolveScope(scope);
  const { filter, onTransaction, fieldDeltas = true } = options;
  const logId = options.logId ?? randomId();
  const logName = LOG_PREFIX + logId;
  const peerId = options.peerId ?? randomId();
  const log = new ReplayLog(options.replaySize ?? 1024, options.initialSeq);
  const historySize = Math.max(1, Math.floor(options.historySize ?? 8192));
  const capabilities = options.capabilities ?? CAPABILITIES;
  let txSeq = 0;
  const createTxId = options.createTxId ?? (() => `${peerId}:${++txSeq}`);

  /** Marks the writes of transactions that are logged as they were sent. */
  const origin = {};
  const pending = new Map<string, PendingOp>();
  const pendingRows = new Map<string, CollectionDelta[]>();
  const bindings = new Map<string, CollectionBinding>();
  const peers = new Set<Peer>();
  const undecided = new Map<string, Transaction>();
  const decided = new Map<string, Decision>();
  /** Past the ones dropped. A new iterator would step over all their slots each time. */
  const oldest = decided.keys();
  /** Length of the log since this authority was created. */
  let commits = 0;
  let snapshot:
    | {
        readonly frame: SnapshotFrame;
        readonly views: Map<Filter, SnapshotFrame>;
        readonly keys: number | undefined;
        readonly index: unknown;
      }
    | undefined;
  const outgoing: Outgoing[] = [];
  let sending = false;
  let disposed = false;

  const isShared = (key: string): boolean => filter === undefined || filter(key);

  const reportError = (error: unknown, frame?: WireFrame): void => {
    try {
      if (options.onError) options.onError(error, frame);
      else sc._inst?.onError?.(error, 'flushHook');
    } catch {
      // Isolate error reporter failures.
    }
  };

  const append = (
    txId: string,
    patches: readonly StatePatch[],
    rows?: readonly CollectionPatch[],
  ): PatchFrame => {
    commits++;
    snapshot = undefined;
    return shareFrame(log._add(txId, patches, rows));
  };

  /** Logs what was written since the last call. */
  const flush = (): void => {
    if (disposed || (pending.size === 0 && pendingRows.size === 0)) return;
    const txId = createTxId();
    const patches = materializePendingPatches(pending, txId);
    pending.clear();
    const rows = materializeCollectionDeltas(pendingRows, bindings, txId);
    if (!patches.length && !rows.length) return;
    const frame = append(txId, patches, rows);
    emit({ commit: commits, frame });
  };
  const schedule = (): void => scheduleFlushHook(sc, flush);

  // Every other write counts, including hydration: clients have to follow the scope wherever it goes.
  const local = trackLocalWrites(
    sc,
    options.atoms,
    pending,
    isShared,
    () => fieldDeltas,
    () => sc._origin !== origin,
    schedule,
  );

  const cleanups: Unsubscribe[] = [local.stop];
  for (const [name, entry] of Object.entries(options.collections ?? {})) {
    if (!isShared(name)) continue;
    const binding = normalizeCollectionBinding(entry);
    if (!binding.collection.subscribeChanges) {
      throw new TypeError(`Collection '${name}' cannot be shared without subscribeChanges()`);
    }
    bindings.set(name, binding);
    cleanups.push(
      binding.collection.subscribeChanges((changes) => {
        if ((sc._origin ?? sc._changeOrigin) === origin) return;
        const rows = pendingRows.get(name);
        if (rows) for (const change of changes) rows.push(change);
        else pendingRows.set(name, [...changes]);
        schedule();
      }),
    );
  }

  /** The committed value of `key` as a patch. */
  const readKey = (key: string, txId: string): StatePatch => {
    const signal = sc._tombstones?.has(key) ? undefined : local.resolve(key);
    const value = signal && readSignalCommitted(sc, signal);
    return value === undefined
      ? { key, op: 'delete', origin: 'local', txId }
      : { key, value, origin: 'local', txId };
  };

  /** Changes that bring the rows named by `sent` to what they are now. */
  const readRows = (sent: readonly CollectionPatch[]): Map<string, CollectionDelta[]> => {
    const out = new Map<string, CollectionDelta[]>();
    const seen = new Set<string>();
    for (const patch of sent) {
      const name = patch.collection;
      const binding = bindings.get(name)!;
      const collection = binding.collection as AuthorityCollection;
      const rows = out.get(name) ?? [];
      out.set(name, rows);
      if (rows[0]?.op === 'clear') continue;
      const delta = decodeCollectionPatch(binding, patch);
      if (delta.op !== 'clear' && collection.get) {
        const id = delta.op === 'delete' ? delta.id : idOf(binding, delta.item);
        const key = `${name}/${rowKeyOf(patch.op === 'delete' ? patch.id : (id ?? ''))}`;
        if (id !== undefined) {
          if (seen.has(key)) continue;
          seen.add(key);
          const item = collection.get(id);
          rows.push(item === undefined ? { op: 'delete', id } : { op: 'upsert', item });
          continue;
        }
      }
      rows.length = 0;
      rows.push({ op: 'clear' });
      for (const item of collection.values?.() ?? []) rows.push({ op: 'upsert', item });
    }
    return out;
  };

  /** Leaves out what `see` hides. Peers that share a filter share the result through `views`. */
  const viewOf = (
    frame: PatchFrame,
    see: Filter | undefined,
    views?: Map<Filter, PatchFrame>,
  ): PatchFrame => {
    if (!see) return frame;
    const known = views?.get(see);
    if (known) return known;
    const patches = frame.patches?.filter((p) => see(p.key));
    const rows = frame.collections?.filter((c) => see(c.collection));
    const same =
      patches?.length === frame.patches?.length && rows?.length === frame.collections?.length;
    // An empty one still accounts for its number.
    const view = same
      ? frame
      : shareFrame({
          v: WIRE_PROTOCOL_VERSION,
          type: 'patch' as const,
          seq: frame.seq,
          txId: frame.txId,
          patches: patches ?? [],
          ...(rows?.length ? { collections: rows } : {}),
        });
    views?.set(see, view);
    return view;
  };

  /** What the keys and rows of a transaction are now, for its sender or for everyone. */
  const readBack = (
    txId: string,
    patches: readonly StatePatch[] = [],
    rows: readonly CollectionPatch[] = [],
    see: Filter = isShared,
  ): Pick<PatchFrame, 'patches' | 'collections'> => {
    const keys = new Set(patches.map((p) => p.key));
    return {
      patches: [...keys]
        .filter((key) => see(key) && isShared(key))
        .map((key) => readKey(key, txId)),
      collections: materializeCollectionDeltas(
        readRows(rows.filter(({ collection: name }) => bindings.has(name) && see(name))),
        bindings,
        txId,
      ),
    };
  };

  const answer = ({ peer, sent, frame, commit: at, outcome }: Outgoing): void => {
    const { txId, patches, collections } = sent!;
    const decision = decided.get(txId)?.outcome;
    const refused = typeof decision === 'object';
    // A peer that has joined since got a state which may be newer than the outcome.
    const known = at > peer!.joined || !peer!.ready ? outcome : undefined;
    const body =
      known === 'sent'
        ? {}
        : known === 'frame'
          ? viewOf(frame!, peer!.filter)
          : readBack(txId, patches, collections, peer!.filter);
    peer!.send(
      frameOf({
        v: WIRE_PROTOCOL_VERSION,
        type: refused ? 'nack' : 'ack',
        txId,
        ...(refused ? decision : { seq: decision }),
        patches: body.patches?.length ? body.patches : undefined,
        collections: body.collections?.length ? body.collections : undefined,
      }),
    );
  };

  const deliver = (item: Outgoing): void => {
    const { frame, peer: sender, commit } = item;
    if (frame) {
      let views: Map<Filter, PatchFrame> | undefined;
      const skips = sender?.negotiatedCapabilities.includes('ack');
      for (const peer of peers) {
        if (!peer.ready || peer.joined >= commit || (skips && peer === sender)) continue;
        const see = peer.filter;
        peer.send(see ? viewOf(frame, see, (views ??= new Map())) : frame);
      }
    }
    if (sender) answer(item);
  };

  /** Sends in the order of the log, also if a transport delivers at once and causes more commits. */
  const emit = (item: Outgoing): void => {
    outgoing.push(item);
    if (sending) return;
    sending = true;
    try {
      for (let i = 0; i < outgoing.length; i++) deliver(outgoing[i]!);
    } finally {
      outgoing.length = 0;
      sending = false;
    }
  };

  const retries = (peer: Peer): boolean => peer.negotiatedCapabilities.includes('retry');

  const decide = (sent: PatchFrame, peer: Peer, result: Outcome): void => {
    undecided.delete(sent.txId);
    decided.set(sent.txId, { outcome: result, sent: retries(peer) ? undefined : sent });
    if (decided.size > historySize) decided.delete(oldest.next().value as string);
  };

  const refuse = (sent: PatchFrame, peer: Peer, code: WireErrorCode, o?: RejectOptions): void => {
    decide(sent, peer, { code, reason: o?.reason, retryable: o?.retryable });
    emit({ commit: commits, peer, sent });
  };

  const writeAsSent = (frame: PatchFrame): void => {
    // Decode everything first, which is where malformed rows fail.
    const rows = frame.collections?.map((patch) => {
      const binding = bindings.get(patch.collection)!;
      return [binding, decodeCollectionPatch(binding, patch)] as const;
    });
    sc._origin = origin;
    for (const patch of frame.patches ?? []) {
      applyRemoteStatePatch(sc, patch, local.resolve(patch.key));
    }
    for (const [binding, delta] of rows ?? []) applyCollectionDelta(binding, delta);
  };

  const commit = (tx: Transaction, sent: PatchFrame, write?: () => void): void => {
    // Values written before this transaction get the lower numbers.
    flush();
    const { txId } = sent;
    const outer = sc._origin;
    sc._batchDepth++;
    try {
      try {
        sc._origin = undefined;
        let { patches = [], collections = [] } = sent;
        if (write) {
          write();
          // The frame has to tell the sender what became of everything that it wrote itself.
          const own = new Set(patches.map((p) => p.key));
          const written = materializePendingPatches(pending, txId).filter((p) => !own.has(p.key));
          const rows = materializeCollectionDeltas(pendingRows, bindings, txId);
          pending.clear();
          const back = readBack(txId, patches, [...collections, ...rows]);
          patches = [...back.patches!, ...written];
          collections = back.collections!;
        } else {
          writeAsSent(sent);
        }
        const frame =
          patches.length || collections.length ? append(txId, patches, collections) : undefined;
        decide(sent, tx.peer, frame?.seq);
        emit({
          commit: commits,
          frame,
          peer: tx.peer,
          sent,
          outcome: !frame ? undefined : write || tx.repeated ? 'frame' : 'sent',
        });
      } catch (error) {
        // Whatever was written before it failed is part of the scope, so clients have to get it.
        sc._origin = undefined;
        if (!write) {
          for (const { key } of sent.patches ?? []) {
            enqueueSetOrDelete(pending, key, readKey(key, txId).value);
          }
          for (const [name, rows] of readRows(sent.collections ?? [])) pendingRows.set(name, rows);
        }
        flush();
        reportError(error);
        refuse(sent, tx.peer, 'INTERNAL');
      }
    } finally {
      sc._origin = outer;
      // What follows from the commit, such as the writes of effects, is logged after it.
      endBatch(sc);
    }
  };

  /** Why the transaction cannot be committed, whatever the application thinks of it. */
  const refusalOf = (sent: PatchFrame, peer: Peer): WireErrorCode | undefined => {
    const check = (key: string, known: boolean): WireErrorCode | undefined => {
      if (peer.filter?.(key) === false) return 'UNAUTHORIZED';
      return known && isShared(key) ? undefined : 'UNKNOWN_KEY';
    };
    for (const { key } of sent.patches ?? []) {
      const code = check(key, local.resolve(key) !== undefined);
      if (code) return code;
    }
    for (const { collection: name } of sent.collections ?? []) {
      const code = check(name, bindings.has(name));
      if (code) return code;
    }
    return undefined;
  };

  const receive = (peer: Peer, frame: PatchFrame): void => {
    const { txId } = frame;
    // Peers tell transactions apart by the ids inside, too.
    const isOwn = (p: { readonly txId: string }): boolean => p.txId === txId;
    const sent: PatchFrame =
      frame.patches?.every(isOwn) !== false && frame.collections?.every(isOwn) !== false
        ? frame
        : {
            ...frame,
            patches: frame.patches?.map((p) => ({ ...p, txId })),
            collections: frame.collections?.map((c) => ({ ...c, txId })),
          };
    const known = decided.get(txId);
    // Before its `hello` a client may be one that retries.
    const trusted = !peer.ready || retries(peer);
    if (known && (trusted || !known.sent || encodeFrame(known.sent) === encodeFrame(sent))) {
      emit({ commit: commits, peer, sent });
      return;
    }
    const open = undecided.get(txId);
    if (open) {
      open.peer = peer;
      open.repeated = true;
      return;
    }
    const code = refusalOf(sent, peer);
    if (code) {
      refuse(sent, peer, code);
      return;
    }
    const isOpen = (): boolean => !disposed && undecided.get(txId) === tx;
    const tx: Transaction = {
      txId,
      peer,
      repeated: false,
      patches: sent.patches ?? [],
      collections: sent.collections ?? [],
      accept(write) {
        if (!isOpen()) return false;
        undecided.delete(txId);
        commit(tx, sent, write);
        return true;
      },
      reject(why, o) {
        if (!isOpen()) return false;
        flush();
        refuse(sent, tx.peer, why, o);
        return true;
      },
    };
    undecided.set(txId, tx);
    if (!onTransaction) {
      tx.accept();
      return;
    }
    const fail = (error: unknown): void => {
      reportError(error);
      tx.reject('INTERNAL');
    };
    try {
      const result = onTransaction(tx);
      if (typeof result?.then === 'function') result.then(undefined, fail);
    } catch (error) {
      fail(error);
    }
  };

  const readAll = (): NonNullable<typeof snapshot> => {
    const keyed = sc._keyed;
    // It describes the head of the log, so it stays right until the next commit or a new key.
    if (snapshot && snapshot.keys === keyed?.size && snapshot.index === keyed?.reverse) {
      return snapshot;
    }
    const state: HydratedState = dehydrate(sc);
    for (const key of Object.keys(options.atoms ?? {})) {
      const { value } = readKey(key, '');
      if (value === undefined) delete state[key];
      else state[key] = value;
    }
    if (filter) for (const key of Object.keys(state)) if (!filter(key)) delete state[key];
    let collections: Record<string, unknown[]> | undefined;
    for (const [name, binding] of bindings) {
      const rows = [...(binding.collection.values?.() ?? [])] as unknown[];
      (collections ??= {})[name] = binding.encodeItem
        ? rows.map((row) => binding.encodeItem!(row))
        : rows;
    }
    const frame = shareFrame({
      v: WIRE_PROTOCOL_VERSION,
      type: 'snapshot' as const,
      seq: log.headSeq,
      state,
      ...(collections ? { collections } : {}),
    });
    return (snapshot = { frame, views: new Map(), keys: keyed?.size, index: keyed?.reverse });
  };

  const snapshotFor = (see: Filter | undefined): SnapshotFrame => {
    const { frame, views } = readAll();
    if (!see) return frame;
    const known = views.get(see);
    if (known) return known;
    const visible = <V>(of: Record<string, V>): Record<string, V> =>
      Object.fromEntries(Object.entries(of).filter(([key]) => see(key)));
    const view = shareFrame({
      ...frame,
      state: visible(frame.state),
      ...(frame.collections ? { collections: visible(frame.collections) } : {}),
    });
    views.set(see, view);
    return view;
  };

  /** Brings `peer` to the head of the log, and keeps it there from now on. */
  const join = (
    peer: Peer,
    afterSeq: WireSeq | undefined,
    sessionId: string | undefined,
    greet: boolean,
  ): void => {
    flush();
    const foreign = isLogId(sessionId) && sessionId !== logName;
    const missed = afterSeq === undefined || foreign ? undefined : log.since(afterSeq);
    const resumed = missed?.kind === 'patches';
    peer.ready = true;
    peer.joined = commits;
    // A snapshot cannot name its log, so introduce a new one first.
    if (greet || foreign) {
      peer.send(
        frameOf({
          v: WIRE_PROTOCOL_VERSION,
          type: 'welcome',
          peerId,
          capabilities: peer.negotiatedCapabilities,
          seq: log.headSeq,
          sessionId: logName,
          heartbeatMs: options.heartbeatMs,
          resumed,
        }),
      );
    }
    if (resumed) for (const frame of missed.frames) peer.send(viewOf(frame, peer.filter));
    else peer.send(snapshotFor(peer.filter));
  };

  const connect = (adapter: WireFrameAdapter, peerOptions?: WirePeerOptions): WirePeerHandle => {
    if (disposed) throw new Error('WireAuthority is disposed');
    let unsubscribe: Unsubscribe | undefined;
    let closed = false;
    const peer: Peer = {
      peerId: undefined,
      negotiatedCapabilities: [],
      ready: false,
      filter: peerOptions?.filter,
      joined: 0,
      send(frame) {
        if (closed) return;
        try {
          const sent = adapter.send(frame);
          if (typeof sent?.then === 'function') sent.then(undefined, (e) => reportError(e, frame));
        } catch (error) {
          reportError(error, frame);
        }
      },
      dispose() {
        if (closed) return;
        closed = true;
        peer.ready = false;
        peers.delete(peer);
        unsubscribe?.();
      },
    };
    peers.add(peer);
    const receiveFrame = (frame: WireFrame): void => {
      if (closed || disposed) return;
      switch (frame.type) {
        case 'hello':
          peer.peerId = frame.peerId;
          peer.negotiatedCapabilities = negotiateCapabilities(capabilities, frame.capabilities);
          join(peer, frame.afterSeq, frame.sessionId, true);
          break;
        case 'resume':
          join(peer, frame.afterSeq, frame.sessionId, false);
          break;
        case 'patch':
          // Only the authority numbers frames.
          if (frame.seq === undefined) receive(peer, frame);
          break;
        case 'ping':
          peer.send(
            frameOf({ v: WIRE_PROTOCOL_VERSION, type: 'pong', ts: frame.ts, seq: log.headSeq }),
          );
          break;
        default:
      }
    };
    try {
      unsubscribe = adapter.subscribe(receiveFrame);
    } catch (error) {
      peers.delete(peer);
      throw error;
    }
    // Its transport may have closed it at once.
    if (closed) unsubscribe();
    return peer;
  };

  const dispose = (): void => {
    if (disposed) return;
    disposed = true;
    unregister();
    sc._flushHooks?.delete(flush);
    for (const cleanup of cleanups) cleanup();
    for (const peer of peers) peer.dispose();
    undecided.clear();
    decided.clear();
    pending.clear();
    pendingRows.clear();
    snapshot = undefined;
  };
  const unregister = registerScopeCleanup(sc, dispose);
  if (sc.disposed) dispose();

  return {
    logId,
    get headSeq() {
      return log.headSeq;
    },
    peers,
    connect,
    deleteKey(key) {
      if (disposed || !isShared(key)) return;
      deleteKeyed(sc, key);
      pending.set(key, { kind: 'delete' });
      schedule();
    },
    flush,
    dispose,
  };
}
