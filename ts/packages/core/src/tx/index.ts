import { F_EXTERNAL, F_HAS_VALUE, F_RECURSED_CHECK } from '../core/flags.ts';
import {
  AtomNode,
  ComputedNode,
  ScopeImpl,
  bump,
  SharedAtomExt,
  applyAtomEffectiveValue,
  defineProp,
  emitCapturedWrite,
  endBatch,
  ensureAtomExt,
  foldAtomIntents,
  valuesEqual,
  getCommittedValue,
  getCommittedVersion,
  isDraftStoreTarget,
  needsSnapshot,
  patchKeys,
  popWriteCapture,
  propagate,
  pushWriteCapture,
  recomputeAtomEffectiveValue,
  registerScopeCleanup,
  resolveScope,
  restoreAtomBase,
  runBatch,
  runUntracked,
  shouldForwardCapturedWrite,
  syncRollbackEffects,
  writeAtomBase,
  type DraftInterceptor,
  type DraftStoreTarget,
  type LayerIntentRecord,
  type LiftedWritableSignal,
  type StoreKeyWrite,
  type WriteCaptureFn,
  type WriteCaptureHandle,
} from '../core/internal.ts';
import type { ReactiveScope, ReadableSignal, WritableSignal } from '../core/types.ts';

export interface OptimisticLayer {
  readonly active: boolean;
  update<T>(sig: WritableSignal<T>, updater: (prev: T) => T): void;
  revert(): void;
  settle(serverUpdate?: () => void): void;
}

export interface OptimisticTx {
  readonly layer: OptimisticLayer;
  readonly signal: AbortSignal;
  update<T>(sig: WritableSignal<T>, updater: (prev: T) => T): void;
  settle(serverUpdate?: () => void): void;
  revert(): void;
}

export interface RunOptimisticOptions<R = unknown> {
  scope?: ReactiveScope;
  signal?: AbortSignal;
  settle?: (result: R) => void;
}

export type DraftBaseMode = 'committed' | 'effective';

export interface DraftOptions {
  base?: DraftBaseMode;
  scope?: ReactiveScope;
}

export interface DraftCommitOptions {
  verifyReads?: boolean;
}

export interface Draft {
  readonly closed: boolean;
  readonly base: DraftBaseMode;
  get<T>(sig: ReadableSignal<T>): T;
  set<T>(sig: WritableSignal<T>, next: T | ((prev: T) => T)): void;
  run<R>(fn: () => R): R;
  commit(options?: DraftCommitOptions): void;
  discard(): void;
}

export class StmConflictError extends Error {
  declare readonly code: 'ERR_STM_CONFLICT';

  constructor(message = '[@zwire/core/tx] STM read conflict') {
    super(message);
    this.name = 'StmConflictError';
    this.code = 'ERR_STM_CONFLICT';
  }
}

type TransactionScope = ScopeImpl & { _layerSequence?: number };
const NO_ERR = {};

/** The last record of an atom remembers what the whole fold gave, and for which base version. */
interface IntentTip extends LayerIntentRecord<any> {
  ver: number;
  val: unknown;
}

/** Drops what the fold gave: the records before `tip`, or itself, have changed. */
function resetTip(tip: IntentTip): void {
  tip.ver = -1;
  tip.val = undefined;
}

type UndoEntry = [prevBase: unknown, prevBaseVer: number, prevEff: unknown, prevEffVer: number];
type WriteRecord = [
  target: AtomNode<any> | DraftStoreTarget<any>,
  prevBase: unknown,
  nextBase: unknown,
  prevBaseVer: number,
  key?: StoreKeyWrite,
];

function resolveTarget<T>(
  sig: WritableSignal<T>,
  updater: (prev: T) => T,
): { atom: AtomNode<any>; updater: (prev: any) => any } {
  if (sig instanceof AtomNode) {
    return { atom: sig, updater };
  }
  const lifted = (sig as LiftedWritableSignal<T>)._lift?.(updater);
  if (lifted !== undefined) return lifted;
  throw new TypeError('[@zwire/core/tx] Target signal does not support optimistic layers');
}

function stripLayerIntents(
  ext: SharedAtomExt<any>,
  layer: { readonly _seq: number },
  keepEmpty: boolean,
): void {
  const intents = ext.intents;
  if (intents === undefined) return;
  let w = 0;
  for (let i = 0; i < intents.length; i++) {
    const rec = intents[i]!;
    if (rec.layer !== layer) intents[w++] = rec;
  }
  if (w < intents.length) {
    intents.length = w;
    if (w > 0) resetTip(intents[w - 1] as IntentTip);
  }
  if (w === 0 && !keepEmpty) ext.intents = undefined;
}

function rollbackAtom(atom: AtomNode<any>, entry: UndoEntry): void {
  const [prevBase, , prevEff, prevEffVer] = entry;
  const ext = atom._ext as SharedAtomExt<any> | undefined;
  if (ext === undefined) {
    // Effects that saw another value, such as the one of a layer that is gone, must run.
    restoreAtomBase(atom, prevBase, valuesEqual(atom._eq, prevEff, prevBase) ? prevEffVer : -1);
    return;
  }
  if (ext.intents?.length === 0) ext.intents = undefined;
  const eq = atom._eq;
  const oldBase = ext.baseVal;
  const baseSame = valuesEqual(eq, oldBase, prevBase);
  if (!baseSame) {
    ext.baseVal = prevBase;
    ext.baseVer++;
  }
  const nextEff = foldAtomIntents(ext);
  if (valuesEqual(eq, prevEff, nextEff)) {
    if (!valuesEqual(eq, atom._val, nextEff)) {
      atom._val = nextEff;
      bump(atom);
      if (atom._subs) propagate(atom, atom._subs, atom._scope);
      ext.onValueChange?.(atom, nextEff);
    }
    syncRollbackEffects(atom, prevEffVer);
    if (!baseSame) ext.onBaseChange?.(atom, oldBase, prevBase);
    return;
  }
  restoreAtomBase(atom, prevBase, -1);
  if (!baseSame) ext.onBaseChange?.(atom, oldBase, prevBase);
}

function abortReason(sig: AbortSignal): unknown {
  if (sig.reason !== undefined) return sig.reason;
  return typeof DOMException === 'function'
    ? new DOMException('The operation was aborted.', 'AbortError')
    : new Error('Aborted');
}

function snapAtom(atom: AtomNode<any>): UndoEntry {
  return [getCommittedValue(atom), getCommittedVersion(atom), atom._val, atom._version];
}

function assertScope(actual: ScopeImpl, expected: ScopeImpl): void {
  if (actual !== expected) throw new Error('different scope');
}

function finishSettleAtoms(targets: Set<AtomNode<any>>): void {
  let firstError: unknown = NO_ERR;
  for (const atom of targets) {
    try {
      finishSettleAtom(atom);
    } catch (err) {
      if (firstError === NO_ERR) firstError = err;
    }
  }
  if (firstError !== NO_ERR) throw firstError;
}

function runAtomic(
  sc: ScopeImpl,
  fn: () => void,
  undo?: Map<AtomNode<any>, UndoEntry>,
  t0?: AtomNode<any>,
  u0?: UndoEntry,
): void {
  let bw: WriteRecord[] | undefined;
  let storeUndo: Map<DraftStoreTarget<any>, unknown> | undefined;
  /** Stores whose writes are passed on, the first of them with snapshots. */
  let sent: Set<unknown> | undefined;
  let mux!: WriteCaptureHandle;
  let rollingBack = false;
  const capture: WriteCaptureFn = (target, prevBase, nextBase, prevBaseVer, key) => {
    if (rollingBack) return undefined;
    if (prevBaseVer < -1) {
      // Undoing a store takes the snapshot from before its first write only.
      return (
        !storeUndo?.has(target as DraftStoreTarget<any>) ||
        (!sent?.has(target) && shouldForwardCapturedWrite(mux, -1))
      );
    }
    if (prevBaseVer < 0) {
      const su = (storeUndo ??= new Map());
      const s = target as DraftStoreTarget<any>;
      const seen = su.get(s);
      // Stores report whole snapshots, collections one Map of prior rows per write.
      if (seen === undefined) su.set(s, prevBase instanceof Map ? new Map(prevBase) : prevBase);
      else if (seen instanceof Map) {
        for (const [k, v] of prevBase as Map<unknown, unknown>) if (!seen.has(k)) seen.set(k, v);
      }
    } else if (target !== t0) {
      const m = (undo ??= new Map());
      const a = target as AtomNode<any>;
      if (!m.has(a)) {
        const x = a._ext !== undefined;
        m.set(a, [prevBase, prevBaseVer, x ? a._val : prevBase, x ? a._version : prevBaseVer]);
      }
    }
    if (shouldForwardCapturedWrite(mux, prevBaseVer)) {
      if (key !== undefined && nextBase === undefined && !sent?.has(target)) {
        // The first observer attached during this write.
        nextBase = (target as DraftStoreTarget<any>)._draftRead('committed');
        prevBase = patchKeys(nextBase as object, [key], true);
      }
      (bw ??= []).push([target, prevBase, nextBase, prevBaseVer, key]);
      if (prevBaseVer < 0) (sent ??= new Set()).add(target);
    }
    return undefined;
  };
  mux = pushWriteCapture(sc, capture);
  try {
    fn();
  } catch (err) {
    rollingBack = true;
    try {
      if (storeUndo) for (const [s, p] of storeUndo) s._draftCommit(p);
      if (t0 && u0) rollbackAtom(t0, u0);
      if (undo) for (const [a, e] of undo) rollbackAtom(a, e);
    } finally {
      popWriteCapture(sc, mux, capture);
    }
    throw err;
  }
  popWriteCapture(sc, mux, capture);
  if (bw === undefined) return;
  const known = new Map<unknown, { d: any; w: StoreKeyWrite[] }>();
  for (const r of bw) {
    const [target, , next, ver, key] = r;
    const at = known.get(target);
    if (key !== undefined && next === undefined && at !== undefined) {
      // Its snapshots were skipped, but an observer may have attached since.
      if (sc._inst && needsSnapshot(sc._inst, target as DraftStoreTarget<any>)) {
        r[1] = at.w.length ? patchKeys(at.d, at.w) : at.d;
        r[2] = at.d = patchKeys(r[1] as object, [key]);
        at.w = [];
      } else at.w.push(key);
    } else if (ver < 0) known.set(target, { d: next, w: [] });
    emitCapturedWrite(mux, ...r);
  }
}

function finishSettleAtom(atom: AtomNode<any>): void {
  const ext = atom._ext as SharedAtomExt<any> | undefined;
  if (ext !== undefined) {
    if (ext.intents?.length === 0) ext.intents = undefined;
    recomputeAtomEffectiveValue(atom, ext);
  }
}

class OptimisticLayerImpl implements OptimisticLayer {
  declare readonly _seq: number;
  declare _sc: ScopeImpl;
  declare _a: boolean;
  declare _t0: AtomNode<any> | undefined;
  declare _ts: Set<AtomNode<any>> | undefined;

  constructor(scope: TransactionScope) {
    this._seq = scope._layerSequence = (scope._layerSequence ?? 0) + 1;
    this._sc = scope;
    this._a = true;
    this._t0 = undefined;
    this._ts = undefined;
    scope._inst?.onOptimisticLayer?.('create', this._seq);
  }

  get active(): boolean {
    return this._a;
  }

  update<T>(sig: WritableSignal<T>, updater: (prev: T) => T): void {
    if (!this._a) return;
    const { atom, updater: lifted } = resolveTarget(sig, updater);
    assertScope(atom._scope, this._sc);
    const ext = ensureAtomExt(atom);
    const rec: IntentTip = { layer: this, updater: lifted, ver: -1, val: undefined };
    const intents = (ext.intents ??= []);
    let idx = intents.length;
    const tip = idx > 0 ? (intents[idx - 1] as IntentTip) : undefined;
    const ver = ext.baseVer;
    while (idx > 0 && intents[idx - 1]!.layer._seq > this._seq) idx--;
    if (idx === intents.length) intents.push(rec);
    else intents.splice(idx, 0, rec);
    let nextEff: unknown;
    try {
      const known = tip !== undefined && tip.ver === ver && intents[intents.length - 1] === rec;
      if (known) nextEff = lifted(tip.val);
      // An updater may write to this atom itself, or have changed the value it got in place.
      if (
        !known ||
        Object(nextEff) === tip.val ||
        intents[intents.length - 1] !== rec ||
        ext.baseVer !== ver
      ) {
        nextEff = foldAtomIntents(ext);
      }
    } catch (err) {
      const rm = intents.indexOf(rec);
      if (rm >= 0) intents.splice(rm, 1);
      if (intents.length === 0) ext.intents = undefined;
      else resetTip(intents[intents.length - 1] as IntentTip);
      throw err;
    }
    if (tip !== undefined) resetTip(tip);
    const last = intents[intents.length - 1] as IntentTip;
    last.ver = ver;
    last.val = nextEff;
    const t0 = this._t0;
    if (t0 === undefined) {
      this._t0 = atom;
    } else if (t0 !== atom) {
      (this._ts ??= new Set([t0])).add(atom);
    }
    const trace = this._sc._inst?.onOptimisticLayer;
    if (trace) {
      runBatch(this._sc, () => {
        applyAtomEffectiveValue(atom, nextEff);
        trace('update', this._seq, atom);
      });
    } else {
      applyAtomEffectiveValue(atom, nextEff);
    }
  }

  revert(): void {
    this.close('revert');
  }

  settle(serverUpdate?: () => void): void {
    this.close('settle', serverUpdate);
  }

  private close(phase: 'revert' | 'settle', serverUpdate?: () => void): void {
    if (!this._a) return;
    this._a = false;
    const targets = this._ts;
    const first = targets ? undefined : this._t0;
    this._t0 = undefined;
    this._ts = undefined;
    const sc = this._sc;
    let outcome: typeof phase | 'error' = 'error';
    sc._batchDepth++;
    try {
      let firstUndo: UndoEntry | undefined;
      let undo: Map<AtomNode<any>, UndoEntry> | undefined;
      if (targets) {
        if (serverUpdate) undo = new Map();
        for (const atom of targets) {
          undo?.set(atom, snapAtom(atom));
          stripLayerIntents(atom._ext as SharedAtomExt<any>, this, !!serverUpdate);
        }
      } else if (first) {
        if (serverUpdate) firstUndo = snapAtom(first);
        stripLayerIntents(first._ext as SharedAtomExt<any>, this, !!serverUpdate);
      }
      if (serverUpdate) runAtomic(sc, serverUpdate, undo, first, firstUndo);
      if (targets) finishSettleAtoms(targets);
      else if (first) finishSettleAtom(first);
      outcome = phase;
    } finally {
      try {
        sc._inst?.onOptimisticLayer?.(outcome, this._seq);
      } finally {
        endBatch(sc);
      }
    }
  }
}

export function createOptimisticLayer(scope?: ReactiveScope): OptimisticLayer {
  return new OptimisticLayerImpl(resolveScope(scope));
}

export function runOptimistic<R>(
  scope: ReactiveScope,
  fn: (tx: OptimisticTx) => Promise<R> | R,
  options?: RunOptimisticOptions<R>,
): Promise<R>;
export function runOptimistic<R>(
  fn: (tx: OptimisticTx) => Promise<R> | R,
  options?: RunOptimisticOptions<R>,
): Promise<R>;
export function runOptimistic<R>(
  scopeOrFn: ReactiveScope | ((tx: OptimisticTx) => Promise<R> | R),
  fnOrOpts?: ((tx: OptimisticTx) => Promise<R> | R) | RunOptimisticOptions<R>,
  maybeOpts?: RunOptimisticOptions<R>,
): Promise<R> {
  const hasScope = scopeOrFn instanceof ScopeImpl;
  const opts = (hasScope ? maybeOpts : fnOrOpts) as RunOptimisticOptions<R> | undefined;
  const outer = opts?.signal;
  if (outer?.aborted) return Promise.reject(abortReason(outer));

  const sc = resolveScope(hasScope ? scopeOrFn : opts?.scope);
  if (sc.disposed) return Promise.reject(new Error('Scope disposed'));
  const fn = (hasScope ? fnOrOpts : scopeOrFn) as (tx: OptimisticTx) => Promise<R> | R;
  const layer = new OptimisticLayerImpl(sc);
  let ac: AbortController | undefined;
  let aborted = false;
  let done = false;

  const tx: OptimisticTx = {
    layer,
    get signal(): AbortSignal {
      if (ac === undefined) {
        ac = new AbortController();
        if (outer?.aborted) ac.abort(abortReason(outer));
        else if (aborted) ac.abort();
      }
      return ac.signal;
    },
    update<T>(sig: WritableSignal<T>, updater: (prev: T) => T): void {
      layer.update(sig, updater);
    },
    settle(serverUpdate?: () => void): void {
      layer.settle(serverUpdate);
    },
    revert(): void {
      aborted = true;
      layer.revert();
      if (ac !== undefined && !ac.signal.aborted) ac.abort();
    },
  };

  return new Promise<R>((resolve, reject) => {
    let unregScope: (() => void) | undefined;
    const cleanup = (): void => {
      outer?.removeEventListener('abort', onAbort);
      if (unregScope !== undefined) {
        const u = unregScope;
        unregScope = undefined;
        u();
      }
    };
    const fail = (err: unknown): void => {
      if (done) return;
      done = true;
      cleanup();
      try {
        layer.revert();
        reject(err);
      } catch (rollbackError) {
        reject(rollbackError);
      }
    };
    const onAbort = (): void => {
      if (done) return;
      aborted = true;
      const reason = abortReason(outer!);
      if (ac !== undefined && !ac.signal.aborted) ac.abort(reason);
      fail(reason);
    };
    outer?.addEventListener('abort', onAbort, { once: true });
    unregScope = registerScopeCleanup(sc, () => {
      if (done) return;
      aborted = true;
      const reason =
        typeof DOMException === 'function'
          ? new DOMException('Scope disposed', 'AbortError')
          : new Error('Scope disposed');
      if (ac !== undefined && !ac.signal.aborted) ac.abort(reason);
      fail(reason);
    });

    let ret: Promise<R> | R;
    try {
      ret = fn(tx);
    } catch (err) {
      fail(err);
      return;
    }

    void Promise.resolve(ret).then((val) => {
      if (done) return undefined;
      done = true;
      cleanup();
      try {
        if (layer.active) {
          const onSettle = opts?.settle;
          layer.settle(onSettle && (() => onSettle(val)));
        }
        resolve(val);
      } catch (err) {
        reject(err);
      }
      return undefined;
    }, fail);
  });
}

function assertOpen(d: DraftImpl, targetScope?: ScopeImpl): void {
  if (d._cl) throw new Error('[@zwire/core/tx] Closed draft');
  if (targetScope !== undefined) assertScope(targetScope, d._sc);
}

function refreshExternal(atom: AtomNode<any>): void {
  const sc = atom._scope;
  const prevD = sc._draft;
  sc._draft = undefined;
  try {
    runUntracked(sc, () => atom.get());
  } finally {
    sc._draft = prevD;
  }
}

const DEL = /* @__PURE__ */ Symbol();

/** Staged keys of one store, plus the memoized overlay for the base it was last read over. */
interface KeyWrites {
  m: Map<string | symbol, unknown>;
  b: unknown;
  o: any;
}

function overlayKeys(base: any, keys: ReadonlyMap<string | symbol, unknown>): any {
  let out = base;
  for (const [k, v] of keys) {
    const had = Object.hasOwn(base, k);
    if (v === DEL ? !had : had && Object.is(base[k], v)) continue;
    if (out === base) {
      out = Object.assign(Object.getPrototypeOf(base) === null ? Object.create(null) : {}, base);
    }
    if (v === DEL) delete out[k];
    else defineProp(out, k, v);
  }
  return out;
}

class DraftImpl implements Draft, DraftInterceptor {
  declare readonly base: DraftBaseMode;
  declare _sc: ScopeImpl;
  declare _cl: boolean;
  declare _w: Map<AtomNode<any>, unknown>;
  declare _sw: Map<DraftStoreTarget<any>, unknown> | undefined;
  declare _kw: Map<DraftStoreTarget<any>, KeyWrites> | undefined;
  declare _rv: Map<AtomNode<any>, number>;
  declare _srv: Map<DraftStoreTarget<any>, number> | undefined;
  declare _krv: Map<DraftStoreTarget<any>, Map<string | symbol, unknown>> | undefined;
  declare _cm: Map<ComputedNode<any>, unknown> | undefined;

  constructor(scope: ScopeImpl, base: DraftBaseMode) {
    this.base = base;
    this._sc = scope;
    this._cl = false;
    this._w = new Map();
    this._sw = undefined;
    this._kw = undefined;
    this._rv = new Map();
    this._srv = undefined;
    this._krv = undefined;
    this._cm = undefined;
  }

  get closed(): boolean {
    return this._cl;
  }

  readAtom<T>(atom: AtomNode<T>): T {
    assertOpen(this, atom._scope);
    const ext = atom._ext as SharedAtomExt<T> | undefined;
    const p = ext?.storeParent;
    if (p && (this._sw?.has(p) || this._kw?.get(p)?.m.has(ext.storeKey!))) {
      return this.readKey(p, ext.storeKey!) as T;
    }
    if (this._w.has(atom)) return this._w.get(atom) as T;
    if (atom.flags & F_EXTERNAL) refreshExternal(atom);
    const eff = this.base === 'effective';
    if (!this._rv.has(atom)) this._rv.set(atom, eff ? atom._version : getCommittedVersion(atom));
    return eff ? atom._val : getCommittedValue(atom);
  }

  writeAtom<T>(atom: AtomNode<T>, next: T | ((prev: T) => T), raw?: boolean): void {
    assertOpen(this, atom._scope);
    const val =
      !raw && typeof next === 'function' ? (next as (p: T) => T)(this.readAtom(atom)) : next;
    const ext = atom._ext as SharedAtomExt<T> | undefined;
    if (ext?.storeParent) this.writeKey(ext.storeParent, ext.storeKey!, val);
    else this._w.set(atom, val);
  }

  readStore<T>(store: DraftStoreTarget<T>): T {
    assertOpen(this, store._dep._scope);
    let val: T;
    if (this._sw?.has(store)) val = this._sw.get(store) as T;
    else {
      const srv = (this._srv ??= new Map());
      if (!srv.has(store)) srv.set(store, store._draftVersion(this.base));
      val = store._draftRead(this.base);
    }
    const kw = this._kw?.get(store);
    if (kw === undefined) return val;
    if (kw.o === undefined || kw.b !== val) {
      kw.b = val;
      kw.o = overlayKeys(val, kw.m);
    }
    return kw.o;
  }

  readKey(store: DraftStoreTarget<any>, key: string | symbol): unknown {
    assertOpen(this, store._dep._scope);
    const m = this._kw?.get(store)?.m;
    if (m?.has(key)) {
      const v = m.get(key);
      return v === DEL ? undefined : v;
    }
    if (this._sw?.has(store)) return (this._sw.get(store) as any)[key];
    const val = store._draftRead(this.base)[key];
    const krv = (this._krv ??= new Map());
    let reads = krv.get(store);
    if (reads === undefined) krv.set(store, (reads = new Map()));
    if (!reads.has(key)) reads.set(key, val);
    return val;
  }

  /** Stages one key of a store without reading it, so untouched keys keep concurrent writes. */
  writeKey(
    store: DraftStoreTarget<any>,
    key: string | symbol,
    val: unknown,
    isDel?: boolean,
  ): void {
    assertOpen(this, store._dep._scope);
    const map = (this._kw ??= new Map());
    let kw = map.get(store);
    if (kw === undefined) map.set(store, (kw = { m: new Map(), b: undefined, o: undefined }));
    kw.m.set(key, isDel ? DEL : val);
    kw.o = undefined;
  }

  writeStore<T>(store: DraftStoreTarget<T>, next: T | ((prev: T) => T), raw?: boolean): void {
    assertOpen(this, store._dep._scope);
    const val =
      !raw && typeof next === 'function'
        ? (next as (prev: T) => T)(this.readStore(store))
        : (next as T);
    (this._sw ??= new Map()).set(store, val);
    this._kw?.delete(store);
  }

  readComputed<T>(comp: ComputedNode<T>): T {
    assertOpen(this, comp._scope);
    if (this._cm?.has(comp)) return this._cm.get(comp) as T;
    if (comp.flags & F_RECURSED_CHECK) throw new Error('Cycle');
    const sc = comp._scope;
    const prevDraft = sc._draft;
    const prevSub = sc._sub;
    const owned = !this._cm;
    const cm = (this._cm ??= new Map());
    sc._draft = this;
    sc._sub = undefined;
    comp.flags |= F_RECURSED_CHECK;
    try {
      const val = comp._f(comp.flags & F_HAS_VALUE ? comp._val : undefined);
      cm.set(comp, val);
      return val;
    } finally {
      comp.flags &= ~F_RECURSED_CHECK;
      sc._draft = prevDraft;
      sc._sub = prevSub;
      if (owned) this._cm = undefined;
    }
  }

  get<T>(sig: ReadableSignal<T>): T {
    assertOpen(this);
    if (sig instanceof AtomNode) return this.readAtom(sig);
    if (sig instanceof ComputedNode) return this.readComputed(sig);
    if (isDraftStoreTarget<T>(sig)) return this.readStore(sig);
    return this.run(() => sig.get());
  }

  set<T>(sig: WritableSignal<T>, next: T | ((prev: T) => T)): void {
    assertOpen(this);
    if (sig instanceof AtomNode) {
      this.writeAtom(sig, next);
      return;
    }
    if (isDraftStoreTarget<T>(sig)) {
      this.writeStore(sig, next);
      return;
    }
    this.run(() => {
      sig.set(next);
    });
  }

  run<R>(fn: () => R): R {
    assertOpen(this);
    const sc = this._sc;
    const prevDraft = sc._draft;
    const prevSub = sc._sub;
    sc._draft = this;
    sc._sub = undefined;
    try {
      return fn();
    } finally {
      sc._draft = prevDraft;
      sc._sub = prevSub;
    }
  }

  commit(options?: DraftCommitOptions): void {
    assertOpen(this);
    if (options?.verifyReads && this._stale()) {
      this.discard();
      throw new StmConflictError();
    }
    const writes = this._w;
    const storeWrites = this._sw;
    const keyWrites = this._kw;
    this._close();
    if (writes.size === 0 && !storeWrites?.size && !keyWrites?.size) return;
    const sc = this._sc;
    const prevDraft = sc._draft;
    sc._draft = undefined;
    try {
      runBatch(sc, () => {
        runAtomic(sc, () => {
          if (storeWrites !== undefined) {
            for (const [store, val] of storeWrites) {
              const kw = keyWrites?.get(store);
              store._draftCommit(kw ? overlayKeys(val, kw.m) : val);
            }
          }
          if (keyWrites !== undefined) {
            for (const [store, { m }] of keyWrites) {
              if (storeWrites?.has(store)) continue;
              const live = store._draftRead('committed');
              const next = overlayKeys(live, m);
              if (next !== live) store._draftCommit(next);
            }
          }
          for (const [atom, val] of writes) writeAtomBase(atom, val);
        });
      });
    } finally {
      sc._draft = prevDraft;
    }
  }

  discard(): void {
    if (!this._cl) this._close();
  }

  private _stale(): boolean {
    const eff = this.base === 'effective';
    for (const [atom, ver] of this._rv) {
      if (atom.flags & F_EXTERNAL) refreshExternal(atom);
      if ((eff ? atom._version : getCommittedVersion(atom)) !== ver) return true;
    }
    if (this._srv !== undefined) {
      for (const [store, ver] of this._srv) {
        if (store._draftVersion(this.base) !== ver) return true;
      }
    }
    if (this._krv !== undefined) {
      for (const [store, reads] of this._krv) {
        const live = store._draftRead(this.base);
        for (const [k, v] of reads) if (!Object.is(live[k], v)) return true;
      }
    }
    return false;
  }

  private _close(): void {
    this._cl = true;
    this._w = new Map();
    this._rv = new Map();
    this._sw = this._kw = this._srv = this._krv = undefined;
  }
}

export function createDraft(scope?: ReactiveScope, options?: DraftOptions): Draft;
export function createDraft(options: DraftOptions): Draft;
export function createDraft(
  scopeOrOptions?: ReactiveScope | DraftOptions,
  maybeOptions?: DraftOptions,
): Draft {
  const isScope = scopeOrOptions instanceof ScopeImpl;
  const opts = isScope ? maybeOptions : (scopeOrOptions as DraftOptions | undefined);
  const sc = resolveScope(isScope ? scopeOrOptions : opts?.scope);
  const base: DraftBaseMode = opts?.base === 'effective' ? 'effective' : 'committed';
  return new DraftImpl(sc, base);
}
