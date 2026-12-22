import { ComputedNode, linkDep, linkFailed } from './computed.ts';
import { F_IS_EFFECT } from './flags.ts';
import { NotReady, isNotReady } from './not_ready.ts';
import { runDetached } from './owner.ts';
import {
  AtomNode,
  ScopeImpl,
  createAtom,
  defaultScope,
  disposeScope,
  emitAtom,
  flushScope,
  isDepNode,
  linkSub,
  own,
  propagate,
  registerScopeCleanup,
  registerScopeKey,
  resolveDepNode,
  runBatch,
  runUntracked,
  subscribe,
  unlinkSub,
  type AtomExtSlot,
  type DepNode,
  type DraftInterceptor,
  type DraftStoreTarget,
  type EffectNode,
  type Link,
  type ScopeInstrumentation,
  type StoreKeyWrite,
  type SubNode,
} from './scope.ts';
import type { EqualityFn, ReactiveScope, WritableSignal } from './types.ts';

export {
  AtomNode,
  ComputedNode,
  NotReady,
  ScopeImpl,
  createAtom,
  defaultScope,
  disposeScope,
  emitAtom,
  flushScope,
  isDepNode,
  isNotReady,
  linkDep,
  linkFailed,
  linkSub,
  own,
  propagate,
  registerScopeCleanup,
  registerScopeKey,
  resolveDepNode,
  runBatch,
  runDetached,
  runUntracked,
  subscribe,
  unlinkSub,
  type AtomExtSlot,
  type DepNode,
  type DraftInterceptor,
  type DraftStoreTarget,
  type EffectNode,
  type Link,
  type ScopeInstrumentation,
  type StoreKeyWrite,
  type SubNode,
};

export function valuesEqual<T>(eq: EqualityFn<T> | undefined, a: T, b: T): boolean {
  return eq ? eq(a, b) : Object.is(a, b);
}

export interface LayerIntentRecord<T = any> {
  readonly layer: { readonly _seq: number };
  readonly updater: (prev: T) => T;
}

export interface LiftedWritableSignal<T = any> extends WritableSignal<T> {
  _lift?(
    updater: (prev: T) => T,
  ): { atom: AtomNode<any>; updater: (prevRoot: any) => any } | undefined;
  _rootSignal?(): WritableSignal<any>;
  _readFromRoot?(rootVal: unknown): T;
}

export function isDraftStoreTarget<T = any>(sig: unknown): sig is DraftStoreTarget<T> {
  return (
    sig != null &&
    typeof (sig as DraftStoreTarget<T>)._draftRead === 'function' &&
    (sig as DraftStoreTarget<T>)._dep instanceof AtomNode
  );
}

export interface LiftedRootSignal<T = any> extends LiftedWritableSignal<T> {
  _rootSignal(): WritableSignal<any>;
  _readFromRoot(rootVal: unknown): T;
}

export function isLiftedSignal<T = any>(sig: unknown): sig is LiftedRootSignal<T> {
  return (
    sig != null &&
    typeof (sig as LiftedWritableSignal<T>)._rootSignal === 'function' &&
    typeof (sig as LiftedWritableSignal<T>)._readFromRoot === 'function'
  );
}

export function defineProp(obj: Record<PropertyKey, any>, key: PropertyKey, val: unknown): void {
  if (key === '__proto__') {
    Object.defineProperty(obj, key, {
      value: val,
      enumerable: true,
      writable: true,
      configurable: true,
    });
  } else {
    obj[key] = val;
  }
}

export function endBatch(sc: ScopeImpl): void {
  if (
    !--sc._batchDepth &&
    (sc._qh !== undefined || (sc._flushHooks !== undefined && sc._flushHooks.size > 0))
  ) {
    flushScope(sc);
  }
}

export class SharedAtomExt<T = any> implements AtomExtSlot<T> {
  declare baseVal: T;
  declare baseVer: number;
  declare intents: LayerIntentRecord<T>[] | undefined;
  declare onValueChange: ((atom: AtomNode<T>, nextVal: T) => void) | undefined;
  declare onBaseChange: ((atom: AtomNode<T>, prevBase: T, nextBase: T) => void) | undefined;
  declare storeParent: DraftStoreTarget<any> | undefined;
  declare storeKey: string | symbol | undefined;

  constructor(atom: AtomNode<T>) {
    this.baseVal = atom._val;
    this.baseVer = atom._version;
    this.intents = undefined;
    this.onValueChange = undefined;
    this.onBaseChange = undefined;
    this.storeParent = undefined;
    this.storeKey = undefined;
  }

  write(atom: AtomNode<T>, next: T | ((prev: T) => T)): void {
    const prevBase = this.baseVal;
    const nextBase = typeof next === 'function' ? (next as (prev: T) => T)(prevBase) : next;
    const eq = atom._eq;
    if (valuesEqual(eq, prevBase, nextBase)) return;
    const nextEffective = reduceIntents(nextBase, this.intents);
    const changed = !valuesEqual(eq, atom._val, nextEffective);
    const prevVer = this.baseVer;
    const sc = atom._scope;
    const write = sc._inst?.onWrite;
    const capturing = (sc as CaptureScope)[captureSlot]?.captures.length;
    const notify = () => write?.(atom, prevBase, nextBase, prevVer);
    // The settlement undo log needs the previous effective snapshot. External
    // observers see both values published and may safely issue a nested write.
    if (capturing) notify();
    this.baseVal = nextBase;
    this.baseVer = prevVer + 1;
    runBatch(sc, () => {
      if (changed) publishEffective(atom, nextEffective);
      try {
        if (!capturing) notify();
      } finally {
        this.onBaseChange?.(atom, prevBase, nextBase);
      }
    });
  }
}

export function ensureAtomExt<T>(atom: AtomNode<T>): SharedAtomExt<T> {
  let ext = atom._ext as SharedAtomExt<T> | undefined;
  if (ext === undefined) {
    ext = new SharedAtomExt<T>(atom);
    atom._ext = ext;
  }
  return ext;
}

export function getCommittedValue<T>(atom: AtomNode<T>): T {
  return atom._ext !== undefined ? atom._ext.baseVal : atom._val;
}

export function getCommittedVersion(atom: AtomNode<any>): number {
  return atom._ext !== undefined ? atom._ext.baseVer : atom._version;
}

export function applyAtomEffectiveValue<T>(atom: AtomNode<T>, nextEff: T): void {
  if (valuesEqual(atom._eq, atom._val, nextEff)) return;
  publishEffective(atom, nextEff);
}

function publishEffective<T>(atom: AtomNode<T>, nextEff: T): void {
  const ext = atom._ext;
  if (ext === undefined || ext.onValueChange === undefined) {
    emitAtom(atom, nextEff);
    return;
  }
  const sc = atom._scope;
  atom._val = nextEff;
  atom._version++;
  if (atom._subs !== undefined) propagate(atom, atom._subs, sc);
  try {
    ext.onValueChange(atom, nextEff);
  } finally {
    if (sc._batchDepth === 0 && sc._qh !== undefined) flushScope(sc);
  }
}

export function foldAtomIntents<T>(ext: SharedAtomExt<T>): T {
  return reduceIntents(ext.baseVal, ext.intents);
}

function reduceIntents<T>(val: T, intents: LayerIntentRecord<T>[] | undefined): T {
  if (intents !== undefined) {
    for (let i = 0; i < intents.length; i++) {
      val = intents[i]!.updater(val);
    }
  }
  return val;
}

export function recomputeAtomEffectiveValue<T>(atom: AtomNode<T>, ext: SharedAtomExt<T>): void {
  applyAtomEffectiveValue(atom, foldAtomIntents(ext));
}

export function writeAtomBase<T>(atom: AtomNode<T>, nextBase: T): void {
  const sc = atom._scope;
  const prevD = sc._draft;
  if (prevD === undefined) {
    AtomNode.prototype.setValue.call(atom, nextBase);
    return;
  }
  sc._draft = undefined;
  try {
    AtomNode.prototype.setValue.call(atom, nextBase);
  } finally {
    sc._draft = prevD;
  }
}

export function syncRollbackEffects(atom: AtomNode<any>, prevEffVer: number): void {
  const ver = atom._version;
  for (let l = atom._subs; l !== undefined; l = l.b) {
    if ((l.s.flags & F_IS_EFFECT) !== 0 && l.v === prevEffVer) {
      l.v = ver;
    }
  }
}

export function restoreAtomBase<T>(atom: AtomNode<T>, prevBase: T, prevBaseVer: number): void {
  const ext = atom._ext as SharedAtomExt<T> | undefined;
  if (ext !== undefined) {
    const eq = atom._eq;
    const oldBase = ext.baseVal;
    const baseSame = valuesEqual(eq, oldBase, prevBase);
    if (!baseSame) {
      ext.baseVal = prevBase;
      ext.baseVer++;
    }
    recomputeAtomEffectiveValue(atom, ext);
    syncRollbackEffects(atom, prevBaseVer);
    if (!baseSame) ext.onBaseChange?.(atom, oldBase, prevBase);
    return;
  }
  const prevEff = atom._val;
  const eq = atom._eq;
  if (valuesEqual(eq, prevEff, prevBase)) {
    syncRollbackEffects(atom, prevBaseVer);
    return;
  }
  atom._val = prevBase;
  atom._version++;
  syncRollbackEffects(atom, prevBaseVer);
  const subs = atom._subs;
  if (subs !== undefined) {
    const sc = atom._scope;
    propagate(atom, subs, sc);
    if (sc._batchDepth === 0 && sc._qh !== undefined) flushScope(sc);
  }
}

export function scheduleFlushHook(scope: ScopeImpl, fn: () => void): void {
  (scope._flushHooks ??= new Set()).add(fn);
  if (scope._batchDepth === 0) flushScope(scope);
}

export function readSignalCommitted<T>(scope: ScopeImpl, sig: WritableSignal<T>): T {
  if (sig instanceof AtomNode) return getCommittedValue(sig);
  if (isDraftStoreTarget<T>(sig)) return sig._draftRead('committed');
  if (isLiftedSignal<T>(sig)) {
    return sig._readFromRoot(readSignalCommitted(scope, sig._rootSignal()));
  }
  return runUntracked(scope, () => sig.get());
}

function applySignalBase<T>(sig: WritableSignal<T>, val: T): void {
  if (sig instanceof AtomNode) {
    AtomNode.prototype.setValue.call(sig, val);
  } else if (isDraftStoreTarget<T>(sig)) {
    sig._draftCommit(val);
  } else if (sig.setValue !== undefined) {
    sig.setValue(val);
  } else {
    sig.set(typeof val === 'function' ? () => val : val);
  }
}

export function writeSignalBase<T>(scope: ScopeImpl, sig: WritableSignal<T>, val: T): void {
  const prevD = scope._draft;
  if (prevD === undefined) {
    applySignalBase(sig, val);
    return;
  }
  scope._draft = undefined;
  try {
    applySignalBase(sig, val);
  } finally {
    scope._draft = prevD;
  }
}

export function registerKeyedSignal<T>(
  scope: ScopeImpl,
  key: string,
  sig: WritableSignal<T>,
): void {
  const hyd = scope._hydrated;
  if (hyd !== undefined && hyd.has(key)) {
    const val = hyd.get(key) as T;
    hyd.delete(key);
    if (hyd.size === 0) scope._hydrated = undefined;
    const prevOrigin = scope._origin;
    scope._origin = true;
    try {
      writeSignalBase(scope, sig, val);
    } finally {
      scope._origin = prevOrigin;
    }
  }
  registerScopeKey(scope, key, sig);
}

export function resolveScope(scope?: ReactiveScope): ScopeImpl {
  return (scope as ScopeImpl | undefined) ?? (defaultScope as ScopeImpl);
}

export interface WriteCaptureFn {
  (
    target: AtomNode<any> | DraftStoreTarget<any>,
    prevBase: unknown,
    nextBase: unknown,
    prevBaseVer: number,
    key?: StoreKeyWrite,
  ): void;
  needsSnapshot?(store: DraftStoreTarget<any>): boolean;
}

export function needsSnapshot(inst: ScopeInstrumentation, store: DraftStoreTarget<any>): boolean {
  return inst.onStoreWrite !== undefined && (inst.needsSnapshot?.(store) ?? true);
}

/** Describes the coming write to key `k` of `store`, which holds `data`. */
export function describeKeyWrite(
  inst: ScopeInstrumentation,
  store: DraftStoreTarget<any>,
  data: object,
  k: string | symbol,
  had: boolean,
  prev: unknown,
  has: boolean,
  next: unknown,
): StoreKeyWrite {
  const proto: unknown = Object.getPrototypeOf(data);
  const plain = proto === null || proto === Object.prototype;
  return { k, had, prev, has, next, plain, snaps: !plain || needsSnapshot(inst, store) };
}

/** A copy of the store data with `writes` applied, or undone if `undo`. */
export function patchKeys<T extends object>(
  data: T,
  writes: readonly StoreKeyWrite[],
  undo?: boolean,
): T {
  const out: any = Object.assign(
    Object.getPrototypeOf(data) === null ? Object.create(null) : {},
    data,
  );
  for (const w of writes) {
    if (undo ? w.had : w.has) defineProp(out, w.k, undo ? w.prev : w.next);
    else delete out[w.k];
  }
  return out;
}

export interface WriteCaptureHandle {
  base: ScopeInstrumentation | undefined;
  captures: WriteCaptureFn[];
  proxy: ScopeInstrumentation;
  synced: boolean;
}

const captureSlot: unique symbol = /* @__PURE__ */ Symbol();
type CaptureScope = ScopeImpl & { [captureSlot]?: WriteCaptureHandle };

export function getBaseInstrumentation(sc: CaptureScope): ScopeInstrumentation | undefined {
  const mux = sc[captureSlot];
  return mux?.captures.length ? mux.base : sc._inst;
}

function syncProxy(mux: WriteCaptureHandle): void {
  const b = mux.base;
  const p = mux.proxy;
  p.onOptimisticLayer = b?.onOptimisticLayer;
  p.onCreate = b?.onCreate;
  p.onCompute = b?.onCompute;
  p.onFlush = b?.onFlush;
  p.onError = b?.onError;
  mux.synced = b !== undefined;
}

export function setBaseInstrumentation(
  sc: CaptureScope,
  inst: ScopeInstrumentation | undefined,
): void {
  const mux = sc[captureSlot];
  if (mux === undefined) {
    sc._inst = inst;
    return;
  }
  mux.base = inst;
  if (mux.captures.length > 0) {
    syncProxy(mux);
    sc._inst = mux.proxy;
  } else {
    sc._inst = inst;
  }
}

export function pushWriteCapture(sc: CaptureScope, capture: WriteCaptureFn): WriteCaptureHandle {
  let mux = sc[captureSlot];
  if (mux === undefined) {
    const captures: WriteCaptureFn[] = [capture];
    const m: WriteCaptureHandle = {
      base: sc._inst,
      captures,
      synced: false,
      proxy: {
        onWrite(a, p, n, v) {
          const c = captures[captures.length - 1];
          if (c !== undefined) c(a, p, n, v);
          else m.base?.onWrite?.(a, p, n, v);
        },
        onStoreWrite(s, p, n, k) {
          const c = captures[captures.length - 1];
          if (c !== undefined) c(s, p, n, -1, k);
          else m.base?.onStoreWrite?.(s, p, n, k);
        },
        needsSnapshot(s) {
          return (
            (captures[captures.length - 1]?.needsSnapshot?.(s) ?? false) ||
            (m.base !== undefined && needsSnapshot(m.base, s))
          );
        },
        onCompute: undefined,
        onFlush: undefined,
        onError: undefined,
      },
    };
    Object.defineProperty(sc, captureSlot, { value: m });
    mux = m;
  } else {
    if (mux.captures.length === 0 && sc._inst !== mux.proxy) mux.base = sc._inst;
    mux.captures.push(capture);
  }
  if (mux.captures.length === 1) {
    if (mux.base !== undefined || mux.synced) syncProxy(mux);
    sc._inst = mux.proxy;
  }
  return mux;
}

export function popWriteCapture(
  sc: ScopeImpl,
  mux: WriteCaptureHandle,
  capture: WriteCaptureFn,
): void {
  const caps = mux.captures;
  const idx = caps.lastIndexOf(capture);
  if (idx >= 0) caps.splice(idx, 1);
  if (caps.length === 0) sc._inst = mux.base;
}

export function shouldForwardCapturedWrite(mux: WriteCaptureHandle, prevBaseVer: number): boolean {
  return (
    mux.captures.length > 1 ||
    (prevBaseVer < 0 ? mux.base?.onStoreWrite : mux.base?.onWrite) !== undefined
  );
}

export function emitCapturedWrite(
  mux: WriteCaptureHandle,
  target: AtomNode<any> | DraftStoreTarget<any>,
  prevBase: unknown,
  nextBase: unknown,
  prevBaseVer: number,
  key?: StoreKeyWrite,
): void {
  const c = mux.captures[mux.captures.length - 1];
  if (c !== undefined) c(target, prevBase, nextBase, prevBaseVer, key);
  else if (prevBaseVer < 0)
    mux.base?.onStoreWrite?.(target as DraftStoreTarget<any>, prevBase, nextBase, key);
  else mux.base?.onWrite?.(target as AtomNode<any>, prevBase, nextBase, prevBaseVer);
}
