import type { ComputedNode } from './computed.ts';
import {
  F_DIRTY,
  F_DISPOSED,
  F_ERROR,
  F_EXTERNAL,
  F_HAS_HOOKS,
  F_HAS_VALUE,
  F_IS_ATOM,
  F_IS_COMPUTED,
  F_IS_EFFECT,
  F_MUTABLE,
  F_PENDING,
  F_QUEUED,
  F_RETRY,
  F_UNWATCHED,
  F_WATCHING,
} from './flags.ts';
import { isNotReady } from './not_ready.ts';
import type { OwnerNode } from './owner.ts';
import type {
  Atom,
  AtomOptions,
  ChildScopeOptions,
  CleanupFn,
  ComputedOptions,
  EqualityFn,
  ReactiveScope,
  ReadableSignal,
  ScopeMode,
  ScopeOptions,
  Subscriber,
  Unsubscribe,
  UnwatchedHook,
  WatchedHook,
  WritableSignal,
} from './types.ts';

export type DepNode = AtomNode<any> | ComputedNode<any>;
export type SubNode = ComputedNode<any> | EffectNode;

export interface Link {
  d: DepNode;
  s: SubNode;
  v: number;
  p: Link | undefined;
  n: Link | undefined;
  a: Link | undefined;
  b: Link | undefined;
}

export interface EffectNode {
  _scope: ScopeImpl;
  flags: number;
  _f: Subscriber<any>;
  _d: Link;
  _q: EffectNode | undefined;
  _ep: EffectNode | undefined;
  _en: EffectNode | undefined;
}

export interface AtomExtSlot<T = any> {
  baseVal: T;
  baseVer: number;
  intents: unknown[] | undefined;
  onValueChange: ((atom: AtomNode<T>, nextVal: T) => void) | undefined;
  write(atom: AtomNode<T>, next: T | ((prev: T) => T)): void;
}

export interface DraftStoreTarget<T = any> {
  readonly _dep: AtomNode<number>;
  _draftRead(base: 'committed' | 'effective'): T;
  _draftVersion(base: 'committed' | 'effective'): number;
  _draftCommit(next: T): void;
  _applyFields?(fields?: Record<string, unknown>, deletes?: readonly string[]): void;
}

export interface DraftInterceptor {
  readAtom<T>(atom: AtomNode<T>): T;
  writeAtom<T>(atom: AtomNode<T>, next: T | ((prev: T) => T), raw?: boolean): void;
  readComputed<T>(comp: ComputedNode<T>): T;
  readStore<T>(store: DraftStoreTarget<T>): T;
  writeStore<T>(store: DraftStoreTarget<T>, next: T | ((prev: T) => T), raw?: boolean): void;
  readKey(store: DraftStoreTarget, key: string | symbol): unknown;
  writeKey(store: DraftStoreTarget, key: string | symbol, val: unknown, isDel?: boolean): void;
}

/** A committed write to one key of a store. */
export interface StoreKeyWrite {
  readonly k: string | symbol;
  readonly had: boolean;
  readonly prev: unknown;
  /** False if the key was deleted. */
  readonly has: boolean;
  readonly next: unknown;
  /** The store held a plain record, so the rest of it did not change. */
  readonly plain: boolean;
  /** Whether the store took a snapshot before the write. */
  readonly snaps: boolean;
}

export interface ScopeInstrumentation {
  onCreate?: (node: DepNode, label?: string) => void;
  onWrite?: (
    atom: AtomNode<any>,
    prevBase: unknown,
    nextBase: unknown,
    prevBaseVer: number,
  ) => void;
  onOptimisticLayer?: (
    phase: 'create' | 'update' | 'revert' | 'settle' | 'error',
    layerId: number,
    target?: AtomNode<any>,
  ) => void;
  /** A write with a `key` has no snapshots of the store unless an observer needs them. */
  onStoreWrite?: (
    store: DraftStoreTarget<any>,
    prevBase: unknown,
    nextBase: unknown,
    key?: StoreKeyWrite,
  ) => void;
  /** Asked before a write to one key, as a snapshot costs a copy of the store. Default: true. */
  needsSnapshot?: (store: DraftStoreTarget<any>) => boolean;
  onCompute?: (comp: ComputedNode<any>, changed: boolean, durationMs: number) => void;
  onFlush?: (effectCount: number) => void;
  onError?: (err: unknown, source: 'compute' | 'effect' | 'flushHook') => void;
}

type HookEntry = [WatchedHook[], UnwatchedHook[], CleanupFn[]];

const F_ATOM_INIT = F_IS_ATOM | F_MUTABLE | F_HAS_VALUE;
const F_PULL_MASK = F_DIRTY | F_PENDING | F_ERROR;

export const noop: () => void = (): void => {};
export const NO_ERR: Record<string, never> = {};

let _syncEvalScope: ScopeImpl | undefined;
let _makeFallbackComputed: ((scope: ScopeImpl, fn: () => any) => DepNode) | undefined;

export function registerComputedFallback(
  factory: (scope: ScopeImpl, fn: () => any) => DepNode,
): void {
  _makeFallbackComputed = factory;
}

export function getSyncEvalScope(): ScopeImpl | undefined {
  return _syncEvalScope;
}

export function setSyncEvalScope(scope: ScopeImpl | undefined): void {
  _syncEvalScope = scope;
}

export function mkLink(d: DepNode, s: SubNode, v: number, p?: Link, n?: Link): Link {
  return { d, s, v, p, n, a: undefined, b: undefined };
}

function addHook(dep: DepNode, fn: WatchedHook | UnwatchedHook, idx: 0 | 1): Unsubscribe {
  const hk = (dep._scope._hk ??= new WeakMap());
  let e = hk.get(dep);
  if (!e) hk.set(dep, (e = [[], [], []]));
  const arr = e[idx] as (WatchedHook | UnwatchedHook)[];
  const registration = () => fn();
  arr.push(registration);
  dep.flags |= F_HAS_HOOKS;
  return () => {
    const i = arr.indexOf(registration);
    if (i < 0) return;
    arr.splice(i, 1);
    if (!e[0].length && !e[1].length && !e[2].length) {
      hk.delete(dep);
      dep.flags &= ~F_HAS_HOOKS;
    }
  };
}

function fireHooks(dep: DepNode, idx: 0 | 1): unknown {
  const e = dep._scope._hk?.get(dep);
  if (!e) return NO_ERR;
  let firstError: unknown = NO_ERR;
  runUntracked(dep._scope, () => {
    if (idx) {
      for (const stop of [...e[2].splice(0), ...e[1]]) {
        try {
          stop();
        } catch (err) {
          if (firstError === NO_ERR) firstError = err;
        }
      }
    } else {
      for (const w of e[0].slice()) {
        const r = w();
        if (typeof r === 'function') e[2].push(r);
      }
    }
  });
  return firstError;
}

export function linkSub(link: Link): void {
  const dep = link.d;
  const prev = dep._st;
  link.a = prev;
  link.b = undefined;
  dep._st = link;
  if (prev !== undefined) {
    prev.b = link;
    return;
  }
  dep._subs = link;
  const df = dep.flags;
  if ((df & F_WATCHING) !== 0) return;
  dep.flags = (df & ~F_UNWATCHED) | F_WATCHING;
  if ((df & (F_HAS_HOOKS | F_UNWATCHED)) === 0) return;
  try {
    if ((df & F_HAS_HOOKS) !== 0) fireHooks(dep, 0);
    if ((df & F_UNWATCHED) !== 0 && dep._subs !== undefined) {
      const comp = dep as ComputedNode<any>;
      comp._r = undefined;
      for (let l = comp._deps; l !== undefined; l = l.n) {
        if (l.a === undefined && l.d._subs !== l) linkSub(l);
        if (l.d._version !== l.v) comp.flags |= F_DIRTY;
        else if ((l.d.flags & (F_DIRTY | F_PENDING)) !== 0 && (l.d.flags & F_RETRY) === 0) {
          comp.flags |= F_PENDING;
        }
      }
    }
  } catch (err) {
    unlinkSub(link, true);
    throw err;
  }
}

export function unlinkSub(link: Link, rollingBack = false): void {
  const dep = link.d;
  const prev = link.a;
  const next = link.b;
  if (prev === undefined && dep._subs !== link) return;
  link.a = link.b = undefined;
  if (next !== undefined) next.a = prev;
  else dep._st = prev;
  if (prev !== undefined) {
    prev.b = next;
  } else if ((dep._subs = next) === undefined) {
    if ((dep.flags & (F_IS_COMPUTED | F_HAS_HOOKS)) === 0) dep.flags &= ~F_WATCHING;
    else unwatch(dep, rollingBack);
  }
}

function unwatch(dep: DepNode, rollingBack: boolean): void {
  const df = dep.flags;
  let firstErr: unknown = NO_ERR;
  if (df & F_IS_COMPUTED) {
    const comp = dep as ComputedNode<any>;
    dep.flags = (df & ~(F_WATCHING | F_PENDING)) | F_UNWATCHED;
    comp._r = undefined;
    for (let l = comp._deps; l; l = l.n) {
      try {
        unlinkSub(l, rollingBack);
      } catch (err) {
        if (firstErr === NO_ERR) firstErr = err;
      }
    }
  } else {
    dep.flags = df & ~F_WATCHING;
  }
  if (df & F_HAS_HOOKS) {
    const e = fireHooks(dep, 1);
    if (firstErr === NO_ERR) firstErr = e;
  }
  if (!rollingBack && firstErr !== NO_ERR) throw firstErr;
}

export function propagate(_source: DepNode, e: Link, scope: ScopeImpl): void {
  let stk: Link[] | undefined;
  let base = 0;
  let errStamp = 0;

  for (let top: Link | undefined = e; top !== undefined; top = top.b) {
    const sub = top.s;
    const f = sub.flags;

    if ((f & F_IS_EFFECT) !== 0) {
      if ((f & (F_QUEUED | F_DISPOSED)) === 0) {
        sub.flags = f | F_QUEUED;
        const eff = sub as EffectNode;
        if (scope._qt !== undefined) scope._qt._q = eff;
        else scope._qh = eff;
        scope._qt = eff;
      }
      continue;
    }

    const comp = sub as ComputedNode<any>;
    let child: Link | undefined;
    if ((f & (F_DIRTY | F_PENDING | F_RETRY)) === 0) {
      sub.flags = f | F_DIRTY;
      if (errStamp !== 0) comp._m = errStamp;
      child = comp._subs;
    } else {
      if ((f & F_RETRY) !== 0 && errStamp === 0) errStamp = ++scope._c;
      const clean = (f & (F_DIRTY | F_PENDING)) === 0 || (errStamp !== 0 && comp._m !== errStamp);
      if (errStamp !== 0) comp._m = errStamp;
      if (clean || (f & F_PENDING) !== 0) {
        sub.flags = (f & ~(F_PENDING | F_RETRY)) | F_DIRTY;
      }
      if (clean) child = comp._subs;
    }

    if (child === undefined) continue;

    let cur: Link = child;
    for (;;) {
      const csub = cur.s;
      const cf = csub.flags;

      if ((cf & (F_IS_EFFECT | F_DIRTY | F_PENDING | F_RETRY)) === 0) {
        csub.flags = cf | F_PENDING;
        const ccomp = csub as ComputedNode<any>;
        if (errStamp !== 0) ccomp._m = errStamp;
        const nextChild = ccomp._subs;
        if (nextChild !== undefined) {
          if (cur.b !== undefined) {
            if (stk === undefined) {
              stk = scope._stk;
              base = stk.length;
            }
            stk.push(cur.b);
          }
          cur = nextChild;
          continue;
        }
      } else if ((cf & F_IS_EFFECT) !== 0) {
        if ((cf & (F_QUEUED | F_DISPOSED)) === 0) {
          csub.flags = cf | F_QUEUED;
          const eff = csub as EffectNode;
          if (scope._qt !== undefined) scope._qt._q = eff;
          else scope._qh = eff;
          scope._qt = eff;
        }
      } else if (errStamp !== 0 || (cf & F_RETRY) !== 0) {
        const ccomp = csub as ComputedNode<any>;
        if (errStamp === 0) errStamp = ++scope._c;
        if (ccomp._m !== errStamp) {
          ccomp._m = errStamp;
          csub.flags = (cf & ~(F_PENDING | F_RETRY)) | ((cf & F_DIRTY) !== 0 ? F_DIRTY : F_PENDING);
          const nextChild = ccomp._subs;
          if (nextChild !== undefined) {
            if (cur.b !== undefined) {
              if (stk === undefined) {
                stk = scope._stk;
                base = stk.length;
              }
              stk.push(cur.b);
            }
            cur = nextChild;
            continue;
          }
        }
      }

      if (cur.b !== undefined) cur = cur.b;
      else if (stk !== undefined && stk.length > base) cur = stk.pop()!;
      else break;
    }
  }
}

function drainHooks(scope: ScopeImpl, hooks: Set<() => void>): void {
  try {
    for (const fn of hooks) {
      hooks.delete(fn);
      fn();
    }
    if (hooks.size === 0 && scope._flushHooks === hooks) scope._flushHooks = undefined;
  } catch (err) {
    if (hooks.size === 0 && scope._flushHooks === hooks) scope._flushHooks = undefined;
    scope._lastHookErr = err;
    throw err;
  }
}

// Zero-try happy-path drain for V8 TurboFan inlining (recovers ~20-25ns on B1)
function _drain(scope: ScopeImpl): number {
  let count = 0;
  for (;;) {
    const hooks = scope._flushHooks;
    if (hooks !== undefined) {
      if (hooks.size > 0) {
        drainHooks(scope, hooks);
        continue;
      }
      scope._flushHooks = undefined;
    }
    const eff = scope._qh;
    if (eff === undefined) return count;
    const next = eff._q;
    eff._q = undefined;
    if ((scope._qh = next) === undefined) scope._qt = undefined;
    if (((eff.flags &= ~F_QUEUED) & F_DISPOSED) === 0) {
      const link = eff._d;
      const tgt = link.d;
      const tf = tgt.flags;
      if ((tf & F_PULL_MASK) !== 0) (tgt as ComputedNode<any>)._pull(tf, scope);
      if ((eff.flags & F_DISPOSED) === 0 && link.v !== tgt._version) {
        link.v = tgt._version;
        count++;
        eff._f(tgt._val);
      }
    }
  }
}

function _flushFast(scope: ScopeImpl): number {
  const eff = scope._qh;
  if (eff !== undefined && eff._q === undefined && scope._flushHooks === undefined) {
    scope._qh = scope._qt = undefined;
    let count = 0;
    if (((eff.flags &= ~F_QUEUED) & F_DISPOSED) === 0) {
      const link = eff._d;
      const tgt = link.d;
      const tf = tgt.flags;
      if ((tf & F_PULL_MASK) !== 0) (tgt as ComputedNode<any>)._pull(tf, scope);
      if ((eff.flags & F_DISPOSED) === 0 && link.v !== tgt._version) {
        link.v = tgt._version;
        count = 1;
        eff._f(tgt._val);
      }
    }
    if (scope._qh === undefined && scope._flushHooks === undefined) return count;
    return count + _drain(scope);
  }
  return _drain(scope);
}

export function safeOnError(
  scope: ScopeImpl,
  err: unknown,
  source: 'compute' | 'effect' | 'flushHook',
): void {
  const onError = scope._inst?.onError;
  if (onError === undefined || isNotReady(err)) return;
  try {
    onError(err, source);
  } catch {
    // Keep error recovery and sibling draining intact if an error reporter throws.
  }
}

function reportDrainErr(scope: ScopeImpl, err: unknown): void {
  const isHook = scope._lastHookErr === err;
  // Computeds report their own failures, before the error reaches a subscriber.
  if (scope._lastComputeErr !== err) safeOnError(scope, err, isHook ? 'flushHook' : 'effect');
  scope._lastComputeErr = scope._lastHookErr = NO_ERR;
}

function _drainErr(scope: ScopeImpl, firstErr: unknown): number {
  reportDrainErr(scope, firstErr);
  let count = 0;
  while (scope._qh || scope._flushHooks?.size) {
    try {
      count += _drain(scope);
    } catch (e) {
      reportDrainErr(scope, e);
    }
  }
  return count;
}

function flushScopeNow(scope: ScopeImpl): void {
  scope._batchDepth++;
  const prevSub = scope._sub;
  scope._sub = undefined;
  scope._lastComputeErr = NO_ERR;
  let count = 0;
  try {
    count = _flushFast(scope);
  } catch (err) {
    count += _drainErr(scope, err);
    throw err;
  } finally {
    scope._sub = prevSub;
    scope._batchDepth--;
    const inst = scope._inst;
    if (inst !== undefined && inst.onFlush !== undefined) inst.onFlush(count);
  }
}

function scheduleFlush(scope: ScopeImpl): void {
  if (scope._schedPending) return;
  scope._schedPending = true;
  try {
    scope._sched!(() => {
      scope._schedPending = false;
      if (
        !scope._disposed &&
        scope._batchDepth === 0 &&
        (scope._qh !== undefined || (scope._flushHooks !== undefined && scope._flushHooks.size > 0))
      ) {
        flushScopeNow(scope);
      }
    });
  } catch (err) {
    scope._schedPending = false;
    throw err;
  }
}

export function flushScope(scope: ScopeImpl): void {
  if (scope._sched !== undefined) {
    scheduleFlush(scope);
    return;
  }
  flushScopeNow(scope);
}

export function emitAtom<T>(node: AtomNode<T>, val: T): void {
  node._val = val;
  node._version++;
  const subs = node._subs;
  if (subs !== undefined) {
    const sc = node._scope;
    propagate(node, subs, sc);
    if (sc._batchDepth === 0 && sc._qh !== undefined) flushScope(sc);
  }
}

function setAtomSlow<T>(node: AtomNode<T>, next: T | ((prev: T) => T), raw: boolean): void {
  const sc = node._scope;
  if (sc._draft) sc._draft.writeAtom(node, next, raw);
  else node._ext!.write(node, raw ? () => next as T : next);
}

function setAtom<T>(node: AtomNode<T>, next: T | ((prev: T) => T), raw: boolean): void {
  const sc = node._scope;
  if (sc._draft !== undefined || node._ext !== undefined) {
    setAtomSlow(node, next, raw);
    return;
  }
  const prev = node._val;
  const val = !raw && typeof next === 'function' ? (next as (p: T) => T)(prev) : (next as T);
  const eq = node._eq;
  if (eq !== undefined ? eq(prev, val) : Object.is(prev, val)) return;
  const prevVer = node._version;
  node._val = val;
  node._version = prevVer + 1;
  const subs = node._subs;
  if (subs !== undefined) propagate(node, subs, sc);
  const inst = sc._inst;
  if (inst !== undefined && inst.onWrite !== undefined) inst.onWrite(node, prev, val, prevVer);
  if (sc._batchDepth === 0 && sc._qh !== undefined) flushScope(sc);
}

export function runUntracked<R>(scope: ScopeImpl, fn: () => R): R {
  const prev = scope._sub;
  scope._sub = undefined;
  try {
    return fn();
  } finally {
    scope._sub = prev;
  }
}

export function runBatch<R>(scope: ScopeImpl, fn: () => R): R {
  scope._batchDepth++;
  try {
    return fn();
  } finally {
    if (!--scope._batchDepth && (scope._qh || scope._flushHooks?.size)) flushScope(scope);
  }
}

function linkEffect(sc: ScopeImpl, eff: EffectNode): void {
  const head = sc._eh;
  eff._en = head;
  eff._ep = undefined;
  if (head) head._ep = eff;
  sc._eh = eff;
}

function unlinkEffect(sc: ScopeImpl, eff: EffectNode): void {
  const prev = eff._ep;
  const next = eff._en;
  eff._ep = eff._en = undefined;
  if (prev) prev._en = next;
  else if (sc._eh === eff) sc._eh = next;
  if (next) next._ep = prev;
}

export function registerScopeCleanup(sc: ScopeImpl, fn: CleanupFn): Unsubscribe {
  if (sc._disposed) return noop;
  const set = (sc._cleanups ??= new Set());
  set.add(fn);
  return () => {
    set.delete(fn);
  };
}

export function registerScopeKey(sc: ScopeImpl, key: string, signal: WritableSignal<any>): void {
  if (sc._disposed) return;
  const keyed: KeyedSignals = (sc._keyed ??= new Map());
  keyed.reverse?.add(key, signal);
  keyed.set(key, signal);
}

/** Ends a subscription, or an `own()` cleanup, which has no link. */
export function endSub(eff: EffectNode, owner?: OwnerNode): void {
  if ((eff.flags & F_DISPOSED) !== 0) return;
  const end = eff._f;
  eff.flags |= F_DISPOSED;
  eff._f = noop;
  owner?._drop(eff);
  if (eff._d === undefined) end(0);
  else {
    unlinkEffect(eff._scope, eff);
    unlinkSub(eff._d);
  }
}

function hold(eff: EffectNode, owner: OwnerNode | undefined): Unsubscribe {
  const stop = (): void => endSub(eff, owner);
  owner?._add(eff, stop);
  return stop;
}

/** Runs `fn` once: when the current owner ends, or earlier through the returned function. */
export function own(sc: ScopeImpl, fn: CleanupFn): Unsubscribe {
  return hold({ flags: 0, _f: fn } as unknown as EffectNode, sc._owner);
}

// Not a runUntracked() closure: that would cost every subscribe a heap context.
function pullUntracked(sc: ScopeImpl, node: ComputedNode<any>): void {
  const prev = sc._sub;
  sc._sub = undefined;
  try {
    node._pull(node.flags, sc);
  } finally {
    sc._sub = prev;
  }
}

export function subscribeDep<T>(
  sc: ScopeImpl,
  target: DepNode,
  listener: Subscriber<T>,
  registerOwner = true,
): Unsubscribe {
  if (sc._batchDepth < 0) return noop;

  if ((target.flags & (F_PULL_MASK | F_UNWATCHED)) !== 0) {
    // Nothing links a failed subscribe to the graph, so each attempt re-runs the failed chain.
    for (let n: any = target; n !== undefined && (n.flags & F_ERROR) !== 0; n = n._u?.d) {
      n.flags |= F_DIRTY | F_RETRY;
    }
    pullUntracked(sc, target as ComputedNode<T>);
  }

  const eff: EffectNode = {
    _scope: sc,
    flags: F_IS_EFFECT,
    _f: noop,
    _d: undefined as unknown as Link,
    _q: undefined,
    _ep: undefined,
    _en: undefined,
  };
  const link = mkLink(target, eff, target._version);
  eff._d = link;
  linkSub(link);

  try {
    if ((target.flags & F_PULL_MASK) !== 0) pullUntracked(sc, target as ComputedNode<T>);
  } catch (err) {
    eff.flags |= F_DISPOSED;
    unlinkSub(link, true);
    throw err;
  }
  link.v = target._version;
  eff._f = listener;

  linkEffect(sc, eff);
  const stop = hold(eff, registerOwner ? sc._owner : undefined);
  if (!sc._disposed) return stop;
  stop();
  return noop;
}

export abstract class BaseNode<T = any> {
  abstract get(): T;
  declare _scope: ScopeImpl;
  declare flags: number;
  declare _version: number;
  declare _m: number;
  declare _val: T;
  declare _eq: EqualityFn<T> | undefined;
  declare _subs: Link | undefined;
  declare _st: Link | undefined;

  constructor(scope: ScopeImpl, flags: number, val: T, options?: ComputedOptions<T>) {
    this._scope = scope;
    this.flags = flags;
    this._version = 0;
    this._m = 0;
    this._val = val;
    this._eq = undefined;
    this._subs = undefined;
    this._st = undefined;
    scope._inst?.onCreate?.(this as unknown as DepNode, options?.label);
    if (options) {
      this._eq = options.equals;
      if (options.onWatched) addHook(this as unknown as DepNode, options.onWatched, 0);
      if (options.onUnwatched) addHook(this as unknown as DepNode, options.onUnwatched, 1);
    }
  }

  peek(): T {
    const sc = this._scope;
    const prev = sc._sub;
    sc._sub = undefined;
    try {
      return this.get();
    } finally {
      sc._sub = prev;
    }
  }

  subscribe(listener: Subscriber<T>): Unsubscribe {
    return subscribeDep(this._scope, this as unknown as DepNode, listener);
  }
}

export class AtomNode<T = any> extends BaseNode<T> implements Atom<T> {
  declare _ext: AtomExtSlot<T> | undefined;

  constructor(scope: ScopeImpl, initial: T, options?: AtomOptions<T>) {
    super(scope, F_ATOM_INIT, initial, options);
    this._ext = undefined;
  }

  get(): T {
    const sc = this._scope;
    if (sc._draft) return sc._draft.readAtom(this);
    if (sc._sub) sc._sub._linkDep(this);
    return this._val;
  }

  override peek(): T {
    if ((this.flags & F_EXTERNAL) === 0) {
      const sc = this._scope;
      return sc._draft !== undefined ? sc._draft.readAtom(this) : this._val;
    }
    const sc = this._scope;
    const prev = sc._sub;
    sc._sub = undefined;
    try {
      return this.get();
    } finally {
      sc._sub = prev;
    }
  }

  set(next: T | ((prev: T) => T)): void {
    const sc = this._scope;
    if (
      sc._draft === undefined &&
      this._ext === undefined &&
      this._eq === undefined &&
      sc._inst === undefined
    ) {
      const prev = this._val;
      const val = typeof next === 'function' ? (next as (p: T) => T)(prev) : next;
      if (Object.is(prev, val)) return;
      this._val = val;
      this._version++;
      const subs = this._subs;
      if (subs !== undefined) {
        propagate(this, subs, sc);
        if (sc._batchDepth === 0 && sc._qh !== undefined) flushScope(sc);
      }
      return;
    }
    setAtom(this, next, false);
  }

  setValue(value: T): void {
    const sc = this._scope;
    if (
      sc._draft === undefined &&
      this._ext === undefined &&
      this._eq === undefined &&
      sc._inst === undefined
    ) {
      if (Object.is(this._val, value)) return;
      this._val = value;
      this._version++;
      const subs = this._subs;
      if (subs !== undefined) {
        propagate(this, subs, sc);
        if (sc._batchDepth === 0 && sc._qh !== undefined) flushScope(sc);
      }
      return;
    }
    setAtom(this, value, true);
  }
}

export function isDepNode(sig: unknown): sig is DepNode {
  return sig instanceof BaseNode;
}

export function resolveDepNode(sig: unknown): DepNode | undefined {
  if (sig instanceof BaseNode) return sig as DepNode;
  const dep = sig != null ? (sig as { _dep?: unknown })._dep : undefined;
  return dep instanceof BaseNode ? (dep as DepNode) : undefined;
}

interface KeyedSignals extends Map<string, WritableSignal<any>> {
  /** Index kept by the protocol module, told of a key before it is set. */
  reverse?: { add(key: string, signal: WritableSignal<any>): void };
}

export class ScopeImpl implements ReactiveScope {
  declare readonly mode: ScopeMode;
  declare _disposed: boolean;
  declare _batchDepth: number;
  declare _c: number;
  declare _ep: number;
  declare _stk: Link[];
  declare _sub: ComputedNode<any> | undefined;
  declare _qh: EffectNode | undefined;
  declare _qt: EffectNode | undefined;
  declare _eh: EffectNode | undefined;
  declare _hk: WeakMap<DepNode, HookEntry> | undefined;
  declare _draft: DraftInterceptor | undefined;
  declare _flushHooks: Set<() => void> | undefined;
  declare _cleanups: Set<CleanupFn> | undefined;
  declare _keyed: KeyedSignals | undefined;
  declare _hydrated: Map<string, unknown> | undefined;
  declare _tombstones: Set<string> | undefined;
  /**
   * Who makes the current writes: a sync session or bridge, or `true` while hydrating, which no
   * session may send. Undefined for local writes.
   */
  declare _origin: object | true | undefined;
  /** `_origin` at the commit of the collection change being delivered, if any. */
  declare _changeOrigin?: object | true | undefined;
  declare _hasExt: boolean;
  declare _inst: ScopeInstrumentation | undefined;
  declare _sched: ((flush: () => void) => void) | undefined;
  declare _schedPending: boolean;
  declare _owner: OwnerNode | undefined;
  declare _parent: ScopeImpl | undefined;
  declare _lastHookErr: unknown;
  declare _lastComputeErr: unknown;

  constructor(options?: ScopeOptions) {
    const isSsr = options?.mode === 'ssr';
    this.mode = isSsr ? 'ssr' : 'client';
    this._disposed = false;
    this._batchDepth = isSsr ? -(1 << 29) : 0;
    this._c = 0;
    this._ep = 0;
    this._stk = [];
    this._sub = undefined;
    this._qh = undefined;
    this._qt = undefined;
    this._eh = undefined;
    this._hk = undefined;
    this._draft = undefined;
    this._flushHooks = undefined;
    this._cleanups = undefined;
    this._keyed = undefined;
    this._hydrated = undefined;
    this._tombstones = undefined;
    this._origin = undefined;
    this._hasExt = false;
    this._inst = undefined;
    const sched = options?.scheduler;
    this._sched =
      sched === 'microtask'
        ? (fn) => {
            queueMicrotask(fn);
          }
        : typeof sched === 'function'
          ? sched
          : undefined;
    this._schedPending = false;
    this._owner = undefined;
    this._parent = undefined;
    this._lastHookErr = NO_ERR;
    this._lastComputeErr = NO_ERR;
  }

  get disposed(): boolean {
    return this._disposed;
  }
}

/* @__NO_SIDE_EFFECTS__ */
export function createAtom<T>(scope: ScopeImpl, initial: T, options?: AtomOptions<T>): AtomNode<T> {
  let val = initial;
  const key = options?.key;
  if (key !== undefined) {
    const hyd = scope._hydrated;
    if (hyd?.has(key)) {
      val = hyd.get(key) as T;
      hyd.delete(key);
      if (!hyd.size) scope._hydrated = undefined;
    }
  }
  const node = new AtomNode<T>(scope, val, options);
  if (key !== undefined) registerScopeKey(scope, key, node);
  return node;
}

/* @__NO_SIDE_EFFECTS__ */
export function createScope(options?: ScopeOptions): ReactiveScope {
  return new ScopeImpl(options);
}

/** Create an isolated scope whose lifetime is bounded by its parent, unless `detached`. */
export function createChildScope(
  parent: ReactiveScope,
  options?: ChildScopeOptions,
): ReactiveScope {
  if (parent.disposed) throw new Error('Parent scope disposed');
  const child = new ScopeImpl({
    mode: options?.mode ?? parent.mode,
    scheduler: options?.scheduler,
  });
  child._parent = parent as ScopeImpl;
  if (options?.scheduler === undefined) {
    child._sched = (parent as ScopeImpl)._sched;
  }
  if (!options?.detached) {
    const detach = registerScopeCleanup(parent as ScopeImpl, () => disposeScope(child));
    registerScopeCleanup(child, detach);
  }
  return child;
}

export function disposeScope(scope: ReactiveScope): void {
  const sc = scope as ScopeImpl;
  if (sc._disposed) return;
  sc._disposed = true;
  sc._batchDepth = -(1 << 29);
  sc._qh = sc._qt = undefined;
  sc._schedPending = false;
  sc._owner = undefined;
  sc._flushHooks?.clear();
  sc._flushHooks = undefined;

  let firstErr: unknown = NO_ERR;
  const cleanups = sc._cleanups;
  sc._cleanups = undefined;
  if (cleanups) {
    const list = Array.from(cleanups);
    for (let i = list.length - 1; i >= 0; i--) {
      try {
        list[i]!();
      } catch (err) {
        if (firstErr === NO_ERR) firstErr = err;
      }
    }
  }
  while (sc._eh) {
    const eff = sc._eh;
    unlinkEffect(sc, eff);
    if (!(eff.flags & F_DISPOSED)) {
      eff.flags |= F_DISPOSED;
      eff._f = noop;
      try {
        unlinkSub(eff._d);
      } catch (err) {
        if (firstErr === NO_ERR) firstErr = err;
      }
    }
  }
  sc._keyed?.clear();
  sc._keyed = undefined;
  sc._hydrated?.clear();
  sc._hydrated = undefined;
  sc._tombstones?.clear();
  sc._tombstones = undefined;
  sc._inst = undefined;
  sc._draft = undefined;
  sc._parent = undefined;
  if (firstErr !== NO_ERR) throw firstErr;
}

export function onScopeDispose(fn: CleanupFn, scope?: ReactiveScope): Unsubscribe {
  const sc = (scope as ScopeImpl | undefined) ?? _defaultScope;
  if (sc._disposed) {
    runUntracked(sc, fn);
    return noop;
  }
  return registerScopeCleanup(sc, fn);
}

const _defaultScope = /* @__PURE__ */ new ScopeImpl();
export const defaultScope: ReactiveScope = _defaultScope;

/* @__NO_SIDE_EFFECTS__ */
export function atom<T>(initial: T, options?: AtomOptions<T> & { scope?: ReactiveScope }): Atom<T> {
  return createAtom((options?.scope as ScopeImpl | undefined) ?? _defaultScope, initial, options);
}

export function batch<R>(fn: () => R, scope?: ReactiveScope): R {
  return runBatch((scope as ScopeImpl | undefined) ?? _defaultScope, fn);
}

export function untracked<R>(fn: () => R, scope?: ReactiveScope): R {
  return runUntracked(
    scope !== undefined ? (scope as ScopeImpl) : (_syncEvalScope ?? _defaultScope),
    fn,
  );
}

export function flush(scope?: ReactiveScope): void {
  const sc = (scope as ScopeImpl | undefined) ?? _defaultScope;
  if (sc._disposed || sc._batchDepth !== 0) return;
  sc._schedPending = false;
  if (sc._qh !== undefined || (sc._flushHooks !== undefined && sc._flushHooks.size > 0)) {
    flushScopeNow(sc);
  }
}

export function onWatched(sig: ReadableSignal<any>, listener: WatchedHook): Unsubscribe {
  const dep = resolveDepNode(sig);
  return dep !== undefined ? addHook(dep, listener, 0) : noop;
}

export function onUnwatched(sig: ReadableSignal<any>, listener: UnwatchedHook): Unsubscribe {
  const dep = resolveDepNode(sig);
  return dep !== undefined ? addHook(dep, listener, 1) : noop;
}

export function subscribe<T>(
  sig: ReadableSignal<T>,
  listener: Subscriber<T>,
  scope?: ReactiveScope,
): Unsubscribe {
  const ownerScope = scope as ScopeImpl | undefined;
  if (ownerScope !== undefined && ownerScope._batchDepth < 0) return noop;
  const source = resolveDepNode(sig)?._scope ?? ownerScope ?? _defaultScope;
  if (source._batchDepth < 0) return noop;
  const registerSourceOwner = ownerScope === undefined || source === ownerScope;
  let stop: Unsubscribe;
  if (sig instanceof BaseNode) {
    stop = subscribeDep(source, sig as DepNode, listener, registerSourceOwner);
  } else if (typeof (sig as { subscribe?: unknown }).subscribe === 'function') {
    let ready = false;
    const prevSrcOwner = source._owner;
    if (!registerSourceOwner) source._owner = undefined;
    try {
      stop = (sig as unknown as { subscribe(l: Subscriber<T>): Unsubscribe }).subscribe((v) => {
        if (ready) listener(v);
      });
      ready = true;
    } finally {
      source._owner = prevSrcOwner;
    }
  } else {
    if (_makeFallbackComputed === undefined) {
      throw new Error('subscribe() requires computed() for get-only signals');
    }
    stop = subscribeDep(
      source,
      _makeFallbackComputed(source, () => sig.get()),
      listener,
      registerSourceOwner,
    );
  }
  if (registerSourceOwner || stop === noop) return stop;
  // An explicitly owned cross-scope subscription ends with either graph or ownerScope's owner.
  if (ownerScope._disposed || ownerScope._owner?.disposed) {
    runUntracked(ownerScope, stop);
    return noop;
  }
  const detach = own(ownerScope, () => {
    unlinkOwner();
    unlinkSource();
    stop();
  });
  const unlinkOwner = registerScopeCleanup(ownerScope, detach);
  const unlinkSource = registerScopeCleanup(source, detach);
  return detach;
}
