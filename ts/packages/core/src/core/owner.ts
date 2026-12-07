import {
  ScopeImpl,
  defaultScope,
  getSyncEvalScope,
  noop,
  registerScopeCleanup,
  runUntracked,
} from './scope.ts';
import type { CleanupFn, ReactiveScope, Unsubscribe } from './types.ts';

export interface Owner {
  readonly scope: ReactiveScope;
  readonly disposed: boolean;
}

export interface OwnerNode extends Owner {
  readonly scope: ScopeImpl;
  disposed: boolean;
  readonly _p: OwnerNode | undefined;
  _ch: OwnerNode[] | undefined;
  _cl: CleanupFn[] | undefined;
  _eh: ((err: unknown) => void)[] | undefined;
  _od: CleanupFn | undefined;
}

const NO_ERR = {};
let _activeOwnerScope: ScopeImpl | undefined;

export function runDetached<R>(scope: ScopeImpl, fn: () => R): R {
  const prevOwner = scope._owner;
  const prevActive = _activeOwnerScope;
  scope._owner = undefined;
  _activeOwnerScope = undefined;
  try {
    return runUntracked(scope, fn);
  } finally {
    scope._owner = prevOwner;
    _activeOwnerScope = prevActive;
  }
}

function resolveOwnerScope(scope?: ReactiveScope): ScopeImpl {
  return (
    (scope as ScopeImpl | undefined) ??
    _activeOwnerScope ??
    getSyncEvalScope() ??
    (defaultScope as ScopeImpl)
  );
}

export function mkOwner(sc: ScopeImpl, parent: OwnerNode | undefined): OwnerNode {
  const o: OwnerNode = {
    scope: sc,
    disposed: false,
    _p: parent,
    _ch: undefined,
    _cl: undefined,
    _eh: undefined,
    _od: undefined,
  };
  if (parent !== undefined && !parent.disposed) (parent._ch ??= []).push(o);
  return o;
}

function runAll<T>(arr: T[] | undefined, fn: (x: T) => void, err: unknown): unknown {
  if (arr !== undefined) {
    for (let i = arr.length - 1; i >= 0; i--) {
      try {
        fn(arr[i]!);
      } catch (e) {
        if (err === NO_ERR) err = e;
      }
    }
  }
  return err;
}

function drainOwner(
  sc: ScopeImpl,
  ch: OwnerNode[] | undefined,
  cl: CleanupFn[] | undefined,
  od: CleanupFn | undefined,
): void {
  let err: unknown = runAll(ch, disposeOwner, NO_ERR);
  if (cl !== undefined || od !== undefined) {
    runUntracked(sc, () => {
      err = runAll(cl, (fn) => fn(), err);
      if (od !== undefined) {
        try {
          od();
        } catch (e) {
          if (err === NO_ERR) err = e;
        }
      }
    });
  }
  if (err !== NO_ERR) throw err;
}

export function cleanOwner(o: OwnerNode): void {
  const ch = o._ch;
  const cl = o._cl;
  if (ch === undefined && cl === undefined) return;
  o._ch = o._cl = undefined;
  drainOwner(o.scope, ch, cl, undefined);
}

export function disposeOwner(o: OwnerNode): void {
  if (o.disposed) return;
  o.disposed = true;
  const p = o._p;
  if (p !== undefined && !p.disposed && p._ch !== undefined) {
    const i = p._ch.indexOf(o);
    if (i >= 0) p._ch.splice(i, 1);
  }
  const ch = o._ch;
  const cl = o._cl;
  const od = o._od;
  o._ch = o._cl = o._od = o._eh = undefined;
  drainOwner(o.scope, ch, cl, od);
}

export function registerOwnerCleanup(o: OwnerNode, fn: CleanupFn): void {
  if (o.disposed) runUntracked(o.scope, fn);
  else (o._cl ??= []).push(fn);
}

export function dispatchOwnerError(o: OwnerNode | undefined, err: unknown): boolean {
  let curErr = err;
  for (let cur = o; cur !== undefined; cur = cur._p) {
    const hs = cur._eh;
    if (hs === undefined) continue;
    let ok = true;
    for (let i = 0; i < hs.length; i++) {
      try {
        runUntracked(cur.scope, () => {
          hs[i]!(curErr);
        });
      } catch (nextErr) {
        curErr = nextErr;
        ok = false;
        break;
      }
    }
    if (ok) return true;
  }
  if (curErr !== err) throw curErr;
  return false;
}

export function runWithOwner<T>(owner: Owner | undefined, fn: () => T): T {
  const node = owner as OwnerNode | undefined;
  const sc = node !== undefined ? node.scope : _activeOwnerScope;
  if (sc === undefined) return fn();
  const prevO = sc._owner;
  const prevA = _activeOwnerScope;
  sc._owner = node;
  _activeOwnerScope = node !== undefined ? sc : undefined;
  try {
    return fn();
  } finally {
    sc._owner = prevO;
    _activeOwnerScope = prevA;
  }
}

export function execOwned(owner: OwnerNode, fn: () => CleanupFn | void): void {
  runWithOwner(owner, () => {
    try {
      const ret = fn();
      if (typeof ret === 'function') registerOwnerCleanup(owner, ret);
    } catch (err) {
      if (!dispatchOwnerError(owner, err)) throw err;
    }
  });
}

export function bindOwnedStop(scope: ScopeImpl, owner: OwnerNode, stop: Unsubscribe): Unsubscribe {
  const dispose = (): void => {
    disposeOwner(owner);
  };
  if (scope._disposed) {
    stop();
    dispose();
    return noop;
  }
  const unreg = registerScopeCleanup(scope, dispose);
  owner._od = () => {
    unreg();
    stop();
  };
  return dispose;
}

export function disposeSafe(fn: CleanupFn): void {
  try {
    fn();
  } catch {
    // Preserve original error.
  }
}

export function createRoot<T>(fn: (dispose: () => void) => T, scope?: ReactiveScope): T;
export function createRoot<T>(scope: ReactiveScope, fn: (dispose: () => void) => T): T;
export function createRoot<T>(
  a: ((dispose: () => void) => T) | ReactiveScope,
  b?: ReactiveScope | ((dispose: () => void) => T),
): T {
  const fnFirst = typeof a === 'function';
  const fn = (fnFirst ? a : b) as (dispose: () => void) => T;
  const sc = resolveOwnerScope(fnFirst ? (b as ReactiveScope | undefined) : a);
  const root = mkOwner(sc, undefined);
  const dispose = (): void => {
    disposeOwner(root);
  };
  root._od = registerScopeCleanup(sc, dispose);
  try {
    return runWithOwner(root, () => fn(dispose));
  } catch (err) {
    try {
      dispose();
    } catch {
      // Preserve original root error.
    }
    throw err;
  }
}

export function onCleanup(fn: CleanupFn, scope?: ReactiveScope): void {
  const o = resolveOwnerScope(scope)._owner;
  if (o !== undefined) registerOwnerCleanup(o, fn);
}

export function getOwner(scope?: ReactiveScope): Owner | undefined {
  return resolveOwnerScope(scope)._owner;
}

export function catchError<T>(
  fn: () => T,
  handler: (err: unknown) => void,
  scope?: ReactiveScope,
): T | undefined {
  const sc = resolveOwnerScope(scope);
  const parent = sc._owner;
  const errOwner = mkOwner(sc, parent);
  errOwner._eh = [handler];
  if (parent === undefined) {
    errOwner._od = registerScopeCleanup(sc, () => disposeOwner(errOwner));
  }
  try {
    return runWithOwner(errOwner, fn);
  } catch (err) {
    if (!dispatchOwnerError(errOwner, err)) throw err;
    return undefined;
  }
}

/** A per-scope definition: call it with a scope to get that scope's instance. */
export interface Scoped<T> {
  (scope?: ReactiveScope): T;
}

const BUILDING: unique symbol = /* @__PURE__ */ Symbol();

/** Options for {@link scoped}. */
export interface ScopedOptions {
  /** When `true`, child scopes inherit an ancestor scope's instance if one has already been created. */
  inherit?: boolean;
}

/**
 * Defines state once at module level and instantiates it lazily per scope. The factory runs
 * untracked and detached from the calling owner, so what it creates lives as long as the scope.
 */
/* @__NO_SIDE_EFFECTS__ */
export function scoped<T>(
  factory: (scope: ReactiveScope) => T,
  options?: ScopedOptions,
): Scoped<T> {
  const instances = new WeakMap<ReactiveScope, { readonly v: T } | typeof BUILDING>();
  const inherit = options?.inherit === true;
  return (scope?: ReactiveScope): T => {
    const sc = (scope as ScopeImpl | undefined) ?? (defaultScope as ScopeImpl);
    if (sc.disposed) throw new Error('[@zwire/core] scoped(): scope is disposed');
    const hit = instances.get(sc);
    if (hit === BUILDING) throw new Error('[@zwire/core] scoped(): factory re-entered itself');
    if (hit !== undefined) return hit.v;
    if (inherit) {
      for (let cur = sc._parent; cur !== undefined; cur = cur._parent) {
        const ancestor = instances.get(cur);
        if (ancestor === BUILDING) {
          throw new Error('[@zwire/core] scoped(): factory re-entered itself');
        }
        if (ancestor !== undefined) return ancestor.v;
      }
    }
    instances.set(sc, BUILDING);
    try {
      const v = runDetached(sc, () => factory(sc));
      instances.set(sc, { v });
      return v;
    } catch (err) {
      instances.delete(sc);
      throw err;
    }
  };
}
