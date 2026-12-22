import { F_DISPOSED } from './flags.ts';
import {
  NO_ERR,
  ScopeImpl,
  defaultScope,
  endSub,
  getSyncEvalScope,
  noop,
  registerScopeCleanup,
  runUntracked,
  type EffectNode,
} from './scope.ts';
import type { CleanupFn, ReactiveScope, Unsubscribe } from './types.ts';

export interface Owner {
  readonly scope: ReactiveScope;
  readonly disposed: boolean;
}

export class OwnerNode implements Owner {
  declare readonly scope: ScopeImpl;
  /** Only F_DISPOSED, as in EffectNode. */
  declare flags: number;
  declare readonly _p: OwnerNode | undefined;
  /** Cleanups, live subscriptions and child owners, oldest first. */
  declare _h: (CleanupFn | EffectNode | OwnerNode)[] | undefined;
  /** Entries of `_h` that ended early and are not swept yet; may overcount. */
  declare _n: number;
  /** Has had child owners. */
  declare _ko: boolean;
  /** Ends with its last entry (catchError). False once getOwner() has exposed the owner. */
  declare _ap: boolean | undefined;
  declare _eh: ((err: unknown) => void)[] | undefined;
  declare _od: CleanupFn | undefined;

  constructor(scope: ScopeImpl, parent?: OwnerNode) {
    this.scope = scope;
    this._p = parent;
    this.flags = this._n = 0;
    this._ko = false;
    this._h = this._ap = this._eh = this._od = undefined;
    if (parent !== undefined && !parent.disposed) {
      parent._ko = true;
      parent._add(this);
    }
  }

  get disposed(): boolean {
    return this.flags !== 0;
  }

  /** Holds `entry` until this owner ends; `stop` ends it at once if that already happened. */
  _add(entry: CleanupFn | EffectNode | OwnerNode, stop?: CleanupFn): void {
    if (this.disposed) runUntracked(this.scope, stop!);
    else (this._h ??= []).push(entry);
  }

  /**
   * Forgets an entry that ended early. Entries keep their order, so dead ones stay in place until
   * they outnumber the live ones and are swept together.
   */
  _drop(entry?: EffectNode | OwnerNode): void {
    const h = this._h;
    if (h !== undefined) {
      if (h[h.length - 1] === entry) h.pop();
      else this._n++;
      if (this._n * 2 > h.length) {
        this._n = 0;
        let w = 0;
        for (let i = 0; i < h.length; i++) {
          const c = h[i]!;
          if (typeof c === 'function' || (c.flags & F_DISPOSED) === 0) h[w++] = c;
        }
        h.length = w;
      }
    }
    if (this._ap && !h?.length) {
      // `_eh` stays: a child that stopped itself can still throw.
      this._end();
      this._od?.();
    }
  }

  _end(): void {
    this.flags = F_DISPOSED;
    this._p?._drop(this);
  }
}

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

/** Ends what `o` holds, newest first and child owners before the rest, then runs `od`. */
export function cleanOwner(o: OwnerNode, od?: CleanupFn): void {
  const h = o._h;
  if (h === undefined && od === undefined) return;
  o._h = undefined;
  let err: unknown = NO_ERR;
  const end = (c: CleanupFn | EffectNode | OwnerNode): void => {
    try {
      if (typeof c === 'function') c();
      else if (c instanceof OwnerNode) disposeOwner(c);
      else endSub(c);
    } catch (e) {
      if (err === NO_ERR) err = e;
    }
  };
  runUntracked(o.scope, () => {
    if (h !== undefined) {
      // Skipped when there is none; those that have ended are no-ops in the second pass.
      if (o._ko) for (let i = h.length; i--;) if (h[i] instanceof OwnerNode) end(h[i]!);
      for (let i = h.length; i--;) end(h[i]!);
    }
    if (od !== undefined) end(od);
  });
  if (err !== NO_ERR) throw err;
}

export function disposeOwner(o: OwnerNode): void {
  if (o.disposed) return;
  o._end();
  const od = o._od;
  o._od = o._eh = undefined;
  cleanOwner(o, od);
}

export function registerOwnerCleanup(o: OwnerNode, fn: CleanupFn): void {
  o._add(fn, fn);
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
  const root = new OwnerNode(sc);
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
  const o = resolveOwnerScope(scope)._owner;
  if (o !== undefined) o._ap = false;
  return o;
}

export function catchError<T>(
  fn: () => T,
  handler: (err: unknown) => void,
  scope?: ReactiveScope,
): T | undefined {
  const sc = resolveOwnerScope(scope);
  const parent = sc._owner;
  const errOwner = new OwnerNode(sc, parent);
  errOwner._eh = [handler];
  if (parent === undefined) {
    errOwner._od = registerScopeCleanup(sc, () => disposeOwner(errOwner));
  }
  try {
    return runWithOwner(errOwner, fn);
  } catch (err) {
    if (!dispatchOwnerError(errOwner, err)) throw err;
    return undefined;
  } finally {
    errOwner._ap ??= true;
    errOwner._drop();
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
