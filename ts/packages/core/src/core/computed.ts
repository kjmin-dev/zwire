import {
  F_DIRTY,
  F_ERROR,
  F_EXTERNAL,
  F_HAS_VALUE,
  F_IS_ATOM,
  F_IS_COMPUTED,
  F_PENDING,
  F_RECURSED_CHECK,
  F_UNWATCHED,
  F_USER_EFFECT,
} from './flags.ts';
import { isNotReady } from './not_ready.ts';
import {
  BaseNode,
  NO_ERR,
  ScopeImpl,
  defaultScope,
  getSyncEvalScope,
  linkSub,
  mkLink,
  registerComputedFallback,
  runUntracked,
  safeOnError,
  setSyncEvalScope,
  unlinkSub,
  type DepNode,
  type Link,
} from './scope.ts';
import type { Computed, ComputedOptions, EqualityFn, ReactiveScope } from './types.ts';

const F_COMP_INIT = F_IS_COMPUTED | F_UNWATCHED | F_DIRTY;
const F_CHECK_MASK = F_UNWATCHED | F_DIRTY | F_PENDING;
const F_ATOM_EXT = F_IS_ATOM | F_EXTERNAL;

function mergeRoot(dep: DepNode, sub: ComputedNode<any>): void {
  const df = dep.flags;
  if ((df & F_EXTERNAL) !== 0) {
    sub.flags |= F_EXTERNAL;
    sub._scope._hasExt = true;
  }
  const cr = sub._r;
  if (cr === sub) return;
  const isA = df & F_IS_ATOM;
  const dr = isA ? (df & F_EXTERNAL ? sub : dep) : ((dep as ComputedNode<any>)._r ?? sub);
  const dv = isA ? dep._version : (dep as ComputedNode<any>)._rv;
  if (!cr) {
    sub._r = dr;
    sub._rv = dv;
  } else if (cr !== dr || sub._rv !== dv) {
    sub._r = sub;
  }
}

export function linkDep(dep: DepNode, sub: ComputedNode<any>): void {
  const prev = sub._u;
  if (prev !== undefined && prev.d === dep) return;

  const cyc = sub._c;
  const next = prev !== undefined ? prev.n : sub._deps;
  if (next !== undefined && next.d === dep) {
    next.v = dep._version;
    dep._m = cyc;
    sub._u = next;
    if ((sub.flags & F_UNWATCHED) !== 0) {
      mergeRoot(dep, sub);
    } else if (sub._scope._hasExt && (dep.flags & F_EXTERNAL) !== 0) {
      sub.flags |= F_EXTERNAL;
    }
    return;
  }

  const seen = dep._m;
  if (seen >= cyc) {
    if (seen === cyc) return;
    for (let s = prev; s !== undefined; s = s.p) {
      if (s.d === dep) {
        dep._m = cyc;
        return;
      }
    }
  }

  dep._m = cyc;
  const link = mkLink(dep, sub, dep._version, prev, next);
  if (prev !== undefined) prev.n = link;
  else sub._deps = link;
  if (next !== undefined) next.p = link;
  sub._u = link;

  if ((sub.flags & F_UNWATCHED) !== 0) {
    mergeRoot(dep, sub);
  } else {
    if ((dep.flags & F_EXTERNAL) !== 0) {
      sub.flags |= F_EXTERNAL;
      sub._scope._hasExt = true;
    }
    try {
      linkSub(link);
    } catch (err) {
      if (prev !== undefined) prev.n = next;
      else sub._deps = next;
      if (next !== undefined) next.p = prev;
      sub._u = prev;
      throw err;
    }
  }
}

function cleanupStaleLinks(node: ComputedNode<any>, unlink: boolean): unknown {
  const tail = node._u;
  let stale: Link | undefined = tail !== undefined ? tail.n : node._deps;
  let staleErr: unknown = NO_ERR;
  if (stale !== undefined) {
    if (tail !== undefined) tail.n = undefined;
    else node._deps = undefined;
    do {
      const nx: Link | undefined = stale.n;
      stale.p = stale.n = undefined;
      if (unlink) {
        try {
          unlinkSub(stale);
        } catch (err) {
          if (staleErr === NO_ERR) staleErr = err;
        }
      }
      stale = nx;
    } while (stale !== undefined);
  }
  return staleErr;
}

function eqSafe<T>(node: ComputedNode<T>, scope: ScopeImpl, eq: EqualityFn<T>, next: T): boolean {
  try {
    return !eq(node._val, next);
  } catch (err) {
    node._r = undefined;
    safeOnError(scope, err, 'compute', true);
    throw err;
  }
}

function updateComputedWatched<T>(node: ComputedNode<T>, scope: ScopeImpl): void {
  const pf = node.flags;
  if ((pf & F_RECURSED_CHECK) !== 0) throw new Error('Cycle');
  const prevSub = scope._sub;
  const prevEval = getSyncEvalScope();
  const inst = scope._inst;
  const onComp = inst !== undefined && (pf & F_USER_EFFECT) === 0 ? inst.onCompute : undefined;
  const t0 = onComp !== undefined ? performance.now() : 0;

  scope._sub = node;
  setSyncEvalScope(scope);
  node._c = ++scope._c;
  node._u = undefined;
  node.flags = (pf & ~(F_PENDING | F_EXTERNAL)) | F_DIRTY | F_ERROR | F_RECURSED_CHECK;

  let next: T;
  try {
    next = node._f(node._val);
  } catch (err) {
    cleanupStaleLinks(node, (node.flags & F_UNWATCHED) === 0);
    if ((node.flags & F_UNWATCHED) !== 0) node._r = undefined;
    if (!isNotReady(err)) {
      safeOnError(scope, err, (pf & F_USER_EFFECT) !== 0 ? 'effect' : 'compute', true);
    }
    throw err;
  } finally {
    scope._sub = prevSub;
    setSyncEvalScope(prevEval);
    node.flags &= ~F_RECURSED_CHECK;
  }

  if ((node.flags & F_UNWATCHED) !== 0) node._r = undefined;
  const eq = node._eq;
  const changed =
    (pf & F_HAS_VALUE) === 0 ||
    (eq === undefined ? !Object.is(node._val, next) : eqSafe(node, scope, eq, next));

  node.flags &= ~(F_DIRTY | F_ERROR);
  if (changed) {
    node.flags |= F_HAS_VALUE;
    node._val = next;
    node._version++;
    for (let l = node._subs; l !== undefined; l = l.b) {
      const sf = l.s.flags;
      if ((sf & (F_PENDING | F_DIRTY)) === F_PENDING) {
        l.s.flags = (sf & ~F_PENDING) | F_DIRTY;
      }
    }
  }

  const staleErr = cleanupStaleLinks(node, (node.flags & F_UNWATCHED) === 0);

  if (onComp !== undefined) onComp(node, changed, performance.now() - t0);
  if (staleErr !== NO_ERR) throw staleErr;
}

function updateComputedUnwatched<T>(node: ComputedNode<T>, scope: ScopeImpl): void {
  const pf = node.flags;
  if ((pf & F_RECURSED_CHECK) !== 0) throw new Error('Cycle');
  const prevSub = scope._sub;
  const prevEval = getSyncEvalScope();
  const inst = scope._inst;
  const onComp = inst !== undefined && (pf & F_USER_EFFECT) === 0 ? inst.onCompute : undefined;
  const t0 = onComp !== undefined ? performance.now() : 0;

  scope._sub = node;
  setSyncEvalScope(scope);
  node._c = ++scope._c;
  node._u = undefined;
  node._r = undefined;
  node.flags = (pf & ~(F_PENDING | F_EXTERNAL)) | F_DIRTY | F_ERROR | F_RECURSED_CHECK;

  let next: T;
  try {
    next = node._f(node._val);
  } catch (err) {
    cleanupStaleLinks(node, (node.flags & F_UNWATCHED) === 0);
    node._r = undefined;
    if (!isNotReady(err)) {
      safeOnError(scope, err, (pf & F_USER_EFFECT) !== 0 ? 'effect' : 'compute', true);
    }
    throw err;
  } finally {
    scope._sub = prevSub;
    setSyncEvalScope(prevEval);
    node.flags &= ~F_RECURSED_CHECK;
  }

  const eq = node._eq;
  const changed =
    (pf & F_HAS_VALUE) === 0 ||
    (eq === undefined ? !Object.is(node._val, next) : eqSafe(node, scope, eq, next));

  node.flags &= ~(F_DIRTY | F_ERROR);
  if ((node._r as DepNode | undefined) === node) node._r = undefined;
  if (changed) {
    node.flags |= F_HAS_VALUE;
    node._val = next;
    node._version++;
    for (let l = node._subs; l !== undefined; l = l.b) {
      const sf = l.s.flags;
      if ((sf & (F_PENDING | F_DIRTY)) === F_PENDING) {
        l.s.flags = (sf & ~F_PENDING) | F_DIRTY;
      }
    }
  }

  const staleErr = cleanupStaleLinks(node, (node.flags & F_UNWATCHED) === 0);

  if (onComp !== undefined) onComp(node, changed, performance.now() - t0);
  if (staleErr !== NO_ERR) throw staleErr;
}

function updateComputed<T>(node: ComputedNode<T>, scope: ScopeImpl): void {
  if ((node.flags & F_UNWATCHED) === 0) updateComputedWatched(node, scope);
  else updateComputedUnwatched(node, scope);
}

// Fast-path watched-only Pull (zero _m/_r/F_EXTERNAL/try-catch overhead in hot loop)
function checkWatched(root: ComputedNode<any>, scope: ScopeImpl, base: number): void {
  const stk = scope._stk;
  let cur = root;
  let l = root._deps;

  outer: for (;;) {
    while (l !== undefined) {
      const dep = l.d;
      if (dep._version !== l.v) break;
      const df = dep.flags;
      if ((df & F_DIRTY) !== 0) {
        updateComputed(dep as ComputedNode<any>, scope);
        if (dep._version !== l.v) break;
      } else if ((df & F_PENDING) !== 0) {
        stk.push(l);
        cur = dep as ComputedNode<any>;
        l = cur._deps;
        continue;
      }
      l = l.n;
    }

    if (l === undefined) {
      cur.flags &= ~F_PENDING;
      if (stk.length === base) return;
      const pl = stk.pop()!;
      cur = pl.s as ComputedNode<any>;
      l = pl.n;
      continue;
    }

    while (stk.length > base) {
      const pl = stk.pop()!;
      const pc = pl.d as ComputedNode<any>;
      updateComputed(pc, scope);
      if (pc._version === pl.v) {
        cur = pl.s as ComputedNode<any>;
        l = pl.n;
        continue outer;
      }
    }
    updateComputed(root, scope);
    return;
  }
}

function pullSlow(root: ComputedNode<any>, scope: ScopeImpl, base: number): void {
  const stk = scope._stk;
  const stamp = ++scope._c;
  let cur = root;
  let l = root._deps;

  outer: for (;;) {
    while (l !== undefined) {
      const dep = l.d;
      const df = dep.flags;
      if ((df & F_ATOM_EXT) === F_ATOM_EXT) runUntracked(scope, () => dep.get());
      if (dep._version !== l.v) break;
      if ((df & F_DIRTY) !== 0) {
        updateComputed(dep as ComputedNode<any>, scope);
        if (dep._version !== l.v) break;
      } else if ((df & F_UNWATCHED) !== 0 ? dep._m !== stamp : (df & F_PENDING) !== 0) {
        const cd = dep as ComputedNode<any>;
        if ((df & F_UNWATCHED) !== 0 && cd._r !== undefined && cd._r._version === cd._rv) {
          cd._m = stamp;
        } else {
          stk.push(l);
          cur = cd;
          l = cd._deps;
          continue;
        }
      }
      l = l.n;
    }

    if (l === undefined) {
      cur.flags &= ~F_PENDING;
      cur._m = stamp;
      cur._r = undefined;
      if (stk.length === base) return;
      const pl = stk.pop()!;
      cur = pl.s as ComputedNode<any>;
      l = pl.n;
      continue;
    }

    while (stk.length > base) {
      const pl = stk.pop()!;
      const pc = pl.d as ComputedNode<any>;
      updateComputed(pc, scope);
      if (pc._version === pl.v) {
        cur = pl.s as ComputedNode<any>;
        l = pl.n;
        continue outer;
      }
    }
    updateComputed(root, scope);
    return;
  }
}

function pull(root: ComputedNode<any>, f: number, scope: ScopeImpl): void {
  if ((f & F_DIRTY) !== 0) {
    updateComputed(root, scope);
    return;
  }
  const base = scope._stk.length;
  try {
    if ((f & (F_UNWATCHED | F_EXTERNAL)) === 0) checkWatched(root, scope, base);
    else pullSlow(root, scope, base);
  } catch (e) {
    scope._stk.length = base;
    throw e;
  }
}

export class ComputedNode<T = any> extends BaseNode<T> implements Computed<T> {
  declare _f: (prev?: T) => T;
  declare _deps: Link | undefined;
  declare _u: Link | undefined;
  declare _c: number;
  declare _r: DepNode | undefined;
  declare _rv: number;

  constructor(scope: ScopeImpl, fn: (prev?: T) => T, options?: ComputedOptions<T>) {
    super(scope, F_COMP_INIT, undefined as unknown as T, options);
    this._f = fn;
    this._deps = undefined;
    this._u = undefined;
    this._c = 0;
    this._r = undefined;
    this._rv = 0;
    registerComputedFallback(makeComputedFallback);
  }

  _pull(f: number, scope: ScopeImpl): void {
    pull(this, f, scope);
  }

  _linkDep(dep: DepNode): void {
    linkDep(dep, this);
  }

  get(): T {
    const sc = this._scope;
    if (sc._draft) return sc._draft.readComputed(this);
    const f = this.flags;
    if (
      f & F_CHECK_MASK &&
      (f & (F_DIRTY | F_PENDING) || !this._r || this._r._version !== this._rv)
    ) {
      pull(this, f, sc);
    }
    if (sc._sub) linkDep(this, sc._sub);
    return this._val;
  }
}

function makeComputedFallback(scope: ScopeImpl, fn: () => any): ComputedNode<any> {
  return new ComputedNode<any>(scope, fn);
}

/* @__NO_SIDE_EFFECTS__ */
export function computed<T>(
  fn: (prev?: T) => T,
  options?: ComputedOptions<T> & { scope?: ReactiveScope },
): Computed<T> {
  return new ComputedNode<T>(
    (options?.scope as ScopeImpl | undefined) ?? (defaultScope as ScopeImpl),
    fn,
    options,
  );
}
