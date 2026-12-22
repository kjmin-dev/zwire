import {
  F_DIRTY,
  F_ERROR,
  F_EXTERNAL,
  F_HAS_VALUE,
  F_IS_ATOM,
  F_IS_COMPUTED,
  F_PENDING,
  F_RECURSED_CHECK,
  F_RETRY,
  F_TAINTED,
  F_UNWATCHED,
  F_USER_EFFECT,
} from './flags.ts';
import { isNotReady } from './not_ready.ts';
import {
  BaseNode,
  NO_ERR,
  ScopeImpl,
  defaultScope,
  syncEvalScope,
  linkSub,
  mkLink,
  propagate,
  registerComputedFallback,
  safeOnError,
  setSyncEvalScope,
  unlinkSub,
  type DepNode,
  type Link,
} from './scope.ts';
import type { Computed, ComputedOptions, ReactiveScope } from './types.ts';

const F_COMP_INIT = F_IS_COMPUTED | F_UNWATCHED | F_DIRTY;
const F_PULL_MASK = F_DIRTY | F_PENDING | F_ERROR;
const F_CHECK_MASK = F_UNWATCHED | F_PULL_MASK;
const F_STALE = F_DIRTY | F_RETRY;
const F_UNSETTLED = F_EXTERNAL | F_UNWATCHED | F_DIRTY | F_PENDING;

/** Held in `_rv` while F_ERROR is set; `_val` stays the last good value and `n` its version. */
interface Failure {
  e: unknown;
  n: number;
}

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

/**
 * Whether this run has linked `dep`, which a nested evaluation has stamped since: only the links can
 * tell. After a run of such reads everything linked so far gets a new id, which settles all the
 * reads that follow. Not part of linkDep(), which has to stay small enough to be inlined.
 */
function isLinked(dep: DepNode, sub: ComputedNode<any>, last: Link | undefined): boolean {
  const sc = sub._scope;
  if (sc._ls < sc._c) sc._ls = sc._c;
  if (++sc._ls > sc._c + 16) {
    sub._c = ++sc._c;
    for (let l = last; l !== undefined; l = l.p) l.d._m = sub._c;
  }
  for (let l = last; l !== undefined; l = l.p) {
    if (l.d === dep) {
      dep._m = sub._c;
      return true;
    }
  }
  return false;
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
  if (seen >= cyc && (seen === cyc || isLinked(dep, sub, prev))) return;

  dep._m = sub._c;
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
      sub.flags |= F_TAINTED;
      throw err;
    }
  }
}

function cleanupStaleLinks(node: ComputedNode<any>): unknown {
  const unlink = (node.flags & F_UNWATCHED) === 0;
  const tail = node._u;
  let stale: Link | undefined = tail !== undefined ? tail.n : node._deps;
  let staleErr: unknown = NO_ERR;
  if (stale === undefined) return staleErr;
  if (tail !== undefined) tail.n = undefined;
  else node._deps = undefined;
  while (stale !== undefined) {
    const nx: Link | undefined = stale.n;
    stale.p = stale.n = undefined;
    try {
      if (unlink) unlinkSub(stale);
    } catch (err) {
      if (staleErr === NO_ERR) staleErr = err;
    }
    stale = nx;
  }
  return staleErr;
}

/**
 * Caches `err` as the node's versioned result until a dependency changes. Errors that are not a
 * function of the dependencies stay F_DIRTY | F_RETRY and are recomputed by the next outer read.
 */
function fail(node: ComputedNode<any>, scope: ScopeImpl, err: any, retry: number): void {
  cleanupStaleLinks(node);
  node._r = undefined;
  node._rv = { e: err, n: node._version } satisfies Failure;
  // Good versions count up from 0, so a negated evaluation id never collides with one.
  node._version = -node._c;
  const f = node.flags;
  node.flags =
    (f & ~F_STALE) |
    F_ERROR |
    (retry | (f & F_TAINTED) || isNotReady(err) || typeof err?.then === 'function' ? F_STALE : 0);
  // Rethrown from a failed dependency, which has reported it already.
  for (let l = node._deps; l !== undefined; l = l.n) {
    if ((l.d.flags & F_ERROR) !== 0 && (l.d as ComputedNode<any>)._rv.e === err) return;
  }
  safeOnError(scope, err, (f & F_USER_EFFECT) !== 0 ? 'effect' : 'compute');
}

/** Restores the last good version before a re-run. True if the node already failed in this pull. */
function thaw(node: ComputedNode<any>, scope: ScopeImpl): boolean {
  const f = node.flags;
  if ((f & F_RECURSED_CHECK) !== 0) {
    const sub = scope._sub;
    if (sub) sub.flags |= F_TAINTED;
    throw new Error('Cycle');
  }
  // Can recover without a write, so whoever caught the failure has to look again.
  scope._version++;
  if ((f & F_RETRY) !== 0 && node._c > scope._ep) return true;
  node._version = (node._rv as Failure).n;
  node._rv = 0;
  return false;
}

/** For a source whose own read threw: links the evaluating consumer, which stays retryable. */
export function linkFailed(dep: DepNode): void {
  const sub = dep._scope._sub;
  if (sub !== undefined) {
    sub.flags |= F_TAINTED;
    linkDep(dep, sub);
  }
  // Bumped after linking: the source may recover to the very value it had before.
  dep._version++;
}

/** Its watched consumers may not re-run, but can no longer rely on the scope's version either. */
function markExternal(node: DepNode): void {
  for (let l = node._subs; l !== undefined; l = l.b) {
    if ((l.s.flags & (F_IS_COMPUTED | F_EXTERNAL)) === F_IS_COMPUTED) {
      l.s.flags |= F_EXTERNAL;
      markExternal(l.s as ComputedNode<any>);
    }
  }
}

function updateComputed<T>(node: ComputedNode<T>, scope: ScopeImpl): void {
  const pf = node.flags;
  if ((pf & (F_RECURSED_CHECK | F_ERROR)) !== 0 && thaw(node, scope)) return;
  const prevSub = scope._sub;
  const prevEval = syncEvalScope;
  const inst = scope._inst;
  const onComp = inst !== undefined && (pf & F_USER_EFFECT) === 0 ? inst.onCompute : undefined;
  const t0 = onComp !== undefined ? performance.now() : 0;

  scope._sub = node;
  setSyncEvalScope(scope);
  node._c = ++scope._c;
  node._u = node._r = undefined;
  node.flags = (pf & ~(F_PENDING | F_EXTERNAL | F_TAINTED | F_ERROR)) | F_STALE | F_RECURSED_CHECK;

  const eq = node._eq;
  let next: T;
  let same: boolean | undefined;
  let retry = 0;
  try {
    next = node._f(node._val);
    if (eq !== undefined && node._version) {
      // `equals` is not a dependency: its reads are not tracked here, its errors are not cached.
      scope._sub = prevSub;
      retry = F_RETRY;
      same = eq(node._val, next);
    }
  } catch (err) {
    fail(node, scope, err, retry);
    return;
  } finally {
    scope._sub = prevSub;
    setSyncEvalScope(prevEval);
    node.flags &= ~F_RECURSED_CHECK;
  }

  const changed = node._version === 0 || !(eq === undefined ? Object.is(node._val, next) : same);
  node.flags = (node.flags & ~F_STALE) | F_HAS_VALUE;
  // A root merged by only part of the run (unwatched midway) is as unusable as a multi-root one.
  if ((pf & F_UNWATCHED) === 0 || (node._r as unknown) === node) node._r = undefined;
  if (changed) {
    node._val = next;
    node._version++;
  }
  if (changed || (pf & F_RETRY) !== 0) {
    for (let l = node._subs; l !== undefined; l = l.b) {
      if ((pf & F_RETRY) !== 0) {
        // No write announced this recovery, so tell the watchers that saw the failure from here.
        if (l.v !== node._version) propagate(node, { ...l, b: undefined }, scope);
      } else if ((l.s.flags & (F_PENDING | F_DIRTY)) === F_PENDING) {
        l.s.flags ^= F_PENDING | F_DIRTY;
      }
    }
  }

  if ((node.flags & ~pf & F_EXTERNAL) !== 0) markExternal(node);
  const staleErr = cleanupStaleLinks(node);

  if (onComp !== undefined) onComp(node, changed, performance.now() - t0);
  if (staleErr !== NO_ERR) fail(node, scope, staleErr, F_RETRY);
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
  const epoch = scope._version;
  let cur = root;
  let l = root._deps;

  outer: for (;;) {
    while (l !== undefined) {
      const dep = l.d;
      const df = dep.flags;
      if ((df & F_UNSETTLED) !== 0 && dep._version === l.v) {
        if ((df & F_DIRTY) !== 0) updateComputed(dep as ComputedNode<any>, scope);
        else if (
          (df & F_PENDING) !== 0 ||
          ((df & F_UNWATCHED) !== 0 &&
            dep._m !== stamp &&
            (dep as ComputedNode<any>)._r?._version !== (dep as ComputedNode<any>)._rv)
        ) {
          stk.push(l);
          cur = dep as ComputedNode<any>;
          l = cur._deps;
          continue;
        } else if ((df & F_IS_ATOM) !== 0) {
          try {
            dep.peek();
          } catch {
            // The consumer re-runs and meets the error where it can catch it.
            break;
          }
        }
        cur.flags |= dep.flags & F_EXTERNAL;
      }
      if (dep._version !== l.v) break;
      l = l.n;
    }

    if (l === undefined) {
      cur.flags &= ~F_PENDING;
      cur._m = stamp;
      // Adopted only here, once a walk was needed and found nothing: a value that is read once per
      // change keeps the cheaper check of its own source.
      if ((cur.flags & (F_UNWATCHED | F_EXTERNAL | F_ERROR)) === F_UNWATCHED) {
        cur._r = scope;
        cur._rv = epoch;
      }
      if (stk.length === base) return;
      const ext = cur.flags & F_EXTERNAL;
      const pl = stk.pop()!;
      cur = pl.s as ComputedNode<any>;
      cur.flags |= ext;
      l = pl.n;
      continue;
    }

    while (stk.length > base) {
      const pl = stk.pop()!;
      const pc = pl.d as ComputedNode<any>;
      updateComputed(pc, scope);
      if (pc._version === pl.v) {
        cur = pl.s as ComputedNode<any>;
        cur.flags |= pc.flags & F_EXTERNAL;
        l = pl.n;
        continue outer;
      }
    }
    updateComputed(root, scope);
    return;
  }
}

export class ComputedNode<T = any> extends BaseNode<T> implements Computed<T> {
  declare _f: (prev?: T) => T;
  declare _deps: Link | undefined;
  declare _u: Link | undefined;
  declare _c: number;
  /** What proves an unwatched value current: its only source atom, or the whole scope. */
  declare _r: DepNode | ScopeImpl | undefined;
  /** Version of `_r`, or the Failure. */
  declare _rv: any;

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
    const sub = scope._sub;
    if (sub === undefined) scope._ep = scope._c;
    if ((f & F_DIRTY) !== 0) {
      updateComputed(this, scope);
    } else {
      const base = scope._stk.length;
      try {
        if ((f & (F_UNWATCHED | F_EXTERNAL)) === 0) checkWatched(this, scope, base);
        else pullSlow(this, scope, base);
      } catch (e) {
        scope._stk.length = base;
        throw e;
      }
    }
    if ((this.flags & F_ERROR) !== 0) {
      if (sub) {
        sub.flags |= (this.flags & F_RETRY) << 1; // F_TAINTED
        linkDep(this, sub);
      }
      const err = (this._rv as Failure).e;
      if (sub === undefined && scope._batchDepth > 0) scope._lastComputeErr = err;
      throw err;
    }
  }

  _linkDep(dep: DepNode): void {
    linkDep(dep, this);
  }

  get(): T {
    const sc = this._scope;
    if (sc._draft) return sc._draft.readComputed(this);
    const f = this.flags;
    if (f & F_CHECK_MASK && (f & F_PULL_MASK || !this._r || this._r._version !== this._rv)) {
      this._pull(f, sc);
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
