import {
  defineProp,
  readSignalCommitted,
  resolveDepNode,
  resolveScope,
  runBatch,
} from '../core/internal.ts';
import type { DeepStore } from './deep.ts';
import type { ObjectStore } from './object.ts';

export interface ReconcileOptions {
  readonly key?: string;
}

const hasOwn = Object.hasOwn;

function isPlainObject(v: unknown): v is Record<string, unknown> {
  if (typeof v !== 'object' || v === null) return false;
  const proto = Object.getPrototypeOf(v);
  return proto === Object.prototype || proto === null;
}

function reconcileValue(
  prev: unknown,
  next: unknown,
  keyName: string | undefined,
  seen: WeakSet<object>,
): unknown {
  if (Object.is(prev, next)) return prev;
  if (typeof next === 'object' && next !== null) {
    if (seen.has(next)) return next;
    seen.add(next);
  }
  try {
    if (Array.isArray(prev) && Array.isArray(next)) {
      return reconcileArray(prev, next, keyName, seen);
    }
    if (isPlainObject(prev) && isPlainObject(next)) {
      return reconcileObject(prev, next, keyName, seen);
    }
    return next;
  } finally {
    if (typeof next === 'object' && next !== null) seen.delete(next);
  }
}

function reconcileObject(
  prev: Record<string, unknown>,
  next: Record<string, unknown>,
  keyName: string | undefined,
  seen: WeakSet<object>,
): Record<string, unknown> {
  const prevKeys = Object.keys(prev);
  const nextKeys = Object.keys(next);
  let changed = prevKeys.length !== nextKeys.length;
  const out: Record<string, unknown> =
    Object.getPrototypeOf(next) === null ? Object.create(null) : {};

  for (let i = 0; i < nextKeys.length; i++) {
    const k = nextKeys[i]!;
    const nv = next[k];
    if (hasOwn(prev, k)) {
      const pv = prev[k];
      const rv = reconcileValue(pv, nv, keyName, seen);
      if (!Object.is(pv, rv)) changed = true;
      defineProp(out, k, rv);
    } else {
      changed = true;
      defineProp(out, k, nv);
    }
  }

  return changed ? out : prev;
}

function reconcileArray(
  prev: readonly unknown[],
  next: readonly unknown[],
  keyName: string | undefined,
  seen: WeakSet<object>,
): readonly unknown[] {
  let prevByKey: Map<unknown, unknown> | undefined;
  if (keyName !== undefined) {
    for (let i = 0; i < prev.length; i++) {
      const item = prev[i];
      if (isPlainObject(item) && hasOwn(item, keyName)) {
        (prevByKey ??= new Map()).set(item[keyName], item);
      }
    }
  }

  let changed = prev.length !== next.length;
  const out: unknown[] = [];

  for (let i = 0; i < next.length; i++) {
    const nextItem = next[i];
    let prevItem: unknown;
    let hasPrev = false;

    if (prevByKey !== undefined && isPlainObject(nextItem) && hasOwn(nextItem, keyName!)) {
      const id = nextItem[keyName!];
      if (prevByKey.has(id)) {
        prevItem = prevByKey.get(id);
        hasPrev = true;
      }
    } else if (i < prev.length) {
      prevItem = prev[i];
      hasPrev = true;
    }

    const reconciled = hasPrev ? reconcileValue(prevItem, nextItem, keyName, seen) : nextItem;
    out[i] = reconciled;
    if (!changed && !Object.is(reconciled, prev[i])) {
      changed = true;
    }
  }

  return changed ? out : prev;
}

export function reconcile<T extends Record<string, any>>(
  target: ObjectStore<T> | DeepStore<T>,
  next: T,
  options?: ReconcileOptions,
): void {
  const sc = resolveDepNode(target)?._scope ?? resolveScope();
  const prev = readSignalCommitted(sc, target);
  const keyName = options?.key;
  const seen = new WeakSet<object>();
  if (sc._draft !== undefined) {
    // The payload replaces whatever is staged; `prev` only donates references.
    target.setValue(reconcileValue(prev, next, keyName, seen) as T);
    return;
  }
  if (Object.is(prev, next)) return;
  seen.add(next);

  runBatch(sc, () => {
    const prevKeys = Object.keys(prev);
    for (let i = 0; i < prevKeys.length; i++) {
      const k = prevKeys[i]!;
      if (!hasOwn(next, k)) {
        target.deleteKey(k);
      }
    }

    const nextKeys = Object.keys(next);
    for (let i = 0; i < nextKeys.length; i++) {
      const k = nextKeys[i]!;
      const nextVal = next[k];
      if (hasOwn(prev, k)) {
        const prevVal = prev[k];
        if (Object.is(prevVal, nextVal)) continue;
        const reconciled = reconcileValue(prevVal, nextVal, keyName, seen);
        if (!Object.is(prevVal, reconciled)) {
          target.setKey(k, reconciled as T[keyof T]);
        }
      } else {
        target.setKey(k, nextVal);
      }
    }
  });
}
