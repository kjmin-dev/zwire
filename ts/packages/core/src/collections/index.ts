import { F_EXTERNAL, F_MUTABLE } from '../core/flags.ts';
import {
  AtomNode,
  ComputedNode,
  createAtom,
  emitAtom,
  endBatch,
  getCommittedVersion,
  linkDep,
  propagate,
  resolveDepNode,
  resolveScope,
  runBatch,
  scheduleFlushHook,
  type DraftStoreTarget,
  type ScopeImpl,
} from '../core/internal.ts';
import type {
  Computed,
  ComputedOptions,
  ReactiveScope,
  Subscriber,
  Unsubscribe,
  WritableSignal,
} from '../core/types.ts';

export interface CollectionOptions<T, K = number> {
  getId: (item: T) => K;
  compare: (a: T, b: T) => number;
  filter?: (item: T) => boolean;
  initial?: Iterable<T> | readonly T[];
  scope?: ReactiveScope;
}

export interface TopKOptions<T> {
  filter?: (item: T) => boolean;
}

export interface Collection<T, K = number> {
  readonly size: number;
  readonly indexedSize: number;
  get(id: K): T | undefined;
  has(id: K): boolean;
  insert(item: T): void;
  insertMany(items: Iterable<T> | readonly T[]): void;
  upsert(item: T): void;
  upsertMany(items: Iterable<T> | readonly T[]): void;
  update(id: K, patchOrUpdater: Partial<T> | ((prev: T) => T)): boolean;
  delete(id: K): boolean;
  clear(): void;
  topK(k: number, options?: TopKOptions<T>): Computed<readonly T[]>;
  getTopK(k: number, options?: TopKOptions<T>): readonly T[];
  subscribeTopK(
    k: number,
    listener: Subscriber<readonly T[]>,
    options?: TopKOptions<T>,
  ): Unsubscribe;
}

export type CollectionChange<T, K = number> =
  | { readonly op: 'upsert'; readonly item: T }
  | { readonly op: 'delete'; readonly id: K }
  | { readonly op: 'clear' };

/** A queryable index with reactive windows, point queries and reconfiguration. */
export interface QueryCollection<T, K = number> extends Collection<T, K> {
  readonly sizeSignal: Computed<number>;
  readonly indexedSizeSignal: Computed<number>;
  getSignal(id: K): Computed<T | undefined>;
  hasSignal(id: K): Computed<boolean>;
  range(offset: number, limit: number, options?: TopKOptions<T>): Computed<readonly T[]>;
  getRange(offset: number, limit: number, options?: TopKOptions<T>): readonly T[];
  values(): IterableIterator<T>;
  [Symbol.iterator](): IterableIterator<T>;
  setFilter(filter?: (item: T) => boolean): void;
  setCompare(compare: (a: T, b: T) => number): void;
  subscribeChanges(listener: (changes: readonly CollectionChange<T, K>[]) => void): Unsubscribe;
}

const BLOCK_TARGET = 128;
const BLOCK_MAX = 256;
const BLOCK_MIN = 32;
const FRONTIER_W = 256;
const FRONTIER_MAX = 512;
const MAX_TOPK_CACHE = 64;
const EMPTY: readonly never[] = /* @__PURE__ */ Object.freeze([]);

function keyTypeRank(k: unknown): number {
  const t = typeof k;
  if (t === 'number') return 0;
  if (t === 'bigint') return 1;
  if (t === 'string') return 2;
  return 3;
}

function cmpKeys<K>(col: CollectionImpl<any, K>, a: K, b: K): number {
  if (a === b) return 0;
  const ra = keyTypeRank(a);
  const rb = keyTypeRank(b);
  if (ra !== rb) return ra < rb ? -1 : 1;
  if (ra === 0) {
    const na = a as number;
    const nb = b as number;
    if (na < nb) return -1;
    if (na > nb) return 1;
    const aNan = na !== na;
    const bNan = nb !== nb;
    return aNan === bNan ? 0 : aNan ? 1 : -1;
  }
  if (ra === 1 || ra === 2) return a < b ? -1 : 1;
  let m = col._ko;
  if (!m) col._ko = m = new Map<K, number>();
  let ia = m.get(a);
  if (ia === undefined) m.set(a, (ia = ++col._ks));
  let ib = m.get(b);
  if (ib === undefined) m.set(b, (ib = ++col._ks));
  return ia < ib ? -1 : ia > ib ? 1 : 0;
}

function totalCmp<T, K>(col: CollectionImpl<T, K>, a: T, b: T): number {
  const d = col._cmp(a, b);
  if (d < 0) return -1;
  if (d > 0) return 1;
  return cmpKeys(col, col._gid(a), col._gid(b));
}

function findBlock<T, K>(col: CollectionImpl<T, K>, item: T): number {
  const hs = col._hs;
  const cmp = col._cmp;
  let lo = 0;
  let hi = hs.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    const h = hs[mid]!;
    const d = cmp(h, item);
    const c = d < 0 ? -1 : d > 0 ? 1 : cmpKeys(col, col._gid(h), col._gid(item));
    if (c <= 0) lo = mid + 1;
    else hi = mid - 1;
  }
  return hi < 0 ? 0 : hi;
}

function lowerBound<T, K>(col: CollectionImpl<T, K>, blk: readonly T[], item: T): number {
  const cmp = col._cmp;
  let lo = 0;
  let hi = blk.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    const b = blk[mid]!;
    const d = cmp(b, item);
    const c = d < 0 ? -1 : d > 0 ? 1 : cmpKeys(col, col._gid(b), col._gid(item));
    if (c < 0) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

function indexInsert<T, K>(col: CollectionImpl<T, K>, item: T): void {
  const bs = col._bs;
  const hs = col._hs;
  if (bs.length === 0) {
    bs.push([item]);
    hs.push(item);
    if (col._fm) col._fi++;
    else col._in++;
    return;
  }
  const bi = findBlock(col, item);
  const blk = bs[bi]!;
  const pos = lowerBound(col, blk, item);
  if (pos === blk.length) blk.push(item);
  else blk.splice(pos, 0, item);
  if (pos === 0) hs[bi] = item;
  if (col._fm) col._fi++;
  else col._in++;
  if (blk.length > BLOCK_MAX) {
    const right = blk.splice(blk.length >>> 1);
    bs.splice(bi + 1, 0, right);
    hs.splice(bi + 1, 0, right[0]!);
  }
}

function indexRemove<T, K>(col: CollectionImpl<T, K>, item: T): void {
  const bs = col._bs;
  if (bs.length === 0) return;
  const bi = findBlock(col, item);
  const blk = bs[bi]!;
  const pos = lowerBound(col, blk, item);
  if (pos >= blk.length || totalCmp(col, blk[pos]!, item) !== 0) return;
  removeAt(col, bi, pos);
}

function removeAt<T, K>(col: CollectionImpl<T, K>, bi: number, pos: number): void {
  const bs = col._bs;
  const hs = col._hs;
  const blk = bs[bi]!;
  blk.splice(pos, 1);
  if (col._fm) col._fi--;
  else col._in--;
  if (blk.length === 0) {
    bs.splice(bi, 1);
    hs.splice(bi, 1);
    return;
  }
  if (pos === 0) hs[bi] = blk[0]!;
  if (blk.length < BLOCK_MIN && bs.length > 1) {
    if (bi + 1 < bs.length) {
      const right = bs[bi + 1]!;
      if (blk.length + right.length <= BLOCK_MAX) {
        for (let i = 0; i < right.length; i++) blk.push(right[i]!);
        bs.splice(bi + 1, 1);
        hs.splice(bi + 1, 1);
        return;
      }
    }
    if (bi > 0) {
      const left = bs[bi - 1]!;
      if (left.length + blk.length <= BLOCK_MAX) {
        for (let i = 0; i < blk.length; i++) left.push(blk[i]!);
        bs.splice(bi, 1);
        hs.splice(bi, 1);
      }
    }
  }
}

function lastFrontierItem<T, K>(col: CollectionImpl<T, K>): T {
  const bs = col._bs;
  const last = bs[bs.length - 1]!;
  return last[last.length - 1]!;
}

function trimFrontierTail<T, K>(col: CollectionImpl<T, K>): void {
  const bs = col._bs;
  const bi = bs.length - 1;
  const blk = bs[bi]!;
  removeAt(col, bi, blk.length - 1);
  col._fw = lastFrontierItem(col);
}

function quickselectTopW<T, K>(col: CollectionImpl<T, K>, arr: T[], k: number): void {
  let lo = 0;
  let hi = arr.length - 1;
  let maxDepth = 64;
  while (lo < hi) {
    if (maxDepth-- <= 0) {
      const slice = arr.slice(lo, hi + 1);
      slice.sort((a, b) => totalCmp(col, a, b));
      for (let i = 0; i < slice.length; i++) arr[lo + i] = slice[i]!;
      return;
    }
    const mid = (lo + hi) >>> 1;
    if (totalCmp(col, arr[mid]!, arr[lo]!) < 0) {
      const t = arr[lo]!;
      arr[lo] = arr[mid]!;
      arr[mid] = t;
    }
    if (totalCmp(col, arr[hi]!, arr[lo]!) < 0) {
      const t = arr[lo]!;
      arr[lo] = arr[hi]!;
      arr[hi] = t;
    }
    if (totalCmp(col, arr[hi]!, arr[mid]!) < 0) {
      const t = arr[mid]!;
      arr[mid] = arr[hi]!;
      arr[hi] = t;
    }
    if (hi - lo <= 2) return;
    const pivot = arr[mid]!;
    arr[mid] = arr[hi - 1]!;
    arr[hi - 1] = pivot;

    let i = lo;
    let j = hi - 1;
    for (;;) {
      while (totalCmp(col, arr[++i]!, pivot) < 0) {}
      while (totalCmp(col, arr[--j]!, pivot) > 0) {}
      if (i >= j) break;
      const tmp = arr[i]!;
      arr[i] = arr[j]!;
      arr[j] = tmp;
    }
    arr[hi - 1] = arr[i]!;
    arr[i] = pivot;

    if (i === k) return;
    if (i < k) lo = i + 1;
    else hi = i - 1;
  }
}

function buildFullIndex<T, K>(col: CollectionImpl<T, K>, items: T[]): void {
  const cmp = col._cmp;
  const gid = col._gid;
  items.sort((a, b) => {
    const d = cmp(a, b);
    if (d < 0) return -1;
    if (d > 0) return 1;
    return cmpKeys(col, gid(a), gid(b));
  });
  const bs = col._bs;
  const hs = col._hs;
  for (let i = 0; i < items.length; i += BLOCK_TARGET) {
    const blk = items.slice(i, i + BLOCK_TARGET);
    bs.push(blk);
    hs.push(blk[0]!);
  }
  col._in = items.length;
  col._fi = items.length;
  col._fm = false;
  col._fw = undefined;
}

function buildBulkIndex<T, K>(col: CollectionImpl<T, K>, items: T[], frontierW = FRONTIER_W): void {
  if (items.length <= frontierW) {
    buildFullIndex(col, items);
    return;
  }
  quickselectTopW(col, items, frontierW);
  const top = items.slice(0, frontierW);
  const cmp = col._cmp;
  const gid = col._gid;
  top.sort((a, b) => {
    const d = cmp(a, b);
    if (d < 0) return -1;
    if (d > 0) return 1;
    return cmpKeys(col, gid(a), gid(b));
  });
  const bs = col._bs;
  const hs = col._hs;
  for (let i = 0; i < top.length; i += BLOCK_TARGET) {
    const blk = top.slice(i, i + BLOCK_TARGET);
    bs.push(blk);
    hs.push(blk[0]!);
  }
  col._in = items.length;
  col._fi = frontierW;
  col._fm = true;
  col._fw = top[frontierW - 1]!;
}

function collectActiveItems<T, K>(col: CollectionImpl<T, K>): T[] {
  const fl = col._fl;
  const indexed: T[] = [];
  const dense = col._dense;
  if (dense !== undefined) {
    for (let i = 0; i < dense.length; i++) {
      const item = dense[i];
      if (item !== undefined && (fl === undefined || fl(item))) indexed.push(item);
    }
  } else {
    for (const item of col._by.values()) {
      if (fl === undefined || fl(item)) indexed.push(item);
    }
  }
  return indexed;
}

function refillFrontier<T, K>(col: CollectionImpl<T, K>, targetW = FRONTIER_W): void {
  col._bs.length = 0;
  col._hs.length = 0;
  col._fm = false;
  col._fw = undefined;
  col._fi = 0;
  const indexed = collectActiveItems(col);
  buildBulkIndex(col, indexed, targetW);
}

function promoteToFullIndex<T, K>(col: CollectionImpl<T, K>): void {
  if (!col._fm) return;
  col._bs.length = 0;
  col._hs.length = 0;
  col._fm = false;
  col._fw = undefined;
  col._fi = 0;
  const indexed = collectActiveItems(col);
  buildFullIndex(col, indexed);
}

function migrateDenseToMap<T, K>(col: CollectionImpl<T, K>): Map<K, T> {
  const dense = col._dense!;
  const by = col._by;
  for (let i = 0; i < dense.length; i++) {
    const item = dense[i];
    if (item !== undefined) by.set(i as unknown as K, item);
  }
  col._dense = undefined;
  col._denseSize = 0;
  return by;
}

function storeSet<T, K>(col: CollectionImpl<T, K>, id: K, item: T): void {
  const dense = col._dense;
  if (dense !== undefined) {
    if (item !== undefined && typeof id === 'number' && id >= 0 && (id | 0) === id) {
      if (id < dense.length) {
        if (dense[id] === undefined) col._denseSize++;
        dense[id] = item;
        return;
      }
      if (id === dense.length) {
        dense.push(item);
        col._denseSize++;
        return;
      }
    }
    migrateDenseToMap(col).set(id, item);
    return;
  }
  col._by.set(id, item);
}

function normK(k: number): number {
  return k > 0 ? Math.floor(k) : 0;
}

function extractTopK<T, K>(
  col: CollectionImpl<T, K>,
  k: number,
  ef: ((item: T) => boolean) | undefined,
): readonly T[] {
  return extractRange(col, 0, k, ef);
}

function extractRange<T, K>(
  col: CollectionImpl<T, K>,
  offset: number,
  limit: number,
  filter?: (item: T) => boolean,
): readonly T[] {
  if (limit === 0 || offset >= col._in) return EMPTY;
  if (col._fm && !filter && offset + limit > col._fi) {
    if (offset === 0 && limit <= FRONTIER_W) {
      refillFrontier(col, FRONTIER_W);
    } else {
      promoteToFullIndex(col);
    }
  }
  const origOffset = offset;
  const out: T[] = [];
  for (const block of col._bs) {
    if (!filter && offset >= block.length) {
      offset -= block.length;
      continue;
    }
    const start = filter ? 0 : offset;
    if (!filter) offset = 0;
    for (let i = start; i < block.length; i++) {
      const item = block[i]!;
      if (filter && !filter(item)) continue;
      if (offset > 0) {
        offset--;
        continue;
      }
      out.push(item);
      if (out.length === limit) return out;
    }
  }
  if (col._fm && filter && out.length < limit && col._fi < col._in) {
    promoteToFullIndex(col);
    return extractRange(col, origOffset, limit, filter);
  }
  return out.length === 0 ? EMPTY : out;
}

function arrEq<T>(a: readonly T[], b: readonly T[]): boolean {
  if (a === b) return true;
  const n = a.length;
  if (n !== b.length) return false;
  for (let i = 0; i < n; i++) {
    if (!Object.is(a[i], b[i])) return false;
  }
  return true;
}

function syncView<T, K>(col: CollectionImpl<T, K>, view: TopKSignal<T, K>, emit: boolean): void {
  const next = extractTopK(col, view._k, view._fl);
  view._d = false;
  view._rv = col._ver;
  if (arrEq(view._val, next)) return;
  if (emit) {
    emitAtom(view, next);
  } else {
    view._val = next;
    view._version++;
  }
}

function couldAffect<T, K>(
  col: CollectionImpl<T, K>,
  view: TopKSignal<T, K>,
  oldItem: T | undefined,
  newItem: T | undefined,
  oldIn: boolean,
  newIn: boolean,
): boolean {
  const k = view._k;
  if (k <= 0) return false;
  const ef = view._fl;
  const om = oldIn && (ef === undefined || ef(oldItem!));
  const nm = newIn && (ef === undefined || ef(newItem!));
  if (!om && !nm) return false;
  const cur = view._val;
  if (cur.length < k) return true;
  const boundary = cur[k - 1]!;
  if (om && totalCmp(col, oldItem!, boundary) <= 0) return true;
  if (nm && totalCmp(col, newItem!, boundary) < 0) return true;
  return false;
}

function markDirtyBatch<T, K>(col: CollectionImpl<T, K>, view: TopKSignal<T, K>): void {
  if (!view._d) {
    view._d = true;
    if (view._subs) propagate(view, view._subs, col._sc);
  }
  if (!col._fs) {
    col._fs = true;
    scheduleFlushHook(col._sc, col._fb);
  }
}

function notifyDelta<T, K>(
  col: CollectionImpl<T, K>,
  oldItem: T | undefined,
  newItem: T | undefined,
  oldIn: boolean,
  newIn: boolean,
): void {
  const wv = col._wv;
  if (wv.size === 0) return;
  const sc = col._sc;
  if (sc._batchDepth === 0) {
    if (wv.size === 1) {
      for (const v of wv) {
        if (couldAffect(col, v, oldItem, newItem, oldIn, newIn)) syncView(col, v, true);
      }
      return;
    }
    sc._batchDepth++;
    try {
      for (const v of wv) {
        if (couldAffect(col, v, oldItem, newItem, oldIn, newIn)) syncView(col, v, true);
      }
    } finally {
      endBatch(sc);
    }
    return;
  }
  for (const v of wv) {
    if (!v._d && couldAffect(col, v, oldItem, newItem, oldIn, newIn)) {
      markDirtyBatch(col, v);
    }
  }
}

function notifyAll<T, K>(col: CollectionImpl<T, K>): void {
  const wv = col._wv;
  if (wv.size === 0) return;
  const sc = col._sc;
  if (sc._batchDepth === 0) {
    if (wv.size === 1) {
      for (const v of wv) syncView(col, v, true);
      return;
    }
    sc._batchDepth++;
    try {
      for (const v of wv) syncView(col, v, true);
    } finally {
      endBatch(sc);
    }
    return;
  }
  for (const v of wv) markDirtyBatch(col, v);
}

function populateBulk<T, K>(col: CollectionImpl<T, K>, items: Iterable<T>): void {
  const fl = col._fl;
  if (col._by.size === 0 && col._dense === undefined && Array.isArray(items)) {
    const n = items.length;
    if (n > 0) {
      const gid = col._gid;
      let isDense = true;
      for (let i = 0; i < n; i++) {
        const item = items[i]!;
        if (item === undefined || gid(item) !== (i as unknown as K)) {
          isDense = false;
          break;
        }
      }
      if (isDense) {
        const dense = items.slice();
        col._dense = dense;
        col._denseSize = n;
        let indexed: T[];
        if (!fl) {
          indexed = dense.slice();
        } else {
          indexed = [];
          for (let i = 0; i < n; i++) {
            const item = dense[i]!;
            if (fl(item)) indexed.push(item);
          }
        }
        buildBulkIndex(col, indexed);
        return;
      }
    }
  }
  if (col._dense !== undefined) migrateDenseToMap(col);
  for (const item of items) col._by.set(col._gid(item), item);
  const indexed: T[] = [];
  for (const item of col._by.values()) {
    if (!fl || fl(item)) indexed.push(item);
  }
  buildBulkIndex(col, indexed);
}

const UNSET = /* @__PURE__ */ Symbol();
type BatchOp<T, K> = [K, T | typeof UNSET, T | typeof UNSET, boolean, boolean];

function replaceSameIdRaw<T, K>(
  col: CollectionImpl<T, K>,
  id: K,
  prev: T,
  next: T,
  oldIn: boolean,
  newIn: boolean,
): void {
  if (col._fm) {
    const fw = col._fw!;
    const oldInF = oldIn && totalCmp(col, prev, fw) <= 0;
    const newInF = newIn && totalCmp(col, next, fw) <= 0;
    if (oldInF && newInF) {
      let bi = findBlock(col, prev);
      const block = col._bs[bi]!;
      let pos = lowerBound(col, block, prev);
      if (totalCmp(col, prev, next) === 0) {
        block[pos] = next;
        if (pos === 0) col._hs[bi] = next;
      } else {
        indexInsert(col, next);
        if (col._bs[bi] !== block) bi++;
        const row = pos < block.length ? block[pos] : col._bs[bi + 1]![pos - block.length];
        if (!Object.is(row, prev)) pos++;
        if (pos >= block.length) {
          pos -= block.length;
          bi++;
        }
        removeAt(col, bi, pos);
      }
      if (Object.is(prev, fw)) col._fw = lastFrontierItem(col);
    } else if (oldInF) {
      indexRemove(col, prev);
      if (col._fi > 0) {
        if (Object.is(prev, fw)) col._fw = lastFrontierItem(col);
      } else {
        col._fw = undefined;
      }
    } else if (newInF) {
      indexInsert(col, next);
      if (col._fi > FRONTIER_MAX) trimFrontierTail(col);
    }
    col._in += (newIn ? 1 : 0) - (oldIn ? 1 : 0);
    storeSet(col, id, next);
    if (col._fi === 0) {
      if (col._in === 0) {
        col._fm = false;
        col._fw = undefined;
      } else {
        refillFrontier(col);
      }
    }
    return;
  }
  if (oldIn && newIn) {
    let bi = findBlock(col, prev);
    const block = col._bs[bi]!;
    let pos = lowerBound(col, block, prev);
    if (totalCmp(col, prev, next) === 0) {
      block[pos] = next;
      if (pos === 0) col._hs[bi] = next;
    } else {
      // Finish every comparison before removing the old row. Insertion can shift
      // its position by one and split at most one block.
      indexInsert(col, next);
      if (col._bs[bi] !== block) bi++;
      const row = pos < block.length ? block[pos] : col._bs[bi + 1]![pos - block.length];
      if (!Object.is(row, prev)) pos++;
      if (pos >= block.length) {
        pos -= block.length;
        bi++;
      }
      removeAt(col, bi, pos);
    }
  } else if (oldIn) {
    indexRemove(col, prev);
  } else if (newIn) {
    indexInsert(col, next);
  }
  storeSet(col, id, next);
}

function applyBatch<T, K>(
  col: CollectionImpl<T, K>,
  items: readonly T[],
  revision: number,
  removeId: K | typeof UNSET = UNSET,
): void {
  if (col._fm) promoteToFullIndex(col);
  if (col._dense !== undefined) migrateDenseToMap(col);
  const by = col._by;
  const fl = col._fl;
  const prep: [K, T, boolean][] = [];
  for (const item of items) prep.push([col._gid(item), item, fl === undefined || fl(item)]);
  if (col._ver !== revision) throw new Error('Collection changed');
  const log: BatchOp<T, K>[] = [];
  try {
    if (removeId !== UNSET && by.has(removeId)) {
      const prev = by.get(removeId) as T;
      const oldIn = fl === undefined || fl(prev);
      if (oldIn) indexRemove(col, prev);
      by.delete(removeId);
      log.push([removeId, prev, UNSET, oldIn, false]);
    }
    for (const [id, item, newIn] of prep) {
      const has = by.has(id);
      const prev = has ? (by.get(id) as T) : UNSET;
      if (has && Object.is(prev, item)) continue;
      const oldIn = has && (fl === undefined || fl(prev as T));
      if (!has) {
        if (newIn) indexInsert(col, item);
        by.set(id, item);
      } else {
        replaceSameIdRaw(col, id, prev as T, item, oldIn, newIn);
      }
      log.push([id, prev, item, oldIn, newIn]);
    }
  } catch (err) {
    for (let i = log.length - 1; i >= 0; i--) {
      const [id, prev, next, oldIn, newIn] = log[i]!;
      if (prev === UNSET) {
        if (newIn) indexRemove(col, next as T);
        by.delete(id);
      } else if (next === UNSET) {
        if (oldIn) indexInsert(col, prev);
        by.set(id, prev);
      } else {
        replaceSameIdRaw(col, id, next, prev, newIn, oldIn);
      }
    }
    throw err;
  }
  if (removeId !== UNSET && col._ko !== undefined) col._ko.delete(removeId);
  if (log.length > 0) col._publishBatch(log);
}

function replaceSameId<T, K>(col: CollectionImpl<T, K>, id: K, prev: T, next: T): void {
  const fl = col._fl;
  const oldIn = fl === undefined || fl(prev);
  const newIn = fl === undefined || fl(next);
  replaceSameIdRaw(col, id, prev, next, oldIn, newIn);
  col._publish(false, prev, next, oldIn, newIn, id);
}

class TopKSignal<T, K> extends AtomNode<readonly T[]> {
  declare _c: CollectionImpl<T, K>;
  declare _k: number;
  declare _fl: ((item: T) => boolean) | undefined;
  declare _rv: number;
  declare _d: boolean;
  declare _w: boolean;

  constructor(col: CollectionImpl<T, K>, k: number, fl: ((item: T) => boolean) | undefined) {
    super(col._sc, EMPTY, {
      onWatched: () => {
        this._w = true;
        col._wv.add(this);
        if (this._d || this._rv !== col._ver) syncView(col, this, false);
      },
      onUnwatched: () => {
        this._w = false;
        this._d = false;
        col._wv.delete(this);
      },
    });
    this.flags = (this.flags & ~F_MUTABLE) | F_EXTERNAL;
    this._scope._hasExt = true;
    this._c = col;
    this._k = k;
    this._fl = fl;
    this._rv = -1;
    this._d = false;
    this._w = false;
  }

  override get(): readonly T[] {
    const sc = this._scope;
    if (sc._draft) return sc._draft.readAtom(this);
    if (this._d || (!this._w && this._rv !== this._c._ver)) {
      syncView(this._c, this, false);
    }
    if (sc._sub) linkDep(this, sc._sub);
    return this._val;
  }

  override set(): void {
    throw new TypeError('[@zwire/core/collections] TopK signal is read-only');
  }

  override setValue(): void {
    throw new TypeError('[@zwire/core/collections] TopK signal is read-only');
  }
}

class CollectionImpl<T, K> implements Collection<T, K> {
  declare _sc: ScopeImpl;
  declare _gid: (item: T) => K;
  declare _cmp: (a: T, b: T) => number;
  declare _fl: ((item: T) => boolean) | undefined;
  declare _by: Map<K, T>;
  declare _dense: (T | undefined)[] | undefined;
  declare _denseSize: number;
  declare _hs: T[];
  declare _bs: T[][];
  declare _in: number;
  declare _fi: number;
  declare _fm: boolean;
  declare _fw: T | undefined;
  declare _ver: number;
  declare _ko: Map<K, number> | undefined;
  declare _ks: number;
  declare _vc: Map<number, WeakRef<TopKSignal<T, K>>>;
  declare _wv: Set<TopKSignal<T, K>>;
  declare _fs: boolean;
  declare _fb: () => void;

  constructor(options: CollectionOptions<T, K>) {
    this._sc = resolveScope(options.scope);
    this._gid = options.getId;
    this._cmp = options.compare;
    this._fl = options.filter;
    this._by = new Map<K, T>();
    this._dense = undefined;
    this._denseSize = 0;
    this._hs = [];
    this._bs = [];
    this._in = 0;
    this._fi = 0;
    this._fm = false;
    this._fw = undefined;
    this._ver = 0;
    this._ko = undefined;
    this._ks = 0;
    this._vc = new Map<number, WeakRef<TopKSignal<T, K>>>();
    this._wv = new Set<TopKSignal<T, K>>();
    this._fs = false;
    this._fb = () => {
      this._fs = false;
      for (const v of this._wv) {
        if (v._d) syncView(this, v, true);
      }
    };

    if (options.initial !== undefined) {
      populateBulk(this, options.initial);
    }
  }

  _publish(all: boolean, old?: T, next?: T, oldIn = false, newIn = false, _key?: K): void {
    this._ver++;
    if (all) notifyAll(this);
    else if ((oldIn || newIn) && this._wv.size > 0) notifyDelta(this, old, next, oldIn, newIn);
  }

  _publishBatch(deltas: readonly BatchOp<T, K>[]): void {
    this._ver++;
    if (this._wv.size === 0) return;
    runBatch(this._sc, () => {
      for (const [, old, next, oldIn, newIn] of deltas) {
        if (oldIn || newIn) {
          notifyDelta(
            this,
            old === UNSET ? undefined : old,
            next === UNSET ? undefined : next,
            oldIn,
            newIn,
          );
        }
      }
    });
  }

  get size(): number {
    return this._dense !== undefined ? this._denseSize : this._by.size;
  }

  get indexedSize(): number {
    return this._in;
  }

  get(id: K): T | undefined {
    const dense = this._dense;
    if (dense !== undefined) {
      if (typeof id === 'number' && id >= 0 && id < dense.length && (id | 0) === id) {
        return dense[id];
      }
      return undefined;
    }
    return this._by.get(id);
  }

  has(id: K): boolean {
    const dense = this._dense;
    if (dense !== undefined) {
      return (
        typeof id === 'number' &&
        id >= 0 &&
        id < dense.length &&
        (id | 0) === id &&
        dense[id] !== undefined
      );
    }
    return this._by.has(id);
  }

  insert(item: T): void {
    this.upsert(item);
  }

  upsert(item: T): void {
    const id = this._gid(item);
    const fl = this._fl;
    const dense = this._dense;
    if (dense !== undefined) {
      if (typeof id === 'number' && id >= 0 && id < dense.length && (id | 0) === id) {
        const prev = dense[id];
        if (prev !== undefined) {
          if (Object.is(prev, item)) return;
          replaceSameId(this, id, prev, item);
          return;
        }
        const newIn = fl === undefined || fl(item);
        if (newIn) {
          if (this._fm) {
            if (totalCmp(this, item, this._fw!) < 0) {
              indexInsert(this, item);
              if (this._fi > FRONTIER_MAX) trimFrontierTail(this);
            }
            this._in++;
          } else {
            indexInsert(this, item);
          }
        }
        storeSet(this, id, item);
        this._publish(false, undefined, item, false, newIn, id);
        return;
      }
      const newIn = fl === undefined || fl(item);
      if (newIn) {
        if (this._fm) {
          if (totalCmp(this, item, this._fw!) < 0) {
            indexInsert(this, item);
            if (this._fi > FRONTIER_MAX) trimFrontierTail(this);
          }
          this._in++;
        } else {
          indexInsert(this, item);
        }
      }
      storeSet(this, id, item);
      this._publish(false, undefined, item, false, newIn, id);
      return;
    }
    const by = this._by;
    const prev = by.get(id);
    if (prev === undefined && !by.has(id)) {
      const newIn = fl === undefined || fl(item);
      if (newIn) {
        if (this._fm) {
          if (totalCmp(this, item, this._fw!) < 0) {
            indexInsert(this, item);
            if (this._fi > FRONTIER_MAX) trimFrontierTail(this);
          }
          this._in++;
        } else {
          indexInsert(this, item);
        }
      }
      by.set(id, item);
      this._publish(false, undefined, item, false, newIn, id);
      return;
    }
    if (Object.is(prev, item)) return;
    replaceSameId(this, id, prev as T, item);
  }

  insertMany(items: Iterable<T> | readonly T[]): void {
    this.upsertMany(items);
  }

  upsertMany(items: Iterable<T> | readonly T[]): void {
    const arr = Array.isArray(items) ? (items as readonly T[]) : Array.from(items);
    const len = arr.length;
    if (len === 0) return;
    if (len === 1) {
      this.upsert(arr[0]!);
      return;
    }
    const revision = this._ver;
    const curSize = this.size;
    if (curSize === 0 || (len > 32 && len * 4 > curSize)) {
      const stage = new CollectionImpl<T, K>({
        scope: this._sc,
        getId: this._gid,
        compare: this._cmp,
        filter: this._fl,
      });
      if (curSize > 0) {
        if (this._dense !== undefined) {
          for (let i = 0; i < this._dense.length; i++) {
            const it = this._dense[i];
            if (it !== undefined) stage._by.set(i as unknown as K, it);
          }
        } else {
          stage._by = new Map(this._by);
        }
      }
      stage._ko = this._ko && new Map(this._ko);
      stage._ks = this._ks;
      populateBulk(stage, arr);
      this.commitIndex(stage, revision);
      return;
    }
    applyBatch(this, arr, revision);
  }

  protected commitIndex(stage: CollectionImpl<T, K>, revision: number): void {
    if (this._ver !== revision) throw new Error('Collection changed');
    this._by = stage._by;
    this._dense = stage._dense;
    this._denseSize = stage._denseSize;
    this._bs = stage._bs;
    this._hs = stage._hs;
    this._in = stage._in;
    this._fi = stage._fi;
    this._fm = stage._fm;
    this._fw = stage._fw;
    this._ko = stage._ko;
    this._ks = stage._ks;
    this._cmp = stage._cmp;
    this._fl = stage._fl;
    this._publish(true);
  }

  update(id: K, patchOrUpdater: Partial<T> | ((prev: T) => T)): boolean {
    const dense = this._dense;
    let prev: T;
    if (dense !== undefined) {
      if (!(typeof id === 'number' && id >= 0 && id < dense.length && (id | 0) === id)) {
        return false;
      }
      const p = dense[id];
      if (p === undefined) return false;
      prev = p;
    } else {
      if (!this._by.has(id)) return false;
      prev = this._by.get(id) as T;
    }
    const revision = this._ver;
    const next =
      typeof patchOrUpdater === 'function' ? patchOrUpdater(prev) : { ...prev, ...patchOrUpdater };
    if (Object.is(prev, next)) return true;
    const nextId = this._gid(next);
    if (this._ver !== revision) throw new Error('Collection changed');
    if (Object.is(id, nextId)) {
      replaceSameId(this, id, prev, next);
    } else {
      applyBatch(this, [next], revision, id);
    }
    return true;
  }

  delete(id: K): boolean {
    const dense = this._dense;
    let prev: T;
    if (dense !== undefined) {
      if (!(typeof id === 'number' && id >= 0 && id < dense.length && (id | 0) === id)) {
        return false;
      }
      const p = dense[id];
      if (p === undefined) return false;
      prev = p;
    } else {
      if (!this._by.has(id)) return false;
      prev = this._by.get(id) as T;
    }
    const oldIn = this._fl === undefined || this._fl(prev);
    if (oldIn) {
      if (this._fm) {
        const fw = this._fw!;
        if (totalCmp(this, prev, fw) <= 0) {
          indexRemove(this, prev);
          if (this._fi > 0) {
            if (Object.is(prev, fw)) this._fw = lastFrontierItem(this);
          } else {
            this._fw = undefined;
          }
        }
        this._in--;
      } else {
        indexRemove(this, prev);
      }
    }
    if (dense !== undefined) {
      dense[id as unknown as number] = undefined;
      this._denseSize--;
    } else {
      this._by.delete(id);
    }
    if (this._fm && this._fi === 0) {
      if (this._in === 0) {
        this._fm = false;
        this._fw = undefined;
      } else {
        refillFrontier(this);
      }
    }
    this._publish(false, prev, undefined, oldIn, false, id);
    if (this._ko !== undefined) this._ko.delete(id);
    return true;
  }

  clear(): void {
    if (this.size === 0) return;
    const hadIdx = this._in > 0;
    this._by.clear();
    this._dense = undefined;
    this._denseSize = 0;
    this._hs.length = 0;
    this._bs.length = 0;
    this._in = 0;
    this._fi = 0;
    this._fm = false;
    this._fw = undefined;
    if (this._ko !== undefined) this._ko.clear();
    for (const [k, ref] of this._vc) {
      const sig = ref.deref();
      if (sig === undefined) {
        this._vc.delete(k);
      } else if (!sig._w) {
        sig._val = EMPTY;
        sig._rv = -1;
      }
    }
    this._publish(hadIdx);
  }

  topK(k: number, options?: TopKOptions<T>): Computed<readonly T[]> {
    const nk = normK(k);
    const ef = options?.filter;
    if (ef !== undefined) return new TopKSignal<T, K>(this, nk, ef);
    let sig = this._vc.get(nk)?.deref();
    if (sig === undefined) {
      if (this._vc.size >= MAX_TOPK_CACHE) {
        for (const [ck, ref] of this._vc) {
          const cs = ref.deref();
          if (cs === undefined || !cs._w) {
            this._vc.delete(ck);
            if (this._vc.size < MAX_TOPK_CACHE) break;
          }
        }
      }
      sig = new TopKSignal<T, K>(this, nk, undefined);
      this._vc.set(nk, new WeakRef(sig));
    }
    return sig;
  }

  getTopK(k: number, options?: TopKOptions<T>): readonly T[] {
    const nk = normK(k);
    const ef = options?.filter;
    if (ef === undefined) {
      const cached = this._vc.get(nk)?.deref();
      if (cached !== undefined && !cached._d && cached._rv === this._ver) {
        return cached._val;
      }
    }
    return extractTopK(this, nk, ef);
  }

  subscribeTopK(
    k: number,
    listener: Subscriber<readonly T[]>,
    options?: TopKOptions<T>,
  ): Unsubscribe {
    return this.topK(k, options).subscribe(listener);
  }
}

/* @__NO_SIDE_EFFECTS__ */
export function createCollection<T, K = number>(
  options: CollectionOptions<T, K>,
): Collection<T, K> {
  return new CollectionImpl<T, K>(options);
}

type ChangeListener<T, K> = (changes: readonly CollectionChange<T, K>[]) => void;

class QueryCollectionImpl<T, K> extends CollectionImpl<T, K> implements QueryCollection<T, K> {
  declare _revision?: AtomNode<number>;
  declare _ksMap?: Map<K, WeakRef<AtomNode<number>>>;
  declare _ch?: Set<ChangeListener<T, K>>;
  declare _cq?: (readonly [readonly CollectionChange<T, K>[], readonly ChangeListener<T, K>[]])[];
  private sizeView?: Computed<number>;
  private indexedSizeView?: Computed<number>;

  /** Delivers in commit order: a listener's own writes queue behind the change being delivered. */
  private _emit(changes: readonly CollectionChange<T, K>[]): void {
    const entry = [changes, [...this._ch!]] as const;
    if (this._cq !== undefined) {
      this._cq.push(entry);
      return;
    }
    for (const [batch, listeners] of (this._cq = [entry])) {
      for (const listener of listeners) {
        if (!this._ch?.has(listener)) continue;
        try {
          listener(batch);
        } catch (err) {
          // Surface at the flush, like effect errors: siblings and rollbacks must finish.
          scheduleFlushHook(this._sc, () => {
            throw err;
          });
        }
      }
    }
    this._cq = undefined;
  }

  /** Emits inside the batch, before effects can commit follow-up writes. */
  private _track<R>(run: () => R, changes: () => readonly CollectionChange<T, K>[]): R {
    return runBatch(this._sc, () => {
      const ver = this._ver;
      const out = run();
      if (this._ver !== ver && this._ch !== undefined) this._emit(changes());
      return out;
    });
  }

  subscribeChanges(listener: (changes: readonly CollectionChange<T, K>[]) => void): Unsubscribe {
    const ch = (this._ch ??= new Set());
    ch.add(listener);
    return () => {
      ch.delete(listener);
      if (ch.size === 0) this._ch = undefined;
    };
  }

  override upsert(item: T): void {
    if (this._ch === undefined) super.upsert(item);
    else
      this._track(
        () => super.upsert(item),
        () => [{ op: 'upsert', item }],
      );
  }

  override upsertMany(items: Iterable<T> | readonly T[]): void {
    const arr = Array.isArray(items) ? (items as readonly T[]) : Array.from(items);
    // A single row is routed through upsert(), which emits by itself.
    if (this._ch === undefined || arr.length < 2) {
      super.upsertMany(arr);
      return;
    }
    this._track(
      () => super.upsertMany(arr),
      () => arr.map((item) => ({ op: 'upsert', item })),
    );
  }

  override update(id: K, patchOrUpdater: Partial<T> | ((prev: T) => T)): boolean {
    if (this._ch === undefined) return super.update(id, patchOrUpdater);
    let item!: T;
    return this._track(
      () =>
        super.update(
          id,
          (prev) =>
            (item =
              typeof patchOrUpdater === 'function'
                ? patchOrUpdater(prev)
                : { ...prev, ...patchOrUpdater }),
        ),
      () =>
        Object.is(id, this._gid(item))
          ? [{ op: 'upsert', item }]
          : [
              { op: 'delete', id },
              { op: 'upsert', item },
            ],
    );
  }

  override delete(id: K): boolean {
    if (this._ch === undefined) return super.delete(id);
    return this._track(
      () => super.delete(id),
      () => [{ op: 'delete', id }],
    );
  }

  override clear(): void {
    if (this._ch === undefined) super.clear();
    else
      this._track(
        () => super.clear(),
        () => [{ op: 'clear' }],
      );
  }

  private _keyAtom(id: K): AtomNode<number> {
    let map = this._ksMap;
    const hit = map?.get(id)?.deref();
    if (hit !== undefined) return hit;
    if (map === undefined) {
      map = new Map();
      this._ksMap = map;
    } else if (map.size >= 128) {
      for (const [k, ref] of map) {
        if (ref.deref() === undefined) map.delete(k);
      }
    }
    const atom = createAtom(this._sc, 0);
    map.set(id, new WeakRef(atom));
    return atom;
  }

  private _bumpKey(id: K): void {
    const map = this._ksMap;
    if (map === undefined) return;
    const ref = map.get(id);
    if (ref === undefined) return;
    const atom = ref.deref();
    if (atom !== undefined) emitAtom(atom, atom._val + 1);
    else map.delete(id);
  }

  private _bumpAllKeys(): void {
    const map = this._ksMap;
    if (map === undefined || map.size === 0) return;
    for (const [k, ref] of map) {
      const atom = ref.deref();
      if (atom !== undefined) emitAtom(atom, atom._val + 1);
      else map.delete(k);
    }
  }

  override _publish(all: boolean, old?: T, next?: T, oldIn = false, newIn = false, key?: K): void {
    const revision = this._revision;
    const hasKeys = this._ksMap !== undefined && this._ksMap.size > 0;
    if (!revision && !hasKeys) {
      super._publish(all, old, next, oldIn, newIn, key);
      return;
    }
    runBatch(this._sc, () => {
      if (revision) emitAtom(revision, this._ver + 1);
      if (hasKeys) {
        if (all || (key === undefined && old === undefined && next === undefined)) {
          this._bumpAllKeys();
        } else if (key !== undefined) {
          this._bumpKey(key);
        } else {
          if (old !== undefined) this._bumpKey(this._gid(old));
          if (next !== undefined) this._bumpKey(this._gid(next));
        }
      }
      super._publish(all, old, next, oldIn, newIn, key);
    });
  }

  override _publishBatch(deltas: readonly BatchOp<T, K>[]): void {
    const revision = this._revision;
    const hasKeys = this._ksMap !== undefined && this._ksMap.size > 0;
    if (!revision && !hasKeys) {
      super._publishBatch(deltas);
      return;
    }
    runBatch(this._sc, () => {
      if (revision) emitAtom(revision, this._ver + 1);
      if (hasKeys) {
        for (const [id] of deltas) this._bumpKey(id);
      }
      super._publishBatch(deltas);
    });
  }

  private query<R>(read: () => R, equals?: (a: R, b: R) => boolean): Computed<R> {
    const revision = (this._revision ??= createAtom(this._sc, this._ver));
    return new ComputedNode(
      this._sc,
      () => {
        revision.get();
        return read();
      },
      { equals },
    );
  }

  get sizeSignal(): Computed<number> {
    return (this.sizeView ??= this.query(() => this.size));
  }

  get indexedSizeSignal(): Computed<number> {
    return (this.indexedSizeView ??= this.query(() => this.indexedSize));
  }

  getSignal(id: K): Computed<T | undefined> {
    return new ComputedNode(this._sc, () => {
      this._keyAtom(id).get();
      return this.get(id);
    });
  }

  hasSignal(id: K): Computed<boolean> {
    return new ComputedNode(this._sc, () => {
      this._keyAtom(id).get();
      return this.has(id);
    });
  }

  range(offset: number, limit: number, options?: TopKOptions<T>): Computed<readonly T[]> {
    return this.query(() => this.getRange(offset, limit, options), arrEq);
  }

  getRange(offset: number, limit: number, options?: TopKOptions<T>): readonly T[] {
    return extractRange(this, normK(offset), normK(limit), options?.filter);
  }

  *values(): IterableIterator<T> {
    if (this._fm) promoteToFullIndex(this);
    for (const block of this._bs) yield* block;
  }

  [Symbol.iterator](): IterableIterator<T> {
    return this.values();
  }

  setFilter(filter?: (item: T) => boolean): void {
    this.reindex(this._cmp, filter);
  }

  setCompare(compare: (a: T, b: T) => number): void {
    this.reindex(compare, this._fl);
  }

  private reindex(compare: (a: T, b: T) => number, filter?: (item: T) => boolean): void {
    // Build the replacement before swapping so a throwing user callback preserves the old index.
    const revision = this._ver;
    const index = new CollectionImpl<T, K>({ getId: this._gid, compare, filter, scope: this._sc });
    index._ko = this._ko && new Map(this._ko);
    index._ks = this._ks;
    const sorted: T[] = [];
    if (this._dense !== undefined) {
      for (let i = 0; i < this._dense.length; i++) {
        const item = this._dense[i];
        if (item !== undefined && (!filter || filter(item))) sorted.push(item);
      }
    } else {
      for (const item of this._by.values()) {
        if (!filter || filter(item)) sorted.push(item);
      }
    }
    buildBulkIndex(index, sorted);
    index._by = this._by;
    index._dense = this._dense;
    index._denseSize = this._denseSize;
    this.commitIndex(index, revision);
  }
}

/** Creates a sorted collection with reactive point, count, and window queries. */
/* @__NO_SIDE_EFFECTS__ */
export function createQueryCollection<T, K = number>(
  options: CollectionOptions<T, K>,
): QueryCollection<T, K> {
  return new QueryCollectionImpl(options);
}

/** An OptimisticLayer or a compatible scope-bound intent writer. */
interface IntentWriter {
  update<V>(target: WritableSignal<V>, apply: (previous: V) => V): void;
}

export interface TransactionalCollection<T, K> {
  readonly size: number;
  readonly indexedSize: number;
  readonly sizeSignal: Computed<number>;
  readonly indexedSizeSignal: Computed<number>;
  get(id: K): T | undefined;
  has(id: K): boolean;
  getTopK(k: number, options?: TopKOptions<T>): readonly T[];
  topK(k: number, options?: TopKOptions<T>): Computed<readonly T[]>;
  getRange(offset: number, limit: number, options?: TopKOptions<T>): readonly T[];
  range(offset: number, limit: number, options?: TopKOptions<T>): Computed<readonly T[]>;
  getSignal(id: K): Computed<T | undefined>;
  hasSignal(id: K): Computed<boolean>;
  upsert(item: T, layer?: IntentWriter): void;
  upsertMany(items: Iterable<T>, layer?: IntentWriter): void;
  update(id: K, change: (previous: T) => T, layer?: IntentWriter): void;
  delete(id: K, layer?: IntentWriter): void;
  clear(layer?: IntentWriter): void;
  setFilter(filter?: (item: T) => boolean): void;
  setCompare(compare: (a: T, b: T) => number): void;
  subscribeChanges(listener: (changes: readonly CollectionChange<T, K>[]) => void): Unsubscribe;
}

const TOMBSTONE = /* @__PURE__ */ Symbol();
type OverlayEntry<T> = T | typeof TOMBSTONE;

interface OverlayState<T, K> {
  readonly rev: number;
  readonly delta: ReadonlyMap<K, OverlayEntry<T>>;
}

/** An incremental base-plus-overlay collection for speculative edits, atomic drafts, and authoritative rebases. */
export function createTransactionalCollection<T, K = number>(
  options: CollectionOptions<T, K>,
): TransactionalCollection<T, K> {
  const { getId, compare } = options;
  let activeFilter = options.filter;
  const scope = resolveScope(options.scope);
  const base = new QueryCollectionImpl<T, K>({
    scope,
    getId,
    compare,
    filter: activeFilter,
    initial: options.initial,
  });
  const EMPTY_DELTA: ReadonlyMap<K, OverlayEntry<T>> = new Map();
  const overlay = createAtom<OverlayState<T, K>>(scope, { rev: base._ver, delta: EMPTY_DELTA });
  let activeUndo: Map<K, OverlayEntry<T>> | undefined;
  let activeOnSW: unknown;

  function captureUndo(keys: readonly K[]): void {
    const onStoreWrite = scope._inst?.onStoreWrite;
    if (onStoreWrite === undefined) return;
    const first = activeUndo === undefined || activeOnSW !== onStoreWrite;
    if (first) {
      activeUndo = new Map<K, OverlayEntry<T>>();
      activeOnSW = onStoreWrite;
      scheduleFlushHook(scope, () => {
        activeUndo = undefined;
        activeOnSW = undefined;
      });
    }
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i]!;
      if (!activeUndo!.has(k)) {
        activeUndo!.set(k, base.has(k) ? (base.get(k) as T) : TOMBSTONE);
      }
    }
    if (first) {
      onStoreWrite(draftTarget, activeUndo, new Map(activeUndo));
    }
  }

  type DraftOverlayState = readonly [
    base: ReadonlyMap<K, OverlayEntry<T>>,
    writes: Map<K, OverlayEntry<T>>,
  ];

  function mergedDraftDelta(state: DraftOverlayState): ReadonlyMap<K, OverlayEntry<T>> {
    const [b, w] = state;
    if (w.size === 0) return b;
    if (b.size === 0) return w;
    const merged = new Map(b);
    for (const [k, v] of w) merged.set(k, v);
    return merged;
  }

  const draftTarget: DraftStoreTarget<DraftOverlayState | ReadonlyMap<K, OverlayEntry<T>>> = {
    _dep: overlay as unknown as AtomNode<number>,
    _draftRead(mode) {
      return [
        mode === 'effective' ? overlay._val.delta : EMPTY_DELTA,
        new Map<K, OverlayEntry<T>>(),
      ] as const;
    },
    _draftVersion(mode) {
      return mode === 'effective' ? overlay._version : getCommittedVersion(overlay);
    },
    _draftCommit(payload) {
      const delta = Array.isArray(payload)
        ? (payload[1] as ReadonlyMap<K, OverlayEntry<T>>)
        : (payload as ReadonlyMap<K, OverlayEntry<T>>);
      if (delta === activeUndo) {
        activeUndo = undefined;
        activeOnSW = undefined;
      } else if (delta.size > 0 && scope._inst?.onStoreWrite !== undefined) {
        captureUndo(Array.from(delta.keys()));
      }
      if (delta.size === 0) return;
      runBatch(scope, () => {
        const prevVer = base._ver;
        for (const [k, entry] of delta) {
          if (entry === TOMBSTONE) {
            base.delete(k);
          } else {
            base.upsert(entry);
          }
        }
        if (base._ver !== prevVer) {
          overlay.setValue({ rev: base._ver, delta: EMPTY_DELTA });
        }
      });
    },
  };

  function readDraftState(draft: NonNullable<ScopeImpl['_draft']>): DraftOverlayState {
    const raw = draft.readStore(draftTarget);
    return Array.isArray(raw)
      ? (raw as DraftOverlayState)
      : [EMPTY_DELTA, new Map(raw as ReadonlyMap<K, OverlayEntry<T>>)];
  }

  function currentDelta(): ReadonlyMap<K, OverlayEntry<T>> {
    const draft = scope._draft;
    if (draft !== undefined) {
      return mergedDraftDelta(readDraftState(draft));
    }
    return overlay.get().delta;
  }

  function lookupInDelta(delta: ReadonlyMap<K, OverlayEntry<T>>, id: K): OverlayEntry<T> {
    if (delta.size > 0 && delta.has(id)) {
      return delta.get(id)!;
    }
    return base.has(id) ? (base.get(id) as T) : TOMBSTONE;
  }

  function matchesIndex(item: T): boolean {
    return activeFilter === undefined || activeFilter(item);
  }

  function computeSize(delta: ReadonlyMap<K, OverlayEntry<T>>): number {
    let sz = base.size;
    if (delta.size > 0) {
      for (const [k, entry] of delta) {
        const inBase = base.has(k);
        if (entry === TOMBSTONE) {
          if (inBase) sz--;
        } else if (!inBase) {
          sz++;
        }
      }
    }
    return sz;
  }

  function computeIndexedSize(delta: ReadonlyMap<K, OverlayEntry<T>>): number {
    let sz = base.indexedSize;
    if (delta.size > 0) {
      for (const [k, entry] of delta) {
        const prev = base.has(k) ? (base.get(k) as T) : undefined;
        const wasIn = prev !== undefined && matchesIndex(prev);
        const nowIn = entry !== TOMBSTONE && matchesIndex(entry);
        if (wasIn && !nowIn) sz--;
        else if (!wasIn && nowIn) sz++;
      }
    }
    return sz;
  }

  function getRangeWithDelta(
    offset: number,
    limit: number,
    delta: ReadonlyMap<K, OverlayEntry<T>>,
    viewFilter?: (item: T) => boolean,
  ): readonly T[] {
    if (limit === 0) return EMPTY;
    const need = offset + limit;
    if (delta.size === 0) {
      if (viewFilter === undefined) return base.getRange(offset, limit);
      return base.getRange(offset, limit, { filter: viewFilter });
    }
    const baseSlice =
      viewFilter === undefined
        ? base.getRange(0, need + delta.size)
        : base.getTopK(need + delta.size, { filter: viewFilter });
    const merged: T[] = [];
    for (let i = 0; i < baseSlice.length; i++) {
      const row = baseSlice[i]!;
      if (!delta.has(getId(row))) merged.push(row);
    }
    for (const entry of delta.values()) {
      if (
        entry !== TOMBSTONE &&
        matchesIndex(entry) &&
        (viewFilter === undefined || viewFilter(entry))
      ) {
        merged.push(entry);
      }
    }
    merged.sort((a, b) => totalCmp(base, a, b));
    if (offset >= merged.length) return EMPTY;
    return merged.slice(offset, need);
  }

  function allBaseKeys(): K[] {
    const keys: K[] = [];
    if (base._dense !== undefined) {
      for (let i = 0; i < base._dense.length; i++) {
        if (base._dense[i] !== undefined) keys.push(i as unknown as K);
      }
    } else {
      for (const k of base._by.keys()) keys.push(k);
    }
    return keys;
  }

  function makeRangeSignal(
    offset: number,
    limit: number,
    viewFilter?: (item: T) => boolean,
  ): Computed<readonly T[]> {
    const no = normK(offset);
    const nl = normK(limit);
    const baseView =
      viewFilter !== undefined
        ? base.range(no, nl, { filter: viewFilter })
        : no === 0
          ? base.topK(nl)
          : base.range(no, nl);
    return new ComputedNode(
      scope,
      () => {
        const draft = scope._draft;
        if (draft !== undefined) {
          return getRangeWithDelta(no, nl, mergedDraftDelta(readDraftState(draft)), viewFilter);
        }
        const ov = overlay.get();
        if (ov.delta.size === 0) {
          return baseView.get();
        }
        return getRangeWithDelta(no, nl, ov.delta, viewFilter);
      },
      { equals: arrEq },
    );
  }

  let sizeSig: Computed<number> | undefined;
  let indexedSizeSig: Computed<number> | undefined;

  return {
    get(id) {
      const delta = currentDelta();
      if (delta.size > 0 && delta.has(id)) {
        const entry = delta.get(id)!;
        return entry === TOMBSTONE ? undefined : entry;
      }
      return base.get(id);
    },
    has(id) {
      const delta = currentDelta();
      if (delta.size > 0 && delta.has(id)) {
        return delta.get(id) !== TOMBSTONE;
      }
      return base.has(id);
    },
    get size() {
      return computeSize(currentDelta());
    },
    get indexedSize() {
      return computeIndexedSize(currentDelta());
    },
    getTopK(k, opts) {
      return getRangeWithDelta(0, normK(k), currentDelta(), opts?.filter);
    },
    topK(k, opts) {
      return makeRangeSignal(0, k, opts?.filter);
    },
    getRange(offset, limit, opts) {
      return getRangeWithDelta(normK(offset), normK(limit), currentDelta(), opts?.filter);
    },
    range(offset, limit, opts) {
      return makeRangeSignal(offset, limit, opts?.filter);
    },
    getSignal(id) {
      const baseSig = base.getSignal(id);
      return new ComputedNode(scope, () => {
        const draft = scope._draft;
        if (draft !== undefined) {
          const delta = mergedDraftDelta(readDraftState(draft));
          if (delta.has(id)) {
            const entry = delta.get(id)!;
            return entry === TOMBSTONE ? undefined : entry;
          }
          return base.get(id);
        }
        const ov = overlay.get();
        if (ov.delta.size > 0 && ov.delta.has(id)) {
          const entry = ov.delta.get(id)!;
          return entry === TOMBSTONE ? undefined : entry;
        }
        return baseSig.get();
      });
    },
    hasSignal(id) {
      const baseSig = base.hasSignal(id);
      return new ComputedNode(scope, () => {
        const draft = scope._draft;
        if (draft !== undefined) {
          const delta = mergedDraftDelta(readDraftState(draft));
          if (delta.has(id)) return delta.get(id) !== TOMBSTONE;
          return base.has(id);
        }
        const ov = overlay.get();
        if (ov.delta.size > 0 && ov.delta.has(id)) {
          return ov.delta.get(id) !== TOMBSTONE;
        }
        return baseSig.get();
      });
    },
    get sizeSignal() {
      if (sizeSig === undefined) {
        const baseSig = base.sizeSignal;
        sizeSig = new ComputedNode(scope, () => {
          const draft = scope._draft;
          if (draft !== undefined) {
            return computeSize(mergedDraftDelta(readDraftState(draft)));
          }
          const ov = overlay.get();
          if (ov.delta.size === 0) return baseSig.get();
          return computeSize(ov.delta);
        });
      }
      return sizeSig;
    },
    get indexedSizeSignal() {
      if (indexedSizeSig === undefined) {
        const baseSig = base.indexedSizeSignal;
        indexedSizeSig = new ComputedNode(scope, () => {
          const draft = scope._draft;
          if (draft !== undefined) {
            return computeIndexedSize(mergedDraftDelta(readDraftState(draft)));
          }
          const ov = overlay.get();
          if (ov.delta.size === 0) return baseSig.get();
          return computeIndexedSize(ov.delta);
        });
      }
      return indexedSizeSig;
    },
    upsert(item, layer) {
      const id = getId(item);
      if (layer !== undefined) {
        layer.update(overlay, (prev) => {
          const cur = lookupInDelta(prev.delta, id);
          if (cur !== TOMBSTONE && Object.is(cur, item)) return prev;
          const nextDelta = new Map(prev.delta);
          nextDelta.set(id, item);
          return { rev: prev.rev, delta: nextDelta };
        });
        return;
      }
      const draft = scope._draft;
      if (draft !== undefined) {
        const state = readDraftState(draft);
        const cur = lookupInDelta(mergedDraftDelta(state), id);
        if (cur !== TOMBSTONE && Object.is(cur, item)) return;
        const nextWrites = new Map(state[1]);
        nextWrites.set(id, item);
        draft.writeStore(draftTarget, [state[0], nextWrites], true);
        return;
      }
      if (base.has(id) && Object.is(base.get(id), item)) return;
      captureUndo([id]);
      runBatch(scope, () => {
        base.upsert(item);
        overlay.setValue({ rev: base._ver, delta: EMPTY_DELTA });
      });
    },
    upsertMany(items, layer) {
      const list = Array.isArray(items) ? (items as T[]) : Array.from(items);
      if (list.length === 0) return;
      if (layer !== undefined) {
        layer.update(overlay, (prev) => {
          let nextDelta: Map<K, OverlayEntry<T>> | undefined;
          for (let i = 0; i < list.length; i++) {
            const item = list[i]!;
            const id = getId(item);
            const cur = lookupInDelta(nextDelta ?? prev.delta, id);
            if (cur !== TOMBSTONE && Object.is(cur, item)) continue;
            nextDelta ??= new Map(prev.delta);
            nextDelta.set(id, item);
          }
          return nextDelta === undefined ? prev : { rev: prev.rev, delta: nextDelta };
        });
        return;
      }
      const draft = scope._draft;
      if (draft !== undefined) {
        const state = readDraftState(draft);
        const merged = mergedDraftDelta(state);
        let nextWrites: Map<K, OverlayEntry<T>> | undefined;
        for (let i = 0; i < list.length; i++) {
          const item = list[i]!;
          const id = getId(item);
          const cur =
            nextWrites !== undefined && nextWrites.has(id)
              ? nextWrites.get(id)!
              : lookupInDelta(merged, id);
          if (cur !== TOMBSTONE && Object.is(cur, item)) continue;
          nextWrites ??= new Map(state[1]);
          nextWrites.set(id, item);
        }
        if (nextWrites !== undefined) {
          draft.writeStore(draftTarget, [state[0], nextWrites], true);
        }
        return;
      }
      const keys: K[] = [];
      for (let i = 0; i < list.length; i++) keys.push(getId(list[i]!));
      captureUndo(keys);
      runBatch(scope, () => {
        const prevVer = base._ver;
        base.upsertMany(list);
        if (base._ver !== prevVer) {
          overlay.setValue({ rev: base._ver, delta: EMPTY_DELTA });
        }
      });
    },
    update(id, change, layer) {
      if (layer !== undefined) {
        layer.update(overlay, (prev) => {
          const cur = lookupInDelta(prev.delta, id);
          if (cur === TOMBSTONE) return prev;
          const row = change(cur);
          const nextId = getId(row);
          if (Object.is(id, nextId) && Object.is(cur, row)) return prev;
          const nextDelta = new Map(prev.delta);
          if (!Object.is(id, nextId)) nextDelta.set(id, TOMBSTONE);
          nextDelta.set(nextId, row);
          return { rev: prev.rev, delta: nextDelta };
        });
        return;
      }
      const draft = scope._draft;
      if (draft !== undefined) {
        const state = readDraftState(draft);
        const cur = lookupInDelta(mergedDraftDelta(state), id);
        if (cur === TOMBSTONE) return;
        const row = change(cur);
        const nextId = getId(row);
        if (Object.is(id, nextId) && Object.is(cur, row)) return;
        const nextWrites = new Map(state[1]);
        if (!Object.is(id, nextId)) nextWrites.set(id, TOMBSTONE);
        nextWrites.set(nextId, row);
        draft.writeStore(draftTarget, [state[0], nextWrites], true);
        return;
      }
      if (!base.has(id)) return;
      const revBefore = base._ver;
      const prev = base.get(id) as T;
      const row = change(prev);
      if (base._ver !== revBefore) return;
      const nextId = getId(row);
      if (Object.is(id, nextId) && Object.is(prev, row)) return;
      captureUndo(Object.is(id, nextId) ? [id] : [id, nextId]);
      runBatch(scope, () => {
        base.update(id, () => row);
        overlay.setValue({ rev: base._ver, delta: EMPTY_DELTA });
      });
    },
    delete(id, layer) {
      if (layer !== undefined) {
        layer.update(overlay, (prev) => {
          const cur = lookupInDelta(prev.delta, id);
          if (cur === TOMBSTONE) return prev;
          const nextDelta = new Map(prev.delta);
          nextDelta.set(id, TOMBSTONE);
          return { rev: prev.rev, delta: nextDelta };
        });
        return;
      }
      const draft = scope._draft;
      if (draft !== undefined) {
        const state = readDraftState(draft);
        const cur = lookupInDelta(mergedDraftDelta(state), id);
        if (cur === TOMBSTONE) return;
        const nextWrites = new Map(state[1]);
        nextWrites.set(id, TOMBSTONE);
        draft.writeStore(draftTarget, [state[0], nextWrites], true);
        return;
      }
      if (!base.has(id)) return;
      captureUndo([id]);
      runBatch(scope, () => {
        base.delete(id);
        overlay.setValue({ rev: base._ver, delta: EMPTY_DELTA });
      });
    },
    clear(layer) {
      if (layer !== undefined) {
        layer.update(overlay, (prev) => {
          const nextDelta = new Map<K, OverlayEntry<T>>();
          for (const k of allBaseKeys()) nextDelta.set(k, TOMBSTONE);
          for (const [k, v] of prev.delta) {
            if (v !== TOMBSTONE) nextDelta.set(k, TOMBSTONE);
          }
          return nextDelta.size === 0 && prev.delta.size === 0
            ? prev
            : { rev: prev.rev, delta: nextDelta };
        });
        return;
      }
      const draft = scope._draft;
      if (draft !== undefined) {
        const state = readDraftState(draft);
        const nextWrites = new Map(state[1]);
        for (const k of allBaseKeys()) nextWrites.set(k, TOMBSTONE);
        for (const [k, v] of state[0]) {
          if (v !== TOMBSTONE) nextWrites.set(k, TOMBSTONE);
        }
        draft.writeStore(draftTarget, [state[0], nextWrites], true);
        return;
      }
      if (base.size === 0) return;
      captureUndo(allBaseKeys());
      runBatch(scope, () => {
        base.clear();
        overlay.setValue({ rev: base._ver, delta: EMPTY_DELTA });
      });
    },
    setFilter(nextFilter) {
      activeFilter = nextFilter;
      runBatch(scope, () => {
        base.setFilter(nextFilter);
        overlay.setValue({ rev: base._ver, delta: EMPTY_DELTA });
      });
    },
    setCompare(nextCompare) {
      runBatch(scope, () => {
        base.setCompare(nextCompare);
        overlay.setValue({ rev: base._ver, delta: EMPTY_DELTA });
      });
    },
    subscribeChanges(listener) {
      return base.subscribeChanges(listener);
    },
  };
}

export interface AggregateOptions<A> extends ComputedOptions<A> {
  scope?: ReactiveScope;
}

export interface GroupByOptions<T, G> extends ComputedOptions<ReadonlyMap<G, readonly T[]>> {
  scope?: ReactiveScope;
}

const ALL_ROWS_LIMIT = 0x7fffffff;

function defaultGroupMapEq<T, G>(
  prev: ReadonlyMap<G, readonly T[]>,
  next: ReadonlyMap<G, readonly T[]>,
): boolean {
  if (prev === next) return true;
  if (prev.size !== next.size) return false;
  for (const [key, prevRows] of prev) {
    const nextRows = next.get(key);
    if (nextRows === undefined || prevRows.length !== nextRows.length) return false;
    for (let i = 0; i < prevRows.length; i++) {
      if (!Object.is(prevRows[i], nextRows[i])) return false;
    }
  }
  return true;
}

/**
 * Derives a reactive aggregate value over all indexed rows of a `QueryCollection` or
 * `TransactionalCollection`. Tree-shakeable when unused.
 */
export function createAggregate<T, A>(
  collection: Pick<QueryCollection<T, any>, 'range'>,
  reducer: (items: readonly T[]) => A,
  options?: AggregateOptions<A>,
): Computed<A> {
  const rows = collection.range(0, ALL_ROWS_LIMIT);
  const scope = resolveScope(options?.scope ?? resolveDepNode(rows)?._scope);
  return new ComputedNode<A>(scope, () => reducer(rows.get()), options);
}

/**
 * Groups all indexed rows of a `QueryCollection` or `TransactionalCollection` into a
 * `ReadonlyMap<G, readonly T[]>`, preserving collection sort order within each group.
 */
export function createGroupBy<T, G>(
  collection: Pick<QueryCollection<T, any>, 'range'>,
  keyOf: (item: T) => G,
  options?: GroupByOptions<T, G>,
): Computed<ReadonlyMap<G, readonly T[]>> {
  const rows = collection.range(0, ALL_ROWS_LIMIT);
  const scope = resolveScope(options?.scope ?? resolveDepNode(rows)?._scope);
  const equals = options?.equals ?? defaultGroupMapEq;
  return new ComputedNode<ReadonlyMap<G, readonly T[]>>(
    scope,
    () => {
      const list = rows.get();
      const map = new Map<G, T[]>();
      for (let i = 0; i < list.length; i++) {
        const item = list[i]!;
        const key = keyOf(item);
        let bucket = map.get(key);
        if (bucket === undefined) {
          bucket = [];
          map.set(key, bucket);
        }
        bucket.push(item);
      }
      return map;
    },
    options ? { ...options, equals } : { equals },
  );
}
