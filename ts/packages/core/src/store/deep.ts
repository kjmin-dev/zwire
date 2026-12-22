import { F_WATCHING } from '../core/flags.ts';
import {
  AtomNode,
  ComputedNode,
  ScopeImpl,
  createAtom,
  defineProp,
  emitAtom,
  needsSnapshot,
  patchKeys,
  resolveScope,
  runBatch,
  runUntracked,
  skipsSnapshot,
  subscribe,
  type DraftStoreTarget,
  type StoreKeyWrite,
} from '../core/internal.ts';
import type {
  Atom,
  Computed,
  EqualityFn,
  ReactiveScope,
  Subscriber,
  Unsubscribe,
} from '../core/types.ts';

export interface DeepSelectOptions<R> {
  equals?: EqualityFn<R>;
  scope?: ReactiveScope;
}

export interface DeepStore<T extends Record<string, any>> extends Atom<T> {
  get(): T;
  set(next: T | ((prev: T) => T)): void;
  setValue(value: T): void;
  setKey<K extends keyof T>(key: K, value: T[K]): void;
  deleteKey(key: keyof T): void;
  select<R>(selector: (state: T) => R, options?: DeepSelectOptions<R>): Computed<R>;
  subscribeField<R>(
    selector: (state: T) => R,
    listener: Subscriber<R>,
    options?: DeepSelectOptions<R>,
  ): Unsubscribe;
  subscribe(listener: Subscriber<T>): Unsubscribe;
}

interface ProxyMeta {
  readonly r: object;
  readonly n: PathTrieNode;
}

interface SelectCtx {
  t0: PathTrieNode | undefined;
  t1: PathTrieNode | undefined;
  ts: Set<PathTrieNode> | undefined;
  a0: PathTrieNode | undefined;
  as: PathTrieNode[] | undefined;
}

const TRIE_CHUNK = 256;
const PROXY_META = /* @__PURE__ */ new WeakMap<object, ProxyMeta>();
let activeCtx: SelectCtx | undefined;

function normKey(key: PropertyKey): string | symbol {
  return typeof key === 'string' || typeof key === 'symbol' ? key : String(key);
}

function isPlainOrArray(val: unknown): val is Record<PropertyKey, unknown> | unknown[] {
  if (typeof val !== 'object' || val === null) return false;
  if (Array.isArray(val)) return true;
  const proto = Object.getPrototypeOf(val);
  return proto === Object.prototype || proto === null;
}

function markTraversed(ctx: SelectCtx, node: PathTrieNode): void {
  if (ctx.t0 === undefined) {
    ctx.t0 = node;
    return;
  }
  if (ctx.t0 === node) return;
  if (ctx.t1 === undefined) {
    ctx.t1 = node;
    return;
  }
  if (ctx.t1 === node) return;
  (ctx.ts ??= new Set()).add(node);
}

function isTraversed(ctx: SelectCtx, node: PathTrieNode): boolean {
  return ctx.t0 === node || ctx.t1 === node || (ctx.ts !== undefined && ctx.ts.has(node));
}

function markAccessed(ctx: SelectCtx, node: PathTrieNode): void {
  if (ctx.a0 === undefined) {
    ctx.a0 = node;
    return;
  }
  if (ctx.a0 === node) return;
  (ctx.as ??= []).push(node);
}

type TrieEntry = PathTrieNode | WeakRef<PathTrieNode>;

interface Trie {
  rt: PathTrieNode;
  /** Nodes added or read back since the last `settle()`. */
  f: PathTrieNode[];
  /** Entries in the trie, and how many of them trigger the next sweep of collected ones. */
  n: number;
  lim: number;
}

function live(entry: TrieEntry | undefined): PathTrieNode | undefined {
  return entry instanceof PathTrieNode ? entry : entry?.deref();
}

/**
 * Holds recent nodes with no watcher below them weakly. A selector that is only read never fires
 * `onUnwatched`, but its dependency links keep the nodes it uses alive.
 */
function settle(tr: Trie, node: PathTrieNode): void {
  if (tr.f.push(node) < TRIE_CHUNK) return;
  const used = new Set<PathTrieNode>();
  const recent = tr.f.splice(0);
  for (const n of recent) {
    if ((n._sig.flags & F_WATCHING) === 0) continue;
    for (let p: PathTrieNode | undefined = n; p !== undefined && !used.has(p); p = p._pa) {
      used.add(p);
    }
  }
  for (const n of recent) {
    const ch = n._pa!._ch;
    if (!used.has(n) && ch?.get(n._k!) === n) ch.set(n._k!, new WeakRef(n));
  }
  if (tr.n < tr.lim) return;
  tr.n = 0;
  sweep(tr.rt);
  tr.lim = Math.max(TRIE_CHUNK, tr.n * 2);
}

/** Drops collected nodes and weakens strong ones nothing below watches. True if one is watched. */
function sweep(node: PathTrieNode): boolean {
  let watched = (node._sig.flags & F_WATCHING) !== 0;
  const ch = node._ch;
  if (ch === undefined) return watched;
  for (const [k, entry] of ch) {
    const child = live(entry);
    if (child === undefined) ch.delete(k);
    else {
      node._tr.n++;
      if (sweep(child)) watched = true;
      else if (child === entry) ch.set(k, new WeakRef(child));
    }
  }
  if (ch.size === 0) node._ch = undefined;
  return watched;
}

function pruneTrie(node: PathTrieNode): void {
  const pa = node._pa;
  if (pa === undefined) return;
  if (node._sig.flags & F_WATCHING) return;
  if (node._ch !== undefined && node._ch.size > 0) return;
  const ch = pa._ch;
  if (ch === undefined || live(ch.get(node._k!)) !== node) return;
  ch.delete(node._k!);
  node._tr.n--;
  node._sig._version++;
  if (ch.size === 0) {
    pa._ch = undefined;
    pruneTrie(pa);
  }
}

function getOrCreateChild(node: PathTrieNode, key: string | symbol): PathTrieNode {
  let ch = node._ch;
  if (ch !== undefined) {
    const hit = ch.get(key);
    if (hit instanceof PathTrieNode) return hit;
    const back = hit?.deref();
    if (back !== undefined) {
      ch.set(key, back);
      settle(node._tr, back);
      return back;
    }
  } else {
    ch = new Map();
    node._ch = ch;
  }
  const child = new PathTrieNode(node._sc, node, key);
  ch.set(key, child);
  node._tr.n++;
  settle(node._tr, child);
  return child;
}

function cloneProxyTarget(raw: object): object {
  if (Array.isArray(raw)) return raw.slice();
  const proto = Object.getPrototypeOf(raw);
  const out = proto === null ? Object.create(null) : {};
  const keys = Reflect.ownKeys(raw);
  for (let i = 0; i < keys.length; i++) {
    const k = keys[i]!;
    const d = Object.getOwnPropertyDescriptor(raw, k);
    if (d !== undefined) {
      d.configurable = true;
      if ('writable' in d) d.writable = true;
      Object.defineProperty(out, k, d);
    }
  }
  return out;
}

function getOrCreateProxy(node: PathTrieNode, raw: object): object {
  let pc = node._pc;
  if (pc !== undefined) {
    const hit = pc.get(raw);
    if (hit !== undefined) return hit;
  } else {
    pc = new WeakMap();
    node._pc = pc;
  }

  const extensible = Object.isExtensible(raw);
  const target = extensible ? raw : cloneProxyTarget(raw);

  const proxy = new Proxy(target, {
    get(_t, prop, receiver) {
      const ctx = node._sc._sub !== undefined ? activeCtx : undefined;
      if (ctx !== undefined) markTraversed(ctx, node);
      const val = Reflect.get(raw, prop, receiver);
      if (ctx === undefined) return val;
      if (typeof val === 'function' && !Object.hasOwn(raw, prop)) {
        return val;
      }
      const child = getOrCreateChild(node, prop);
      if (isPlainOrArray(val)) {
        markAccessed(ctx, child);
        return getOrCreateProxy(child, val);
      }
      child._sig.get();
      return val;
    },
    has(_t, prop) {
      const ctx = node._sc._sub !== undefined ? activeCtx : undefined;
      if (ctx !== undefined) {
        markTraversed(ctx, node);
        if (!Array.isArray(raw) || (typeof prop === 'string' && !(Number(prop) >= 0))) {
          getOrCreateChild(node, prop)._sig.get();
        } else {
          // For array index `in` checks (e.g. Array.prototype.map/filter/forEach), track
          // length/structure without subscribing to the entire element object.
          getOrCreateChild(node, 'length')._sig.get();
        }
      }
      return prop in raw;
    },
    ownKeys() {
      const ctx = node._sc._sub !== undefined ? activeCtx : undefined;
      if (ctx !== undefined) {
        markTraversed(ctx, node);
        node._sig.get();
      }
      return Reflect.ownKeys(raw);
    },
    getOwnPropertyDescriptor(_t, prop) {
      const ctx = node._sc._sub !== undefined ? activeCtx : undefined;
      if (ctx !== undefined) {
        markTraversed(ctx, node);
        getOrCreateChild(node, prop)._sig.get();
      }
      const d = Reflect.getOwnPropertyDescriptor(raw, prop);
      if (d === undefined) return undefined;
      return extensible ? d : { ...d, configurable: true };
    },
  });

  pc.set(raw, proxy);
  PROXY_META.set(proxy, { r: raw, n: node });
  return proxy;
}

function linkNode(node: PathTrieNode): void {
  node._sig.get();
}

function unwrapAny(
  val: unknown,
  visiting: Set<object>,
  clones: Map<object, object> | undefined,
  cyc: { v: boolean },
): unknown {
  if (typeof val !== 'object' || val === null) return val;
  const meta = PROXY_META.get(val);
  if (meta !== undefined) {
    linkNode(meta.n);
    return meta.r;
  }
  if (!isPlainOrArray(val)) return val;
  return unwrapContainer(val, visiting, clones, cyc);
}

function populateClone(
  src: Record<PropertyKey, unknown> | unknown[],
  dst: Record<PropertyKey, unknown> | unknown[],
  visiting: Set<object>,
  clones: Map<object, object>,
  cyc: { v: boolean },
): void {
  if (Array.isArray(src)) {
    const out = dst as unknown[];
    for (let i = 0; i < src.length; i++) {
      if (i in src) out[i] = unwrapAny(src[i], visiting, clones, cyc);
    }
    return;
  }
  const out = dst as Record<PropertyKey, unknown>;
  const keys = Object.keys(src);
  for (let i = 0; i < keys.length; i++) {
    const k = keys[i]!;
    defineProp(out, k, unwrapAny(src[k], visiting, clones, cyc));
  }
  const syms = Object.getOwnPropertySymbols(src);
  for (let i = 0; i < syms.length; i++) {
    const s = syms[i]!;
    if (Object.prototype.propertyIsEnumerable.call(src, s)) {
      out[s] = unwrapAny(src[s], visiting, clones, cyc);
    }
  }
}

function unwrapContainer(
  val: Record<PropertyKey, unknown> | unknown[],
  visiting: Set<object>,
  clones: Map<object, object> | undefined,
  cyc: { v: boolean },
): unknown {
  if (clones !== undefined) {
    const hit = clones.get(val);
    if (hit !== undefined) return hit;
  }
  if (visiting.has(val)) {
    cyc.v = true;
    return val;
  }
  visiting.add(val);

  let copy: Record<PropertyKey, unknown> | unknown[] | undefined;

  if (Array.isArray(val)) {
    const len = val.length;
    for (let i = 0; i < len; i++) {
      if (!(i in val)) continue;
      const item = val[i];
      const next = unwrapAny(item, visiting, clones, cyc);
      if (copy !== undefined) {
        (copy as unknown[])[i] = next;
      } else if (!Object.is(item, next)) {
        copy = val.slice();
        copy[i] = next;
      }
    }
  } else {
    const keys = Object.keys(val);
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i]!;
      const item = val[k];
      const next = unwrapAny(item, visiting, clones, cyc);
      if (copy !== undefined) {
        defineProp(copy as Record<PropertyKey, unknown>, k, next);
      } else if (!Object.is(item, next)) {
        const out: Record<PropertyKey, unknown> =
          Object.getPrototypeOf(val) === null ? Object.create(null) : {};
        for (let j = 0; j < i; j++) {
          const pk = keys[j]!;
          defineProp(out, pk, val[pk]);
        }
        defineProp(out, k, next);
        copy = out;
      }
    }
    const syms = Object.getOwnPropertySymbols(val);
    for (let i = 0; i < syms.length; i++) {
      const s = syms[i]!;
      if (!Object.prototype.propertyIsEnumerable.call(val, s)) continue;
      const item = val[s];
      const next = unwrapAny(item, visiting, clones, cyc);
      if (copy !== undefined) {
        (copy as Record<PropertyKey, unknown>)[s] = next;
      } else if (!Object.is(item, next)) {
        const out: Record<PropertyKey, unknown> =
          Object.getPrototypeOf(val) === null ? Object.create(null) : {};
        for (let j = 0; j < keys.length; j++) {
          const pk = keys[j]!;
          defineProp(out, pk, val[pk]);
        }
        for (let j = 0; j < i; j++) {
          const ps = syms[j]!;
          if (Object.prototype.propertyIsEnumerable.call(val, ps)) out[ps] = val[ps];
        }
        out[s] = next;
        copy = out;
      }
    }
  }

  if (copy !== undefined && cyc.v && clones === undefined) {
    const map = new Map<object, object>();
    map.set(val, copy);
    populateClone(val, copy, visiting, map, cyc);
  }

  visiting.delete(val);
  return copy ?? val;
}

function unwrapOutput(val: unknown): unknown {
  if (typeof val !== 'object' || val === null) return val;
  const meta = PROXY_META.get(val);
  if (meta !== undefined) {
    linkNode(meta.n);
    return meta.r;
  }
  if (!isPlainOrArray(val)) return val;
  return unwrapContainer(val, new Set(), undefined, { v: false });
}

function bumpSig(sig: AtomNode<number>): void {
  if (sig._subs !== undefined) {
    emitAtom(sig, sig._val + 1);
  } else {
    sig._val++;
    sig._version++;
  }
}

function diffTrie(node: PathTrieNode, prev: unknown, next: unknown, force: boolean): void {
  if (!force && Object.is(prev, next)) return;
  bumpSig(node._sig);
  const ch = node._ch;
  if (ch === undefined || ch.size === 0) return;
  const pObj = prev !== null && (typeof prev === 'object' || typeof prev === 'function');
  const nObj = next !== null && (typeof next === 'object' || typeof next === 'function');
  for (const [k, entry] of ch) {
    const child = live(entry);
    if (child === undefined) {
      ch.delete(k);
      continue;
    }
    const pHas = pObj && k in prev;
    const nHas = nObj && k in next;
    const pv = pHas ? (prev as any)[k] : undefined;
    const nv = nHas ? (next as any)[k] : undefined;
    diffTrie(child, pv, nv, pHas !== nHas);
  }
}

class PathTrieNode {
  declare _sc: ScopeImpl;
  declare _pa: PathTrieNode | undefined;
  declare _k: string | symbol | undefined;
  declare _sig: AtomNode<number>;
  declare _tr: Trie;
  declare _ch: Map<string | symbol, TrieEntry> | undefined;
  declare _pc: WeakMap<object, object> | undefined;

  constructor(sc: ScopeImpl, pa?: PathTrieNode, k?: string | symbol) {
    this._sc = sc;
    this._pa = pa;
    this._k = k;
    this._sig = createAtom(sc, 0, {
      onUnwatched: () => {
        pruneTrie(this);
      },
    });
    this._tr = pa?._tr ?? { rt: this, f: [], n: 0, lim: TRIE_CHUNK };
    this._ch = undefined;
    this._pc = undefined;
  }
}

function applyDeepSet<T extends Record<string, any>>(s: DeepStoreImpl<T>, next: T): void {
  const prev = s._d;
  if (Object.is(prev, next)) return;
  s._d = next;
  s._sh = true;
  const rt = s._rt;
  const onSW = s._sc._inst?.onStoreWrite;
  if (rt._ch === undefined && rt._sig._subs === undefined && onSW === undefined) {
    rt._sig._val++;
    rt._sig._version++;
    return;
  }
  runBatch(s._sc, () => {
    diffTrie(rt, prev, next, false);
    if (onSW !== undefined) onSW(s, prev, next);
  });
}

function reportKeyWrite<T extends Record<string, any>>(
  s: DeepStoreImpl<T>,
  prev: T,
  kw: StoreKeyWrite | undefined,
): void {
  const inst = s._sc._inst;
  if (inst?.onStoreWrite === undefined) return;
  // An observer may have attached during the write.
  if (kw !== undefined && (kw.on === inst.onStoreWrite || !needsSnapshot(inst, s))) {
    inst.onStoreWrite(s, undefined, undefined, kw);
    return;
  }
  s._sh = true;
  inst.onStoreWrite(s, kw === undefined ? prev : patchKeys(s._d, [kw], true), s._d, kw);
}

class DeepStoreImpl<T extends Record<string, any>> implements DeepStore<T>, DraftStoreTarget<T> {
  declare _sc: ScopeImpl;
  declare _d: T;
  declare _sh: boolean;
  declare _rt: PathTrieNode;

  constructor(sc: ScopeImpl, initial: T) {
    this._sc = sc;
    this._d = initial;
    this._sh = true;
    this._rt = new PathTrieNode(sc);
  }

  get _dep(): AtomNode<number> {
    return this._rt._sig;
  }

  _draftRead(): T {
    this._sh = true;
    return this._d;
  }

  _draftVersion(): number {
    return this._rt._sig._version;
  }

  _draftCommit(next: T): void {
    applyDeepSet(this, next);
  }

  peek(): T {
    return runUntracked(this._sc, () => this.get());
  }

  get(): T {
    const d = this._sc._draft;
    if (d !== undefined) return d.readStore(this);
    this._rt._sig.get();
    this._sh = true;
    return this._d;
  }

  set(next: T | ((prev: T) => T)): void {
    const d = this._sc._draft;
    if (d !== undefined) {
      d.writeStore(this, next);
      return;
    }
    let val: T;
    if (typeof next === 'function') {
      this._sh = true;
      val = next(this._d);
    } else {
      val = next;
    }
    applyDeepSet(this, val);
  }

  setValue(value: T): void {
    const d = this._sc._draft;
    if (d !== undefined) {
      d.writeStore(this, value, true);
      return;
    }
    applyDeepSet(this, value);
  }

  setKey<K extends keyof T>(key: K, value: T[K]): void {
    const d = this._sc._draft;
    if (d !== undefined) {
      d.writeKey(this, normKey(key), value);
      return;
    }
    const k = normKey(key);
    const prev = this._d;
    const prevVal = (prev as any)[k];
    const hadKey = Object.hasOwn(prev, k);
    if (hadKey && Object.is(prevVal, value)) return;

    const inst = this._sc._inst;
    const observed = inst?.onStoreWrite !== undefined;
    const kw: StoreKeyWrite | undefined =
      observed && skipsSnapshot(inst, this, prev)
        ? { k, had: hadKey, prev: prevVal, has: true, next: value, on: inst.onStoreWrite }
        : undefined;
    const snaps = observed && kw === undefined;
    let next: Record<PropertyKey, unknown>;
    if (this._sh || snaps) {
      next = Object.assign(Object.getPrototypeOf(prev) === null ? Object.create(null) : {}, prev);
      this._sh = snaps;
    } else {
      next = prev;
    }
    defineProp(next, k, value);
    this._d = next as T;

    const rt = this._rt;
    const child = live(rt._ch?.get(k));
    if (child === undefined && rt._sig._subs === undefined && !observed) {
      rt._sig._val++;
      rt._sig._version++;
      return;
    }

    runBatch(this._sc, () => {
      bumpSig(rt._sig);
      if (child !== undefined) {
        diffTrie(child, prevVal, value, !hadKey);
      }
      if (observed) reportKeyWrite(this, prev, kw);
    });
  }

  deleteKey(key: keyof T): void {
    const d = this._sc._draft;
    if (d !== undefined) {
      d.writeKey(this, normKey(key), undefined, true);
      return;
    }
    const k = normKey(key);
    const prev = this._d;
    if (!Object.hasOwn(prev, k)) return;
    const prevVal = (prev as any)[k];
    const inst = this._sc._inst;
    const observed = inst?.onStoreWrite !== undefined;
    const kw: StoreKeyWrite | undefined =
      observed && skipsSnapshot(inst, this, prev)
        ? { k, had: true, prev: prevVal, has: false, next: undefined, on: inst.onStoreWrite }
        : undefined;
    const snaps = observed && kw === undefined;
    let next: Record<PropertyKey, unknown>;
    if (this._sh || snaps) {
      next = Object.assign(Object.getPrototypeOf(prev) === null ? Object.create(null) : {}, prev);
      this._sh = snaps;
    } else {
      next = prev;
    }
    delete next[k];
    this._d = next as T;

    const rt = this._rt;
    const child = live(rt._ch?.get(k));
    if (child === undefined && rt._sig._subs === undefined && !observed) {
      rt._sig._val++;
      rt._sig._version++;
      return;
    }

    runBatch(this._sc, () => {
      bumpSig(rt._sig);
      if (child !== undefined) {
        diffTrie(child, prevVal, undefined, true);
      }
      if (observed) reportKeyWrite(this, prev, kw);
    });
  }

  select<R>(selector: (state: T) => R, options?: DeepSelectOptions<R>): Computed<R> {
    return new ComputedNode(
      this._sc,
      () => {
        const d = this._sc._draft;
        if (d !== undefined) {
          return selector(d.readStore(this));
        }
        const rootProxy = getOrCreateProxy(this._rt, this._d) as T;
        const ctx: SelectCtx = {
          t0: undefined,
          t1: undefined,
          ts: undefined,
          a0: undefined,
          as: undefined,
        };
        const prev = activeCtx;
        activeCtx = ctx;
        let res: R;
        try {
          res = selector(rootProxy);
        } finally {
          activeCtx = prev;
          // Also when the selector threw: the error is cached until one of these changes.
          if (ctx.a0 !== undefined) {
            if (!isTraversed(ctx, ctx.a0)) ctx.a0._sig.get();
            if (ctx.as !== undefined) {
              for (let i = 0; i < ctx.as.length; i++) {
                const n = ctx.as[i]!;
                if (!isTraversed(ctx, n)) n._sig.get();
              }
            }
          }
        }
        if (typeof res === 'object' && res !== null) {
          this._sh = true;
          return unwrapOutput(res) as R;
        }
        return res;
      },
      { equals: options?.equals },
    );
  }

  subscribeField<R>(
    selector: (state: T) => R,
    listener: Subscriber<R>,
    options?: DeepSelectOptions<R>,
  ): Unsubscribe {
    const scope = options?.scope;
    if (scope !== undefined && (scope.mode === 'ssr' || scope.disposed)) return () => {};
    return subscribe(this.select(selector, options), listener, scope);
  }

  subscribe(listener: Subscriber<T>): Unsubscribe {
    return this._rt._sig.subscribe(() => {
      this._sh = true;
      listener(this._d);
    });
  }
}

export function createDeepStore<T extends Record<string, any>>(
  initial: T,
  scope?: ReactiveScope,
): DeepStore<T>;
export function createDeepStore<T extends Record<string, any>>(
  scope: ReactiveScope,
  initial: T,
): DeepStore<T>;
export function createDeepStore<T extends Record<string, any>>(
  a: T | ReactiveScope,
  b?: ReactiveScope | T,
): DeepStore<T> {
  const isSc = a instanceof ScopeImpl;
  const sc = resolveScope(isSc ? a : (b as ReactiveScope | undefined));
  const init = (isSc ? b : a) as T;
  return new DeepStoreImpl<T>(sc, init);
}
