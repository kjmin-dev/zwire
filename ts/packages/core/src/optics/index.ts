import { F_WATCHING } from '../core/flags.ts';
import {
  AtomNode,
  ComputedNode,
  ScopeImpl,
  createAtom,
  defaultScope,
  defineProp,
  ensureAtomExt,
  isDraftStoreTarget,
  registerScopeCleanup,
  resolveDepNode,
  resolveScope,
  valuesEqual,
  type DraftInterceptor,
  type LiftedWritableSignal,
} from '../core/internal.ts';
import type {
  Atom,
  AtomOptions,
  ComputedOptions,
  EqualityFn,
  ReactiveScope,
  Unsubscribe,
  WritableSignal,
} from '../core/types.ts';

export type AtomMapEviction = 'unchanged' | 'unwatched' | 'none';

export interface AtomMapOptions<V = any> {
  scope?: ReactiveScope;
  eviction?: AtomMapEviction;
  equals?: EqualityFn<V>;
  ttl?: number;
  maxEntries?: number;
}

export interface AtomMap<K, V> {
  readonly size: number;
  get(key: K): Atom<V>;
  peek(key: K): Atom<V> | undefined;
  has(key: K): boolean;
  set(key: K, next: V | ((prev: V) => V)): void;
  delete(key: K): boolean;
  clear(): void;
  keys(): IterableIterator<K>;
}

type PrevDepth = [never, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10];

type BuiltinLeaf =
  | Date
  | RegExp
  | Error
  | Map<any, any>
  | Set<any>
  | WeakMap<any, any>
  | WeakSet<any>
  | Promise<any>
  | ArrayBuffer
  | ArrayBufferView
  | ((...args: any[]) => any);

type TupleIndices<T extends readonly any[]> = Exclude<keyof T, keyof any[]> & `${number}`;
type ParseIndex<S> = S extends `${infer N extends number}` ? N : never;
type IsTuple<T extends readonly any[]> = number extends T['length'] ? false : true;

type DeepPathNonNull<U, D extends number> = U extends BuiltinLeaf
  ? never
  : U extends readonly any[]
    ? IsTuple<U> extends true
      ? {
          [K in ParseIndex<TupleIndices<U>>]:
            | readonly [K]
            | (PrevDepth[D] extends never ? never : readonly [K, ...DeepPath<U[K], PrevDepth[D]>]);
        }[ParseIndex<TupleIndices<U>>]
      : | readonly [number]
        | (PrevDepth[D] extends never
            ? never
            : readonly [number, ...DeepPath<U[number], PrevDepth[D]>])
    : U extends object
      ? {
          [K in keyof U & (string | number)]:
            | readonly [K]
            | (PrevDepth[D] extends never ? never : readonly [K, ...DeepPath<U[K], PrevDepth[D]>]);
        }[keyof U & (string | number)]
      : never;

export type DeepPath<T, D extends number = 6> = [D] extends [never]
  ? never
  : DeepPathNonNull<NonNullable<T>, D>;

type StepNonNull<U, K extends string | number> = U extends readonly any[]
  ? K extends keyof U
    ? U[K]
    : K extends number
      ? U[number]
      : undefined
  : K extends keyof U
    ? U[K]
    : undefined;

type StepValue<T, K extends string | number> =
  | (null extends T ? undefined : never)
  | (undefined extends T ? undefined : never)
  | StepNonNull<NonNullable<T>, K>;

export type DeepValue<T, P extends readonly (string | number)[]> = P extends readonly [
  infer K extends string | number,
  ...infer Rest extends readonly (string | number)[],
]
  ? DeepValue<StepValue<T, K>, Rest>
  : T;

interface FocusTrieNode {
  sig: LensSignal<any, any> | undefined;
  ch: Map<string | number, FocusTrieNode> | undefined;
}

interface FocusCacheRoot {
  root: FocusTrieNode;
  size: number;
  nextPrune: number;
}

const UNSET = /* @__PURE__ */ Symbol();
const FOCUS_CACHE = /* @__PURE__ */ new WeakMap<WritableSignal<any>, FocusCacheRoot>();
const MAX_FOCUS_CACHE = 256;

const MIN_PARKED_SWEEP = 64;

/** An entry of a map with a ttl. */
class IdleAtom<V> extends AtomNode<V> {
  declare _init: V;
  /** Used since the last sweep. */
  declare _hit: boolean;
  /** Version when the last watcher left. A value written since then outlives the ttl. */
  declare _uv: number;

  constructor(scope: ScopeImpl, init: V, options: AtomOptions<V>) {
    super(scope, init, options);
    this._init = init;
    this._hit = false;
    this._uv = -1;
  }
}

function touch<K, V>(m: AtomMapImpl<K, V>, atom: AtomNode<V>): void {
  const waiting = m._tm !== undefined;
  (atom as IdleAtom<V>)._hit = waiting;
  if (!waiting && (atom.flags & F_WATCHING) === 0) arm(m);
}

/** One timer serves the whole map, so a key expires between one and two ttls after its last use. */
function arm<K, V>(m: AtomMapImpl<K, V>): void {
  // Disposing the scope unwatches its keys.
  if (m._sc._disposed) return;
  m._tm = sweepLater(new WeakRef(m), m._tl);
  m._un ??= registerScopeCleanup(m._sc, () => m.clear());
}

// Apart from arm(), whose closure context would let the timer retain the map and its scope.
function sweepLater(
  ref: WeakRef<AtomMapImpl<any, any>>,
  ms: number,
): ReturnType<typeof setTimeout> {
  const id = setTimeout(() => {
    const m = ref.deref();
    if (m !== undefined) sweepIdle(m);
  }, ms);
  (id as { unref?: () => void }).unref?.();
  return id;
}

function disarm<K, V>(m: AtomMapImpl<K, V>): void {
  clearTimeout(m._tm);
  m._tm = undefined;
  m._un?.();
  m._un = undefined;
}

function sweepIdle<K, V>(m: AtomMapImpl<K, V>): void {
  let waiting = false;
  m._tm = undefined;
  for (const [key, a] of m._m) {
    const atom = a as IdleAtom<V>;
    if (atom.flags & F_WATCHING) continue;
    if (atom._hit || isPinnedAtom(atom)) {
      atom._hit = false;
      waiting = true;
    } else if (
      (m._ev === 'unwatched' && atom._uv === atom._version) ||
      valuesEqual(m._eq, atom._val, atom._init)
    ) {
      park(m, key, atom);
    }
  }
  if (waiting) arm(m);
  else disarm(m);
  enforceMaxEntries(m, UNSET);
}

/** Expires an entry, but keeps its atom the key's atom for as long as anything still uses it. */
function park<K, V>(m: AtomMapImpl<K, V>, key: K, atom: AtomNode<V>): void {
  evictEntry(m, key, atom);
  const wk = (m._wk ??= new Map());
  wk.set(key, new WeakRef(atom));
  ensureAtomExt(atom).onValueChange = () => unpark(m, key, atom);
  if (wk.size < m._wl) return;
  for (const [k, ref] of wk) if (ref.deref() === undefined) wk.delete(k);
  m._wl = Math.max(MIN_PARKED_SWEEP, wk.size * 2);
}

function unpark<K, V>(m: AtomMapImpl<K, V>, key: K, atom: AtomNode<V>): void {
  if (m._wk === undefined || m._wk.get(key)?.deref() !== atom) return;
  m._wk.delete(key);
  m._m.set(key, atom);
  touch(m, atom);
  enforceMaxEntries(m, key);
}

function evictEntry<K, V>(m: AtomMapImpl<K, V>, key: K, atom: AtomNode<V>): void {
  m._m.delete(key);
  m._lo?.delete(key);
  m._in?.delete(key);
  if (m._la === atom) {
    m._lk = UNSET;
    m._la = undefined;
  }
}

function isPinnedAtom<V>(atom: AtomNode<V>): boolean {
  return (
    (atom.flags & F_WATCHING) !== 0 ||
    (atom._ext !== undefined && atom._ext.intents !== undefined && atom._ext.intents.length > 0)
  );
}

function tryEvict<K, V>(m: AtomMapImpl<K, V>, key: K, atom: AtomNode<V>): void {
  if (m._m.get(key) !== atom || isPinnedAtom(atom)) return;
  if (m._ev === 'unchanged') {
    if (!valuesEqual(m._eq, atom._val, m._in!.get(key) as V)) return;
  }
  evictEntry(m, key, atom);
}

function enforceMaxEntries<K, V>(m: AtomMapImpl<K, V>, skipKey: K | typeof UNSET): void {
  const mx = m._mx;
  if (!(mx > 0)) return;
  if (skipKey !== UNSET) m._lo?.add(skipKey);
  if (m._m.size <= mx) return;
  if (m._lo !== undefined) {
    const free: K[] = [];
    for (const k of m._lo) {
      const a = m._m.get(k);
      if (a === undefined || a.flags & F_WATCHING) m._lo.delete(k);
      else if (!Object.is(k, skipKey) && !isPinnedAtom(a)) free.push(k);
      if (free.length > m._m.size - mx) break;
    }
    // Which ones go matters only if some may stay.
    if (free.length <= m._m.size - mx) {
      for (const k of free) evictEntry(m, k, m._m.get(k)!);
      return;
    }
  }
  let loose: Set<K> | undefined;
  m._lo = undefined;
  for (const [k, a] of m._m) {
    if (Object.is(k, skipKey) || isPinnedAtom(a)) {
      if (!(a.flags & F_WATCHING)) (loose ??= new Set()).add(k);
      continue;
    }
    evictEntry(m, k, a);
    if (m._m.size <= mx) return;
  }
  m._lo = loose ?? new Set();
}

function createMapEntry<K, V>(m: AtomMapImpl<K, V>, key: K): AtomNode<V> {
  const init = m._fn(key);
  let atom!: AtomNode<V>;
  const opts: AtomOptions<V> = {};
  if (m._eq !== undefined) opts.equals = m._eq;
  const ev = m._ev;
  if (ev !== 'none' || m._mx > 0) {
    if (m._tl > 0) {
      opts.onWatched = () => unpark(m, key, atom);
      opts.onUnwatched = () => {
        if (m._m.get(key) !== atom) return;
        (atom as IdleAtom<V>)._uv = atom._version;
        m._lo?.add(key);
        touch(m, atom);
        enforceMaxEntries(m, UNSET);
      };
    } else {
      if (ev === 'unchanged') (m._in ??= new Map()).set(key, init);
      opts.onUnwatched = () => {
        m._lo?.add(key);
        if (ev !== 'none') tryEvict(m, key, atom);
        enforceMaxEntries(m, UNSET);
      };
    }
  }
  atom = m._tl > 0 ? new IdleAtom(m._sc, init, opts) : createAtom(m._sc, init, opts);
  m._m.set(key, atom);
  enforceMaxEntries(m, key);
  return atom;
}

class AtomMapImpl<K, V> implements AtomMap<K, V> {
  declare _sc: ScopeImpl;
  declare _fn: (key: K) => V;
  declare _ev: AtomMapEviction;
  declare _eq: EqualityFn<V> | undefined;
  declare _tl: number;
  declare _mx: number;
  declare _m: Map<K, AtomNode<V>>;
  declare _in: Map<K, V> | undefined;
  /** Every key that may be evictable, if known: set once all others were found to be watched. */
  declare _lo: Set<K> | undefined;
  declare _tm: ReturnType<typeof setTimeout> | undefined;
  /** Expired atoms that may still be in use, and the size at which collected ones are swept. */
  declare _wk: Map<K, WeakRef<AtomNode<V>>> | undefined;
  declare _wl: number;
  /** Unregisters the scope cleanup held while the timer is pending. */
  declare _un: Unsubscribe | undefined;
  declare _lk: K | typeof UNSET;
  declare _la: AtomNode<V> | undefined;

  constructor(sc: ScopeImpl, fn: (key: K) => V, opts?: AtomMapOptions<V>) {
    this._sc = sc;
    this._fn = fn;
    this._ev = opts?.eviction ?? 'unchanged';
    this._eq = opts?.equals;
    // Nothing is ever watched in an SSR scope, and a request must not wait for a timer to be freed.
    const ttl = this._ev === 'none' || sc.mode === 'ssr' ? 0 : (opts?.ttl ?? 0);
    this._tl = ttl > 0 ? ttl : 0;
    this._mx = opts?.maxEntries ?? 0;
    this._m = new Map();
    this._in = undefined;
    this._lo = undefined;
    this._tm = undefined;
    this._wk = undefined;
    this._wl = MIN_PARKED_SWEEP;
    this._un = undefined;
    this._lk = UNSET;
    this._la = undefined;
  }

  get size(): number {
    return this._m.size;
  }

  get(key: K): Atom<V> {
    if (this._la !== undefined && Object.is(this._lk, key)) {
      if (this._tl > 0) touch(this, this._la);
      return this._la;
    }
    let atom = this._m.get(key);
    if (atom === undefined) {
      atom = this._wk?.get(key)?.deref();
      if (atom !== undefined) unpark(this, key, atom);
      else atom = createMapEntry(this, key);
    } else {
      if (this._mx > 0) {
        this._m.delete(key);
        this._m.set(key, atom);
      }
    }
    if (this._tl > 0) touch(this, atom);
    this._lk = key;
    this._la = atom;
    return atom;
  }

  peek(key: K): Atom<V> | undefined {
    if (this._la !== undefined && Object.is(this._lk, key)) return this._la;
    const atom = this._m.get(key);
    if (atom !== undefined && this._mx === 0) {
      this._lk = key;
      this._la = atom;
    }
    return atom;
  }

  has(key: K): boolean {
    return (this._la !== undefined && Object.is(this._lk, key)) || this._m.has(key);
  }

  set(key: K, next: V | ((prev: V) => V)): void {
    this.get(key).set(next);
  }

  delete(key: K): boolean {
    this._wk?.delete(key);
    const atom = this._m.get(key);
    if (atom === undefined) return false;
    evictEntry(this, key, atom);
    return true;
  }

  clear(): void {
    disarm(this);
    this._wk = undefined;
    this._m.clear();
    this._lo = undefined;
    this._in?.clear();
    this._lk = UNSET;
    this._la = undefined;
  }

  keys(): IterableIterator<K> {
    return this._m.keys();
  }
}

export function createAtomMap<K, V>(
  createInitial: (key: K) => V,
  options?: AtomMapOptions<V>,
): AtomMap<K, V>;
export function createAtomMap<K, V>(
  scope: ReactiveScope,
  createInitial: (key: K) => V,
  options?: AtomMapOptions<V>,
): AtomMap<K, V>;
export function createAtomMap<K, V>(
  a: ReactiveScope | ((key: K) => V),
  b?: ((key: K) => V) | AtomMapOptions<V>,
  c?: AtomMapOptions<V>,
): AtomMap<K, V> {
  if (typeof a === 'function') {
    const opts = b as AtomMapOptions<V> | undefined;
    return new AtomMapImpl<K, V>(resolveScope(opts?.scope), a, opts);
  }
  return new AtomMapImpl<K, V>(resolveScope(a), b as (key: K) => V, c);
}

function pruneFocusTrie(node: FocusTrieNode, cache: FocusCacheRoot): void {
  if (node.sig !== undefined && !(node.sig.flags & F_WATCHING)) {
    node.sig = undefined;
    cache.size--;
    if (cache.size < MAX_FOCUS_CACHE) return;
  }
  const ch = node.ch;
  if (ch === undefined) return;
  for (const [k, child] of ch) {
    pruneFocusTrie(child, cache);
    if (child.sig === undefined && (child.ch === undefined || child.ch.size === 0)) {
      ch.delete(k);
    }
    if (cache.size < MAX_FOCUS_CACHE) return;
  }
}

function getAt(root: unknown, path: readonly (string | number)[]): unknown {
  let cur: any = root;
  for (let i = 0; i < path.length; i++) {
    if (cur == null) return undefined;
    cur = cur[path[i]!];
  }
  return cur;
}

function setRec(cur: any, path: readonly (string | number)[], idx: number, val: unknown): any {
  const key = path[idx]!;
  const isLast = idx === path.length - 1;

  if (Array.isArray(cur)) {
    const curChild = (cur as any)[key];
    const nextChild = isLast ? val : setRec(curChild, path, idx + 1, val);
    if (Object.is(curChild, nextChild) && Object.hasOwn(cur, key)) {
      return cur;
    }
    if (typeof key === 'number' && Number.isInteger(key) && key >= 0 && key < cur.length) {
      return cur.with(key, nextChild);
    }
    const copy = cur.slice();
    defineProp(copy, key, nextChild);
    return copy;
  }

  if (cur !== null && typeof cur === 'object') {
    const curChild = cur[key];
    const nextChild = isLast ? val : setRec(curChild, path, idx + 1, val);
    if (Object.is(curChild, nextChild) && Object.hasOwn(cur, key)) {
      return cur;
    }
    const copy = Object.assign(Object.getPrototypeOf(cur) === null ? Object.create(null) : {}, cur);
    defineProp(copy, key, nextChild);
    return copy;
  }

  const nextChild = isLast ? val : setRec(undefined, path, idx + 1, val);
  if (typeof key === 'number' && Number.isInteger(key) && key >= 0) {
    const arr: unknown[] = [];
    arr[key] = nextChild;
    return arr;
  }
  const obj: Record<string | number, unknown> = {};
  defineProp(obj, key, nextChild);
  return obj;
}

function setAt<T>(root: T, path: readonly (string | number)[], val: unknown): T {
  if (path.length === 0) return val as T;
  return setRec(root, path, 0, val) as T;
}

/** A pure bidirectional projection. set returns the updated source value. */
export interface Lens<S, V> {
  get(source: S): V;
  set(source: S, value: V): S;
}

function pickKey(draft: DraftInterceptor, store: any, key: string): any {
  return { [key]: draft.readKey(store, key) };
}

class LensSignal<S, V> extends ComputedNode<V> implements Atom<V>, LiftedWritableSignal<V> {
  declare _rt: LiftedWritableSignal<S>;
  declare _lens: Lens<S, V>;
  /** First path segment when focusing a store, whose drafts track reads and writes per key. */
  declare _key: string | undefined;
  declare _leaf: boolean;

  constructor(
    root: WritableSignal<S>,
    projection: Lens<S, V>,
    options?: ComputedOptions<V>,
    path?: readonly (string | number)[],
  ) {
    const scope = resolveDepNode(root)?._scope ?? (defaultScope as ScopeImpl);
    const key = path?.length && isDraftStoreTarget(root) ? String(path[0]) : undefined;
    super(
      scope,
      key === undefined
        ? () => projection.get(root.get())
        : () => projection.get(scope._draft ? pickKey(scope._draft, root, key) : root.get()),
      options,
    );
    this._rt = root;
    this._lens = projection;
    this._key = key;
    this._leaf = path?.length === 1;
  }

  set(next: V | ((prev: V) => V)): void {
    if (typeof next === 'function') {
      this._setRoot(this._projectUpdate(next as (prev: V) => V));
    } else this.setValue(next);
  }

  setValue(value: V): void {
    const rt = this._rt;
    if (rt instanceof AtomNode && rt._scope._draft === undefined && rt._ext === undefined) {
      rt.setValue(this._lens.set(rt._val, value));
      return;
    }
    const d = this._scope._draft;
    if (d !== undefined && this._key !== undefined && this._leaf) {
      d.writeKey(rt as any, this._key, value);
    } else this._setRoot((source) => this._lens.set(source, value));
  }

  /** In a draft, a lens over a store stages only the top-level keys it changes. */
  _setRoot(update: (source: S) => S): void {
    const rt = this._rt;
    const d = this._scope._draft;
    if (d === undefined || !isDraftStoreTarget<S>(rt)) {
      rt.set(update);
      return;
    }
    const key = this._key;
    const prev: any = key === undefined ? d.readStore(rt) : pickKey(d, rt, key);
    const next: any = update(prev);
    for (const k of Reflect.ownKeys(next)) {
      if (k === key || !Object.hasOwn(prev, k) || !Object.is(prev[k], next[k])) {
        d.writeKey(rt, k, next[k]);
      }
    }
    for (const k of Reflect.ownKeys(prev)) {
      if (!Object.hasOwn(next, k)) d.writeKey(rt, k, undefined, true);
    }
  }

  _projectUpdate(updater: (prev: V) => V): (source: S) => S {
    return (source) => this._lens.set(source, updater(this._lens.get(source)));
  }

  _lift(updater: (prev: V) => V): { atom: AtomNode<any>; updater: (prev: any) => any } | undefined {
    const update = this._projectUpdate(updater);
    return this._rt instanceof AtomNode
      ? { atom: this._rt, updater: update }
      : this._rt._lift?.(update);
  }

  _rootSignal(): WritableSignal<any> {
    return this._rt._rootSignal?.() ?? this._rt;
  }

  _readFromRoot(rootVal: unknown): V {
    return this._lens.get(
      this._rt._readFromRoot ? this._rt._readFromRoot(rootVal) : (rootVal as S),
    );
  }
}

export function lens<S, V>(
  root: WritableSignal<S>,
  projection: Lens<S, V>,
  options?: ComputedOptions<V>,
): Atom<V> {
  return new LensSignal(root, projection, options);
}

export function focus<T extends object, const P extends DeepPath<T>>(
  root: WritableSignal<T>,
  ...path: P
): Atom<DeepValue<T, P>>;
export function focus<T extends object, V = unknown>(
  root: WritableSignal<T>,
  ...path: readonly (string | number)[]
): Atom<V>;
export function focus<T extends object, V = unknown>(
  root: WritableSignal<T>,
  ...path: readonly (string | number)[]
): Atom<V> {
  let cache = FOCUS_CACHE.get(root);
  if (cache !== undefined) {
    let node: FocusTrieNode | undefined = cache.root;
    for (let i = 0; i < path.length; i++) {
      node = node.ch?.get(path[i]!);
      if (node === undefined) break;
    }
    if (node !== undefined && node.sig !== undefined) {
      return node.sig as LensSignal<T, V>;
    }
  } else {
    cache = { root: { sig: undefined, ch: undefined }, size: 0, nextPrune: MAX_FOCUS_CACHE };
    FOCUS_CACHE.set(root, cache);
  }

  if (cache.size >= cache.nextPrune) {
    pruneFocusTrie(cache.root, cache);
    cache.nextPrune = Math.max(MAX_FOCUS_CACHE, cache.size * 2);
  }

  let node = cache.root;
  for (let i = 0; i < path.length; i++) {
    const seg = path[i]!;
    let ch = node.ch;
    if (ch === undefined) {
      ch = new Map();
      node.ch = ch;
    }
    let child = ch.get(seg);
    if (child === undefined) {
      child = { sig: undefined, ch: undefined };
      ch.set(seg, child);
    }
    node = child;
  }

  const sig = new LensSignal<T, V>(
    root,
    {
      get: (source) => getAt(source, path) as V,
      set: (source, value) => setAt(source, path, value),
    },
    undefined,
    path,
  );
  node.sig = sig;
  cache.size++;
  return sig;
}
