import { F_WATCHING } from '../core/flags.ts';
import {
  AtomNode,
  ComputedNode,
  ScopeImpl,
  createAtom,
  defineProp,
  emitAtom,
  ensureAtomExt,
  needsSnapshot,
  patchKeys,
  propagate,
  resolveScope,
  runBatch,
  runUntracked,
  skipsSnapshot,
  subscribe,
  type DraftStoreTarget,
  type StoreKeyWrite,
} from '../core/internal.ts';
import type { Atom, EqualityFn, ReactiveScope, Subscriber, Unsubscribe } from '../core/types.ts';

export interface SubscribeFieldOptions<R> {
  equals?: EqualityFn<R>;
  scope?: ReactiveScope;
}

export interface ObjectStore<T extends Record<string, any>> extends Atom<T> {
  get(): T;
  set(next: T | ((prev: T) => T)): void;
  setValue(value: T): void;
  setKey<K extends keyof T>(key: K, value: T[K]): void;
  deleteKey(key: keyof T): void;
  field<K extends keyof T>(key: K): Atom<T[K]>;
  subscribeField<R>(
    selector: (state: T) => R,
    listener: Subscriber<R>,
    options?: SubscribeFieldOptions<R>,
  ): Unsubscribe;
  subscribe(listener: Subscriber<T>): Unsubscribe;
}

const UNSET = /* @__PURE__ */ Symbol();
const MIN_PARKED_SWEEP = 64;
const EMPTY_TARGET = /* @__PURE__ */ Object.create(null);
const hasOwn = Object.hasOwn;

function shallowCloneObj(obj: Record<PropertyKey, any>): Record<PropertyKey, unknown> {
  return Object.assign(Object.getPrototypeOf(obj) === null ? Object.create(null) : {}, obj);
}

function normKey(key: PropertyKey): string | symbol {
  return typeof key === 'string' || typeof key === 'symbol' ? key : String(key);
}

function cloneIfShared<T extends Record<string, any>>(s: ObjectStoreImpl<T>): void {
  if (s._sh) {
    s._d = shallowCloneObj(s._d) as T;
    s._sh = false;
  }
}

function mutateData<T extends Record<string, any>>(
  s: ObjectStoreImpl<T>,
  k: string | symbol,
  val: unknown,
  isDel: boolean,
): void {
  cloneIfShared(s);
  if (isDel) delete (s._d as Record<PropertyKey, unknown>)[k];
  else defineProp(s._d, k, val);
}

function swapRemoveAt<T extends Record<string, any>>(s: ObjectStoreImpl<T>, idx: number): void {
  const key = s._ks[idx]!;
  const atom = s._as[idx]!;
  const last = s._ks.length - 1;
  if (idx !== last) {
    const lk = s._ks[last]!;
    const la = s._as[last]!;
    s._ks[idx] = lk;
    s._as[idx] = la;
    s._ki.set(lk, idx);
  }
  s._ks.pop();
  s._as.pop();
  s._ki.delete(key);
  if (s._la === atom) {
    s._lk = UNSET;
    s._la = undefined;
  }
}

function hasActiveIntents(atom: AtomNode<any>): boolean {
  const intents = atom._ext?.intents;
  return intents !== undefined && intents.length > 0;
}

function findKeyAtom<T extends Record<string, any>>(
  s: ObjectStoreImpl<T>,
  k: string | symbol,
): AtomNode<any> | undefined {
  if (s._la !== undefined && s._lk === k) return s._la;
  const idx = s._ki.get(k);
  if (idx === undefined) return s._wk?.get(k)?.deref();
  const atom = s._as[idx]!;
  s._lk = k;
  s._la = atom;
  return atom;
}

/**
 * Holds the field() atom of an absent key weakly while nothing uses it: a handle the caller kept
 * stays the key's atom, a dropped one is freed.
 */
function parkKey<T extends Record<string, any>>(
  s: ObjectStoreImpl<T>,
  key: string | symbol,
  atom: AtomNode<any>,
): void {
  if (hasOwn(s._d, key) || s._del?.has(key) || atom._ext?.baseVal !== undefined) return;
  if (atom.flags & F_WATCHING || hasActiveIntents(atom)) return;
  const idx = s._ki.get(key);
  if (idx === undefined || s._as[idx] !== atom) return;
  swapRemoveAt(s, idx);
  s._pin!.delete(key);
  const wk = (s._wk ??= new Map());
  wk.set(key, new WeakRef(atom));
  if (wk.size >= s._wl) {
    for (const [k, ref] of wk) if (ref.deref() === undefined) wk.delete(k);
    s._wl = Math.max(MIN_PARKED_SWEEP, wk.size * 2);
  }
}

function unparkKey<T extends Record<string, any>>(
  s: ObjectStoreImpl<T>,
  key: string | symbol,
  atom: AtomNode<any>,
): void {
  if (s._wk === undefined || !s._wk.delete(key)) return;
  s._pin!.add(key);
  trackKey(s, key, atom);
}

function trackKey<T extends Record<string, any>>(
  s: ObjectStoreImpl<T>,
  key: string | symbol,
  atom: AtomNode<any>,
): void {
  s._ki.set(key, s._ks.length);
  s._ks.push(key);
  s._as.push(atom);
}

function pruneKey<T extends Record<string, any>>(
  s: ObjectStoreImpl<T>,
  key: string | symbol,
  atom: AtomNode<any>,
): void {
  if (s._pin !== undefined && s._pin.has(key)) {
    parkKey(s, key, atom);
    return;
  }
  if (atom.flags & F_WATCHING) return;
  if (hasActiveIntents(atom)) return;
  const idx = s._ki.get(key);
  if (idx === undefined || s._as[idx] !== atom) return;
  swapRemoveAt(s, idx);
  // A selector still evaluating may have read it: this makes its result stale.
  atom._version++;
}

function ensureKeyAtom<T extends Record<string, any>>(
  s: ObjectStoreImpl<T>,
  key: string | symbol,
  pin: boolean,
): AtomNode<any> {
  let atom = findKeyAtom(s, key)!;
  if (pin && (atom === undefined || !s._wk?.has(key))) (s._pin ??= new Set()).add(key);
  if (atom !== undefined) return atom;
  atom = createAtom(s._sc, (s._d as any)[key], {
    onUnwatched: () => {
      pruneKey(s, key, atom);
    },
  });
  s._wk?.delete(key);
  trackKey(s, key, atom);
  s._lk = key;
  s._la = atom;
  return atom;
}

function bumpRoot<T extends Record<string, any>>(s: ObjectStoreImpl<T>): void {
  const rv = s._rv;
  if (rv._subs !== undefined) {
    emitAtom(rv, rv._val + 1);
  } else {
    rv._val++;
    rv._version++;
  }
}

function finishStoreWrite<T extends Record<string, any>>(
  s: ObjectStoreImpl<T>,
  prevSnap: T | undefined,
  kw?: StoreKeyWrite,
): void {
  if (s._sc._inst?.onStoreWrite !== undefined) {
    runBatch(s._sc, () => {
      bumpRoot(s);
      reportWrite(s, prevSnap, kw);
    });
    return;
  }
  bumpRoot(s);
}

function reportWrite<T extends Record<string, any>>(
  s: ObjectStoreImpl<T>,
  prevSnap: T | undefined,
  kw?: StoreKeyWrite,
): void {
  const inst = s._sc._inst;
  if (inst?.onStoreWrite === undefined) return;
  // An observer may have attached during the write.
  const next =
    kw === undefined || (kw.on !== inst.onStoreWrite && needsSnapshot(inst, s))
      ? readCommittedSnapshot(s)
      : undefined;
  if (kw !== undefined && next !== undefined && prevSnap === undefined) {
    prevSnap = patchKeys(next, [kw], true);
  }
  inst.onStoreWrite(s, prevSnap, next, kw);
}

function commitKeyAtom<T extends Record<string, any>>(
  s: ObjectStoreImpl<T>,
  k: string | symbol,
  atom: AtomNode<any>,
  value: unknown,
  isDel: boolean,
  prevSnap: T | undefined,
  kw: StoreKeyWrite | undefined,
): void {
  const prevVer = atom._version;
  const hadEff = hasOwn(s._d, k);
  if (atom._ext === undefined) {
    const keepEff = !isDel;
    s._del?.delete(k);
    const effPresenceChanged = hadEff !== keepEff;
    if (keepEff ? !hadEff || !Object.is((s._d as any)[k], value) : hadEff) {
      mutateData(s, k, value, !keepEff);
    }
    s._cv++;
    atom.setValue(value);
    const effChanged = atom._version !== prevVer || effPresenceChanged;
    if (effPresenceChanged && atom._version === prevVer) {
      emitAtom(atom, atom._val);
    }
    if (effChanged) bumpRoot(s);
    reportWrite(s, prevSnap, kw);
    return;
  }
  if (!isDel) unparkKey(s, k, atom);
  s._sy = true;
  try {
    atom.setValue(value);
  } finally {
    s._sy = false;
  }
  const hasIntents = hasActiveIntents(atom);
  const keepEff = !isDel || (hasIntents && atom._val !== undefined);
  if (isDel && hasIntents) (s._del ??= new Set()).add(k);
  else s._del?.delete(k);
  const effPresenceChanged = hadEff !== keepEff;
  if (keepEff ? !hadEff || !Object.is((s._d as any)[k], atom._val) : hadEff) {
    mutateData(s, k, atom._val, !keepEff);
  }
  s._cv++;
  const effChanged = atom._version !== prevVer || effPresenceChanged;
  if (effPresenceChanged && atom._version === prevVer) {
    emitAtom(atom, atom._val);
  }
  if (effChanged) bumpRoot(s);
  if (isDel && s._pin?.has(k)) parkKey(s, k, atom);
  reportWrite(s, prevSnap, kw);
}

function writeStoreKey<T extends Record<string, any>>(
  s: ObjectStoreImpl<T>,
  key: keyof T,
  value: unknown,
  isDel: boolean,
): void {
  const d = s._sc._draft;
  const k = normKey(key);
  if (d !== undefined) {
    d.writeKey(s, k, value, isDel);
    return;
  }
  const atom = findKeyAtom(s, k);
  const wasDel = s._del?.has(k);
  const hadKey =
    !wasDel && (hasOwn(s._d, k) || (atom?._ext !== undefined && atom._ext.baseVal !== undefined));
  const curBase = atom?._ext !== undefined ? atom._ext.baseVal : (s._d as any)[k];
  if (isDel ? !hadKey : hadKey && Object.is(curBase, value)) return;

  const inst = s._sc._inst;
  const observed = inst?.onStoreWrite !== undefined;
  const kw: StoreKeyWrite | undefined =
    observed && skipsSnapshot(inst, s, s._d)
      ? { k, had: hadKey, prev: curBase, has: !isDel, next: value, on: inst.onStoreWrite }
      : undefined;
  const prevSnap = observed && kw === undefined ? readCommittedSnapshot(s) : undefined;
  if (atom === undefined) {
    mutateData(s, k, value, isDel);
    s._del?.delete(k);
    s._cv++;
    finishStoreWrite(s, prevSnap, kw);
    return;
  }
  if (isDel || s._rv._subs !== undefined || observed || atom._ext !== undefined) {
    runBatch(s._sc, () => commitKeyAtom(s, k, atom, value, isDel, prevSnap, kw));
  } else {
    commitKeyAtom(s, k, atom, value, isDel, prevSnap, kw);
  }
}

function syncFieldChange<T extends Record<string, any>>(
  s: ObjectStoreImpl<T>,
  key: string | symbol,
  atom: AtomNode<any>,
  nextEff: unknown,
): void {
  if (s._sy) return;
  unparkKey(s, key, atom);
  const intents = hasActiveIntents(atom);
  if (!hasOwn(s._d, key) && intents) (s._del ??= new Set()).add(key);
  const del = s._del?.has(key) === true && nextEff === undefined && !intents;
  mutateData(s, key, nextEff, del);
  if (del) s._del!.delete(key);
  const rv = s._rv;
  rv._val++;
  rv._version++;
  if (rv._subs !== undefined) {
    propagate(rv, rv._subs, s._sc);
  }
  if (del) parkKey(s, key, atom);
}

function getSelectorProxy<T extends Record<string, any>>(s: ObjectStoreImpl<T>): T {
  let px = s._px;
  if (px === undefined) {
    px = new Proxy(EMPTY_TARGET as T, {
      get(_t, prop) {
        if (s._sc._sub !== undefined) {
          return ensureKeyAtom(s, prop, false).get();
        }
        const idx = s._ki.get(prop);
        if (idx !== undefined) return s._as[idx]!.get();
        return (s._d as any)[prop];
      },
      has(_t, prop) {
        if (s._sc._sub !== undefined) {
          ensureKeyAtom(s, prop, false).get();
        }
        return prop in s._d;
      },
      ownKeys() {
        s._rv.get();
        return Reflect.ownKeys(s._d);
      },
      getOwnPropertyDescriptor(_t, prop) {
        if (s._sc._sub !== undefined) {
          ensureKeyAtom(s, prop, false).get();
        }
        const desc = Reflect.getOwnPropertyDescriptor(s._d, prop);
        if (desc === undefined) return undefined;
        return { ...desc, configurable: true };
      },
    });
    s._px = px;
  }
  return px;
}

function readCommittedSnapshot<T extends Record<string, any>>(s: ObjectStoreImpl<T>): T {
  const as = s._as;
  const del = s._del;
  let copy: Record<PropertyKey, unknown> | undefined;
  for (let i = 0; i < as.length; i++) {
    const k = s._ks[i]!;
    const ext = as[i]!._ext;
    if (ext === undefined) continue;
    const isDel = del?.has(k);
    if (isDel ? hasOwn(s._d, k) : !Object.is((s._d as any)[k], ext.baseVal)) {
      copy ??= shallowCloneObj(s._d);
      if (isDel) delete copy[k];
      else defineProp(copy, k, ext.baseVal);
    }
  }
  if (copy !== undefined) return copy as T;
  s._sh = true;
  return s._d;
}

function applyFullSet<T extends Record<string, any>>(s: ObjectStoreImpl<T>, next: T): void {
  const prev = s._d;
  if (Object.is(prev, next) && Object.is(readCommittedSnapshot(s), next)) return;
  const onSW = s._sc._inst?.onStoreWrite;
  const prevSnap = onSW !== undefined ? readCommittedSnapshot(s) : undefined;
  s._d = next;
  s._sh = true;
  s._cv++;
  s._del = undefined;

  if (s._wk !== undefined) {
    for (const [k, ref] of s._wk) {
      const a = ref.deref();
      if (a === undefined) s._wk.delete(k);
      else if (hasOwn(next, k) || a.flags & F_WATCHING || hasActiveIntents(a)) unparkKey(s, k, a);
    }
  }
  if (s._ks.length === 0) {
    finishStoreWrite(s, prevSnap);
    return;
  }

  runBatch(s._sc, () => {
    s._sy = true;
    try {
      for (let i = s._ks.length - 1; i >= 0; i--) {
        const k = s._ks[i]!;
        const a = s._as[i]!;
        if (
          !(a.flags & F_WATCHING) &&
          (s._pin === undefined || !s._pin.has(k)) &&
          !hasActiveIntents(a)
        ) {
          swapRemoveAt(s, i);
          continue;
        }
        const nextVal = (next as any)[k];
        const hasIntents = hasActiveIntents(a);
        if (nextVal !== undefined && a._ext === undefined && Object.is(a._val, nextVal)) {
          continue;
        }
        const prevVer = a._version;
        a.setValue(nextVal);
        if (!hasOwn(next, k) && hasIntents) {
          (s._del ??= new Set()).add(k);
        }
        if (
          nextVal === undefined &&
          a._version === prevVer &&
          hasOwn(prev, k) !== hasOwn(next, k)
        ) {
          emitAtom(a, a._val);
        }
        if (a._ext !== undefined && !Object.is((s._d as any)[k], a._val)) {
          if (hasIntents || hasOwn(next, k)) mutateData(s, k, a._val, false);
        }
        if (s._pin?.has(k)) parkKey(s, k, a);
      }
    } finally {
      s._sy = false;
    }
    bumpRoot(s);
    if (onSW !== undefined) onSW(s, prevSnap, next);
  });
}

class ObjectStoreImpl<T extends Record<string, any>>
  implements ObjectStore<T>, DraftStoreTarget<T>
{
  declare _sc: ScopeImpl;
  declare _d: T;
  declare _sh: boolean;
  declare _rv: AtomNode<number>;
  declare _cv: number;
  declare _ks: (string | symbol)[];
  declare _as: AtomNode<any>[];
  declare _ki: Map<string | symbol, number>;
  declare _pin: Set<string | symbol> | undefined;
  /** Parked field() atoms, and the size at which collected ones are swept. */
  declare _wk: Map<string | symbol, WeakRef<AtomNode<any>>> | undefined;
  declare _wl: number;
  declare _lk: string | symbol | typeof UNSET;
  declare _la: AtomNode<any> | undefined;
  declare _px: T | undefined;
  declare _sy: boolean;
  declare _del: Set<string | symbol> | undefined;

  constructor(sc: ScopeImpl, initial: T) {
    this._sc = sc;
    this._d = initial;
    this._sh = true;
    this._rv = createAtom(sc, 0);
    this._cv = 0;
    this._ks = [];
    this._as = [];
    this._ki = new Map();
    this._pin = undefined;
    this._wk = undefined;
    this._wl = MIN_PARKED_SWEEP;
    this._lk = UNSET;
    this._la = undefined;
    this._px = undefined;
    this._sy = false;
    this._del = undefined;
  }

  get _dep(): AtomNode<number> {
    return this._rv;
  }

  _draftRead(base: 'committed' | 'effective'): T {
    if (base === 'committed') return readCommittedSnapshot(this);
    this._sh = true;
    return this._d;
  }

  _draftVersion(base: 'committed' | 'effective'): number {
    return base === 'effective' ? this._rv._version : this._cv;
  }

  _draftCommit(next: T): void {
    applyFullSet(this, next);
  }

  _applyFields(fields?: Record<string, unknown>, deletes?: readonly string[]): void {
    runBatch(this._sc, () => {
      if (deletes !== undefined) {
        for (let i = 0; i < deletes.length; i++) {
          writeStoreKey(this, deletes[i]! as keyof T, undefined, true);
        }
      }
      if (fields !== undefined) {
        const keys = Object.keys(fields);
        for (let i = 0; i < keys.length; i++) {
          const k = keys[i]!;
          writeStoreKey(this, k as keyof T, fields[k], false);
        }
      }
    });
  }

  peek(): T {
    return runUntracked(this._sc, () => this.get());
  }

  get(): T {
    const d = this._sc._draft;
    if (d !== undefined) return d.readStore(this);
    this._rv.get();
    this._sh = true;
    return this._d;
  }

  set(next: T | ((prev: T) => T)): void {
    const d = this._sc._draft;
    if (d !== undefined) {
      d.writeStore(this, next);
      return;
    }
    const val = typeof next === 'function' ? next(readCommittedSnapshot(this)) : next;
    applyFullSet(this, val);
  }

  setValue(value: T): void {
    const d = this._sc._draft;
    if (d !== undefined) {
      d.writeStore(this, value, true);
      return;
    }
    applyFullSet(this, value);
  }

  setKey<K extends keyof T>(key: K, value: T[K]): void {
    writeStoreKey(this, key, value, false);
  }

  deleteKey(key: keyof T): void {
    writeStoreKey(this, key, undefined, true);
  }

  field<K extends keyof T>(key: K): Atom<T[K]> {
    const k = normKey(key);
    const atom = ensureKeyAtom(this, k, true) as AtomNode<T[K]>;
    const ext = ensureAtomExt(atom);
    ext.storeParent = this;
    ext.storeKey = k;
    if (ext.onValueChange === undefined) {
      ext.onValueChange = (a, nextEff) => {
        syncFieldChange(this, k, a, nextEff);
      };
      parkKey(this, k, atom);
    }
    if (ext.onBaseChange === undefined) {
      ext.onBaseChange = (_a, prevBase) => {
        if (this._sy) return;
        unparkKey(this, k, atom);
        const wasDel = this._del !== undefined && this._del.delete(k);
        this._cv++;
        if (this._sc._inst?.onStoreWrite === undefined) return;
        const next = ext.baseVal;
        reportWrite(this, undefined, {
          k,
          had: !wasDel,
          prev: prevBase,
          has: true,
          next,
          on: undefined,
        });
      };
    }
    return atom;
  }

  subscribeField<R>(
    selector: (state: T) => R,
    listener: Subscriber<R>,
    options?: SubscribeFieldOptions<R>,
  ): Unsubscribe {
    const scope = options?.scope;
    if (scope !== undefined && (scope.mode === 'ssr' || scope.disposed)) return () => {};
    const px = getSelectorProxy(this);
    const comp = new ComputedNode(this._sc, () => selector(px), { equals: options?.equals });
    try {
      return subscribe(comp, listener, scope);
    } catch (err) {
      // Atoms created for a failed first read were never watched, so nothing else prunes them.
      for (let i = this._ks.length; i--;) pruneKey(this, this._ks[i]!, this._as[i]!);
      throw err;
    }
  }

  subscribe(listener: Subscriber<T>): Unsubscribe {
    return this._rv.subscribe(() => {
      this._sh = true;
      listener(this._d);
    });
  }
}

export function createObjectStore<T extends Record<string, any>>(
  initial: T,
  scope?: ReactiveScope,
): ObjectStore<T>;
export function createObjectStore<T extends Record<string, any>>(
  scope: ReactiveScope,
  initial: T,
): ObjectStore<T>;
export function createObjectStore<T extends Record<string, any>>(
  a: T | ReactiveScope,
  b?: ReactiveScope | T,
): ObjectStore<T> {
  const isSc = a instanceof ScopeImpl;
  const sc = resolveScope(isSc ? a : (b as ReactiveScope | undefined));
  const init = (isSc ? b : a) as T;
  return new ObjectStoreImpl<T>(sc, init);
}
