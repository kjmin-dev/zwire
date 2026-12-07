import {
  AtomNode,
  ScopeImpl,
  createAtom,
  defineProp,
  endBatch,
  readSignalCommitted,
  registerKeyedSignal,
  resolveDepNode,
  resolveScope,
  writeSignalBase,
} from '../core/internal.ts';
import type { Atom, AtomOptions, ReactiveScope, WritableSignal } from '../core/types.ts';

export type HydratedState = Record<string, unknown>;

export interface HydratableOptions<T> extends Omit<AtomOptions<T>, 'key'> {
  scope?: ReactiveScope;
}

export interface HydratableSignalOptions {
  scope?: ReactiveScope;
}

export function hydratable<T>(key: string, initial: T, options?: HydratableOptions<T>): Atom<T>;
export function hydratable<S extends WritableSignal<any>>(
  signal: S,
  key: string,
  options?: HydratableSignalOptions,
): S;
export function hydratable<T>(
  keyOrSignal: string | WritableSignal<any>,
  initialOrKey: T | string,
  options?: HydratableOptions<T>,
): Atom<T> | WritableSignal<any> {
  if (typeof keyOrSignal === 'string') {
    const sc = resolveScope(options?.scope);
    return createAtom(
      sc,
      initialOrKey as T,
      options === undefined ? { key: keyOrSignal } : { ...options, key: keyOrSignal },
    );
  }
  if (
    keyOrSignal != null &&
    typeof keyOrSignal.get === 'function' &&
    typeof keyOrSignal.set === 'function'
  ) {
    const sc =
      options?.scope !== undefined
        ? resolveScope(options.scope)
        : (resolveDepNode(keyOrSignal)?._scope ?? resolveScope());
    registerKeyedSignal(sc, initialOrKey as string, keyOrSignal);
    return keyOrSignal;
  }
  throw new TypeError(
    '[@zwire/core/protocol] hydratable() expects a key string or a WritableSignal',
  );
}

export function deleteKeyed(scope: ReactiveScope, key: string): void;
export function deleteKeyed(key: string): void;
export function deleteKeyed(scopeOrKey: ReactiveScope | string, maybeKey?: string): void {
  const isScope = scopeOrKey instanceof ScopeImpl;
  const sc = isScope ? scopeOrKey : resolveScope();
  const key = (isScope ? maybeKey : scopeOrKey) as string;
  const hyd = sc._hydrated;
  if (hyd !== undefined && hyd.delete(key) && hyd.size === 0) {
    sc._hydrated = undefined;
  }
  (sc._tombstones ??= new Set()).add(key);
  const sig = sc._keyed?.get(key);
  if (sig instanceof AtomNode) {
    writeSignalBase(sc, sig, undefined);
  }
}

export function dehydrate(scope?: ReactiveScope): HydratedState {
  const sc = resolveScope(scope);
  const out: HydratedState = {};
  const keyed = sc._keyed;
  const tombstones = sc._tombstones;
  if (keyed !== undefined) {
    for (const [k, sig] of keyed) {
      if (tombstones !== undefined && tombstones.has(k)) continue;
      const val =
        sig instanceof AtomNode
          ? sig._ext !== undefined
            ? sig._ext.baseVal
            : sig._val
          : readSignalCommitted(sc, sig);
      if (val === undefined) continue;
      defineProp(out, k, val);
    }
  }
  return out;
}

export function hydrate(scope: ReactiveScope, data: HydratedState): void;
export function hydrate(data: HydratedState): void;
export function hydrate(
  scopeOrData: ReactiveScope | HydratedState,
  maybeData?: HydratedState,
): void {
  const isScope = scopeOrData instanceof ScopeImpl;
  const sc = isScope ? scopeOrData : resolveScope();
  const data = isScope ? maybeData : (scopeOrData as HydratedState);
  if (data == null) return;
  const prevD = sc._draft;
  const prevHyd = sc._hydrating;
  sc._draft = undefined;
  sc._hydrating = true;
  sc._batchDepth++;
  try {
    const keys = Object.keys(data);
    const keyed = sc._keyed;
    let hyd = sc._hydrated;
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i]!;
      const val = data[k];
      if (sc._tombstones !== undefined && sc._tombstones.delete(k) && sc._tombstones.size === 0) {
        sc._tombstones = undefined;
      }
      const sig = keyed?.get(k);
      if (sig !== undefined) {
        if (hyd !== undefined && hyd.delete(k) && hyd.size === 0) {
          sc._hydrated = hyd = undefined;
        }
        if (sig instanceof AtomNode) {
          AtomNode.prototype.setValue.call(sig, val);
        } else {
          writeSignalBase(sc, sig, val);
        }
      } else {
        (hyd ??= sc._hydrated = new Map()).set(k, val);
      }
    }
  } finally {
    sc._hydrating = prevHyd;
    sc._draft = prevD;
    endBatch(sc);
  }
}
