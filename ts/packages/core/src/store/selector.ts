import { F_WATCHING } from '../core/flags.ts';
import {
  AtomNode,
  ScopeImpl,
  createAtom,
  registerScopeCleanup,
  resolveDepNode,
  resolveScope,
  runBatch,
  runDetached,
  runUntracked,
  subscribe,
} from '../core/internal.ts';
import type {
  ReactiveScope,
  ReadableSignal,
  ReadonlyAtom,
  Subscriber,
  Unsubscribe,
} from '../core/types.ts';

function readUntracked<T>(source: ReadableSignal<T>, sc: ScopeImpl): T {
  return source.peek !== undefined ? source.peek() : runUntracked(sc, () => source.get());
}

class SelectorAtom<T> implements ReadonlyAtom<boolean> {
  declare _atom: AtomNode<boolean>;
  declare _key: T;
  declare _sync: (atom: AtomNode<boolean>, key: T) => void;
  /** Next watched handle for the same key. */
  declare _nx: SelectorAtom<T> | undefined;

  constructor(atom: AtomNode<boolean>, key: T, sync: (atom: AtomNode<boolean>, key: T) => void) {
    this._atom = atom;
    this._key = key;
    this._sync = sync;
    this._nx = undefined;
  }

  get _dep(): AtomNode<boolean> {
    return this._atom;
  }

  get(): boolean {
    this._sync(this._atom, this._key);
    return this._atom.get();
  }

  peek(): boolean {
    this._sync(this._atom, this._key);
    return this._atom.peek();
  }

  subscribe(listener: Subscriber<boolean>): Unsubscribe {
    this._sync(this._atom, this._key);
    return this._atom.subscribe(listener);
  }
}

/**
 * Creates an O(1) keyed selection matcher over `source`, or a custom predicate matcher when `fn`
 * is provided.
 * With the default `Object.is` matcher, only the previously matched key and newly matched key
 * atoms update when `source` changes; unwatched keys are automatically pruned via `onUnwatched`.
 */
export function createSelector<T>(
  source: ReadableSignal<T>,
  scope?: ReactiveScope,
): (key: T) => ReadonlyAtom<boolean>;
export function createSelector<T>(
  scope: ReactiveScope,
  source: ReadableSignal<T>,
): (key: T) => ReadonlyAtom<boolean>;
export function createSelector<T, K = T>(
  source: ReadableSignal<T>,
  fn: (key: K, value: T) => boolean,
  scope?: ReactiveScope,
): (key: K) => ReadonlyAtom<boolean>;
export function createSelector<T, K = T>(
  scope: ReactiveScope,
  source: ReadableSignal<T>,
  fn: (key: K, value: T) => boolean,
): (key: K) => ReadonlyAtom<boolean>;
export function createSelector<T, K = T>(
  a: ReadableSignal<T> | ReactiveScope,
  b?: ReactiveScope | ReadableSignal<T> | ((key: K, value: T) => boolean),
  c?: ReactiveScope | ((key: K, value: T) => boolean),
): (key: K) => ReadonlyAtom<boolean> {
  const isSc = a instanceof ScopeImpl;
  const source = (isSc ? b : a) as ReadableSignal<T>;
  const matcher = isSc
    ? typeof c === 'function'
      ? c
      : undefined
    : typeof b === 'function'
      ? b
      : undefined;
  const explicitScope = (isSc ? a : typeof b === 'function' ? c : b) as ReactiveScope | undefined;
  const sc = resolveScope(explicitScope ?? resolveDepNode(source)?._scope);

  const map = new Map<K, SelectorAtom<K>>();
  let unsub: Unsubscribe | undefined;
  let current: T = undefined as T;

  const isMatch = (key: K, value: T): boolean =>
    matcher !== undefined ? matcher(key, value) : Object.is(value, key);

  const stopSource = (): void => {
    const stop = unsub;
    if (stop !== undefined) {
      unsub = undefined;
      stop();
    }
  };

  registerScopeCleanup(sc, () => {
    stopSource();
    map.clear();
  });

  const ensureSub = (): void => {
    if (unsub !== undefined) return;
    current = readUntracked(source, sc);
    unsub = runDetached(sc, () =>
      subscribe(
        source,
        (next) => {
          if (Object.is(current, next)) return;
          const prev = current;
          current = next;
          if (matcher === undefined) {
            const prevEntry = map.get(prev as unknown as K);
            const nextEntry = map.get(next as unknown as K);
            if (prevEntry !== undefined || nextEntry !== undefined) {
              runBatch(sc, () => {
                for (let e = prevEntry; e !== undefined; e = e._nx) e._atom.setValue(false);
                for (let e = nextEntry; e !== undefined; e = e._nx) e._atom.setValue(true);
              });
            }
          } else {
            const updates: [AtomNode<boolean>, boolean][] = [];
            for (const [key, head] of map) {
              const matched = matcher(key, next);
              for (let e: SelectorAtom<K> | undefined = head; e !== undefined; e = e._nx) {
                if (e._atom._val !== matched) updates.push([e._atom, matched]);
              }
            }
            if (updates.length > 0) {
              runBatch(sc, () => {
                for (let i = 0; i < updates.length; i++) {
                  const [atom, matched] = updates[i]!;
                  atom.setValue(matched);
                }
              });
            }
          }
        },
        sc,
      ),
    );
  };

  const syncIfUnwatched = (atom: AtomNode<boolean>, key: K): void => {
    if ((atom.flags & F_WATCHING) !== 0) return;
    const live = unsub !== undefined ? current : readUntracked(source, sc);
    const matched = isMatch(key, live);
    if (atom._val !== matched) {
      atom._val = matched;
      atom._version++;
    }
  };

  return (key: K): ReadonlyAtom<boolean> => {
    const hit = map.get(key);
    if (hit !== undefined) return hit;

    const live = unsub !== undefined ? current : readUntracked(source, sc);
    let entry!: SelectorAtom<K>;
    const atom = createAtom(sc, isMatch(key, live), {
      onWatched: () => {
        ensureSub();
        entry._nx = map.get(key);
        map.set(key, entry);
        const matched = isMatch(key, current);
        if (atom._val !== matched) {
          atom._val = matched;
          atom._version++;
        }
      },
      onUnwatched: () => {
        const next = entry._nx;
        entry._nx = undefined;
        let e = map.get(key);
        if (e === entry) {
          if (next !== undefined) map.set(key, next);
          else if (map.delete(key) && map.size === 0) stopSource();
          return;
        }
        while (e !== undefined && e._nx !== entry) e = e._nx;
        if (e !== undefined) e._nx = next;
      },
    });
    entry = new SelectorAtom<K>(atom, key, syncIfUnwatched);
    return entry;
  };
}
