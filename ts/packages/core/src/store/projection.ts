import {
  ComputedNode,
  resolveScope,
  runBatch,
  runDetached,
  runUntracked,
  type DepNode,
} from '../core/internal.ts';
import { onCleanup } from '../core/owner.ts';
import type {
  FieldSubscribable,
  ReactiveScope,
  ReadableSignal,
  Subscriber,
  Unsubscribe,
} from '../core/types.ts';
import { createObjectStore, type SubscribeFieldOptions } from './object.ts';

const noop = (): void => {};
const hasOwn = Object.hasOwn;

export function createProjection<T extends Record<string, any>>(
  fn: (draft: T) => void,
  initial: T,
  scope?: ReactiveScope,
): ReadableSignal<T> & FieldSubscribable<T> {
  const sc = resolveScope(scope);
  const store = createObjectStore<T>({ ...initial }, sc);
  let runVer = 0;

  const runner = new ComputedNode<number>(sc, () => {
    const base = runUntracked(sc, () => store.peek());
    const writes = new Map<string | symbol, unknown>();
    const deletes = new Set<string | symbol>();

    const draft = new Proxy(base, {
      get(_t, prop) {
        if (deletes.has(prop)) return undefined;
        if (writes.has(prop)) return writes.get(prop);
        return (base as any)[prop];
      },
      set(_t, prop, value) {
        deletes.delete(prop);
        writes.set(prop, value);
        return true;
      },
      deleteProperty(_t, prop) {
        writes.delete(prop);
        deletes.add(prop);
        return true;
      },
      has(_t, prop) {
        if (deletes.has(prop)) return false;
        if (writes.has(prop)) return true;
        return prop in base;
      },
      ownKeys() {
        const keys: (string | symbol)[] = [];
        for (const k of Reflect.ownKeys(base)) {
          if (!deletes.has(k)) keys.push(k);
        }
        for (const k of writes.keys()) {
          if (!hasOwn(base, k) || deletes.has(k)) keys.push(k);
        }
        return keys;
      },
      getOwnPropertyDescriptor(_t, prop) {
        if (deletes.has(prop)) return undefined;
        if (writes.has(prop)) {
          return {
            value: writes.get(prop),
            writable: true,
            enumerable: true,
            configurable: true,
          };
        }
        const desc = Reflect.getOwnPropertyDescriptor(base, prop);
        if (desc === undefined) return undefined;
        return { ...desc, configurable: true };
      },
    });

    fn(draft);

    let changed = false;
    if (writes.size > 0 || deletes.size > 0) {
      const prevDraft = sc._draft;
      sc._draft = undefined;
      try {
        runUntracked(sc, () => {
          runBatch(sc, () => {
            for (const [k, v] of writes) {
              if (!hasOwn(base, k) || !Object.is((base as any)[k], v)) {
                changed = true;
                store.setKey(k as keyof T, v as T[keyof T]);
              }
            }
            for (const k of deletes) {
              if (hasOwn(base, k)) {
                changed = true;
                store.deleteKey(k as keyof T);
              }
            }
          });
        });
      } finally {
        sc._draft = prevDraft;
      }
    }

    return changed ? ++runVer : runVer;
  });

  let activeSubs = 0;
  let stopRunner: Unsubscribe | undefined;

  const retain = (): void => {
    if (++activeSubs === 1) {
      try {
        stopRunner = runDetached(sc, () => runner.subscribe(noop));
      } catch (err) {
        activeSubs--;
        throw err;
      }
    }
  };

  const release = (): void => {
    if (--activeSubs === 0 && stopRunner !== undefined) {
      const s = stopRunner;
      stopRunner = undefined;
      s();
    }
  };

  const projection: ReadableSignal<T> & FieldSubscribable<T> & { readonly _dep: DepNode } = {
    get _dep(): DepNode {
      return runner;
    },
    get(): T {
      runner.get();
      return store.get();
    },
    peek(): T {
      return runUntracked(sc, () => {
        runner.get();
        return store.peek();
      });
    },
    subscribeField<R>(
      selector: (state: T) => R,
      listener: Subscriber<R>,
      options?: SubscribeFieldOptions<R>,
    ): Unsubscribe {
      const targetScope = options?.scope;
      if (targetScope !== undefined && (targetScope.mode === 'ssr' || targetScope.disposed)) {
        return noop;
      }
      retain();
      const prevOwner = sc._owner;
      sc._owner = undefined;
      let unsub: Unsubscribe;
      try {
        unsub = store.subscribeField(selector, listener, options);
      } catch (err) {
        sc._owner = prevOwner;
        release();
        throw err;
      }
      sc._owner = prevOwner;
      let disposed = false;
      const stop = (): void => {
        if (disposed) return;
        disposed = true;
        unsub();
        release();
      };
      const ownerScope = targetScope !== undefined ? (targetScope as typeof sc) : sc;
      if (ownerScope._owner !== undefined) onCleanup(stop, ownerScope);
      return stop;
    },
  };
  return projection;
}
