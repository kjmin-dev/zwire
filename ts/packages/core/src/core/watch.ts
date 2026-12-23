import {
  OwnerNode,
  bindOwnedStop,
  cleanOwner,
  disposeOwner,
  disposeSafe,
  execOwned,
  registerOwnerCleanup,
  runWithOwner,
} from './owner.ts';
import { ScopeImpl, defaultScope, noop, resolveDepNode, runUntracked, subscribe } from './scope.ts';
import type {
  CleanupFn,
  EffectOptions,
  ReadableSignal,
  Unsubscribe,
  WatchCallback,
  WatchOptions,
} from './types.ts';

function createWatch<T>(
  scope: ScopeImpl,
  source: ReadableSignal<T>,
  callback: WatchCallback<T>,
  options?: WatchOptions<T>,
): Unsubscribe {
  if (scope._batchDepth < 0 || scope._owner?.disposed) return noop;
  const owner = new OwnerNode(scope, scope._owner);
  const eq = options?.equals;
  const onClean = (cb: CleanupFn): void => registerOwnerCleanup(owner, cb);
  let prevVal!: T;
  const invoke = (next: T, prev: T | undefined): void => {
    cleanOwner(owner);
    if (!owner.disposed) {
      runUntracked(scope, () => execOwned(owner, () => callback(next, prev, onClean)));
    }
  };
  let stop!: Unsubscribe;
  try {
    stop = runWithOwner(undefined, () =>
      subscribe(
        source,
        (next) => {
          if (owner.disposed || (eq !== undefined && eq(prevVal, next))) return;
          const prev = prevVal;
          prevVal = next;
          invoke(next, prev);
        },
        scope,
      ),
    );
  } catch (err) {
    disposeSafe(() => disposeOwner(owner));
    throw err;
  }
  const dispose = bindOwnedStop(scope, owner, stop);
  try {
    const srcScope = resolveDepNode(source)?._scope;
    prevVal = runUntracked(scope, () =>
      srcScope !== undefined && srcScope !== scope
        ? runUntracked(srcScope, () => source.get())
        : source.get(),
    );
  } catch (err) {
    disposeSafe(dispose);
    throw err;
  }
  if (options?.immediate) {
    try {
      invoke(prevVal, undefined);
    } catch (err) {
      disposeSafe(dispose);
      throw err;
    }
  }
  return dispose;
}

export function watch<T>(
  source: ReadableSignal<T>,
  callback: WatchCallback<T>,
  options?: WatchOptions<T> & EffectOptions,
): Unsubscribe {
  return createWatch(
    (options?.scope as ScopeImpl | undefined) ?? (defaultScope as ScopeImpl),
    source,
    callback,
    options,
  );
}
