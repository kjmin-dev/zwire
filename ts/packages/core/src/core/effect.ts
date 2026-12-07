import { ComputedNode } from './computed.ts';
import { F_USER_EFFECT } from './flags.ts';
import {
  bindOwnedStop,
  cleanOwner,
  dispatchOwnerError,
  disposeOwner,
  disposeSafe,
  execOwned,
  mkOwner,
  registerOwnerCleanup,
} from './owner.ts';
import { ScopeImpl, defaultScope, noop, runUntracked, subscribeDep } from './scope.ts';
import type {
  CleanupFn,
  EffectFn,
  EffectOptions,
  SplitEffectOptions,
  Unsubscribe,
} from './types.ts';

function createEffect(scope: ScopeImpl, fn: EffectFn): Unsubscribe {
  if (scope._batchDepth < 0 || scope._owner?.disposed) return noop;
  const owner = mkOwner(scope, scope._owner);
  let runVer = 0;
  const onClean = (cb: CleanupFn): void => registerOwnerCleanup(owner, cb);
  const runner = new ComputedNode<number>(scope, () => {
    cleanOwner(owner);
    if (!owner.disposed) execOwned(owner, () => fn(onClean));
    return ++runVer;
  });
  runner.flags |= F_USER_EFFECT;
  let stop!: Unsubscribe;
  try {
    stop = subscribeDep(scope, runner, noop, false);
  } catch (err) {
    disposeSafe(() => disposeOwner(owner));
    throw err;
  }
  return bindOwnedStop(scope, owner, stop);
}

function createSplitEffect<T>(
  scope: ScopeImpl,
  compute: (prev: T | undefined) => T,
  apply: (value: T, prev: T | undefined) => CleanupFn | void,
  options?: SplitEffectOptions<T>,
): Unsubscribe {
  if (scope._batchDepth < 0 || scope._owner?.disposed) return noop;
  const owner = mkOwner(scope, scope._owner);
  let prevVal: T | undefined;
  let caughtCompute = false;
  const runApply = (val: T): void => {
    if (caughtCompute) {
      caughtCompute = false;
      return;
    }
    cleanOwner(owner);
    if (owner.disposed) return;
    const prev = prevVal;
    prevVal = val;
    runUntracked(scope, () => execOwned(owner, () => apply(val, prev)));
  };
  const comp = new ComputedNode<T>(
    scope,
    (prev) => {
      try {
        return compute(prev);
      } catch (err) {
        if (dispatchOwnerError(owner, err)) {
          caughtCompute = true;
          return prev as T;
        }
        throw err;
      }
    },
    options,
  );
  let stop!: Unsubscribe;
  try {
    stop = subscribeDep(scope, comp, runApply, false);
  } catch (err) {
    disposeSafe(() => disposeOwner(owner));
    throw err;
  }
  const dispose = bindOwnedStop(scope, owner, stop);
  try {
    runApply(comp._val);
  } catch (err) {
    disposeSafe(dispose);
    throw err;
  }
  return dispose;
}

export function effect(fn: EffectFn, options?: EffectOptions): Unsubscribe;
export function effect<T>(
  compute: (prev: T | undefined) => T,
  apply: (value: T, prev: T | undefined) => CleanupFn | void,
  options?: SplitEffectOptions<T> & EffectOptions,
): Unsubscribe;
export function effect<T>(
  fnOrCompute: EffectFn | ((prev: T | undefined) => T),
  applyOrOptions?: ((value: T, prev: T | undefined) => CleanupFn | void) | EffectOptions,
  options?: SplitEffectOptions<T> & EffectOptions,
): Unsubscribe {
  if (typeof applyOrOptions === 'function') {
    return createSplitEffect(
      (options?.scope as ScopeImpl | undefined) ?? (defaultScope as ScopeImpl),
      fnOrCompute as (prev: T | undefined) => T,
      applyOrOptions,
      options,
    );
  }
  return createEffect(
    (applyOrOptions?.scope as ScopeImpl | undefined) ?? (defaultScope as ScopeImpl),
    fnOrCompute as EffectFn,
  );
}
