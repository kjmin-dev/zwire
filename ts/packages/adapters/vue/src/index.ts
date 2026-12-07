import {
  computed,
  customRef,
  toRaw,
  toValue,
  watchEffect,
  type ComputedRef,
  type MaybeRefOrGetter,
  type Ref,
} from 'vue';
import {
  subscribe,
  type EqualityFn,
  type FieldSubscribable,
  type ReactiveScope,
  type ReadableSignal,
  type WritableSignal,
} from '@zwire/core';

import { assertEffectScope, scopeSource, type HookOptions } from './context.ts';
export {
  ScopeKey,
  ScopeProvider,
  provideScope,
  useScope,
  useScoped,
  type HookOptions,
  type ScopeProviderProps,
} from './context.ts';

export interface SelectorOptions<S> extends HookOptions {
  equals?: EqualityFn<S>;
}

function isFieldSubscribable<T>(s: ReadableSignal<T>): s is FieldSubscribable<T> {
  return typeof (s as Partial<FieldSubscribable<T>>).subscribeField === 'function';
}

/** Resolves a possibly reactive source and strips any Vue proxy wrapped around the signal. */
function resolve<Sig extends object>(signal: MaybeRefOrGetter<Sig>): Sig {
  return toRaw(toValue(signal));
}

function bridge<T>(
  signal: MaybeRefOrGetter<ReadableSignal<T>>,
  scope: ReactiveScope | undefined,
  write?: (value: T) => void,
): Ref<T> {
  const sc = scopeSource(scope);
  return customRef<T>((track, trigger) => {
    watchEffect((onCleanup) => onCleanup(subscribe(resolve(signal), trigger, toValue(sc))), {
      flush: 'sync',
    });
    return {
      get(): T {
        track();
        return resolve(signal).get();
      },
      set(value: T): void {
        write?.(value);
      },
    };
  });
}

/**
 * Tracks a zwire signal as a Vue ref. The ref reads through to `signal.get()`, so snapshots are
 * never copied or deeply proxied. `signal` may be a ref or getter to switch sources reactively.
 */
export function useSignal<T>(
  signal: MaybeRefOrGetter<ReadableSignal<T>>,
  options?: HookOptions,
): Readonly<Ref<T>> {
  assertEffectScope('useSignal');
  return bridge(signal, options?.scope);
}

/** Two-way ref over a writable zwire signal, suitable for `v-model`. */
export function useAtom<T>(
  signal: MaybeRefOrGetter<WritableSignal<T>>,
  options?: HookOptions,
): Ref<T> {
  assertEffectScope('useAtom');
  return bridge(signal, options?.scope, (value) => {
    const sig = resolve(signal);
    if (sig.setValue !== undefined) sig.setValue(value);
    else sig.set(() => value);
  });
}

/**
 * Derives a slice of `source`. Dependents re-run only when `equals` reports a changed slice, and
 * an equal slice keeps its previous reference.
 */
export function useSelector<T, S>(
  source: MaybeRefOrGetter<ReadableSignal<T>>,
  selector: (value: T) => S,
  equalsOrOptions?: EqualityFn<S> | SelectorOptions<S>,
): ComputedRef<S> {
  assertEffectScope('useSelector');
  const opts = typeof equalsOrOptions === 'function' ? undefined : equalsOrOptions;
  const eq = (typeof equalsOrOptions === 'function' ? equalsOrOptions : opts?.equals) ?? Object.is;
  const sc = scopeSource(opts?.scope);
  const tracked = customRef<T>((track, trigger) => {
    watchEffect(
      (onCleanup) => {
        const sig = resolve(source);
        const activeScope = toRaw(toValue(sc));
        onCleanup(
          isFieldSubscribable(sig)
            ? sig.subscribeField(selector, trigger, { equals: () => false, scope: activeScope })
            : subscribe(sig, trigger, activeScope),
        );
      },
      { flush: 'sync' },
    );
    return {
      get(): T {
        track();
        return resolve(source).get();
      },
      set(): void {},
    };
  });
  let has = false;
  let last: S;
  return computed<S>(() => {
    const next = selector(tracked.value);
    if (has && eq(last, next)) return last;
    has = true;
    last = next;
    return next;
  });
}
