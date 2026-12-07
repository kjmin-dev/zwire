import { getContext, onDestroy, setContext } from 'svelte';
import { createSubscriber } from 'svelte/reactivity';
import type { Readable, Writable } from 'svelte/store';
import {
  createChildScope,
  defaultScope,
  disposeScope,
  subscribe as subscribeSignal,
  type EqualityFn,
  type FieldSubscribable,
  type ReactiveScope,
  type ReadableSignal,
  type ScopeMode,
  type Scoped,
  type WritableSignal,
} from '@zwire/core';

function isFieldSubscribable<T>(s: ReadableSignal<T>): s is FieldSubscribable<T> {
  return typeof (s as Partial<FieldSubscribable<T>>).subscribeField === 'function';
}

/** A static value, or a getter read on every access to switch sources reactively. */
export type MaybeGetter<T> = T | (() => T);

/** Reactive read-only view of a zwire signal; read `current` inside markup, `$derived` or `$effect`. */
export interface SignalRef<T> {
  readonly current: T;
}

/** Reactive two-way view of a writable zwire signal, suitable for `bind:value={ref.current}`. */
export interface AtomRef<T> {
  current: T;
}

/** Options shared by every hook; `scope` overrides the scope provided through context. */
export interface HookOptions {
  scope?: ReactiveScope;
}

export interface SelectorOptions<S> extends HookOptions {
  equals?: EqualityFn<S>;
}

const SCOPE_KEY: unique symbol = /* @__PURE__ */ Symbol('zwire.scope');

/**
 * Provides a scope to every descendant of the current component (call during component init) and
 * returns it. Without a scope, or while a getter returns `undefined`, it provides a scope it
 * creates under the enclosing one and disposes with the component.
 */
export function provideScope(
  scope?: ReactiveScope | (() => ReactiveScope | undefined),
  options?: { mode?: ScopeMode },
): ReactiveScope {
  const parent = useScope();
  let owned: ReactiveScope | undefined;
  const own = (): ReactiveScope => (owned ??= createChildScope(parent, { mode: options?.mode }));
  const get = (): ReactiveScope => {
    const given = typeof scope === 'function' ? scope() : scope;
    if (given === undefined) return own();
    if (given.disposed) throw new Error('[@zwire/svelte] provideScope() received a disposed scope');
    return given;
  };
  try {
    onDestroy(() => {
      if (owned) disposeScope(owned);
    });
    setContext(SCOPE_KEY, get);
  } catch {
    throw new Error(
      '[@zwire/svelte] provideScope() must be called during component initialization',
    );
  }
  return get();
}

/** The scope provided through context, or `defaultScope` outside component initialisation. */
export function useScope(): ReactiveScope {
  try {
    return getContext<(() => ReactiveScope) | undefined>(SCOPE_KEY)?.() ?? defaultScope;
  } catch {
    // Outside component initialisation there is no context to read.
    return defaultScope;
  }
}

/** The instance of a `scoped()` definition for the active scope. */
export function useScoped<T>(definition: Scoped<T>, options?: HookOptions): T {
  return definition(options?.scope ?? useScope());
}

/**
 * Returns a reader that resolves the active signal and registers the calling effect with a
 * `createSubscriber` bound to it. The zwire subscription starts with the first tracking reader,
 * stops after the last one is destroyed, and never starts during server rendering.
 */
function tracker<T, Sig extends ReadableSignal<T>>(
  source: MaybeGetter<Sig>,
  scope: ReactiveScope,
): () => Sig {
  let active: Sig | undefined;
  let subscribe: (() => void) | undefined;
  return () => {
    const signal = typeof source === 'function' ? source() : source;
    if (subscribe === undefined || signal !== active) {
      active = signal;
      subscribe = createSubscriber((update) => subscribeSignal(signal, update, scope));
    }
    subscribe();
    return signal;
  };
}

/**
 * Tracks a zwire signal from Svelte 5 runes code. `current` reads through to `signal.get()`.
 * Pass a getter (`() => atom`) to switch sources reactively.
 */
export function useSignal<T>(
  signal: MaybeGetter<ReadableSignal<T>>,
  options?: HookOptions,
): SignalRef<T> {
  const read = tracker<T, ReadableSignal<T>>(signal, options?.scope ?? useScope());
  return {
    get current(): T {
      return read().get();
    },
  };
}

/** Two-way view over a writable zwire signal; assigning `current` writes the signal. */
export function useAtom<T>(
  signal: MaybeGetter<WritableSignal<T>>,
  options?: HookOptions,
): AtomRef<T> {
  const read = tracker<T, WritableSignal<T>>(signal, options?.scope ?? useScope());
  return {
    get current(): T {
      return read().get();
    },
    set current(value: T) {
      const sig = typeof signal === 'function' ? signal() : signal;
      if (sig.setValue !== undefined) sig.setValue(value);
      else sig.set(() => value);
    },
  };
}

/**
 * Derives a slice of `source`. Dependent effects re-run only when `equals` reports a changed
 * slice, and an equal slice keeps its previous reference.
 */
export function useSelector<T, S>(
  source: MaybeGetter<ReadableSignal<T>>,
  selector: (value: T) => S,
  equalsOrOptions?: EqualityFn<S> | SelectorOptions<S>,
): SignalRef<S> {
  const opts = typeof equalsOrOptions === 'function' ? undefined : equalsOrOptions;
  const activeScope = opts?.scope ?? useScope();
  const eq = (typeof equalsOrOptions === 'function' ? equalsOrOptions : opts?.equals) ?? Object.is;
  let has = false;
  let last: S;
  let active: ReadableSignal<T> | undefined;
  let subscribe: (() => void) | undefined;

  return {
    get current(): S {
      const signal = typeof source === 'function' ? source() : source;
      if (subscribe === undefined || signal !== active) {
        active = signal;
        subscribe = createSubscriber((update) => {
          if (isFieldSubscribable(signal)) {
            return signal.subscribeField(selector, update, {
              equals: () => false,
              scope: activeScope,
            });
          }
          let hasActive = false;
          let activeVal: S;
          try {
            activeVal = selector(signal.get());
            hasActive = true;
          } catch {
            // Initial selector error will be surfaced on read.
          }
          return subscribeSignal(
            signal,
            (next) => {
              try {
                const nextSel = selector(next);
                if (hasActive && eq(activeVal, nextSel) && (!has || eq(last, nextSel))) return;
                activeVal = nextSel;
                hasActive = true;
                update();
              } catch {
                hasActive = false;
                update();
              }
            },
            activeScope,
          );
        });
      }
      subscribe();
      const next = selector(signal.get());
      if (has && eq(last, next)) return last;
      has = true;
      last = next;
      return next;
    },
  };
}

/** Adapts a zwire signal to the Svelte store contract (`$store` auto-subscription). */
export function toReadable<T>(signal: ReadableSignal<T>, options?: HookOptions): Readable<T> {
  const activeScope = options?.scope ?? useScope();
  return {
    subscribe(run) {
      const stop = subscribeSignal(signal, run, activeScope);
      try {
        run(signal.get());
      } catch (err) {
        stop();
        throw err;
      }
      return stop;
    },
  };
}

/** Adapts a writable zwire signal to a Svelte writable store (`bind:value={$store}`). */
export function toWritable<T>(signal: WritableSignal<T>, options?: HookOptions): Writable<T> {
  return {
    subscribe: toReadable(signal, options).subscribe,
    set(value) {
      if (signal.setValue !== undefined) signal.setValue(value);
      else signal.set(() => value);
    },
    update(updater) {
      signal.set(updater);
    },
  };
}
