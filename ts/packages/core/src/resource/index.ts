import { effect } from '../core/effect.ts';
import {
  createAtom,
  isNotReady,
  registerScopeCleanup,
  resolveScope,
  runDetached,
  runUntracked,
} from '../core/internal.ts';
import type {
  ReactiveScope,
  ReadableSignal,
  ReadonlyAtom,
  Subscriber,
  Unsubscribe,
} from '../core/types.ts';

export type ResourceState<T> =
  | { readonly status: 'pending'; readonly promise: Promise<void> }
  | { readonly status: 'refreshing'; readonly value: T }
  | { readonly status: 'ready'; readonly value: T }
  | { readonly status: 'error'; readonly error: unknown; readonly value: T | undefined }
  | { readonly status: 'disposed' };

export interface ResourceRetryOptions {
  /** Maximum number of retry attempts after the initial load fails. */
  readonly count: number;
  /** Optional delay in milliseconds (or backoff function receiving 1-based attempt and error). */
  readonly delayMs?: number | ((attempt: number, error: unknown) => number);
}

export interface ResourceOptions<T> {
  scope?: ReactiveScope;
  initialValue?: T;
  lazy?: boolean;
  /** Opt-in automatic retry on failure (default: 0 retries). */
  retry?: number | ResourceRetryOptions;
  /** Retain previous resolved value while refreshing and on error (default: true). */
  keepPreviousData?: boolean;
}

export interface Resource<T> {
  readonly state: ReadonlyAtom<ResourceState<T>>;
  /** Return the last successful result, suspend on the initial load, or throw the load error. */
  read(): T;
  /** Abort any in-flight load and re-run the loader while preserving reactive dependencies. */
  refetch(): void;
  /** Locally update the resolved value (aborting any in-flight request). */
  mutate(next: T | ((prev: T | undefined) => T)): void;
  dispose(): void;
}

function isPromiseLike(value: unknown): value is PromiseLike<unknown> {
  return (
    (typeof value === 'object' || typeof value === 'function') &&
    value !== null &&
    typeof (value as PromiseLike<unknown>).then === 'function'
  );
}

function waitAbortable(ms: number, signal: AbortSignal): Promise<boolean> {
  if (signal.aborted) return Promise.resolve(false);
  if (ms <= 0) return Promise.resolve(true);
  return new Promise<boolean>((done) => {
    const onAbort = (): void => {
      clearTimeout(timer);
      done(false);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      done(!signal.aborted);
    }, ms);
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

/** Synchronous signal reads in load select its dependencies. SSR runs the loader once. */
export function resource<T>(
  load: (signal: AbortSignal) => PromiseLike<T>,
  options?: ResourceOptions<T>,
): Resource<T> {
  const scope = resolveScope(options?.scope);
  if (scope.disposed) throw new Error('Resource scope disposed');
  let previous: { value: T } | undefined =
    options !== undefined && 'initialValue' in options
      ? { value: options.initialValue as T }
      : undefined;
  const isLazy = options?.lazy === true;
  const keepPrevious = options?.keepPreviousData !== false;
  const retryCount =
    typeof options?.retry === 'number'
      ? Math.max(0, Math.floor(options.retry))
      : Math.max(0, Math.floor(options?.retry?.count ?? 0));
  const retryDelay =
    typeof options?.retry === 'object' && options.retry !== null
      ? options.retry.delayMs
      : undefined;
  const state = createAtom<ResourceState<T>>(
    scope,
    isLazy
      ? previous
        ? { status: 'ready', value: previous.value }
        : { status: 'pending', promise: Promise.resolve() }
      : { status: 'disposed' },
  );
  const reload = createAtom(scope, 0);
  let cancel: Unsubscribe | undefined;
  let stop: Unsubscribe | undefined;
  let started = !isLazy;
  let disposed = false;

  async function publishAttempt(
    attempt: number,
    currentPromise: PromiseLike<T> | undefined,
    signal: AbortSignal,
    wake: () => void,
    syncError?: { error: unknown },
  ): Promise<void> {
    let lastError: unknown = syncError?.error;
    let hasError = syncError !== undefined;

    if (!hasError) {
      try {
        const value = await currentPromise!;
        if (signal.aborted) return;
        cancel = undefined;
        previous = { value };
        wake();
        state.setValue({ status: 'ready', value });
        return;
      } catch (error) {
        lastError = error;
        hasError = true;
      }
    }
    if (signal.aborted) return;
    if (attempt >= retryCount) {
      cancel = undefined;
      wake();
      state.setValue({ status: 'error', error: lastError, value: previous?.value });
      return;
    }
    const nextAttempt = attempt + 1;
    const delay =
      typeof retryDelay === 'function' ? retryDelay(nextAttempt, lastError) : (retryDelay ?? 0);
    if (!(await waitAbortable(delay, signal))) return;
    if (signal.aborted) return;
    let nextPromise: PromiseLike<T> | undefined;
    let nextError: { error: unknown } | undefined;
    try {
      nextPromise = runUntracked(scope, () => load(signal));
    } catch (error) {
      nextError = { error };
    }
    return publishAttempt(nextAttempt, nextPromise, signal, wake, nextError);
  }

  function start(): void {
    reload.get();
    if (cancel) runUntracked(scope, cancel);
    if (disposed) return;
    if (!keepPrevious) previous = undefined;
    const controller = new AbortController();
    let wake!: () => void;
    const suspended = new Promise<void>((res) => {
      wake = res;
    });
    cancel = () => {
      wake();
      controller.abort();
    };

    // Invoke load() before publishing 'pending' so reactive dependencies are always captured
    // even if a synchronous subscriber reacts to the 'pending' transition.
    let promise: PromiseLike<T> | undefined;
    let syncError: { error: unknown } | undefined;
    try {
      promise = load(controller.signal);
    } catch (error) {
      if (controller.signal.aborted) return;
      if (retryCount === 0) {
        cancel = undefined;
        wake();
        state.setValue({ status: 'error', error, value: previous?.value });
        return;
      }
      syncError = { error };
    }

    if (controller.signal.aborted) {
      if (promise !== undefined) void Promise.resolve(promise).catch(() => {});
      return;
    }
    state.setValue(
      previous
        ? { status: 'refreshing', value: previous.value }
        : { status: 'pending', promise: suspended },
    );
    if (controller.signal.aborted) {
      if (promise !== undefined) void Promise.resolve(promise).catch(() => {});
      return;
    }

    void publishAttempt(0, promise, controller.signal, wake, syncError);
  }

  function activate(): void {
    if (started || disposed) return;
    started = true;
    try {
      if (scope.mode === 'ssr') runUntracked(scope, start);
      else stop = runDetached(scope, () => effect(start, { scope }));
    } catch (error) {
      dispose();
      throw error;
    }
  }

  function refetch(): void {
    if (disposed) return;
    if (!started) {
      activate();
      return;
    }
    if (scope.mode === 'ssr') runUntracked(scope, start);
    else if (stop === undefined) stop = runDetached(scope, () => effect(start, { scope }));
    else reload.set((n) => n + 1);
  }

  function mutate(next: T | ((prev: T | undefined) => T)): void {
    if (disposed) return;
    started = true;
    if (cancel) {
      const abort = cancel;
      cancel = undefined;
      runUntracked(scope, abort);
    }
    const value =
      typeof next === 'function'
        ? runUntracked(scope, () => (next as (prev: T | undefined) => T)(previous?.value))
        : next;
    previous = { value };
    state.setValue({ status: 'ready', value });
  }

  function dispose(): void {
    if (disposed) return;
    disposed = true;
    unregister();
    try {
      stop?.();
    } finally {
      cancel?.();
      cancel = previous = undefined;
      state.setValue({ status: 'disposed' });
    }
  }

  const unregister = registerScopeCleanup(scope, dispose);
  if (!isLazy) {
    try {
      if (scope.mode === 'ssr') runUntracked(scope, start);
      else stop = runDetached(scope, () => effect(start, { scope }));
    } catch (error) {
      dispose();
      throw error;
    }
  }

  // `_dep` lets subscribers resolve the scope that owns the state, so a subscription made
  // through another scope still tracks it.
  const exposedState: ReadonlyAtom<ResourceState<T>> & { readonly _dep?: unknown } = isLazy
    ? {
        _dep: state,
        get(): ResourceState<T> {
          activate();
          return state.get();
        },
        peek(): ResourceState<T> {
          return state.peek();
        },
        subscribe(listener: Subscriber<ResourceState<T>>): Unsubscribe {
          const unsub = state.subscribe(listener);
          try {
            activate();
          } catch (err) {
            unsub();
            throw err;
          }
          return unsub;
        },
      }
    : state;

  return {
    state: exposedState,
    read() {
      activate();
      const current = state.get();
      switch (current.status) {
        case 'pending':
          throw current.promise;
        case 'error':
          throw current.error;
        case 'disposed':
          throw new Error('Resource disposed');
        default:
          return current.value;
      }
    },
    refetch,
    mutate,
    dispose,
  };
}

function isResource(target: Resource<any> | ReadableSignal<any>): target is Resource<any> {
  return (
    typeof target === 'object' &&
    target !== null &&
    'state' in target &&
    typeof target.read === 'function'
  );
}

export function isPending(target: Resource<any> | ReadableSignal<any>): boolean {
  if (isResource(target)) {
    const st = target.state.get();
    return st.status === 'pending' || st.status === 'refreshing';
  }
  try {
    target.get();
    return false;
  } catch (err) {
    return isNotReady(err) || isPromiseLike(err);
  }
}

export function resolve<T>(fn: () => T, scope?: ReactiveScope): Promise<T> {
  const sc = resolveScope(scope);
  return new Promise<T>((res, rej) => {
    let settled = false;
    let stop: Unsubscribe | undefined;
    let unregScope: Unsubscribe | undefined;
    let waitingPromise: PromiseLike<unknown> | undefined;
    const retryTrigger = createAtom(sc, 0);

    const cleanup = (): void => {
      if (unregScope !== undefined) {
        const u = unregScope;
        unregScope = undefined;
        u();
      }
      if (stop !== undefined) {
        const s = stop;
        stop = undefined;
        s();
      }
    };

    const finish = (ok: boolean, val: unknown): void => {
      if (settled) return;
      settled = true;
      cleanup();
      if (ok) res(val as T);
      else rej(val);
    };

    if (sc.disposed) {
      finish(false, new Error('Scope disposed'));
      return;
    }

    if (sc.mode === 'ssr') {
      unregScope = registerScopeCleanup(sc, () => {
        finish(false, new Error('Scope disposed'));
      });
      const runSsr = (): void => {
        if (settled || sc.disposed) return;
        try {
          finish(true, runUntracked(sc, fn));
        } catch (err) {
          const p = isNotReady(err) ? err.promise : isPromiseLike(err) ? err : undefined;
          if (p !== undefined) {
            Promise.resolve(p).then(runSsr, runSsr);
          } else {
            finish(false, err);
          }
        }
      };
      runSsr();
      return;
    }

    const run = (): void => {
      if (settled) return;
      retryTrigger.get();
      try {
        const val = fn();
        finish(true, val);
      } catch (err) {
        const p = isNotReady(err) ? err.promise : isPromiseLike(err) ? err : undefined;
        if (isNotReady(err) || p !== undefined) {
          if (p !== undefined && p !== waitingPromise) {
            waitingPromise = p;
            const trigger = (): void => {
              if (!settled && !sc.disposed) retryTrigger.set((n) => n + 1);
            };
            Promise.resolve(p).then(trigger, trigger);
          }
          return;
        }
        finish(false, err);
      }
    };

    unregScope = registerScopeCleanup(sc, () => {
      finish(false, new Error('Scope disposed'));
    });
    stop = runDetached(sc, () => effect(run, { scope: sc }));
    if (settled) cleanup();
  });
}
