// Framework-neutral state machines behind the `/tx` hooks. Each adapter ships its own copy:
// adapters never import one another.
import {
  batch,
  createRoot,
  onCleanup,
  type ReactiveScope,
  type ReadableSignal,
  type WritableSignal,
} from '@zwire/core';
import {
  createDraft,
  createOptimisticLayer,
  runOptimistic,
  type Draft,
  type DraftBaseMode,
  type DraftCommitOptions,
  type OptimisticLayer,
  type OptimisticTx,
} from '@zwire/core/tx';

export type Concurrency = 'parallel' | 'latest' | 'drop';

export interface OptimisticActionOptions<R> {
  /** Authoritative write applied atomically with the removal of the call's layer. */
  settle?: (result: R) => void;
  /** What a call does while another is in flight. Defaults to `'parallel'`. */
  concurrency?: Concurrency;
  /** Abort in-flight calls when the owning component unmounts. Defaults to `false`. */
  abortOnUnmount?: boolean;
  scope?: ReactiveScope;
}

export interface DraftOptions {
  base?: DraftBaseMode;
  scope?: ReactiveScope;
}

interface Lifecycle {
  mount: () => void;
  unmount: () => void;
  subscribe: (listener: () => void) => () => void;
}

interface Emitter {
  emit: () => void;
  subscribe: (listener: () => void) => () => void;
}

function emitter(): Emitter {
  const listeners = new Set<() => void>();
  return {
    emit: (): void => {
      for (const listener of Array.from(listeners)) listener();
    },
    subscribe: (listener): (() => void) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
  };
}

export interface LayerController extends Lifecycle {
  active: () => boolean;
  update: <T>(signal: WritableSignal<T>, updater: (prev: T) => T) => void;
  settle: (serverUpdate?: () => void) => void;
  revert: () => void;
}

export function layerController(getScope: () => ReactiveScope, pkg: string): LayerController {
  const { emit, subscribe } = emitter();
  let layer: OptimisticLayer | undefined;
  let unmounted = false;
  const active = (): boolean => layer !== undefined && layer.active;
  const revert = (): void => {
    const open = layer;
    layer = undefined;
    if (open?.active) {
      open.revert();
      emit();
    }
  };
  return {
    active,
    subscribe,
    update(signal, updater): void {
      if (unmounted) throw new Error(`[${pkg}] useOptimisticLayer(): handle used after unmount`);
      const wasActive = active();
      const open = wasActive ? layer! : createOptimisticLayer(getScope());
      try {
        open.update(signal, updater);
      } catch (err) {
        if (!wasActive) open.revert();
        throw err;
      }
      layer = open;
      if (!wasActive) emit();
    },
    settle(serverUpdate): void {
      const open = layer;
      layer = undefined;
      if (open?.active) {
        try {
          open.settle(serverUpdate);
        } finally {
          emit();
        }
      } else if (serverUpdate !== undefined) {
        // No layer to replace, but the authoritative write must still land.
        batch(serverUpdate, getScope());
      }
    },
    revert,
    mount(): void {
      unmounted = false;
    },
    unmount(): void {
      unmounted = true;
      revert();
    },
  };
}

export interface ActionState {
  readonly pending: boolean;
  readonly pendingCount: number;
  readonly error: unknown;
}

export interface ActionController<A extends unknown[], R> extends Lifecycle {
  state: () => ActionState;
  run: (...args: A) => void;
  runAsync: (...args: A) => Promise<R>;
  abort: () => void;
  reset: () => void;
  /** Replaces the function and options used by calls that start from now on. */
  configure: (
    fn: (tx: OptimisticTx, ...args: A) => Promise<R> | R,
    options: OptimisticActionOptions<R> | undefined,
  ) => void;
}

const IDLE: ActionState = /* @__PURE__ */ Object.freeze({
  pending: false,
  pendingCount: 0,
  error: undefined,
});

export function actionController<A extends unknown[], R>(
  getScope: () => ReactiveScope,
  initialFn: (tx: OptimisticTx, ...args: A) => Promise<R> | R,
  initialOptions: OptimisticActionOptions<R> | undefined,
): ActionController<A, R> {
  let fn = initialFn;
  let options = initialOptions;
  const { emit, subscribe } = emitter();
  const inFlight = new Set<AbortController>();
  let active: Promise<R> | undefined;
  let current: ActionState = IDLE;
  let mounted = true;
  const publish = (error: unknown): void => {
    const pendingCount = inFlight.size;
    const pending = pendingCount > 0;
    if (current.pendingCount === pendingCount && Object.is(current.error, error)) return;
    current = pending || error !== undefined ? { pending, pendingCount, error } : IDLE;
    if (mounted) emit();
  };
  const abortAll = (): void => {
    for (const controller of Array.from(inFlight)) controller.abort();
  };
  const runAsync = (...args: A): Promise<R> => {
    const mode = options?.concurrency ?? 'parallel';
    if (mode === 'drop' && active !== undefined) return active;
    if (mode === 'latest') abortAll();
    const scope = getScope();
    if (scope.disposed) return runOptimistic(scope, () => undefined as unknown as R);
    const call = fn;
    const settle = options?.settle;
    const controller = new AbortController();
    let done = false;
    let userReverted = false;
    // Disposing the scope aborts the call; the root is released as soon as the call finishes.
    const release = createRoot((dispose) => {
      onCleanup(() => {
        if (!done) controller.abort();
      });
      return dispose;
    }, scope);
    const finish = (failure: unknown, failed: boolean): void => {
      done = true;
      inFlight.delete(controller);
      if (inFlight.size === 0) active = undefined;
      release();
      publish(failed && !controller.signal.aborted && !userReverted ? failure : current.error);
    };
    inFlight.add(controller);
    const result = runOptimistic(
      scope,
      (tx) =>
        call(
          Object.create(tx, {
            revert: {
              value(): void {
                userReverted = true;
                tx.revert();
              },
            },
          }) as OptimisticTx,
          ...args,
        ),
      { signal: controller.signal, settle },
    );
    active = result;
    publish(undefined);
    result.then(
      () => finish(undefined, false),
      (err: unknown) => finish(err, true),
    );
    return result;
  };
  return {
    state: () => current,
    subscribe,
    runAsync,
    run(...args): void {
      if (options?.concurrency === 'drop' && inFlight.size > 0) return;
      runAsync(...args).catch(() => {
        // Reported through `error`.
      });
    },
    abort: abortAll,
    reset(): void {
      publish(undefined);
    },
    configure(nextFn, nextOptions): void {
      fn = nextFn;
      options = nextOptions;
    },
    mount(): void {
      mounted = true;
    },
    unmount(): void {
      mounted = false;
      if (options?.abortOnUnmount) abortAll();
    },
  };
}

export interface DraftController extends Lifecycle {
  open: () => boolean;
  version: () => number;
  get: <T>(signal: ReadableSignal<T>) => T;
  set: <T>(signal: WritableSignal<T>, next: T | ((prev: T) => T)) => void;
  run: <R>(fn: () => R) => R;
  commit: (options?: DraftCommitOptions) => void;
  discard: () => void;
}

export function draftController(
  getScope: () => ReactiveScope,
  base: DraftBaseMode | undefined,
  pkg: string,
): DraftController {
  const { emit, subscribe } = emitter();
  let draft: Draft | undefined;
  let unmounted = false;
  let version = 0;
  const open = (): boolean => draft !== undefined && !draft.closed;
  const changed = (): void => {
    version++;
    emit();
  };
  const ensure = (): Draft => {
    if (unmounted) throw new Error(`[${pkg}] useDraft(): handle used after unmount`);
    return open() ? draft! : (draft = createDraft(getScope(), { base }));
  };
  const discard = (): void => {
    const current = draft;
    draft = undefined;
    if (current !== undefined && !current.closed) {
      current.discard();
      changed();
    }
  };
  return {
    open,
    version: () => version,
    subscribe,
    get: (signal) => (open() ? draft!.get(signal) : signal.get()),
    set(signal, next): void {
      const wasOpen = open();
      const target = ensure();
      try {
        target.set(signal, next);
      } catch (err) {
        if (!wasOpen) {
          draft = undefined;
          if (!target.closed) target.discard();
        }
        throw err;
      }
      changed();
    },
    run<R>(fn: () => R): R {
      try {
        return ensure().run(fn);
      } finally {
        changed();
      }
    },
    commit(options): void {
      if (!open()) return;
      try {
        draft!.commit(options);
      } finally {
        if (draft?.closed) draft = undefined;
        changed();
      }
    },
    discard,
    mount(): void {
      unmounted = false;
    },
    unmount(): void {
      unmounted = true;
      discard();
    },
  };
}
