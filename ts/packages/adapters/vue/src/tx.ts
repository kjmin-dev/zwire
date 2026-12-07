import { onScopeDispose, shallowRef, toValue, watch, type Ref } from 'vue';
import type { ReactiveScope, ReadableSignal, WritableSignal } from '@zwire/core';
import type { DraftCommitOptions, OptimisticTx } from '@zwire/core/tx';
import { assertEffectScope, scopeSource, type HookOptions } from './context.ts';
import {
  actionController,
  draftController,
  layerController,
  type DraftOptions,
  type OptimisticActionOptions,
} from './tx-controller.ts';

export type { Concurrency, DraftOptions, OptimisticActionOptions } from './tx-controller.ts';

const PKG = '@zwire/vue';

/** A component-held optimistic layer. */
export interface OptimisticLayerHandle {
  readonly active: Readonly<Ref<boolean>>;
  update: <T>(signal: WritableSignal<T>, updater: (prev: T) => T) => void;
  settle: (serverUpdate?: () => void) => void;
  revert: () => void;
}

/** An async optimistic mutation. */
export interface OptimisticAction<A extends unknown[], R> {
  readonly pending: Readonly<Ref<boolean>>;
  readonly pendingCount: Readonly<Ref<number>>;
  readonly error: Readonly<Ref<unknown>>;
  run: (...args: A) => void;
  runAsync: (...args: A) => Promise<R>;
  abort: () => void;
  reset: () => void;
}

/** A component-held STM draft. `get` is reactive: it re-reads after every draft change. */
export interface DraftHandle {
  readonly open: Readonly<Ref<boolean>>;
  get: <T>(signal: ReadableSignal<T>) => T;
  set: <T>(signal: WritableSignal<T>, next: T | ((prev: T) => T)) => void;
  run: <R>(fn: () => R) => R;
  commit: (options?: DraftCommitOptions) => void;
  discard: () => void;
}

function scopeGetter(name: string, override: ReactiveScope | undefined, reset: () => void) {
  assertEffectScope(name);
  const source = scopeSource(override);
  // A provider that swaps its scope closes whatever was opened against the previous one.
  if (typeof source === 'function') watch(source, reset, { flush: 'sync' });
  return (): ReactiveScope => toValue(source);
}

/**
 * Holds one optimistic layer for this component. The first `update` opens it, `settle` or
 * `revert` closes it, and unmounting reverts a layer that is still open.
 */
export function useOptimisticLayer(options?: HookOptions): OptimisticLayerHandle {
  const ctl = layerController(
    scopeGetter('useOptimisticLayer', options?.scope, () => ctl.revert()),
    PKG,
  );
  const active = shallowRef(false);
  ctl.subscribe(() => {
    active.value = ctl.active();
  });
  onScopeDispose(ctl.unmount);
  return { active, update: ctl.update, settle: ctl.settle, revert: ctl.revert };
}

/**
 * Runs `fn` as an optimistic mutation: one layer per call, reverted when the call fails or is
 * aborted and settled atomically with `options.settle(result)` when it succeeds. Calls keep
 * running after unmount unless `abortOnUnmount` is set.
 */
export function useOptimisticAction<A extends unknown[], R>(
  fn: (tx: OptimisticTx, ...args: A) => Promise<R> | R,
  options?: OptimisticActionOptions<R>,
): OptimisticAction<A, R> {
  const ctl = actionController<A, R>(
    scopeGetter('useOptimisticAction', options?.scope, () => {}),
    fn,
    options,
  );
  const pending = shallowRef(false);
  const pendingCount = shallowRef(0);
  const error = shallowRef<unknown>(undefined);
  ctl.subscribe(() => {
    const state = ctl.state();
    pending.value = state.pending;
    pendingCount.value = state.pendingCount;
    error.value = state.error;
  });
  onScopeDispose(ctl.unmount);
  return {
    pending,
    pendingCount,
    error,
    run: ctl.run,
    runAsync: ctl.runAsync,
    abort: ctl.abort,
    reset: ctl.reset,
  };
}

/**
 * Holds one STM draft for this component. `set` and `run` open it, `commit` or `discard` close
 * it, and unmounting discards a draft that is still open.
 */
export function useDraft(options?: DraftOptions): DraftHandle {
  const ctl = draftController(
    scopeGetter('useDraft', options?.scope, () => ctl.discard()),
    options?.base,
    PKG,
  );
  const open = shallowRef(false);
  const version = shallowRef(0);
  ctl.subscribe(() => {
    open.value = ctl.open();
    version.value = ctl.version();
  });
  onScopeDispose(ctl.unmount);
  return {
    open,
    get<T>(signal: ReadableSignal<T>): T {
      // Reading the version makes the calling effect depend on draft changes.
      if (version.value < 0) return ctl.get(signal);
      return ctl.get(signal);
    },
    set: ctl.set,
    run: ctl.run,
    commit: ctl.commit,
    discard: ctl.discard,
  };
}
