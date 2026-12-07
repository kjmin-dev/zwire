import { createSignal, getOwner, onCleanup, type Accessor } from 'solid-js';
import type { ReadableSignal, WritableSignal } from '@zwire/core';
import type { DraftCommitOptions, OptimisticTx } from '@zwire/core/tx';
import { useScope, type HookOptions } from './index.ts';
import {
  actionController,
  draftController,
  layerController,
  type DraftOptions,
  type OptimisticActionOptions,
} from './tx-controller.ts';

export type { Concurrency, DraftOptions, OptimisticActionOptions } from './tx-controller.ts';

const PKG = '@zwire/solid';

/** A component-held optimistic layer. */
export interface OptimisticLayerHandle {
  readonly active: Accessor<boolean>;
  update: <T>(signal: WritableSignal<T>, updater: (prev: T) => T) => void;
  settle: (serverUpdate?: () => void) => void;
  revert: () => void;
}

/** An async optimistic mutation. */
export interface OptimisticAction<A extends unknown[], R> {
  readonly pending: Accessor<boolean>;
  readonly pendingCount: Accessor<number>;
  readonly error: Accessor<unknown>;
  run: (...args: A) => void;
  runAsync: (...args: A) => Promise<R>;
  abort: () => void;
  reset: () => void;
}

/** A component-held STM draft. `get` is reactive: it re-reads after every draft change. */
export interface DraftHandle {
  readonly open: Accessor<boolean>;
  get: <T>(signal: ReadableSignal<T>) => T;
  set: <T>(signal: WritableSignal<T>, next: T | ((prev: T) => T)) => void;
  run: <R>(fn: () => R) => R;
  commit: (options?: DraftCommitOptions) => void;
  discard: () => void;
}

/**
 * Holds one optimistic layer for this component. The first `update` opens it, `settle` or
 * `revert` closes it, and disposing the owner reverts a layer that is still open.
 */
function assertOwner(name: string): void {
  if (!getOwner()) {
    throw new Error(`[${PKG}] ${name}() must be called inside a reactive owner`);
  }
}

export function useOptimisticLayer(options?: HookOptions): OptimisticLayerHandle {
  assertOwner('useOptimisticLayer');
  const scope = options?.scope ?? useScope();
  const ctl = layerController(() => scope, PKG);
  // Notifications may arrive from zwire's flush, inside a Solid-owned scope.
  const [active, setActive] = createSignal(false, { ownedWrite: true });
  ctl.subscribe(() => {
    setActive(ctl.active());
  });
  onCleanup(ctl.unmount);
  return { active, update: ctl.update, settle: ctl.settle, revert: ctl.revert };
}

/**
 * Runs `fn` as an optimistic mutation: one layer per call, reverted when the call fails or is
 * aborted and settled atomically with `options.settle(result)` when it succeeds. Calls keep
 * running after the owner is disposed unless `abortOnUnmount` is set.
 */
export function useOptimisticAction<A extends unknown[], R>(
  fn: (tx: OptimisticTx, ...args: A) => Promise<R> | R,
  options?: OptimisticActionOptions<R>,
): OptimisticAction<A, R> {
  assertOwner('useOptimisticAction');
  const scope = options?.scope ?? useScope();
  const ctl = actionController<A, R>(() => scope, fn, options);
  const [pending, setPending] = createSignal(false, { ownedWrite: true });
  const [pendingCount, setPendingCount] = createSignal(0, { ownedWrite: true });
  const [error, setError] = createSignal<unknown>(undefined, { ownedWrite: true });
  ctl.subscribe(() => {
    const s = ctl.state();
    setPending(s.pending);
    setPendingCount(s.pendingCount);
    setError(s.error);
  });
  onCleanup(ctl.unmount);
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
 * it, and disposing the owner discards a draft that is still open.
 */
export function useDraft(options?: DraftOptions): DraftHandle {
  assertOwner('useDraft');
  const scope = options?.scope ?? useScope();
  const ctl = draftController(() => scope, options?.base, PKG);
  const [version, setVersion] = createSignal(0, { ownedWrite: true });
  ctl.subscribe(() => {
    setVersion(ctl.version());
  });
  onCleanup(ctl.unmount);
  return {
    open: () => version() >= 0 && ctl.open(),
    get<T>(signal: ReadableSignal<T>): T {
      version();
      return ctl.get(signal);
    },
    set: ctl.set,
    run: ctl.run,
    commit: ctl.commit,
    discard: ctl.discard,
  };
}
