import { onDestroy } from 'svelte';
import { createSubscriber } from 'svelte/reactivity';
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

const PKG = '@zwire/svelte';

/** A component-held optimistic layer; read `active` inside markup, `$derived` or `$effect`. */
export interface OptimisticLayerHandle {
  readonly active: boolean;
  update: <T>(signal: WritableSignal<T>, updater: (prev: T) => T) => void;
  settle: (serverUpdate?: () => void) => void;
  revert: () => void;
}

/** An async optimistic mutation; `pending` and `error` are reactive getters. */
export interface OptimisticAction<A extends unknown[], R> {
  readonly pending: boolean;
  readonly pendingCount: number;
  readonly error: unknown;
  run: (...args: A) => void;
  runAsync: (...args: A) => Promise<R>;
  abort: () => void;
  reset: () => void;
}

/** A component-held STM draft. `open` and `get` are reactive. */
export interface DraftHandle {
  readonly open: boolean;
  get: <T>(signal: ReadableSignal<T>) => T;
  set: <T>(signal: WritableSignal<T>, next: T | ((prev: T) => T)) => void;
  run: <R>(fn: () => R) => R;
  commit: (options?: DraftCommitOptions) => void;
  discard: () => void;
}

/** Registers the calling effect so it re-runs whenever the controller reports a change. */
function tracker(subscribe: (listener: () => void) => () => void): () => void {
  return createSubscriber((update) => subscribe(update));
}

function fieldTracker(
  subscribe: (listener: () => void) => () => void,
  read: () => unknown,
): () => void {
  return createSubscriber((update) => {
    let prev = read();
    return subscribe(() => {
      const next = read();
      if (!Object.is(prev, next)) {
        prev = next;
        update();
      }
    });
  });
}

function onComponentDestroy(fn: () => void, name: string): void {
  try {
    onDestroy(fn);
  } catch {
    throw new Error(`[${PKG}] ${name}() must be called during component initialization`);
  }
}

/**
 * Holds one optimistic layer for this component. The first `update` opens it, `settle` or
 * `revert` closes it, and destroying the component reverts a layer that is still open.
 */
export function useOptimisticLayer(options?: HookOptions): OptimisticLayerHandle {
  const scope = options?.scope ?? useScope();
  const ctl = layerController(() => scope, PKG);
  const track = tracker(ctl.subscribe);
  onComponentDestroy(ctl.unmount, 'useOptimisticLayer');
  return {
    get active(): boolean {
      track();
      return ctl.active();
    },
    update: ctl.update,
    settle: ctl.settle,
    revert: ctl.revert,
  };
}

/**
 * Runs `fn` as an optimistic mutation: one layer per call, reverted when the call fails or is
 * aborted and settled atomically with `options.settle(result)` when it succeeds. Calls keep
 * running after the component is destroyed unless `abortOnUnmount` is set.
 */
export function useOptimisticAction<A extends unknown[], R>(
  fn: (tx: OptimisticTx, ...args: A) => Promise<R> | R,
  options?: OptimisticActionOptions<R>,
): OptimisticAction<A, R> {
  const scope = options?.scope ?? useScope();
  const ctl = actionController<A, R>(() => scope, fn, options);
  const trackPending = fieldTracker(ctl.subscribe, () => ctl.state().pending);
  const trackCount = fieldTracker(ctl.subscribe, () => ctl.state().pendingCount);
  const trackError = fieldTracker(ctl.subscribe, () => ctl.state().error);
  onComponentDestroy(ctl.unmount, 'useOptimisticAction');
  return {
    get pending(): boolean {
      trackPending();
      return ctl.state().pending;
    },
    get pendingCount(): number {
      trackCount();
      return ctl.state().pendingCount;
    },
    get error(): unknown {
      trackError();
      return ctl.state().error;
    },
    run: ctl.run,
    runAsync: ctl.runAsync,
    abort: ctl.abort,
    reset: ctl.reset,
  };
}

/**
 * Holds one STM draft for this component. `set` and `run` open it, `commit` or `discard` close
 * it, and destroying the component discards a draft that is still open.
 */
export function useDraft(options?: DraftOptions): DraftHandle {
  const scope = options?.scope ?? useScope();
  const ctl = draftController(() => scope, options?.base, PKG);
  const track = tracker(ctl.subscribe);
  onComponentDestroy(ctl.unmount, 'useDraft');
  return {
    get open(): boolean {
      track();
      return ctl.open();
    },
    get<T>(signal: ReadableSignal<T>): T {
      track();
      return ctl.get(signal);
    },
    set: ctl.set,
    run: ctl.run,
    commit: ctl.commit,
    discard: ctl.discard,
  };
}
