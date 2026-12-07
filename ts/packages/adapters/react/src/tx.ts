'use client';

import { useEffect, useInsertionEffect, useMemo, useState, useSyncExternalStore } from 'react';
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

const PKG = '@zwire/react';
const ACTION_MOUNTS = /* @__PURE__ */ new WeakMap<object, { live: number }>();

/** A component-held optimistic layer. A new object is returned whenever `active` changes. */
export interface OptimisticLayerHandle {
  readonly active: boolean;
  update: <T>(signal: WritableSignal<T>, updater: (prev: T) => T) => void;
  settle: (serverUpdate?: () => void) => void;
  revert: () => void;
}

/** An async optimistic mutation. A new object is returned whenever `pending` or `error` change. */
export interface OptimisticAction<A extends unknown[], R> {
  readonly pending: boolean;
  readonly pendingCount: number;
  readonly error: unknown;
  run: (...args: A) => void;
  runAsync: (...args: A) => Promise<R>;
  abort: () => void;
  reset: () => void;
}

/** A component-held STM draft. A new object is returned after every draft change. */
export interface DraftHandle {
  readonly open: boolean;
  get: <T>(signal: ReadableSignal<T>) => T;
  set: <T>(signal: WritableSignal<T>, next: T | ((prev: T) => T)) => void;
  run: <R>(fn: () => R) => R;
  commit: (options?: DraftCommitOptions) => void;
  discard: () => void;
}

/**
 * Holds one optimistic layer for this component. The first `update` opens it, `settle` or
 * `revert` closes it, and unmounting reverts a layer that is still open.
 */
export function useOptimisticLayer(options?: HookOptions): OptimisticLayerHandle {
  const provided = useScope();
  const scope = options?.scope ?? provided;
  const [held, setHeld] = useState(() => ({
    scope,
    ctl: layerController(() => scope, PKG),
  }));
  let bound = held;
  if (bound.scope !== scope) {
    bound = { scope, ctl: layerController(() => scope, PKG) };
    setHeld(bound);
  }
  const ctl = bound.ctl;
  useEffect(() => {
    ctl.mount();
    return ctl.unmount;
  }, [ctl]);
  const active = useSyncExternalStore(ctl.subscribe, ctl.active, ctl.active);
  return useMemo(
    () => ({ active, update: ctl.update, settle: ctl.settle, revert: ctl.revert }),
    [ctl, active],
  );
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
  const provided = useScope();
  const scope = options?.scope ?? provided;
  // Created with the arguments of the render that first sees a scope; later renders hand over
  // theirs after commit, so callers never need to memoize `fn` or `options`.
  const [held, setHeld] = useState(() => ({
    scope,
    ctl: actionController<A, R>(() => scope, fn, options),
  }));
  let bound = held;
  if (bound.scope !== scope) {
    bound = { scope, ctl: actionController<A, R>(() => scope, fn, options) };
    setHeld(bound);
  }
  const ctl = bound.ctl;
  useInsertionEffect(() => {
    ctl.configure(fn, options);
  });
  useEffect(() => {
    let slot = ACTION_MOUNTS.get(ctl);
    if (slot === undefined) ACTION_MOUNTS.set(ctl, (slot = { live: 0 }));
    const active = slot;
    active.live++;
    ctl.mount();
    return () => {
      active.live--;
      queueMicrotask(() => {
        if (active.live === 0) ctl.unmount();
      });
    };
  }, [ctl]);
  const state = useSyncExternalStore(ctl.subscribe, ctl.state, ctl.state);
  return useMemo(
    () => ({
      pending: state.pending,
      pendingCount: state.pendingCount,
      error: state.error,
      run: ctl.run,
      runAsync: ctl.runAsync,
      abort: ctl.abort,
      reset: ctl.reset,
    }),
    [ctl, state],
  );
}

/**
 * Holds one STM draft for this component. `set` and `run` open it, `commit` or `discard` close
 * it, and unmounting discards a draft that is still open.
 */
export function useDraft(options?: DraftOptions): DraftHandle {
  const provided = useScope();
  const scope = options?.scope ?? provided;
  const base = options?.base;
  const [held, setHeld] = useState(() => ({
    scope,
    base,
    ctl: draftController(() => scope, base, PKG),
  }));
  let bound = held;
  if (bound.scope !== scope || bound.base !== base) {
    bound = { scope, base, ctl: draftController(() => scope, base, PKG) };
    setHeld(bound);
  }
  const ctl = bound.ctl;
  useEffect(() => {
    ctl.mount();
    return ctl.unmount;
  }, [ctl]);
  const version = useSyncExternalStore(ctl.subscribe, ctl.version, ctl.version);
  return useMemo(
    () => ({
      open: version >= 0 && ctl.open(),
      get: ctl.get,
      set: ctl.set,
      run: ctl.run,
      commit: ctl.commit,
      discard: ctl.discard,
    }),
    [ctl, version],
  );
}
