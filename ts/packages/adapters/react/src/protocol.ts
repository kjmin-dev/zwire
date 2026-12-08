'use client';

import {
  Fragment,
  createElement,
  useEffect,
  useInsertionEffect,
  useMemo,
  useRef,
  useState,
  type ReactElement,
  type ReactNode,
} from 'react';
import type { ReactiveScope } from '@zwire/core';
import {
  createSyncBridge,
  hydrate,
  type HydratedState,
  type SyncAdapter,
  type SyncBridgeHandle,
  type SyncBridgeOptions,
} from '@zwire/core/protocol';
import { useScope, type HookOptions } from './index.ts';

export type SyncBridgeAdapterInput = SyncAdapter | (() => SyncAdapter) | undefined;

export interface UseSyncBridgeOptions extends Omit<SyncBridgeOptions, 'scope'> {
  scope?: ReactiveScope;
  /** When `false`, the bridge stays detached until enabled. Defaults to `true`. */
  enabled?: boolean;
}

export interface SyncBridgeControl {
  readonly pendingCount: number;
  deleteKey(key: string): void;
  flush(): void;
}

export interface HydrationBoundaryProps {
  state: HydratedState | undefined;
  children?: ReactNode;
}

const APPLIED = /* @__PURE__ */ new WeakMap<ReactiveScope, WeakSet<HydratedState>>();

/** Applies `state` to `scope` unless that exact object was applied to it before. */
function hydrateOnce(scope: ReactiveScope, state: HydratedState | undefined): void {
  if (state === undefined) return;
  let seen = APPLIED.get(scope);
  if (seen === undefined) APPLIED.set(scope, (seen = new WeakSet()));
  if (seen.has(state)) return;
  seen.add(state);
  hydrate(scope, state);
}

/**
 * Hydrates the active scope from a dehydrated snapshot. The state present on the first render is
 * applied during that render, before descendants read, so the first client render matches the
 * server HTML. A different `state` object passed later is applied after commit.
 */
export function useHydrate(state: HydratedState | undefined, options?: HookOptions): void {
  const provided = useScope();
  const scope = options?.scope ?? provided;
  const [hydratedScope, setHydratedScope] = useState<ReactiveScope>(() => {
    hydrateOnce(scope, state);
    return scope;
  });
  if (hydratedScope !== scope) {
    hydrateOnce(scope, state);
    setHydratedScope(scope);
  }
  useEffect(() => {
    hydrateOnce(scope, state);
  }, [scope, state]);
}

/** Hydrates the scope provided by the enclosing `ScopeProvider` before rendering its children. */
export function HydrationBoundary(props: HydrationBoundaryProps): ReactElement {
  useHydrate(props.state);
  return createElement(Fragment, null, props.children);
}

/**
 * Attaches a lifecycle-bound `SyncBridge` to the active scope while this component is mounted
 * and `enabled` is not `false`. Pass a factory `() => SyncAdapter` to create a fresh adapter on
 * every mount (including React StrictMode's simulated remount).
 */
export function useSyncBridge(
  adapter: SyncBridgeAdapterInput,
  options?: UseSyncBridgeOptions,
): SyncBridgeControl {
  const provided = useScope();
  const scope = options?.scope ?? provided;
  const enabled = options?.enabled ?? true;
  const activeRef = useRef<SyncBridgeHandle | undefined>(undefined);
  const optsRef = useRef(options);
  useInsertionEffect(() => {
    optsRef.current = options;
  });

  useEffect(() => {
    if (!enabled || adapter === undefined) return undefined;
    const resolved = typeof adapter === 'function' ? adapter() : adapter;
    const opts = optsRef.current;
    const bridge = createSyncBridge(scope, resolved, {
      atoms: opts?.atoms,
      historySize: opts?.historySize,
      fieldDeltas: opts?.fieldDeltas,
      filter: opts?.filter ? (k) => optsRef.current?.filter?.(k) ?? true : undefined,
      createTxId: opts?.createTxId ? () => optsRef.current!.createTxId!() : undefined,
      onDelete: opts?.onDelete ? (k) => optsRef.current?.onDelete?.(k) : undefined,
      onPushError: opts?.onPushError ? (e, p) => optsRef.current?.onPushError?.(e, p) : undefined,
    });
    activeRef.current = bridge;
    return () => {
      activeRef.current = undefined;
      bridge.dispose();
    };
  }, [scope, adapter, enabled]);

  return useMemo<SyncBridgeControl>(
    () => ({
      get pendingCount(): number {
        return activeRef.current?.pendingCount ?? 0;
      },
      deleteKey(key: string): void {
        activeRef.current?.deleteKey(key);
      },
      flush(): void {
        activeRef.current?.flush();
      },
    }),
    [],
  );
}
