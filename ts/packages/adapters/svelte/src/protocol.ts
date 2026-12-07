import { onDestroy } from 'svelte';
import type { ReactiveScope } from '@zwire/core';
import {
  createSyncBridge,
  hydrate,
  type HydratedState,
  type SyncAdapter,
  type SyncBridgeHandle,
  type SyncBridgeOptions,
} from '@zwire/core/protocol';
import { useScope, type HookOptions, type MaybeGetter } from './index.ts';

export type SyncBridgeAdapterInput = MaybeGetter<SyncAdapter | undefined>;

export interface UseSyncBridgeOptions extends Omit<SyncBridgeOptions, 'scope'> {
  scope?: ReactiveScope;
  /** When `false`, the bridge stays detached. Defaults to `true`. */
  enabled?: MaybeGetter<boolean>;
}

export interface SyncBridgeControl {
  readonly pendingCount: number;
  deleteKey(key: string): void;
  flush(): void;
}

const APPLIED = /* @__PURE__ */ new WeakMap<ReactiveScope, WeakSet<HydratedState>>();

/**
 * Hydrates the active scope from a dehydrated snapshot, synchronously and before descendants
 * read. The same snapshot object is applied to a scope at most once. In the component that also
 * provides the scope, pass it explicitly: `useHydrate(state, { scope: provideScope() })`.
 */
export function useHydrate(
  state: MaybeGetter<HydratedState | undefined>,
  options?: HookOptions,
): void {
  const resolved = typeof state === 'function' ? state() : state;
  if (resolved === undefined) return;
  const scope = options?.scope ?? useScope();
  let seen = APPLIED.get(scope);
  if (seen === undefined) APPLIED.set(scope, (seen = new WeakSet()));
  if (seen.has(resolved)) return;
  seen.add(resolved);
  hydrate(scope, resolved);
}

/**
 * Attaches a lifecycle-bound `SyncBridge` to the active scope during component initialization
 * and disposes it automatically when the component is destroyed.
 */
export function useSyncBridge(
  adapter: SyncBridgeAdapterInput,
  options?: UseSyncBridgeOptions,
): SyncBridgeControl {
  const scope = options?.scope ?? useScope();
  let active: SyncBridgeHandle | undefined;
  try {
    onDestroy(() => {
      active?.dispose();
      active = undefined;
    });
  } catch {
    throw new Error(
      '[@zwire/svelte] useSyncBridge() must be called during component initialization',
    );
  }
  const enabled =
    options?.enabled === undefined
      ? true
      : typeof options.enabled === 'function'
        ? options.enabled()
        : options.enabled;
  const resolved = typeof adapter === 'function' ? adapter() : adapter;
  if (enabled && resolved !== undefined) {
    active = createSyncBridge(scope, resolved, options);
  }
  return {
    get pendingCount(): number {
      return active?.pendingCount ?? 0;
    },
    deleteKey(key: string): void {
      active?.deleteKey(key);
    },
    flush(): void {
      active?.flush();
    },
  };
}
