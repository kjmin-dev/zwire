import {
  createComponent,
  createEffect,
  getOwner,
  untrack,
  type Accessor,
  type Element as SolidElement,
} from 'solid-js';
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

export type SyncBridgeAdapterInput = SyncAdapter | undefined | Accessor<SyncAdapter | undefined>;

export interface UseSyncBridgeOptions extends Omit<SyncBridgeOptions, 'scope'> {
  scope?: ReactiveScope;
  /** When `false`, the bridge stays detached until enabled. Defaults to `true`. */
  enabled?: boolean | Accessor<boolean>;
}

export interface SyncBridgeControl {
  readonly pendingCount: number;
  deleteKey(key: string): void;
  flush(): void;
}

export interface HydrationBoundaryProps {
  state: HydratedState | undefined;
  children?: SolidElement;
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
 * Hydrates the active scope from a dehydrated snapshot, synchronously and before descendants
 * read. Pass an accessor to apply later snapshots as they arrive.
 */
export function useHydrate(
  state: HydratedState | undefined | Accessor<HydratedState | undefined>,
  options?: HookOptions,
): void {
  const scope = options?.scope ?? useScope();
  if (typeof state !== 'function') {
    hydrateOnce(scope, state);
    return;
  }
  hydrateOnce(scope, untrack(state));
  createEffect(state, (next) => {
    hydrateOnce(scope, next);
  });
}

function Children(props: { children?: SolidElement }): SolidElement {
  return props.children;
}

/** Hydrates the scope provided by the enclosing `ScopeProvider` before rendering its children. */
export function HydrationBoundary(props: HydrationBoundaryProps): SolidElement {
  useHydrate(() => props.state);
  return createComponent(Children, {
    get children(): SolidElement {
      return props.children;
    },
  });
}

/**
 * Attaches a lifecycle-bound `SyncBridge` to the active scope inside a Solid reactive owner,
 * disposing it automatically when the owner cleans up or inputs change.
 */
export function useSyncBridge(
  adapter: SyncBridgeAdapterInput,
  options?: UseSyncBridgeOptions,
): SyncBridgeControl {
  if (!getOwner()) {
    throw new Error('[@zwire/solid] useSyncBridge() must be called inside a reactive owner');
  }
  const scope = options?.scope ?? useScope();
  let active: SyncBridgeHandle | undefined;
  createEffect(
    () => {
      const enabled =
        options?.enabled === undefined
          ? true
          : typeof options.enabled === 'function'
            ? options.enabled()
            : options.enabled;
      const resolved = typeof adapter === 'function' ? adapter() : adapter;
      return enabled ? resolved : undefined;
    },
    (resolved) => {
      if (resolved === undefined) return undefined;
      const bridge = createSyncBridge(scope, resolved, options);
      active = bridge;
      return () => {
        active = undefined;
        bridge.dispose();
      };
    },
  );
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
