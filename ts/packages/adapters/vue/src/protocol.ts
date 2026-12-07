import {
  defineComponent,
  toRaw,
  toValue,
  watch,
  watchEffect,
  type DefineSetupFnComponent,
  type MaybeRefOrGetter,
} from 'vue';
import type { ReactiveScope } from '@zwire/core';
import {
  createSyncBridge,
  hydrate,
  type HydratedState,
  type SyncAdapter,
  type SyncBridgeHandle,
  type SyncBridgeOptions,
} from '@zwire/core/protocol';
import { assertEffectScope, scopeSource, type HookOptions } from './context.ts';

export type SyncBridgeAdapterInput = MaybeRefOrGetter<SyncAdapter | undefined>;

export interface UseSyncBridgeOptions extends Omit<SyncBridgeOptions, 'scope'> {
  scope?: ReactiveScope;
  /** When `false`, the bridge stays detached until enabled. Defaults to `true`. */
  enabled?: MaybeRefOrGetter<boolean>;
}

export interface SyncBridgeControl {
  readonly pendingCount: number;
  deleteKey(key: string): void;
  flush(): void;
}

export interface HydrationBoundaryProps {
  state: HydratedState | undefined;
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
 * read. Pass a ref or getter to apply later snapshots as they arrive.
 */
export function useHydrate(
  state: MaybeRefOrGetter<HydratedState | undefined>,
  options?: HookOptions,
): void {
  assertEffectScope('useHydrate');
  const source = scopeSource(options?.scope);
  const apply = (): void => {
    const rawState = toValue(state);
    hydrateOnce(toRaw(toValue(source)), rawState !== undefined ? toRaw(rawState) : undefined);
  };
  apply();
  watch([() => toValue(source), () => toValue(state)], apply, { flush: 'sync' });
}

/** Hydrates the scope provided by the enclosing `ScopeProvider` before rendering its slot. */
export const HydrationBoundary: DefineSetupFnComponent<HydrationBoundaryProps> =
  /* @__PURE__ */ defineComponent(
    (props: HydrationBoundaryProps, { slots }) => {
      useHydrate(() => props.state);
      return () => slots.default?.();
    },
    { name: 'HydrationBoundary', props: ['state'] },
  );

/**
 * Attaches a lifecycle-bound `SyncBridge` to the active scope inside `setup()` or an effect
 * scope, disposing it automatically when the scope stops or inputs change.
 */
export function useSyncBridge(
  adapter: SyncBridgeAdapterInput,
  options?: UseSyncBridgeOptions,
): SyncBridgeControl {
  assertEffectScope('useSyncBridge');
  const source = scopeSource(options?.scope);
  let active: SyncBridgeHandle | undefined;
  watchEffect((onCleanup) => {
    const enabled = options?.enabled !== undefined ? toValue(options.enabled) : true;
    const rawAdapter = toValue(adapter);
    if (!enabled || rawAdapter === undefined) return;
    const bridge = createSyncBridge(toRaw(toValue(source)), toRaw(rawAdapter), options);
    active = bridge;
    onCleanup(() => {
      active = undefined;
      bridge.dispose();
    });
  });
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
