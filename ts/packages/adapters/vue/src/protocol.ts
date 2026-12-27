import {
  defineComponent,
  ref,
  toRaw,
  toValue,
  watch,
  watchEffect,
  type DefineSetupFnComponent,
  type MaybeRefOrGetter,
  type Ref,
} from 'vue';
import type { ReactiveScope } from '@zwire/core';
import {
  createCollectionSyncBridge,
  createSyncBridge,
  createWireSession,
  hydrate,
  type AckFrame,
  type AckOptions,
  type BindOptimisticOptions,
  type CollectionSyncAdapter,
  type CollectionSyncBridgeHandle,
  type CollectionSyncBridgeOptions,
  type HydratedState,
  type NackOptions,
  type OptimisticLayerLike,
  type SendErrorOptions,
  type SendOptimisticOptions,
  type SendOptimisticResult,
  type StatePatch,
  type SyncAdapter,
  type SyncBridgeHandle,
  type SyncBridgeOptions,
  type WireCapability,
  type WireErrorCode,
  type WireFrameAdapter,
  type WireSeq,
  type WireSessionHandle,
  type WireSessionOptions,
  type WireSessionState,
} from '@zwire/core/protocol';
import { assertEffectScope, scopeSource, type HookOptions } from './context.ts';

export type SyncBridgeAdapterInput = MaybeRefOrGetter<SyncAdapter | undefined>;
export type CollectionSyncAdapterInput = MaybeRefOrGetter<CollectionSyncAdapter | undefined>;
export type WireFrameAdapterInput = MaybeRefOrGetter<WireFrameAdapter | undefined>;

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

export interface UseCollectionSyncBridgeOptions extends Omit<CollectionSyncBridgeOptions, 'scope'> {
  scope?: ReactiveScope;
  /** When `false`, the bridge stays detached until enabled. Defaults to `true`. */
  enabled?: MaybeRefOrGetter<boolean>;
}

export interface CollectionSyncBridgeControl {
  readonly pendingCount: number;
  flush(): void;
}

export interface UseWireSessionOptions extends Omit<WireSessionOptions, 'scope'> {
  scope?: ReactiveScope;
  /** When `false`, the session stays detached until enabled. Defaults to `true`. */
  enabled?: MaybeRefOrGetter<boolean>;
}

export interface WireSessionControl {
  readonly state: Readonly<Ref<WireSessionState>>;
  readonly peerId: string | undefined;
  readonly negotiatedCapabilities: Readonly<Ref<readonly WireCapability[]>>;
  readonly lastAppliedSeq: Readonly<Ref<WireSeq>>;
  readonly lastRttMs: number | undefined;
  readonly pendingCount: number;
  /** Sent transactions without an answer yet. Not reactive on its own. */
  readonly unansweredCount: number;
  /** Sends all of them again. After a reconnect this happens by itself. */
  resend(): void;
  handshake(afterSeq?: WireSeq): void;
  resume(afterSeq?: WireSeq): void;
  ping(): void;
  sendSnapshot(): void;
  deleteKey(key: string): void;
  bindOptimistic(
    txId: string,
    layer: OptimisticLayerLike,
    options?: BindOptimisticOptions,
  ): Promise<AckFrame>;
  sendOptimistic(
    layer: OptimisticLayerLike,
    patches: readonly Omit<StatePatch, 'txId' | 'origin'>[],
    options?: SendOptimisticOptions,
  ): SendOptimisticResult | undefined;
  ack(txId: string, options?: AckOptions): void;
  nack(txId: string, code: WireErrorCode, options?: NackOptions): void;
  sendError(code: WireErrorCode, message: string, options?: SendErrorOptions): void;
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

/** Attaches a lifecycle-bound `CollectionSyncBridge` inside `setup()` or an effect scope. */
export function useCollectionSyncBridge(
  adapter: CollectionSyncAdapterInput,
  options: UseCollectionSyncBridgeOptions,
): CollectionSyncBridgeControl {
  assertEffectScope('useCollectionSyncBridge');
  const source = scopeSource(options.scope);
  let active: CollectionSyncBridgeHandle | undefined;
  watchEffect((onCleanup) => {
    const enabled = options.enabled !== undefined ? toValue(options.enabled) : true;
    const rawAdapter = toValue(adapter);
    if (!enabled || rawAdapter === undefined) return;
    const bridge = createCollectionSyncBridge(toRaw(rawAdapter), {
      ...options,
      scope: toRaw(toValue(source)),
    });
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
    flush(): void {
      active?.flush();
    },
  };
}

function observeAdapter(raw: WireFrameAdapter, onActivity: () => void): WireFrameAdapter {
  return {
    send: (frame) => raw.send(frame),
    subscribe: (onFrame) =>
      raw.subscribe((frame) => {
        try {
          onFrame(frame);
        } finally {
          onActivity();
        }
      }),
    onReconnect: raw.onReconnect
      ? (cb) =>
          raw.onReconnect!(() => {
            try {
              cb();
            } finally {
              onActivity();
            }
          })
      : undefined,
    reconnect: raw.reconnect ? () => raw.reconnect!() : undefined,
  };
}

/** Attaches a lifecycle-bound Wire Protocol v5 `WireSession` inside `setup()` or an effect scope. */
export function useWireSession(
  adapter: WireFrameAdapterInput,
  options?: UseWireSessionOptions,
): WireSessionControl {
  assertEffectScope('useWireSession');
  const source = scopeSource(options?.scope);
  const stateRef = ref<WireSessionState>('idle');
  const capsRef = ref<readonly WireCapability[]>([]);
  const seqRef = ref<WireSeq>(0);
  let active: WireSessionHandle | undefined;

  const syncRefs = (): void => {
    stateRef.value = active?.state ?? 'idle';
    capsRef.value = active?.negotiatedCapabilities ?? [];
    seqRef.value = active?.lastAppliedSeq ?? 0;
  };

  watchEffect((onCleanup) => {
    const enabled = options?.enabled !== undefined ? toValue(options.enabled) : true;
    const rawAdapter = toValue(adapter);
    if (!enabled || rawAdapter === undefined) {
      syncRefs();
      return;
    }
    const session = createWireSession(
      toRaw(toValue(source)),
      observeAdapter(toRaw(rawAdapter), syncRefs),
      {
        ...options,
        onReady(caps, headSeq) {
          syncRefs();
          options?.onReady?.(caps, headSeq);
        },
        onGap(expected, received) {
          syncRefs();
          options?.onGap?.(expected, received);
        },
        onProtocolError(frame) {
          syncRefs();
          options?.onProtocolError?.(frame);
        },
        onHeartbeatTimeout() {
          syncRefs();
          options?.onHeartbeatTimeout?.();
        },
      },
    );
    active = session;
    syncRefs();
    onCleanup(() => {
      active = undefined;
      session.dispose();
      syncRefs();
    });
  });

  return {
    state: stateRef,
    get peerId(): string | undefined {
      return active?.peerId;
    },
    negotiatedCapabilities: capsRef,
    lastAppliedSeq: seqRef,
    get lastRttMs(): number | undefined {
      return active?.lastRttMs;
    },
    get pendingCount(): number {
      return active?.pendingCount ?? 0;
    },
    get unansweredCount(): number {
      return active?.unansweredCount ?? 0;
    },
    resend(): void {
      active?.resend();
    },
    handshake(afterSeq?: WireSeq): void {
      active?.handshake(afterSeq);
      syncRefs();
    },
    resume(afterSeq?: WireSeq): void {
      active?.resume(afterSeq);
      syncRefs();
    },
    ping(): void {
      active?.ping();
    },
    sendSnapshot(): void {
      active?.sendSnapshot();
    },
    deleteKey(key: string): void {
      active?.deleteKey(key);
    },
    bindOptimistic(txId, layer, bindOpts): Promise<AckFrame> {
      if (!active) return Promise.reject(new Error('WireSession is not attached'));
      return active.bindOptimistic(txId, layer, bindOpts);
    },
    sendOptimistic(layer, patches, bindOpts): SendOptimisticResult | undefined {
      return active?.sendOptimistic(layer, patches, bindOpts);
    },
    ack(txId, ackOpts): void {
      active?.ack(txId, ackOpts);
    },
    nack(txId, code, nackOpts): void {
      active?.nack(txId, code, nackOpts);
    },
    sendError(code, message, errOpts): void {
      active?.sendError(code, message, errOpts);
    },
    flush(): void {
      active?.flush();
    },
  };
}
