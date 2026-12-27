import { onDestroy } from 'svelte';
import { createSubscriber } from 'svelte/reactivity';
import { effect, type ReactiveScope } from '@zwire/core';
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
import { useScope, type HookOptions, type MaybeGetter } from './index.ts';

export type SyncBridgeAdapterInput = MaybeGetter<SyncAdapter | undefined>;
export type CollectionSyncAdapterInput = MaybeGetter<CollectionSyncAdapter | undefined>;
export type WireFrameAdapterInput = MaybeGetter<WireFrameAdapter | undefined>;

export interface UseSyncBridgeOptions extends Omit<SyncBridgeOptions, 'scope'> {
  scope?: ReactiveScope;
  /** When `false`, the bridge stays detached. Defaults to `true`. */
  enabled?: MaybeGetter<boolean>;
}

export interface SyncBridgeControl {
  readonly connected: boolean;
  readonly pendingCount: number;
  deleteKey(key: string): void;
  flush(): void;
}

export interface UseCollectionSyncBridgeOptions extends Omit<CollectionSyncBridgeOptions, 'scope'> {
  scope?: ReactiveScope;
  /** When `false`, the bridge stays detached. Defaults to `true`. */
  enabled?: MaybeGetter<boolean>;
}

export interface CollectionSyncBridgeControl {
  readonly connected: boolean;
  readonly pendingCount: number;
  flush(): void;
}

export interface UseWireSessionOptions extends Omit<WireSessionOptions, 'scope'> {
  scope?: ReactiveScope;
  /** When `false`, the session stays detached. Defaults to `true`. */
  enabled?: MaybeGetter<boolean>;
}

export interface WireSessionControl {
  readonly state: WireSessionState;
  readonly peerId: string | undefined;
  readonly negotiatedCapabilities: readonly WireCapability[];
  readonly lastAppliedSeq: WireSeq;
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

const APPLIED = /* @__PURE__ */ new WeakMap<ReactiveScope, WeakSet<HydratedState>>();

function hydrateOnce(scope: ReactiveScope, state: HydratedState | undefined): void {
  if (state === undefined) return;
  let seen = APPLIED.get(scope);
  if (seen === undefined) APPLIED.set(scope, (seen = new WeakSet()));
  if (seen.has(state)) return;
  seen.add(state);
  hydrate(scope, state);
}

function read<T>(input: MaybeGetter<T>): T {
  return typeof input === 'function' ? (input as () => T)() : input;
}

function registerDestroy(fn: () => void, name: string): void {
  try {
    onDestroy(fn);
  } catch {
    throw new Error(`[@zwire/svelte] ${name}() must be called during component initialization`);
  }
}

/**
 * Hydrates the active scope from a dehydrated snapshot, synchronously and before descendants
 * read. Pass a getter (`() => state`) to re-apply when reactive zwire signals change, or use
 * `<HydrationBoundary {state}>` for Svelte `$state` props.
 */
export function useHydrate(
  state: MaybeGetter<HydratedState | undefined>,
  options?: HookOptions,
): void {
  const scope = options?.scope ?? useScope();
  if (typeof state !== 'function') {
    hydrateOnce(scope, state);
    return;
  }
  const stop = effect(
    () => {
      hydrateOnce(scope, state());
    },
    { scope },
  );
  try {
    onDestroy(stop);
  } catch {
    // Allow useHydrate() during SSR or outside component init when no lifecycle hook is needed.
  }
}

/**
 * Attaches a lifecycle-bound `SyncBridge` to the active scope during component initialization.
 * Reactively re-attaches/detaches when zwire-signal getters change, or when `connected` is read
 * inside a Svelte reactive tracking context.
 */
export function useSyncBridge(
  adapter: SyncBridgeAdapterInput,
  options?: UseSyncBridgeOptions,
): SyncBridgeControl {
  const scope = options?.scope ?? useScope();
  let active: SyncBridgeHandle | undefined;
  let currentAdapter: SyncAdapter | undefined;
  let currentEnabled = false;
  let notify: (() => void) | undefined;
  const track = createSubscriber((update) => {
    notify = update;
    return () => {
      notify = undefined;
    };
  });

  const sync = (): void => {
    const enabled = options?.enabled === undefined ? true : read(options.enabled);
    const resolved = read(adapter);
    if (enabled === currentEnabled && resolved === currentAdapter) return;
    currentEnabled = enabled;
    currentAdapter = resolved;
    active?.dispose();
    active = undefined;
    if (enabled && resolved !== undefined) {
      active = createSyncBridge(scope, resolved, options);
    }
    notify?.();
  };

  const stop = effect(sync, { scope });
  registerDestroy(() => {
    stop();
    active?.dispose();
    active = undefined;
  }, 'useSyncBridge');

  return {
    get connected(): boolean {
      sync();
      track();
      return active !== undefined;
    },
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

/** Attaches a lifecycle-bound `CollectionSyncBridge` to the active scope. */
export function useCollectionSyncBridge(
  adapter: CollectionSyncAdapterInput,
  options: UseCollectionSyncBridgeOptions,
): CollectionSyncBridgeControl {
  const scope = options.scope ?? useScope();
  let active: CollectionSyncBridgeHandle | undefined;
  let currentAdapter: CollectionSyncAdapter | undefined;
  let currentEnabled = false;
  let notify: (() => void) | undefined;
  const track = createSubscriber((update) => {
    notify = update;
    return () => {
      notify = undefined;
    };
  });

  const sync = (): void => {
    const enabled = options.enabled === undefined ? true : read(options.enabled);
    const resolved = read(adapter);
    if (enabled === currentEnabled && resolved === currentAdapter) return;
    currentEnabled = enabled;
    currentAdapter = resolved;
    active?.dispose();
    active = undefined;
    if (enabled && resolved !== undefined) {
      active = createCollectionSyncBridge(resolved, { ...options, scope });
    }
    notify?.();
  };

  const stop = effect(sync, { scope });
  registerDestroy(() => {
    stop();
    active?.dispose();
    active = undefined;
  }, 'useCollectionSyncBridge');

  return {
    get connected(): boolean {
      sync();
      track();
      return active !== undefined;
    },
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

/** Attaches a lifecycle-bound Wire Protocol v5 `WireSession` to the active scope. */
export function useWireSession(
  adapter: WireFrameAdapterInput,
  options?: UseWireSessionOptions,
): WireSessionControl {
  const scope = options?.scope ?? useScope();
  let active: WireSessionHandle | undefined;
  let currentAdapter: WireFrameAdapter | undefined;
  let currentEnabled = false;
  let lastState: WireSessionState = 'idle';
  let lastSeq: WireSeq = 0;
  let notify: (() => void) | undefined;
  const track = createSubscriber((update) => {
    notify = update;
    return () => {
      notify = undefined;
    };
  });

  const syncActivity = (): void => {
    const nextState = active?.state ?? 'idle';
    const nextSeq = active?.lastAppliedSeq ?? 0;
    if (nextState !== lastState || nextSeq !== lastSeq) {
      lastState = nextState;
      lastSeq = nextSeq;
      notify?.();
    }
  };

  const sync = (): void => {
    const enabled = options?.enabled === undefined ? true : read(options.enabled);
    const resolved = read(adapter);
    if (enabled === currentEnabled && resolved === currentAdapter) return;
    currentEnabled = enabled;
    currentAdapter = resolved;
    active?.dispose();
    active = undefined;
    if (enabled && resolved !== undefined) {
      active = createWireSession(scope, observeAdapter(resolved, syncActivity), {
        ...options,
        onReady(caps, headSeq) {
          lastState = active?.state ?? 'idle';
          lastSeq = active?.lastAppliedSeq ?? 0;
          notify?.();
          options?.onReady?.(caps, headSeq);
        },
        onGap(expected, received) {
          lastState = active?.state ?? 'idle';
          lastSeq = active?.lastAppliedSeq ?? 0;
          notify?.();
          options?.onGap?.(expected, received);
        },
        onProtocolError(frame) {
          lastState = active?.state ?? 'idle';
          lastSeq = active?.lastAppliedSeq ?? 0;
          notify?.();
          options?.onProtocolError?.(frame);
        },
        onHeartbeatTimeout() {
          lastState = active?.state ?? 'idle';
          lastSeq = active?.lastAppliedSeq ?? 0;
          notify?.();
          options?.onHeartbeatTimeout?.();
        },
      });
    }
    lastState = active?.state ?? 'idle';
    lastSeq = active?.lastAppliedSeq ?? 0;
    notify?.();
  };

  const stop = effect(sync, { scope });
  registerDestroy(() => {
    stop();
    active?.dispose();
    active = undefined;
  }, 'useWireSession');

  return {
    get state(): WireSessionState {
      sync();
      track();
      return active?.state ?? 'idle';
    },
    get peerId(): string | undefined {
      return active?.peerId;
    },
    get negotiatedCapabilities(): readonly WireCapability[] {
      sync();
      track();
      return active?.negotiatedCapabilities ?? [];
    },
    get lastAppliedSeq(): WireSeq {
      sync();
      track();
      return active?.lastAppliedSeq ?? 0;
    },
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
      notify?.();
    },
    resume(afterSeq?: WireSeq): void {
      active?.resume(afterSeq);
      notify?.();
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
