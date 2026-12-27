import {
  createComponent,
  createEffect,
  createSignal,
  getOwner,
  untrack,
  type Accessor,
  type Element as SolidElement,
} from 'solid-js';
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
import { useScope, type HookOptions } from './index.ts';

export type SyncBridgeAdapterInput = SyncAdapter | undefined | Accessor<SyncAdapter | undefined>;
export type CollectionSyncAdapterInput =
  | CollectionSyncAdapter
  | undefined
  | Accessor<CollectionSyncAdapter | undefined>;
export type WireFrameAdapterInput =
  | WireFrameAdapter
  | undefined
  | Accessor<WireFrameAdapter | undefined>;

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

export interface UseCollectionSyncBridgeOptions extends Omit<CollectionSyncBridgeOptions, 'scope'> {
  scope?: ReactiveScope;
  /** When `false`, the bridge stays detached until enabled. Defaults to `true`. */
  enabled?: boolean | Accessor<boolean>;
}

export interface CollectionSyncBridgeControl {
  readonly pendingCount: number;
  flush(): void;
}

export interface UseWireSessionOptions extends Omit<WireSessionOptions, 'scope'> {
  scope?: ReactiveScope;
  /** When `false`, the session stays detached until enabled. Defaults to `true`. */
  enabled?: boolean | Accessor<boolean>;
}

export interface WireSessionControl {
  readonly state: Accessor<WireSessionState>;
  readonly peerId: string | undefined;
  readonly negotiatedCapabilities: Accessor<readonly WireCapability[]>;
  readonly lastAppliedSeq: Accessor<WireSeq>;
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

/** Attaches a lifecycle-bound `CollectionSyncBridge` inside a Solid reactive owner. */
export function useCollectionSyncBridge(
  adapter: CollectionSyncAdapterInput,
  options: UseCollectionSyncBridgeOptions,
): CollectionSyncBridgeControl {
  if (!getOwner()) {
    throw new Error(
      '[@zwire/solid] useCollectionSyncBridge() must be called inside a reactive owner',
    );
  }
  const scope = options.scope ?? useScope();
  let active: CollectionSyncBridgeHandle | undefined;
  createEffect(
    () => {
      const enabled =
        options.enabled === undefined
          ? true
          : typeof options.enabled === 'function'
            ? options.enabled()
            : options.enabled;
      const resolved = typeof adapter === 'function' ? adapter() : adapter;
      return enabled ? resolved : undefined;
    },
    (resolved) => {
      if (resolved === undefined) return undefined;
      const bridge = createCollectionSyncBridge(resolved, { ...options, scope });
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

/** Attaches a lifecycle-bound Wire Protocol v5 `WireSession` inside a Solid reactive owner. */
export function useWireSession(
  adapter: WireFrameAdapterInput,
  options?: UseWireSessionOptions,
): WireSessionControl {
  if (!getOwner()) {
    throw new Error('[@zwire/solid] useWireSession() must be called inside a reactive owner');
  }
  const scope = options?.scope ?? useScope();
  const [state, setState] = createSignal<WireSessionState>('idle');
  const [caps, setCaps] = createSignal<readonly WireCapability[]>([]);
  const [seq, setSeq] = createSignal<WireSeq>(0);
  let active: WireSessionHandle | undefined;

  const syncSignals = (): void => {
    setState(active?.state ?? 'idle');
    setCaps(active?.negotiatedCapabilities ?? []);
    setSeq(active?.lastAppliedSeq ?? 0);
  };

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
      if (resolved === undefined) {
        syncSignals();
        return undefined;
      }
      const session = createWireSession(scope, observeAdapter(resolved, syncSignals), {
        ...options,
        onReady(c, headSeq) {
          syncSignals();
          options?.onReady?.(c, headSeq);
        },
        onGap(expected, received) {
          syncSignals();
          options?.onGap?.(expected, received);
        },
        onProtocolError(frame) {
          syncSignals();
          options?.onProtocolError?.(frame);
        },
        onHeartbeatTimeout() {
          syncSignals();
          options?.onHeartbeatTimeout?.();
        },
      });
      active = session;
      syncSignals();
      return () => {
        active = undefined;
        session.dispose();
        syncSignals();
      };
    },
  );

  return {
    state,
    get peerId(): string | undefined {
      return active?.peerId;
    },
    negotiatedCapabilities: caps,
    lastAppliedSeq: seq,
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
      syncSignals();
    },
    resume(afterSeq?: WireSeq): void {
      active?.resume(afterSeq);
      syncSignals();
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
