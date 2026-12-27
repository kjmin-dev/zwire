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

export type SyncBridgeAdapterInput = SyncAdapter | (() => SyncAdapter) | undefined;
export type CollectionSyncAdapterInput =
  | CollectionSyncAdapter
  | (() => CollectionSyncAdapter)
  | undefined;
export type WireFrameAdapterInput = WireFrameAdapter | (() => WireFrameAdapter) | undefined;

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

export interface UseCollectionSyncBridgeOptions extends Omit<CollectionSyncBridgeOptions, 'scope'> {
  scope?: ReactiveScope;
  /** When `false`, the bridge stays detached until enabled. Defaults to `true`. */
  enabled?: boolean;
}

export interface CollectionSyncBridgeControl {
  readonly pendingCount: number;
  flush(): void;
}

export interface UseWireSessionOptions extends Omit<WireSessionOptions, 'scope'> {
  scope?: ReactiveScope;
  /** When `false`, the session stays detached until enabled. Defaults to `true`. */
  enabled?: boolean;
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

/** Attaches a lifecycle-bound `CollectionSyncBridge` to the active scope. */
export function useCollectionSyncBridge(
  adapter: CollectionSyncAdapterInput,
  options: UseCollectionSyncBridgeOptions,
): CollectionSyncBridgeControl {
  const provided = useScope();
  const scope = options.scope ?? provided;
  const enabled = options.enabled ?? true;
  const activeRef = useRef<CollectionSyncBridgeHandle | undefined>(undefined);
  const optsRef = useRef(options);
  useInsertionEffect(() => {
    optsRef.current = options;
  });

  useEffect(() => {
    if (!enabled || adapter === undefined) return undefined;
    const resolved = typeof adapter === 'function' ? adapter() : adapter;
    const opts = optsRef.current;
    const bridge = createCollectionSyncBridge(resolved, {
      ...opts,
      scope,
      filter: opts.filter ? (name) => optsRef.current.filter?.(name) ?? true : undefined,
      createTxId: opts.createTxId ? () => optsRef.current.createTxId!() : undefined,
      onPushError: opts.onPushError ? (e, p) => optsRef.current.onPushError?.(e, p) : undefined,
    });
    activeRef.current = bridge;
    return () => {
      activeRef.current = undefined;
      bridge.dispose();
    };
  }, [scope, adapter, enabled]);

  return useMemo<CollectionSyncBridgeControl>(
    () => ({
      get pendingCount(): number {
        return activeRef.current?.pendingCount ?? 0;
      },
      flush(): void {
        activeRef.current?.flush();
      },
    }),
    [],
  );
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
  const provided = useScope();
  const scope = options?.scope ?? provided;
  const enabled = options?.enabled ?? true;
  const activeRef = useRef<WireSessionHandle | undefined>(undefined);
  const optsRef = useRef(options);
  const [, setTick] = useState(0);
  useInsertionEffect(() => {
    optsRef.current = options;
  });

  useEffect(() => {
    if (!enabled || adapter === undefined) {
      return undefined;
    }
    const resolved = typeof adapter === 'function' ? adapter() : adapter;
    const opts = optsRef.current;
    const bump = (): void => setTick((n) => n + 1);
    let lastState: WireSessionState | undefined;
    let lastSeq: WireSeq | undefined;
    let lastRtt: number | undefined;
    const syncState = (): void => {
      const s = activeRef.current;
      if (s === undefined) return;
      if (s.state !== lastState || s.lastAppliedSeq !== lastSeq || s.lastRttMs !== lastRtt) {
        lastState = s.state;
        lastSeq = s.lastAppliedSeq;
        lastRtt = s.lastRttMs;
        bump();
      }
    };
    const session = createWireSession(scope, observeAdapter(resolved, syncState), {
      ...opts,
      onReady(caps, headSeq) {
        syncState();
        optsRef.current?.onReady?.(caps, headSeq);
      },
      onGap(expected, received) {
        syncState();
        optsRef.current?.onGap?.(expected, received);
      },
      onProtocolError(frame) {
        syncState();
        optsRef.current?.onProtocolError?.(frame);
      },
      onHeartbeatTimeout() {
        syncState();
        optsRef.current?.onHeartbeatTimeout?.();
      },
      ...(opts?.onRejected && {
        onRejected: (frame) => optsRef.current?.onRejected?.(frame),
      }),
    });
    activeRef.current = session;
    syncState();
    return () => {
      activeRef.current = undefined;
      session.dispose();
      bump();
    };
  }, [scope, adapter, enabled]);

  return useMemo<WireSessionControl>(
    () => ({
      get state(): WireSessionState {
        return activeRef.current?.state ?? 'idle';
      },
      get peerId(): string | undefined {
        return activeRef.current?.peerId;
      },
      get negotiatedCapabilities(): readonly WireCapability[] {
        return activeRef.current?.negotiatedCapabilities ?? [];
      },
      get lastAppliedSeq(): WireSeq {
        return activeRef.current?.lastAppliedSeq ?? 0;
      },
      get lastRttMs(): number | undefined {
        return activeRef.current?.lastRttMs;
      },
      get pendingCount(): number {
        return activeRef.current?.pendingCount ?? 0;
      },
      get unansweredCount(): number {
        return activeRef.current?.unansweredCount ?? 0;
      },
      resend(): void {
        activeRef.current?.resend();
      },
      handshake(afterSeq?: WireSeq): void {
        activeRef.current?.handshake(afterSeq);
      },
      resume(afterSeq?: WireSeq): void {
        activeRef.current?.resume(afterSeq);
      },
      ping(): void {
        activeRef.current?.ping();
      },
      sendSnapshot(): void {
        activeRef.current?.sendSnapshot();
      },
      deleteKey(key: string): void {
        activeRef.current?.deleteKey(key);
      },
      bindOptimistic(txId, layer, bindOpts): Promise<AckFrame> {
        if (!activeRef.current) return Promise.reject(new Error('WireSession is not attached'));
        return activeRef.current.bindOptimistic(txId, layer, bindOpts);
      },
      sendOptimistic(layer, patches, bindOpts): SendOptimisticResult | undefined {
        return activeRef.current?.sendOptimistic(layer, patches, bindOpts);
      },
      ack(txId, ackOpts): void {
        activeRef.current?.ack(txId, ackOpts);
      },
      nack(txId, code, nackOpts): void {
        activeRef.current?.nack(txId, code, nackOpts);
      },
      sendError(code, message, errOpts): void {
        activeRef.current?.sendError(code, message, errOpts);
      },
      flush(): void {
        activeRef.current?.flush();
      },
    }),
    [],
  );
}
