import { decodePatches, encode } from './transports/wire.ts';
import type { ReactiveScope, Unsubscribe } from '../core/types.ts';
import {
  createCollectionSyncBridge,
  createSyncBridge,
  decodeCollectionPatches,
  encodeCollectionPatches,
  hydrate,
  type CollectionBinding,
  type CollectionPatch,
  type CollectionSyncBridgeHandle,
  type StatePatch,
  type SyncBridgeOptions,
  type SyncableCollection,
} from './index.ts';

/** The generated wasm-bindgen interface of zwire_wasm::WireScope. */
export interface WasmWirePeer {
  snapshot(): string;
  applyPatches(json: string): void;
  takePatchBatch(): string | undefined;
  takeAllPatchBatches?(): string | undefined;
  setNotify?(callback: (() => void) | undefined): void;
  applyCollectionPatches?(json: string): void;
  takeCollectionPatchBatch?(): string | undefined;
  takeAllCollectionPatchBatches?(): string | undefined;
  disconnect?(): void;
}

export interface ConnectWasmOptions extends Omit<SyncBridgeOptions, 'scope'> {
  /** Optional collections synchronized incrementally via `CollectionPatch` batches. */
  collections?: Record<string, SyncableCollection | CollectionBinding>;
  /** Optional callback for asynchronous collection push errors. */
  onCollectionPushError?: (error: unknown, patches: readonly CollectionPatch[]) => void;
}

export interface WasmConnection {
  /** Deliver Rust commits after a domain command, in their original batch order. */
  pull(): void;
  dispose(): void;
}

/** Attach one frontend scope to one Rust connection. The caller owns the WASM handle. */
export function connectWasm(
  scope: ReactiveScope,
  peer: WasmWirePeer,
  options?: ConnectWasmOptions,
): WasmConnection {
  // The snapshot already includes commits queued before this synchronous handshake.
  if (peer.takeAllPatchBatches) {
    peer.takeAllPatchBatches();
  } else {
    while (peer.takePatchBatch() !== undefined) {
      // Drain the pre-snapshot batches.
    }
  }
  const rawSnapshot = JSON.parse(peer.snapshot()) as Record<string, unknown>;
  const filter = options?.filter;
  const explicitAtoms = options?.atoms;
  if (filter || explicitAtoms) {
    const filtered: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(rawSnapshot)) {
      if (filter && !filter(k)) continue;
      if (explicitAtoms && Object.hasOwn(explicitAtoms, k)) {
        explicitAtoms[k]!.set(v);
      } else {
        filtered[k] = v;
      }
    }
    hydrate(scope, filtered);
  } else {
    hydrate(scope, rawSnapshot);
  }
  let deliver: ((batch: readonly StatePatch[]) => void) | undefined;
  let deliverCollections: ((batch: readonly CollectionPatch[]) => void) | undefined;
  let pulling = false;
  let pullAgain = false;

  const drainState = (): void => {
    if (!deliver) return;
    if (peer.takeAllPatchBatches) {
      const json = peer.takeAllPatchBatches();
      if (json === undefined) return;
      const batches = JSON.parse(json) as unknown[];
      for (let i = 0; i < batches.length; i++) {
        if (!deliver) break;
        deliver(decodePatches(batches[i]));
      }
      return;
    }
    for (;;) {
      if (!deliver) break;
      const json = peer.takePatchBatch();
      if (json === undefined) break;
      deliver(decodePatches(JSON.parse(json)));
    }
  };

  const drainCollections = (): void => {
    if (!deliverCollections) return;
    if (peer.takeAllCollectionPatchBatches) {
      const json = peer.takeAllCollectionPatchBatches();
      if (json === undefined) return;
      const batches = JSON.parse(json) as unknown[];
      for (let i = 0; i < batches.length; i++) {
        if (!deliverCollections) break;
        deliverCollections(decodeCollectionPatches(batches[i]));
      }
      return;
    }
    if (!peer.takeCollectionPatchBatch) return;
    for (;;) {
      if (!deliverCollections) break;
      const json = peer.takeCollectionPatchBatch();
      if (json === undefined) break;
      deliverCollections(decodeCollectionPatches(json));
    }
  };

  const pull = (): void => {
    if (pulling) {
      pullAgain = true;
      return;
    }
    pulling = true;
    try {
      do {
        pullAgain = false;
        drainState();
        drainCollections();
      } while (pullAgain);
    } finally {
      pulling = false;
    }
  };

  const bridge = createSyncBridge(
    scope,
    {
      push(batch) {
        peer.applyPatches(encode(batch));
        pull();
      },
      subscribe(listener): Unsubscribe {
        deliver = listener;
        return () => {
          deliver = undefined;
        };
      },
    },
    options,
  );

  let collectionBridge: CollectionSyncBridgeHandle | undefined;
  if (options?.collections) {
    collectionBridge = createCollectionSyncBridge(
      {
        push(batch) {
          peer.applyCollectionPatches?.(encodeCollectionPatches(batch));
          pull();
        },
        subscribe(listener): Unsubscribe {
          deliverCollections = listener;
          return () => {
            deliverCollections = undefined;
          };
        },
      },
      {
        scope,
        collections: options.collections,
        ...(options.createTxId ? { createTxId: options.createTxId } : {}),
        ...(options.historySize !== undefined ? { historySize: options.historySize } : {}),
        ...(options.onCollectionPushError ? { onPushError: options.onCollectionPushError } : {}),
      },
    );
  }

  peer.setNotify?.(() => {
    pull();
  });

  return {
    pull,
    dispose() {
      peer.setNotify?.(undefined);
      collectionBridge?.dispose();
      bridge.dispose();
      peer.disconnect?.();
    },
  };
}
