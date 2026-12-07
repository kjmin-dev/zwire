import { decodePatches, encode } from './transports/wire.ts';
import type { ReactiveScope, Unsubscribe } from '../core/types.ts';
import { createSyncBridge, hydrate, type StatePatch, type SyncBridgeOptions } from './index.ts';

/** The generated wasm-bindgen interface of zwire_wasm::WireScope. */
export interface WasmWirePeer {
  snapshot(): string;
  applyPatches(json: string): void;
  takePatchBatch(): string | undefined;
  disconnect?(): void;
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
  options?: Omit<SyncBridgeOptions, 'scope'>,
): WasmConnection {
  // The snapshot already includes commits queued before this synchronous handshake.
  while (peer.takePatchBatch() !== undefined) {
    // Drain the pre-snapshot batches.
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
  let pulling = false;
  const pull = (): void => {
    if (pulling) return;
    pulling = true;
    try {
      for (;;) {
        if (!deliver) break;
        const json = peer.takePatchBatch();
        if (json === undefined) break;
        deliver(decodePatches(JSON.parse(json)));
      }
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
  return {
    pull,
    dispose() {
      bridge.dispose();
      peer.disconnect?.();
    },
  };
}
