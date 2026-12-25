# Cross-Language Sync & Wire Protocol

`@zwire/core/protocol` and `zwire-protocol` share one canonical RFC-8259 JSON wire specification ([Wire Protocol v5](../../spec/protocol.md)) so a Rust server or WASM module can hydrate and synchronize live state with a TypeScript client without custom serialization glue.

## Out-of-order SSR hydration

Mark atoms with a stable wire key via `hydratable(key, initial, { scope })` (or `atom(initial, { key, scope })`). Calling `hydrate(scope, snapshot)` before or after atoms are created works identically: buffered entries are stored in `scope._hydrated` and **deleted on first consume**, keeping memory bounded.

```ts
import { createScope } from '@zwire/core';
import { dehydrate, hydratable, hydrate } from '@zwire/core/protocol';

// Server (SSR)
const server = createScope({ mode: 'ssr' });
const balance = hydratable('balance', 1000, { scope: server });
balance.set(1500);
const payload = dehydrate(server); // { balance: 1500 }

// Client (out-of-order: hydrate before atom registration!)
const client = createScope();
hydrate(client, payload);
const clientBalance = hydratable('balance', 0, { scope: client });
console.log(clientBalance.get()); // 1500
```

## Coalesced echo-safe `SyncBridge` & browser transports

`createSyncBridge(scope, transport)` (TS) and `SyncBridge` (Rust) batch outbound mutations through the scope's `_flushHooks` slot, suppress echo loops when applying inbound patches, and compose automatically with active optimistic layers so inbound server patches rebase pending UI intents instead of clobbering them.

`@zwire/core/protocol/transports` includes ready-to-use browser transports (such as WebSocket and BroadcastChannel adapters), and `@zwire/core/protocol/wasm` pairs with [`zwire-wasm`](/rust/wasm-bridge/) to connect a browser `ReactiveScope` directly to an in-browser Rust `WireScope` over WebAssembly.

## Reconnects, restarts, and acknowledgements

`createWireSession` (TS) and `WireSession` / `SyncWireSession` (Rust) resume from the last sequence number they applied. A number only has a meaning within one `ReplayLog`, so give the server a `sessionId` that lives and dies with its log. After a restart with a new log, returning clients then get a snapshot instead of a replay of unrelated frames.

```ts
const session = createWireSession(scope, adapter, {
  role: 'server',
  replayLog: new ReplayLog(256),
  // New log, new identity. Share it between all sessions on this log, and persist both together if
  // the log survives restarts.
  sessionId: crypto.randomUUID(),
});
```

An `ack` without patches commits exactly what `sendOptimistic` sent, unless a newer value for the same key arrived in the meantime. If the server stored something else, or if others write the same keys concurrently, pass the resulting values: `session.ack(txId, { patches })`. A transaction that you send yourself and only bind with `bindOptimistic(txId, layer)` always needs those patches (or a sequenced broadcast under the same `txId`): the session never saw what was sent, so a plain `ack` removes the layer and commits nothing. The [protocol specification](../../spec/protocol.md) lists the precise rules.

## Lossless 64-bit integers (`i64` / `u64`)

JavaScript `Number` loses precision outside `±(2^53 - 1)` (`±9,007,199,254,740,991`). The `zwire` wire protocol defines deterministic rules shared by TypeScript (`BigInt`) and Rust (`i64`/`u64`):

- Integers within `±(2^53 - 1)` encode as JSON numbers.
- Integers outside the safe range encode losslessly as base-10 JSON strings (e.g., `"1152921504606846976"` for `2n ** 60n`), never silently rounded.
- Both implementations pass identical round-trip vectors in [`spec/conformance.json`](../../spec/conformance.json).

## Optional bridges (`zwire-wasm` & `zwire-serde`)

- **`zwire-wasm`** (`bridges/wasm`): `wasm-bindgen` transport exposing `WireScope` to JS/TS with `connectWasm(scope, peer)`.
- **`zwire-serde`** (`bridges/serde`): `#![no_std]` `serde` bridge for serializing/deserializing `WireValue` and `StatePatch` with existing Serde ecosystems.

For complete Rust (`axum` WebSockets), Cloudflare Durable Objects, and SSE + HTTP POST deployment patterns, see [Server & Edge Wire Protocol v5 Patterns](server-and-edge-sync.md).
