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

`createWireSession` (TS) and `WireSession` / `SyncWireSession` (Rust) resume from the last sequence number they applied. On the server, one `createWireAuthority` (TS, `@zwire/core/protocol/authority`) or `create_wire_authority` / `create_sync_wire_authority` (Rust) per scope serves all clients. It logs every commit once, encodes it once, and names its log, so that clients which return after a restart get a snapshot instead of a replay of unrelated frames.

```ts
import { createWireAuthority } from '@zwire/core/protocol/authority';

const authority = createWireAuthority(scope, {
  collections: { orders },
  onTransaction(tx) {
    if (isAllowed(tx)) tx.accept();
    else tx.reject('CONFLICT', { reason: 'stale price' });
  },
});
// For each connection. Dispose the returned peer when it closes.
const peer = authority.connect(adapter);
```

A client keeps every write, plain or optimistic, until the authority has answered it. After a reconnect it catches up first and then sends the unanswered ones again, and the authority applies each of them once. Until then the client's own plain writes stay visible on top of what others have committed before them. If the authority refuses one, its value comes back and `onRejected` is called.

One optimistic transaction can change keys and rows. Edit both through the same layer and send the same changes:

```ts
import { createOptimisticLayer } from '@zwire/core/tx';

const layer = createOptimisticLayer(scope);
layer.update(balance, (value) => value - order.price);
orders.upsert(order, layer);
session.sendOptimistic(layer, [{ key: 'balance', value: balance.get() }], {
  collections: { orders: [{ op: 'upsert', item: order }] },
});
```

In Rust, use `send_optimistic_with_collections`. What is sent are values: if two clients subtract from the same balance at the same time, the later one overwrites the earlier one. Decide such changes in `onTransaction`, where `tx.accept(write)` can compute the result from the current value. [ADR-003](../ADR-003-wire-intents.md) proposes sending the intent instead.

If you answer transactions yourself, on a session for a single peer (`role: 'server'`), three rules matter. Give it a `sessionId` that lives and dies with its `ReplayLog`. Do not share that log between several sessions on one scope: each would log every commit. And send the right patches: an `ack` without patches commits exactly what `sendOptimistic` sent, unless a newer value for the same key arrived in the meantime. If the server stored something else, or if others write the same keys concurrently, pass the resulting values: `session.ack(txId, { patches })`. A transaction that you send yourself and only bind with `bindOptimistic(txId, layer)` always needs those patches (or a sequenced broadcast under the same `txId`): the session never saw what was sent, so a plain `ack` removes the layer and commits nothing. The [protocol specification](../../spec/protocol.md) lists the precise rules.

## Lossless 64-bit integers (`i64` / `u64`)

JavaScript `Number` loses precision outside `±(2^53 - 1)` (`±9,007,199,254,740,991`). The `zwire` wire protocol defines deterministic rules shared by TypeScript (`BigInt`) and Rust (`i64`/`u64`):

- Integers within `±(2^53 - 1)` encode as JSON numbers.
- Integers outside the safe range encode losslessly as base-10 JSON strings (e.g., `"1152921504606846976"` for `2n ** 60n`), never silently rounded.
- Both implementations pass identical round-trip vectors in [`spec/conformance.json`](../../spec/conformance.json).

## Optional bridges (`zwire-wasm` & `zwire-serde`)

- **`zwire-wasm`** (`bridges/wasm`): `wasm-bindgen` transport exposing `WireScope` to JS/TS with `connectWasm(scope, peer)`.
- **`zwire-serde`** (`bridges/serde`): `#![no_std]` `serde` bridge for serializing/deserializing `WireValue` and `StatePatch` with existing Serde ecosystems.

For complete Rust (`axum` WebSockets), Cloudflare Durable Objects, and SSE + HTTP POST deployment patterns, see [Server & Edge Wire Protocol v5 Patterns](server-and-edge-sync.md).
