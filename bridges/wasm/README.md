# zwire-wasm

Expose an existing Rust `zwire::core::Scope` to JavaScript through `wasm-bindgen`. The bridge sends the same committed JSON snapshots, `StatePatch[]` batches, and incremental `CollectionPatch[]` streams as the native protocol, with direct delivery (`setBatchSink`), automatic JS push notifications (`connect_with_notify` / `setNotify`), single-crossing batched transfer (`takeAllPatchBatches()`), and keyed `WasmOptimisticLayer` / `WasmDraft` transaction handles. The optional crate builds independently from the dependency-free Rust workspace.

Return a `WireScope` from your `wasm-bindgen` domain object (optionally attaching reactive collections):

```rust
pub fn connect(&self, peer: String) -> zwire_wasm::WireScope {
    let wire = zwire_wasm::WireScope::connect(&self.scope, peer);
    wire.attach_collection("bids", self.bids.clone());
    wire
}
```

Connect it to the frontend after initializing the generated WASM module:

```ts
import { createScope, disposeScope } from '@zwire/core';
import { createQueryCollection } from '@zwire/core/collections';
import { connectWasm } from '@zwire/core/protocol/wasm';

const scope = createScope();
const bids = createQueryCollection({ scope, getId: (b) => b.id, compare: (a, b) => b.price - a.price });
const peer = engine.connect(crypto.randomUUID());
const connection = connectWasm(scope, peer, { collections: { bids } });

// The client receives both the state and collection batches synchronously.
engine.updateMarket();

// Keyed Rust optimistic layers & STM drafts are also available directly from JS:
const layer = peer.beginOptimistic();
layer.setKey('balance', '850');
// Functional rebase-safe optimistic update:
layer.updateKey('balance', (prevJson) => String(JSON.parse(prevJson) - 10));
layer.revert();
layer.free();

// Inspect the Rust reactive dependency graph as JSON:
const rustNodes = inspectWasmGraph(peer);

connection.dispose();
peer.free();
disposeScope(scope);
```

## Wire Protocol v5 Session Bridge (`WasmWireSession`)

Return a `WasmWireSession` from Rust (`WasmWireSession::connect_server(&scope, peer)` or `WasmWireSession::connect_with_options(&scope, options)`) and connect it in TypeScript with `connectWasmSession(scope, peer, options?)` (or `createWasmFrameAdapter(peer, options?)`) from `@zwire/core/protocol/wasm` for full v5 handshake, resume, replay log, heartbeat, and graph inspection (`inspectGraph()`).

## Delivery and ownership

Use one `WireScope` per frontend connection. Local writes reach Rust synchronously. Dispose the connection before freeing the peer.

- `connectWasm` detects `peer.setBatchSink(callback, collections)` and registers a synchronous callback receiving `(json, isCollection)`. Each call carries one existing JSON patch array. This bypasses queue insertion, batch-array concatenation and JS calls back into Rust to drain both queues. Nested deliveries wait until the current batch finishes. The wire format is unchanged.
- The initial snapshot covers state. The direct connection drains any earlier collection backlog before returning. With no collection bindings, the peer keeps collection batches in its bounded queue for manual use.
- Older peers use `setNotify` and batched or single-batch drains. Call `connection.pull()` after domain commands on polling-only peers. The two callback setters replace each other, so leave registration to `connectWasm` while connected.
- Pass `onPullError(error)` to report decode or subscriber errors during automatic delivery. A consumed batch is never retried automatically. Explicit `pull()` propagates failures to its caller.

See the [React order book and benchmark](../../examples/wasm-orderbook) for a complete example.
