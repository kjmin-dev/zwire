# zwire-wasm

Expose an existing Rust `zwire::core::Scope` to JavaScript through `wasm-bindgen`. The bridge sends the same committed JSON snapshots, `StatePatch[]` batches, and incremental `CollectionPatch[]` streams as the native protocol, with automatic JS push notifications (`connect_with_notify` / `setNotify`), single-crossing batched transfer (`takeAllPatchBatches()`), and keyed `WasmOptimisticLayer` / `WasmDraft` transaction handles. The optional crate builds independently from the dependency-free Rust workspace.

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

// Push notifications registered via peer.setNotify() deliver Rust commits automatically.
engine.updateMarket();

// Keyed Rust optimistic layers & STM drafts are also available directly from JS:
const layer = peer.beginOptimistic();
layer.setKey('balance', '850');
layer.revert();
layer.free();

connection.dispose();
peer.free();
disposeScope(scope);
```

Use one `WireScope` per frontend connection. Local committed writes reach Rust synchronously. `connectWasm` automatically wires `peer.setNotify()` and drains queued commits in a single boundary crossing via `peer.takeAllPatchBatches()`; `connection.pull()` remains available for manual draining. Dispose the connection before freeing the peer. The [order book example](../../examples/wasm-orderbook) runs this lifecycle with a React UI.
