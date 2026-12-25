# Rust Server ↔ TypeScript Client Sync Example

A zero-external-dependency end-to-end example proving live wire-format interoperability between **Rust (`zwire`)** and **TypeScript (`@zwire/core`)** over [Wire Protocol v5](../../spec/protocol.md) and backwards-compatible v4 JSON across three live phases:

1. **v4 Hydration & Bidirectional `SyncBridge` (`dehydrate_json` → `hydrate` → `StatePatch[]`):**
   - The Rust server dehydrates committed state — including a `u64` sequence number above `Number.MAX_SAFE_INTEGER` (`9007199254740995`, encoded as a decimal string for lossless JS `BigInt` decoding) and a `ReactiveCollection` Top-K leader — and streams it to the TypeScript client before the client registers its signals.
   - While the TypeScript client holds two overlapping optimistic layers (`-150` and `-50`), the Rust server processes an authoritative deposit (`+500`) and orderbook update (`top_bid = 125`), emitting a coalesced `StatePatch[]` batch that auto-rebases both layers with zero lost updates.
   - Committed client writes flush back to Rust (`StatePatch::vec_from_json`) with echo suppression.
2. **v5 `WireSession` Framed Transport (`Scope` ↔ `ReactiveScope`):**
   - Capability negotiation (`hello` / `welcome`), `ping` / `pong` heartbeats, LSN gap detection with `resume(afterSeq)` replay from Rust's `ReplayLog`, `ack` / `nack` optimistic settlement, `op: "delete"` tombstones vs `null`, `ObjectStore` `op: "fields"` deltas (zero notifications on untouched fields), and incremental `CollectionPatch` streaming with optimistic rebase.
3. **Multi-Threaded Rust `SyncScope` + `SyncWireSession` Authority & Restart Recovery:**
   - Concurrent Rust worker threads commit state and `SyncReactiveCollection` rows against a `ReplayLog` starting above `Number.MAX_SAFE_INTEGER`, verified as lossless `bigint` `WireSeq` values in TypeScript.
   - Bare `ack` commits client-sent `sendOptimistic` values without redundant patches, `nack_with_collections` atomically reverts local optimistic state and applies corrective collection rows, and writing a tombstoned key resurrects it in both `sync_dehydrate` and `dehydrate`.
   - When the Rust server restarts with a fresh `ReplayLog` and new `log:` `sessionId` (`log:rust-sync-epoch-2`), returning clients receive `welcome(resumed: false)` + `snapshot` (state + collections) and automatically rebase in-flight optimistic layers onto the new epoch.

## Running

From the repository root:

```bash
mise run test:examples
# or directly:
node ./examples/rust-ts-sync/run.ts
```
