# Rust Server ↔ TypeScript Client Sync Example

A zero-external-dependency end-to-end example proving live wire-format interoperability between **Rust (`zwire`)** and **TypeScript (`@zwire/core`)** over [Wire Protocol v5](../../spec/protocol.md) and backwards-compatible v4 JSON across four live phases:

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
4. **One Rust `SyncWireAuthority`, Three TypeScript Clients over TCP ([`authority.ts`](authority.ts) ↔ [`authority.rs`](server/src/bin/authority.rs)):**
   - Clients use the `createWebSocketFrameAdapter` of the library over a socket that sends one frame per line, so real connections break and come back. The server has two threads for each of them.
   - Rows and keys commit in one optimistic transaction. The server refuses what breaks its rules (`CONFLICT`), what is not a value of the Rust type (`INVALID_VALUE`), what a guest may not write (`UNAUTHORIZED`), and more than eight undecided transactions of one client (`RATE_LIMITED`).
   - Two clients withdraw from the same balance at once and both amounts count. An answer that gets lost is asked for again, and the amount is paid once.
   - Three threads of the server and all clients write concurrently while connections break at random. In the end every client has the state of the server, and the balance is right to the unit.
   - Another process takes over from a checkpoint, by way of a TypeScript `createWireAuthority`. Clients only see a reconnect, and a transaction that the first process has committed is not applied again.

## Running

From the repository root:

```bash
mise run test:examples
# or directly:
node ./examples/rust-ts-sync/run.ts
# only the authority and its clients:
node ./examples/rust-ts-sync/authority.ts
```
