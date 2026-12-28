# Migrating from v0.6 to v0.7

`v0.7.0` adds an authority that serves any number of clients from one scope, and closes the gaps in which a Wire Protocol v5 session could lose a write or stop getting updates. Applications that do not use v5 sessions upgrade without a change. If you use them, read section 1.

Clients and servers can be upgraded in any order: peers of both versions understand each other. Lost writes are only sent again if the client is a v0.7 session and the server an authority.

---

## 1. Breaking Changes

| If you use | Check |
| :--- | :--- |
| Rust: `match` on `WireCapability` or `WireErrorCode` | [Open enums](#rust-wirecapability-and-wireerrorcode-are-open) |
| A `filter` on a collection of the server | [Snapshots have every row](#snapshots-have-every-committed-row) |
| A server that sends `welcome` frames itself | [`resumed: false` announces a snapshot](#resumed-false-announces-a-snapshot) |
| `onHeartbeatTimeout` | [Dead connections are replaced](#a-dead-connection-is-replaced) |
| `createWireSession` with your own `peerId` | [Transaction ids](#transaction-ids-have-a-random-part) |
| Rust: your own `CollectionBridgeTarget` | [Custom collections](#rust-custom-collections) |

### Rust: `WireCapability` and `WireErrorCode` are open

`WireCapability` has the new variant `Retry`. Both enums are `#[non_exhaustive]` now, so that later versions can add to them without breaking your build. A `match` on one of them needs an arm for the rest:

```rust
fn is_worth_another_try(code: &WireErrorCode) -> bool {
    match code {
        WireErrorCode::RateLimited | WireErrorCode::Internal => true,
        _ => false,
    }
}
```

### Snapshots have every committed row

The `snapshot` of a collection left out the rows that the `filter` of the server's collection hides, although every later change of such a row was sent. A client that connected later therefore had other rows than one that was there all along. In TypeScript, a `TransactionalCollection` had no rows in a snapshot at all, and in Rust its uncommitted ones were included. Now a snapshot has exactly the committed rows.

If a client shall show only some rows, give its collection the same `filter`. If it must not get them, put them into a collection of their own and leave that out for this client: `authority.connect(adapter, { filter })`, in Rust `connect_filtered`. The `filter` of a collection has never kept rows from clients.

### `resumed: false` announces a snapshot

After a `welcome` with `resumed: false`, a session is `resuming` until the `snapshot` arrives, also on its first connection. Before, it was `ready` at once and could stay without the state of the server if the `snapshot` got lost. Sessions and authorities of this library do what is expected. If your own server writes `welcome` frames, leave `resumed` out where no `snapshot` follows.

### A dead connection is replaced

If the peer does not answer a `ping`, the session still calls `onHeartbeatTimeout`, and then `reconnect()` of its adapter. The WebSocket and EventSource frame adapters have it. Remove code that closed the socket for this reason. To get the same with your own `WireFrameAdapter`, add `reconnect()`.

### Transaction ids have a random part

Default ids of a session with an explicit `peerId` were `<peerId>:1`, `<peerId>:2`, and so on, and started over with every page load. Now they are `<peerId>:<random>:1`, because an authority takes a known id for a repeat. Do not read anything out of them. If you set `createTxId`, make sure that it never returns an id twice, not even after a reload.

### Rust: custom collections

`snapshot_wire()` of your own `CollectionBridgeTarget` or `SyncCollectionBridgeTarget` has to return every committed row, and no other. Three methods are new and have defaults:

| Method | Default | Override it if |
| :--- | :--- | :--- |
| `row_id` | Field `id` of the row | the id is called something else |
| `read_row` | Searches `snapshot_wire()` | there is a faster way |
| `check_patch` | Accepts everything | `apply_patch` can fail (`patch.check::<T, K>()`) |

---

## 2. One Authority Instead of a Session per Client

A server with several clients used to create one `role: 'server'` session for each, with a shared `ReplayLog`. Every one of them logged every commit, and what was committed while nobody was connected was in no log. Replace them with one authority:

```ts
// Before, for each connection:
createWireSession(scope, adapter, { role: 'server', replayLog, sessionId, collections });

// Now, once:
const authority = createWireAuthority(scope, {
  collections,
  onTransaction(tx) {
    if (isAllowed(tx)) tx.accept();
    else tx.reject('CONFLICT');
  },
});
// and for each connection:
const peer = authority.connect(adapter);
```

In Rust, use `create_wire_authority(&scope, options)` or, for a `SyncScope`, `create_sync_wire_authority`. `ack` and `nack` are sent by the authority. A `sessionId` is not needed, since the log names itself. See [Server & Edge Wire Protocol v5 Patterns](server-and-edge-sync.md).

A session with `role: 'server'` is still right for a single peer, such as a worker or a WASM module.

---

## 3. New in v0.7

- **Nothing gets lost:** With an authority, clients keep every write until it is answered, and send it again after a reconnect. It is applied once. `session.unansweredCount` tells how many are on their way, `onRejected` which plain writes were refused.
- **Rows in optimistic transactions:** `sendOptimistic(layer, patches, { collections })`, in Rust `send_optimistic_with_collections`.
- **Rules for clients:** `validate` in TypeScript and the codecs in Rust refuse values that do not fit. `maxUndecided` and the connection of a transaction (`tx.peer`, `tx.connection_id()`) let you [limit each client](server-and-edge-sync.md#limits-for-each-client).
- **Restarts:** `authority.checkpoint()` and `restore` hand the state, all rows, and the decisions over to another process, in either language.
- **Collections:** `TransactionalCollection` has `values()`, iteration, `getCommitted(id)`, and `rows()`. `QueryCollection` has `rows()`, too.
- **DevTools:** `DevtoolsPanel` and `useDevtools` take `editable`.
