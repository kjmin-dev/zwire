# Migrating from v0.5 to v0.6

`v0.6.0` makes synchronization, transactions, and disposal safe in cases where v0.5 lost or kept state without an error, and removes slow paths that grew with the size of the state. Most applications upgrade without a change. Read section 1 if you use Wire Protocol v5 sessions, optimistic layers, STM drafts, or `Sync` collections in Rust.

---

## 1. Breaking Changes

| If you use | Check |
| :--- | :--- |
| `createWireSession` / `WireSession` on a server | [Name the replay log](#name-the-replay-log-of-a-server), [what an `ack` commits](#an-ack-without-patches-commits-what-was-sent) |
| `ReplayLog`, `lastAppliedSeq`, `onReady`, `onGap` in TypeScript | [Sequence number types](#sequence-numbers-are-number--bigint) |
| `layer.update()` with an updater that reads other state | [Pure updaters](#updaters-must-be-pure) |
| `createDraft` / `Draft` on stores | [What a draft commits](#a-draft-commits-only-what-it-touched) |
| Computeds that can throw | [Cached errors](#errors-of-a-computed-are-cached) |
| Rust: change listeners or settlements on `Sync` collections | [Listeners and conflicts](#rust-listeners-and-conflicts-on-sync-collections) |
| Rust: `WireFrame::Nack` | [New field](#rust-new-field-in-wireframenack) |

### An `ack` without patches commits what was sent

In v0.5, `ack` only removed the optimistic layer, so the client fell back to the old value unless a broadcast had arrived first. Now it means *committed exactly as sent*, and the values passed to `sendOptimistic` become the committed ones.

If the server stored something else, it has to say so:

```ts
session.ack(txId); // the server stored exactly what the client sent
session.ack(txId, { patches: [{ key: 'balance', value: 1350, origin: 'remote', txId }] }); // it did not
```

A transaction that you send yourself and only bind with `bindOptimistic(txId, layer)` (Rust: `bind_optimistic_layer`) still needs those patches or a sequenced broadcast, because the session never saw what was sent.

### Name the replay log of a server

A sequence number only has a meaning within one `ReplayLog`. Give the server a `sessionId` that is created together with its log and shared by all sessions on it. Clients that return after a restart then get a snapshot. Without it, they cannot tell that the numbers belong to another log.

```ts
const replayLog = new ReplayLog(256);
const sessionId = crypto.randomUUID(); // new log, new identity

createWireSession(scope, adapter, { role: 'server', replayLog, sessionId });
```

See [Reconnects, restarts, and acknowledgements](wire-and-sync.md#reconnects-restarts-and-acknowledgements).

### Sequence numbers are `number | bigint`

`ReplayLog`, `session.lastAppliedSeq`, `onReady`, and `onGap` in TypeScript now use `WireSeq` (`number | bigint`) instead of `number`, so that numbers above `2^53 - 1` stay exact. Values up to that limit are still plain numbers at run time, and only the types change:

```ts
const last: WireSeq = session.lastAppliedSeq; // was: number
const text = String(last); // works for both
```

### Updaters must be pure

An updater passed to `layer.update()` has to compute its result from its argument alone and must not change that argument. Another update of the same signal no longer runs the earlier updaters again, so an updater that reads other signals picks up their changes only at the next rebase.

```ts
layer.update(total, (t) => t + price.get()); // before: ran again with every update of the layer
const current = price.get();
layer.update(total, (t) => t + current); // now: read first
```

### A draft commits only what it touched

`draft.commit()` used to write back whole stores and overwrote what others had written to other keys in the meantime. Now it writes only the keys, atoms, and rows that the draft staged. In the same way, `commit({ verifyReads: true })` reports a conflict only for what the draft read. A key that was only written no longer conflicts.

If your code relied on the wider check, read the keys in the draft that must not change:

```ts
draft.run(() => {
  // Both keys are part of the read set now, so a concurrent change of either is a conflict.
  const [used, limit] = [settings.field('used').get(), settings.field('limit').get()];
  if (used < limit) settings.setKey('used', used + 1);
});
draft.commit({ verifyReads: true });
```

### Errors of a computed are cached

A computed that throws keeps its error until one of its dependencies changes. In v0.5 every read of an unwatched one ran it again. `NotReady`, thrown promises, and cycles are still tried again. If a computed fails for a reason outside the graph, such as a parser that is loaded later, put that reason into a signal.

### Rust: listeners and conflicts on `Sync` collections

- `subscribe_changes` delivers in commit order across threads. Any writing thread can therefore deliver a change of another one, possibly after the write call of that thread has returned. Do not hold a lock while writing that a listener needs, and do not let a listener wait for its writer, for example on a full channel. Both can deadlock.
- A `SyncOptimisticLayer` settlement returns `DraftError::StmConflict` if another thread has changed a row that it read. Handle the error by running the settlement again.

### Rust: new field in `WireFrame::Nack`

`WireFrame::Nack` has the new field `collections: Option<Vec<CollectionPatch>>`. Add `collections: None` where you construct the variant, and `..` where you match on it.

---

## 2. Changed Behavior

- **`subscribeChanges`:** A listener that throws no longer keeps later listeners from getting the change.
- **`AtomMap` with a `ttl`:** Keys that are only read now expire. Values that were set are kept, and SSR scopes ignore `ttl`.
- **Order of subscribers:** The order in which subscribers of one transactional write run can differ. It was never specified.
- **Rust row signals:** Signals from `get_signal` and `has_signal` of reactive collections run only when their own row is written.
- **Rust graph inspection:** Subscriptions to a disposed signal no longer appear in `inspect_graph` and `live_node_count`.

---

## 3. New in v0.6

- **DevTools panel:** `mountDevtools(container, scope)` in `@zwire/core/devtools` shows the dependency graph and an event timeline. The adapters wrap it as `DevtoolsPanel` and `useDevtools` in `@zwire/<fw>/devtools`.
- **Adapter hooks:** `useWireSession` and `useCollectionSyncBridge` in `/protocol`, and `useCollectionAggregate` and `useCollectionGroupBy` in `/collections`, for all four frameworks. Svelte adds `HydrationBoundary.svelte`.
- **Transports:** `createEventSourceFrameAdapter` (server-sent events) and `createBroadcastChannelFrameAdapter` (tabs of one browser). Sessions resume on their own after a reconnect.
- **WASM:** `connectWasmSession` runs a v5 session between JavaScript and Rust, and `connectWasm` receives batches directly.
- **Rust `SyncScope`:** `SyncWireSession`, `SyncCollectionSyncBridge`, `SyncTransactionalCollection`, `SyncMapStore`, and `SyncResource` match their single-threaded counterparts.
- **Detached child scopes:** `createChildScope(parent, { detached: true })`.
