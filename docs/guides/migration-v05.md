# Migrating from v0.4 to v0.5

`v0.5.0` delivers tree-shakeable free-function core APIs, opt-in Wire Protocol v5 (framed sessions, LSN resume, ACK/NACK settlement, tombstones, field deltas, and incremental collection sync), Rust `SyncScope` and derive/serde v2 parity, DevTools v2, WASM push/batched/tx/collection bindings, and `useSyncBridge` + Vue/Svelte `useSuspenseResource` across all four UI adapters.

---

## 1. Breaking Changes

### TypeScript: `ReactiveScope` Instance Methods -> Free Functions

To enable aggressive dead-code elimination (reducing `@zwire/core { atom, batch }` by 44.9% gzip), `ReactiveScope` is now a pure handle without reactive builder methods. Replace instance method calls with the free functions exported from `@zwire/core`:

| v0.4 (`scope.*`) | v0.5 (Free Function) |
| :--- | :--- |
| `scope.atom(initial, opts?)` | `atom(initial, { ...opts, scope })` |
| `scope.computed(fn, opts?)` | `computed(fn, { ...opts, scope })` |
| `scope.subscribe(sig, cb)` | `subscribe(sig, cb, scope)` |
| `scope.effect(fn, opts?)` | `effect(fn, { ...opts, scope })` |
| `scope.watch(src, cb, opts?)` | `watch(src, cb, { ...opts, scope })` |
| `scope.batch(fn)` | `batch(fn, scope)` |
| `scope.untracked(fn)` | `untracked(fn, scope)` |
| `scope.flush()` | `flush(scope)` |
| `ReactiveScope.dispose()` | `disposeScope(scope)` |

`createChildScope(parent, opts?)`, `onScopeDispose(fn, scope)`, and `scoped(factory, { inherit })` are also free functions on `@zwire/core`.

---

## 2. New Opt-In Capabilities in v0.5

### Wire Protocol v5 (100% Backwards-Compatible with v4)

Existing v4 `createSyncBridge` and raw `StatePatch[]` arrays continue to work unchanged. To opt in to framed v5 sessions with capability negotiation, monotonic `seq` / `resume(afterSeq)` replay, `snapshot` fallback, `ack`/`nack` optimistic settlement, and heartbeat liveness detection:

- **TypeScript:** `createWireSession(scope, adapter, options)` from `@zwire/core/protocol` with `createWebSocketFrameAdapter(options)` from `@zwire/core/protocol/transports`.
- **Rust:** `create_wire_session(&scope, adapter, options)` from `zwire::protocol` and `bind_optimistic_layer(&session, tx_id, layer)` from `zwire`.
- **Wire Tombstones & Field Deltas:** Use `deleteKeyed(scope, key)` / `bridge.deleteKey(key)` (Rust: `delete_keyed`, `bridge.delete_key`) for explicit key deletion (`op: "delete"`, distinct from `value: null`), and enable `fieldDeltas: true` for shallow `ObjectStore` / `MapStore` deltas (`op: "fields"`).
- **Incremental Collection Sync:** Stream `CollectionPatch` (`upsert` / `delete` / `clear`) via `createCollectionSyncBridge` or `WireSession` `collections` options in both TypeScript and Rust.

### WASM Push Notifications, Batched Transfer & Tx/Collection Bindings

`zwire-wasm` (`bridges/wasm`) and `@zwire/core/protocol/wasm` now support:

- **Automatic push notifications:** `WireScope::connect_with_notify(&scope, peer, cb)` on Rust and `peer.setNotify(cb)` auto-wired by `connectWasm(scope, peer, options?)`, eliminating manual `connection.pull()` after Rust domain commands.
- **Single-crossing batched drain:** `peer.takeAllPatchBatches()` returns all queued transaction batches in one WASM-to-JS boundary call (`StatePatch[][]` JSON string).
- **Collection & Transaction bindings:** `WireScope::attach_collection("name", collection)` + `connectWasm(scope, peer, { collections })`, plus `peer.beginOptimistic()` (`WasmOptimisticLayer`) and `peer.beginDraft(effective)` (`WasmDraft`).

### UI Adapter Additions (`@zwire/{react,vue,solid,svelte}`)

- **`@zwire/<fw>/protocol`:** New lifecycle-bound `useSyncBridge(adapter, options?)` hook across React, Vue, Solid, and Svelte (supports `enabled` toggle, StrictMode-safe factory adapters, and automatic `dispose()` on unmount).
- **`@zwire/<fw>/resource`:** `useSuspenseResource` is now available in **all four adapters** (Vue `async setup()` returning `Promise<ComputedRef<T>>` for `<Suspense>`, and Svelte returning `Promise<SignalRef<T>>` for `{#await}` / async components).
- **`@zwire/<fw>/collections`:** Added `useCollectionHas` and `useCollectionIndexedSize`, and full query parity on `TransactionalCollection`.
- **`@zwire/<fw>/tx`:** `useOptimisticAction` now exposes `abort()` and `pendingCount`.

### DevTools v2, Aggregates, Retry & Rust Parity

- **DevTools v2:** `attachDevtools(scope, options?)` in `@zwire/core/devtools` (enriched `GraphNode`, bounded event ring buffer, Mermaid/DOT exporters) and `Scope::inspect_graph()` / `SyncScope::inspect_graph()` in Rust.
- **Collections & Resource:** `createAggregate` / `createGroupBy` (TS) and `aggregate_signal` / `group_by_signal` (Rust `ReactiveCollection` & `SyncReactiveCollection`); `resource()` `retry` and `keepPreviousData`; `LocalStorageOptions.syncTabs`; `createSelector` custom matcher.
- **Rust Core, Derive & Serde v2:** `child_scope()`, `on_dispose()`, `with_scheduler()`, `flush()`, `Scoped<T>` / `SyncScoped<T>`, `Owner::catch_error()`, `SyncScope::projection()`, `#[derive(SyncReactiveStore)]`, expanded `#[derive(WireCodec)]` (generics, enums, `#[cfg]`, `#[wire(...)]`), and `zwire-serde` v5 frame/collection helpers.
