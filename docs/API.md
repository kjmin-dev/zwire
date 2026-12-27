# `zwire` API Reference

Complete API reference covering the **`@zwire/core` TypeScript ESM subpaths**, **4 `@zwire/*` framework adapter packages**, the **Rust workspace crates** (`zwire`, Rust 1.100 / Edition 2024 / `#![forbid(unsafe_code)]` / `#![no_std]` + `alloc`), and the shared **`spec/` wire specification**.

---

## Table of Contents

- **Part I — TypeScript (`@zwire/*`)**
  1. [`@zwire/core` (Layer 0 Core)](#1-zwirecore-layer-0-core)
  2. [`@zwire/core/tx`](#2-zwirecoretx)
  3. [`@zwire/core/collections`](#3-zwirecorecollections)
  4. [`@zwire/core/protocol`](#4-zwirecoreprotocol)
  5. [`@zwire/core/store`](#5-zwirecorestore)
  6. [`@zwire/core/optics`](#6-zwirecoreoptics)
  7. [UI Framework Adapter Packages](#7-ui-framework-adapter-packages)
     - [7.1 `@zwire/react`](#71-zwirereact)
     - [7.2 `@zwire/vue`](#72-zwirevue)
     - [7.3 `@zwire/solid`](#73-zwiresolid)
     - [7.4 `@zwire/svelte`](#74-zwiresvelte)
- **Part II — Rust (`zwire` Workspace)**
  8. [`zwire-core`](#8-zwire-core)
  9. [`zwire-tx`](#9-zwire-tx)
  10. [`zwire-collections`](#10-zwire-collections)
  11. [`zwire-protocol`](#11-zwire-protocol)
  12. [`zwire` (Umbrella & `ReactiveCollection`)](#12-zwire-umbrella--reactivecollection)
- **Part III — Cross-Language Wire Format & Conformance**
  13. [Shared Spec & Conformance (`spec/`)](#13-shared-spec--conformance-spec)

---

# Part I — TypeScript (`@zwire/*`)

All subpaths are strict ES2023 ESM with `"sideEffects": false` and zero runtime dependencies. Subpaths never import each other; every extension composes with `@zwire/core` through its 5 lazy extension slots.

## 1. `@zwire/core` (Layer 0 Core)

### Scopes

| Export | Signature | Description |
| :--- | :--- | :--- |
| `createScope` | `createScope(options?: ScopeOptions): ReactiveScope` | Creates an isolated reactive graph (`mode: 'client' \| 'ssr'`, optional `scheduler`). In `'ssr'` mode, subscriptions and effects are silent no-ops and never retain listeners. |
| `createChildScope` | `createChildScope(parent, options?): ReactiveScope` | Creates an isolated graph that inherits the parent mode and scheduler by default. Disposing the parent disposes all descendants. Disposing a child early detaches it from its parent. With `detached: true` the child still inherits the scheduler and `scoped({ inherit: true })` instances, but the parent neither holds nor disposes it. |
| `disposeScope` | `disposeScope(scope: ReactiveScope): void` | Disposes `scope`, tears down all active subscriptions, effects, owners, and registered cleanups, and marks `scope.disposed = true`. |
| `onScopeDispose` | `onScopeDispose(fn: CleanupFn, scope?: ReactiveScope): Unsubscribe` | Registers a LIFO teardown callback on `scope` (runs immediately if already disposed). Returns an unsubscribe handle to detach early. |
| `flush` | `flush(scope?: ReactiveScope): void` | Synchronously drains pending scheduled effects and flush hooks on `scope` (defaults to `defaultScope`). |
| `defaultScope` | `const defaultScope: ReactiveScope` | Ambient client-mode scope used by top-level helpers when no `scope` option is provided. |

```ts
interface ScopeOptions {
  mode?: 'client' | 'ssr';
  scheduler?: 'sync' | 'microtask' | ((flush: () => void) => void);
}

interface ChildScopeOptions extends ScopeOptions {
  detached?: boolean;
}

interface ReactiveScope {
  readonly mode: ScopeMode;
  readonly disposed: boolean;
}
```

### Signals, Effects, Batching & Lifecycle Hooks

Library signals implement `peek(): T`. It reads the current value, including any draft overlay, without making the caller depend on that signal. External get-only objects still satisfy `ReadableSignal<T>`.

| Export | Signature | Description |
| :--- | :--- | :--- |
| `atom` | `atom<T>(initial: T, options?: AtomOptions<T> & { scope?: ReactiveScope }): Atom<T>` | Creates a writable signal. `set(next)` treats functions as updaters `(prev) => next`; use `setValue(val)` to store function values literally. Safe with `undefined`, `NaN`, and `-0`/`+0` (`Object.is` default equality). |
| `computed` | `computed<T>(fn: (prev?: T) => T, options?: ComputedOptions<T> & { scope?: ReactiveScope }): Computed<T>` | Lazy derived signal with diamond glitch-freedom, early cutoff, cycle detection (`Error('Cycle')`), and GC-safe forward-only unwatched links. |
| `effect` | `effect(fn: EffectFn, options?: EffectOptions): Unsubscribe` | Auto-tracking side effect with `onCleanup(cb)` registration; automatically re-tracks dynamic dependencies and cleans up on re-run, manual unsubscribe, or `disposeScope(scope)`. |
| `subscribe` | `subscribe<T>(signal: ReadableSignal<T>, listener: Subscriber<T>, scope?: ReactiveScope): Unsubscribe` | Subscribes to changes on any `ReadableSignal<T>`. Passing an explicit `scope` binds cross-scope ownership so the subscription is released when either its owner or its source scope is disposed. |
| `batch` | `batch<R>(fn: () => R, scope?: ReactiveScope): R` | Coalesces writes into a single glitch-free flush upon outermost batch exit. Exception-safe: throwing subscribers never poison the queue or skip siblings. |
| `untracked` | `untracked<R>(fn: () => R, scope?: ReactiveScope): R` | Evaluates `fn` without recording dependencies in any enclosing `computed()` or `effect()`. |
| `shallowEqual` | `shallowEqual(a: unknown, b: unknown): boolean` | Zero-allocation shallow equality helper for primitives (`Object.is`), `Date`, `RegExp`, `Map`, `Set`, `.equals()` protocol, and plain objects (prototype + own string/symbol keys). |
| `watch` | `watch<T>(source: ReadableSignal<T>, cb: WatchCallback<T>, options?: WatchOptions<T> & EffectOptions): Unsubscribe` | Observes `source` with `(next, prev, onCleanup)` and optional `{ immediate, equals, scope }` cutoff. |
| `scoped` | `scoped<T>(factory: (scope: ReactiveScope) => T): Scoped<T>` | Defines state once at module level and instantiates it lazily per scope: `definition(scope?)` runs the factory on first use for that scope (untracked, detached from the calling owner) and returns the same instance afterwards. Omitting `scope` resolves `defaultScope`; a disposed scope throws. A child scope gets its own instance. |
| `createRoot` / `onCleanup` / `getOwner` / `runWithOwner` / `catchError` | Scoped lexical ownership tree primitives | Per-scope intrusive `Owner` tree (`scope._owner`) for automatic bottom-up LIFO cascade disposal of nested effects/subscriptions and scoped error boundaries without sacrificing `F_UNWATCHED` GC safety. |
| `NotReady` / `isNotReady` | `class NotReady extends Error` / `isNotReady(err): err is NotReady` | Suspense / async not-ready sentinel handled inside `computed` without firing `onError` (zero overhead on synchronous paths). |

> **Split Effects & Optional Scheduler:** `effect(compute, apply, options?)` supports 2-phase Solid 2.0 split effects (pure tracked `compute` with equality cutoff → untracked `apply` side effect). `createScope({ scheduler: 'sync' | 'microtask' | ((flush) => void) })` enables opt-in microtask auto-batching paired with `flush(scope)`.
> **Duck-typed `FieldSubscribable<T>` protocol:** `@zwire/core` exports `type FieldSubscribable<T>` (`subscribeField(selector, listener, options?)`), implemented by `ObjectStore` and `DeepStore` so all UI adapters route `useSelector` through `O(1)` fine-grained field subscriptions.
| `onWatched` | `onWatched(sig: ReadableSignal<any>, listener: WatchedHook): Unsubscribe` | Fires when `sig` transitions from 0 → ≥1 subscribers. May return a `CleanupFn` invoked on unwatch. |
| `onUnwatched` | `onUnwatched(sig: ReadableSignal<any>, listener: UnwatchedHook): Unsubscribe` | Fires when `sig` transitions from ≥1 → 0 subscribers. |

#### Errors in `computed`

An error thrown by a `computed` function is a result like any other:

- It is cached. Every read throws the same error object until a dependency changes, without running the function again. A computed that throws without having read any signal keeps its error, just as it would keep a value; `subscribe()` on it makes a fresh attempt.
- It propagates. A `computed` or `effect` that wraps `signal.get()` in `try`/`catch` catches the error whenever it occurs, stays subscribed to the failing signal, and re-runs when that signal recovers.
- If nothing catches it, it is thrown from the read, or from the `set()` / `batch()` / `flush()` that ran the affected subscriber. Subscribers are not called for errors, nor when the signal recovers to the value they already have.
- `attachInspector`'s `onError` reports it once, for the computed where it was thrown, not again for each `computed` or `effect` that lets it through.

Errors that do not depend on signals are not cached; the next read outside a computation tries again. These are `NotReady` and thrown promises, `Error('Cycle')`, and errors thrown by `equals`, by `onWatched` / `onUnwatched` hooks, or by an external source's `getSnapshot()`. The same goes for an error caused by one of them further upstream. When a read succeeds this way, subscribers are notified with the scope's next flush, not from inside the read. If you throw because of state outside the graph, throw `NotReady` or make that state a signal.

---

### Async reads with `@zwire/core/resource`

`resource(load, options?)` (`ResourceOptions<T>`: `{ scope?, initialValue?, lazy?, retry?, keepPreviousData? }`, with `ResourceRetryOptions`: `{ count, delayMs? }`) starts a request immediately (or defers the first load until first `.get()`, `.read()`, `.subscribe()`, or `.refetch()` when `lazy: true`). Signals read synchronously by `load(signal)` select its dependencies. A dependency change aborts the previous request and starts a new load. Opt-in `retry` re-invokes `load` untracked with abort-aware backoff up to `count` times before transitioning to `error`. Setting `keepPreviousData: false` clears stale resolved values across reloads (transitioning to `pending` instead of `refreshing`). When `initialValue` is supplied, the resource starts in `refreshing` without throwing a Suspense promise; otherwise the first pending `read()` throws a promise for Suspense. Subsequent refreshes return the last successful value (unless `keepPreviousData: false`), and a failed request makes `read()` throw its error. Call `refetch()` to abort any in-flight request and re-run `load` while preserving reactive dependencies, or `mutate(next)` to locally update the resolved value immediately (aborting in-flight work). Subscribe to `state` to observe `pending`, `ready`, `refreshing`, `error`, and `disposed`. Use `isPending(target)` to check pending/refreshing status reactively and `resolve(fn, scope?)` to await `NotReady`-throwing reactive reads as a native `Promise<T>`. Calling `dispose()` or disposing the owning scope aborts active work. SSR scopes load once (unless `refetch()` is called explicitly).

```ts
import { atom, createScope } from '@zwire/core';
import { resource } from '@zwire/core/resource';

const scope = createScope();
const page = atom(1, { scope });
const content = resource(async (signal) => {
  const response = await fetch('/pages/' + page.get(), { signal });
  if (!response.ok) throw new Error(String(response.status));
  return response.text();
}, { scope });
```

### Graph snapshots & event recording with `@zwire/core/devtools`

Use `attachDevtools(scope?, options?: DevtoolsOptions): DevtoolsHandle` to attach graph inspection and a bounded event ring buffer (`maxEvents`, default 256; `includeValues`, default `false`; `editable`, default `false` — when both `editable` and `includeValues` are `true`, `mountDevtools` renders an inline primitive atom editor) to any existing `ReactiveScope`, or `createInspectableScope(options?, devtoolsOptions?): InspectableScope` for a convenience scope with `inspectGraph()`, `events()`, `clearEvents()`, `toMermaid()`, and `toDot()`. Pass `{ label }` when creating an atom or computed to name it. `inspectGraph()` returns `GraphNode[]` with scope-local IDs, kinds (`'atom' | 'computed' | 'effect' | 'subscription'`), `GraphNodeState` (`'clean' | 'pending' | 'dirty' | 'error' | 'disposed'`), versions, dependency and active subscriber IDs (excluding internal `effect()` backing subscriptions), optimistic layer sequences, optional `value`/`committedValue`, and per-computed `computeCount`/`lastDurationMs`. `events()` returns a chronological snapshot of `DevtoolsEvent` (`write`, `storeWrite`, `optimisticLayer`, `compute`, `flush`, `error`). The mounted panel (`mountDevtools`) renders getter-safe shallow object/array previews with expandable `<details>` inspection, `Copy Mermaid` / `Copy DOT` clipboard buttons, node search filtering, and graph zoom controls. The recorder holds weak references so abandoned nodes can be collected.

#### Interactive graph and timeline

Mount the browser panel before creating the signals you want to inspect. Each panel owns a recorder and renders inside a shadow root. Loading the module requires no browser globals.

```ts
import { atom, computed, createScope, disposeScope, subscribe } from '@zwire/core';
import { mountDevtools } from '@zwire/core/devtools';

const scope = createScope();
const panel = mountDevtools(document.body, scope, { maxEvents: 128 });
const count = atom(1, { scope, label: 'Count' });
const total = computed(() => count.get() * 2, { scope, label: 'Total' });
const stop = subscribe(total, console.log, scope);
count.set(2);

function close() {
  stop();
  panel.dispose();
  disposeScope(scope);
}
```

- `mountDevtools(container, scope, options?: DevtoolsOptions)` returns a `DevtoolsPanel` with `refresh()` and `dispose()`. The panel coalesces updates into animation frames. Use **Refresh** for an immediate snapshot, including after subscription-only changes. Disposing the scope removes its panel automatically.
- Select a node or a write/compute row to inspect the node's current state, dependencies, subscribers, compute statistics and optimistic layers. **Selected only** limits rows to events with that node ID. Flush and error events belong to the scope.
- Bars show all retained events grouped by time and stacked by type. Select a bar to pause and inspect its time interval. Select it again to remove the time filter. The newest events appear first. **Pause** freezes the display while the bounded recorder continues. **Resume** shows the latest snapshot. **Clear** empties this panel's history.
- Values and error messages stay hidden by default. Enable `includeValues` only for trusted development data. Object values appear as placeholders to avoid traversing application objects. The [order book demo](../examples/wasm-orderbook/README.md) enables values to compare committed and optimistic balances.

## 2. `@zwire/core/tx`

Rebaseable overlapping optimistic layers, async `AbortSignal` transactions, and detached Software Transactional Memory (STM) drafts.

| Export | Signature | Description |
| :--- | :--- | :--- |
| `createOptimisticLayer` | `createOptimisticLayer(scope?: ReactiveScope): OptimisticLayer` | Creates a composable optimistic intent layer (`update`, `revert`, `settle`). Concurrent authoritative writes automatically rebase active layers in creation order. If an intent rejects the proposed base, both committed and effective values retain their previous snapshots. Updaters must be pure functions of their argument: a new one may be applied on top of the current result without re-running the earlier ones, and every one is replayed on a rebase. |
| `runOptimistic` | `runOptimistic<R>(scope, fn, options?): Promise<R>` / `runOptimistic<R>(fn, options?): Promise<R>` | Runs an async mutation with an `OptimisticTx` (`layer`, `signal`, `update`, `settle`, `revert`). Automatically reverts on rejection or `AbortSignal` abort, and atomically settles on resolve if `options.settle` is provided. |
| `createDraft` | `createDraft(scope?, options?): Draft` / `createDraft(options): Draft` | Creates a detached Copy-on-Write speculative draft (`base: 'committed' \| 'effective'`). Supports `get`, `set`, `run`, `commit({ verifyReads?: boolean })`, and `discard()`. Writes and read tracking are per atom, per store key, and per collection row (see below). |
| `StmConflictError` | `class StmConflictError extends Error` (`code: 'ERR_STM_CONFLICT'`) | Thrown by `draft.commit({ verifyReads: true })` when an atom, store key, whole store, or collection the draft read has changed since. |

Drafts over an `ObjectStore` or `DeepStore` work key by key:

- `setKey`, `deleteKey`, `field(key)`, and `focus(store, key, ...)` stage only the key they address. On commit every other key keeps its current committed value, including concurrent writes and the base under active optimistic layers. A `lens` over a store stages the top-level keys its setter changed.
- `set(value)` and `reconcile(store, value)` replace the whole object on commit. `set(prev => next)` also replaces it, and counts as reading the whole store.
- With `verifyReads`, assigning a key is not a read. Reading `field(key)` or `focus(store, key)`, updating through them from the previous value, or assigning a nested `focus` path reads that top-level key alone, and conflicts only when it changed. Reading the store itself (`store.get()`, `select`, a generic `lens`) conflicts when any key changed.

---

## 3. `@zwire/core/collections`

Generalized 2-level Chunked Sorted Block Index (`BLOCK_TARGET = 128`) with deterministic key tie-breaking and `O(1)` Top-K boundary pruning.

| Export | Signature | Description |
| :--- | :--- | :--- |
| `createCollection` | `createCollection<T, K = number>(options: CollectionOptions<T, K>): Collection<T, K>` | Creates an incrementally maintained filtered + sorted collection (`get`, `has`, `insert`, `insertMany`, `upsert`, `upsertMany`, `update`, `delete`, `clear`, `size`, `indexedSize`). |
| `col.topK` | `col.topK(k: number, options?: TopKOptions<T>): Computed<readonly T[]>` | Returns a first-class reactive `Computed<readonly T[]>` signal updated once per batch (`F_EXTERNAL`-aware, safe inside `computed()` and `createDraft()`). |
| `col.getTopK` / `col.subscribeTopK` | `getTopK(k, opts?)` / `subscribeTopK(k, listener, opts?)` | Imperative snapshot read and direct subscription helper. |
| `createQueryCollection` | `createQueryCollection(options): QueryCollection<T, K>` | Extends the incremental index with reactive `range(offset, limit)`, snapshot `getRange(offset, limit)`, sorted iteration, `sizeSignal`, `indexedSizeSignal`, and `O(1)` per-key `getSignal(id)` and `hasSignal(id)`. |
| `createTransactionalCollection` | `createTransactionalCollection(options): TransactionalCollection<T, K>` | Full query parity (`get`, `has`, `size`, `indexedSize`, `topK`, `getTopK`, `range`, `getRange`, `getSignal`, `hasSignal`, `sizeSignal`, `indexedSizeSignal`, `setFilter`, `setCompare`) plus transactional mutations (`upsert`, `upsertMany`, `update`, `delete`, `clear`). Pass an optimistic layer as the last argument to record replayable edits; mutations inside `draft.run` stay isolated until commit. |
| `createAggregate` | `createAggregate<T, A>(collection, reducer, options?: AggregateOptions<A>): Computed<A>` | Tree-shakeable reactive aggregation over all indexed rows of a `QueryCollection` or `TransactionalCollection` (respects active filters, optimistic layers, and drafts). |
| `createGroupBy` | `createGroupBy<T, G>(collection, keyOf, options?: GroupByOptions<T, G>): Computed<ReadonlyMap<G, readonly T[]>>` | Tree-shakeable reactive grouping over all indexed rows, preserving collection sort order within each group with structural map equality by default. |

Queries apply the collection filter and optional per-window filter before counting the offset.
`setFilter(predicate?)` and `setCompare(compare)` on a query collection rebuild its index and refresh live queries.
`values()` and `[Symbol.iterator]()` traverse indexed rows in sorted order. Point lookups also include filtered rows. `rows()` iterates over every row, also those that the filter leaves out; on a transactional collection it leaves out uncommitted edits, as `getCommitted(id)` does for one row.
Transactional collections keep the uncommitted edits of layers and drafts on top of one committed index, so a write costs about as much as on a query collection. Verified drafts detect a concurrent write to any row in that collection.
`subscribeChanges(listener)` on a query or transactional collection reports committed row changes (`upsert`, `delete`, `clear`). Every listener receives them in commit order, so applying the feed to a copy taken at subscription time reproduces the collection. Changes are delivered before effects run. A write made by a listener is delivered after the change being handled, and an error thrown by a listener is rethrown when the batch flushes, after the other listeners have run.

---

## 4. `@zwire/core/protocol`

Open wire-compatible hydration, push/pull external source bridge, coalesced state sync bridge, and zero-cost DevTools instrumentation (100% parity with `zwire-protocol` and [`spec/protocol.md`](../spec/protocol.md)).

| Export | Signature | Description |
| :--- | :--- | :--- |
| `hydratable` | `hydratable<T>(key: string, initial: T, options?): Atom<T>` / `hydratable<S>(signal: S, key: string, options?): S` | Registers a keyed signal in `scope` (`Atom`, `ObjectStore`, `DeepStore`, `focus()`) and immediately consumes any pre-buffered hydrated value for `key`. |
| `dehydrate` | `dehydrate(scope?: ReactiveScope): HydratedState` | Snapshots committed (non-optimistic) base values of all keyed signals in `scope` into a plain JSON-serializable object (`__proto__`-safe). |
| `hydrate` | `hydrate(scope: ReactiveScope, data: HydratedState): void` / `hydrate(data: HydratedState): void` | Applies hydrated values inside a single batch and buffers unregistered keys until lazy routes call `hydratable()` (delete-on-consume). |
| `deleteKeyed` | `deleteKeyed(scope: ReactiveScope, key: string): void` | Marks a keyed signal as tombstoned (omitted from `dehydrate()`, distinct from `null`), clears any buffered hydrated value, and resets the signal to `undefined`. The next committed write to the signal, or `hydrate()`, puts the key back into snapshots. |
| `fromExternalSource` | `fromExternalSource<TView>(source: ExternalSource<TView>, optionsOrScope?): Computed<TView>` | Bridges any push/pull external store (`{ getSnapshot(), subscribe(onUpdate) }`) into a reactive `Computed<TView>`. |
| `createSyncBridge` | `createSyncBridge(scope, adapter, options?): SyncBridgeHandle` / `createSyncBridge(adapter, options?): SyncBridgeHandle` | Coalesces local committed writes per batch into `StatePatch[]` (`op: 'set' \| 'delete' \| 'fields'`) pushed to `adapter.push`, suppresses remote echo loops, applies remote patches (rebasing active optimistic layers), supports `deleteKey(key)`, `fieldDeltas`, and `onDelete`, and buffers unregistered keys. |
| `WIRE_PROTOCOL_VERSION` | `5` | Opt-in Wire Protocol v5 envelope version constant. |
| `encodeFrame` / `decodeFrame` / `decodeWireMessage` | `encodeFrame(frame): string`, `decodeFrame(json): WireFrame`, `decodeWireMessage(json): WireMessage` | Strict JSON serializer/parser for v5 `WireFrame` (`hello`, `welcome`, `resume`, `snapshot`, `patch`, `ack`, `nack`, `ping`, `pong`, `error`) and v4/v5 union `WireMessage`. |
| `negotiateCapabilities` | `negotiateCapabilities(clientCaps, serverCaps): WireCapability[]` | Computes deterministic capability intersection (`resume`, `ack`, `retry`, `heartbeat`, `tombstone`, `fields`, `collections`). |
| `ReplayLog` | `new ReplayLog(maxEntries, initialSeq?)` | Bounded ring buffer of sequenced v5 `patch` frames supporting `append` and `since(afterSeq)`, which returns `{ kind: 'expired' }` if `afterSeq` was evicted or is ahead of the head, so that the peer gets a snapshot. |
| `createWireSession` / `WireNackError` | `createWireSession(scope, adapter, options?): WireSessionHandle` | Opt-in v5 session state machine wrapping `SyncBridge` + `ReplayLog` + `CollectionPatch` streaming with capability negotiation, gap detection & `resume(afterSeq)`, `sendOptimistic` ACK/NACK settlement (rejecting with `WireNackError` on NACK), heartbeat `ping`/`pong`, and `deleteKey`. To serve several clients from one scope, use `createWireAuthority` instead of server sessions. With such a peer the session keeps every plain and optimistic transaction until it is answered (`unansweredCount`), sends the unanswered ones again after a reconnect (or on `resend()`), and reports refused plain writes to `onRejected`. On a server session, set `sessionId` to an identity of the `ReplayLog` (for example a UUID created with it): clients that return after a restart with a new log then recover by snapshot. An `ack` without patches commits what `sendOptimistic(layer, patches, { collections })` sent, where `collections` lists changes of rows (`{ orders: [{ op: 'upsert', item }] }`) for the same transaction. After `bindOptimistic(txId, layer)`, which only binds a layer to a transaction you sent yourself, it commits nothing, so the server has to answer with `ack.patches`. If the peer does not answer a heartbeat, the session calls `onHeartbeatTimeout` and then `adapter.reconnect?.()`. Errors of subscribers and callbacks reach the adapter after the frame was applied. |
| `createCollectionSyncBridge` | `createCollectionSyncBridge(scope, adapter, collections, options?): CollectionSyncBridgeHandle` | Standalone incremental `CollectionPatch[]` (`upsert`, `delete`, `clear`) bridge for `QueryCollection` / `TransactionalCollection` with per-batch coalescing and echo suppression. |
| `coalesceCollectionDeltas` / `encodeCollectionPatches` / `decodeCollectionPatches` | `coalesceCollectionDeltas(deltas)`, `encodeCollectionPatches(patches)`, `decodeCollectionPatches(json)` | Pure delta coalescer (`upsert`+`delete`, `clear` resets prior ops) and strict JSON wire codec for `CollectionPatch[]`. |
| `attachInspector` | `attachInspector(scope, inspector: InspectorHook): Unsubscribe` / `attachInspector(inspector): Unsubscribe` | Attaches zero-cost-when-detached tracing callbacks (`onWrite`, `onCompute`, `onFlush`, `onError`). Multiple inspectors compose safely via an internal hub. `onStoreWrite` filters committed store changes. `onOptimisticLayer` reports a scope-local layer ID and its create, update, settle, revert or error phase. |

### Server authority

`@zwire/core/protocol/authority` exports `createWireAuthority(scope, options?): WireAuthorityHandle`, which makes `scope` the source of truth for any number of clients. Every commit gets one number in one log, whoever made it and whether or not anybody is connected, and goes to all clients as one frame that is encoded once. Repeated transactions are answered again and applied once.

- `connect(adapter, { filter? })` serves the client at the other end of a `WireFrameAdapter` and returns a `WirePeerHandle` (`peerId`, `negotiatedCapabilities`, `ready`, `dispose()`). `filter` limits what it may read and write.
- `onTransaction(tx)` (option) decides on client transactions, now or later: `tx.accept()`, `tx.accept(write)` to commit something else, or `tx.reject(code, { reason, retryable })`. All are accepted without it.
- `validate` (option) checks values from clients by key or collection, `{ balance: (value) => typeof value === 'number' }`. Transactions with a value for which it returns false or throws are refused with `INVALID_VALUE`, before `onTransaction` sees them. Without a check, any JSON value is taken.
- `collections`, `atoms`, and `filter` (options) select what to share, besides the keyed signals of the scope.
- `replaySize` and `historySize` (options) set how many commits are kept for returning clients (1024) and how many decisions to recognize repeats (8192).
- `maxUndecided` (option) sets how many transactions of one connection may wait for a decision (8192). While there are that many, further ones are refused with `RATE_LIMITED`.
- `checkpoint()` returns a `WireCheckpoint`: state, rows, and decisions. The `restore` option starts another authority from it. `encodeCheckpoint(checkpoint)` and `decodeCheckpoint(json)` turn it into JSON that Rust reads as well.
- `logId` and `initialSeq` (options) continue an earlier log. By default each authority starts a new one.
- `heartbeatMs` (option) tells clients how often to send a `ping`, and `heartbeatTimeoutMs` (option) disconnects those that have gone silent, calling `close?.()` of their adapter.
- `headSeq`, `peers`, `deleteKey(key)`, `flush()`, and `dispose()` cover the head of the log, the connected clients, key deletion, and the lifecycle.

[Server & edge guide](guides/server-and-edge-sync.md)

### Browser transports & WASM bridge

`@zwire/core/protocol/transports` exports `createLocalStorageAdapter` (`LocalStorageOptions` with `syncTabs?: boolean` for cross-tab `storage` event syncing), `createIndexedDbAdapter`, `createBroadcastChannelAdapter`, `createBroadcastChannelFrameAdapter` (multi-tab v5 `WireFrameAdapter`), `createWebSocketAdapter`, `createWebSocketFrameAdapter` (opt-in v5 `WireFrameAdapter` over WebSocket with `onReconnect` auto-resume), `createEventSourceAdapter`, and `createEventSourceFrameAdapter` (SSE + POST v5 `WireFrameAdapter`). Pass a configured adapter to `createSyncBridge` or `createWireSession`. Both network transports provide bounded offline queues, exponential reconnection backoff, and a pending-key conflict hook. Their frame adapters also have `reconnect()` for sessions whose peer has gone silent. The bridge drops recent local echoes and duplicate peer transactions and releases subscriptions on disposal. [Transport options and delivery semantics](../ts/packages/core/README.md#browser-sync-transports)

`@zwire/core/protocol/wasm` exports `connectWasm(scope, peer, options?)` to connect a TypeScript `ReactiveScope` to a Rust `WireScope` generated by `zwire-wasm` (`bridges/wasm`), supporting direct synchronous batch delivery (`setBatchSink`), notification fallback (`setNotify`), batched drains (`takeAllPatchBatches`), and incremental `collections` sync (`ConnectWasmOptions`), plus `connectWasmSession(scope, peer, options?)` and `createWasmFrameAdapter(peer, options?)` (`WasmFramePeer`, `WasmFrameAdapterOptions`, `WasmSessionConnection`) for Wire Protocol v5 `WasmWireSession` bridges, and `inspectWasmGraph(peer)` (`WasmGraphNode`) to parse Rust reactive graph snapshots. [WASM bridge guide](../bridges/wasm/README.md)

---

## 5. `@zwire/core/store`

TypeScript-specific fine-grained object and legacy deep-tree stores (tree-shakeable: importing `createObjectStore` never pulls in `createDeepStore`).

| Export | Signature | Description |
| :--- | :--- | :--- |
| `createObjectStore` | `createObjectStore<T extends Record<string, any>>(initial: T, scope?): ObjectStore<T>` / `createObjectStore(scope, initial): ObjectStore<T>` | Flat lazy-key store with `O(1)` swap-remove pruning and Lazy Copy-on-Write immutable snapshots for React `useSyncExternalStore`. Implements `Atom<T>` plus `setKey`, `deleteKey`, `field(key)` (composable with `OptimisticLayer`/`Draft`), and `subscribeField`. |
| `createDeepStore` | `createDeepStore<T extends Record<string, any>>(initial: T, scope?): DeepStore<T>` / `createDeepStore(scope, initial): DeepStore<T>` | Opt-in deep auto-tracking `PathTrie` proxy store with lazy Copy-on-Write (`_sh`) for migrating deeply nested legacy state trees. Implements `Atom<T>` plus `setKey`, `deleteKey`, `select`, and `subscribeField`. |
| `createSelector` | `createSelector<T>(source, scope?)` / `createSelector<T, K = T>(source, fn, scope?)` | `O(1)` incremental key-equality selector (Solid 2.0 pattern) with optional custom predicate matcher `(key, value) => boolean`: notifies only changed keys on `source` changes and prunes unwatched keys automatically. |
| `createProjection` | `createProjection<T extends Record<string, any>>(fn: (draft: T) => void, initial: T, scope?): ReadableSignal<T> & FieldSubscribable<T>` | Solid 2.0 mutable-draft incremental derived store: runs `fn(draft)` over lazy per-key atoms and notifies only mutated keys in `O(changed)`. |
| `reconcile` | `reconcile<T extends Record<string, any>>(target: ObjectStore<T>, next: T, options?: ReconcileOptions): void` | Applies a minimal diff from an incoming snapshot/payload onto an `ObjectStore`, preserving unchanged nested references and reconciling arrays by `{ key }`. |

---

## 6. `@zwire/core/optics`

`lens(root, { get, set }, options?: ComputedOptions<V>)` returns a subscribable writable projection. Supply pure `get(source)` and `set(source, value)` functions, and optional `ComputedOptions<V>` (`equals`, `label`, `onWatched`, `onUnwatched`). The setter returns the new source. Lenses compose and preserve the root identity used by drafts, hydration and sync bridges. Optimistic layers reapply updates to the latest underlying atom value.

```ts
const fahrenheit = lens(celsius, {
  get: (value) => value * 9 / 5 + 32,
  set: (_value, next: number) => (next - 32) * 5 / 9,
});
```

TypeScript-specific fine-grained keyed atom maps and type-safe subscribable lenses.

| Export | Signature | Description |
| :--- | :--- | :--- |
| `createAtomMap` | `createAtomMap<K, V>(createInitial, options?): AtomMap<K, V>` / `createAtomMap<K, V>(scope, createInitial, options?): AtomMap<K, V>` | `O(1)` lazy keyed atom collection (`get`, `peek`, `has`, `set`, `delete`, `clear`, `keys`, `size`) with automatic unwatched-key eviction (`eviction: 'unchanged' \| 'unwatched' \| 'none'`, `ttl`, `maxEntries` LRU eviction). With `ttl`, a key nobody watches expires once it has not been used through `get` or `set` for `ttl` to `2 * ttl` milliseconds. A value written while nobody watched it does not expire, in either mode, unless it equals the initial value. While something still refers to an expired atom (a handle, a computed, a draft), it stays the key's atom, so an `'unwatched'` map resets such a key only once the atom is gone. SSR scopes ignore `ttl`. |
| `focus` | `focus<T extends object, const P extends DeepPath<T>>(root: WritableSignal<T>, ...path: P): Atom<DeepValue<T, P>>` | Recursive type-safe subscribable lens composable with `OptimisticLayer`, `Draft`, and `SyncBridge`. Handles arrays via immutable `Array.prototype.with`, null-prototype objects, and `__proto__` keys safely. |

---

## 7. UI Framework Adapter Packages

All 4 UI adapter packages depend only on published `@zwire/core` entry points (`peerDependencies: { "@zwire/core": "^0.6.0" }`): the root entry imports `@zwire/core` alone and a subpath `@zwire/<fw>/<x>` may additionally import its mirror `@zwire/core/<x>`. They share the `useSignal` / `useAtom` / `useSelector` / `useScope` / `useScoped` vocabulary, read through to `signal.get()`, and release subscriptions with their owning component or SSR request.

Every hook takes an optional options object as its last parameter; `{ scope }` overrides the scope provided by `ScopeProvider`. `useSelector` also accepts a bare equality function there: `useSelector(user, pick, shallowEqual)` or `useSelector(user, pick, { equals, scope })`. `useScoped(definition, options?)` returns the instance of a core `scoped()` definition for the active scope.

`ScopeProvider` accepts an optional `scope`. Given one, it provides it and never disposes it. Without one it creates a scope under the enclosing scope, provides it, and disposes it when the provider unmounts; `mode` (`'client' | 'ssr'`) overrides the inherited mode. Misuse that cannot work throws an error prefixed with the package name, such as `[@zwire/react] ScopeProvider received a disposed scope`.

Each adapter also ships subpaths that mirror `@zwire/core` subpaths: [`/tx`](#75-transaction-hooks-zwirefwtx), [`/collections`](#76-collection-hooks-zwirefwcollections), [`/resource`](#77-resource-hooks-zwirefwresource) and [`/protocol`](#78-hydration-zwirefwprotocol). Single-value hooks return a value in React, a ref in Vue, an accessor in Solid and a `current` ref in Svelte; Vue, Solid and Svelte accept getters for arguments that may change.

### 7.1 `@zwire/react`

React 18/19 Compiler-safe hooks (`peerDependencies: { "@zwire/core": "^0.6.0", "react": ">=18.0.0" }`).

| Export | Signature | Description |
| :--- | :--- | :--- |
| `ScopeProvider` | `<ScopeProvider scope?={scope} mode?={mode}>{children}</ScopeProvider>` | Provides a `ReactiveScope` to descendant hooks. A scope it creates is disposed once the unmount is final, so StrictMode effect replay never hands children a disposed scope. |
| `useScope` | `useScope(): ReactiveScope` | Nearest `ScopeProvider` scope, or `defaultScope`. |
| `useScoped` | `useScoped<T>(definition: Scoped<T>, options?): T` | Instance of a `scoped()` definition for the active scope. |
| `useSignal` | `useSignal<T>(signal: ReadableSignal<T>, options?): T` | Urgent tearing-free `useSyncExternalStore` read. |
| `useAtom` | `useAtom(signal, options?)` | Returns a read-through value and stable setter tuple. The setter accepts a value or an updater. |
| `useDeferredSignal` | `useDeferredSignal<T>(signal: ReadableSignal<T>, options?): DeferredSignalResult<T>` | Concurrent `useDeferredValue`-backed read returning `{ value, isPending }` with zero tearing. |
| `useSelector` | `useSelector<T, S>(signal: ReadableSignal<T>, selector: (v: T) => S, equalsOrOptions?): S` | Memoized fine-grained selector backed by `SelectorStabilizer` + `useInsertionEffect`. |
| `SelectorStabilizer` | `class SelectorStabilizer<T, S>` | Pure state holder separating render-phase snapshot memoization from committed subscription comparison. |

### 7.2 `@zwire/vue`

Vue 3.5+ composables (`peerDependencies: { "@zwire/core": "^0.6.0", "vue": ">=3.5.0" }`). `useSignal`, `useAtom` and `useSelector` throw when called outside `setup()` or an effect scope, where the returned ref could never update.

| Export | Signature | Description |
| :--- | :--- | :--- |
| `ScopeProvider` / `provideScope` / `ScopeKey` | `<ScopeProvider :scope="scope">` / `provideScope(scope?, { mode }?)` / `app.provide(ScopeKey, scope)` | Scope provision at component or app level. `provideScope()` returns the scope it provides, creating one when called without a scope. |
| `useScope` | `useScope(): ReactiveScope` | Resolves the active scope (safe outside an injection context). |
| `useScoped` | `useScoped<T>(definition: Scoped<T>, options?): T` | Instance of a `scoped()` definition for the active scope. |
| `useSignal` | `useSignal<T>(signal: MaybeRefOrGetter<ReadableSignal<T>>, options?): Readonly<Ref<T>>` | Read-through `customRef` (unwraps signals via `toRaw`). |
| `useAtom` | `useAtom<T>(signal: MaybeRefOrGetter<WritableSignal<T>>, options?): Ref<T>` | Two-way ref for `v-model` (stores values literally, functions included). |
| `useSelector` | `useSelector<T, S>(source, selector, equalsOrOptions?): ComputedRef<S>` | Lazy `computed` slice with early cutoff. |

### 7.3 `@zwire/solid`

Solid 2 primitives (`peerDependencies: { "@zwire/core": "^0.6.0", "solid-js": ">=2.0.0" }`, `engines.node >= 22.12.0`).

This adapter targets Solid 2’s callable context providers and owned writes. Solid 1.x is outside its supported peer range.

| Export | Signature | Description |
| :--- | :--- | :--- |
| `ScopeProvider` / `ScopeContext` | `<ScopeProvider scope?={scope} mode?={mode}>{children}</ScopeProvider>` | Provides a `ReactiveScope` to descendant primitives. |
| `useScope` | `useScope(): ReactiveScope` | Resolves the active scope. |
| `useScoped` | `useScoped<T>(definition: Scoped<T>, options?): T` | Instance of a `scoped()` definition for the active scope. |
| `useSignal` | `useSignal<T>(signal: MaybeAccessor<ReadableSignal<T>>, options?): Accessor<T>` | Read-through accessor with owner-scoped `onCleanup` and `ownedWrite` signal. |
| `useAtom` | `useAtom(signalOrAccessor, options?)` | Returns an accessor and setter tuple. Writes target the current signal. |
| `useSelector` | `useSelector<T, S>(source, selector, equalsOrOptions?): Accessor<S>` | `createMemo` slice with custom `equals`. |

### 7.4 `@zwire/svelte`

Svelte 5.7+ runes-compatible refs and store adapters (`peerDependencies: { "@zwire/core": "^0.6.0", "svelte": ">=5.7.0" }`).

| Export | Signature | Description |
| :--- | :--- | :--- |
| `ScopeProvider` | `<ScopeProvider {scope}>{children}</ScopeProvider>` | Native Svelte component. Import its default from `@zwire/svelte/ScopeProvider.svelte` or the named export from `@zwire/svelte` with the `svelte` export condition. Replacing the scope remounts the child subtree. |
| `provideScope` / `useScope` | `provideScope(scope?, { mode }?)` / `useScope()` | Svelte context-based scope provision and resolution. `provideScope()` returns the scope it provides, creating one when called without a scope. |
| `useScoped` | `useScoped<T>(definition: Scoped<T>, options?): T` | Instance of a `scoped()` definition for the active scope. |
| `useSignal` | `useSignal<T>(signal: MaybeGetter<ReadableSignal<T>>, options?): SignalRef<T>` | `{ readonly current }` backed by `createSubscriber` (never attaches on server). |
| `useAtom` | `useAtom<T>(signal: MaybeGetter<WritableSignal<T>>, options?): AtomRef<T>` | `{ current }` with setter for `bind:value={ref.current}`. |
| `useSelector` | `useSelector<T, S>(source, selector, equalsOrOptions?): SignalRef<S>` | Slice ref with `equals` cutoff. |
| `toReadable` / `toWritable` | `toReadable(signal, options?)` / `toWritable(signal, options?)` | Svelte store contract (`$store`, `bind:value={$store}`). |

### 7.5 Transaction hooks (`@zwire/<fw>/tx`)

Each adapter's `/tx` subpath imports `@zwire/core/tx`, so the hooks take no factory. Reactive fields follow the framework: plain values on a fresh object in React (methods stay referentially stable), `Readonly<Ref<T>>` in Vue, `Accessor<T>` in Solid, and getters in Svelte.

| Export | Signature | Description |
| :--- | :--- | :--- |
| `useOptimisticLayer` | `useOptimisticLayer(options?): { active, update, settle, revert }` | One component-held optimistic layer. The first `update(signal, updater)` opens it and `active` stays true until `settle(serverUpdate?)` or `revert()`; the next `update` opens a new layer. With no layer open, `settle(serverUpdate)` still runs `serverUpdate` in a batch. Unmounting reverts an open layer, after which `update` throws. The handle can be passed as the layer argument of `TransactionalCollection` mutations. |
| `useOptimisticAction` | `useOptimisticAction(fn: (tx, ...args) => Promise<R> \| R, options?): { run, runAsync, pending, pendingCount, error, abort, reset }` | Wraps `runOptimistic`: one layer per call, reverted on rejection or abort and settled atomically with `options.settle(result)` on success. `run(...args)` never throws and reports failures through `error`; `runAsync(...args)` returns the promise; `abort()` cancels all in-flight calls and `pendingCount` tracks active count. `options.concurrency` is `'parallel'` (default, independent layers rebased in creation order), `'latest'` (a new call aborts those in flight) or `'drop'` (calls made while one is in flight join it). Calls keep running after unmount unless `options.abortOnUnmount` is set; disposing the scope always aborts. Aborts are not recorded as `error`. |
| `useDraft` | `useDraft(options?: { base?, scope? }): { open, get, set, run, commit, discard }` | One component-held STM draft. `set` and `run` open it; `get(signal)` reads the draft while one is open and the live value otherwise, and is reactive to draft changes. `commit(options?)` and `discard()` close it, and unmounting discards an open draft. |

### 7.6 Collection hooks (`@zwire/<fw>/collections`)

Parameters are structural, so the hooks accept any collection exposing the matching view and add no runtime import of `@zwire/core/collections`. Only unfiltered Top-K views are cached by core, so the hooks keep one view per argument change. `options.filter` must be referentially stable in React (a new function builds a new view) and is fixed for the lifetime of the hook elsewhere.

| Export | Signature | Description |
| :--- | :--- | :--- |
| `useCollectionTopK` | `useCollectionTopK(collection, k, options?: { filter?, scope? })` | The first `k` rows in sort order (`Collection`, `QueryCollection`, `TransactionalCollection`). |
| `useCollectionRange` | `useCollectionRange(collection, offset, limit, options?: { filter?, scope? })` | The window of `limit` rows starting at `offset` (`QueryCollection`, `TransactionalCollection`). |
| `useCollectionItem` | `useCollectionItem(collection, id, options?)` | One row by id, updating only when that row changes (`QueryCollection`, `TransactionalCollection`). |
| `useCollectionHas` | `useCollectionHas(collection, id, options?)` | Whether a row with `id` exists (`QueryCollection`, `TransactionalCollection`). |
| `useCollectionSize` | `useCollectionSize(collection, options?)` | The number of rows (`QueryCollection`, `TransactionalCollection`). |
| `useCollectionIndexedSize` | `useCollectionIndexedSize(collection, options?)` | The number of rows matching the collection's index filter (`QueryCollection`, `TransactionalCollection`). |
| `useCollectionAggregate` | `useCollectionAggregate(collection, reducer, options?)` | Reactive aggregate derived over all indexed rows via `createAggregate` (`QueryCollection`, `TransactionalCollection`). |
| `useCollectionGroupBy` | `useCollectionGroupBy(collection, keyOf, options?)` | Reactive grouping of all indexed rows preserving sort order per group via `createGroupBy` (`QueryCollection`, `TransactionalCollection`). |

### 7.7 Resource hooks (`@zwire/<fw>/resource`)

The hooks read an existing `Resource<T>`; create it in a `scoped()` definition or at module level, not inside a component that may suspend. Subscribing starts a `lazy` resource.

| Export | Signature | Description |
| :--- | :--- | :--- |
| `useResource` | `useResource<T>(resource, options?): ResourceView<T>` | Never suspends. Exposes `status` (`'pending' \| 'refreshing' \| 'ready' \| 'error' \| 'disposed'`), `data` (the last successful value, kept while refreshing and after an error), `error`, `pending`, `refetch()` and `mutate(next)`. React returns a discriminated union, so checking `status` narrows `data`; Vue returns refs, Solid accessors and Svelte getters. |
| `useSuspenseResource` | `useSuspenseResource<T>(resource, options?)` | All four adapters. React returns `T`: suspends on the initial load, throws a load error to the nearest error boundary, and keeps the last value while refreshing. Solid returns `Accessor<T>` integrated with `<Loading>` and `<Errored>`. Vue is `async` and returns `Promise<ComputedRef<T>>` for `async setup()` inside `<Suspense>` with `onErrorCaptured`. Svelte returns `Promise<SignalRef<T>>` for `{#await}` or async component `await`. |

### 7.8 Hydration, Sync Bridges & Wire Sessions (`@zwire/<fw>/protocol`)

| Export | Signature | Description |
| :--- | :--- | :--- |
| `useHydrate` | `useHydrate(state: HydratedState \| undefined, options?): void` | Applies `hydrate(scope, state)` synchronously, before descendants read, and at most once per `(scope, state object)` pair. React applies the state present on the first render during that render and a later `state` object after commit. Vue accepts a ref or getter, Solid an accessor, and Svelte a value or reactive getter. |
| `HydrationBoundary` | `<HydrationBoundary state={state}>{children}</HydrationBoundary>` | All four adapters (imported from `@zwire/svelte/HydrationBoundary.svelte` in Svelte). Hydrates the scope provided by the enclosing `ScopeProvider`, for use when the provider and the hydration call share a component. |
| `useSyncBridge` | `useSyncBridge(adapter, options?): SyncBridgeControl` | All four adapters. Attaches a lifecycle-bound `SyncBridge` to the active scope, automatically disposing on unmount / owner cleanup / disable (`enabled: false`). Exposes `pendingCount`, `deleteKey(key)`, and `flush()` (plus reactive `connected` in Svelte). Accepts a `SyncAdapter` or factory/getter `() => SyncAdapter \| undefined` (safe under React StrictMode remounts). |
| `useCollectionSyncBridge` | `useCollectionSyncBridge(adapter, options): CollectionSyncBridgeControl` | All four adapters. Attaches a lifecycle-bound `CollectionSyncBridge` to the active scope with `enabled` toggle and `{ pendingCount, flush }`. |
| `useWireSession` | `useWireSession(adapter, options?): WireSessionControl` | All four adapters. Attaches a lifecycle-bound Wire Protocol v5 `WireSession` to the active scope with `enabled` toggle, reactive `state` / `negotiatedCapabilities` / `lastAppliedSeq` / `unansweredCount`, and session controls (`handshake`, `resume`, `resend`, `ping`, `sendSnapshot`, `deleteKey`, `bindOptimistic`, `sendOptimistic`, `ack`, `nack`, `sendError`, `flush`). |

### 7.9 DevTools (`@zwire/<fw>/devtools`)

| Export | Signature | Description |
| :--- | :--- | :--- |
| `useDevtools` | `useDevtools(options?): DevtoolsControl` | All four adapters. Attaches `attachDevtools` to the active scope for the component/owner lifecycle (`enabled` toggle, `inspectGraph`, `events`, `clearEvents`, `toMermaid`, `toDot`). |
| `DevtoolsPanel` | `<DevtoolsPanel scope?={scope} maxEvents?={256} includeValues?={false} />` | All four adapters (imported from `@zwire/svelte/DevtoolsPanel.svelte` in Svelte). Mounts the interactive `mountDevtools` graph and event timeline panel and disposes it on unmount. |
| `devtoolsAction` | `use:devtoolsAction={options}` | Svelte action mounting `mountDevtools` directly onto a host DOM element. |

---

# Part II — Rust (`zwire` Workspace)

The runtime crates support `no_std` with `alloc`; `SyncScope` requires the `sync` and `std` features. The optional `zwire-derive` proc macro runs on the compiler host. The workspace uses Edition 2024, Rust 1.100, `forbid(unsafe_code)`, and zero external runtime dependencies.

## 8. `zwire-core`

- **Single-threaded arena (`Scope`, `no_std + alloc`):**
  - `Scope::new()`, `Scope::ssr()`, `Scope::with_mode(ScopeMode)`, `Scope::with_scheduler(mode, sched)`, `scope.child_scope()`, `scope.on_dispose(f)`, `scope.flush()`, `Scoped<T>`, `scope.dispose(signal) -> bool`, `scope.dispose_id(id) -> bool`, `scope.dispose_scope()`, `scope.is_disposed()`
  - `scope.atom(val)` / `scope.atom_with(val, AtomOptions)` (`label`, `key`, `equals`, `on_watched`, `on_unwatched`) -> `Atom<T>` (scope-bound `Copy` generational handle; `NodeId` / `Signal<T>`)
  - `scope.computed(|cx| ...)` / `scope.computed_with(..., ComputedOptions)` (`label`, `equals`, `on_watched`, `on_unwatched`) -> `Computed<T>` (scope-bound `Copy`; `EvalContext` with `cx.peek` / `cx.try_peek`), `scope.projection(initial, |cx, draft| ...)`
  - Graph inspection & export: `scope.inspect_graph() -> Vec<GraphNodeInfo>` (`GraphNodeKind`, `GraphNodeState`, labels, dependencies/subscribers without duplicate `effect()` backing subs, `optimistic_layers`), `scope.to_mermaid()`, `scope.to_dot()`, `format_graph_mermaid(&nodes)`, `format_graph_dot(&nodes)`
  - Auto-tracking effects & watchers: `scope.effect(|cx| ...) -> Subscription` (returns `Option<CleanupFn>`), `scope.split_effect(track, run) -> Subscription`, `scope.watch(sig, cb, WatchOptions) -> Subscription`, `scope.subscribe_selected(sig, selector, listener) -> Subscription`
  - Zero-`Clone` reads: `scope.with(sig, |v| ...)`, `scope.get_rc(sig)`, plus `scope.get(sig)` (`T: Clone`), `scope.try_get(sig) -> Result<T, CoreError>`, `scope.peek(sig)` / `scope.try_peek(sig)`
  - Writes & batching: `scope.set(atom, val)`, `scope.update(atom, |v| ...)`, `scope.batch(|| ...)`, `scope.batch_guard() -> BatchGuard<'_>`, `scope.untracked(|| ...)`
  - Lifecycle & RAII guards (`#[must_use]`): `scope.subscribe(sig, |v| ...) -> Subscription`, `scope.on_watched(sig, ...) -> HookGuard`, `scope.on_unwatched(sig, ...) -> HookGuard`
  - Weak back-references: `scope.downgrade() -> WeakScope`
- **Thread-safe arena (`SyncScope`, `feature = "sync"`, `Send + Sync`):**
  - `SyncScope::new()`, `SyncScope::ssr()`, `SyncScope::with_scheduler(mode, sched)`, `sync.child_scope()`, `sync.on_dispose(f)`, `sync.flush()`, `SyncScoped<T>`, `sync.projection(initial, |cx, draft| ...)`, `sync.dispose(signal) -> bool`, `sync.dispose_id(id) -> bool`, `sync.dispose_scope()`, `sync.is_disposed()`, `sync.downgrade() -> WeakSyncScope`
  - `sync.atom` / `atom_with` (`SyncAtomOptions` with `label`, `key`, `equals`, `on_watched`, `on_unwatched`) -> `SyncAtom<T>` / `SyncSignal<T>`, `sync.computed` / `computed_with` (`SyncComputedOptions` with `label`) -> `SyncComputed<T>` (`SyncEvalContext` with `peek`/`try_peek`), `sync.effect` (`SyncCleanupFn`), `sync.split_effect`, `sync.watch`, `sync.subscribe_selected` -> `SyncSubscription`, `sync.inspect_graph() -> Vec<GraphNodeInfo>`, `sync.to_mermaid()`, `sync.to_dot()`
  - `sync.get`, `sync.try_get`, `sync.peek`, `sync.try_peek`, `sync.get_arc`, `sync.with`, `sync.set`, `sync.update` (optimistic retry), `sync.try_update_once`, `sync.batch`, `sync.batch_guard() -> SyncBatchGuard<'_>`, `sync.subscribe`, `sync.on_watched` / `sync.on_unwatched` -> `SyncHookGuard`, `sync.has_commit_observers()`
  - `SyncAtomOptions::key` assigns a protocol key. Register a `WireCodec` through `register_sync_hydratable` to encode and decode that atom.
  - The arena uses `std::sync::RwLock` for shared concurrent reads and releases locks before equality, replay, encoding and subscriber callbacks; `Drop` cleans up remaining hooks and owners. The `sync` feature requires `std`. The single-threaded `Scope` remains available with `alloc` on embedded targets.
- Both scopes expose arena-backed `owner() -> Owner` / `create_root() -> Owner` (`SyncOwner` on `SyncScope`, identified by `OwnerId`) for lexical ownership trees with `child_root()`, `on_cleanup()`, `catch_error()`, `effect()`, `subscribe()`, and cascading LIFO disposal. `changes(signal)` returns a coalescing `Changes` (`SyncChanges`) snapshot stream. `changed(signal).await` waits once and drops its subscription. Snapshots use `Rc<T>` locally and `Arc<T>` across threads.
- The facade exports `zwire::optics::Lens<S, A>` with borrowed field reads, focused updates, and a subscribable `signal()` (plus `sync_with`, `sync_update`, and `sync_signal` under the `sync` feature for `SyncScope`).
- **Panics in user code (`std`):** a panic in a batch, effect, subscriber, or cleanup never stops the remaining effects and cleanups. The first panic is resumed once the scope is consistent again. If the thread is already unwinding, the original panic is kept and later ones are only reported by the panic hook. `dispose_scope` always completes. Replaced values and removed closures are dropped after internal locks and borrows are released, so destructors may use the scope.
- **Memory:** handles are `Copy`, so a signal you created or were given stays in the arena until you pass it to `dispose`, its `Owner` ends, or its scope is disposed or dropped. This includes `MapStore::len_signal()`, a `MapStore::field(key)` that never had a subscriber, and `Resource::state()`. Everything else is released on its own: a child scope leaves its parent when it is disposed or dropped, a subscription ends with its signal, a long-lived `Owner` forgets resources that ended early, and the internal nodes of a collection go away with its last handle and signal.
- **Errors:** `CoreError::{Cycle, Disposed, TypeMismatch}` (unconditional `core::error::Error`) and `ErrorSource`.

## 9. `zwire-tx`

- **`OptimisticLayer`:** `OptimisticLayer::new(&scope)`, `update(atom, |v| ...)`, `update_raw(id, updater)`, `set_raw(id, val)`, `revert()`, `settle()`, `settle_with(|| ...)`, `try_settle(|| -> Result<R, E>)` (atomic `DropGuard`-backed rollback on both `Err` and panic).
- **`OptimisticGuard` (`#[must_use]`):** RAII wrapper auto-reverting on drop / early `?` return unless explicitly settled.
- **`Draft` (Detached STM):** `Draft::new(&scope)`, `Draft::with_base(&scope, DraftBase::Committed | DraftBase::Effective)`, `is_open()`, `is_closed()`, `get`, `get_rc`, `get_raw`, `with`, `set`, `set_raw`, `update`, `run`, `commit()`, `commit_verified()`, `discard()`.
- `SyncOptimisticLayer` and `SyncOptimisticGuard` rebase pure intents over concurrent authoritative writes. Stage server writes through `layer.settle_with(|staged| staged.set(atom, value))`.
- Types that keep many rows behind one atom join transactions through these hooks. `on_settled(&scope, token, hook)` runs `hook` once no enclosing `settle`, `try_settle`, or draft commit can roll back. `SyncStages::of(&scope).current()` returns the `SyncStage` of the `settle_with` closure the current thread runs, which accepts a `SyncStagedWrite`: its `merge` builds the value to commit from the latest committed one, or reports a conflict.
- `SyncDraft::with_base` selects committed or effective snapshots. `get_arc` shares values, `set` and `update` stage writes, and `commit_verified` validates all read versions and publishes the complete write set under one lock.
- `run_optimistic(&scope, apply, request, commit).await` reverts on cancellation or request failure. `run_sync_optimistic` stages the authoritative response in a `SyncSettlement`.
- **Errors:** `DraftError::{Closed, StmConflict { node }, Core(CoreError)}`.

## 10. `zwire-collections`

- **`Collection<T, K, Cmp, Flt, Sk = NoSortKey>`:** Standalone 2-level Chunked B-Tree (`BLOCK_TARGET = 128`, single-copy slot arena with `NonZeroU64` revision niche — zero `T: Clone` required).
  - Constructors: `Collection::new(get_id, compare)` (using `AcceptAll` filter), `Collection::with_filter(get_id, compare, filter)` (`ItemFilter`), `Collection::with_sort_key(get_id, sort_key)` / `Collection::with_sort_key_and_filter(get_id, sort_key, filter)` (inline `SortKey` strategy: `NoSortKey`, `CachedSortKey`, `BySortKey`)
  - Mutations: `insert`, `upsert`, `upsert_many`, `update_in_place`, `delete`, `clear`, and `replace`, `replace_many`, `take_all`, which hand the displaced rows back to the caller
  - `range(offset, limit)` borrows a sorted window and skips complete blocks. `iter_sorted()` traverses the index. `set_ordering(compare, filter)` installs new predicates and preserves view handles.
  - Queries & incremental views: `get`, `contains_key`, `len`, `indexed_len`, `top_k(k)`, `watch_top_k(k) -> TopKViewId`, `unwatch_top_k(id)`, `sync_view(id)`, `view_items(id)`, `view_mapped(id, f)`
- **`KeyedCollection<T, K, S, IdFn, SkFn, Flt = AcceptAll>`:** `BTreeSet<(S, K, u32)>`-backed incremental collection for pure `Ord + Copy` sort keys with `O(1)` Top-K boundary pruning (`new`, `with_filter`, `from_parts`, `upsert`, `upsert_many`, `replace`, `replace_many`, `take_all`, `delete`, `clear`, `get`, `contains_key`, `len`, `is_empty`, `indexed_len`, `top_k`, `top_k_refs`, `range`, `range_refs`, `watch_top_k`, `unwatch_top_k`, `sync_view`, `view_mapped`, `view_items`, `view_cloned`).

With the facade's `sync` and `collections` features, `SyncReactiveCollection::new(&scope, id, compare)` wraps `RwLock<Collection<Arc<T>, K, ...>>` for `O(log N)` multi-writer updates, filtered queries, `O(1)` Top-K boundary pruning (`top_k_signal(k)`, `top_k_filtered_signal`), `range_signal(offset, limit)`, `len_signal`, `indexed_len_signal`, `get_signal`, `has_signal`, `aggregate_signal`, and `group_by_signal` without full-map cloning (releasing locks before callbacks and `SyncScope` publication). For pure `Ord + Copy` sort keys, `SyncPureReactiveCollection` mirrors `PureReactiveCollection` on `SyncScope` backed directly by `RwLock<KeyedCollection<Arc<T>, K, S, ...>>` (`new`, `with_filter`, `from_parts`, `upsert`, `upsert_many`, `update`, `delete`, `clear`, `get`, `contains_key`, `len`, `is_empty`, `indexed_len`, `get_top_k`, `get_range`, `top_k_signal`, `range_signal`, `get_signal`, `has_signal`, `len_signal`, `indexed_len_signal`, `aggregate_signal`, `group_by_signal`, `subscribe_changes`, `dispose_top_k_signal`, and `SyncCollectionBridgeTarget`).

### Bridge crates (`bridges/`)

- **`zwire-wasm` (`bridges/wasm`):** Wraps a Rust `Scope` in `WireScope` (`WireScope::connect(&scope, peer)`, `WireScope::connect_with_notify(&scope, peer, cb)`, `attach_collection(name, target)`, `snapshot()`, `inspectGraph()` / `inspect_graph`, `setNotify(cb?)` / `set_notify`, `setBatchSink(cb, collections)` / `set_batch_sink`, `applyPatches(json)` / `apply_patches`, `peekPatchBatch()` / `peek_patch_batch`, `dropPatchBatch()` / `drop_patch_batch`, `takePatchBatch()` / `take_patch_batch`, `takeAllPatchBatches()` / `take_all_patch_batches`, `applyCollectionPatches(json)` / `apply_collection_patches`, `takeCollectionPatchBatch()` / `take_collection_patch_batch`, `takeAllCollectionPatchBatches()` / `take_all_collection_patch_batches`, `beginOptimistic()` / `begin_optimistic` -> `WasmOptimisticLayer` (`active()`, `setKey(key, json)` / `set_key`, `updateKey(key, updater)` / `update_key`, `settle()`, `settleWithPatches(json)` / `settle_with_patches`, `revert()`), `beginDraft(effective)` / `begin_draft` -> `WasmDraft` (`open()`, `getKey(key)` / `get_key`, `setKey(key, json)` / `set_key`, `commit(verifyReads)`, `discard()`), `disconnect()`), and `WasmWireSession` (`WasmWireSession::connect_server(&scope, peer)`, `WasmWireSession::connect_with_options(&scope, options)`, `applyFrame(json)` / `apply_frame`, `takeFrame()` / `take_frame`, `takeAllFrames()` / `take_all_frames`, `setFrameSink(cb?)` / `set_frame_sink`, `setNotify(cb?)` / `set_notify`, `handshake()`, `resume()`, `ping()`, `sendSnapshot()` / `send_snapshot`, `state()`, `lastAppliedSeq()` / `last_applied_seq`, `inspectGraph()` / `inspect_graph`, `disconnect()`), connecting to `connectWasm(scope, peer, options?)` and `connectWasmSession(scope, peer, options?)` from `@zwire/core/protocol/wasm`. [React order book example](../examples/wasm-orderbook/README.md)
- **`zwire-serde` (`bridges/serde`):** Optional `no_std + alloc` `serde` bridge exporting `to_wire`, zero-copy borrowed `from_wire<'de>`, `to_wire_json`, `from_wire_json`, `SerdeWire<T>` (`WireCodec`, plus fallible `try_to_wire`), `SerdeWireError`, integer/boolean map keys, and `#[serde(with)]` modules `wire_value`, `state_patch`, `state_patch_batch`, `hydrated_state`, `wire_frame`, `collection_patch`, and `collection_patch_batch` without adding `serde` to the core `zwire` workspace. [Serde bridge guide](../bridges/serde/README.md)

## 11. `zwire-protocol`

- **Zero-dep RFC-8259 JSON Codec:** `WireValue::{Null, Bool, Int(i64), Float(f64), String(String), Array(Vec<WireValue>), Object(BTreeMap<String, WireValue>)}` with deterministic sorted-key `to_json()` and strict `from_json()` (`JsonError`, `WireError`), plus `WireCodec` trait (`bool`, 8–64-bit and pointer-sized signed/unsigned integers, `f32`, `f64`, `String`, `Option<T>`, `Vec<T>`, `BTreeMap<String, T>`, tuples of one to four items, and `WireValue`). Both `i64` and `u64` outside `±(2^53 - 1)` emit decimal strings for lossless JS `BigInt` interop.
- Enable the `derive` feature for `#[derive(WireCodec)]` on structs (named, tuple, unit) and enums with generics, `where` clauses, field `#[cfg(...)]`, and `#[wire(crate = zwire::protocol, rename = "...", default, skip_if_none)]`. Incoming objects must contain each required field, and may contain additional fields.
- **Hydration & Tombstones:** `HydratedState`, `hydratable(&scope, key, initial)`, `register_hydratable`, `delete_keyed(&scope, key)`, `dehydrate(&scope)`, `dehydrate_json(&scope)`, `hydrate(&scope, state)`, `hydrate_json(&scope, json)`, `decode_keyed_wire(&scope, key, &wire)`, `encode_keyed_wire(&scope, id, &val)`, `encode_keyed_wire_ref(&scope, id, val)`.
- `sync_hydratable`, `sync_delete_keyed`, `sync_hydrate`, `sync_hydrate_json`, `sync_dehydrate`, and `sync_dehydrate_json` provide the same wire format on `SyncScope`. A checkpoint captures the committed values of all registered keys in one critical section before running codecs. A deleted key stays out of checkpoints until its atom commits a different value or the key is hydrated.
- `create_thread_sync_bridge(&scope, adapter) -> ThreadSyncBridge` and `create_thread_sync_bridge_with(&scope, adapter, ThreadSyncBridgeOptions)` accept a `ThreadSyncAdapter` and expose `pending_count()` and `flush()`. Writes from each thread coalesce at its outermost batch. The bridge serializes transport calls and rejects superseded revisions and recent duplicate transaction IDs.
- `from_sync_external_source` / `from_sync_external_source_with_eq` (`SyncExternalSource`) poll unwatched snapshots and subscribe when watched. `attach_sync_inspector` (`SyncInspectorHook`, `SyncInspectorGuard`) observes commits, computations, flushes and errors, and `attach_sync_devtools_recorder(&scope, max_events)` (`SyncDevtoolsRecorder`) records bounded `DevtoolsEvent` history. Commit callbacks run on the writer thread and carry per-atom base revisions for ordering.
- **External Sources:** `from_external_source(&scope, source)` / `from_external_source_with_eq` implementing `ExternalSource<T>`.
- **Sync Bridge & Field Deltas:** `create_sync_bridge(&scope, adapter: impl SyncAdapter, SyncBridgeOptions)` -> RAII `SyncBridge` (`pending_count()`, `flush()`, `delete_key()`, `dispose()`); `StatePatch` (`PatchOp::{Set, Delete, Fields}`, `PatchOrigin::{Local, Remote}`, `StatePatch::set`, `StatePatch::delete`, `StatePatch::fields`, `slice_to_json`, `vec_from_json`).
- **Wire Protocol v5 Envelope & Session:** `WIRE_PROTOCOL_VERSION` (`5`), `WireCapability`, `WireErrorCode`, `WireFrame`, `WireMessage`, `negotiate_capabilities`, `ReplayLog`, `ReplayResult`, `HeartbeatStatus`, `WireFrameAdapter`, `OptimisticSettlement`, `SettlementCallbacks`, `WireSessionRole`, `WireSessionState`, `WireSessionOptions`, `WireSession` (`nack`, `nack_with_collections`, etc.), and `create_wire_session(&scope, adapter, options)` supporting capability negotiation, monotonic `seq`/`resume`, `ack`/`nack` optimistic settlement (including corrective `collections` patches and gap detection), heartbeat `ping`/`pong`, tombstones, field deltas, and integrated `CollectionPatch` streaming; under the `sync` feature, `SyncWireFrameAdapter`, `SyncOptimisticSettlement`, `SyncSettlementCallbacks`, `SyncWireSessionOptions`, `SyncWireSession` (`nack`, `nack_with_collections`, etc.), and `create_sync_wire_session(&scope, adapter, options)` provide thread-safe v5 sessions on `SyncScope`.
- **Wire Protocol v5 Authority:** `create_wire_authority(&Scope, WireAuthorityOptions) -> WireAuthority` and, under the `sync` feature, `create_sync_wire_authority(&SyncScope, SyncWireAuthorityOptions) -> SyncWireAuthority` serve any number of clients from one log: `connect(adapter)` / `connect_filtered(adapter, filter)` return a `WirePeer` / `SyncWirePeer` that disconnects on `Drop`, and `on_transaction` receives a `WireTransaction` / `SyncWireTransaction` to `accept()`, `accept_with(write)`, or `reject(code, reason, retryable)`, on any thread in the `Sync` variant. Its `connection_id()` is the one of the `WirePeer` that it came from. While `max_undecided` transactions (8192) of a connection wait for a decision, further ones are refused with `RATE_LIMITED`. Values and rows that do not decode as the type of their key or collection are refused with `INVALID_VALUE` before `on_transaction` sees them. `checkpoint()` returns a `WireCheckpoint` (state, rows, and `WireDecision`s; `to_json` / `from_json`), and the `restore(checkpoint)` option starts another authority from it. Adapters may override `send_shared(&SharedFrame)` to pass on the JSON that is encoded once for all clients. Sessions have `unanswered_count()`, `resend()`, the `on_rejected` option, and `send_optimistic_with_collections` for transactions that also change rows.
- **Collection Incremental Sync:** `CollectionPatchOp::{Upsert, Delete, Clear}`, `CollectionPatch`, `CollectionWireDelta`, `coalesce_collection_deltas`, `CollectionBridgeTarget`, `SyncCollectionBridgeTarget` (under `sync` feature; custom targets can implement `check_patch` with `CollectionPatch::check::<Row, Id>()` to refuse invalid rows), `CollectionSyncAdapter`, `CollectionSyncBridgeOptions`, `CollectionSyncBridge`, `create_collection_sync_bridge`, and (under `sync` feature) `SyncCollectionSyncAdapter`, `SyncCollectionSyncBridgeOptions`, `SyncCollectionSyncBridge`, and `create_sync_collection_sync_bridge`. Patches leave in commit order whichever thread delivers them. A batch goes out as one transaction, unless a later change of another thread has to be sent before the batch ends. In a `SyncWireSession` the rows of a batch can then arrive before its atoms, which follow in the next frame. For an atom, `SyncBridge`, `WireSession`, and their thread-safe counterparts send the latest committed value if there are several, even if they observe the commits in a different order. Bridges that share a collection relay to each other: each one skips only what it applied itself.
- **Inspector & DevTools Recorder:** `attach_inspector(&scope, InspectorHook) -> HookGuard` (`on_write` with `WriteTraceEvent`, `on_compute` with `ComputeTraceEvent`, `on_flush` with `FlushTraceEvent`, `on_error`), `attach_devtools_recorder(&scope, max_events) -> DevtoolsRecorder` (`DevtoolsEvent`, `events()`, `clear_events()`, `dispose()`).

## 12. `zwire` (Umbrella & `ReactiveCollection`)

- **Cargo features:** `default = ["std", "core", "sync", "tx", "collections", "protocol"]`.
  - Pure `no_std + alloc` / `wasm32-unknown-unknown`: `default-features = false, features = ["core", "tx", "collections", "protocol"]`.
- **`ReactiveCollection<T, K>`:** Bridges `zwire-collections` + `zwire-core` via `Scope`'s `_flushHooks` slot, exposing reactive `col.top_k_signal(k)` with 1x/batch coalesced materialization, STM `Draft` compatibility, `subscribe_changes` (`CollectionChange::{Upsert, Delete, Clear}`), and `CollectionBridgeTarget` implementation (with `SyncCollectionBridgeTarget` on `SyncReactiveCollection`).
- `ReactiveCollection` also exposes `get_range`, `range_signal`, `aggregate_signal`, `group_by_signal`, `iter_sorted`, `len_signal`, `indexed_len_signal`, `get_signal`, `has_signal`, and `set_ordering`. Reactive reconfiguration accepts new closure types. Index policy callbacks run against detached values. A competing callback write wins, and `try_upsert`, `try_upsert_many`, or `set_ordering` returns false for the superseded edit.
- `TransactionalCollection::edit(|rows: &mut RowEdit<_, _>| ...)` and `optimistic(&mut layer, |rows| ...)` use an incremental sorted base index + touched-key overlay with full query parity (`clear`, `len`, `is_empty`, `indexed_len`, `contains_key`, `get_top_k`, `get_range`, `top_k_signal`, `range_signal`, `get_signal`, `has_signal`, `len_signal`, `indexed_len_signal`, `aggregate_signal`, `group_by_signal`, `subscribe_changes`, `CollectionBridgeTarget`); under `sync`, `SyncTransactionalCollection` provides the thread-safe counterpart for `SyncScope` and `SyncOptimisticLayer` (implementing `SyncCollectionBridgeTarget`).
  - Edits follow the enclosing transaction. When `settle_with` / `try_settle` (or the `Sync` layer's `settle_with`) fails or panics, the rows, signals, and other layers return to their previous state and nothing is reported to `subscribe_changes`. Rows and atoms that settle together are published together.
  - Edits staged in a `SyncOptimisticLayer::settle_with` closure are visible to that thread through `get`, `len`, and `get_range`; signals and other threads see them once the settlement publishes. If another thread meanwhile changes a row that the closure read through `RowEdit::get`, `update`, or `delete`, the settlement returns `DraftError::StmConflict`. What effects and listeners write while the closure runs commits at once.
  - A `Draft` commits only the rows it edited, so concurrent edits of other rows survive. A draft that calls `clear` replaces the whole collection.
- **Change feeds:** `subscribe_changes` on every reactive collection, `MapStore`, and `SyncMapStore` reports committed changes in commit order, across threads as well, so a replica that applies the feed matches the source. A change made by a listener or effect is delivered after the one being handled. A panicking listener does not stop the others.
  - On `Sync` types a thread that commits while another one is delivering leaves its change to that thread, so a listener can run after the write call has returned, and on a different thread. Once about 64 changes are waiting, or the delivering thread has done its share, the next writer waits for its turn or for room. It waits 100 ms at most, and not again until the listeners have made progress, so a slow or stuck listener does not stop other writers. The backlog is unlimited in that case. A write made inside a listener never waits. Because any writing thread can be the one that delivers, do not hold a lock that a listener needs while writing, even if the listener takes it only for changes of other threads. For the same reason a listener must not wait for something that only one particular writer can do after its write returns, such as receiving from a full channel. Both can deadlock.
- **`PureReactiveCollection<T, K, S, IdFn, SkFn, Flt = AcceptAll>`:** High-frequency reactive collection backed directly by `KeyedCollection` for pure non-reentrant `id`, `sort_key`, and `filter` closures (not transactional, like `ReactiveCollection`: write to it outside of `Draft::run`, since discarding the draft keeps the rows but not the notification of their signals) (`new`, `with_filter`, `from_parts`, `upsert`, `upsert_many`, `update`, `delete`, `clear`, `get`, `contains_key`, `len`, `is_empty`, `indexed_len`, `get_top_k`, `get_range`, `top_k_signal`, `range_signal`, `get_signal`, `has_signal`, `len_signal`, `indexed_len_signal`, `aggregate_signal`, `group_by_signal`, `subscribe_changes`, `dispose_top_k_signal`, and `CollectionBridgeTarget`), releasing internal borrows before notifying `Scope`.
- **Stores, Projections & Protocol Glue (`zwire::store`, `#[derive(ReactiveStore)]` / `#[derive(SyncReactiveStore)]` under `derive` feature):** `#[derive(ReactiveStore)]` and `#[derive(SyncReactiveStore)]` generate per-field `Atom<Field>` / `SyncAtom<Field>` store structs (`new`, `snapshot`, `patch`, supporting generics, `where` clauses, field `#[cfg]`, and `#[store(crate = ...)]`); `MapStore<K, V>` and (under `sync`) `SyncMapStore<K, V>` provide lazy per-key read-only `Signal<Option<V>>` / `SyncSignal<Option<V>>` with `on_unwatched` pruning and `subscribe_changes`; `projection(&scope, initial, |cx, draft| ...)` provides mutable-draft incremental derived signals; `bind_optimistic_layer` and `bind_sync_optimistic_layer` link `OptimisticLayer` / `SyncOptimisticLayer` settlement to v5 `WireSession` / `SyncWireSession` ACK/NACK frames; `apply_map_store_patch` and `apply_sync_map_store_patch` apply `StatePatch` (`set`/`delete`/`fields`) directly to a `MapStore` / `SyncMapStore`.
- **Executor-Agnostic `#![no_std]` Async Resources (`zwire::resource`):** `Resource<T, E, K>`, (under `sync`) `SyncResource<T, E, K>`, and `ResourceState<T, E>` (`Pending`, `Refreshing(T)`, `Ready(T)`, `Error { error, previous }`, `Disposed`) with monotonic generation stale-response rejection (`refetch`, `mutate`, `latest`, `is_pending`, `load`, `drive`).
- **Optional WASM & Serde Bridges (`bridges/wasm`, `bridges/serde`):** `WireScope::connect(&scope, peer)` exposes `snapshot()`, `apply_patches` (`applyPatches`), `take_patch_batch` (`takePatchBatch`), `peek_patch_batch` (`peekPatchBatch`), `drop_patch_batch` (`dropPatchBatch`), and `disconnect()` over `wasm-bindgen`; `zwire-serde` provides `to_wire`, `from_wire`, `to_wire_json`, `from_wire_json`, `SerdeWire` (`try_to_wire`, `try_from_wire`), `SerdeWireError`, and `#[serde(with)]` modules `wire_value`, `state_patch`, `state_patch_batch`, `hydrated_state`, `wire_frame`, `collection_patch`, and `collection_patch_batch` (including `i128`/`u128`).
- **`zwire::prelude::*`:** Ergonomic re-export of all enabled crates' primary types and functions.

---

# Part III — Cross-Language Wire Format & Conformance

## 13. Shared Spec & Conformance (`spec/`)

- [`spec/protocol.md`](../spec/protocol.md) — normative wire format & hydration/sync rules (v4 raw `StatePatch[]` + opt-in v5 framed envelope, tombstones, field deltas, and `CollectionPatch[]`)
- [`spec/wire.schema.json`](../spec/wire.schema.json) — JSON Schema for `HydratedState`, `StatePatch[]`, `CollectionPatch[]`, v5 `WireFrame`, and `conformance.json`
- [`spec/conformance.json`](../spec/conformance.json) — shared v5 test vectors for replay suppression, collection windows, `errorRecoveryDiamond`, shared-seed `differentialFuzz`, v5 frame/capability fixtures, and v5 delta/collection fixtures, executed identically by `ts/tests/conformance.test.ts` (Node V8 + Bun JSC) and `rust/crates/zwire/tests/{conformance,differential_fuzz}.rs`, covering:
  1. `optimisticRebaseCases`
  2. `stmDraftCases` and `stmKeyedDraftCases`
  3. `collectionTopKCases`
  4. `wireFixtures` (`unsignedJson`, `signedJson`, `hydratedJson`, `statePatchesJson`, `nestedEscapedJson`)
  5. `v5Fixtures` (`helloJson`, `welcomeJson`, `resumeJson`, `snapshotJson`, `patchJson`, `ackJson`, `nackJson`, `pingJson`, `pongJson`, `errorJson`, `capabilityNegotiationCases`)
  6. `v5DeltaFixtures` (`deletePatchJson`, `fieldsPatchJson`, `collectionPatchesJson`)
  7. `wireSessionCases` (resume across logs, `ack`/`nack` settlement, retries)
  8. `wireAuthorityCases` (one log for all clients, repeats, refusals, filtered clients)
