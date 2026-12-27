# zwire

**Zero-global, zero-dependency transactional reactive state engine for TypeScript (`@zwire/*`) and Rust (`zwire`).**

`zwire` implements a single **2-tier star-topology architecture** across TypeScript and Rust, sharing a language-neutral JSON wire specification ([`spec/protocol.md`](spec/protocol.md)) and cross-language conformance suite ([`spec/conformance.json`](spec/conformance.json)).

---

## Core Capabilities

- **Zero-Global Scoped Push-Pull Graph (`core`):** Per-request isolated scopes (`ReactiveScope` / `Scope` / `SyncScope`), forward-only GC-safe unwatched computeds (`WeakRef`-verified in JS; generational `Copy` arena handles in Rust), 2-phase split `effect()`, `watch()`, optional microtask `scheduler` + `flush()`, lexical `Owner` tree (`createRoot`/`onCleanup`/`catchError` in TS; `Owner`/`SyncOwner` in Rust), `NotReady` sentinel, diamond glitch-freedom, early cutoff, and exception/panic-safe batching.
- **Rebaseable Optimistic Layers + STM Drafts (`tx`):** Overlapping optimistic intents automatically rebase on concurrent authoritative writes (zero lost updates), support surgical single-layer `revert()`, zero-flicker atomic `settle()` / `try_settle()`, and read-set verified STM `Draft`s.
- **Exact Incremental Top-K Collections (`collections`):** 2-level Chunked Sorted Block Index (`BLOCK_TARGET = 128`) with deterministic key tie-breaking and `O(1)` Top-K boundary pruning (`0.51 ms` / `406 KB` build and `0.038 µs/update` on 50k rows in V8; Rust zero-`Clone` `Collection`, `KeyedCollection`, `PureReactiveCollection` at `171.9 ns/op`, and thread-safe `SyncReactiveCollection` / `SyncPureReactiveCollection`).
- **Stores, Optics, Async Resources & DevTools (`store`, `optics`, `resource`, `devtools`):** TS fine-grained `ObjectStore`/`DeepStore`, `createSelector`, `createProjection`, `reconcile`, `AtomMap`/`focus`/`lens`, `NotReady`-aware lazy `resource` + `resolve`, `WeakRef` graph snapshots and an interactive `mountDevtools` timeline; Rust `#[derive(ReactiveStore)]`, `MapStore`/`projection`, `Lens`, and executor-agnostic `#![no_std]` `Resource<T, E>`.
- **Open Wire Protocol & Hydration (`protocol`):** Zero-dep deterministic RFC-8259 JSON hydration (`hydratable`/`dehydrate`/`hydrate` with out-of-order delete-on-consume buffering and lossless 64-bit integer transfer), `ExternalSource`, coalesced echo-safe `SyncBridge`, zero-cost-when-detached `Inspector` hooks, plus optional `zwire-wasm` and `zwire-serde` bridges.

---

## Headline Benchmarks (Apple M1)

15-run isolated medians in TypeScript ([`docs/BENCHMARKS.md`](docs/BENCHMARKS.md)) and Rust 1.100 release benches ([`docs/BENCHMARKS.md#rust-1100-release-benchmarks-engine_bench--collection_churn`](docs/BENCHMARKS.md#rust-1100-release-benchmarks-engine_bench--collection_churn)):

| Runtime / Suite | Scenario | Median |
| :--- | :--- | ---: |
| **TS — V8 (`Node 26`) / JSC (`Bun 1.3`)** | **B1** Single atom R/W | **`42.7 ns/op`** / **`33.1 ns/op`** |
| **TS — V8 (`Node 26`)** | **B9a** 50k Collection Initial Build | **`0.51 ms`** / **`406 KB`** |
| **TS — V8 (`Node 26`)** | **B9b** 50k Random Row Update + Top-50 | **`0.038 µs/upd`** |
| **Rust 1.100 (`engine_bench`)** | **B1** `Scope` atom set + watched computed | **`80.6 ns/op`** |
| **Rust 1.100 (`engine_bench`)** | **B3** `SyncScope` 4-thread concurrent R/W | **`624 ns/op`** |
| **Rust 1.100 (`engine_bench`)** | **B5b** `PureReactiveCollection` 50k upsert + Top-50 | **`171.9 ns/op`** |
| **Rust 1.100 (`engine_bench`)** | **B5c** `SyncPureReactiveCollection` 50k 4T + Top-50 | **`535.7 ns/op`** |

---

## Language & Module Matrix

Both ecosystems share an identical **4-pillar core (`core`, `tx`, `collections`, `protocol`)**, plus focused ecosystem-native extensions and optional bridges:

| Domain | TypeScript (`ts/`) | Rust (`rust/` & `bridges/`) |
| :--- | :--- | :--- |
| **Core Engine** | [`@zwire/core`](ts/packages/core/README.md) | [`zwire-core`](rust/crates/zwire-core/README.md) (`zwire::core`) |
| **Optimistic TX & STM** | `@zwire/core/tx` | [`zwire-tx`](rust/crates/zwire-tx/README.md) (`zwire::tx`) |
| **Incremental Top-K** | `@zwire/core/collections` | [`zwire-collections`](rust/crates/zwire-collections/README.md) (`Collection`, `KeyedCollection`) + `zwire::{ReactiveCollection, PureReactiveCollection, SyncReactiveCollection, SyncPureReactiveCollection}` |
| **Wire Protocol & Hydration** | `@zwire/core/protocol` | [`zwire-protocol`](rust/crates/zwire-protocol/README.md) (`zwire::protocol`) |
| **Stores, Optics & Resources** | `@zwire/core/store` (`ObjectStore`, `DeepStore`, `createSelector`, `createProjection`, `reconcile`), `@zwire/core/optics` (`AtomMap`, `focus`, `lens`), `@zwire/core/resource` (`resource`, `isPending`, `resolve`), `@zwire/core/devtools` | `#[derive(ReactiveStore)]`, `zwire::store` (`MapStore`, `projection`), `zwire::optics` (`Lens`), `zwire::resource` (`#![no_std]` `Resource<T, E>`) |
| **Umbrella Facade** | `@zwire/core` (tree-shakeable ESM subpaths) | [`zwire`](rust/crates/zwire/README.md) (feature-gated facade) |
| **UI Adapters / Optional Bridges** | [`@zwire/react`](ts/packages/adapters/react/README.md), [`@zwire/vue`](ts/packages/adapters/vue/README.md), [`@zwire/solid`](ts/packages/adapters/solid/README.md), [`@zwire/svelte`](ts/packages/adapters/svelte/README.md) | Multi-threaded `SyncScope` (`Send + Sync`), `#![forbid(unsafe_code)]`, `#![no_std]` (`alloc` + `wasm32`), optional [`zwire-wasm`](bridges/wasm/) & [`zwire-serde`](bridges/serde/) bridges |

---

## Quick Start

### TypeScript (`npm install @zwire/core`)

```ts
import { atom, batch, computed } from '@zwire/core';
import { createOptimisticLayer } from '@zwire/core/tx';

const balance = atom(1000);
const display = computed(() => `$${balance.get()}`);

const hold = createOptimisticLayer();
hold.update(balance, (b) => b - 150); // UI: $850

// Concurrent authoritative server push -> active optimistic layers auto-rebase!
batch(() => balance.set(1500)); // UI: $1350
hold.settle(() => balance.set(1350)); // zero-flicker atomic settle
console.log(display.get()); // "$1350"
```

Full TypeScript guide, UI framework adapters, and V8/JSC benchmarks: **[`ts/packages/core/README.md`](ts/packages/core/README.md)**.

### Rust (`cargo add zwire`)

```rust
use zwire::prelude::*;

let scope = Scope::new();
let balance = scope.atom(1_000_i64);
let display = scope.computed(move |cx| format!("${}", cx.get(balance)));

let mut hold = OptimisticLayer::new(&scope);
hold.update(balance, |b| b - 150); // UI: $850

// Concurrent authoritative server push -> active optimistic layers auto-rebase!
scope.set(balance, 1_500);
assert_eq!(scope.get(display), "$1350");

hold.settle_with(|| scope.set(balance, 1_350)); // zero-flicker atomic settle
```

Full Rust workspace guide, `no_std`/`wasm32` flags, and `SyncScope` docs: **[`rust/crates/zwire/README.md`](rust/crates/zwire/README.md)**.

### Live Cross-Language Sync Demo

See **[`examples/rust-ts-sync/`](examples/rust-ts-sync/README.md)** for a zero-dependency executable demo running a Rust `zwire` server (`ReactiveCollection` + `dehydrate_json` + `SyncBridge`) live against a TypeScript `@zwire/core` client (`hydrate` + `OptimisticLayer` auto-rebase + `BigInt` 64-bit sequence numbers):

```bash
mise run test:examples
```

---

## Repository Layout

```text
zwire/
├── spec/          # Language-neutral wire protocol, JSON Schema, and conformance.json
├── ts/            # TypeScript workspace (packages/core, packages/adapters/*, tests/, bench/)
├── rust/          # Rust 1.100 workspace (engine, collections, transactions, protocol, derive macro and facade)
├── bridges/wasm/  # Optional wasm-bindgen connection for a Rust scope
├── bridges/serde/ # Optional no_std serde serialization bridge for WireValue and StatePatch
├── apps/docs/     # Astro Starlight documentation website (zwire.studiocyf.app)
├── apps/preview/  # Live example preview site (preview.zwire.studiocyf.app)
├── tools/deploy/  # Lockfile-pinned Wrangler tooling for Cloudflare Workers deployment
├── examples/      # Native Rust/TS sync, React/WASM order book, and Vue/Solid/Svelte order boards
├── docs/          # Architecture, guides, API reference, benchmarks, Rust guidelines, releasing
├── changes/       # Conflict-free changelog fragments
├── scripts/       # Monorepo-wide sync-spec, changelog, version-bump, and OIDC publishers
└── mise.toml      # Pinned runtimes and unified task runner
```

## Documentation

- **[Documentation Website](https://zwire.studiocyf.app)** ([live example previews](https://preview.zwire.studiocyf.app)) — guides, interactive demos, API reference, and LLM-ready `/llms.txt` / `/*.md` endpoints
- **[Why zwire](docs/why-zwire.md)** — design goals, honest trade-offs, and automated verification guarantees
- [React + Rust WASM order book](examples/wasm-orderbook/README.md) — reserve funds, apply a Rust update and inspect the optimistic rebase in the DevTools graph and timeline.
- [Order board in Vue, Solid and Svelte](examples/adapter-orders/README.md) — per-scope state, hydration, optimistic actions, Top-K lists and a lazy resource through each adapter.
- **[ADR-002: Adapter Ergonomics](docs/ADR-002-adapter-ergonomics.md)** — adapter dependency rule, hook conventions and per-flow APIs
- **[ADR-003: Wire Intents](docs/ADR-003-wire-intents.md)** — proposal: send intents instead of values, so that concurrent changes add up
- **[Architecture Specification](docs/ARCHITECTURE.md)** — 3-layer star topology, 5 lazy slots, TS & Rust invariants
- **[Complete API Reference](docs/API.md)** — the `@zwire/core` subpaths, 4 UI adapters, and the `zwire*` Rust crates
- **[Wire Protocol Specification](spec/protocol.md)** — canonical JSON rules, `i64`/`u64` boundaries, hydration, and `StatePatch`
- **[Server & Edge Wire v5 Patterns](docs/guides/server-and-edge-sync.md)** — Rust `axum` WebSockets, Cloudflare Durable Objects, and SSE + HTTP command split recipes
- **[Cross-Engine Benchmarks](docs/BENCHMARKS.md)** — 15-run isolated V8 (`Node v26`) & JSC (`Bun 1.3`) measurements
- **[Rust 1.100 Guidelines](docs/RUST-1.100-GUIDELINES.md)** — Clippy baseline, `no_std`, and concurrency patterns
- **[Releasing Guide](docs/RELEASING.md)** — OIDC Trusted Publishing for npm and crates.io

---

## Development

Runtime versions (`node 26.14.0`, `bun 1.3.11`, `pnpm 12.19.0`) are pinned in [`mise.toml`](mise.toml) and Rust `1.100.0` (Edition 2024) in [`rust/rust-toolchain.toml`](rust/rust-toolchain.toml).

```bash
mise install
pnpm install

mise run check          # spec + changelog + TS (oxfmt/oxlint/tsrs) + Rust (fmt/clippy/doc/wasm32)
mise run build:ts       # build ESM/.d.ts + tsrs/tsc declaration parity + runtime smoke
mise run check:site     # generate, typecheck, test, and build the Astro Starlight docs site
mise run test           # TS (Node + Bun) + Rust (unit/integration/conformance/doc) + examples
```

## License

[MIT](LICENSE)
