# Repository Agent Guidelines

## Git Commit & Pull Request Language Policy

- **Commit messages**: MUST always be written in **English** using Conventional Commits format (`feat:`, `fix:`, `chore:`, `docs:`, `refactor:`, `test:`).
- **Pull request titles and bodies**: MUST always be written in **English**, regardless of chat language.
- Never include Korean or other non-English prose in commit messages, PR titles, or PR bodies.
- **Conflict-free changelog**: User-visible changes add a dedicated fragment file under `changes/<slug>.md` (see [`changes/README.md`](changes/README.md)); never edit `CHANGELOG.md` directly except via `mise run release:changelog` before tagging.

## Repository Map

| Path | Role |
| :--- | :--- |
| `spec/` | Language-neutral wire protocol (`protocol.md`, `wire.schema.json`, `conformance.json`) |
| `ts/packages/core/src/core/` | `@zwire/core` Layer 0 push-pull engine (`scope.ts`, `internal.ts`, `flags.ts`, `types.ts`) |
| `ts/packages/core/src/{tx,collections,protocol,store,optics,resource,devtools}/` | Tree-shakeable `@zwire/core/*` subpaths (compose with `core/` only) |
| `ts/packages/adapters/{react,vue,solid,svelte}/` | Companion `@zwire/*` UI adapter packages (peer-depend on `@zwire/core`; subpaths mirror `@zwire/core/*` subpaths 1:1) |
| `rust/crates/zwire{,-core,-tx,-collections,-protocol,-derive}/` | Zero-dep `#![forbid(unsafe_code)]` `#![no_std]` (`alloc`) Rust 1.100 workspace |
| `bridges/{wasm,serde}/` | Optional dependency-bearing Rust bridge crates (`zwire-wasm` via `wasm-bindgen`, `zwire-serde` via `serde`) |
| `examples/{rust-ts-sync,wasm-orderbook,adapter-orders}/` | Live Rust ↔ TypeScript cross-language sync, React + Rust WASM order book, and Vue / Solid / Svelte order boards |
| `apps/{docs,preview}/`, `tools/deploy/` | Astro Starlight documentation website (`zwire.studiocyf.app`), live example preview site (`preview.zwire.studiocyf.app`), and lockfile-pinned Wrangler deploy tooling |
| `ts/tests/`, `ts/bench/`, `ts/scripts/`, `scripts/` | 37-suite Node/Bun tests, 15-run isolated benchmarks, dist & docs verifiers, monorepo release scripts |

## Core Invariants (Non-Negotiable)

- **Strict 2-Tier Star Topology**: Core (`ts/packages/core/src/core/`, `rust/crates/zwire-core/`) never imports companion subpaths/adapters/crates, and companions never import each other; cross-feature state uses the 5 lazy extension slots (`ts/packages/core/src/core/internal.ts`, `zwire_core::internal`), while UI adapter packages (`ts/packages/adapters/*`) depend only on published `@zwire/core` entry points: an adapter's root entry imports `@zwire/core` alone, and an adapter subpath `@zwire/<fw>/<x>` may additionally import only its mirror `@zwire/core/<x>`.
- **Zero-Global Scopes**: No module-level mutable reactive state; isolate graphs per `ReactiveScope` / `Scope` / `SyncScope`.
- **Re-entrancy & Deadlock Freedom (Rust)**: Release `RefCell` borrows and `MutexGuard` before every user callback; store `WeakScope` / `WeakSyncScope` (never strong clones) in scope-owned closures; zero external runtime dependencies.
- **Cross-Language Parity**: Any change to optimistic rebase, STM drafts, Top-K collection semantics, or wire JSON format must update `spec/conformance.json`, run `mise run sync:spec`, and pass TS, Rust, and `examples/rust-ts-sync` verification.

## Toolchain & Verification

- Pinned runtimes: `mise.toml` (`node 26.14.0`, `bun 1.3.11`, `pnpm 12.19.0`) and `rust/rust-toolchain.toml` (`1.100.0`, Edition 2024).
- Unified task runner (`mise.toml`):
  - `mise run check` (`check:spec`, `check:changelog`, `check:ts`, `check:rust`, `check:bridges`)
  - `mise run build:ts` (`build`, `verify:dist`, `verify:dist:bun`, `verify:dist:runtime`), then `mise run check:docs` and `mise run check:site`
  - `mise run test` (`test:ts`, `test:rust`, `test:bridges`, `test:examples`, `test:adapter-examples`)
- Additional TS bench/bundle checks (`cd ts`): `pnpm run typecheck:bench`, `node ./bench/run_precision_bench.ts --check-bundles`, `bun ./bench/run_precision_bench.ts --check-bundles`.
- Additional Rust packaging check (`cd rust`): `cargo package --offline --workspace` + local-registry test (see `.github/workflows/ci.yml`).

## Progressive-Disclosure Docs (Read Only When Relevant)

- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md): 3-layer star topology, 5 lazy slots, TS & Rust invariants.
- [`docs/RUST-1.100-GUIDELINES.md`](docs/RUST-1.100-GUIDELINES.md): Rust 1.100 patterns, Clippy baseline (`rust/Cargo.toml`, `rust/clippy.toml`), and non-lintable Rust rules.
- [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md) & [`docs/ADR-001-empirical-selection.md`](docs/ADR-001-empirical-selection.md): V8/JSC benchmark methodology and architectural ADRs.
- [`docs/ADR-002-adapter-ergonomics.md`](docs/ADR-002-adapter-ergonomics.md): UI adapter dependency rule (mirror subpaths), hook conventions, and per-flow adapter APIs.
- [`docs/ADR-003-wire-intents.md`](docs/ADR-003-wire-intents.md): Proposed (not implemented) named intents over the wire, for concurrent changes that depend on the present value.
