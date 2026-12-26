# `@zwire/core` Cross-Engine Precision Benchmark Report (V8 + JavaScriptCore)

* **Baseline:** Real `@tanstack/store@0.11.3` (`tanstack-atom` direct `createAtom`/`batch` ceiling & `tanstack-store` idiomatic `createStore`/`Store`)
* **Hardware:** Apple M1 (`darwin/arm64`)
* **Engines Tested:**
  * **V8:** Node.js `v26.14.0` (V8 `14.6.202.34-node.58`), `node --expose-gc` -> [ts/bench/results_v8.json](../ts/bench/results_v8.json)
  * **JavaScriptCore (JSC):** Bun `1.3.11`, `bun:jsc` `heapStats()` -> [ts/bench/results_jsc.json](../ts/bench/results_jsc.json)
* **Methodology:** 4-mode subprocess isolation per target (`--worker-correctness`, `--worker-memory`, `--worker-bench`, `--worker-bundles`), >=200ms JIT warmup, **15 measured runs** reporting `median`, `p95`, and `IQR`, popped-frame heap sampling (preventing V8 Ignition loop-register retention bias), and virtual `Rolldown` (`rolldown@1.4.0`, `treeshake: true, format: 'esm', minify: true, comments: false`) + `zlib.gzipSync(..., { level: 9 })`.

---

## 1. Correctness & GC Regression Gates (15 Checks, Identical on V8 & JSC)

| Gate | Description | `@zwire/core` | `tanstack-atom` | `tanstack-store` |
| :--- | :--- | :---: | :---: | :---: |
| G1 | Basic & Diamond Glitch-Free | **PASS** | PASS | PASS |
| G2 | Multi-level Early Cutoff | **PASS** | PASS | PASS |
| G3 | Dynamic Dependency Switching | **PASS** | PASS | PASS |
| G4 | `atom.set(undefined)` Safety | **PASS** | **FAIL** *(ignored)* | **FAIL** *(ignored)* |
| G5 | Flush Exception Queue Recovery | **PASS** | **FAIL** *(poisoned)* | **FAIL** *(poisoned)* |
| G6 | SSR Multi-Scope Isolation | **PASS** | **FAIL** *(global leak)* | **FAIL** *(global leak)* |
| G7 | ObjectStore 100-Field Fan-out | **PASS** *(1 eval)* | PASS *(100 evals)* | PASS *(100 evals)* |
| G8 | Optimistic Rebase + STM Verify | **PASS** | N/A | N/A |
| G9 | 5,000-Row Collection Accuracy | **PASS** | PASS | PASS |
| G10 | 3-Hop Computed Unsub GC (`WeakRef`) | **PASS** | PASS | PASS |
| G11 | Unwatched Computed GC (`WeakRef`) | **PASS** *(0 leaked subs)* | **FAIL** *(0/64, 65 leaks)* | **FAIL** *(0/64, 65 leaks)* |
| G12 | Nested `C1->a->C2(a)->a` Edge Dedup | **PASS** *(2 / 21 links)* | **FAIL** *(3 / 40 links)* | **FAIL** *(3 / 40 links)* |
| G13 | ObjectStore `setKey()`+`get()` Immutability | **PASS** | PASS | PASS |
| G14 | Optics `subscribe(focus(...))` | **PASS** | N/A | N/A |
| G15 | Sparse 5/1,000 Lazy Key Allocation | **PASS** *(<= 5 atoms)* | N/A | N/A |

---

## 2. Full Performance & Memory Matrix (15-Run Medians, Lower = Better)

### 2.1 Node.js v26.14.0 (V8)

| Scenario | `@zwire/core` | `tanstack-atom` | `tanstack-store` | `@zwire/core` vs `tanstack-atom` / `Store` |
| :--- | ---: | ---: | ---: | :--- |
| **B1** Single R/W (`ns/op`) | **42.71** | 49.32 | 45.86 | **1.15x** / **1.07x** |
| **B2a** 1k-field `set()` rot (`µs/op`) | **81.57** | 168.78 | 166.78 | **2.07x** / **2.04x** *(1 vs 1k evals)* |
| **B2b** 1k-field `setKey()` rot (`ns/op`) | **590.7** | 164,726 | 166,102 | **279x** / **281x** |
| **B2b-16** `setKey()` + `get()` 16:1 (`ns/op`) | **691.2** | 169,035 | 177,825 | **245x** / **257x** |
| **B2b-1** `setKey()` + `get()` 1:1 (`ns/op`) | **2,002.9** | 167,133 | 164,078 | **83.4x** / **81.9x** |
| **B2c-map** 1k `AtomMap` rot (`ns/op`) | **59.71** | 88.62 | 96.3 | **1.48x** / **1.61x** |
| **B2c-arr** 1k Decomposed Array (`ns/op`) | **25.85** | 74.58 | 78.2 | **2.89x** / **3.03x** |
| **B3a** Diamond-50 Propagate (`µs/op`) | 4.58 | **4.16** | 4.53 | 0.91x / 0.99x |
| **B3b** Diamond-50 Cutoff (`ns/op`) | **1,249.0** | 1,512.9 | 1,601.5 | **1.21x** / **1.28x** |
| **B3c** Unwatched + 50k Unrel (`ns/op`) | **27.16** *(0 leaks)* | 28.75 *(leaks)* | 40.65 *(leaks)* | **1.06x** / **1.50x** |
| **B4** Dynamic Dep Flip (`ns/op`) | **136.78** | 151.15 | 173.34 | **1.11x** / **1.27x** |
| **B5** 10k Sub Churn (`ns/op`) | **44.09** | 107.61 | 122.25 | **2.44x** / **2.77x** |
| **B6** Batch 1k Writes (`µs/batch`) | **10.67** | 31.34 | 40.55 | **2.94x** / **3.80x** |
| **B7** Optimistic Rebase (`µs/cycle`) | **0.396** | N/A | N/A | Unique capability *(2.53M cycles/s)* |
| **B8** SSR 500 Scopes (`ms`) | **2.019** | N/A | N/A | Unique capability *(4.04 µs/scope)* |
| **B9a** 50k Col Initial Build (`ms` / `KB`) | **0.506 ms** / 406 KB | 2.01 ms / **395 KB** | 2.01 ms / 395 KB | **3.97x faster build** *(Lazy Sorted-Frontier + Dense-ID)* |
| **B9b** 50k Rand Row Update (`µs/upd`) | **0.038** | 2,030.6 | 2,059.2 | **53,438x** / **54,191x** |
| **B10** Popped-Frame Heap (`B/pair`) | **369.1** | 1,242.0 | 1,578.3 | **3.36x** / **4.28x** less RAM |

### 2.2 Bun 1.3.11 (JavaScriptCore / Safari Engine)

| Scenario | `@zwire/core` | `tanstack-atom` | `tanstack-store` | `@zwire/core` vs `tanstack-atom` / `Store` |
| :--- | ---: | ---: | ---: | :--- |
| **B1** Single R/W (`ns/op`) | **33.12** | 54.80 | 60.29 | **1.65x** / **1.82x** |
| **B2a** 1k-field `set()` rot (`µs/op`) | **69.66** | 122.51 | 118.95 | **1.76x** / **1.71x** *(1 vs 1k evals)* |
| **B2b** 1k-field `setKey()` rot (`ns/op`) | **150.5** | 115,824 | 123,412 | **769x** / **820x** |
| **B2b-16** `setKey()` + `get()` 16:1 (`ns/op`) | **2,527.8** | 118,096 | 126,028 | **46.7x** / **49.9x** |
| **B2b-1** `setKey()` + `get()` 1:1 (`ns/op`) | **35,147** | 117,042 | 126,396 | **3.33x** / **3.60x** |
| **B2c-map** 1k `AtomMap` rot (`ns/op`) | **39.39** | 70.03 | 95.5 | **1.78x** / **2.42x** |
| **B2c-arr** 1k Decomposed Array (`ns/op`) | **24.24** | 55.76 | 76.8 | **2.30x** / **3.17x** |
| **B3a** Diamond-50 Propagate (`µs/op`) | **3.82** | 4.02 | 4.09 | **1.05x** / **1.07x** |
| **B3b** Diamond-50 Cutoff (`ns/op`) | **1,170.1** | 1,502.5 | 1,521.9 | **1.28x** / **1.30x** |
| **B3c** Unwatched + 50k Unrel (`ns/op`) | **17.49** *(0 leaks)* | 43.02 *(leaks)* | 67.61 *(leaks)* | **2.46x** / **3.87x** |
| **B4** Dynamic Dep Flip (`ns/op`) | **100.81** | 161.14 | 194.65 | **1.60x** / **1.93x** |
| **B5** 10k Sub Churn (`ns/op`) | **35.58** | 132.15 | 245.42 | **3.71x** / **6.90x** |
| **B6** Batch 1k Writes (`µs/batch`) | **10.08** | 22.44 | 40.79 | **2.23x** / **4.05x** |
| **B7** Optimistic Rebase (`µs/cycle`) | **0.335** | N/A | N/A | Unique capability *(2.99M cycles/s)* |
| **B8** SSR 500 Scopes (`ms`) | **2.268** | N/A | N/A | Unique capability *(4.54 µs/scope)* |
| **B9a** 50k Col Initial Build (`ms` / `KB`) | **0.421 ms** / 407 KB | 1.79 ms / **394 KB** | 1.82 ms / 395 KB | **4.25x faster build** *(Lazy Sorted-Frontier + Dense-ID)* |
| **B9b** 50k Rand Row Update (`µs/upd`) | **0.042** | 1,866.0 | 1,998.4 | **44,428x** / **47,580x** |
| **B10** Popped-Frame Heap (`B/pair`) | **368** | 1,120 | 1,648 | **3.04x** / **4.48x** less RAM |

### 2.3 Unwatched Reads Over Several Atoms (`B3d`)

Every computed in an SSR scope is unwatched. Reading one again used to compare the version of each of its atoms; now one comparison with the scope's change count is enough ([ADR-001, section 7](ADR-001-empirical-selection.md)).

| Read of an unwatched computed (`ns`) | V8 before | V8 after | JSC before | JSC after |
| :--- | ---: | ---: | ---: | ---: |
| 16 atoms, repeated | 67.4 | **3.5** | 35.3 | **2.5** |
| 256 atoms, repeated | 1,018 | **3.5** | 748 | **2.5** |
| 16 atoms, an unrelated write before every read | 61.5 | **28.2** | 44.8 | **41.0** |
| 256 atoms, an unrelated write before every read | 852 | **348** | 612 | **422** |

Measured apart from the matrix above: best of 7 processes per version, run alternately on an Apple M1 that was busy with other work, so these are minimums and not medians. The matrix in 2.1 and 2.2 predates this change and was not measured again for the same reason. In the same comparison `B1`, `B3a`, `B3b`, `B4` and `B8` stayed within noise, `B6` became about 3% slower, and `B5` about 11% on V8, most of it from earlier fixes. In the full suite `B3d` takes about 5.7 ns on V8, against 2.5 ns for `@tanstack/store`, which subscribes such computeds to their atoms and leaks them (gate G11).

---

## 3. Tree-Shaken Bundle Matrix (`Rolldown --minify` + `gzip` Level 9)

Run `node ./bench/run_precision_bench.ts --check-bundles` or the same command with Bun from `ts/`. Both runtimes enforce the following gzip budgets. The named collection probe covers the original factory. The full collection probe includes range queries and incremental transactional edits.

Adapter subpaths (`@zwire/<fw>/tx`, `/collections`, `/resource`, `/protocol`) import the core subpath they mirror, so their delta is measured over core plus that subpath.

| Entrypoint | Minified (B) | Gzip (B) | Core + subpath (B gz) | Delta (B gz) | Budget (B gz) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `@tanstack/store { createAtom, batch }` | 3,718 | 1,484 | — | — | — |
| `@tanstack/store { createStore, createAtom, batch }` | 4,270 | 1,631 | — | — | — |
| `@tanstack/store (export *)` | 6,885 | 2,344 | — | — | — |
| `@zwire/core { atom, batch }` | 7,675 | 2,892 | — | — | 3,150 standalone |
| `@zwire/core { atom, computed, subscribe, batch }` | 12,808 | 4,714 | — | — | 4,750 standalone |
| `@zwire/core (export *)` | 19,656 | 6,894 | — | — | 6,950 standalone |
| `@zwire/core/tx` | 24,029 | 8,401 | 10,909 | +4,015 | 4,500 delta |
| `@zwire/core/collections { createCollection }` | 21,273 | 7,185 | 10,876 | +3,982 | 4,500 delta |
| `@zwire/core/collections (export *)` | 34,939 | 11,471 | 13,887 | +6,993 | 7,000 delta |
| `@zwire/core/protocol { hydratable, dehydrate, hydrate }` | 9,793 | 3,646 | 7,621 | +727 | 1,500 delta |
| `@zwire/core/protocol { createSyncBridge }` | 15,200 | 5,696 | 9,696 | +2,802 | 3,500 delta |
| `@zwire/core/protocol (export *)` | 47,297 | 15,836 | 19,222 | +12,328 | 12,400 delta |
| `@zwire/core/protocol/authority` | 31,744 | 10,739 | 14,710 | +7,816 | 8,000 delta |
| `@zwire/core/store { createObjectStore }` | 21,020 | 7,389 | 9,544 | +2,650 | 3,500 delta |
| `@zwire/core/store { createDeepStore }` | 21,205 | 7,386 | 9,522 | +2,628 | 3,500 delta |
| `@zwire/core/optics` | 19,582 | 6,916 | 9,346 | +2,452 | 2,500 delta |
| `@zwire/react` | 8,148 | 3,201 | 7,986 | +1,092 | 1,500 delta |
| `@zwire/vue` | 7,106 | 2,934 | 7,733 | +839 | 1,500 delta |
| `@zwire/solid` | 6,423 | 2,629 | 7,444 | +550 | 1,500 delta |
| `@zwire/svelte` | 6,753 | 2,704 | 7,502 | +608 | 1,500 delta |
| `@zwire/react/tx` | 29,136 | 10,194 | 12,263 | +1,354 | 1,500 delta |
| `@zwire/vue/tx` | 29,032 | 10,138 | 12,208 | +1,299 | 1,500 delta |
| `@zwire/solid/tx` | 28,819 | 10,065 | 12,136 | +1,227 | 1,500 delta |
| `@zwire/svelte/tx` | 29,004 | 10,112 | 12,180 | +1,271 | 1,500 delta |
| `@zwire/react/collections` | 11,245 | 4,302 | 14,162 | +275 | 800 delta |
| `@zwire/vue/collections` | 11,743 | 4,522 | 14,358 | +471 | 800 delta |
| `@zwire/solid/collections` | 11,425 | 4,401 | 14,233 | +346 | 800 delta |
| `@zwire/svelte/collections` | 11,564 | 4,450 | 14,295 | +408 | 800 delta |
| `@zwire/react/resource` | 5,071 | 2,138 | 8,442 | +278 | 650 delta |
| `@zwire/vue/resource` | 6,023 | 2,404 | 8,704 | +540 | 650 delta |
| `@zwire/solid/resource` | 5,500 | 2,279 | 8,577 | +413 | 650 delta |
| `@zwire/svelte/resource` | 5,973 | 2,451 | 8,767 | +603 | 650 delta |
| `@zwire/react/protocol` | 39,119 | 13,470 | 20,142 | +920 | 1,200 delta |
| `@zwire/vue/protocol` | 38,318 | 13,443 | 20,094 | +872 | 1,200 delta |
| `@zwire/solid/protocol` | 38,480 | 13,342 | 19,976 | +754 | 1,200 delta |
| `@zwire/svelte/protocol` | 45,327 | 15,557 | 20,055 | +833 | 1,200 delta |
| `@zwire/react/devtools` | 35,893 | 13,321 | 15,985 | +270 | 700 delta |
| `@zwire/vue/devtools` | 36,039 | 13,429 | 16,106 | +391 | 700 delta |
| `@zwire/solid/devtools` | 35,795 | 13,301 | 15,972 | +257 | 700 delta |
| `@zwire/svelte/devtools` | 38,164 | 14,162 | 16,035 | +320 | 700 delta |

The budget of `@zwire/core/protocol (export *)` rose from 10,900 B to 12,400 B with the exactly-once retries of wire sessions (keeping unanswered writes, showing them on top of older commits, and rebasing the lost ones). Only `createWireSession` contains them; the hydration and `createSyncBridge` bundles did not grow. The authority is an entry point of its own, because browsers do not need it.

### Server fan-out (`createWireAuthority`)

Run `node ./bench/wire_fanout_bench.ts` from `ts/`. It compares an authority with one server session per client on a shared `ReplayLog`. CPU time of the process per commit, best of 9 rounds, every frame encoded, Node 26.14.0 on an 8-core Apple Silicon machine under other load:

| Clients | Server | Log entries per commit | Frames per commit | CPU per commit |
| ---: | :--- | ---: | ---: | ---: |
| 1 | session per client | 1 | 1 | 3.81 µs |
| 1 | `createWireAuthority` | 1 | 1 | 3.99 µs |
| 50 | session per client | 50 | 50 | 242 µs |
| 50 | `createWireAuthority` | 1 | 50 | 3.87 µs |
| 1,000 | session per client | 1,000 | 1,000 | 6,640 µs |
| 1,000 | `createWireAuthority` | 1 | 1,000 | 22.5 µs |

The remaining growth is one call of the transport per client. A session per client also needs a shared log to be numbered consistently, which it is not here: each client sees gaps and asks for a replay, which the table does not include. In Rust the same comparison gives 181 µs against 2.8 µs for 50 clients of a `SyncScope`, and 3,739 µs against 15.0 µs for 1,000.

---

## 4. Honest Trade-Offs & Rust Release Benchmarks

1. **Bundle Size Floor vs `@tanstack/store`:** With free-function-only `ReactiveScope` tree-shaking, `@zwire/core` scales from **`2.87 KB` gz** (`{ atom, batch }`) and **`4.28 KB` gz** (`{ atom, computed, subscribe, batch }`) to **`6.12 KB` gz** (`export *`), compared to `@tanstack/store` (`1.45 KB` gz minimal / `2.29 KB` gz full). That footprint buys zero-global SSR scopes with `disposeScope()`, monomorphic core fast paths, 2-phase split `effect()`, `watch()`, optional microtask `scheduler` + `flush()`, lexical `Owner` tree (`createRoot`/`onCleanup`/`catchError`), `NotReady` sentinel, `shallowEqual`, `WeakRef`-verified GC-safe unwatched computeds, cycle detection, zero-try exception-safe flush recovery, `undefined`-safe equality, nested duplicate-link prevention, TC39 `onWatched`/`onUnwatched` hooks with activation rollback, and 5 extension slots.
2. **V8 Deep Diamond Full Propagation (`B3a`):** `@zwire/core` sweeps JSC (`3.82 µs` vs `4.02–4.09 µs`) and V8 `B1`/`B3b`, while on V8 `B3a` is `4.58 µs` vs `4.16–4.53 µs` due to per-evaluation cycle-stamped edge dedup (`_m`) that fixes Gate 12 (where `@tanstack/store` fails with duplicate edges).
3. **JSC Dictionary Spread on 1:1 Whole-Object Snapshots (`B2b-1`):** Calling whole-object `store.get()` after every single `setKey()` on a 1,000-key dictionary object incurs JSC's `{ ...obj }` spread cost (`35.1 µs` vs `2.00 µs` on V8, though still `3.3x–3.6x` faster than TanStack). All 4 UI adapters route `useSelector` through duck-typed `FieldSubscribable` (`subscribeField`) to avoid whole-object snapshots completely.

### Rust 1.100 Release Benchmarks (`engine_bench` & `collection_churn`)

Run `cargo bench --bench engine_bench` and `cargo bench -p zwire-collections --bench collection_churn` from `rust/`:

| Benchmark | Workload | Latency (Apple M1, Rust 1.100 release) |
| :--- | :--- | ---: |
| **B1** | `Scope` atom set + watched computed | **`80.6 ns/op`** |
| **B2a** | `Scope` 50-layer diamond propagate (150 computeds, see below) | **`8,341.4 ns/op`** |
| **B2b** | `Scope` 50-layer diamond early cutoff (150 computeds) | **`2,273.4 ns/op`** |
| **B3** | `SyncScope` 4-thread concurrent R/W (`RwLock`) | **`623.9 ns/op`** |
| **B4** | `OptimisticLayer` rebase + revert + settle | **`1,003.7 ns/op`** |
| **B5** | `ReactiveCollection` 50k upsert + Top-50 (re-entrant safe) | **`600.4 ns/op`** |
| **B5b** | `PureReactiveCollection` (`KeyedCollection` `BTreeSet`, 50k + Top-50) | **`171.9 ns/op`** |
| **B5c** | `SyncPureReactiveCollection` (`RwLock<KeyedCollection>`, 50k 4-thread + Top-50) | **`535.7 ns/op`** |
| **B6** | `WireValue` JSON parse + serialize | **`661.0 ns/op`** |

`B2a` and `B2b` build 50 layers of a pair and its join and evaluate 150 computeds per write. The TypeScript `B3a` and `B3b` evaluate 100, so those pairs of numbers must not be compared. `B2c` and `B2d` build the TypeScript graph.

The table above predates the changes measured below and was not taken again. This one compares commit `e05c863` with the current code in the same benchmark binary: the minimum of 9 processes per version, run alternately on an Apple M1 that was busy with other work (load average 8 to 10) and ran about a third slower than for the table above. Read the ratios, not the absolute times.

| Benchmark | Workload | Before (`ns/op`) | After (`ns/op`) |
| :--- | :--- | ---: | ---: |
| **B2c** | `Scope` graph of the TypeScript `B3a` (100 computeds), propagate | 9,266 | 9,016 |
| **B2d** | `Scope` graph of the TypeScript `B3b` (100 computeds), early cutoff | 2,248 | 2,281 |
| **B5** | `ReactiveCollection` 50k upsert + Top-50 | 651 | **413** |
| **B7a** | `Scope` unwatched 50 layers over 2 atoms, re-read | 2,636 | **12.6** |
| **B7b** | `Scope` same, unrelated write before every read | 2,661 | **2,096** |
| **B7c** | `Scope` same, write to one of the 2 atoms before every read | 226,761 | **10,494** |
| **B7d** | `SyncScope` unwatched 50 layers over 2 atoms, re-read | 30,703 | **22.4** |
| **B7e** | `SyncScope` same, unrelated write before every read | 30,018 | **16,622** |
| **B7f** | `SyncScope` same, write to one of the 2 atoms before every read | 1,615,432 | **31,202** |
| **B8** | `SyncScope` write, watched computed over 256 atoms | 58,660 | **24,750** |
| **B9a** | `PureReactiveCollection` upsert, 1,000 other rows watched by `get_signal` | 148,317 | **337** |
| **B9b** | `SyncReactiveCollection` upsert, 1,000 other rows watched by `get_signal` | 413,880 | **173** |
| **B10** | Replace one of 5,000 child owners | 2,841 | **43.6** |
| **B11** | `OptimisticLayer::settle_with` writing 1,000 atoms | 314,475 | **205,759** |
| **B12** | One `Draft` with 1,000 separate `TransactionalCollection` edits | 5,552,614 | **345,211** |

`B1`, `B2a`, `B2b`, `B5b` and `B6` stayed within the noise of that machine, and so did the multi-threaded `B3` and `B5c`, whose times varied by up to a factor of two between runs. `B4` executes about 4% more instructions than before. `get_signal` of `TransactionalCollection` and `SyncTransactionalCollection` still checks every watched row on each edit.

In `collection_churn` (200,000 deterministic rank changes across 100k / 1M rows, 5-round medians): `Collection` chunks took `80 ms` / `223 ms`, `Collection::with_sort_key` took `68 ms` / `157 ms`, `KeyedCollection` (`BTreeSet<(S, K, u32)>`) took **`59 ms` / `158 ms`** (min `56 ms` / `140 ms`), vs raw `BTreeMap + BTreeSet` `57 ms` / `113 ms`.
