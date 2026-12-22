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
| `@zwire/core { atom, computed, subscribe, batch }` | 12,657 | 4,667 | — | — | 4,700 standalone |
| `@zwire/core (export *)` | 19,504 | 6,847 | — | — | 6,900 standalone |
| `@zwire/core/tx` | 23,861 | 8,341 | 10,852 | +4,005 | 4,500 delta |
| `@zwire/core/collections { createCollection }` | 21,248 | 7,176 | 10,822 | +3,975 | 4,500 delta |
| `@zwire/core/collections (export *)` | 34,761 | 11,413 | 13,829 | +6,982 | 7,000 delta |
| `@zwire/core/protocol { hydratable, dehydrate, hydrate }` | 9,775 | 3,634 | 7,564 | +717 | 1,500 delta |
| `@zwire/core/protocol { createSyncBridge }` | 14,671 | 5,544 | 9,497 | +2,650 | 3,500 delta |
| `@zwire/core/protocol (export *)` | 42,146 | 14,084 | 17,476 | +10,629 | 10,750 delta |
| `@zwire/core/store { createObjectStore }` | 20,868 | 7,350 | 9,504 | +2,657 | 3,500 delta |
| `@zwire/core/store { createDeepStore }` | 21,053 | 7,341 | 9,468 | +2,621 | 3,500 delta |
| `@zwire/core/optics` | 19,431 | 6,874 | 9,295 | +2,448 | 2,500 delta |
| `@zwire/react` | 8,148 | 3,201 | 7,925 | +1,078 | 1,500 delta |
| `@zwire/vue` | 7,106 | 2,934 | 7,672 | +825 | 1,500 delta |
| `@zwire/solid` | 6,423 | 2,629 | 7,388 | +541 | 1,500 delta |
| `@zwire/svelte` | 6,753 | 2,704 | 7,455 | +608 | 1,500 delta |
| `@zwire/react/tx` | 28,968 | 10,125 | 12,192 | +1,340 | 1,500 delta |
| `@zwire/vue/tx` | 28,864 | 10,073 | 12,144 | +1,292 | 1,500 delta |
| `@zwire/solid/tx` | 28,651 | 10,003 | 12,068 | +1,216 | 1,500 delta |
| `@zwire/svelte/tx` | 28,836 | 10,048 | 12,117 | +1,265 | 1,500 delta |
| `@zwire/react/collections` | 11,094 | 4,254 | 14,099 | +270 | 800 delta |
| `@zwire/vue/collections` | 11,592 | 4,469 | 14,290 | +461 | 800 delta |
| `@zwire/solid/collections` | 11,274 | 4,350 | 14,175 | +346 | 800 delta |
| `@zwire/svelte/collections` | 11,413 | 4,398 | 14,234 | +405 | 800 delta |
| `@zwire/react/resource` | 5,071 | 2,138 | 8,391 | +274 | 650 delta |
| `@zwire/vue/resource` | 6,023 | 2,404 | 8,649 | +532 | 650 delta |
| `@zwire/solid/resource` | 5,500 | 2,279 | 8,524 | +407 | 650 delta |
| `@zwire/svelte/resource` | 5,973 | 2,451 | 8,711 | +594 | 650 delta |
| `@zwire/react/protocol` | 33,544 | 11,623 | 18,188 | +712 | 1,200 delta |
| `@zwire/vue/protocol` | 32,975 | 11,666 | 18,222 | +746 | 1,200 delta |
| `@zwire/solid/protocol` | 33,137 | 11,575 | 18,113 | +637 | 1,200 delta |
| `@zwire/svelte/protocol` | 39,527 | 13,656 | 18,105 | +629 | 1,200 delta |
| `@zwire/react/devtools` | 35,740 | 13,271 | 15,934 | +274 | 700 delta |
| `@zwire/vue/devtools` | 35,888 | 13,384 | 16,043 | +383 | 700 delta |
| `@zwire/solid/devtools` | 35,641 | 13,255 | 15,922 | +262 | 700 delta |
| `@zwire/svelte/devtools` | 38,015 | 14,099 | 15,984 | +324 | 700 delta |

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
| **B2a** | `Scope` 50-layer diamond propagate | **`8,341.4 ns/op`** |
| **B2b** | `Scope` 50-layer diamond early cutoff | **`2,273.4 ns/op`** |
| **B3** | `SyncScope` 4-thread concurrent R/W (`RwLock`) | **`623.9 ns/op`** |
| **B4** | `OptimisticLayer` rebase + revert + settle | **`1,003.7 ns/op`** |
| **B5** | `ReactiveCollection` 50k upsert + Top-50 (re-entrant safe) | **`600.4 ns/op`** |
| **B5b** | `PureReactiveCollection` (`KeyedCollection` `BTreeSet`, 50k + Top-50) | **`171.9 ns/op`** |
| **B5c** | `SyncPureReactiveCollection` (`RwLock<KeyedCollection>`, 50k 4-thread + Top-50) | **`535.7 ns/op`** |
| **B6** | `WireValue` JSON parse + serialize | **`661.0 ns/op`** |

In `collection_churn` (200,000 deterministic rank changes across 100k / 1M rows, 5-round medians): `Collection` chunks took `80 ms` / `223 ms`, `Collection::with_sort_key` took `68 ms` / `157 ms`, `KeyedCollection` (`BTreeSet<(S, K, u32)>`) took **`59 ms` / `158 ms`** (min `56 ms` / `140 ms`), vs raw `BTreeMap + BTreeSet` `57 ms` / `113 ms`.
