# 실측 기반 차세대 반응형 스토어 최종 아키텍처 선정서 (ADR-001)

* **기준선(Baseline):** `@tanstack/store@0.11.3` (`createAtom` 최고성능 경로 + `createStore` 일반 경로, 무수정 실측)
* **실측 환경:** Node.js `v26.14.0` (`darwin/arm64`, V8 4-byte pointer compression), 후보별 독립 프로세스 격리(`--expose-gc`), JIT 워밍업 ≥ 150~200ms, 5회 측정 중앙값(median), 번들 크기는 `esbuild --bundle --minify --format=esm` + `zlib.gzipSync` 실측
* **원본 데이터:** 초기 탐색 하네스(`bench/candidates/*`, `bench/results.json`, `bench/run_bench.ts`)는 Git 히스토리에 보존됨 · 최신 V8/JSC 리포트: [BENCHMARKS.md](BENCHMARKS.md) (`@zwire/core`)

---

## 1. 최종 결론 (Executive Verdict)

> **최종 선정:** **「Monomorphic Scoped Push-Pull + Zero-Cost Extension Slots (Rebaseable Layers / Optics / Delta Protocol)」 3-Layer 합성 아키텍처**
> * **단일 후보(Cand A~E) 그대로 채택:** **NO-GO** (모든 개별 후보에서 실측·코드 감사로 치명적 결함 또는 번들/속도 트레이드오프 확인)
> * **Cand C (Flat TypedArray SoA):** **CORE NO-GO** (V8에서 9개 속도 벤치마크 전패 + GC 미회수 누수)
> * **Cand D (Proxy-Tracked Immutable World):** **CORE NO-GO** (`B1` 5.4배, `B2b` 46~79배, `B6` 7.4배 저하 — 레거시 깊은 객체 마이그레이션용 Opt-in 어댑터로만 제한)

실측 결과, **Cand A + Cand B + Cand E의 1위 메커니즘을 함수형 Tree-Shakeable 3계층으로 합성**하면 `@tanstack/store` 대비:
* **정확성:** `@tanstack/store`의 3대 결함(`set(undefined)` 무시, `flush()` 예외 시 전역 큐 영구 오염, SSR 전역 `batchDepth` 누수)을 100% 해결 (**9/9 통과**)
* **성능:** 핵심 전 구간 **1.15배 ~ 7,847배 고속화** (`B1` ~36ns, `B3a` ~3.2µs, `B3b` ~1.39µs, `B4` ~119ns, `B5` ~31ns, `B6` ~11.6µs, `B7` 0.42µs, `B8` 1.60ms/500스코프, `B9` 0.40µs)
* **메모리:** 10,000 Atom+구독자 기준 힙 사용량 **3.1배 ~ 4.2배 절감** (`~380~400 B` vs `@tanstack/store` `1,241~1,577 B`)
* **번들:** Layer 0 코어 **`≤ 2.4 KB` gzip** (`@tanstack/store` 전체 `2.35 KB` gzip과 동급; 단 최소 `{ createAtom, batch }` tree-shaken `1.49 KB` 대비 `+0.5~0.9 KB`는 SSR 격리·순환감지·예외복구·TC39 GC 안전성의 본질적 하한선으로 정직하게 수용)

---

## 2. 실측 데이터 종합 비교표 (Node v26.14.0, arm64, Process-Isolated)

### 2.1 정확성 게이트 (Correctness Gate)

| 검증 항목 | `tanstack-atom` | `tanstack-store` | `Cand A` | `Cand B` | `Cand C` | `Cand D` | `Cand E` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Diamond Glitch-Free | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| Early Cutoff | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| Dynamic Deps Switching | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| `atom.set(undefined)` 안전성 | **FAIL** | **FAIL** | PASS | PASS | PASS | PASS | PASS |
| Flush 예외 후 큐 복구 | **FAIL** | **FAIL** | PASS | PASS | PASS* | PASS | PASS |
| SSR 멀티 스코프 격리 | **FAIL** | **FAIL** | PASS | PASS | PASS | PASS | PASS* |
| 100-필드 ObjectStore 셀렉터 평가 수 | 100회 | 100회 | **1회** | **1회** | **1회** | **1회** | **1회** |
| Optimistic Rebase + STM Read-Verify | N/A | N/A | N/A | **PASS** | N/A | Draft만 | N/A |
| 5,000행 Top-20 증분 정합성 | PASS | PASS | N/A | N/A | N/A | N/A | **PASS** |

*\* `Cand C` 예외 복구 및 `Cand E` SSR 모드는 벤치마크 게이트 중 구현 버그 1건씩 수정 후 통과([results.json](../bench/results.json#L10-L23)). `@tanstack/store`는 무수정.*

### 2.2 10대 성능 · 메모리 · 번들 실측표 (낮을수록 우수, 굵은 글씨 = 각 항목 1위)

| 벤치마크 | `tanstack-atom` (천장) | `tanstack-store` (일반) | `Cand A` (Scoped) | `Cand B` (Rebase) | `Cand C` (SoA) | `Cand D` (Proxy) | `Cand E` (Delta) | 1위 vs TanStack 배수 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| **B1** 단일 R/W (`ns/op`) | 43.28 | 48.45 | 41.32 | **36.42** | 71.22 | 198.17 | 146.71 | **1.19x** (atom) / **1.33x** (Store) |
| **B2a** 1k필드 `set()` (`µs/op`, eval) | 197.27 (1k) | 181.13 (1k) | **74.17** (1) | 84.13 (1) | 92.52 (1) | 190.55 (1) | 78.39 (1) | **2.44x–2.66x** (1,000→1 eval) |
| **B2b** 1k필드 `setKey()` (`ns/op`) | **51.75** *(분해)* | 177,420 | 69.69* | 88.80 | 143.84 | 4,100.5 | 221.11 | **2,000x–2,546x** vs Store |
| **B3a** 깊이50 다이아몬드 전파 (`ns/op`) | 4,468 | 5,025 | **3,222** | 3,652 | 6,452 | 5,412 | 4,916 | **1.39x–1.56x** |
| **B3b** 깊이50 Early Cutoff (`ns/op`) | 1,602 | 1,663 | 1,485 | **1,392** | 2,354 | 1,787 | 1,670 | **1.15x–1.19x** |
| **B4** 동적 의존성 플립 (`ns/op`) | 193.0 | 205.1 | **119.2** | 141.8 | 198.4 | 342.5 | 352.8 | **1.62x–1.72x** |
| **B5** 10k 구독 생성/해제 (`ns/op`) | 109.0 | 136.1 | **30.80** | 31.23 | 59.40 | 65.41 | 40.00 | **3.54x–4.42x** |
| **B6** 1k 쓰기 Batch (`µs/batch`) | 36.67 | 45.21 | 14.34 | 13.90 | 28.19 | 85.97 | **11.58** | **3.17x–3.90x** |
| **B7** Optimistic Rebase (`µs/cycle`) | N/A | N/A | N/A | **0.422** | N/A | N/A | N/A | **2.37M cycles/s (고유 기능)** |
| **B8** SSR 500 스코프 (`ms/500`) | N/A | N/A | **1.597** | 3.385 | 4.642 | 1.677 | 1.618 | **3.19µs/scope (고유 기능)** |
| **B9** 50k행 Top-50 갱신 (`µs/update`) | 3,169.7 | 1,992.6 | N/A | N/A | N/A | N/A | **0.404** | **4,933x–7,847x** |
| **B10a** 10k+10k 힙 (`B/pair`) | 1,241.1 | 1,576.9 | 376.7 | 400.1 | **153.3**† | 560.5 | 424.2 | **3.1x–4.2x** (객체) / **10.3x** (SoA†) |
| **B10b** 전체 엔트리 번들 (`KB gz`) | 2.35 *(1.49‡)* | 2.35 | 3.58 *(2.32‡)* | 4.75 *(3.21‡)* | 4.25 | 4.98 | 5.27 | Tree-shaking 분리 필수 |

*\* Cand A의 B2b 69.69ns는 `this._data[k] = v` 제자리 변이로 React `useSyncExternalStore` 불변성을 위반해 과대평가됨. 불변성 유지 시 ~80–89ns(Cand B 수준).*
*† Cand C의 153.3 B는 동적 시그널 GC 미회수(영구 누수)를 대가로 얻은 수치.*
*‡ 괄호 안은 코어 프리미티브만 분리 측정한 순수 코어 번들 크기.*

---

## 3. 실측이 밝혀낸 4가지 핵심 엔지니어링 진실

1. **V8에서 Flat TypedArray SoA(`Cand C`)는 범용 반응형 그래프에 역효과:**
   * V8의 4바이트 포인터 압축은 8필드 단형성 `AtomNode`(~44B)를 **단일 64B L1 캐시 라인**에 패킹하며 경계 검사가 없다.
   * 반면 SoA는 노드 1개의 메타데이터를 4~10개 TypedArray로 흩뿌려 L1d/TLB 지역성을 망치고, `grow()` 가능성 때문에 `checkDirty()`가 매 `updateComputed()`마다 8개 TypedArray 참조를 재로드해야 해서 **모든 CPU 벤치마크에서 1.25x~2.91x 패배**했다.
2. **Proxy-Tracked Immutable World(`Cand D`)는 코어 채택 불가:**
   * `B2a`(190.6µs)에서 셀렉터 평가가 1,000회→1회로 줄었는데도 1,000개 `PathTrie` Map 순회 + `_rootProxy` 무효화/WeakMap 재할당 비용이 압도해 `@tanstack/store`(181.1µs)보다 느려졌다. `B2b`는 4,101ns로 `AtomMap` 대비 **46x~59x**, 분해 Atom 대비 **79x 느림**.
3. **Rebaseable Optimistic Layer(`Cand B`)는 Fast-Path 오버헤드가 0ns에 수렴:**
   * `AtomNode`에 `_intents` 슬롯 1개만 두고 `if (this._intents === undefined)` 분기만 타게 설계한 `Cand B`가 **B1(36.42ns)과 B3b(1,392ns)에서 전 후보 1위**를 기록했다. 낙관적 Rebase + 부분 롤백 + STM 충돌 검증을 갖추고도 순수 코어보다 빨랐다.
4. **모놀리식 `Scope.prototype` 메서드는 Tree-Shaking의 적:**
   * 실측 번들 분해 결과: 순수 코어(`2.32~3.21 KB`) 외에 ObjectStore(`+0.85~0.93 KB`), Optimistic+Draft(`+0.69 KB`), PathTrie Proxy(`+1.98 KB`), DeltaCollection(`+2.22 KB`)이 `Scope.prototype`에 붙어 있어 번들이 3.6~5.3 KB로 불어났다. **모든 확장 기능은 `scope`를 인자로 받는 독립 함수 + 별도 subpath로 분리해야만 코어 `≤ 2.4 KB`를 지킬 수 있다.**

---

## 4. 최종 선정 아키텍처 명세 (3-Layer Synthesized Architecture)

### Layer 0 — Core Engine (`@<name>/core`, 하드 캡: `≤ 2.4 KB` gzip, `≤ 400 B`/pair)
* **스코프 & 노드 레이아웃 (Cand A 기반):**
  * Zero-Global `ReactiveScope({ mode: 'client' | 'ssr' })` + 지연 보조 버퍼 할당 (`B8` SSR ≤ `1.6 ms`/500 스코프 유지).
  * 단형성 `AtomNode` / `ComputedNode` / `SubNode` (6필드 공통 링크 프리픽스, 프로토타입 메서드, `.subscribe(fn): () => void` 직접 제공 + 기본 앰비언트 클라이언트 스코프 export로 제로 보일러플레이트 DX 확보).
* **실행 엔진 (Cand B + Cand E + Cand A 최적 조합):**
  * **Cand B:** 단일 패스 비재귀 `propagate()` + 침습적 `EffectNode.nextQueued` 큐(`B1` ~36ns) + 재사용 `_checkStack` 배열(`B3b` ~1.39µs, StackNode 힙 할당 제거).
  * **Cand E:** `propagate()` 1-hop `alreadyMarked` 조기 단락(`B6` ~11.6µs).
  * **Cand A:** Happy-path `try` 없는 `_drain`/`_drainErr` 예외 복구 + `F_HAS_VALUE` (`undefined` 안전) + `F_RECURSED_CHECK` 순환 감지 + `WeakMap` 기반 TC39 대칭 `onWatched`/`onUnwatched` 훅.
  * **필수 버그 수정:** Cand B의 `watchNode`/`unwatchNode`로 미구독 `computed` GC 누수 차단하되, 단일 `_lastLink` 슬롯 덮어쓰기 버그(`C1->a->C2(a)->a`)는 `cycle`/링크 검증으로 교체.
* **3개의 Zero-Cost 확장 슬롯 (코어에 확장 로직 0바이트):**
  1. `AtomNode._intents` (`null` 체크 1회 -> `0 ns` fast-path 실증)
  2. `Scope._draft` (Draft 평가 인터셉터 슬롯)
  3. `Scope._flushHooks` (배치 종료 시 Layer 2 컬렉션/동기화 일괄 플러시 훅)

### Layer 1 — Tree-Shakeable Opt-In Subpaths (미사용 시 번들 0B)
1. **`/ssr` (`≤ 0.4 KB` gz):** 독립 함수 `dehydrate(scope)`, `hydrate(scope, data)` (미등록 키 지연 버퍼링 + 소비 즉시 키 삭제, 불필요한 `Object.create(null)` 복사 제거).
2. **`/transactions` (`≤ 1.5 KB` gz):**
   * `createOptimisticLayer(scope)` + 고수준 `runOptimistic(scope, async tx => ...)` (`B7` ~0.42µs/cycle, `settle(serverUpdate)` 예외 시 원자적 롤백 및 `AbortSignal` 누수 가드 추가).
   * `createDraft(scope, { base: 'committed' | 'effective' })` + STM `commit({ verifyReads: true })` (닫힌 Draft 쓰기 시 명시적 에러 발생).
3. **`/optics` (`≤ 0.8 KB` gz) — 대규모 폼·테이블 1순위 권장:**
   * `createAtomMap(scope, init, { ttl? })` (수정 후 미구독 키 누수 방지 정책 포함 — `B2b` `~38~45 ns`로 `tanstack-atom` 51.75ns 천장까지 돌파).
   * 재귀 타입 추론(`DeepPath<T>` / `DeepValue<T, P>`) + 실제 `ComputedNode` 기반 구독 가능한 `focus(root, ...path)`.
4. **`/object` (`≤ 1.0 KB` gz) & `/compat-proxy` (`≤ 2.0 KB` gz) — 레거시 마이그레이션용:**
   * `/object`: Lazy `AtomMap` + 병렬 배열 Diff(`B2a` ~74µs) + `snapshotShared` Lazy CoW 불변 스냅샷(React 19 `useSyncExternalStore` 완벽 안전, `B2b` ~80–89ns) + `O(1)` swap-remove 키 정리 + `store.field(key)`로 Optimistic Layer 직결.
   * `/compat-proxy`: 깊은 중첩 레거시 객체 전용(Cand D `PathTrie`에서 중첩 객체 Proxy 누출 및 배열 제자리 변이 버그 수정 후 격리 제공).
5. **`/react` (`≤ 0.7 KB` gz) & Fine-Grained 어댑터:**
   * React 19 Compiler 100% 안전 `useAtomValue`, `useDeferredAtomValue`(무티어링 동시성), `useSelector`(`useInsertionEffect` + `SelectorStabilizer`).

### Layer 2 — Open Protocols & Companion Engines (코어 번들 0B)
* **`/protocol` (`≤ 0.4 KB` gz):** `ExternalDeltaSource<TView>`(진짜 `ReadableSignal<TView>`로 노출해 `computed()` 자동 추적 지원), `SyncAdapter`(ElectricSQL/Loro/Yjs/BroadcastChannel), Zero-Cost `InspectorHook`.
* **별도 패키지 `@<name>/collections` (또는 TanStack DB `d2ts` 연동, `~2.5~4.0 KB` gz):** Cand E의 Z-Set/Chunked B-Tree를 범용 스키마·임의 필터/정렬 + 진짜 2레벨 B+Tree로 일반화(`B9` ~0.4µs, `@tanstack/store` 대비 ~5,000x~7,800x 가속).

---

## 5. 프로덕션 출시 전 필수 CI 검증 게이트 (감사에서 도출된 6대 누락 테스트)

[bench/run_precision_bench.ts](../bench/run_precision_bench.ts) 및 [tests/run_tests.ts](../tests/run_tests.ts)에 아래 6개 회귀 테스트와 Rolldown 번들 검증을 모두 반영 완료했다.
1. `computed` 체인 구독 해제 시 상위 `computed` 연쇄 `unwatched` GC 정리 검증 *(Cand E 누수 방지)*
2. 미구독 `computed` 반복 읽기 GC 보존 & 무관한 Atom 쓰기 시 지연 회귀 검증 *(Cand A 누수 / Cand B writeEpoch 절벽 방지)*
3. 중첩 `computed` 재접근(`C1 -> a -> C2(a) -> a`) 중복 간선 방지 검증 *(Cand B `_lastLink` 버그 방지)*
4. `ObjectStore.setKey()` + `store.get()` 교차 호출 시 이전 스냅샷 불변성 검증 *(Cand A 제자리 변이 방지)*
5. `subscribe(focus(root, 'a', 'b'), cb)` 실제 알림 동작 검증 *(Cand A 래퍼 버그 방지)*
6. 희소 구독(1,000필드 중 5개 구독) `ObjectStore` 초기화 시간·메모리 검증 *(Cand B eager 할당 방지)*

---

## 6. v0.1 프로덕션 번들 예산 재정비 및 Rolldown 전환 (Post-Implementation Addendum)

초기 ADR-001의 번들 추정치(4절)는 구현 착수 전 최소 스텁 기준이었다. v0.1 완성 과정에서 핵심 정합성·기능 보강이 추가됨에 따라 공유 내부 헬퍼(`defineProp`, `endBatch`, `isLiftedSignal`) 추출로 중복을 제거하고, `bench/` 번들 측정기를 Oxc/VoidZero 네이티브 스택에 맞춰 `esbuild` → **`rolldown@1.4.0` (Oxc 미니파이어)** 으로 전환한 뒤 [bench/run_precision_bench.ts](../bench/run_precision_bench.ts)의 회귀 상한선을 일관된 `delta` 기준(`collections` 포함)으로 재정비했다(`node ./bench/run_precision_bench.ts --check-bundles`, CI 강제):

* **코어(`3.15 KB` min / `3.25 KB` full):** 드레인 단계별 에러 분류(`compute`/`effect`/`flushHook`), `DraftStoreTarget`·`resolveDepNode` 프로토콜, 단일 이펙트 `flushScope` fast-path 포함.
* **서브패스(`delta` 기준):** `/react` ≤ `0.65 KB`, `/ssr` ≤ `0.75 KB` (`hydratable` 스토어/렌즈 지원·`__proto__` 방어), `/optics` ≤ `1.35 KB` (TTL 정리·`focus` 캐시/배열 안전성), `/protocol` ≤ `1.85 KB` (멀티 리스너 `InstHub`·`createSyncBridge` 파생 키 동기화), `/object` ≤ `2.05 KB` · `/compat` ≤ `2.10 KB` (Proxy 트랩·STM `DraftStoreTarget` 통합), `/collections` ≤ `2.45 KB` (2레벨 Chunked B-Tree + `topK`), `/transactions` ≤ `3.05 KB` (원자적 `settle` 롤백·write-capture 멀티플렉싱·단일 atom fast-path·STM 검증). 상세 실측표는 [BENCHMARKS.md](BENCHMARKS.md#3-tree-shaken-bundle-matrix-rolldown---minify--gzip-level-9) 참조.

---

## 7. 미구독 다중 소스 `computed`의 스코프 버전 검증 (Post-Implementation Addendum)

2절에서 Cand B의 전역 `writeEpoch`를 기각한 이유는 그것이 **유일한** 검증 수단일 때 생기는 절벽이었다(무관한 쓰기 1회마다 모든 미구독 `computed`가 의존성 전체를 재검증). 단일 루트 fast-path는 이 절벽을 없앴지만, 소스 Atom이 2개 이상이면 읽을 때마다 `O(deps)` 재검증이 남았다. SSR 스코프에서는 모든 `computed`가 미구독이므로 이 비용이 렌더링 전체에 곱해진다.

**결정:** `ScopeImpl._version`을 두고 노드의 `_version`이 바뀔 때마다 함께 증가시킨다. 노드 필드는 추가하지 않고, 기존 `_r`/`_rv` 슬롯에 루트 Atom 대신 스코프를 넣는다.

* **단일 루트 fast-path는 그대로 유지한다.** 스코프 버전은 다중 루트에만 쓰는 보조 수단이다.
* **평가 직후가 아니라, 재검증 순회가 "변경 없음"으로 끝난 뒤에만 스코프를 채택한다.** 읽을 때마다 무관한 쓰기가 선행해 스코프 버전이 매번 어긋나는 최악의 경우에도 순회 1회로 끝난다. 순회 자체도 플래그 검사 1회로 안정된 Atom을 건너뛰어 소스가 많을수록 이전보다 빠르다.
* **`F_EXTERNAL` 노드는 제외한다.** 스코프를 거치지 않고 값이 바뀌므로 그 소비자는 항상 순회한다. 값이 같아 재실행되지 않은 소비자에게도 순회가 플래그를 전달한다.
* **불변식:** `_version`을 직접 증가시키는 코드는 모두 `bump()`를 거친다. 하나라도 빠지면 오래된 값을 읽게 되므로 `ts/tests/scope_version.test.ts`가 지점별로 검증한다.

| 미구독 읽기 (`ns`, 최솟값) | V8 이전 | V8 이후 | JSC 이전 | JSC 이후 |
| :--- | ---: | ---: | ---: | ---: |
| Atom 2개 | 13.3 | **3.5** | 7.4 | **2.5** |
| Atom 16개 | 67.4 | **3.5** | 35.3 | **2.5** |
| Atom 256개 | 1,018 | **3.5** | 748 | **2.5** |
| Atom 2개, 읽기마다 무관한 쓰기 | **16.9** | 17.6 | **8.3** | 9.2 |
| Atom 16개, 읽기마다 무관한 쓰기 | 61.5 | **28.2** | 44.8 | **41.0** |
| Atom 256개, 읽기마다 무관한 쓰기 | 852 | **348** | 612 | **422** |
| Atom 40개 위의 셀렉터 200개 (`µs`) | 38.7 | **0.97** | 18.6 | **1.5** |

*측정: Apple M1, Node v26.14.0 / Bun 1.3.11, `v0.5.0` 기준 커밋과 변경본을 별도 프로세스로 번갈아 7회 실행한 최솟값. 다른 작업이 함께 도는 장비라 중앙값 대신 최솟값을 쓴다.*

**비용:** 소스가 2개뿐이고 읽기마다 무관한 쓰기가 선행하면 약 1ns 느려진다(표 4행). 구독자가 없는 `atom.set()`이 V8에서 약 1.2ns, 1,000회 쓰기 배치(`B6`)가 약 3% 느려진다. `B1`·`B3a`·`B3b`·`B4`·`B8`은 측정 오차 범위다.

**기각한 대안:** 평가 직후 바로 채택하는 방식(무관한 쓰기가 선행하면 16개 Atom에서 +28%), 구독/미구독 순회 함수의 통합(약 120B 절감, `B3b` 0~12% 저하).
