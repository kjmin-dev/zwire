---
title: "v0.4에서 v0.5로 마이그레이션"
description: "v0.4에서 v0.5 업그레이드 가이드: 자유 함수 기반 코어 API, Wire Protocol v5, WASM 푸시·배치·트랜잭션·컬렉션 바인딩, UI 어댑터 훅."
sidebar:
  order: 8
---

`v0.5.0`은 트리쉐이킹에 최적화된 자유 함수(free-function) 코어 API, 선택적 Wire Protocol v5(프레임 세션, LSN 재개, ACK/NACK 정산, 톰스톤, 필드 델타, 증분 컬렉션 동기화), Rust `SyncScope` 및 derive/serde v2, DevTools v2, WASM 푸시/배치/트랜잭션/컬렉션 바인딩, 그리고 4개 UI 어댑터의 `useSyncBridge` 및 Vue/Svelte `useSuspenseResource`를 도입했습니다.

---

## 1. 주요 변경 사항 (Breaking Changes)

### TypeScript: `ReactiveScope` 인스턴스 메서드 → 자유 함수

`@zwire/core { atom, batch }` 번들을 44.9% gzip 축소하기 위해 `ReactiveScope`는 반응형 빌더 메서드가 없는 순수 핸들이 되었습니다. 기존 인스턴스 메서드를 `@zwire/core`의 자유 함수로 교체하세요:

| v0.4 (`scope.*`) | v0.5 (자유 함수) |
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

`createChildScope(parent, opts?)`, `onScopeDispose(fn, scope)`, `scoped(factory, { inherit })` 역시 `@zwire/core`의 자유 함수입니다.

---

## 2. v0.5 신규 기능 요약

- **Wire Protocol v5 (v4 100% 하위 호환):** `createWireSession`(TS) / `create_wire_session`(Rust), `createWebSocketFrameAdapter`, 톰스톤(`op: "delete"`), `ObjectStore`/`MapStore` 필드 델타(`op: "fields"`), 증분 `CollectionPatch` 스트리밍.
- **WASM 푸시 & 배치 전송:** `WireScope::connect_with_notify`, `takeAllPatchBatches()`, `attach_collection`, `WasmOptimisticLayer`, `WasmDraft`.
- **UI 어댑터 보강:** 4개 프레임워크 `useSyncBridge`, Vue/Svelte `useSuspenseResource`, `useCollectionHas`/`useCollectionIndexedSize`, `useOptimisticAction`의 `abort()`/`pendingCount`.
- **DevTools v2, 집계, 리트라이 & Rust 동등성:** `attachDevtools`, `Scope::inspect_graph`, `createAggregate`/`createGroupBy`, `resource` `retry`/`keepPreviousData`, `#[derive(SyncReactiveStore)]` 및 `zwire-serde` v5 지원.
