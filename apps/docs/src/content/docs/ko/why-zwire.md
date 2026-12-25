---
title: 왜 zwire인가
description: 제로 글로벌 스코프, 자동 리베이스 옵티미스틱 레이어, 증분 Top-K 컬렉션, 그리고 TypeScript·Rust 공유 와이어 프로토콜을 하나로 통합한 배경.
---

현대의 인터랙티브 애플리케이션은 브라우저(React, Vue, Solid, Svelte), SSR 엣지 워커, Rust 서버 또는 브라우저 내 Rust WebAssembly 엔진 등 여러 런타임을 동시에 넘나듭니다. 대부분의 상태 관리 라이브러리는 경계마다 서로 다른 멘탈 모델, 수동 롤백 로직, 비효율적인 전체 정렬, 임시 JSON 동기화 코드를 요구합니다.

`zwire`는 하나의 **3계층 스타 토폴로지 반응형 아키텍처**를 **TypeScript(`@zwire/*`)**와 **Rust(`zwire`)**에 동일하게 구현하고, 언어 중립적 JSON 와이어 명세([Wire Protocol v5](/ko/protocol/specification/))와 교차 언어 적합성 스위트([`conformance.json`](/spec/v5/conformance.json))로 정합성을 검증합니다.

## 핵심 차별점

1. **제로 글로벌 요청별 스코프 (`core`)** — 모듈 전역 가변 상태가 전혀 없습니다. 모든 그래프가 `ReactiveScope`(TS) 또는 `Scope`/`SyncScope`(Rust) 안에 격리되므로 SSR 동시 요청 간 리스너나 `batchDepth` 누수가 발생하지 않습니다.
2. **자동 리베이스 옵티미스틱 레이어 & STM (`tx`)** — 여러 옵티미스틱 액션이 겹치거나 서버 푸시가 중간에 도착해도 활성 레이어들이 생성 순서대로 자동 리베이스됩니다. 단일 레이어 `revert()`, 깜빡임 없는 원자적 `settle()`, 읽기 집합 검증 STM `Draft`를 제공합니다.
3. **O(1) 경계 가지치기 증분 Top-K (`collections`)** — 2레벨 청크 정렬 블록 인덱스(`BLOCK_TARGET = 128`)로 5만 행 기준 `0.51 ms` 빌드, `0.038 µs/update`(V8) 및 `171.9 ns/op`(Rust)의 지연 시간을 달성합니다.
4. **엄격한 2계층 스타 토폴로지 (미사용 확장 0B)** — 코어는 어떤 확장 서브패스나 UI 어댑터도 import하지 않으며, 5개의 지연 확장 슬롯으로만 합성됩니다.
5. **교차 언어 오픈 와이어 프로토콜 (`protocol`)** — 순서 무관 SSR 하이드레이션, 무손실 64비트 정수 규칙, 에코 방지 `SyncBridge`, 그리고 선택적 `zwire-wasm`·`zwire-serde` 브릿지를 제공합니다.

## 다른 도구가 더 나은 경우

- **SSR 격리·옵티미스틱 리베이스·정렬 컬렉션이 필요 없는 단순 클라이언트 앱**: 가벼운 단일 스토어(Zustand, Jotai 등)가 더 단순할 수 있습니다.
- **풀스택 HTTP 캐시·페이지네이션·백그라운드 리페치 스위트**: `@zwire/core/resource`는 `NotReady` 기반 경량 비동기 프리미티브이며 TanStack Query 같은 서버 캐시 프레임워크를 대체하지 않습니다.
- **깊은 중첩 객체의 레거시 뮤터블 패턴**: `@zwire/core/store`의 `createDeepStore`/`reconcile`을 지원하지만, 평탄한 atom·`createObjectStore`·`createCollection`이 훨씬 빠릅니다([ADR-001 원문](/ko/architecture/adr-001/), [벤치마크](/architecture/benchmarks/)).
