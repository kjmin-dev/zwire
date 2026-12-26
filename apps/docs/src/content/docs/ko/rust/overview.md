---
title: "zwire (Rust 퍼사드)"
description: "외부 의존성 0개, #![forbid(unsafe_code)], #![no_std](alloc + wasm32) Rust 1.100 트랜잭션 반응형 상태 엔진과 멀티스레드 SyncScope 개요입니다."
sidebar:
  order: 1
---

`zwire`는 외부 런타임 의존성 0개, `#![forbid(unsafe_code)]`, `#![no_std]`(`alloc` + `wasm32`)를 준수하는 Rust 1.100(Edition 2024) 트랜잭션 반응형 상태 엔진입니다. 단일 스레드 세대형 아레나 `Scope`와 데드락 없는 멀티스레드 `SyncScope`를 하나의 일관된 모델로 제공합니다.

## Cargo 설정

```toml
[dependencies]
zwire = "0.6.0"
```

`#![no_std]` 또는 `wasm32` 환경에서는 기본 `std` 기능을 끄고 필요한 기능 플래그만 활성화할 수 있습니다:

```toml
[dependencies]
zwire = { version = "0.6.0", default-features = false, features = ["core", "tx", "collections", "protocol"] }
```

## 워크스페이스 크레이트 및 브릿지

| 크레이트 | 역할 |
| :--- | :--- |
| [`zwire-core`](/rust/core/) | 세대형 아레나 `Scope`, 멀티스레드 `SyncScope`, `Owner`/`SyncOwner`, `split_effect`, `watch`, `inspect_graph` |
| [`zwire-tx`](/rust/tx/) | 자동 리베이스 `OptimisticLayer` / `SyncOptimisticLayer`, RAII `OptimisticGuard`, STM `Draft` / `SyncDraft` |
| [`zwire-collections`](/rust/collections/) | 제로-`Clone` `#![no_std]` `Collection`, `KeyedCollection`, `ReactiveCollection`, `SyncReactiveCollection`, `TransactionalCollection`, `SyncTransactionalCollection` |
| [`zwire-protocol`](/rust/protocol/) | 제로 의존성 RFC-8259 JSON 하이드레이션, `SyncBridge`, `WireSession`, `SyncWireSession`, `WireAuthority`, `SyncWireAuthority`, `ReplayLog`, `DevtoolsRecorder` |
| [`zwire-derive`](/rust/derive/) | `#[derive(ReactiveStore)]`, `#[derive(SyncReactiveStore)]`, `#[derive(WireCodec)]` 프로시저럴 매크로 |
| [`zwire-wasm`](/rust/wasm-bridge/) | 선택적 `wasm-bindgen` 브릿지(`WireScope`, `WasmWireSession`, `WasmOptimisticLayer`) |
| [`zwire-serde`](/rust/serde-bridge/) | 선택적 `#![no_std]` Serde 브릿지(`WireValue`, `StatePatch`, `CollectionPatch`, `WireFrame`) |

## 빠른 시작

```rust
use zwire::prelude::*;

let scope = Scope::new();
let balance = scope.atom(1_000_i64);
let display = scope.computed(move |cx| format!("${}", cx.get(balance)));

let mut hold = OptimisticLayer::new(&scope);
hold.update(balance, |b| b - 150); // $850

// 동시 서버 업데이트 -> 활성 레이어 자동 리베이스
scope.set(balance, 1_500);
assert_eq!(scope.get(display), "$1350");

hold.settle_with(|| scope.set(balance, 1_350));
```

## 더 알아보기

- [Rust API 레퍼런스](/reference/rust/) · [docs.rs/zwire](https://docs.rs/zwire)
- [Rust 1.100 가이드라인](/architecture/rust-guidelines/)
- [Rust ↔ TypeScript 실시간 동기화 예제](/examples/rust-ts-sync/) · [React + Rust WASM 오더북](/examples/wasm-orderbook/)
