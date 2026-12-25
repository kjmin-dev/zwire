---
title: "스코프, SSR & 오너십"
description: "요청별 ReactiveScope 및 Rust Scope/SyncScope 격리, SSR 모드, scoped() 모듈 정의, Owner 트리, 미구독 computed의 GC 안전성을 안내합니다."
sidebar:
  order: 1
---

`zwire`의 모든 반응형 프리미티브는 **스코프(scope)**(TypeScript의 `ReactiveScope`, Rust의 `Scope` 또는 스레드 안전 `SyncScope`)에 속합니다. 숨겨진 모듈 전역 반응형 그래프는 전혀 없습니다.

## 요청별 격리와 SSR 모드

브라우저 단일 페이지 앱에서는 최상위 헬퍼(`atom`, `computed`, `effect`, `batch`)가 별도 설정 없이 `defaultScope`를 사용합니다. 서버 렌더링(SSR), 테스트, 멀티테넌트 워커에서는 요청마다 격리된 스코프를 생성하세요:

```ts
import { atom, computed, createScope, disposeScope } from '@zwire/core';

export function renderRequest(initialCount: number) {
  const scope = createScope({ mode: 'ssr' });
  try {
    const count = atom(initialCount, { scope });
    const doubled = computed(() => count.get() * 2, { scope });
    return `Count: ${doubled.get()}`;
  } finally {
    disposeScope(scope);
  }
}
```

`'ssr'` 모드에서는 `effect()`와 `subscribe()`가 조용히 no-op으로 동작하며 리스너 참조를 보관하지 않으므로, 요청 스코프 그래프에서 리스너 누수가 원천 차단됩니다.

Rust에서는 처음부터 모든 그래프가 명시적으로 스코프에 묶입니다:

```rust
use zwire::prelude::*;

let scope = Scope::ssr();
let count = scope.atom(21_i64);
let doubled = scope.computed(move |cx| cx.get(count) * 2);
assert_eq!(scope.get(doubled), 42);
```

## `scoped()`로 모듈 수준 상태 정의하기

요청 간 상태를 누수시키지 않고 모듈 최상위에 상태 모델을 정의하려면 `scoped(factory)`를 사용합니다. 팩토리는 해당 스코프에서 최초 접근 시 추적 없이(untracked), 호출자의 오너와 분리된 상태로 한 번만 실행되며 이후 같은 스코프에서는 동일한 인스턴스를 반환합니다:

```ts
import { atom, computed, createScope, scoped } from '@zwire/core';

export const counterModel = scoped((scope) => {
  const count = atom(0, { scope });
  const doubled = computed(() => count.get() * 2, { scope });
  return { count, doubled };
});

const reqA = createScope({ mode: 'ssr' });
const reqB = createScope({ mode: 'ssr' });
counterModel(reqA).count.set(10);
// reqB는 완전히 격리됩니다: counterModel(reqB).count.get() === 0
```

4개의 공식 UI 어댑터(`@zwire/react`, `@zwire/vue`, `@zwire/solid`, `@zwire/svelte`) 모두 `ScopeProvider`와 `useScoped(counterModel)`를 제공하여 컴포넌트가 가장 가까운 프로바이더의 스코프에 자동으로 바인딩됩니다.

## 자식 스코프와 렉시컬 `Owner` 트리

- **`createChildScope(parent)`**: 기본적으로 `parent.mode`를 상속합니다. 부모 스코프를 해제하면 모든 자식 스코프가 연쇄 해제되며, 자식을 먼저 해제하면 부모에서 즉시 분리됩니다. 수명을 분리하려면 `{ detached: true }`를 전달할 수 있습니다.
- **`createRoot` / `onCleanup` / `catchError`**: 스코프별 내장 `Owner` 트리가 중첩된 effect와 구독을 추적하고, 루트가 해제될 때 LIFO 순서로 상향식(bottom-up) 정리합니다.
- **Rust `Owner` / `SyncOwner`**: RAII drop 시맨틱으로 동일한 렉시컬 오너십을 구현하며, 스코프가 소유하는 클로저 내부에는 `WeakScope` / `WeakSyncScope`만 저장해 순환 참조를 방지합니다.

## 미구독 `computed`의 GC 안전성

구독자가 없는 `computed` 노드는 의존성을 **단방향 링크**(`comp._deps -> dep`)로만 기록하며 `dep._subs`에 자신을 등록하지 않습니다. 사용자 코드가 미구독 `computed` 참조를 놓는 즉시 V8과 JavaScriptCore가 `dispose()` 호출 없이 회수할 수 있습니다. 구독이 시작되면 링크가 양방향 `dep._subs`로 승격되고, 구독 해제 시 상류까지 `unlinkSub`가 연쇄 전파됩니다.
