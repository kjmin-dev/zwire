---
title: "스토어, 옵틱스 & 비동기 리소스"
description: "지연 CoW ObjectStore, DeepStore, 셀렉터, 양방향 focus/lens 옵틱스, NotReady 연동 비동기 리소스, WeakRef DevTools를 안내합니다."
sidebar:
  order: 4
---

기본 `atom`과 `computed`를 넘어, `zwire`는 구조화된 레코드, 깊은 경로 렌즈, 지연 비동기 리소스, 그래프 인스펙션을 위한 선택적 서브패스를 제공합니다. 모든 확장은 5개의 지연 확장 슬롯으로 `@zwire/core`와 합성되며 미사용 시 **0 B**입니다.

## 세밀한 스토어 (`@zwire/core/store` & `zwire::store`)

- **`createObjectStore(scope, initial)`**: 키별 atom을 지연 생성하고 지연 Copy-on-Write(`_sh` / `snapshotShared`)로 불변 스냅샷을 유지합니다. 호출자가 스냅샷을 관찰하기 전에는 `setKey()`가 제자리에서 수정하고, `get()`으로 스냅샷이 노출된 뒤에만 한 번 복제하므로 React `useSyncExternalStore` 불변성을 보장하면서도 매 쓰기마다 복제하지 않습니다.
- **`createDeepStore(scope, initial)`**: `Date`, `Map`, `Set`, 동결(frozen) 객체를 지원하는 Zero-Proxy 재귀 스토어로 구조적 차분 함수 **`reconcile()`**과 함께 사용합니다.
- **`createSelector(source)`** & **`createProjection(fn)`**: `O(1)` 키 셀렉션(선택된 ID가 바뀔 때 해당 키의 구독자만 재실행)과 파생 구조 프로젝션을 제공합니다.
- **Rust `#[derive(ReactiveStore)]` & `MapStore` / `SyncMapStore`**: 컴파일 타임에 필드별 atom 접근자를 생성(`zwire-derive`)하고, `zwire::store`에서 동적 `MapStore`·`SyncMapStore` 및 `projection`을 제공합니다.

```ts
import { createScope } from '@zwire/core';
import { createObjectStore, createSelector } from '@zwire/core/store';

const scope = createScope();
const user = createObjectStore(scope, { name: 'Ada', role: 'admin', active: true });
const isAdmin = createSelector(() => user.field('role').get(), { scope });

console.log(user.field('name').get()); // "Ada"
console.log(isAdmin('admin').get());   // true
```

## 타입 안전 옵틱스 (`@zwire/core/optics` & `zwire::optics`)

- **`createAtomMap(scope, factory)`**: 키 기반 지연 atom 패밀리로 `maxEntries` LRU 및 `ttl` 자동 만료를 지원합니다(구독 중이거나 활성 의도가 있는 항목은 보존).
- **`focus(atom, ...path)`** & **`lens(atom, { get, set })`**: 중첩 불변 상태에 대한 양방향 타입 안전 렌즈(`DeepPath<T>`, `DeepValue<T, P>`)입니다. Rust에서는 `zwire::optics::Lens`가 동일한 양방향 렌즈를 제공합니다.

```ts
import { atom, createScope } from '@zwire/core';
import { focus, lens } from '@zwire/core/optics';

const scope = createScope();
const profile = atom({ user: { name: 'Ada' } }, { scope });
const userName = focus(profile, 'user', 'name');
userName.set('Grace');

const celsius = atom(0, { scope });
const fahrenheit = lens(celsius, {
  get: (c) => (c * 9) / 5 + 32,
  set: (_c, f) => ((f - 32) * 5) / 9,
});
```

## 비동기 리소스 (`@zwire/core/resource` & `zwire::resource`)

`resource(fetcher, { scope, lazy, retry, keepPreviousData })`는 비동기 상태(`pending` / `refreshing` / `ready` / `error` / `disposed`)를 추적하고 코어 `NotReady` 센티널과 통합되므로, 파생 `computed()`가 로딩 중인 값을 읽어도 오류 핸들러를 오작동시키지 않습니다:

```ts
import { createScope } from '@zwire/core';
import { isPending, resolve, resource } from '@zwire/core/resource';

const scope = createScope();
const profile = resource(async () => ({ name: 'Ada' }), { scope, lazy: true });

if (isPending(profile)) {
  const data = await resolve(profile);
  console.log(data.name); // "Ada"
}
```

4개 UI 어댑터 모두 `@zwire/{react,vue,solid,svelte}/resource`에서 `useResource`와 `useSuspenseResource`를 제공합니다. Rust는 실행기 독립적인 `#![no_std]` `Resource<T, E>`와 스레드 안전 `SyncResource<T, E>`를 제공합니다.

## 그래프 인스펙션 & DevTools (`@zwire/core/devtools`)

- **`attachDevtools(scope?, options?)`** / **`createInspectableScope()`**: `WeakRef` 기반 레이블(`atom(0, { label: 'total', scope })`)로 노드를 추적하고 `inspectGraph()`, 유한 이벤트 링 버퍼(`events()`), Mermaid/DOT 내보내기(`toMermaid()`, `toDot()`)를 제공합니다.
- **`mountDevtools(container, scope, options?)`**: 의존성 그래프, 노드 인스펙터, 필터링 가능한 이벤트 타임라인, 옵션 기반 원시값 인라인 편집(`includeValues: true, editable: true`)을 제공하는 Shadow DOM 패널을 마운트합니다. UI 어댑터는 `@zwire/<fw>/devtools`에서 `useDevtools`와 `DevtoolsPanel`을 제공합니다.
- Rust는 `Scope`/`SyncScope::{inspect_graph, to_mermaid, to_dot}` 및 `DevtoolsRecorder`/`SyncDevtoolsRecorder`를 제공합니다.
