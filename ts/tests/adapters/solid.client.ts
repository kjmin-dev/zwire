import { closeDom, window } from './dom.ts';
import assert from 'node:assert/strict';
import {
  useCollectionItem,
  useCollectionRange,
  useCollectionSize,
  useCollectionTopK,
} from '@zwire/solid/collections';
import { HydrationBoundary, useHydrate, useSyncBridge } from '@zwire/solid/protocol';
import { DevtoolsPanel } from '@zwire/solid/devtools';
import { hydratable, type StatePatch, type SyncAdapter } from '@zwire/core/protocol';
import { useResource, useSuspenseResource } from '@zwire/solid/resource';
import { resource } from '@zwire/core/resource';
import { describeFlow, flowFixture, flowModel } from './flows.ts';
import { useDraft, useOptimisticAction, useOptimisticLayer } from '@zwire/solid/tx';
import { describeState, transactionFixture } from './transactions.ts';
import {
  DEV,
  Errored,
  Loading,
  createComponent,
  createEffect,
  createMemo,
  createRoot,
  createSignal,
  flush,
  untrack,
  type Accessor,
  type Element as SolidElement,
} from 'solid-js';
import { insert, render } from '@solidjs/web';
import {
  createScope,
  defaultScope,
  scoped,
  type Atom,
  type ReactiveScope,
  type ReadableSignal,
  atom,
  batch,
  computed,
  disposeScope,
} from '@zwire/core';
import { createOptimisticLayer } from '@zwire/core/tx';
import { createDeepStore, createObjectStore } from '@zwire/core/store';
import {
  ScopeContext,
  ScopeProvider,
  useAtom,
  useScoped,
  useSignal,
  useSelector,
  useScope,
} from '@zwire/solid';
import { captureDiagnostics, subLinkCount } from './harness.ts';

function mount(view: () => SolidElement): { el: HTMLElement; dispose(): void } {
  const el = window.document.createElement('div') as unknown as HTMLElement;
  const dispose = render(view, el);
  flush();
  return { el, dispose };
}

function text(read: Accessor<string>): SolidElement {
  const span = window.document.createElement('span') as unknown as HTMLElement;
  insert(span, read);
  return span;
}

function provide(scope: ReactiveScope, child: () => SolidElement): SolidElement {
  return createComponent(ScopeProvider, {
    scope,
    get children(): SolidElement {
      return child();
    },
  });
}

function own(child: () => SolidElement, mode?: 'client' | 'ssr'): SolidElement {
  return createComponent(ScopeProvider, {
    mode,
    get children(): SolidElement {
      return child();
    },
  });
}

async function settle(): Promise<void> {
  flush();
  await new Promise((resolve) => setTimeout(resolve, 0));
  flush();
}

// The suite must exercise Solid's development build so its ownership diagnostics are active
assert.notStrictEqual(DEV, undefined, 'expected the solid-js browser development build');

const first = (): string => 'first';
const second = (): string => 'second';

const diagnostics = captureDiagnostics();
try {
  const fixture = transactionFixture(createScope());
  const managed = mount(() =>
    provide(fixture.scope, () =>
      createComponent(() => {
        const [value, set] = useAtom(() => fixture.count);
        const top = useCollectionTopK(fixture.rows, 1);
        const layer = useOptimisticLayer();
        const draft = useDraft();
        const action = useOptimisticAction(fixture.actionFn, fixture.actionOptions);
        fixture.expose({ layer, draft, action, set });
        return text(() =>
          describeState({
            value: value(),
            top: top(),
            active: layer.active(),
            draft: draft.open() ? draft.get(fixture.count) : undefined,
            pending: action.pending(),
            error: action.error(),
          }),
        );
      }, {}),
    ),
  );
  await fixture.exercise({
    text: () => managed.el.textContent,
    async apply(change): Promise<void> {
      change?.();
      flush();
      await Promise.resolve();
      flush();
    },
    async unmount(): Promise<void> {
      managed.dispose();
    },
  });

  // 1) Scope resolution: default, ScopeProvider, ScopeContext as its own provider, override
  const sc1 = createScope();
  const sc2 = createScope();
  const observed: ReactiveScope[] = [];
  function ScopeProbe(props: { override?: ReactiveScope }): SolidElement {
    observed.push(props.override ?? useScope());
    return null;
  }

  mount(() => createComponent(ScopeProbe, {})).dispose();
  assert.strictEqual(observed.at(-1), defaultScope);

  mount(() => provide(sc1, () => createComponent(ScopeProbe, {}))).dispose();
  assert.strictEqual(observed.at(-1), sc1);

  mount(() =>
    createComponent(ScopeContext, {
      value: sc2,
      get children(): SolidElement {
        return createComponent(ScopeProbe, {});
      },
    }),
  ).dispose();
  assert.strictEqual(observed.at(-1), sc2);

  mount(() => provide(sc1, () => createComponent(ScopeProbe, { override: sc2 }))).dispose();
  assert.strictEqual(observed.at(-1), sc2);

  // 2) useSignal: reactive updates, batch coalescing into one effect run, computed sources
  const count = atom(1, { scope: sc1 });
  const doubled = computed(() => count.get() * 2, { scope: sc1 });
  let signalRuns = 0;
  const signalView = mount(() =>
    provide(sc1, () =>
      createComponent(() => {
        const c = useSignal(count);
        const d = useSignal(doubled);
        return text(() => {
          signalRuns++;
          return `${c()}/${d()}`;
        });
      }, {}),
    ),
  );
  assert.strictEqual(signalView.el.textContent, '1/2');
  assert.strictEqual(subLinkCount(count), 2);
  const runsBeforeBatch = signalRuns;
  batch(() => {
    count.set(2);
    count.set(3);
    count.set(4);
  }, sc1);
  // Untracked reads always see the committed zwire value, before Solid flushes
  flush();
  assert.strictEqual(signalView.el.textContent, '4/8');
  assert.strictEqual(signalRuns, runsBeforeBatch + 1);
  signalView.dispose();
  assert.strictEqual(subLinkCount(count), 0);
  assert.strictEqual(subLinkCount(doubled), 0);

  // 3) useSelector: custom equals skips unrelated updates and keeps the slice reference
  type ProfileState = { user: { name: string }; unrelated: number };
  const profile = atom<ProfileState>({ user: { name: 'Ada' }, unrelated: 0 }, { scope: sc1 });
  const [prefix, setPrefix] = createSignal('');
  const seenSlices: { name: string }[] = [];
  const selectorView = mount(() =>
    createComponent(() => {
      const slice = useSelector(
        profile,
        (s) => ({ name: `${prefix()}${s.user.name}` }),
        (a, b) => a.name === b.name,
      );
      createEffect(
        () => slice(),
        (value) => {
          seenSlices.push(value);
        },
      );
      return text(() => slice().name);
    }, {}),
  );
  assert.strictEqual(selectorView.el.textContent, 'Ada');
  assert.strictEqual(seenSlices.length, 1);

  profile.set((prev) => ({ ...prev, unrelated: prev.unrelated + 1 }));
  flush();
  assert.strictEqual(seenSlices.length, 1);

  profile.set((prev) => ({ ...prev, user: { name: 'Grace' } }));
  flush();
  assert.strictEqual(selectorView.el.textContent, 'Grace');
  assert.strictEqual(seenSlices.length, 2);

  // Selector closures over Solid signals stay reactive
  setPrefix('Dr. ');
  flush();
  assert.strictEqual(selectorView.el.textContent, 'Dr. Grace');
  profile.set((prev) => ({ ...prev, user: { name: 'Hopper' } }));
  flush();
  assert.strictEqual(selectorView.el.textContent, 'Dr. Hopper');
  selectorView.dispose();
  assert.strictEqual(subLinkCount(profile), 0);

  // 4) Reactive sources: an accessor argument switches the subscription
  const left = atom('left-1', { scope: sc1 });
  const right = atom('right-1', { scope: sc1 });
  const [active, setActive] = createSignal<Atom<string>>(left);
  const sourceView = mount(() =>
    createComponent(() => {
      const value = useSignal(active);
      const upper = useSelector(active, (v) => v.toUpperCase());
      return text(() => `${value()}|${upper()}`);
    }, {}),
  );
  assert.strictEqual(sourceView.el.textContent, 'left-1|LEFT-1');
  assert.strictEqual(subLinkCount(left), 2);
  assert.strictEqual(subLinkCount(right), 0);

  setActive(right);
  flush();
  assert.strictEqual(sourceView.el.textContent, 'right-1|RIGHT-1');
  assert.strictEqual(subLinkCount(left), 0);
  assert.strictEqual(subLinkCount(right), 2);

  right.set('right-2');
  left.set('left-2');
  flush();
  assert.strictEqual(sourceView.el.textContent, 'right-2|RIGHT-2');
  sourceView.dispose();
  assert.strictEqual(subLinkCount(right), 0);

  // 5) Writes issued from inside Solid-owned scopes (memo / effect compute) are accepted:
  //    the internal notification signal opts into owned writes.
  const owned = atom(0, { scope: sc1 });
  const [tick, setTick] = createSignal(0);
  const ownedSeen: number[] = [];
  const disposeOwned = createRoot((dispose) => {
    const value = useSignal(owned);
    createMemo(() => {
      owned.set(tick() * 10);
      return tick();
    });
    createEffect(
      () => value(),
      (v) => {
        ownedSeen.push(v);
      },
    );
    return dispose;
  });
  flush();
  setTick(1);
  flush();
  setTick(2);
  flush();
  assert.deepStrictEqual(ownedSeen, [0, 10, 20]);
  disposeOwned();
  assert.strictEqual(subLinkCount(owned), 0);

  // 6) Function-valued and plain `{ get }` signals read through untouched
  const handler = atom<() => string>(first, { scope: sc1 });
  const base = atom(2, { scope: sc1 });
  const plain: ReadableSignal<number> = { get: () => base.get() * 100 };
  const plainSeen: string[] = [];
  const disposePlain = createRoot((dispose) => {
    const fn = useSignal(handler);
    const value = useSignal(plain, { scope: sc1 });
    assert.strictEqual(fn(), first);
    createEffect(
      () => `${fn()()}:${value()}`,
      (v) => {
        plainSeen.push(v);
      },
    );
    return dispose;
  });
  flush();
  handler.set(() => second);
  base.set(3);
  flush();
  assert.deepStrictEqual(plainSeen, ['first:200', 'second:300']);
  disposePlain();
  assert.strictEqual(subLinkCount(handler), 0);
  assert.strictEqual(subLinkCount(base), 0);

  // 7) Object / deep stores + tearing-freedom across sibling consumers and optimistic layers
  const tearScope = createScope();
  const baseNum = atom(1, { scope: tearScope });
  const scaled = computed(() => baseNum.get() * 10, { scope: tearScope });
  const tearStore = createObjectStore(tearScope, { v: 1, tag: 'ok' });
  const deepStore = createDeepStore(tearScope, { nested: { v: 1 } });
  const tearView = mount(() =>
    provide(tearScope, () =>
      createComponent(() => {
        const a = useSignal(baseNum);
        const b = useSignal(scaled);
        const c = useSelector(tearStore, (s) => s.v * 10);
        const d = useSelector(deepStore, (s) => s.nested.v * 10);
        return text(() => `${a()}|${b()}|${c()}|${d()}`);
      }, {}),
    ),
  );
  const assertNoTearing = (): void => {
    const parts = (tearView.el.textContent ?? '').split('|').map(Number);
    for (const part of parts.slice(1)) {
      assert.strictEqual(part, parts[0]! * 10, `Torn render detected: ${tearView.el.textContent}`);
    }
  };
  assertNoTearing();
  for (let step = 2; step <= 8; step++) {
    batch(() => {
      baseNum.set(step);
      tearStore.setKey('v', step);
      deepStore.setKey('nested', { v: step });
    }, tearScope);
    flush();
    assertNoTearing();
  }
  const layer = createOptimisticLayer(tearScope);
  batch(() => {
    layer.update(baseNum, (n) => n + 5);
    layer.update(tearStore.field('v'), (n) => n + 5);
    deepStore.setKey('nested', { v: 13 });
  }, tearScope);
  flush();
  assert.strictEqual(tearView.el.textContent, '13|130|130|130');
  batch(() => {
    layer.revert();
    deepStore.setKey('nested', { v: 8 });
  }, tearScope);
  flush();
  assert.strictEqual(tearView.el.textContent, '8|80|80|80');
  tearView.dispose();
  assert.strictEqual(subLinkCount(baseNum), 0);
  assert.strictEqual(subLinkCount(scaled), 0);
  assert.strictEqual(subLinkCount((tearStore as unknown as { _dep: unknown })._dep), 0);
  assert.strictEqual(subLinkCount((deepStore as unknown as { _dep: unknown })._dep), 0);

  // useSelector with ObjectStore uses subscribeField (unrelated keys do not trigger re-eval)
  {
    const fScope = createScope();
    const fStore = createObjectStore({ a: 1, b: 'init' }, fScope);
    let selCalls = 0;
    const fView = mount(() => {
      const a = useSelector(
        fStore,
        (s) => {
          selCalls++;
          return s.a;
        },
        { scope: fScope },
      );
      return text(() => String(a()));
    });
    assert.strictEqual(fView.el.textContent, '1');
    const baseSelCalls = selCalls;
    fStore.setKey('b', 'changed');
    flush();
    assert.strictEqual(selCalls, baseSelCalls);
    fStore.setKey('a', 5);
    flush();
    assert.strictEqual(fView.el.textContent, '5');
    assert.ok(selCalls > baseSelCalls);
    fView.dispose();
    disposeScope(fScope);
  }

  // ScopeProvider without a scope, useScoped, option objects, misuse errors
  {
    const scopedModel = scoped((scope) => ({ scope, n: atom(1, { scope: scope }) }));
    const scopesSeen: ReactiveScope[] = [];
    function ModelView(props: { override?: ReactiveScope }): SolidElement {
      const override = untrack(() => props.override);
      const m = useScoped(scopedModel, { scope: override });
      scopesSeen.push(m.scope);
      const n = useSignal(m.n, { scope: override });
      const twice = useSelector(m.n, (v) => v * 2, { equals: Object.is });
      return text(() => `${n()}:${twice()}`);
    }
    const ownedView = mount(() => own(() => createComponent(ModelView, {})));
    const ownedScope = scopesSeen.at(-1)!;
    assert.notStrictEqual(ownedScope, defaultScope);
    assert.strictEqual(ownedScope.mode, 'client');
    scopedModel(ownedScope).n.set(2);
    flush();
    assert.strictEqual(ownedView.el.textContent, '2:4');
    ownedView.dispose();
    assert.strictEqual(
      ownedScope.disposed,
      true,
      'disposal of the owner disposes the ownedScope scope',
    );

    const parent = createScope();
    const outer = createScope();
    const nestedView = mount(() =>
      provide(parent, () => [
        own(() => createComponent(ModelView, {}), 'ssr'),
        createComponent(ModelView, { override: outer }),
        own(() => createComponent(ModelView, {})),
      ]),
    );
    // Provider children are evaluated lazily, so identify the three scopes by what they are
    const nested = scopesSeen.slice(-3);
    assert.ok(nested.includes(outer));
    assert.strictEqual(nested.filter((sc) => sc.mode === 'ssr').length, 1);
    const cascaded = nested.find((sc) => sc !== outer && sc.mode === 'client')!;
    assert.notStrictEqual(cascaded, parent);
    disposeScope(parent);
    assert.strictEqual(cascaded.disposed, true, 'disposing the enclosing scope cascades');
    nestedView.dispose();
    assert.throws(
      () => mount(() => provide(parent, () => null)),
      /\[@zwire\/solid\] ScopeProvider received a disposed scope/,
    );
    disposeScope(outer);
  }

  // Collections, resources and hydration through the mirror subpaths
  {
    const flow = flowFixture(createScope());
    const flowView = mount(() =>
      provide(flow.scope, () =>
        createComponent(HydrationBoundary, {
          state: flow.state,
          get children(): SolidElement {
            return createComponent(() => {
              const [offset, setOffset] = createSignal(0);
              const top = useCollectionTopK(flow.orders, 2);
              const page = useCollectionRange(flow.orders, offset, 2);
              const item = useCollectionItem(flow.orders, 1);
              const size = useCollectionSize(flow.orders);
              const ledger = useCollectionRange(flow.ledger, 0, 5);
              const remoteProfile = useResource(flow.profile);
              const title = useSignal(useScoped(flowModel).title);
              flow.expose({
                setOffset,
                refetch: remoteProfile.refetch,
                mutate: remoteProfile.mutate,
              });
              return text(() =>
                describeFlow({
                  top: top(),
                  page: page(),
                  item: item(),
                  size: size(),
                  ledger: ledger(),
                  status: remoteProfile.status(),
                  data: remoteProfile.data(),
                  error: remoteProfile.error(),
                  pending: remoteProfile.pending(),
                  title: title(),
                }),
              );
            }, {});
          },
        }),
      ),
    );
    await flow.exercise({
      text: () => flowView.el.textContent,
      async apply(change): Promise<void> {
        change?.();
        flush();
        await new Promise((resolve) => setTimeout(resolve, 0));
        flush();
      },
      async unmount(): Promise<void> {
        flowView.dispose();
      },
    });
    disposeScope(flow.scope);

    // A later snapshot is applied when the accessor changes; the same object never twice
    const hydScope = createScope();
    const firstState = { title: 'one' };
    const [incoming, setIncoming] = createSignal<{ title: string }>(firstState);
    const hydView = mount(() =>
      createComponent(() => {
        useHydrate(incoming, { scope: hydScope });
        const title = useSignal(flowModel(hydScope).title);
        return text(title);
      }, {}),
    );
    assert.strictEqual(hydView.el.textContent, 'one');
    setIncoming({ title: 'two' });
    flush();
    assert.strictEqual(hydView.el.textContent, 'two');
    setIncoming(firstState);
    flush();
    assert.strictEqual(hydView.el.textContent, 'two');
    hydView.dispose();
    disposeScope(hydScope);

    // useSuspenseResource: <Loading> fallback on the first load, last value while refreshing,
    // and a load error reaching <Errored>
    const susScope = createScope();
    const loads: { resolve(v: string): void; reject(e: unknown): void }[] = [];
    const remote = resource(
      () =>
        new Promise<string>((resolve, reject) => {
          loads.push({ resolve, reject });
        }),
      { scope: susScope, lazy: true },
    );
    const susView = mount(() =>
      createComponent(Errored, {
        fallback: (err: () => unknown) => text(() => `failed:${(err() as Error).message}`),
        get children(): SolidElement {
          return createComponent(Loading, {
            fallback: 'loading',
            get children(): SolidElement {
              return createComponent(() => text(useSuspenseResource(remote)), {});
            },
          });
        },
      }),
    );
    await settle();
    assert.strictEqual(susView.el.textContent, 'loading');
    loads.shift()!.resolve('v1');
    await settle();
    assert.strictEqual(susView.el.textContent, 'v1');
    remote.refetch();
    await settle();
    assert.strictEqual(susView.el.textContent, 'v1', 'refreshing keeps the last value');
    loads.shift()!.resolve('v2');
    await settle();
    assert.strictEqual(susView.el.textContent, 'v2');
    remote.refetch();
    loads.shift()!.reject(new Error('down'));
    await settle();
    assert.strictEqual(susView.el.textContent, 'failed:down');
    susView.dispose();
    disposeScope(susScope);

    // useSyncBridge: lifecycle-bound connect, enabled toggle, and owner cleanup
    {
      const syncScope = createScope();
      const synced = hydratable('solidSync', 0, { scope: syncScope });
      const pushed: StatePatch[][] = [];
      let remoteDeliver: ((patches: readonly StatePatch[]) => void) | undefined;
      let connects = 0;
      let disconnects = 0;
      const adapter: SyncAdapter = {
        push(patches) {
          pushed.push([...patches]);
        },
        subscribe(listener) {
          connects++;
          remoteDeliver = listener;
          return () => {
            disconnects++;
            if (remoteDeliver === listener) remoteDeliver = undefined;
          };
        },
      };
      const [enabled, setEnabled] = createSignal(true);
      const syncView = mount(() =>
        createComponent(ScopeProvider, {
          scope: syncScope,
          get children(): SolidElement {
            return createComponent(() => {
              useSyncBridge(adapter, { enabled });
              const val = useSignal(synced);
              return text(() => String(val()));
            }, {});
          },
        }),
      );
      flush();
      assert.strictEqual(connects, 1);
      assert.strictEqual(syncView.el.textContent, '0');
      synced.set(7);
      assert.strictEqual(pushed.length, 1);
      assert.strictEqual(pushed[0]![0]!.value, 7);
      remoteDeliver!([{ key: 'solidSync', value: 21, origin: 'remote', txId: 'srv_s1' }]);
      flush();
      assert.strictEqual(syncView.el.textContent, '21');
      setEnabled(false);
      flush();
      assert.strictEqual(disconnects, 1);
      setEnabled(true);
      flush();
      assert.strictEqual(connects, 2);
      syncView.dispose();
      assert.strictEqual(disconnects, 2);
      disposeScope(syncScope);
    }

    // DevtoolsPanel: forwards includeValues and editable for inline primitive editing
    {
      const dtScope = createScope();
      const dtView = mount(() =>
        createComponent(ScopeProvider, {
          scope: dtScope,
          get children(): SolidElement {
            return createComponent(DevtoolsPanel, { includeValues: true, editable: true });
          },
        }),
      );
      flush();
      const editableCount = atom(8, { scope: dtScope, label: 'SolidCount' });
      editableCount.set(9);
      await new Promise((resolve) => setTimeout(resolve, 30));
      const shadow = dtView.el.querySelector('.zwire-devtools')!.shadowRoot!;
      const card = [...shadow.querySelectorAll<HTMLButtonElement>('.node')].find((n) =>
        n.textContent?.includes('SolidCount'),
      )!;
      card.click();
      const form = shadow.querySelector<HTMLFormElement>('aside form.editor')!;
      const input = form.querySelector<HTMLInputElement>('input')!;
      assert.strictEqual(input.value, '9');
      input.value = '27';
      form.dispatchEvent(new window.Event('submit', { cancelable: true }) as unknown as Event);
      assert.strictEqual(editableCount.get(), 27);
      dtView.dispose();
      disposeScope(dtScope);
    }
  }

  // Solid's development build must not have reported any diagnostic (owned write, strict read, ...)
  assert.deepStrictEqual(diagnostics.messages, []);
} finally {
  diagnostics.restore();
  await closeDom();
}
