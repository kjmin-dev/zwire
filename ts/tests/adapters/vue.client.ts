import { closeDom, window } from './dom.ts';
import assert from 'node:assert/strict';
import {
  useCollectionItem,
  useCollectionRange,
  useCollectionSize,
  useCollectionTopK,
} from '@zwire/vue/collections';
import { HydrationBoundary, useHydrate, useSyncBridge } from '@zwire/vue/protocol';
import { DevtoolsPanel } from '@zwire/vue/devtools';
import { useResource, useSuspenseResource } from '@zwire/vue/resource';
import { resource } from '@zwire/core/resource';
import type { StatePatch, SyncAdapter } from '@zwire/core/protocol';
import { describeFlow, flowFixture, flowModel } from './flows.ts';
import { useDraft, useOptimisticAction, useOptimisticLayer } from '@zwire/vue/tx';
import { describeState, transactionFixture } from './transactions.ts';
import {
  Suspense,
  createApp,
  createSSRApp,
  defineComponent,
  effectScope,
  h,
  isReactive,
  nextTick,
  onErrorCaptured,
  ref,
  shallowRef,
  watchEffect,
  type Component,
} from 'vue';
import { renderToString } from 'vue/server-renderer';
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
import { dehydrate, hydratable, hydrate } from '@zwire/core/protocol';
import { createDeepStore, createObjectStore } from '@zwire/core/store';
import {
  ScopeKey,
  ScopeProvider,
  provideScope,
  useAtom,
  useSignal,
  useSelector,
  useScope,
  useScoped,
} from '@zwire/vue';
import { captureDiagnostics, subLinkCount } from './harness.ts';

function mountInto(root: Component): { el: HTMLElement; unmount(): void } {
  const el = window.document.createElement('div') as unknown as HTMLElement;
  const app = createApp(root);
  app.mount(el);
  return { el, unmount: () => app.unmount() };
}

const first = (): string => 'first';
const second = (): string => 'second';

const diagnostics = captureDiagnostics();
try {
  const fixture = transactionFixture(createScope());
  const managed = mountInto({
    render: () =>
      h(ScopeProvider, { scope: fixture.scope }, () =>
        h(
          defineComponent({
            setup() {
              const model = useAtom(fixture.count);
              const top = useCollectionTopK(fixture.rows, 1);
              const layer = useOptimisticLayer();
              const draft = useDraft();
              const action = useOptimisticAction(fixture.actionFn, fixture.actionOptions);
              fixture.expose({
                layer,
                draft,
                action,
                set: (value) => {
                  model.value = value;
                },
              });
              return () =>
                h(
                  'span',
                  describeState({
                    value: model.value,
                    top: top.value,
                    active: layer.active.value,
                    draft: draft.open.value ? draft.get(fixture.count) : undefined,
                    pending: action.pending.value,
                    error: action.error.value,
                  }),
                );
            },
          }),
        ),
      ),
  });
  await fixture.exercise({
    text: () => managed.el.textContent,
    async apply(change): Promise<void> {
      change?.();
      await nextTick();
      await nextTick();
    },
    async unmount(): Promise<void> {
      managed.unmount();
    },
  });

  // 1) Scope resolution: default, ScopeProvider, provideScope(), app.provide(ScopeKey), override
  const sc1 = createScope();
  const sc2 = createScope();
  const ownerScope = shallowRef(sc1);
  const firstCount = atom(1, { scope: sc1 });
  const nextCount = atom(2, { scope: sc2 });
  let held!: ReturnType<typeof useOptimisticLayer>;
  const TransactionProbe = defineComponent({
    setup() {
      held = useOptimisticLayer();
      return () => null;
    },
  });
  const owned = mountInto({
    render: () => h(ScopeProvider, { scope: ownerScope.value }, () => h(TransactionProbe)),
  });
  held.update(firstCount, (n) => n * 3);
  assert.strictEqual(held.active.value, true);
  ownerScope.value = sc2;
  await nextTick();
  assert.equal(firstCount.get(), 1, 'replacing the provided scope reverts the open layer');
  assert.strictEqual(held.active.value, false);
  held.update(nextCount, (n) => n * 3);
  assert.equal(nextCount.get(), 6);
  owned.unmount();
  assert.equal(nextCount.get(), 2);
  assert.throws(
    () => useOptimisticLayer(),
    /\[@zwire\/vue\] useOptimisticLayer\(\) must be called/,
  );

  const observed: ReactiveScope[] = [];
  const ScopeProbe = defineComponent({
    props: { override: { type: Object, default: undefined } },
    setup(props) {
      observed.push((props.override as ReactiveScope | undefined) ?? useScope());
      return () => null;
    },
  });

  mountInto({ render: () => h(ScopeProbe) }).unmount();
  assert.strictEqual(observed.at(-1), defaultScope);

  mountInto({ render: () => h(ScopeProvider, { scope: sc1 }, () => h(ScopeProbe)) }).unmount();
  assert.strictEqual(observed.at(-1), sc1);

  mountInto({
    setup() {
      provideScope(sc2);
      return () => h(ScopeProbe);
    },
  }).unmount();
  assert.strictEqual(observed.at(-1), sc2);

  const pluginApp = createApp({ render: () => h(ScopeProbe) });
  pluginApp.provide(ScopeKey, sc1);
  pluginApp.mount(window.document.createElement('div') as unknown as HTMLElement);
  pluginApp.unmount();
  assert.strictEqual(observed.at(-1), sc1);

  mountInto({
    render: () => h(ScopeProvider, { scope: sc1 }, () => h(ScopeProbe, { override: sc2 })),
  }).unmount();
  assert.strictEqual(observed.at(-1), sc2);

  // Outside any injection context the default scope is used without warnings
  assert.strictEqual(useScope(), defaultScope);

  // 2) useSignal: reactive updates, batch coalescing into one render, computed sources
  const count = atom(1, { scope: sc1 });
  const doubled = computed(() => count.get() * 2, { scope: sc1 });
  let signalRenders = 0;
  const signalView = mountInto({
    render: () =>
      h(ScopeProvider, { scope: sc1 }, () =>
        h(
          defineComponent({
            setup() {
              const c = useSignal(count);
              const d = useSignal(doubled);
              return () => {
                signalRenders++;
                return h('span', `${c.value}/${d.value}`);
              };
            },
          }),
        ),
      ),
  });
  assert.strictEqual(signalView.el.textContent, '1/2');
  assert.strictEqual(subLinkCount(count), 2);
  const rendersBeforeBatch = signalRenders;
  batch(() => {
    count.set(2);
    count.set(3);
    count.set(4);
  }, sc1);
  await nextTick();
  assert.strictEqual(signalView.el.textContent, '4/8');
  assert.strictEqual(signalRenders, rendersBeforeBatch + 1);
  signalView.unmount();
  assert.strictEqual(subLinkCount(count), 0);
  assert.strictEqual(subLinkCount(doubled), 0);

  // 3) useSelector: custom equals skips unrelated updates and keeps the slice reference
  type ProfileState = { user: { name: string }; unrelated: number };
  const profile = atom<ProfileState>({ user: { name: 'Ada' }, unrelated: 0 }, { scope: sc1 });
  const prefix = ref('');
  let selectorRenders = 0;
  const seenSlices: { name: string }[] = [];
  const selectorView = mountInto(
    defineComponent({
      setup() {
        const slice = useSelector(
          profile,
          (s) => ({ name: `${prefix.value}${s.user.name}` }),
          (a, b) => a.name === b.name,
        );
        return () => {
          selectorRenders++;
          seenSlices.push(slice.value);
          return h('span', slice.value.name);
        };
      },
    }),
  );
  assert.strictEqual(selectorView.el.textContent, 'Ada');
  assert.strictEqual(selectorRenders, 1);

  profile.set((prev) => ({ ...prev, unrelated: prev.unrelated + 1 }));
  await nextTick();
  assert.strictEqual(selectorRenders, 1);

  profile.set((prev) => ({ ...prev, user: { name: 'Grace' } }));
  await nextTick();
  assert.strictEqual(selectorView.el.textContent, 'Grace');
  assert.strictEqual(selectorRenders, 2);
  assert.notStrictEqual(seenSlices[1], seenSlices[0]);

  // Selector closures over Vue state stay reactive
  prefix.value = 'Dr. ';
  await nextTick();
  assert.strictEqual(selectorView.el.textContent, 'Dr. Grace');
  profile.set((prev) => ({ ...prev, user: { name: 'Hopper' } }));
  await nextTick();
  assert.strictEqual(selectorView.el.textContent, 'Dr. Hopper');
  selectorView.unmount();
  assert.strictEqual(subLinkCount(profile), 0);

  // 4) Reactive sources: a ref / getter argument switches the subscription
  const left = atom('left-1', { scope: sc1 });
  const right = atom('right-1', { scope: sc1 });
  const active = ref<Atom<string>>(left);
  const sourceView = mountInto(
    defineComponent({
      setup() {
        const viaRef = useSignal(active);
        const viaGetter = useSelector(
          () => active.value,
          (v) => v.toUpperCase(),
        );
        return () => h('span', `${viaRef.value}|${viaGetter.value}`);
      },
    }),
  );
  assert.strictEqual(sourceView.el.textContent, 'left-1|LEFT-1');
  assert.strictEqual(subLinkCount(left), 2);
  assert.strictEqual(subLinkCount(right), 0);

  active.value = right;
  await nextTick();
  assert.strictEqual(sourceView.el.textContent, 'right-1|RIGHT-1');
  assert.strictEqual(subLinkCount(left), 0);
  assert.strictEqual(subLinkCount(right), 2);

  right.set('right-2');
  left.set('left-2');
  await nextTick();
  assert.strictEqual(sourceView.el.textContent, 'right-2|RIGHT-2');
  sourceView.unmount();
  assert.strictEqual(subLinkCount(right), 0);

  // 5) useAtom: two-way ref (v-model contract), including function-valued atoms
  const draft = atom('a', { scope: sc1 });
  const handler = atom<() => string>(first, { scope: sc1 });
  let model!: ReturnType<typeof useAtom<string>>;
  let handlerModel!: ReturnType<typeof useAtom<() => string>>;
  const modelView = mountInto(
    defineComponent({
      setup() {
        model = useAtom(draft);
        handlerModel = useAtom(handler);
        return () => h('span', `${model.value}:${handlerModel.value()}`);
      },
    }),
  );
  assert.strictEqual(modelView.el.textContent, 'a:first');
  model.value = 'b';
  assert.strictEqual(draft.get(), 'b');
  handlerModel.value = second;
  assert.strictEqual(handler.get(), second);
  await nextTick();
  assert.strictEqual(modelView.el.textContent, 'b:second');
  draft.set('c');
  await nextTick();
  assert.strictEqual(modelView.el.textContent, 'c:second');
  modelView.unmount();
  assert.strictEqual(subLinkCount(draft), 0);
  assert.strictEqual(subLinkCount(handler), 0);

  // 6) Object / deep store snapshots are read through, never deeply proxied by Vue
  const objStore = createObjectStore(sc1, { label: 'obj-1', extra: 0 });
  const deepStore = createDeepStore(sc1, { nested: { label: 'deep-1' }, extra: 0 });
  let objSnap!: ReturnType<typeof useSignal<{ label: string; extra: number }>>;
  const storeView = mountInto(
    defineComponent({
      setup() {
        objSnap = useSignal(objStore);
        const deepLabel = useSelector(deepStore, (s) => s.nested.label);
        return () => h('span', `${objSnap.value.label}|${deepLabel.value}`);
      },
    }),
  );
  assert.strictEqual(storeView.el.textContent, 'obj-1|deep-1');
  assert.strictEqual(objSnap.value, objStore.get());
  assert.strictEqual(isReactive(objSnap.value), false);
  objStore.setKey('label', 'obj-2');
  deepStore.setKey('nested', { label: 'deep-2' });
  await nextTick();
  assert.strictEqual(storeView.el.textContent, 'obj-2|deep-2');
  storeView.unmount();
  assert.strictEqual(subLinkCount((objStore as unknown as { _dep: unknown })._dep), 0);
  assert.strictEqual(subLinkCount((deepStore as unknown as { _dep: unknown })._dep), 0);

  // 7) Standalone effectScope usage (composables / stores outside components)
  const standalone = atom(10, { scope: sc1 });
  const seen: number[] = [];
  const es = effectScope();
  es.run(() => {
    const value = useSignal(standalone);
    watchEffect(() => seen.push(value.value), { flush: 'sync' });
  });
  standalone.set(11);
  standalone.set(12);
  assert.deepStrictEqual(seen, [10, 11, 12]);
  assert.strictEqual(subLinkCount(standalone), 1);
  es.stop();
  standalone.set(13);
  assert.deepStrictEqual(seen, [10, 11, 12]);
  assert.strictEqual(subLinkCount(standalone), 0);

  // Plain `{ get }` signals (non-node sources) are bridged through an internal computed
  const base = atom(2, { scope: sc1 });
  const plain: ReadableSignal<number> = { get: () => base.get() * 100 };
  const plainScope = effectScope();
  const plainSeen: number[] = [];
  plainScope.run(() => {
    const value = useSignal(plain, { scope: sc1 });
    watchEffect(() => plainSeen.push(value.value), { flush: 'sync' });
  });
  base.set(3);
  assert.deepStrictEqual(plainSeen, [200, 300]);
  plainScope.stop();
  assert.strictEqual(subLinkCount(base), 0);

  // 8) SSR renderToString -> dehydrate -> JSON -> hydrate -> createSSRApp hydration E2E
  const HydratedApp = defineComponent({
    props: { title: { type: Object, required: true }, clicks: { type: Object, required: true } },
    setup(props) {
      const t = useSignal(props.title as Atom<string>);
      const c = useSignal(props.clicks as Atom<number>);
      return () => h('section', { id: 'ssr-app' }, `${t.value}#${c.value}`);
    },
  });
  const serverScope = createScope({ mode: 'ssr' });
  const serverTitle = hydratable('title', 'SSR-Ada', { scope: serverScope });
  const serverClicks = hydratable('clicks', 7, { scope: serverScope });
  const ssrHtml = await renderToString(
    createSSRApp({
      render: () =>
        h(ScopeProvider, { scope: serverScope }, () =>
          h(HydratedApp, { title: serverTitle, clicks: serverClicks }),
        ),
    }),
  );
  assert.ok(ssrHtml.includes('<section id="ssr-app">SSR-Ada#7</section>'));
  const wirePayload = JSON.stringify(dehydrate(serverScope));

  const clientScope = createScope();
  hydrate(clientScope, JSON.parse(wirePayload) as Record<string, unknown>);
  const clientTitle = hydratable('title', 'fallback', { scope: clientScope });
  const clientClicks = hydratable('clicks', 0, { scope: clientScope });
  const hydrateContainer = window.document.createElement('div') as unknown as HTMLElement;
  hydrateContainer.innerHTML = ssrHtml;
  const hydratedApp = createSSRApp({
    render: () =>
      h(ScopeProvider, { scope: clientScope }, () =>
        h(HydratedApp, { title: clientTitle, clicks: clientClicks }),
      ),
  });
  hydratedApp.mount(hydrateContainer);
  assert.strictEqual(hydrateContainer.textContent, 'SSR-Ada#7');
  clientClicks.set((n) => n + 1);
  clientTitle.set('Hydrated-Grace');
  await nextTick();
  assert.strictEqual(hydrateContainer.textContent, 'Hydrated-Grace#8');
  hydratedApp.unmount();
  assert.strictEqual(subLinkCount(clientTitle), 0);
  assert.strictEqual(subLinkCount(clientClicks), 0);

  // 9) Reactive ScopeProvider `:scope` swap, sync reactive source switch, and no orphan leaks
  const dynScope = ref<ReactiveScope>(sc1);
  const ssrScope = createScope({ mode: 'ssr' });
  const scopedAtom = atom(1, { scope: sc1 });
  const dynProviderView = mountInto(
    defineComponent({
      setup() {
        return () =>
          h(ScopeProvider, { scope: dynScope.value }, () =>
            h(
              defineComponent({
                setup() {
                  const val = useSignal(scopedAtom);
                  return () => h('span', String(val.value));
                },
              }),
            ),
          );
      },
    }),
  );
  assert.strictEqual(dynProviderView.el.textContent, '1');
  assert.strictEqual(subLinkCount(scopedAtom), 1);
  dynScope.value = ssrScope;
  await nextTick();
  assert.strictEqual(subLinkCount(scopedAtom), 0); // switched to SSR scope -> unsubscribed
  dynScope.value = sc1;
  await nextTick();
  assert.strictEqual(subLinkCount(scopedAtom), 1); // re-subscribed on client scope
  dynProviderView.unmount();
  assert.strictEqual(subLinkCount(scopedAtom), 0);

  // Sync source switch catches immediate synchronous write before microtask flush
  const sigA = atom('a0', { scope: sc1 });
  const sigB = atom('b0', { scope: sc1 });
  const curSig = ref<Atom<string>>(sigA);
  const syncSwitchView = mountInto(
    defineComponent({
      setup() {
        const val = useSignal(curSig);
        return () => h('span', val.value);
      },
    }),
  );
  assert.strictEqual(syncSwitchView.el.textContent, 'a0');
  curSig.value = sigB;
  sigB.set('b1'); // synchronous write before nextTick!
  await nextTick();
  assert.strictEqual(syncSwitchView.el.textContent, 'b1');
  syncSwitchView.unmount();
  assert.strictEqual(subLinkCount(sigA), 0);
  assert.strictEqual(subLinkCount(sigB), 0);

  // Outside any effect scope a composable could never update, so it reports the misuse
  const orphanAtom = atom(42, { scope: sc1 });
  assert.throws(
    () => useSignal(orphanAtom, { scope: sc1 }),
    /\[@zwire\/vue\] useSignal\(\) must be called inside setup\(\) or an effect scope/,
  );
  assert.throws(() => useAtom(orphanAtom), /\[@zwire\/vue\] useAtom\(\)/);
  assert.throws(() => useSelector(orphanAtom, (n) => n), /\[@zwire\/vue\] useSelector\(\)/);
  assert.strictEqual(subLinkCount(orphanAtom), 0);

  // useSelector with ObjectStore uses subscribeField (unrelated keys do not trigger re-eval)
  {
    const fScope = createScope();
    const fStore = createObjectStore({ a: 1, b: 'init' }, fScope);
    let selCalls = 0;
    let renders = 0;
    const fView = mountInto(
      defineComponent({
        setup() {
          const a = useSelector(
            fStore,
            (s) => {
              selCalls++;
              return s.a;
            },
            { scope: fScope },
          );
          return () => {
            renders++;
            return h('span', String(a.value));
          };
        },
      }),
    );
    assert.strictEqual(fView.el.textContent, '1');
    const baseRenders = renders;
    const baseSelCalls = selCalls;
    fStore.setKey('b', 'changed');
    await nextTick();
    assert.strictEqual(renders, baseRenders);
    assert.strictEqual(selCalls, baseSelCalls);
    fStore.setKey('a', 7);
    await nextTick();
    assert.strictEqual(fView.el.textContent, '7');
    assert.strictEqual(renders, baseRenders + 1);
    assert.ok(selCalls > baseSelCalls);
    fView.unmount();
    disposeScope(fScope);
  }

  // ScopeProvider / provideScope() without a scope, useScoped, option objects, misuse errors
  {
    const scopedModel = scoped((scope) => ({ scope, n: atom(1, { scope: scope }) }));
    const scopesSeen: ReactiveScope[] = [];
    const ModelView = defineComponent({
      props: ['override'],
      setup(props) {
        const override = props.override as ReactiveScope | undefined;
        const m = useScoped(scopedModel, { scope: override });
        scopesSeen.push(m.scope);
        const n = useSignal(m.n, { scope: override });
        const twice = useSelector(m.n, (v) => v * 2, { equals: Object.is });
        return () => h('span', `${n.value}:${twice.value}`);
      },
    });
    const ownedView = mountInto({ render: () => h(ScopeProvider, null, () => h(ModelView)) });
    const ownedScope = scopesSeen.at(-1)!;
    assert.notStrictEqual(ownedScope, defaultScope);
    assert.strictEqual(ownedScope.mode, 'client');
    scopedModel(ownedScope).n.set(2);
    await nextTick();
    assert.strictEqual(ownedView.el.textContent, '2:4');
    ownedView.unmount();
    assert.strictEqual(ownedScope.disposed, true, 'unmount disposes the ownedScope scope');

    // The enclosing scope holds a mounted provider and lets go of an unmounted one
    const enclosing = createScope();
    const heldBy = (): number =>
      (enclosing as unknown as { _cleanups?: Set<unknown> })._cleanups?.size ?? 0;
    const heldView = mountInto({
      render: () => h(ScopeProvider, { scope: enclosing }, () => h(ScopeProvider, null, () => 'x')),
    });
    assert.strictEqual(heldBy(), 1);
    heldView.unmount();
    assert.strictEqual(heldBy(), 0);

    // ...including the scopes a provider creates while rendering, as its `scope` prop comes and goes
    const given = shallowRef<ReactiveScope | undefined>();
    const elsewhere = createScope();
    const toggled = mountInto({
      render: () =>
        h(ScopeProvider, { scope: enclosing }, () =>
          h(ScopeProvider, { scope: given.value }, () => h(ModelView)),
        ),
    });
    for (let i = 0; i < 20; i++) {
      given.value = i % 2 === 0 ? elsewhere : undefined;
      await nextTick();
    }
    assert.strictEqual(heldBy(), 1);
    toggled.unmount();
    assert.strictEqual(heldBy(), 0);
    disposeScope(elsewhere);

    // A pending <Suspense> subtree already ends with the enclosing scope
    let waiting: ReactiveScope | undefined;
    const pendingView = mountInto({
      render: () =>
        h(ScopeProvider, { scope: enclosing }, () =>
          h(Suspense, null, {
            default: () =>
              h(
                defineComponent({
                  async setup() {
                    waiting = provideScope();
                    await new Promise<void>(() => {});
                    return () => 'never';
                  },
                }),
              ),
          }),
        ),
    });
    disposeScope(enclosing);
    assert.strictEqual(waiting!.disposed, true);
    pendingView.unmount();

    // `mode` applies to the ownedScope scope, `options.scope` overrides, and the parent cascades
    const parent = createScope();
    const outer = createScope();
    let provided: ReactiveScope | undefined;
    const nestedView = mountInto({
      render: () =>
        h(ScopeProvider, { scope: parent }, () => [
          h(ScopeProvider, { mode: 'ssr' }, () => h(ModelView)),
          h(ModelView, { override: outer }),
          h(
            defineComponent({
              setup() {
                provided = provideScope();
                assert.strictEqual(useScope(), parent, 'provideScope() provides to descendants');
                return () => h(ModelView);
              },
            }),
          ),
        ]),
    });
    assert.strictEqual(scopesSeen.at(-3)!.mode, 'ssr');
    assert.strictEqual(scopesSeen.at(-2), outer);
    assert.strictEqual(scopesSeen.at(-1), provided);
    assert.notStrictEqual(provided, parent);
    disposeScope(parent);
    assert.strictEqual(provided!.disposed, true, 'disposing the enclosing scope cascades');
    assert.strictEqual(scopesSeen.at(-3)!.disposed, true);
    nestedView.unmount();
    assert.throws(
      () => effectScope().run(() => provideScope(parent)),
      /\[@zwire\/vue\] provideScope\(\) received a disposed scope/,
    );
    disposeScope(outer);
  }

  // Collections, resources and hydration through the mirror subpaths
  {
    const flow = flowFixture(createScope());
    const Flow = defineComponent({
      setup() {
        const offset = ref(0);
        const top = useCollectionTopK(flow.orders, 2);
        const page = useCollectionRange(flow.orders, offset, 2);
        const item = useCollectionItem(flow.orders, 1);
        const size = useCollectionSize(flow.orders);
        const ledger = useCollectionRange(flow.ledger, 0, 5);
        const remoteProfile = useResource(flow.profile);
        const title = useSignal(useScoped(flowModel).title);
        flow.expose({
          setOffset: (next) => {
            offset.value = next;
          },
          refetch: remoteProfile.refetch,
          mutate: remoteProfile.mutate,
        });
        return () =>
          h(
            'span',
            describeFlow({
              top: top.value,
              page: page.value,
              item: item.value,
              size: size.value,
              ledger: ledger.value,
              status: remoteProfile.status.value,
              data: remoteProfile.data.value,
              error: remoteProfile.error.value,
              pending: remoteProfile.pending.value,
              title: title.value,
            }),
          );
      },
    });
    const flowView = mountInto({
      render: () =>
        h(ScopeProvider, { scope: flow.scope }, () =>
          h(HydrationBoundary, { state: flow.state }, () => h(Flow)),
        ),
    });
    await flow.exercise({
      text: () => flowView.el.textContent,
      async apply(change): Promise<void> {
        change?.();
        await nextTick();
        await new Promise((resolve) => setTimeout(resolve, 0));
        await nextTick();
      },
      async unmount(): Promise<void> {
        flowView.unmount();
      },
    });
    disposeScope(flow.scope);

    // A later snapshot is applied when the source changes; the same object never twice
    const hydScope = createScope();
    const firstState = { title: 'one' };
    const incoming = shallowRef<{ title: string }>(firstState);
    const hydView = mountInto(
      defineComponent({
        setup() {
          useHydrate(incoming, { scope: hydScope });
          const title = useSignal(flowModel(hydScope).title);
          return () => h('b', title.value);
        },
      }),
    );
    assert.strictEqual(hydView.el.textContent, 'one');
    incoming.value = { title: 'two' };
    await nextTick();
    assert.strictEqual(hydView.el.textContent, 'two');
    incoming.value = firstState;
    await nextTick();
    assert.strictEqual(hydView.el.textContent, 'two');
    hydView.unmount();
    disposeScope(hydScope);
    assert.throws(() => useHydrate(firstState), /\[@zwire\/vue\] useHydrate\(\) must be called/);
    assert.throws(
      () => useCollectionRange(flow.orders, 0, 1),
      /\[@zwire\/vue\] useCollectionRange\(\) must be called/,
    );

    // useSyncBridge: lifecycle-bound connect, reactive enabled toggle, and unmount dispose
    {
      const syncScope = createScope();
      const synced = hydratable('vueSync', 0, { scope: syncScope });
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
      const enabled = ref(true);
      const SyncView = defineComponent({
        setup() {
          useSyncBridge(adapter, { enabled });
          const val = useSignal(synced);
          return () => h('span', String(val.value));
        },
      });
      const syncView = mountInto({
        render: () => h(ScopeProvider, { scope: syncScope }, () => h(SyncView)),
      });
      assert.strictEqual(connects, 1);
      assert.strictEqual(syncView.el.textContent, '0');
      synced.set(9);
      assert.strictEqual(pushed.length, 1);
      assert.strictEqual(pushed[0]![0]!.value, 9);
      remoteDeliver!([{ key: 'vueSync', value: 33, origin: 'remote', txId: 'srv_v1' }]);
      await nextTick();
      assert.strictEqual(syncView.el.textContent, '33');
      enabled.value = false;
      await nextTick();
      assert.strictEqual(disconnects, 1);
      enabled.value = true;
      await nextTick();
      assert.strictEqual(connects, 2);
      syncView.unmount();
      assert.strictEqual(disconnects, 2);
      assert.throws(
        () => useSyncBridge(adapter),
        /\[@zwire\/vue\] useSyncBridge\(\) must be called/,
      );
      disposeScope(syncScope);
    }

    // useSuspenseResource: <Suspense> fallback -> resolved ComputedRef -> refresh -> error capture
    {
      const susScope = createScope();
      const loads: { resolve(v: string): void; reject(e: unknown): void }[] = [];
      const remote = resource(
        () =>
          new Promise<string>((resolve, reject) => {
            loads.push({ resolve, reject });
          }),
        { scope: susScope, lazy: true },
      );
      const AsyncChild = defineComponent({
        async setup() {
          const data = await useSuspenseResource(remote);
          return () => h('span', data.value);
        },
      });
      const susView = mountInto({
        render: () =>
          h(ScopeProvider, { scope: susScope }, () =>
            h(Suspense, null, {
              default: () => h(AsyncChild),
              fallback: () => h('span', 'loading'),
            }),
          ),
      });
      assert.strictEqual(susView.el.textContent, 'loading');
      loads.shift()!.resolve('v1');
      await new Promise((resolve) => setTimeout(resolve, 0));
      await nextTick();
      assert.strictEqual(susView.el.textContent, 'v1');
      remote.refetch();
      await nextTick();
      assert.strictEqual(susView.el.textContent, 'v1', 'refreshing keeps the last value');
      loads.shift()!.resolve('v2');
      await new Promise((resolve) => setTimeout(resolve, 0));
      await nextTick();
      assert.strictEqual(susView.el.textContent, 'v2');
      susView.unmount();

      // Initial load failure is captured by onErrorCaptured
      const failRes = resource(() => Promise.reject(new Error('down')), {
        scope: susScope,
        lazy: true,
      });
      const FailChild = defineComponent({
        async setup() {
          const data = await useSuspenseResource(failRes);
          return () => h('span', data.value);
        },
      });
      const Boundary = defineComponent({
        setup(_, { slots }) {
          const errMsg = ref('');
          onErrorCaptured((err) => {
            errMsg.value = err.message;
            return false;
          });
          return () => (errMsg.value ? h('span', `failed:${errMsg.value}`) : slots.default?.());
        },
      });
      const failView = mountInto({
        render: () =>
          h(ScopeProvider, { scope: susScope }, () =>
            h(Boundary, null, () =>
              h(Suspense, null, {
                default: () => h(FailChild),
                fallback: () => h('span', 'loading'),
              }),
            ),
          ),
      });
      await new Promise((resolve) => setTimeout(resolve, 0));
      await nextTick();
      assert.strictEqual(failView.el.textContent, 'failed:down');
      failView.unmount();
      disposeScope(susScope);
    }

    // DevtoolsPanel: forwards includeValues and editable for inline primitive editing
    {
      const dtScope = createScope();
      const dtView = mountInto({
        render: () =>
          h(ScopeProvider, { scope: dtScope }, () =>
            h(DevtoolsPanel, { includeValues: true, editable: true }),
          ),
      });
      await nextTick();
      const editableCount = atom(4, { scope: dtScope, label: 'VueCount' });
      editableCount.set(5);
      await new Promise((resolve) => setTimeout(resolve, 30));
      const shadow = dtView.el.querySelector('.zwire-devtools')!.shadowRoot!;
      const card = [...shadow.querySelectorAll<HTMLButtonElement>('.node')].find((n) =>
        n.textContent?.includes('VueCount'),
      )!;
      card.click();
      const form = shadow.querySelector<HTMLFormElement>('aside form.editor')!;
      const input = form.querySelector<HTMLInputElement>('input')!;
      assert.strictEqual(input.value, '5');
      input.value = '19';
      form.dispatchEvent(new window.Event('submit', { cancelable: true }) as unknown as Event);
      assert.strictEqual(editableCount.get(), 19);
      dtView.unmount();
      disposeScope(dtScope);
    }
  }

  // Vue's development build must not have reported any unexpected warning
  const unexpected = diagnostics.messages.filter(
    (msg) => !msg.includes('<Suspense> is an experimental feature'),
  );
  assert.deepStrictEqual(unexpected, []);
} finally {
  diagnostics.restore();
  await closeDom();
}

// Vue's development build leaves a 3s devtools-detection timer pending; every assertion above has
// already settled, so exit instead of idling until it fires.
process.exit(0);
