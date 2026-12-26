import { closeDom, window } from './dom.ts';
import assert from 'node:assert/strict';
import { describeState, transactionFixture } from './transactions.ts';
import { describeFlow, flowFixture, flowModel } from './flows.ts';
import { useHydrate, useSyncBridge } from '@zwire/svelte/protocol';
import { useSuspenseResource } from '@zwire/svelte/resource';
import { resource } from '@zwire/core/resource';
import type { StatePatch, SyncAdapter } from '@zwire/core/protocol';
import {
  flushSync,
  hydrate as hydrateComponent,
  mount,
  tick,
  unmount,
  type Component,
} from 'svelte';
import { get } from 'svelte/store';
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
import { hydratable, hydrate } from '@zwire/core/protocol';
import { createOptimisticLayer } from '@zwire/core/tx';
import { createDeepStore, createObjectStore } from '@zwire/core/store';
import {
  toReadable,
  toWritable,
  useAtom,
  useSelector,
  useSignal,
  useScope,
  type AtomRef,
} from '@zwire/svelte';
import { captureDiagnostics, subLinkCount } from './harness.ts';
import { loadFixtures } from './svelte-fixtures.ts';

// Started with the `browser` + `development` conditions, so dev-compiled components are valid
const { components, devtoolsPanel, box } = await loadFixtures('client', true);

interface Mounted {
  readonly el: HTMLElement;
  destroy(): Promise<void>;
}

function render(component: Component<any>, props: Record<string, unknown>): Mounted {
  const el = window.document.createElement('div') as unknown as HTMLElement;
  const instance = mount(component, { target: el, props });
  flushSync();
  return {
    el,
    async destroy(): Promise<void> {
      await unmount(instance);
      // `createSubscriber` releases its source one microtask after the last reader is destroyed
      await tick();
    },
  };
}

function provided(scope: ReactiveScope, child: Component<any>, childProps = {}): Mounted {
  return render(components.Provider, { scope, Child: child, childProps });
}

const first = (): string => 'first';
const second = (): string => 'second';

const diagnostics = captureDiagnostics();
try {
  const fixture = transactionFixture(createScope());
  const managed = provided(fixture.scope, components.Managed, {
    ...fixture,
    describe: describeState,
  });
  await fixture.exercise({
    text: () => managed.el.textContent,
    async apply(change): Promise<void> {
      change?.();
      flushSync();
      await tick();
      flushSync();
    },
    unmount: () => managed.destroy(),
  });

  // 1) Scope resolution: default, provideScope(), override, and outside component init
  const sc1 = createScope();
  const sc2 = createScope();
  const observed: ReactiveScope[] = [];
  const report = (scope: ReactiveScope): void => {
    observed.push(scope);
  };

  await render(components.ScopeProbe, { report }).destroy();
  assert.strictEqual(observed.at(-1), defaultScope);

  await provided(sc1, components.ScopeProbe, { report }).destroy();
  assert.strictEqual(observed.at(-1), sc1);

  await provided(sc1, components.ScopeProbe, { report, override: sc2 }).destroy();
  assert.strictEqual(observed.at(-1), sc2);

  const activeScope = box(sc1);
  const switching = render(components.Provider, {
    activeScope,
    Child: components.ScopeProbe,
    childProps: { report },
  });
  assert.strictEqual(observed.at(-1), sc1);
  activeScope.value = sc2;
  flushSync();
  assert.strictEqual(observed.at(-1), sc2);
  await switching.destroy();

  assert.strictEqual(useScope(), defaultScope);

  // 2) useSignal: reactive updates, batch coalescing into one template run, computed sources
  const count = atom(1, { scope: sc1 });
  const doubled = computed(() => count.get() * 2, { scope: sc1 });
  let signalRuns = 0;
  const signalView = provided(sc1, components.SignalView, {
    count,
    doubled,
    onrun: () => signalRuns++,
  });
  assert.strictEqual(signalView.el.textContent, '1/2');
  assert.strictEqual(subLinkCount(count), 2);
  const runsBeforeBatch = signalRuns;
  batch(() => {
    count.set(2);
    count.set(3);
    count.set(4);
  }, sc1);
  flushSync();
  assert.strictEqual(signalView.el.textContent, '4/8');
  assert.strictEqual(signalRuns, runsBeforeBatch + 1);
  await signalView.destroy();
  assert.strictEqual(subLinkCount(count), 0);
  assert.strictEqual(subLinkCount(doubled), 0);

  // 3) useSelector: custom equals skips unrelated updates and keeps the slice reference
  type ProfileState = { user: { name: string }; unrelated: number };
  const profile = atom<ProfileState>({ user: { name: 'Ada' }, unrelated: 0 }, { scope: sc1 });
  const prefix = box('');
  const seenSlices: { name: string }[] = [];
  const selectorView = render(components.SelectorView, {
    profile,
    prefix,
    onslice: (slice: { name: string }) => seenSlices.push(slice),
  });
  assert.strictEqual(selectorView.el.textContent, 'Ada');
  assert.strictEqual(seenSlices.length, 1);

  profile.set((prev) => ({ ...prev, unrelated: prev.unrelated + 1 }));
  flushSync();
  assert.strictEqual(seenSlices.length, 1);

  profile.set((prev) => ({ ...prev, user: { name: 'Grace' } }));
  flushSync();
  assert.strictEqual(selectorView.el.textContent, 'Grace');
  assert.strictEqual(seenSlices.length, 2);
  assert.notStrictEqual(seenSlices[1], seenSlices[0]);

  // Selector closures over Svelte state stay reactive
  prefix.value = 'Dr. ';
  flushSync();
  assert.strictEqual(selectorView.el.textContent, 'Dr. Grace');
  profile.set((prev) => ({ ...prev, user: { name: 'Hopper' } }));
  flushSync();
  assert.strictEqual(selectorView.el.textContent, 'Dr. Hopper');
  await selectorView.destroy();
  assert.strictEqual(subLinkCount(profile), 0);

  // 4) Reactive sources: a getter argument switches the subscription
  const left = atom('left-1', { scope: sc1 });
  const right = atom('right-1', { scope: sc1 });
  const active = box<Atom<string>>(left);
  const sourceView = render(components.SourceView, { active });
  assert.strictEqual(sourceView.el.textContent, 'left-1|LEFT-1');
  assert.strictEqual(subLinkCount(left), 2);
  assert.strictEqual(subLinkCount(right), 0);

  active.value = right;
  flushSync();
  await tick();
  assert.strictEqual(sourceView.el.textContent, 'right-1|RIGHT-1');
  assert.strictEqual(subLinkCount(left), 0);
  assert.strictEqual(subLinkCount(right), 2);

  right.set('right-2');
  left.set('left-2');
  flushSync();
  assert.strictEqual(sourceView.el.textContent, 'right-2|RIGHT-2');
  await sourceView.destroy();
  assert.strictEqual(subLinkCount(right), 0);

  // 5) useAtom: two-way `bind:value`, including function-valued atoms
  const draft = atom('a', { scope: sc1 });
  let model!: AtomRef<string>;
  const modelView = render(components.ModelView, {
    draft,
    expose: (ref: AtomRef<string>) => {
      model = ref;
    },
  });
  const modelInput = modelView.el.querySelector('input')!;
  assert.strictEqual(modelInput.value, 'a');
  modelInput.value = 'b';
  modelInput.dispatchEvent(new window.Event('input', { bubbles: true }) as unknown as Event);
  flushSync();
  assert.strictEqual(draft.get(), 'b');
  assert.strictEqual(modelView.el.textContent, 'b');
  model.current = 'c';
  flushSync();
  assert.strictEqual(draft.get(), 'c');
  assert.strictEqual(modelInput.value, 'c');
  draft.set('d');
  flushSync();
  assert.strictEqual(modelView.el.textContent, 'd');
  await modelView.destroy();
  assert.strictEqual(subLinkCount(draft), 0);

  const handler = atom<() => string>(first, { scope: sc1 });
  const handlerModel = useAtom(handler);
  handlerModel.current = second;
  assert.strictEqual(handler.get(), second);
  assert.strictEqual(handlerModel.current, second);

  // 6) Store contract: `$store` auto-subscription + writable `bind:value={$store}`
  const stored = atom(5, { scope: sc1 });
  const storeView = render(components.StoreView, { count: stored });
  assert.strictEqual(storeView.el.textContent, '5:5');
  stored.set(6);
  flushSync();
  assert.strictEqual(storeView.el.textContent, '6:6');
  const storeInput = storeView.el.querySelector('input')!;
  storeInput.value = '42';
  storeInput.dispatchEvent(new window.Event('input', { bubbles: true }) as unknown as Event);
  flushSync();
  assert.strictEqual(stored.get(), 42);
  assert.strictEqual(storeView.el.textContent, '42:42');
  await storeView.destroy();
  assert.strictEqual(subLinkCount(stored), 0);

  // The contract also holds outside components: synchronous first emission, set / update, cleanup
  const readable = toReadable(stored);
  const writable = toWritable(stored);
  assert.strictEqual(get(readable), 42);
  const emitted: number[] = [];
  const stop = writable.subscribe((v) => emitted.push(v));
  writable.set(1);
  writable.update((n) => n + 1);
  assert.deepStrictEqual(emitted, [42, 1, 2]);
  assert.strictEqual(subLinkCount(stored), 1);
  stop();
  assert.strictEqual(subLinkCount(stored), 0);

  // 7) Untracked reads (event handlers, plain modules) read through without subscribing
  const base = atom(2, { scope: sc1 });
  const plain: ReadableSignal<number> = { get: () => base.get() * 100 };
  const plainRef = useSignal(plain, { scope: sc1 });
  const plainSlice = useSelector(
    base,
    (n) => ({ parity: n % 2 }),
    (a, b) => a.parity === b.parity,
  );
  const firstSlice = plainSlice.current;
  assert.strictEqual(plainRef.current, 200);
  base.set(4);
  assert.strictEqual(plainRef.current, 400);
  assert.strictEqual(plainSlice.current, firstSlice);
  base.set(5);
  assert.notStrictEqual(plainSlice.current, firstSlice);
  assert.strictEqual(subLinkCount(base), 0);

  // 8) Object / deep stores + tearing-freedom across sibling consumers and optimistic layers
  const tearScope = createScope();
  const baseNum = atom(1, { scope: tearScope });
  const scaled = computed(() => baseNum.get() * 10, { scope: tearScope });
  const tearStore = createObjectStore(tearScope, { v: 1, tag: 'ok' });
  const deepStore = createDeepStore(tearScope, { nested: { v: 1 } });
  const tearView = provided(tearScope, components.TearView, {
    baseNum,
    scaled,
    tearStore,
    deepStore,
  });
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
    flushSync();
    assertNoTearing();
  }
  const layer = createOptimisticLayer(tearScope);
  batch(() => {
    layer.update(baseNum, (n) => n + 5);
    layer.update(tearStore.field('v'), (n) => n + 5);
    deepStore.setKey('nested', { v: 13 });
  }, tearScope);
  flushSync();
  assert.strictEqual(tearView.el.textContent, '13|130|130|130');
  batch(() => {
    layer.revert();
    deepStore.setKey('nested', { v: 8 });
  }, tearScope);
  flushSync();
  assert.strictEqual(tearView.el.textContent, '8|80|80|80');
  await tearView.destroy();
  assert.strictEqual(subLinkCount(baseNum), 0);
  assert.strictEqual(subLinkCount(scaled), 0);
  assert.strictEqual(subLinkCount((tearStore as unknown as { _dep: unknown })._dep), 0);
  assert.strictEqual(subLinkCount((deepStore as unknown as { _dep: unknown })._dep), 0);

  // 9) Hydration of server markup produced by `tests/svelte.test.ts` (payload passed via env)
  const ssr = JSON.parse(process.env.ZWIRE_SVELTE_SSR ?? 'null') as {
    body: string;
    payload: Record<string, unknown>;
  } | null;
  assert.ok(ssr, 'missing ZWIRE_SVELTE_SSR payload from the server-rendering half');
  const clientScope = createScope();
  hydrate(clientScope, ssr.payload);
  const clientTitle = hydratable('title', 'fallback', { scope: clientScope });
  const clientClicks = hydratable('clicks', 0, { scope: clientScope });
  const hydrateContainer = window.document.createElement('div') as unknown as HTMLElement;
  hydrateContainer.innerHTML = ssr.body;
  const hydrated = hydrateComponent(components.Provider, {
    target: hydrateContainer,
    props: {
      scope: clientScope,
      Child: components.Hydrated,
      childProps: { title: clientTitle, clicks: clientClicks },
    },
  });
  flushSync();
  assert.strictEqual(hydrateContainer.textContent, 'SSR-Ada#7');
  clientClicks.set((n) => n + 1);
  clientTitle.set('Hydrated-Grace');
  flushSync();
  assert.strictEqual(hydrateContainer.textContent, 'Hydrated-Grace#8');
  await unmount(hydrated);
  await tick();
  assert.strictEqual(subLinkCount(clientTitle), 0);
  assert.strictEqual(subLinkCount(clientClicks), 0);

  // 10) useSelector must not drop updates when an earlier FIFO zwire subscriber reads `.current`,
  //     and toReadable() must clean up its subscription if the initial `run()` throws.
  {
    const fifoScope = createScope();
    const fifoProfile = atom({ user: { name: 'Ada' }, unrelated: 0 }, { scope: fifoScope });
    const fifoPrefix = box('');
    let exposedRef!: { readonly current: { name: string } };
    const earlyReads: string[] = [];

    // Registered BEFORE Svelte mounts so it runs first in zwire's FIFO flush queue
    const stopEarly = fifoProfile.subscribe(() => {
      if (exposedRef !== undefined) earlyReads.push(exposedRef.current.name);
    });

    const fifoView = provided(fifoScope, components.SelectorView, {
      profile: fifoProfile,
      prefix: fifoPrefix,
      expose: (r: { readonly current: { name: string } }) => {
        exposedRef = r;
      },
    });
    assert.strictEqual(fifoView.el.textContent, 'Ada');

    fifoProfile.set({ user: { name: 'Grace' }, unrelated: 1 });
    flushSync();
    assert.deepStrictEqual(earlyReads, ['Grace']);
    assert.strictEqual(fifoView.el.textContent, 'Grace');
    await fifoView.destroy();
    stopEarly();
    assert.strictEqual(subLinkCount(fifoProfile), 0);

    const errAtom = atom(1, { scope: fifoScope });
    const errReadable = toReadable(errAtom, { scope: fifoScope });
    assert.throws(() => {
      errReadable.subscribe(() => {
        throw new Error('initial-run-boom');
      });
    }, /initial-run-boom/);
    assert.strictEqual(subLinkCount(errAtom), 0);
  }

  // useSelector with ObjectStore uses subscribeField & caches nextSel (1 eval per change)
  {
    const fScope = createScope();
    const fStore = createObjectStore({ a: 1, b: 'init' }, fScope);
    let selCalls = 0;
    const seen: number[] = [];
    const fieldView = render(components.FieldSelectorView, {
      store: fStore,
      selector: (s: { a: number; b: string }) => {
        selCalls++;
        return s.a;
      },
      scope: fScope,
      onread: (v: number) => seen.push(v),
    });
    assert.strictEqual(fieldView.el.textContent, '1');
    assert.deepStrictEqual(seen, [1]);
    const baseSelCalls = selCalls;
    fStore.setKey('b', 'changed');
    flushSync();
    assert.deepStrictEqual(seen, [1]);
    assert.strictEqual(selCalls, baseSelCalls);
    fStore.setKey('a', 8);
    flushSync();
    assert.strictEqual(fieldView.el.textContent, '8');
    assert.deepStrictEqual(seen, [1, 8]);
    assert.ok(selCalls > baseSelCalls);
    await fieldView.destroy();
    disposeScope(fScope);
  }

  // ScopeProvider / provideScope() without a scope, useScoped, option objects, misuse errors
  {
    const scopedModel = scoped((scope) => ({ scope, n: atom(1, { scope: scope }) }));
    const scopesSeen: ReactiveScope[] = [];
    const childProps = {
      model: scopedModel,
      report: (scope: ReactiveScope) => scopesSeen.push(scope),
    };
    const ownedView = render(components.OwnedProvider, {
      Child: components.ScopedView,
      childProps,
    });
    const ownedScope = scopesSeen.at(-1)!;
    assert.notStrictEqual(ownedScope, defaultScope);
    assert.strictEqual(ownedScope.mode, 'client');
    scopedModel(ownedScope).n.set(2);
    flushSync();
    assert.strictEqual(ownedView.el.textContent, '2:4');
    await ownedView.destroy();
    assert.strictEqual(
      ownedScope.disposed,
      true,
      'destroying the provider disposes the ownedScope scope',
    );

    const ssrView = render(components.OwnedProvider, {
      mode: 'ssr',
      Child: components.ScopedView,
      childProps,
    });
    assert.strictEqual(scopesSeen.at(-1)!.mode, 'ssr');
    await ssrView.destroy();

    const outer = createScope();
    const overrideView = render(components.OwnedProvider, {
      Child: components.ScopedView,
      childProps: { ...childProps, override: outer },
    });
    assert.strictEqual(scopesSeen.at(-1), outer);
    await overrideView.destroy();

    // provideScope() returns the scope it created under the enclosing one
    const parent = createScope();
    const returned: ReactiveScope[] = [];
    const selfView = provided(parent, components.SelfProvider, {
      report: (scope: ReactiveScope) => returned.push(scope),
      Child: components.ScopedView,
      childProps,
    });
    assert.strictEqual(scopesSeen.at(-1), returned[0]);
    assert.notStrictEqual(returned[0], parent);
    disposeScope(parent);
    assert.strictEqual(returned[0]!.disposed, true, 'disposing the enclosing scope cascades');
    await selfView.destroy();
    assert.throws(
      () => provided(parent, components.ScopedView, childProps),
      /\[@zwire\/svelte\] provideScope\(\) received a disposed scope/,
    );
    disposeScope(outer);
  }

  // Collections, resources and hydration through the mirror subpaths
  {
    const flow = flowFixture(createScope());
    const flowView = render(components.Hydrator, {
      state: flow.state,
      scope: flow.scope,
      Child: components.Flow,
      childProps: { ...flow, offset: box(0), describe: describeFlow, model: flowModel },
    });
    await flow.exercise({
      text: () => flowView.el.textContent,
      async apply(change): Promise<void> {
        change?.();
        flushSync();
        await new Promise((resolve) => setTimeout(resolve, 0));
        flushSync();
      },
      unmount: () => flowView.destroy(),
    });
    disposeScope(flow.scope);

    // The same snapshot object is applied to a scope at most once; a new object applies again
    const hydScope = createScope();
    const firstState = { title: 'one' };
    useHydrate(firstState, { scope: hydScope });
    const hydratedTitle = flowModel(hydScope).title;
    assert.strictEqual(hydratedTitle.get(), 'one');
    hydratedTitle.set('edited');
    useHydrate(firstState, { scope: hydScope });
    assert.strictEqual(hydratedTitle.get(), 'edited');
    useHydrate({ title: 'two' }, { scope: hydScope });
    assert.strictEqual(hydratedTitle.get(), 'two');
    // Reactive getter input to useHydrate updates when zwire signal changes
    const snapAtom = atom<{ title: string } | undefined>({ title: 'three' }, { scope: hydScope });
    useHydrate(() => snapAtom.get(), { scope: hydScope });
    assert.strictEqual(hydratedTitle.get(), 'three');
    snapAtom.set({ title: 'four' });
    assert.strictEqual(hydratedTitle.get(), 'four');
    useHydrate(undefined, { scope: hydScope });
    disposeScope(hydScope);

    // useSyncBridge: component-bound connect and auto-dispose on destroy
    {
      const syncScope = createScope();
      const synced = hydratable('svelteSync', 0, { scope: syncScope });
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
      const syncView = provided(syncScope, components.SyncBridgeView, {
        adapter,
        signal: synced,
      });
      assert.strictEqual(connects, 1);
      assert.strictEqual(syncView.el.textContent, '0');
      synced.set(4);
      assert.strictEqual(pushed.length, 1);
      assert.strictEqual(pushed[0]![0]!.value, 4);
      remoteDeliver!([{ key: 'svelteSync', value: 19, origin: 'remote', txId: 'srv_sv1' }]);
      flushSync();
      assert.strictEqual(syncView.el.textContent, '19');
      await syncView.destroy();
      assert.strictEqual(disconnects, 1);
      assert.throws(
        () => useSyncBridge(adapter, { scope: syncScope }),
        /\[@zwire\/svelte\] useSyncBridge\(\) must be called during component initialization/,
      );
      disposeScope(syncScope);
    }

    // useSuspenseResource: {#await} pending -> resolved reactive SignalRef -> error rejection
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
      const susView = provided(susScope, components.SuspenseView, { resource: remote });
      assert.strictEqual(susView.el.textContent.trim(), 'loading');
      loads.shift()!.resolve('v1');
      await tick();
      await new Promise((resolve) => setTimeout(resolve, 0));
      flushSync();
      assert.strictEqual(susView.el.textContent.trim(), 'v1');
      remote.refetch();
      flushSync();
      assert.strictEqual(susView.el.textContent.trim(), 'v1', 'refreshing keeps the last value');
      loads.shift()!.resolve('v2');
      await tick();
      await new Promise((resolve) => setTimeout(resolve, 0));
      flushSync();
      assert.strictEqual(susView.el.textContent.trim(), 'v2');
      await susView.destroy();

      // Initial load failure rejects the promise cleanly for {:catch}
      const failRes = resource(() => Promise.reject(new Error('down')), {
        scope: susScope,
        lazy: true,
      });
      const failView = provided(susScope, components.SuspenseView, { resource: failRes });
      await new Promise((resolve) => setTimeout(resolve, 0));
      await tick();
      flushSync();
      assert.strictEqual(failView.el.textContent.trim(), 'failed:down');
      await failView.destroy();
      await assert.rejects(() => useSuspenseResource(failRes, { scope: susScope }), /down/);
      disposeScope(susScope);
    }

    // DevtoolsPanel.svelte: forwards includeValues and editable for inline primitive editing
    {
      const dtScope = createScope();
      const dtView = provided(dtScope, devtoolsPanel, { includeValues: true, editable: true });
      const editableCount = atom(10, { scope: dtScope, label: 'SvelteCount' });
      editableCount.set(11);
      await new Promise((resolve) => setTimeout(resolve, 30));
      const shadow = dtView.el.querySelector('.zwire-devtools')!.shadowRoot!;
      const card = [...shadow.querySelectorAll<HTMLButtonElement>('.node')].find((n) =>
        n.textContent?.includes('SvelteCount'),
      )!;
      card.click();
      const form = shadow.querySelector<HTMLFormElement>('aside form.editor')!;
      const input = form.querySelector<HTMLInputElement>('input')!;
      assert.strictEqual(input.value, '11');
      input.value = '33';
      form.dispatchEvent(new window.Event('submit', { cancelable: true }) as unknown as Event);
      assert.strictEqual(editableCount.get(), 33);
      await dtView.destroy();
      disposeScope(dtScope);
    }

    // DevtoolsPanel.svelte: remounts on a prop change and disposes its panel on unmount
    {
      const scopeA = createScope();
      const scopeB = createScope();
      const current = box(scopeA);
      const view = render(devtoolsPanel, {
        get scope() {
          return current.value;
        },
      });
      const initial = view.el.querySelector('.zwire-devtools')!;
      const host = initial.parentElement!;
      current.value = scopeB;
      flushSync();
      const remounted = host.querySelectorAll('.zwire-devtools');
      assert.strictEqual(remounted.length, 1);
      assert.notStrictEqual(remounted[0], initial);
      await view.destroy();
      assert.strictEqual(host.childElementCount, 0);
      disposeScope(scopeA);
      disposeScope(scopeB);
    }
  }

  // Svelte's development build must not have reported any warning (hydration mismatch, ...)
  assert.deepStrictEqual(diagnostics.messages, []);
} finally {
  diagnostics.restore();
  await closeDom();
}
