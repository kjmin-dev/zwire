import assert from 'node:assert/strict';
import {
  useCollectionAggregate,
  useCollectionGroupBy,
  useCollectionItem,
  useCollectionRange,
  useCollectionSize,
  useCollectionTopK,
} from '@zwire/react/collections';
import {
  HydrationBoundary,
  useCollectionSyncBridge,
  useHydrate,
  useSyncBridge,
  useWireSession,
} from '@zwire/react/protocol';
import { DevtoolsPanel, useDevtools } from '@zwire/react/devtools';
import type {
  CollectionPatch,
  CollectionSyncAdapter,
  StatePatch,
  SyncAdapter,
  WireFrame,
  WireFrameAdapter,
} from '@zwire/core/protocol';
import { createQueryCollection } from '@zwire/core/collections';
import { useResource, useSuspenseResource } from '@zwire/react/resource';
import { describeFlow, flowFixture, flowModel } from './adapters/flows.ts';
import { resource } from '@zwire/core/resource';
import { useDraft, useOptimisticAction, useOptimisticLayer } from '@zwire/react/tx';
import {
  assertControllerCopiesMatch,
  describeState,
  transactionFixture,
} from './adapters/transactions.ts';
import { testTxControllers } from './adapters/tx-controller.ts';
import fs from 'node:fs';
import {
  Component,
  StrictMode,
  Suspense,
  act,
  createElement,
  startTransition,
  useInsertionEffect,
  useLayoutEffect,
  useState,
  type ReactElement,
  type ReactNode,
} from 'react';
import { renderToString } from 'react-dom/server';
import { Window } from 'happy-dom';
import {
  createScope,
  defaultScope,
  scoped,
  type Atom,
  type ReactiveScope,
  atom,
  batch,
  computed,
  disposeScope,
} from '@zwire/core';
import type { AtomNode, Link } from '../packages/core/src/core/internal.ts';
import { dehydrate, hydratable, hydrate } from '@zwire/core/protocol';
import { createOptimisticLayer } from '@zwire/core/tx';
import { createDeepStore, createObjectStore } from '@zwire/core/store';
import {
  ScopeProvider,
  SelectorStabilizer,
  useAtom,
  useSignal,
  useDeferredSignal,
  useSelector,
  useScope,
  useScoped,
} from '@zwire/react';

function subLinkCount(node: unknown): number {
  let n = 0;
  for (let l: Link | undefined = (node as AtomNode<unknown>)._subs; l; l = l.b) n++;
  return n;
}

const selectPairA = (s: { a: number; b: number }): number => s.a;
const selectPairB = (s: { a: number; b: number }): number => s.b;

function HydratedApp(props: { title: Atom<string>; clicks: Atom<number> }): ReactElement {
  const t = useSignal(props.title);
  const c = useSignal(props.clicks);
  return createElement('section', { id: 'ssr-app' }, `${t}#${c}`);
}

function SsrProfile(props: {
  user: Atom<{ name: string; score: number }>;
  expectedScope: ReactiveScope;
}): ReactElement {
  const activeScope = useScope();
  assert.strictEqual(activeScope, props.expectedScope);
  const full = useSignal(props.user);
  const deferred = useDeferredSignal(props.user);
  const name = useSelector(props.user, (u) => u.name);
  return createElement(
    'div',
    null,
    `${name}:${full.score}:${deferred.value.score}:${String(deferred.isPending)}`,
  );
}

function testSsrRenderingAndScopeIsolation(): void {
  // Confirm re-export parity across both Node and Bun
  assert.strictEqual(typeof SelectorStabilizer, 'function');

  const ssr1 = createScope({ mode: 'ssr' });
  const ssr2 = createScope({ mode: 'ssr' });
  const user1 = atom({ name: 'Ada', score: 10 }, { scope: ssr1 });
  const user2 = atom({ name: 'Grace', score: 20 }, { scope: ssr2 });

  const html1 = renderToString(
    createElement(
      ScopeProvider,
      { scope: ssr1 },
      createElement(SsrProfile, { user: user1, expectedScope: ssr1 }),
    ),
  );
  const html2 = renderToString(
    createElement(
      ScopeProvider,
      { scope: ssr2 },
      createElement(SsrProfile, { user: user2, expectedScope: ssr2 }),
    ),
  );

  assert.strictEqual(html1, '<div>Ada:10:10:false</div>');
  assert.strictEqual(html2, '<div>Grace:20:20:false</div>');
  assert.strictEqual(subLinkCount(user1), 0);
  assert.strictEqual(subLinkCount(user2), 0);
}

async function testClientHooksWithDom(): Promise<void> {
  const win = new Window();
  const g = globalThis as Record<string, unknown>;
  const domKeys = [
    'window',
    'document',
    'HTMLElement',
    'Element',
    'Node',
    'DocumentFragment',
    'Text',
    'Event',
    'CustomEvent',
    'MutationObserver',
    'IS_REACT_ACT_ENVIRONMENT',
  ] as const;

  const savedDescriptors = new Map<string, PropertyDescriptor | undefined>();
  for (const key of domKeys) {
    savedDescriptors.set(key, Object.getOwnPropertyDescriptor(globalThis, key));
  }

  g.window = win;
  g.document = win.document;
  g.HTMLElement = win.HTMLElement;
  g.Element = win.Element;
  g.Node = win.Node;
  g.DocumentFragment = win.DocumentFragment;
  g.Text = win.Text;
  g.Event = win.Event;
  g.CustomEvent = win.CustomEvent;
  g.MutationObserver = win.MutationObserver;
  g.IS_REACT_ACT_ENVIRONMENT = true;

  try {
    const { createRoot } = await import('react-dom/client');
    const container = win.document.createElement('div');
    win.document.body.appendChild(container);
    const root = createRoot(container as unknown as Element);

    const fixture = transactionFixture(createScope());
    function Managed(): ReactElement {
      const [value, set] = useAtom(fixture.count);
      const layer = useOptimisticLayer();
      const draft = useDraft();
      const action = useOptimisticAction(fixture.actionFn, fixture.actionOptions);
      const top = useCollectionTopK(fixture.rows, 1);
      useInsertionEffect(() => fixture.expose({ layer, draft, action, set }));
      return createElement(
        'span',
        null,
        describeState({
          value,
          top,
          active: layer.active,
          draft: draft.open ? draft.get(fixture.count) : undefined,
          pending: action.pending,
          error: action.error,
        }),
      );
    }
    await act(async () => {
      root.render(
        createElement(
          StrictMode,
          null,
          createElement(ScopeProvider, { scope: fixture.scope }, createElement(Managed)),
        ),
      );
    });
    await fixture.exercise({
      text: () => container.textContent,
      apply: (change) => act(async () => change?.()),
      unmount: () => act(async () => root.render(null)),
    });

    // 1) ScopeProvider, useScope (default, nested, override), useSignal & batch coalescing
    const sc1 = createScope();
    const sc2 = createScope();
    const count = atom(1, { scope: sc1 });
    const doubled = computed(() => count.get() * 2, { scope: sc1 });

    const observedScopes: ReactiveScope[] = [];
    let signalRenders = 0;

    function ScopeAndSignalView(props: { overrideScope?: ReactiveScope }): ReactElement {
      signalRenders++;
      const provided = useScope();
      observedScopes.push(props.overrideScope ?? provided);
      const c = useSignal(count);
      const d = useSignal(doubled);
      return createElement('span', { id: 'sig' }, `${c}/${d}`);
    }

    // Without ScopeProvider -> resolves to defaultScope
    await act(async () => {
      root.render(createElement(ScopeAndSignalView));
    });
    assert.strictEqual(observedScopes[0], defaultScope);
    assert.strictEqual(container.textContent, '1/2');

    // Explicit override beats context
    await act(async () => {
      root.render(
        createElement(
          ScopeProvider,
          { scope: sc1 },
          createElement(ScopeAndSignalView, { overrideScope: sc2 }),
        ),
      );
    });
    assert.strictEqual(observedScopes[observedScopes.length - 1], sc2);

    // Context scope + reactive updates + batch coalescing
    await act(async () => {
      root.render(createElement(ScopeProvider, { scope: sc1 }, createElement(ScopeAndSignalView)));
    });
    assert.strictEqual(observedScopes[observedScopes.length - 1], sc1);
    const rendersBeforeBatch = signalRenders;

    await act(async () => {
      batch(() => {
        count.set(2);
        count.set(3);
        count.set(4);
      }, sc1);
    });
    assert.strictEqual(container.textContent, '4/8');
    assert.strictEqual(signalRenders, rendersBeforeBatch + 1);

    // 2) useSelector: custom equals skips unrelated updates, preserves reference, handles selector swap
    type ProfileState = { user: { name: string }; unrelated: number };
    const profile = atom<ProfileState>({ user: { name: 'Ada' }, unrelated: 0 }, { scope: sc1 });
    let selectorRenders = 0;
    const seenSlices: { name: string }[] = [];

    function SelectorView(props: { prefix: string }): ReactElement {
      selectorRenders++;
      const slice = useSelector(
        profile,
        (s) => ({ name: `${props.prefix}${s.user.name}` }),
        (a, b) => a.name === b.name,
      );
      seenSlices.push(slice);
      return createElement('span', { id: 'sel' }, slice.name);
    }

    await act(async () => {
      root.render(
        createElement(ScopeProvider, { scope: sc1 }, createElement(SelectorView, { prefix: '' })),
      );
    });
    assert.strictEqual(container.textContent, 'Ada');
    assert.strictEqual(selectorRenders, 1);
    const firstSliceRef = seenSlices[0]!;

    // Unrelated field change must NOT trigger React re-render
    await act(async () => {
      profile.set((prev) => ({ ...prev, unrelated: prev.unrelated + 1 }));
    });
    assert.strictEqual(selectorRenders, 1);

    // Parent re-render with equivalent slice output preserves exact stabilized reference
    await act(async () => {
      root.render(
        createElement(ScopeProvider, { scope: sc1 }, createElement(SelectorView, { prefix: '' })),
      );
    });
    assert.strictEqual(selectorRenders, 2);
    assert.strictEqual(Object.is(seenSlices[1], firstSliceRef), true);

    // Relevant field change re-renders with new value
    await act(async () => {
      profile.set((prev) => ({ ...prev, user: { name: 'Grace' } }));
    });
    assert.strictEqual(container.textContent, 'Grace');
    assert.strictEqual(selectorRenders, 3);

    // Dynamic selector closure change (prefix prop) updates via useInsertionEffect committed sync
    await act(async () => {
      root.render(
        createElement(
          ScopeProvider,
          { scope: sc1 },
          createElement(SelectorView, { prefix: 'Dr. ' }),
        ),
      );
    });
    assert.strictEqual(container.textContent, 'Dr. Grace');

    await act(async () => {
      profile.set((prev) => ({ ...prev, user: { name: 'Hopper' } }));
    });
    assert.strictEqual(container.textContent, 'Dr. Hopper');

    // 3) useDeferredSignal + startTransition concurrent update
    const query = atom('init', { scope: sc1 });
    const seenDeferred: { value: string; isPending: boolean }[] = [];

    function DeferredView(): ReactElement {
      const res = useDeferredSignal(query);
      seenDeferred.push(res);
      return createElement('span', { id: 'def' }, `${res.value}:${String(res.isPending)}`);
    }

    await act(async () => {
      root.render(createElement(ScopeProvider, { scope: sc1 }, createElement(DeferredView)));
    });
    assert.strictEqual(container.textContent, 'init:false');

    await act(async () => {
      startTransition(() => {
        query.set('search-term');
      });
    });
    assert.strictEqual(container.textContent, 'search-term:false');
    assert.ok(seenDeferred.some((entry) => entry.value === 'search-term'));

    // 4) Scoped ObjectStore & DeepStore work with useSignal / useSelector even without ScopeProvider
    const scopedObj = createObjectStore(sc1, { label: 'obj-1', extra: 0 });
    const scopedDeep = createDeepStore(sc1, { nested: { label: 'deep-1' }, extra: 0 });

    function ScopedStoresWithoutProviderView(): ReactElement {
      const objSnap = useSignal(scopedObj);
      const deepLabel = useSelector(scopedDeep, (s) => s.nested.label);
      return createElement('span', { id: 'stores' }, `${objSnap.label}|${deepLabel}`);
    }

    await act(async () => {
      root.render(createElement(ScopedStoresWithoutProviderView));
    });
    assert.strictEqual(container.textContent, 'obj-1|deep-1');

    await act(async () => {
      scopedObj.setKey('label', 'obj-2');
      scopedDeep.setKey('nested', { label: 'deep-2' });
    });
    assert.strictEqual(container.textContent, 'obj-2|deep-2');

    // 5) Unmounting cleans up ALL signal subscriptions (zero leaked links)
    await act(async () => {
      root.unmount();
    });
    assert.strictEqual(subLinkCount(count), 0);
    assert.strictEqual(subLinkCount(doubled), 0);
    assert.strictEqual(subLinkCount(profile), 0);
    assert.strictEqual(subLinkCount(query), 0);
    assert.strictEqual(subLinkCount((scopedObj as unknown as { _dep: AtomNode<number> })._dep), 0);
    assert.strictEqual(subLinkCount((scopedDeep as unknown as { _dep: AtomNode<number> })._dep), 0);

    // 6) React 19 StrictMode double-render & double-effect purity (zero duplicate links)
    const strictScope = createScope();
    const strictCount = atom(10, { scope: strictScope });
    const strictProfile = atom({ label: 'strict-a', noise: 0 }, { scope: strictScope });
    const strictRoot = createRoot(container as unknown as Element);

    function StrictChild(): ReactElement {
      const c = useSignal(strictCount);
      const d = useDeferredSignal(strictCount);
      const label = useSelector(strictProfile, (p) => p.label);
      return createElement('div', { id: 'strict' }, `${c}:${d.value}:${label}`);
    }

    await act(async () => {
      strictRoot.render(
        createElement(
          StrictMode,
          null,
          createElement(ScopeProvider, { scope: strictScope }, createElement(StrictChild)),
        ),
      );
    });
    assert.strictEqual(container.textContent, '10:10:strict-a');
    // Even after StrictMode's mount -> unmount -> remount effect cycle, exactly 1 live link per hook
    assert.strictEqual(subLinkCount(strictCount), 2);
    assert.strictEqual(subLinkCount(strictProfile), 1);

    await act(async () => {
      strictCount.set(25);
      strictProfile.set({ label: 'strict-b', noise: 1 });
    });
    assert.strictEqual(container.textContent, '25:25:strict-b');

    await act(async () => {
      strictRoot.unmount();
    });
    assert.strictEqual(subLinkCount(strictCount), 0);
    assert.strictEqual(subLinkCount(strictProfile), 0);

    // 7) Tearing-freedom across sibling diamond consumers + OptimisticLayer + SelectorStabilizer abort safety
    const tearScope = createScope();
    const baseNum = atom(1, { scope: tearScope });
    const scaled = computed(() => baseNum.get() * 10, { scope: tearScope });
    const tearStore = createObjectStore(tearScope, { v: 1, tag: 'ok' });
    const tearRoot = createRoot(container as unknown as Element);
    const observedFrames: string[] = [];

    function SiblingBase(): ReactElement {
      return createElement('span', { id: 'base' }, String(useSignal(baseNum)));
    }
    function SiblingScaled(): ReactElement {
      return createElement('span', { id: 'scaled' }, String(useSignal(scaled)));
    }
    function SiblingObj(): ReactElement {
      const v = useSelector(tearStore, (s) => s.v * 10);
      return createElement('span', { id: 'obj' }, String(v));
    }
    function TearingHarness(): ReactElement {
      return createElement(
        ScopeProvider,
        { scope: tearScope },
        createElement(SiblingBase),
        '|',
        createElement(SiblingScaled),
        '|',
        createElement(SiblingObj),
      );
    }

    await act(async () => {
      tearRoot.render(createElement(TearingHarness));
    });
    const assertNoTearing = (): void => {
      const text = container.textContent ?? '';
      observedFrames.push(text);
      const parts = text.split('|').map(Number);
      assert.strictEqual(parts[1], parts[0]! * 10, `Torn diamond render detected: ${text}`);
      assert.strictEqual(parts[2], parts[0]! * 10, `Torn store render detected: ${text}`);
    };
    assertNoTearing();

    // Rapid batched updates + optimistic update/revert/settle must never tear across siblings
    for (let step = 2; step <= 8; step++) {
      await act(async () => {
        batch(() => {
          baseNum.set(step);
          tearStore.setKey('v', step);
        }, tearScope);
      });
      assertNoTearing();
    }

    const optLayer = createOptimisticLayer(tearScope);
    await act(async () => {
      batch(() => {
        optLayer.update(baseNum, (n) => n + 5);
        optLayer.update(tearStore.field('v'), (n) => n + 5);
      }, tearScope);
    });
    assertNoTearing();
    assert.strictEqual(container.textContent, '13|130|130');

    await act(async () => {
      optLayer.revert();
    });
    assertNoTearing();
    assert.strictEqual(container.textContent, '8|80|80');

    // Concurrent rapid startTransition convergence
    await act(async () => {
      tearRoot.unmount();
    });
    const transRoot = createRoot(container as unknown as Element);
    const tQuery = atom('q0', { scope: tearScope });
    function TransitionView(): ReactElement {
      const d = useDeferredSignal(tQuery);
      return createElement('span', null, `${d.value}:${String(d.isPending)}`);
    }
    await act(async () => {
      transRoot.render(
        createElement(ScopeProvider, { scope: tearScope }, createElement(TransitionView)),
      );
    });
    await act(async () => {
      startTransition(() => tQuery.set('q1'));
      startTransition(() => tQuery.set('q2'));
      startTransition(() => tQuery.set('q3'));
    });
    assert.strictEqual(container.textContent, 'q3:false');
    await act(async () => {
      transRoot.unmount();
    });

    // SelectorStabilizer concurrent aborted-render invariant:
    // Uncommitted getSnapshot() during a discarded render must NOT corrupt committed shouldNotify().
    const stab = new SelectorStabilizer<{ a: number; b: number }, number>();
    const initObj = { a: 1, b: 100 };
    assert.strictEqual(stab.getSnapshot(initObj, selectPairA), 1);
    stab.syncCommitted(selectPairA, 1);
    // Simulate a concurrent render with a new selector `selectPairB` that is later aborted
    assert.strictEqual(stab.getSnapshot(initObj, selectPairB), 100);
    // Mutation to `b` must NOT wake the still-committed `selectPairA` UI
    assert.strictEqual(stab.shouldNotify({ a: 1, b: 200 }), false);
    // Mutation to `a` MUST wake the still-committed `selectPairA` UI
    assert.strictEqual(stab.shouldNotify({ a: 2, b: 200 }), true);

    // 7b) 'use client' directive present in @zwire/react source & useSelector catches child
    //     useInsertionEffect mutation after selector swap (before parent's useInsertionEffect runs).
    const reactSrc = fs.readFileSync(
      new URL('../packages/adapters/react/src/index.ts', import.meta.url),
      'utf8',
    );
    assert.ok(reactSrc.startsWith("'use client';"));

    const swapScope = createScope();
    const pair = atom({ a: 'a1', b: 'b1' }, { scope: swapScope });
    const swapRoot = createRoot(container as unknown as Element);

    function MutatingChild(props: { mode: 'a' | 'b' }): ReactElement | null {
      useInsertionEffect(() => {
        if (props.mode === 'b') {
          pair.set((prev) => ({ ...prev, b: 'b2' }));
        }
      }, [props.mode]);
      return null;
    }

    function SwapParent(props: { mode: 'a' | 'b' }): ReactElement {
      const selected = useSelector(pair, (p) => (props.mode === 'a' ? p.a : p.b));
      return createElement(
        'div',
        null,
        selected,
        createElement(MutatingChild, { mode: props.mode }),
      );
    }

    await act(async () => {
      swapRoot.render(
        createElement(
          ScopeProvider,
          { scope: swapScope },
          createElement(SwapParent, { mode: 'a' }),
        ),
      );
    });
    assert.strictEqual(container.textContent, 'a1');

    await act(async () => {
      swapRoot.render(
        createElement(
          ScopeProvider,
          { scope: swapScope },
          createElement(SwapParent, { mode: 'b' }),
        ),
      );
    });
    assert.strictEqual(container.textContent, 'b2');
    await act(async () => {
      swapRoot.unmount();
    });
    assert.strictEqual(subLinkCount(pair), 0);

    // 8) Full SSR renderToString -> dehydrate -> JSON -> client hydrate -> hydrateRoot E2E
    const { hydrateRoot } = await import('react-dom/client');
    const serverScope = createScope({ mode: 'ssr' });
    const serverTitle = hydratable('title', 'SSR-Ada', { scope: serverScope });
    const serverClicks = hydratable('clicks', 7, { scope: serverScope });

    const ssrHtml = renderToString(
      createElement(
        ScopeProvider,
        { scope: serverScope },
        createElement(HydratedApp, { title: serverTitle, clicks: serverClicks }),
      ),
    );
    assert.strictEqual(ssrHtml, '<section id="ssr-app">SSR-Ada#7</section>');
    const wirePayload = JSON.stringify(dehydrate(serverScope));

    const clientScope = createScope();
    hydrate(clientScope, JSON.parse(wirePayload) as Record<string, unknown>);
    const clientTitle = hydratable('title', 'fallback', { scope: clientScope });
    const clientClicks = hydratable('clicks', 0, { scope: clientScope });

    const hydrateContainer = win.document.createElement('div');
    hydrateContainer.innerHTML = ssrHtml;
    win.document.body.appendChild(hydrateContainer);
    let hRoot!: ReturnType<typeof hydrateRoot>;
    await act(async () => {
      hRoot = hydrateRoot(
        hydrateContainer as unknown as Element,
        createElement(
          ScopeProvider,
          { scope: clientScope },
          createElement(HydratedApp, { title: clientTitle, clicks: clientClicks }),
        ),
      );
    });
    assert.strictEqual(hydrateContainer.textContent, 'SSR-Ada#7');

    await act(async () => {
      clientClicks.set((n) => n + 1);
      clientTitle.set('Hydrated-Grace');
    });
    assert.strictEqual(hydrateContainer.textContent, 'Hydrated-Grace#8');

    await act(async () => {
      hRoot.unmount();
    });
    assert.strictEqual(subLinkCount(clientTitle), 0);
    assert.strictEqual(subLinkCount(clientClicks), 0);

    // 7. SelectorStabilizer caches nextSel in shouldNotify so getSnapshot evaluates only once per change
    {
      let evals = 0;
      const sel = (o: { x: number; y: number }): number => {
        evals++;
        return o.x * 2;
      };
      const cacheStab = new SelectorStabilizer<{ x: number; y: number }, number>(Object.is);
      const s0 = { x: 1, y: 0 };
      const out0 = cacheStab.getSnapshot(s0, sel, Object.is);
      cacheStab.syncCommitted(sel, out0, Object.is);
      assert.strictEqual(out0, 2);
      assert.strictEqual(evals, 1);

      const s1 = { x: 2, y: 0 };
      assert.strictEqual(cacheStab.shouldNotify(s1), true);
      assert.strictEqual(evals, 2);
      const out1 = cacheStab.getSnapshot(s1, sel, Object.is);
      assert.strictEqual(out1, 4);
      // Must reuse cached result from shouldNotify without re-evaluating selector!
      assert.strictEqual(evals, 2);
    }

    // 8. useSelector with ObjectStore uses subscribeField (unrelated keys do not trigger re-eval/re-render)
    {
      const fScope = createScope();
      const fStore = createObjectStore({ a: 1, b: 'init' }, fScope);
      let selCalls = 0;
      let renders = 0;
      const pickA = (s: { a: number; b: string }): number => {
        selCalls++;
        return s.a;
      };
      function FieldView(): ReactElement {
        renders++;
        const a = useSelector(fStore, pickA);
        return createElement('span', { id: 'field-sel' }, String(a));
      }
      const fContainer = win.document.createElement('div');
      win.document.body.appendChild(fContainer);
      let fRoot!: ReturnType<typeof createRoot>;
      await act(async () => {
        fRoot = createRoot(fContainer as unknown as Element);
        fRoot.render(createElement(ScopeProvider, { scope: fScope }, createElement(FieldView)));
      });
      assert.strictEqual(fContainer.textContent, '1');
      const baseRenders = renders;
      const baseSelCalls = selCalls;

      // Mutating unrelated field 'b' must NOT re-evaluate selector or re-render
      await act(async () => {
        fStore.setKey('b', 'changed');
      });
      assert.strictEqual(renders, baseRenders);
      assert.strictEqual(selCalls, baseSelCalls);

      // Mutating selected field 'a' updates DOM and evaluates selector only once
      await act(async () => {
        fStore.setKey('a', 9);
      });
      assert.strictEqual(fContainer.textContent, '9');
      assert.strictEqual(renders, baseRenders + 1);
      assert.strictEqual(selCalls, baseSelCalls + 1);

      await act(async () => {
        fRoot.unmount();
      });
      disposeScope(fScope);
    }

    // 9. ScopeProvider without a scope, useScoped, option objects and misuse errors
    {
      const model = scoped((scope) => ({ scope, n: atom(1, { scope: scope }) }));
      const seen: ReactiveScope[] = [];
      function ModelView(props: { override?: ReactiveScope }): ReactElement {
        const m = useScoped(model, { scope: props.override });
        seen.push(m.scope);
        const n = useSignal(m.n, { scope: props.override });
        const twice = useSelector(m.n, (v) => v * 2, { equals: Object.is });
        const [, setN] = useAtom(m.n, {});
        return createElement('span', { onClick: () => setN((v) => v + 1) }, `${n}:${twice}`);
      }
      // Only a committed provider is held by the enclosing scope: not a server render, and not the
      // extra scope StrictMode's double render creates and drops.
      {
        const enclosing = createScope();
        const heldBy = (): number =>
          (enclosing as unknown as { _cleanups?: Set<unknown> })._cleanups?.size ?? 0;
        const tree = (): ReactElement =>
          createElement(
            StrictMode,
            null,
            createElement(
              ScopeProvider,
              { scope: enclosing },
              createElement(ScopeProvider, null, createElement(ModelView)),
            ),
          );
        for (let i = 0; i < 5; i++) assert.match(renderToString(tree()), /1:2/);
        assert.strictEqual(heldBy(), 0, 'an abandoned render leaves nothing on the parent');
        const heldRoot = createRoot(win.document.createElement('div') as unknown as Element);
        await act(async () => heldRoot.render(tree()));
        await Promise.resolve();
        assert.strictEqual(heldBy(), 1, 'a committed provider ends with the parent');
        await act(async () => heldRoot.unmount());
        await Promise.resolve();
        assert.strictEqual(heldBy(), 0, 'an unmounted provider is released');

        // A parent that ends between render and commit is reported, not silently outlived.
        const EndParent = (): null => {
          useLayoutEffect(() => disposeScope(enclosing), []);
          return null;
        };
        class Boundary extends Component<{ children: ReactNode }, { message?: string }> {
          override state: { message?: string } = {};
          static getDerivedStateFromError(err: Error): { message: string } {
            return { message: err.message };
          }
          override render(): ReactNode {
            return this.state.message ?? this.props.children;
          }
        }
        const lateContainer = win.document.createElement('div');
        const lateRoot = createRoot(lateContainer as unknown as Element);
        const report = console.error;
        console.error = () => {};
        try {
          await act(async () =>
            lateRoot.render(
              createElement(
                Boundary,
                null,
                createElement(
                  ScopeProvider,
                  { scope: enclosing },
                  createElement(
                    ScopeProvider,
                    null,
                    createElement(ModelView),
                    createElement(EndParent),
                  ),
                ),
              ),
            ),
          );
        } finally {
          console.error = report;
        }
        assert.strictEqual(seen.at(-1)!.disposed, true);
        assert.match(lateContainer.textContent ?? '', /scope is disposed/);
        await act(async () => lateRoot.unmount());
      }

      const oContainer = win.document.createElement('div');
      win.document.body.appendChild(oContainer);
      const oRoot = createRoot(oContainer as unknown as Element);
      await act(async () => {
        oRoot.render(
          createElement(
            StrictMode,
            null,
            createElement(ScopeProvider, null, createElement(ModelView)),
          ),
        );
      });
      const owned = seen.at(-1)!;
      assert.notStrictEqual(owned, defaultScope);
      assert.strictEqual(owned.mode, 'client');
      await Promise.resolve();
      assert.strictEqual(owned.disposed, false, 'StrictMode effect replay must not dispose');
      await act(async () => {
        model(owned).n.set(2);
      });
      assert.strictEqual(oContainer.textContent, '2:4');
      await act(async () => oRoot.render(null));
      await Promise.resolve();
      assert.strictEqual(owned.disposed, true, 'final unmount disposes the owned scope');

      // The owned scope follows `mode`, and disposing the enclosing scope disposes it
      const parent = createScope();
      const outer = createScope();
      await act(async () => {
        oRoot.render(
          createElement(
            ScopeProvider,
            { scope: parent },
            createElement(ScopeProvider, { mode: 'ssr' }, createElement(ModelView)),
          ),
        );
      });
      const nested = seen.at(-1)!;
      assert.strictEqual(nested.mode, 'ssr');
      assert.notStrictEqual(nested, parent);
      await act(async () => {
        oRoot.render(
          createElement(
            ScopeProvider,
            { scope: parent },
            createElement(ScopeProvider, null, createElement(ModelView, { override: outer })),
          ),
        );
      });
      assert.strictEqual(seen.at(-1), outer, 'options.scope overrides the provided scope');
      await Promise.resolve();
      assert.strictEqual(nested.disposed, true, 'a replaced owned scope is disposed');
      await act(async () => {
        oRoot.render(
          createElement(
            ScopeProvider,
            { scope: parent },
            createElement(ScopeProvider, null, createElement(ModelView)),
          ),
        );
      });
      const cascaded = seen.at(-1)!;
      assert.strictEqual(cascaded.mode, 'client');
      await act(async () => oRoot.unmount());
      const kept = createScope();
      const keptContainer = win.document.createElement('div');
      const keptRoot = createRoot(keptContainer as unknown as Element);
      await act(async () => {
        keptRoot.render(
          createElement(
            ScopeProvider,
            { scope: kept },
            createElement(ScopeProvider, null, createElement(ModelView)),
          ),
        );
      });
      const child = seen.at(-1)!;
      disposeScope(kept);
      assert.strictEqual(child.disposed, true, 'disposing the enclosing scope cascades');
      await act(async () => keptRoot.unmount());
      assert.throws(
        () => renderToString(createElement(ScopeProvider, { scope: kept })),
        /\[@zwire\/react\] ScopeProvider received a disposed scope/,
      );
      disposeScope(parent);
      disposeScope(outer);
    }

    // 10. Collections, resources and hydration through the mirror subpaths
    {
      const flow = flowFixture(createScope());
      function Flow(): ReactElement {
        const [offset, setOffset] = useState(0);
        const remoteProfile = useResource(flow.profile);
        const { refetch, mutate } = remoteProfile;
        useInsertionEffect(() => flow.expose({ setOffset, refetch, mutate }));
        return createElement(
          'span',
          null,
          describeFlow({
            top: useCollectionTopK(flow.orders, 2),
            page: useCollectionRange(flow.orders, offset, 2),
            item: useCollectionItem(flow.orders, 1),
            size: useCollectionSize(flow.orders),
            ledger: useCollectionRange(flow.ledger, 0, 5),
            status: remoteProfile.status,
            data: remoteProfile.data,
            error: remoteProfile.error,
            pending: remoteProfile.pending,
            title: useSignal(useScoped(flowModel).title),
          }),
        );
      }
      const flowContainer = win.document.createElement('div');
      const flowRoot = createRoot(flowContainer as unknown as Element);
      await act(async () => {
        flowRoot.render(
          createElement(
            StrictMode,
            null,
            createElement(
              ScopeProvider,
              { scope: flow.scope },
              createElement(HydrationBoundary, { state: flow.state }, createElement(Flow)),
            ),
          ),
        );
      });
      await flow.exercise({
        text: () => flowContainer.textContent,
        apply: (change) => act(async () => change?.()),
        unmount: () => act(async () => flowRoot.unmount()),
      });
      disposeScope(flow.scope);

      // A later snapshot object is applied after commit; the same object never twice
      const hydScope = createScope();
      const hydContainer = win.document.createElement('div');
      const hydRoot = createRoot(hydContainer as unknown as Element);
      function Title(props: { state: { title: string } }): ReactElement {
        useHydrate(props.state, { scope: hydScope });
        return createElement('b', null, useSignal(flowModel(hydScope).title));
      }
      const firstState = { title: 'one' };
      await act(async () => hydRoot.render(createElement(Title, { state: firstState })));
      assert.strictEqual(hydContainer.textContent, 'one');
      await act(async () => hydRoot.render(createElement(Title, { state: { title: 'two' } })));
      assert.strictEqual(hydContainer.textContent, 'two');
      await act(async () => hydRoot.render(createElement(Title, { state: firstState })));
      assert.strictEqual(hydContainer.textContent, 'two');
      await act(async () => hydRoot.unmount());
      disposeScope(hydScope);

      // useSuspenseResource: fallback on the first load, last value while refreshing, error boundary
      const susScope = createScope();
      const loads: { resolve(v: string): void; reject(e: unknown): void }[] = [];
      const remote = resource(
        () =>
          new Promise<string>((resolve, reject) => {
            loads.push({ resolve, reject });
          }),
        { scope: susScope, lazy: true },
      );
      class Boundary extends Component<{ children?: ReactNode }, { message?: string }> {
        override state: { message?: string } = {};
        static getDerivedStateFromError(err: Error): { message: string } {
          return { message: err.message };
        }
        override render(): ReactNode {
          return this.state.message === undefined
            ? this.props.children
            : createElement('i', null, this.state.message);
        }
      }
      function Remote(): ReactElement {
        return createElement('b', null, useSuspenseResource(remote));
      }
      const susContainer = win.document.createElement('div');
      const susRoot = createRoot(susContainer as unknown as Element);
      const errors = console.error;
      console.error = () => {};
      try {
        await act(async () => {
          susRoot.render(
            createElement(
              Boundary,
              null,
              createElement(Suspense, { fallback: 'loading' }, createElement(Remote)),
            ),
          );
        });
        assert.strictEqual(susContainer.textContent, 'loading');
        await act(async () => loads.shift()!.resolve('v1'));
        assert.strictEqual(susContainer.textContent, 'v1');
        await act(async () => remote.refetch());
        assert.strictEqual(susContainer.textContent, 'v1', 'refreshing keeps the last value');
        await act(async () => loads.shift()!.resolve('v2'));
        assert.strictEqual(susContainer.textContent, 'v2');
        await act(async () => remote.refetch());
        await act(async () => loads.shift()!.reject(new Error('down')));
        assert.strictEqual(susContainer.textContent, 'down');
        await act(async () => susRoot.unmount());
      } finally {
        console.error = errors;
      }
      disposeScope(susScope);

      // useSyncBridge: lifecycle-bound connect, outbound push, remote patch, enabled toggle,
      // StrictMode double-mount with factory, and unmount auto-dispose
      {
        const syncScope = createScope();
        const synced = hydratable('syncCount', 0, { scope: syncScope });
        const pushed: StatePatch[][] = [];
        let remoteDeliver: ((patches: readonly StatePatch[]) => void) | undefined;
        let connects = 0;
        let disconnects = 0;
        const makeAdapter = (): SyncAdapter => ({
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
        });
        function SyncView({ enabled }: { enabled: boolean }) {
          useSyncBridge(makeAdapter, { enabled });
          const val = useSignal(synced);
          return createElement('span', null, String(val));
        }
        const syncContainer = win.document.createElement('div');
        const syncRoot = createRoot(syncContainer as unknown as Element);
        const renderSync = (enabled: boolean) =>
          createElement(
            StrictMode,
            null,
            createElement(
              ScopeProvider,
              { scope: syncScope },
              createElement(SyncView, { enabled }),
            ),
          );
        await act(async () => {
          syncRoot.render(renderSync(true));
        });
        assert.strictEqual(connects, 2, 'StrictMode double-mounts the factory adapter');
        assert.strictEqual(disconnects, 1, 'StrictMode cleans up the first mount');
        assert.strictEqual(syncContainer.textContent, '0');
        await act(async () => {
          synced.set(5);
        });
        assert.strictEqual(pushed.length, 1);
        assert.strictEqual(pushed[0]![0]!.value, 5);
        await act(async () => {
          remoteDeliver!([{ key: 'syncCount', value: 12, origin: 'remote', txId: 'srv_r1' }]);
        });
        assert.strictEqual(syncContainer.textContent, '12');
        await act(async () => syncRoot.render(renderSync(false)));
        assert.strictEqual(disconnects, 2, 'disabling detaches the bridge');
        await act(async () => {
          synced.set(13);
        });
        assert.strictEqual(pushed.length, 1, 'writes while disabled do not push');
        await act(async () => syncRoot.render(renderSync(true)));
        assert.strictEqual(connects, 3);
        await act(async () => syncRoot.unmount());
        assert.strictEqual(disconnects, 3, 'unmount disposes the bridge');
        disposeScope(syncScope);
      }

      // useCollectionAggregate, useCollectionGroupBy, useCollectionSyncBridge, useWireSession, useDevtools & DevtoolsPanel
      {
        const extScope = createScope();
        type Row = { id: number; side: 'buy' | 'sell'; qty: number };
        const book = createQueryCollection<Row, number>({
          scope: extScope,
          getId: (r) => r.id,
          compare: (a, b) => a.id - b.id,
        });
        book.upsert({ id: 1, side: 'buy', qty: 10 });
        book.upsert({ id: 2, side: 'sell', qty: 5 });
        book.upsert({ id: 3, side: 'buy', qty: 20 });

        const pushedCols: CollectionPatch[][] = [];
        const sentFrames: WireFrame[] = [];
        let deliverFrame: ((f: WireFrame) => void) | undefined;
        const colAdapter: CollectionSyncAdapter = {
          push(p) {
            pushedCols.push([...p]);
          },
          subscribe() {
            return () => {};
          },
        };
        const frameAdapter: WireFrameAdapter = {
          send(f) {
            sentFrames.push(f);
          },
          subscribe(cb) {
            deliverFrame = cb;
            return () => {
              deliverFrame = undefined;
            };
          },
          reconnect() {
            reconnects++;
          },
        };
        let reconnects = 0;
        const sumQty = (rows: readonly Row[]): number => rows.reduce((s, r) => s + r.qty, 0);
        const bySide = (r: Row): 'buy' | 'sell' => r.side;
        let dtRef: ReturnType<typeof useDevtools> | undefined;
        let sessionRef: ReturnType<typeof useWireSession> | undefined;
        const refused: string[] = [];
        function ExtendedView(): ReactElement {
          const total = useCollectionAggregate(book, sumQty);
          const groups = useCollectionGroupBy(book, bySide);
          useCollectionSyncBridge(colAdapter, { collections: { book } });
          const session = useWireSession(frameAdapter, {
            role: 'client',
            peerId: 'react_cli',
            heartbeatTimeoutMs: 5,
            onRejected: (frame) => refused.push(frame.txId),
          });
          const dt = useDevtools();
          useInsertionEffect(() => {
            dtRef = dt;
            sessionRef = session;
          });
          return createElement(
            'div',
            null,
            createElement(
              'span',
              { id: 'ext-summary' },
              `${total}:${groups.get('buy')?.length ?? 0}:${session.state}:${String(session.lastAppliedSeq)}`,
            ),
            createElement(DevtoolsPanel, { scope: extScope }),
          );
        }
        const extContainer = win.document.createElement('div');
        win.document.body.appendChild(extContainer);
        const extRoot = createRoot(extContainer as unknown as Element);
        await act(async () => {
          extRoot.render(
            createElement(ScopeProvider, { scope: extScope }, createElement(ExtendedView)),
          );
        });
        assert.strictEqual(
          extContainer.querySelector('#ext-summary')?.textContent,
          '35:2:handshaking:0',
        );
        assert.ok(sentFrames.some((f) => f.type === 'hello'));
        await act(async () => {
          deliverFrame?.({
            v: 5,
            type: 'welcome',
            peerId: 'srv',
            capabilities: ['resume', 'ack', 'retry'],
            seq: 1,
          });
          book.upsert({ id: 4, side: 'buy', qty: 15 });
        });
        const dtScope = createScope();
        const dtContainer = win.document.createElement('div');
        win.document.body.appendChild(dtContainer);
        const dtRoot = createRoot(dtContainer as unknown as Element);
        await act(async () => {
          dtRoot.render(
            createElement(
              ScopeProvider,
              { scope: dtScope },
              createElement(DevtoolsPanel, { includeValues: true, editable: true }),
            ),
          );
        });
        const editableCount = atom(6, { scope: dtScope, label: 'ReactCount' });
        editableCount.set(7);
        await new Promise((resolve) => setTimeout(resolve, 30));
        const shadow = (dtContainer.querySelector('.zwire-devtools') as unknown as HTMLElement)
          .shadowRoot!;
        const card = [...shadow.querySelectorAll<HTMLButtonElement>('.node')].find((n) =>
          n.textContent?.includes('ReactCount'),
        )!;
        card.click();
        const form = shadow.querySelector<HTMLFormElement>('aside form.editor')!;
        const input = form.querySelector<HTMLInputElement>('input')!;
        assert.strictEqual(input.value, '7');
        input.value = '42';
        form.dispatchEvent(new win.Event('submit', { cancelable: true }) as unknown as Event);
        assert.strictEqual(editableCount.get(), 42);
        await act(async () => dtRoot.unmount());
        dtContainer.remove();
        disposeScope(dtScope);

        assert.strictEqual(extContainer.querySelector('#ext-summary')?.textContent, '50:3:ready:1');
        sessionRef!.ping();
        await new Promise((resolve) => setTimeout(resolve, 30));
        assert.strictEqual(reconnects, 1, 'a peer that does not answer is given up');
        await act(async () => {
          deliverFrame?.({
            v: 5,
            type: 'patch',
            txId: 'srv_seq_2',
            seq: 2,
            patches: [],
          });
        });
        assert.strictEqual(extContainer.querySelector('#ext-summary')?.textContent, '50:3:ready:2');
        // A plain write waits for its answer, can be sent again, and gives way when it is refused.
        const title = hydratable('title', 'a', { scope: extScope });
        title.set('b');
        assert.strictEqual(sessionRef!.unansweredCount, 1);
        sessionRef!.resend();
        const [first, again] = sentFrames.slice(-2);
        assert.ok(first?.type === 'patch');
        assert.deepStrictEqual(again, first);
        await act(async () => {
          deliverFrame?.({
            v: 5,
            type: 'nack',
            txId: first.txId,
            code: 'CONFLICT',
            patches: [{ key: 'title', value: 'a', origin: 'remote', txId: first.txId }],
          });
        });
        assert.deepStrictEqual(refused, [first.txId]);
        assert.strictEqual(sessionRef!.unansweredCount, 0);
        assert.strictEqual(title.get(), 'a');
        assert.strictEqual(pushedCols.length, 1);
        assert.ok(dtRef !== undefined && dtRef.toMermaid().startsWith('graph LR'));
        await act(async () => extRoot.unmount());
        disposeScope(extScope);
      }
    }
  } finally {
    for (const key of domKeys) {
      const desc = savedDescriptors.get(key);
      if (desc === undefined) {
        Reflect.deleteProperty(globalThis, key);
      } else {
        Object.defineProperty(globalThis, key, desc);
      }
    }
    await win.happyDOM.close();
  }
}

export async function test18React19RuntimeHooks(): Promise<void> {
  assertControllerCopiesMatch();
  await testTxControllers();
  testSsrRenderingAndScopeIsolation();
  await testClientHooksWithDom();
}
