import assert from 'node:assert/strict';
import { createSSRApp, defineComponent, h, type PropType } from 'vue';
import { renderToString } from 'vue/server-renderer';
import {
  createScope,
  defaultScope,
  disposeScope,
  type Atom,
  type ReactiveScope,
  atom,
} from '@zwire/core';
import {
  ScopeKey,
  ScopeProvider,
  provideScope,
  useAtom,
  useSignal,
  useSelector,
  useScope,
} from '@zwire/vue';
import { runClientScript, subLinkCount } from './adapters/harness.ts';

type User = { name: string; score: number };

const SsrProfile = defineComponent({
  props: {
    user: { type: Object as PropType<Atom<User>>, required: true },
    expectedScope: { type: Object as PropType<ReactiveScope>, required: true },
  },
  setup(props) {
    assert.strictEqual(useScope(), props.expectedScope);
    const full = useSignal(props.user);
    const name = useSelector(props.user, (u) => u.name);
    const model = useAtom(props.user);
    return () => h('div', `${name.value}:${full.value.score}:${model.value.score}`);
  },
});

function renderProfile(scope: ReactiveScope, user: Atom<User>): Promise<string> {
  return renderToString(
    createSSRApp({
      render: () =>
        h(ScopeProvider, { scope }, () => h(SsrProfile, { user, expectedScope: scope })),
    }),
  );
}

async function testSsrRenderingAndScopeIsolation(): Promise<void> {
  // Concurrent requests render against isolated SSR scopes
  const ssr1 = createScope({ mode: 'ssr' });
  const ssr2 = createScope({ mode: 'ssr' });
  const user1 = atom<User>({ name: 'Ada', score: 10 }, { scope: ssr1 });
  const user2 = atom<User>({ name: 'Grace', score: 20 }, { scope: ssr2 });
  const [html1, html2] = await Promise.all([
    renderProfile(ssr1, user1),
    renderProfile(ssr2, user2),
  ]);
  assert.ok(html1.includes('<div>Ada:10:10</div>'), html1);
  assert.ok(html2.includes('<div>Grace:20:20</div>'), html2);
  assert.strictEqual(subLinkCount(user1), 0);
  assert.strictEqual(subLinkCount(user2), 0);

  // A client-mode scope rendered on the server must not retain any subscription either:
  // Vue stops setup-time watchers once the request has rendered.
  const clientScope = createScope();
  const clientUser = atom<User>({ name: 'Linus', score: 30 }, { scope: clientScope });
  const html3 = await renderProfile(clientScope, clientUser);
  assert.ok(html3.includes('<div>Linus:30:30</div>'), html3);
  assert.strictEqual(subLinkCount(clientUser), 0);

  // Without a provider the default scope is injected
  const Probe = defineComponent({
    setup() {
      assert.strictEqual(useScope(), defaultScope);
      const value = useSignal(clientUser, { scope: clientScope });
      return () => h('p', value.value.name);
    },
  });
  assert.strictEqual(await renderToString(createSSRApp(Probe)), '<p>Linus</p>');
  assert.strictEqual(subLinkCount(clientUser), 0);

  // Auto-created SSR ScopeProvider must not leak closures into defaultScope._cleanups
  const defaultCleanupsBefore =
    (defaultScope as unknown as { _cleanups?: Set<unknown> })._cleanups?.size ?? 0;
  for (let i = 0; i < 5; i++) {
    const AutoSsr = defineComponent({
      setup() {
        return () =>
          h(ScopeProvider, { mode: 'ssr' }, () =>
            h(
              defineComponent({
                setup() {
                  const sc = useScope();
                  assert.strictEqual(sc.mode, 'ssr');
                  assert.notStrictEqual(sc, defaultScope);
                  return () => h('span', 'ssr-ok');
                },
              }),
            ),
          );
      },
    });
    assert.ok((await renderToString(createSSRApp(AutoSsr))).includes('ssr-ok'));
  }
  const defaultCleanupsAfter =
    (defaultScope as unknown as { _cleanups?: Set<unknown> })._cleanups?.size ?? 0;
  assert.strictEqual(defaultCleanupsAfter, defaultCleanupsBefore);

  // Without `mode` the scope is a client one, and server rendering never unmounts it either.
  const made: ReactiveScope[] = [];
  const Provided = defineComponent({
    setup() {
      made.push(provideScope());
      return () =>
        h(ScopeProvider, null, () =>
          h(
            defineComponent({
              setup() {
                made.push(useScope());
                return () => h('i', 'client-ok');
              },
            }),
          ),
        );
    },
  });
  for (let i = 0; i < 5; i++) {
    assert.ok((await renderToString(createSSRApp(Provided))).includes('client-ok'));
  }
  const defaultCleanupsClient =
    (defaultScope as unknown as { _cleanups?: Set<unknown> })._cleanups?.size ?? 0;
  assert.strictEqual(defaultCleanupsClient, defaultCleanupsBefore);

  // A request scope ends what was rendered under it.
  made.length = 0;
  const request = createScope({ mode: 'ssr' });
  const app = createSSRApp(Provided);
  app.provide(ScopeKey, request);
  await renderToString(app);
  assert.deepStrictEqual(
    made.map((s) => [s.mode, s.disposed]),
    [
      ['ssr', false],
      ['ssr', false],
    ],
  );
  disposeScope(request);
  assert.ok(made.every((s) => s.disposed));
}

export async function test22Vue3Adapter(): Promise<void> {
  await testSsrRenderingAndScopeIsolation();
  runClientScript('vue.client.ts');
}
