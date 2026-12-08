import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const THIS_FILE = fileURLToPath(import.meta.url);
const IS_WIN = process.platform === 'win32';
const PACKAGES = [
  { dirName: 'core', relDir: 'packages/core', name: '@zwire/core' },
  { dirName: 'react', relDir: 'packages/adapters/react', name: '@zwire/react' },
  { dirName: 'vue', relDir: 'packages/adapters/vue', name: '@zwire/vue' },
  { dirName: 'solid', relDir: 'packages/adapters/solid', name: '@zwire/solid' },
  { dirName: 'svelte', relDir: 'packages/adapters/svelte', name: '@zwire/svelte' },
];

// @zwire/solid declares `engines.node >= 22.12` (matching solid-js 2); older Node lines still verify every other package.
const [NODE_MAJOR = 0, NODE_MINOR = 0] = process.versions.node.split('.').map(Number);
const SUPPORTS_SOLID = NODE_MAJOR > 22 || (NODE_MAJOR === 22 && NODE_MINOR >= 12);

function verifyManifestAndExportPaths(pkgDir, expectedName, pkg) {
  assert.strictEqual(pkg.name, expectedName);
  assert.strictEqual(pkg.type, 'module');
  assert.strictEqual(pkg.sideEffects, false);
  assert.ok(pkg.files?.includes('dist'), `${expectedName} package.json files must include dist`);

  for (const [subpath, target] of Object.entries(pkg.exports)) {
    if (typeof target === 'string') {
      const resolved = path.resolve(pkgDir, target);
      assert.ok(
        fs.existsSync(resolved),
        `Missing export target for "${expectedName}" "${subpath}": ${target}`,
      );
      continue;
    }
    assert.ok(target.types, `Missing "types" condition for "${expectedName}" export "${subpath}"`);
    assert.ok(
      target.default,
      `Missing "default" condition for "${expectedName}" export "${subpath}"`,
    );
    const typesPath = path.resolve(pkgDir, target.types);
    const defaultPath = path.resolve(pkgDir, target.default);
    assert.ok(
      fs.existsSync(typesPath),
      `Missing types file for "${expectedName}" "${subpath}": ${target.types}`,
    );
    assert.ok(
      fs.existsSync(defaultPath),
      `Missing JS file for "${expectedName}" "${subpath}": ${target.default}`,
    );
  }
}

function runStagedSmoke(tsRootDir) {
  const linkType = IS_WIN ? 'junction' : 'dir';
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'zwire-runtime-smoke-'));
  try {
    const tmpNodeModules = path.join(tmpDir, 'node_modules');
    const tmpScope = path.join(tmpNodeModules, '@zwire');
    fs.mkdirSync(tmpScope, { recursive: true });

    // Stage only the shipped `package.json` + `dist/` of each workspace package so both Node
    // and Bun resolve bare `@zwire/*` specifiers exclusively against built artifacts.
    for (const pkgSpec of PACKAGES) {
      const srcPkgDir = path.join(tsRootDir, pkgSpec.relDir);
      const dstPkgDir = path.join(tmpScope, pkgSpec.dirName);
      fs.mkdirSync(dstPkgDir, { recursive: true });
      fs.copyFileSync(path.join(srcPkgDir, 'package.json'), path.join(dstPkgDir, 'package.json'));
      fs.cpSync(path.join(srcPkgDir, 'dist'), path.join(dstPkgDir, 'dist'), { recursive: true });
    }

    // Link peer/runtime dependencies from ts/node_modules (excluding @zwire and hidden caches).
    // Resolve realpaths and expand @scope directories so nested pnpm junctions work across Windows drives.
    const rootNodeModules = path.join(tsRootDir, 'node_modules');
    for (const entry of fs.readdirSync(rootNodeModules, { withFileTypes: true })) {
      if (entry.name === '@zwire' || entry.name.startsWith('.')) continue;
      const srcPath = path.join(rootNodeModules, entry.name);
      const dstPath = path.join(tmpNodeModules, entry.name);
      if (entry.name.startsWith('@')) {
        fs.mkdirSync(dstPath, { recursive: true });
        for (const sub of fs.readdirSync(srcPath, { withFileTypes: true })) {
          fs.symlinkSync(
            fs.realpathSync(path.join(srcPath, sub.name)),
            path.join(dstPath, sub.name),
            linkType,
          );
        }
      } else {
        fs.symlinkSync(fs.realpathSync(srcPath), dstPath, linkType);
      }
    }

    fs.writeFileSync(
      path.join(tmpDir, 'package.json'),
      JSON.stringify({ name: 'zwire-runtime-smoke', private: true, type: 'module' }, null, 2),
    );
    const stagedScript = path.join(tmpDir, 'smoke.mjs');
    fs.copyFileSync(THIS_FILE, stagedScript);

    execFileSync(process.execPath, [stagedScript, '--staged'], {
      cwd: tmpDir,
      stdio: 'inherit',
    });
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

async function verifyRuntimeExportsAndSmoke() {
  const { createElement } = await import('react');
  const { renderToString } = await import('react-dom/server');
  const { createSSRApp, defineComponent, h } = await import('vue');
  const { renderToString: renderVueToString } = await import('vue/server-renderer');

  const core = await import('@zwire/core');
  const tx = await import('@zwire/core/tx');
  const collections = await import('@zwire/core/collections');
  const protocol = await import('@zwire/core/protocol');
  const store = await import('@zwire/core/store');
  const optics = await import('@zwire/core/optics');
  const asyncReads = await import('@zwire/core/resource');
  const devtools = await import('@zwire/core/devtools');
  const react = await import('@zwire/react');
  const vue = await import('@zwire/vue');
  const solid = SUPPORTS_SOLID ? await import('@zwire/solid') : undefined;
  const svelte = await import('@zwire/svelte');

  const expectedExports = [
    {
      pkgName: '@zwire/core',
      mod: core,
      names: [
        'atom',
        'batch',
        'computed',
        'createChildScope',
        'createScope',
        'defaultScope',
        'disposeScope',
        'effect',
        'flush',
        'onUnwatched',
        'onWatched',
        'scoped',
        'subscribe',
        'untracked',
      ],
    },
    {
      pkgName: '@zwire/core/tx',
      mod: tx,
      names: ['StmConflictError', 'createDraft', 'createOptimisticLayer', 'runOptimistic'],
    },
    { pkgName: '@zwire/core/collections', mod: collections, names: ['createCollection'] },
    {
      pkgName: '@zwire/core/protocol',
      mod: protocol,
      names: [
        'attachInspector',
        'createSyncBridge',
        'dehydrate',
        'fromExternalSource',
        'hydratable',
        'hydrate',
      ],
    },
    {
      pkgName: '@zwire/core/store',
      mod: store,
      names: ['createDeepStore', 'createObjectStore'],
    },
    { pkgName: '@zwire/core/optics', mod: optics, names: ['createAtomMap', 'focus', 'lens'] },
    { pkgName: '@zwire/core/resource', mod: asyncReads, names: ['resource'] },
    { pkgName: '@zwire/core/devtools', mod: devtools, names: ['createInspectableScope'] },
    {
      pkgName: '@zwire/react',
      mod: react,
      names: [
        'ScopeProvider',
        'SelectorStabilizer',
        'useAtom',
        'useDeferredSignal',
        'useSelector',
        'useSignal',
        'useScope',
        'useScoped',
      ],
    },
    {
      pkgName: '@zwire/vue',
      mod: vue,
      names: [
        'ScopeKey',
        'ScopeProvider',
        'provideScope',
        'useAtom',
        'useSelector',
        'useSignal',
        'useScope',
        'useScoped',
      ],
    },
    {
      pkgName: '@zwire/svelte',
      mod: svelte,
      names: [
        'provideScope',
        'toReadable',
        'toWritable',
        'useAtom',
        'useSelector',
        'useSignal',
        'useScope',
        'useScoped',
      ],
    },
  ];
  if (solid !== undefined) {
    expectedExports.push({
      pkgName: '@zwire/solid',
      mod: solid,
      names: [
        'ScopeContext',
        'ScopeProvider',
        'useAtom',
        'useSelector',
        'useSignal',
        'useScope',
        'useScoped',
      ],
    });
  }

  const hookPackages = ['react', 'vue', 'svelte'];
  if (SUPPORTS_SOLID) hookPackages.push('solid');
  await Promise.all(
    hookPackages.map(async (name) => {
      const subpaths = {
        collections: [
          'useCollectionTopK',
          'useCollectionRange',
          'useCollectionItem',
          'useCollectionSize',
        ],
        resource: ['useResource', 'useSuspenseResource'],
        protocol:
          name === 'svelte'
            ? ['useHydrate', 'useSyncBridge']
            : ['useHydrate', 'HydrationBoundary', 'useSyncBridge'],
      };
      const loaded = await Promise.all(
        Object.entries(subpaths).map(async ([sub, names]) => {
          const pkgName = `@zwire/${name}/${sub}`;
          return { pkgName, mod: await import(pkgName), names };
        }),
      );
      expectedExports.push(...loaded);
      const txName = `@zwire/${name}/tx`;
      expectedExports.push({
        pkgName: txName,
        mod: await import(txName),
        names: ['useOptimisticLayer', 'useOptimisticAction', 'useDraft'],
      });
    }),
  );

  for (const { pkgName, mod, names } of expectedExports) {
    for (const exportName of names) {
      assert.ok(
        exportName in mod && mod[exportName] !== undefined,
        `Built module ${pkgName} is missing export "${exportName}"`,
      );
    }
  }

  // 1) @zwire/core
  const scope = core.createScope();
  const count = core.atom(2, { scope });
  const doubled = core.computed(() => count.get() * 2, { scope });
  const seen = [];
  const stopDoubled = doubled.subscribe((v) => seen.push(v));
  assert.strictEqual(doubled.get(), 4);
  core.batch(() => {
    count.set(3);
    count.set(5);
  }, scope);
  assert.strictEqual(doubled.get(), 10);
  assert.deepStrictEqual(seen, [10]);
  stopDoubled();

  const tempScope = core.createScope();
  const tempAtom = core.atom(1, { scope: tempScope });
  const effectLog = [];
  core.effect(
    (onCleanup) => {
      const val = tempAtom.get();
      effectLog.push(`run:${val}`);
      onCleanup(() => effectLog.push(`clean:${val}`));
    },
    { scope: tempScope },
  );
  tempAtom.set(2);
  core.flush(tempScope);
  core.disposeScope(tempScope);
  assert.strictEqual(tempScope.disposed, true);
  assert.deepStrictEqual(effectLog, ['run:1', 'clean:1', 'run:2', 'clean:2']);

  // 2) @zwire/core/tx
  const likes = core.atom(10, { scope });
  const layer = tx.createOptimisticLayer(scope);
  layer.update(likes, (n) => n + 1);
  likes.set(15); // auto-rebase
  assert.strictEqual(likes.get(), 16);
  layer.revert();
  assert.strictEqual(likes.get(), 15);

  const draft = tx.createDraft(scope);
  assert.strictEqual(draft.get(likes), 15);
  draft.set(likes, 20);
  likes.set(16);
  assert.throws(() => draft.commit({ verifyReads: true }), tx.StmConflictError);

  // 3) @zwire/core/collections
  const col = collections.createCollection({
    scope,
    getId: (r) => r.id,
    compare: (a, b) => b.score - a.score,
    initial: [
      { id: 1, score: 10 },
      { id: 2, score: 50 },
      { id: 3, score: 30 },
    ],
  });
  const top2 = col.topK(2);
  assert.deepStrictEqual(
    top2.get().map((r) => r.id),
    [2, 3],
  );
  col.upsert({ id: 4, score: 100 });
  assert.deepStrictEqual(
    top2.get().map((r) => r.id),
    [4, 2],
  );

  // 4) @zwire/core/protocol (hydration + external source + sync bridge + inspector)
  const ssrScope = core.createScope({ mode: 'ssr' });
  const srvUser = protocol.hydratable('user', 'Ada', { scope: ssrScope });
  srvUser.set('Grace');
  const dehydrated = protocol.dehydrate(ssrScope);
  const clientScope = core.createScope();
  protocol.hydrate(clientScope, dehydrated);
  const cliUser = protocol.hydratable('user', '', { scope: clientScope });
  assert.strictEqual(cliUser.get(), 'Grace');

  let extVal = 1;
  const extListeners = new Set();
  const extSig = protocol.fromExternalSource(
    {
      getSnapshot: () => extVal,
      subscribe: (cb) => {
        extListeners.add(cb);
        return () => extListeners.delete(cb);
      },
    },
    { scope },
  );
  assert.strictEqual(extSig.get(), 1);
  const extSeen = [];
  const stopExt = extSig.subscribe((v) => extSeen.push(v));
  extVal = 2;
  for (const cb of extListeners) cb(extVal);
  assert.deepStrictEqual(extSeen, [2]);
  stopExt();

  const writes = [];
  const unsubInsp = protocol.attachInspector(scope, {
    onWrite: (ev) => writes.push(ev.nextValue),
  });
  const pushed = [];
  const syncAtom = protocol.hydratable('syncKey', 'v1', { scope });
  const bridge = protocol.createSyncBridge(scope, {
    push: (patches) => pushed.push(...patches),
    subscribe: () => () => {},
  });
  syncAtom.set('v2');
  assert.strictEqual(pushed.length, 1);
  assert.strictEqual(pushed[0].value, 'v2');
  assert.ok(writes.includes('v2'));
  bridge.dispose();
  unsubInsp();

  // 5) @zwire/core/store (ObjectStore + DeepStore)
  const objStore = store.createObjectStore(scope, { a: 1, b: 'x' });
  const prevSnap = objStore.get();
  objStore.setKey('a', 2);
  assert.strictEqual(prevSnap.a, 1);
  assert.strictEqual(objStore.get().a, 2);

  const deepStore = store.createDeepStore(scope, { nested: { ok: false } });
  const okSel = deepStore.select((s) => s.nested.ok);
  assert.strictEqual(okSel.get(), false);
  deepStore.setKey('nested', { ok: true });
  assert.strictEqual(okSel.get(), true);

  // 6) @zwire/core/optics
  const fields = optics.createAtomMap(scope, () => '');
  fields.set('email', 'ada@example.com');
  assert.strictEqual(fields.get('email').get(), 'ada@example.com');
  const form = core.atom({ user: { name: 'Ada' } }, { scope });
  const nameLens = optics.focus(form, 'user', 'name');
  const lensSeen = [];
  const stopLens = nameLens.subscribe((v) => lensSeen.push(v));
  nameLens.set('Linus');
  assert.deepStrictEqual(lensSeen, ['Linus']);
  stopLens();

  const debugScope = devtools.createInspectableScope();
  const seed = core.atom(1, { label: 'seed', scope: debugScope });
  assert.equal(debugScope.inspectGraph()[0].label, 'seed');
  const child = core.createChildScope(debugScope);
  const result = asyncReads.resource(() => Promise.resolve(seed.peek()), { scope: child });
  await result.state.get().promise;
  assert.equal(result.read(), 1);
  core.disposeScope(debugScope);
  assert.equal(result.state.get().status, 'disposed');

  // 7) @zwire/react (SSR renderToString)
  const reactSsrScope = core.createScope({ mode: 'ssr' });
  const reactUser = core.atom({ name: 'Ada', score: 42 }, { scope: reactSsrScope });
  function ProfileView() {
    const activeScope = react.useScope();
    assert.strictEqual(activeScope, reactSsrScope);
    const full = react.useSignal(reactUser);
    const deferred = react.useDeferredSignal(reactUser);
    const name = react.useSelector(reactUser, (u) => u.name);
    return createElement('span', null, `${name}:${full.score}:${deferred.value.score}`);
  }
  const html = renderToString(
    createElement(react.ScopeProvider, { scope: reactSsrScope }, createElement(ProfileView)),
  );
  assert.strictEqual(html, '<span>Ada:42:42</span>');

  // 8) @zwire/vue (SSR renderToString)
  const vueSsrScope = core.createScope({ mode: 'ssr' });
  const vueUser = core.atom({ name: 'Ada', score: 42 }, { scope: vueSsrScope });
  const VueProfile = defineComponent({
    setup() {
      assert.strictEqual(vue.useScope(), vueSsrScope);
      const full = vue.useSignal(vueUser);
      const model = vue.useAtom(vueUser);
      const name = vue.useSelector(vueUser, (u) => u.name);
      return () => h('span', `${name.value}:${full.value.score}:${model.value.score}`);
    },
  });
  const vueHtml = await renderVueToString(
    createSSRApp({
      render: () => h(vue.ScopeProvider, { scope: vueSsrScope }, () => h(VueProfile)),
    }),
  );
  assert.ok(vueHtml.includes('<span>Ada:42:42</span>'), vueHtml);

  // 9) @zwire/svelte (server runtime: read-through refs + store contract)
  const svelteScope = core.createScope();
  const svelteUser = core.atom({ name: 'Ada', score: 42 }, { scope: svelteScope });
  assert.strictEqual(svelte.useScope(), core.defaultScope);
  assert.strictEqual(svelte.useSignal(svelteUser).current.score, 42);
  assert.strictEqual(svelte.useSelector(svelteUser, (u) => u.name).current, 'Ada');
  const svelteModel = svelte.useAtom(svelteUser);
  svelteModel.current = { name: 'Grace', score: 43 };
  assert.strictEqual(svelteModel.current.name, 'Grace');
  const svelteSeen = [];
  const svelteStore = svelte.toWritable(svelteUser);
  const stopSvelteStore = svelteStore.subscribe((u) => svelteSeen.push(u.score));
  svelteStore.update((u) => ({ ...u, score: u.score + 1 }));
  stopSvelteStore();
  svelteStore.set({ name: 'Hopper', score: 0 });
  assert.deepStrictEqual(svelteSeen, [43, 44]);

  // 10) @zwire/solid (SSR renderToString; requires Node >= 22.12 per @zwire/solid engines.node)
  if (solid !== undefined) {
    const { createComponent } = await import('solid-js');
    const { renderToString: renderSolidToString } = await import('@solidjs/web');
    const solidSsrScope = core.createScope({ mode: 'ssr' });
    const solidUser = core.atom({ name: 'Ada', score: 42 }, { scope: solidSsrScope });
    const SolidProfile = () => {
      assert.strictEqual(solid.useScope(), solidSsrScope);
      const full = solid.useSignal(solidUser);
      const name = solid.useSelector(solidUser, (u) => u.name);
      return `${name()}:${full().score}`;
    };
    const solidHtml = renderSolidToString(
      () =>
        createComponent(solid.ScopeProvider, {
          scope: solidSsrScope,
          get children() {
            return createComponent(SolidProfile, {});
          },
        }),
      { noScripts: true },
    );
    assert.strictEqual(solidHtml, 'Ada:42');
  }
}

async function main() {
  if (process.argv.includes('--staged')) {
    await verifyRuntimeExportsAndSmoke();
    return;
  }

  const tsRootDir = path.resolve(path.dirname(THIS_FILE), '..');
  for (const pkgSpec of PACKAGES) {
    const pkgDir = path.join(tsRootDir, pkgSpec.relDir);
    const pkg = JSON.parse(fs.readFileSync(path.join(pkgDir, 'package.json'), 'utf8'));
    verifyManifestAndExportPaths(pkgDir, pkgSpec.name, pkg);
  }
  runStagedSmoke(tsRootDir);
  const runtime =
    typeof globalThis.Bun !== 'undefined'
      ? `Bun ${globalThis.Bun.version}`
      : `Node ${process.version}`;
  const coverage = SUPPORTS_SOLID
    ? 'all 5 built ESM packages'
    : '4 of 5 built ESM packages; @zwire/solid needs Node >= 22.12';
  console.log(`ts/packages/**/dist/ runtime verification passed on ${runtime} (${coverage}).`);
}

await main();
