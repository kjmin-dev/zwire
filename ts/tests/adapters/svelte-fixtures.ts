import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import type { Component } from 'svelte';
import { compile, compileModule } from 'svelte/compiler';

const ADAPTERS_DIR = path.dirname(fileURLToPath(import.meta.url));
const ROOT_DIR = path.resolve(ADAPTERS_DIR, '..', '..');
const ADAPTER_URL = '@zwire/svelte';

/** A `$state.raw` cell that plain TypeScript test code can read and write. */
export interface Box<T> {
  value: T;
}

// Runes only exist in compiled modules, so reactive test state lives in this `.svelte.js` source.
const STATE_MODULE = `
export function box(initial) {
  let value = $state.raw(initial);
  return {
    get value() { return value; },
    set value(next) { value = next; },
  };
}
`;

const COMPONENTS = {
  Managed: `
<script>
  import { useAtom } from '$ADAPTER';
  import { useCollectionTopK } from '$ADAPTER/collections';
  import { useDraft, useOptimisticAction, useOptimisticLayer } from '$ADAPTER/tx';
  let { count, rows, expose, actionFn, actionOptions, describe } = $props();
  const model = useAtom(count);
  const top = useCollectionTopK(rows, 1);
  const layer = useOptimisticLayer();
  const draft = useDraft();
  const action = useOptimisticAction(actionFn, actionOptions);
  expose({ layer, draft, action, set: (n) => { model.current = n; } });
</script>
<span>{describe({
  value: model.current,
  top: top.current,
  active: layer.active,
  draft: draft.open ? draft.get(count) : undefined,
  pending: action.pending,
  error: action.error,
})}</span>
`,
  Flow: `
<script>
  import { useScoped, useSignal } from '$ADAPTER';
  import {
    useCollectionItem,
    useCollectionRange,
    useCollectionSize,
    useCollectionTopK,
  } from '$ADAPTER/collections';
  import { useResource } from '$ADAPTER/resource';
  let { orders, ledger, profile, expose, offset, describe, model } = $props();
  const top = useCollectionTopK(orders, 2);
  const page = useCollectionRange(orders, () => offset.value, 2);
  const item = useCollectionItem(orders, 1);
  const size = useCollectionSize(orders);
  const rows = useCollectionRange(ledger, 0, 5);
  const view = useResource(profile);
  const title = useSignal(useScoped(model).title);
  expose({
    setOffset: (next) => { offset.value = next; },
    refetch: view.refetch,
    mutate: view.mutate,
  });
</script>
<span>{describe({
  top: top.current,
  page: page.current,
  item: item.current,
  size: size.current,
  ledger: rows.current,
  status: view.status,
  data: view.data,
  error: view.error,
  pending: view.pending,
  title: title.current,
})}</span>
`,
  Hydrator: `
<script>
  import { provideScope } from '$ADAPTER';
  import { useHydrate } from '$ADAPTER/protocol';
  let { state, scope = undefined, Child, childProps = {} } = $props();
  useHydrate(state, { scope: provideScope(scope) });
</script>
<Child {...childProps} />
`,
  ScopeProbe: `
<script>
  import { useScope } from '$ADAPTER';
  let { override = undefined, report } = $props();
  report(override ?? useScope());
</script>
`,
  Provider: `
<script>
  import ScopeProvider from './ScopeProvider.js';
  let { scope, activeScope, Child, childProps = {} } = $props();
</script>
<ScopeProvider scope={activeScope?.value ?? scope}><Child {...childProps} /></ScopeProvider>
`,
  OwnedProvider: `
<script>
  import ScopeProvider from './ScopeProvider.js';
  let { mode = undefined, Child, childProps = {} } = $props();
</script>
<ScopeProvider {mode}><Child {...childProps} /></ScopeProvider>
`,
  SelfProvider: `
<script>
  import { provideScope } from '$ADAPTER';
  let { report, Child, childProps = {} } = $props();
  report(provideScope());
</script>
<Child {...childProps} />
`,
  ScopedView: `
<script>
  import { useScoped, useSelector, useSignal } from '$ADAPTER';
  let { model, report, override = undefined } = $props();
  const m = useScoped(model, { scope: override });
  report(m.scope);
  const n = useSignal(m.n, { scope: override });
  const twice = useSelector(m.n, (v) => v * 2, { equals: Object.is });
</script>
<span>{n.current}:{twice.current}</span>
`,
  SignalView: `
<script>
  import { useSignal } from '$ADAPTER';
  let { count, doubled, onrun = () => {} } = $props();
  const c = useSignal(count);
  const d = useSignal(doubled);
  const label = () => {
    onrun();
    return c.current + '/' + d.current;
  };
</script>
<span>{label()}</span>
`,
  SelectorView: `
<script>
  import { useSelector } from '$ADAPTER';
  let { profile, prefix, onslice = () => {}, expose = () => {} } = $props();
  const slice = useSelector(
    profile,
    (s) => ({ name: prefix.value + s.user.name }),
    (a, b) => a.name === b.name,
  );
  expose(slice);
  $effect(() => {
    onslice(slice.current);
  });
</script>
<span>{slice.current.name}</span>
`,
  SourceView: `
<script>
  import { useSelector, useSignal } from '$ADAPTER';
  let { active } = $props();
  const value = useSignal(() => active.value);
  const upper = useSelector(() => active.value, (v) => v.toUpperCase());
</script>
<span>{value.current}|{upper.current}</span>
`,
  ModelView: `
<script>
  import { useAtom } from '$ADAPTER';
  let { draft, expose = () => {} } = $props();
  const model = useAtom(draft);
  expose(model);
</script>
<input bind:value={model.current} /><span>{model.current}</span>
`,
  StoreView: `
<script>
  import { toReadable, toWritable } from '$ADAPTER';
  let { count } = $props();
  const readable = toReadable(count);
  const writable = toWritable(count);
</script>
<input type="number" bind:value={$writable} /><span>{$readable}:{$writable}</span>
`,
  TearView: `
<script>
  import { useSelector, useSignal } from '$ADAPTER';
  let { baseNum, scaled, tearStore, deepStore } = $props();
  const a = useSignal(baseNum);
  const b = useSignal(scaled);
  const c = useSelector(tearStore, (s) => s.v * 10);
  const d = useSelector(deepStore, (s) => s.nested.v * 10);
</script>
<span>{a.current}|{b.current}|{c.current}|{d.current}</span>
`,
  FieldSelectorView: `
<script>
  import { useSelector } from '$ADAPTER';
  let { store, selector, scope, onread = () => {} } = $props();
  const val = useSelector(store, selector, { scope });
  $effect(() => {
    onread(val.current);
  });
</script>
<span>{val.current}</span>
`,
  Profile: `
<script>
  import { toReadable, useAtom, useSignal, useSelector, useScope } from '$ADAPTER';
  let { user, report = () => {} } = $props();
  report(useScope());
  const full = useSignal(user);
  const name = useSelector(user, (u) => u.name);
  const dynamic = useSignal(() => user);
  const model = useAtom(user);
  const store = toReadable(user);
</script>
<div>{name.current}:{full.current.score}:{dynamic.current.score}:{model.current.score}:{$store.score}</div>
`,
  Hydrated: `
<script>
  import { useSignal } from '$ADAPTER';
  let { title, clicks } = $props();
  const t = useSignal(title);
  const c = useSignal(clicks);
</script>
<section id="ssr-app">{t.current}#{c.current}</section>
`,
  SyncBridgeView: `
<script>
  import { useSignal } from '$ADAPTER';
  import { useSyncBridge } from '$ADAPTER/protocol';
  let { adapter, signal, enabled = true } = $props();
  useSyncBridge(adapter, { enabled });
  const val = useSignal(signal);
</script>
<span>{val.current}</span>
`,
  SuspenseView: `
<script>
  import { useSuspenseResource } from '$ADAPTER/resource';
  let { resource } = $props();
  const ready = useSuspenseResource(resource);
</script>
{#await ready}
  <span>loading</span>
{:then data}
  <span>{data.current}</span>
{:catch err}
  <span>failed:{err.message}</span>
{/await}
`,
} as const;

export type FixtureName = keyof typeof COMPONENTS;

export interface Fixtures {
  readonly components: Readonly<Record<FixtureName, Component<any>>>;
  readonly devtoolsPanel: Component<any>;
  readonly box: <T>(initial: T) => Box<T>;
}

/**
 * Compiles the Svelte 5 fixture components for the requested target and loads them as modules.
 * Output is written below `node_modules/.cache` so bare `svelte/internal/*` imports resolve.
 *
 * `dev` must match the runtime: Svelte's development helpers are only active when the process
 * runs with the `development` export condition.
 */
export async function loadFixtures(generate: 'client' | 'server', dev: boolean): Promise<Fixtures> {
  const outDir = path.join(
    ROOT_DIR,
    'node_modules',
    '.cache',
    'zwire-tests',
    `svelte-${generate}-${process.pid}`,
  );
  fs.mkdirSync(outDir, { recursive: true });
  try {
    const load = async (name: string, code: string): Promise<Record<string, unknown>> => {
      const file = path.join(outDir, `${name}.js`);
      fs.writeFileSync(file, code);
      return (await import(pathToFileURL(file).href)) as Record<string, unknown>;
    };

    const stateModule = await load(
      'state.svelte',
      compileModule(STATE_MODULE, { generate, dev, filename: 'state.svelte.js' }).js.code,
    );

    const provider = fs.readFileSync(
      fileURLToPath(import.meta.resolve('@zwire/svelte/ScopeProvider.svelte')),
      'utf8',
    );
    const compiledProvider = compile(provider, { generate, dev, filename: 'ScopeProvider.svelte' });
    if (compiledProvider.warnings.length > 0) {
      throw new Error(
        `ScopeProvider.svelte emitted Svelte compiler warnings: ${compiledProvider.warnings.map((w) => w.code).join(', ')}`,
      );
    }
    await load('ScopeProvider', compiledProvider.js.code);

    const devtoolsPanelSrc = fs
      .readFileSync(
        fileURLToPath(import.meta.resolve('@zwire/svelte/DevtoolsPanel.svelte')),
        'utf8',
      )
      .replace('./devtools.js', `${ADAPTER_URL}/devtools`);
    const compiledDevtoolsPanel = compile(devtoolsPanelSrc, {
      generate,
      dev,
      filename: 'DevtoolsPanel.svelte',
    });
    if (compiledDevtoolsPanel.warnings.length > 0) {
      throw new Error(
        `DevtoolsPanel.svelte emitted Svelte compiler warnings: ${compiledDevtoolsPanel.warnings.map((w) => w.code).join(', ')}`,
      );
    }
    const devtoolsPanel = (await load('DevtoolsPanel', compiledDevtoolsPanel.js.code))
      .default as Component<any>;

    const components = {} as Record<FixtureName, Component<any>>;
    for (const name of Object.keys(COMPONENTS) as FixtureName[]) {
      const source = COMPONENTS[name].replaceAll('$ADAPTER', ADAPTER_URL);
      const { js } = compile(source, { generate, dev, filename: `${name}.svelte` });
      components[name] = (await load(name, js.code)).default as Component<any>;
    }
    return { components, devtoolsPanel, box: stateModule.box as Fixtures['box'] };
  } finally {
    fs.rmSync(outDir, { recursive: true, force: true });
  }
}
