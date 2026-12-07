import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { TS_ROOT_DIR, WORKSPACE_PACKAGES, type WorkspacePackage } from './packages.ts';

const RUNTIME_VERIFY_SCRIPT = path.join(TS_ROOT_DIR, 'scripts', 'verify-dist-runtime.mjs');
const IS_WIN = process.platform === 'win32';

function resolveLocalBin(name: string): string {
  const binPath = path.join(TS_ROOT_DIR, 'node_modules', '.bin', IS_WIN ? `${name}.cmd` : name);
  assert.ok(fs.existsSync(binPath), `${name} binary not found at ${binPath}`);
  return binPath;
}

function normalizeRelPath(from: string, to: string): string {
  return path.relative(from, to).replaceAll('\\', '/');
}

const RELATIVE_SPECIFIER_RE = /(?:\b(?:from|import)\s+|\bimport\s*\(\s*)(['"])(\.\.?\/[^'"]+)\1/g;
const TS_SPECIFIER_RE = /(?<!\.d)\.(m|c)?tsx?$/;

interface ExportTarget {
  types?: string;
  default?: string;
}

interface PackageManifest {
  name: string;
  version?: string;
  type?: string;
  sideEffects?: boolean;
  files?: string[];
  engines?: Record<string, string>;
  peerDependencies?: Record<string, string>;
  exports: Record<string, string | ExportTarget>;
}

interface SourceMapV3 {
  version: number;
  sources: string[];
  sourcesContent?: unknown[];
}

function walkFiles(dir: string, out: string[]): void {
  const entries = fs.readdirSync(dir, { withFileTypes: true });
  for (const entry of entries) {
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      walkFiles(fullPath, out);
    } else if (entry.isFile()) {
      out.push(fullPath);
    }
  }
}

function extractRelativeSpecifiers(source: string): string[] {
  const specs: string[] = [];
  for (const match of source.matchAll(RELATIVE_SPECIFIER_RE)) {
    const spec = match[2];
    if (spec !== undefined) specs.push(spec);
  }
  return specs;
}

function verifyManifestAndExportPaths(pkgSpec: WorkspacePackage, pkg: PackageManifest): void {
  assert.strictEqual(pkg.name, pkgSpec.name);
  assert.strictEqual(pkg.type, 'module');
  assert.strictEqual(pkg.sideEffects, false);
  assert.ok(pkg.files?.includes('dist'), `${pkgSpec.name} files must include dist`);
  assert.ok(pkg.files?.includes('README.md'), `${pkgSpec.name} files must include README.md`);
  assert.ok(pkg.files?.includes('LICENSE'), `${pkgSpec.name} files must include LICENSE`);
  assert.ok(
    fs.existsSync(path.join(pkgSpec.dir, 'README.md')),
    `${pkgSpec.name} is missing README.md`,
  );
  assert.ok(fs.existsSync(path.join(pkgSpec.dir, 'LICENSE')), `${pkgSpec.name} is missing LICENSE`);

  if (pkgSpec.isCore) {
    assert.strictEqual(
      pkg.peerDependencies,
      undefined,
      '@zwire/core must stay framework-free with no peerDependencies',
    );
  } else {
    assert.ok(
      typeof pkg.peerDependencies?.['@zwire/core'] === 'string',
      `${pkgSpec.name} must declare @zwire/core in peerDependencies`,
    );
  }

  for (const [subpath, target] of Object.entries(pkg.exports)) {
    if (typeof target === 'string') {
      const resolved = path.resolve(pkgSpec.dir, target);
      assert.ok(
        fs.existsSync(resolved),
        `Missing export target for "${pkgSpec.name}" "${subpath}": ${target}`,
      );
      continue;
    }
    assert.ok(target.types, `Missing "types" condition for "${pkgSpec.name}" export "${subpath}"`);
    assert.ok(
      target.default,
      `Missing "default" condition for "${pkgSpec.name}" export "${subpath}"`,
    );
    const typesPath = path.resolve(pkgSpec.dir, target.types);
    const defaultPath = path.resolve(pkgSpec.dir, target.default);
    assert.ok(
      fs.existsSync(typesPath),
      `Missing types file for "${pkgSpec.name}" "${subpath}": ${target.types}`,
    );
    assert.ok(
      fs.existsSync(defaultPath),
      `Missing JS file for "${pkgSpec.name}" "${subpath}": ${target.default}`,
    );
  }
}

function verifyDistFilesAndSourceMaps(pkgSpec: WorkspacePackage): void {
  assert.ok(
    fs.existsSync(pkgSpec.distDir),
    `${pkgSpec.name} dist/ directory does not exist (run npm run build first)`,
  );
  const files: string[] = [];
  walkFiles(pkgSpec.distDir, files);
  assert.ok(files.length > 0, `${pkgSpec.name} dist/ directory is empty`);

  const dtsFiles: string[] = [];
  const jsFiles: string[] = [];
  const mapFiles: string[] = [];

  for (const filePath of files) {
    const rel = path.relative(TS_ROOT_DIR, filePath);
    assert.strictEqual(
      filePath.endsWith('.d.ts.map'),
      false,
      `Unexpected declaration map referencing unshipped src/: ${rel}`,
    );
    if (filePath.endsWith('.d.ts')) dtsFiles.push(filePath);
    else if (filePath.endsWith('.js')) jsFiles.push(filePath);
    else if (filePath.endsWith('.js.map')) mapFiles.push(filePath);
  }

  assert.ok(dtsFiles.length > 0, `No .d.ts files found in ${pkgSpec.name} dist/`);
  assert.ok(jsFiles.length > 0, `No .js files found in ${pkgSpec.name} dist/`);
  assert.strictEqual(
    mapFiles.length,
    jsFiles.length,
    `${pkgSpec.name}: every emitted .js file must have a matching .js.map file`,
  );

  for (const dtsPath of dtsFiles) {
    const rel = path.relative(TS_ROOT_DIR, dtsPath);
    const content = fs.readFileSync(dtsPath, 'utf8');
    const dir = path.dirname(dtsPath);
    for (const spec of extractRelativeSpecifiers(content)) {
      assert.strictEqual(
        TS_SPECIFIER_RE.test(spec),
        false,
        `Declaration file ${rel} contains raw TypeScript specifier "${spec}"`,
      );
      if (spec.endsWith('.js') || spec.endsWith('.mjs') || spec.endsWith('.cjs')) {
        const dtsTarget = path.resolve(dir, spec.replace(/\.(m|c)?js$/, '.d.$1ts'));
        assert.ok(
          fs.existsSync(dtsTarget),
          `Declaration file ${rel} references missing target "${spec}" (expected ${path.relative(TS_ROOT_DIR, dtsTarget)})`,
        );
      }
    }
  }

  for (const jsPath of jsFiles) {
    const rel = path.relative(TS_ROOT_DIR, jsPath);
    const content = fs.readFileSync(jsPath, 'utf8');
    const dir = path.dirname(jsPath);
    const baseName = path.basename(jsPath);
    assert.ok(
      content.includes(`//# sourceMappingURL=${baseName}.map`),
      `JS file ${rel} missing sourceMappingURL comment`,
    );
    for (const spec of extractRelativeSpecifiers(content)) {
      assert.strictEqual(
        TS_SPECIFIER_RE.test(spec),
        false,
        `JS file ${rel} contains raw TypeScript specifier "${spec}"`,
      );
      const target = path.resolve(dir, spec);
      assert.ok(fs.existsSync(target), `JS file ${rel} references missing target "${spec}"`);
    }
  }

  for (const mapPath of mapFiles) {
    const rel = path.relative(TS_ROOT_DIR, mapPath);
    const parsed = JSON.parse(fs.readFileSync(mapPath, 'utf8')) as SourceMapV3;
    assert.strictEqual(parsed.version, 3, `Invalid sourcemap version in ${rel}`);
    assert.ok(
      Array.isArray(parsed.sources) && parsed.sources.length > 0,
      `Sourcemap ${rel} has no sources`,
    );
    assert.ok(
      Array.isArray(parsed.sourcesContent) &&
        parsed.sourcesContent.length === parsed.sources.length,
      `Sourcemap ${rel} must embed sourcesContent (inlineSources: true)`,
    );
    for (const entry of parsed.sourcesContent) {
      assert.ok(
        typeof entry === 'string' && entry.length > 0,
        `Sourcemap ${rel} contains empty sourcesContent entry`,
      );
    }
  }
}

function extractExportedNames(dtsContent: string): string[] {
  const names = new Set<string>();
  for (const m of dtsContent.matchAll(/\bexport\s+(?:type\s+)?\{([^}]+)\}/g)) {
    for (const part of m[1]!.split(',')) {
      const cleaned = part.replace(/^\s*type\s+/, '').trim();
      if (!cleaned) continue;
      const asMatch = /\bas\s+([A-Za-z_$][\w$]*)$/.exec(cleaned);
      const name = asMatch ? asMatch[1]! : cleaned;
      if (/^[A-Za-z_$][\w$]*$/.test(name)) names.add(name);
    }
  }
  for (const m of dtsContent.matchAll(
    /\bexport\s+(?:declare\s+)?(?:const|let|var|function|class|type|interface|enum)\s+([A-Za-z_$][\w$]*)/g,
  )) {
    if (m[1] !== undefined) names.add(m[1]);
  }
  return [...names].toSorted();
}

function verifyDtsCompilerParity(pkgSpec: WorkspacePackage, pkg: PackageManifest): void {
  const tscBin = resolveLocalBin('tsc');

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), `zwire-tsc-dts-parity-${pkgSpec.dirName}-`));
  try {
    try {
      execFileSync(
        tscBin,
        ['-p', pkgSpec.buildConfigPath, '--emitDeclarationOnly', '--outDir', tmpDir],
        {
          cwd: TS_ROOT_DIR,
          stdio: 'pipe',
          encoding: 'utf8',
          shell: IS_WIN,
        },
      );
    } catch (err) {
      const e = err as { stdout?: string; stderr?: string; message?: string };
      throw new Error(
        `tsc --emitDeclarationOnly failed on ${pkgSpec.name} (${pkgSpec.buildConfigPath}):\n${e.stdout ?? ''}${e.stderr ?? ''}${e.message ?? ''}`,
        { cause: err },
      );
    }

    const distFiles: string[] = [];
    walkFiles(pkgSpec.distDir, distFiles);
    const tsrsDtsRel = distFiles
      .filter((f) => f.endsWith('.d.ts'))
      .map((f) => normalizeRelPath(pkgSpec.distDir, f))
      .toSorted();

    const tscFiles: string[] = [];
    walkFiles(tmpDir, tscFiles);
    const tscDtsRel = tscFiles
      .filter((f) => f.endsWith('.d.ts'))
      .map((f) => normalizeRelPath(tmpDir, f))
      .toSorted();

    assert.deepStrictEqual(
      tsrsDtsRel,
      tscDtsRel,
      `Emitted .d.ts file set differs between tsrs and stock tsc for ${pkgSpec.name}`,
    );

    for (const [subpath, target] of Object.entries(pkg.exports)) {
      if (typeof target === 'string' || !target.types) continue;
      const relFromDist = path.relative(pkgSpec.distDir, path.resolve(pkgSpec.dir, target.types));
      const tsrsDts = fs.readFileSync(path.join(pkgSpec.distDir, relFromDist), 'utf8');
      const tscDts = fs.readFileSync(path.join(tmpDir, relFromDist), 'utf8');
      assert.deepStrictEqual(
        extractExportedNames(tsrsDts),
        extractExportedNames(tscDts),
        `Exported declaration symbols differ between tsrs and tsc for "${pkgSpec.name}" "${subpath}" (${relFromDist})`,
      );
    }
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

function verifyRuntimeExports(): void {
  execFileSync(process.execPath, [RUNTIME_VERIFY_SCRIPT], {
    cwd: TS_ROOT_DIR,
    stdio: 'pipe',
    encoding: 'utf8',
  });
}

function runConsumerSuite(
  label: string,
  consumerSource: string,
  packagesToLink: readonly WorkspacePackage[],
  peerDepsToLink: readonly string[],
): void {
  const tsrsBin = resolveLocalBin('tsrs');
  const tscBin = resolveLocalBin('tsc');
  const linkType = IS_WIN ? 'junction' : 'dir';

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), `zwire-dist-verify-${label}-`));
  try {
    const scopeDir = path.join(tmpDir, 'node_modules', '@zwire');
    fs.mkdirSync(scopeDir, { recursive: true });
    for (const pkg of packagesToLink) {
      fs.symlinkSync(pkg.dir, path.join(scopeDir, pkg.dirName), linkType);
    }
    for (const peer of peerDepsToLink) {
      const srcPath = path.join(TS_ROOT_DIR, 'node_modules', peer);
      const dstPath = path.join(tmpDir, 'node_modules', peer);
      if (peer.startsWith('@')) {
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

    const consumerPkg = {
      name: `zwire-consumer-${label}`,
      private: true,
      type: 'module',
    };
    fs.writeFileSync(path.join(tmpDir, 'package.json'), JSON.stringify(consumerPkg, null, 2));
    fs.writeFileSync(path.join(tmpDir, 'consumer.ts'), consumerSource);

    const configs: [string, Record<string, unknown>][] = [
      [
        'tsconfig.nodenext.json',
        {
          compilerOptions: {
            target: 'ES2023',
            module: 'NodeNext',
            moduleResolution: 'NodeNext',
            strict: true,
            noEmit: true,
            skipLibCheck: false,
            allowImportingTsExtensions: false,
          },
          include: ['consumer.ts'],
        },
      ],
      [
        'tsconfig.bundler.json',
        {
          compilerOptions: {
            target: 'ES2023',
            module: 'ESNext',
            moduleResolution: 'Bundler',
            strict: true,
            noEmit: true,
            skipLibCheck: false,
            allowImportingTsExtensions: false,
          },
          include: ['consumer.ts'],
        },
      ],
    ];

    const compilers: [string, string][] = [
      ['tsrs', tsrsBin],
      ['tsc', tscBin],
    ];

    for (const [cfgName, cfg] of configs) {
      const cfgPath = path.join(tmpDir, cfgName);
      fs.writeFileSync(cfgPath, JSON.stringify(cfg, null, 2));
      for (const [compilerName, bin] of compilers) {
        try {
          execFileSync(bin, ['-p', cfgPath, '--noEmit'], {
            cwd: tmpDir,
            stdio: 'pipe',
            encoding: 'utf8',
            shell: IS_WIN,
          });
        } catch (err) {
          const e = err as { stdout?: string; stderr?: string; message?: string };
          throw new Error(
            `Consumer typecheck (${label}) failed with ${compilerName} (${cfgName}):\n${e.stdout ?? ''}${e.stderr ?? ''}${e.message ?? ''}`,
            { cause: err },
          );
        }
      }
    }
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

function verifyConsumerTypecheck(): void {
  const coreOnlySource = `
import { atom, batch, computed, createScope, effect, type Atom, type Computed } from '@zwire/core';
import { createDraft, createOptimisticLayer, runOptimistic, StmConflictError } from '@zwire/core/tx';
import { createCollection } from '@zwire/core/collections';
import {
  attachInspector,
  createCollectionSyncBridge,
  createSyncBridge,
  createWireSession,
  decodeFrame,
  dehydrate,
  deleteKeyed,
  encodeFrame,
  fromExternalSource,
  hydratable,
  hydrate,
  ReplayLog,
  type WireFrame,
} from '@zwire/core/protocol';
import { createDeepStore, createObjectStore } from '@zwire/core/store';
import { resource } from '@zwire/core/resource';
import { createInspectableScope } from '@zwire/core/devtools';
import { createAtomMap, focus, lens, type DeepPath, type DeepValue } from '@zwire/core/optics';

const scope = createScope();
const count: Atom<number> = atom(1, { scope });
const doubled: Computed<number> = computed(() => count.get() * 2, { scope });
const named = createInspectableScope();
atom(0, { label: 'total', scope: named });
void named.inspectGraph();
const asyncValue = resource(() => Promise.resolve(doubled.peek()), { scope });
void asyncValue.state.get().status;
const shifted = lens(count, { get: (n) => n + 1, set: (_n, next: number) => next - 1 });
shifted.setValue(7);
const stopEffect = effect(() => {
  void doubled.get();
}, { scope });
stopEffect();
batch(() => count.set(2), scope);

const h = hydratable('k', 'v', { scope });
const snap = dehydrate(scope);
hydrate(scope, snap);

const layer = createOptimisticLayer(scope);
layer.update(count, (n) => n + 1);
layer.revert();
const draft = createDraft(scope);
draft.discard();

const map = createAtomMap(scope, (k: string) => k.length);
const nested = atom({ user: { name: 'Ada' } }, { scope });
type NamePath = DeepPath<{ user: { name: string } }>;
type NameVal = DeepValue<{ user: { name: string } }, readonly ['user', 'name']>;
const namePath: NamePath = ['user', 'name'];
const nameLens: Atom<NameVal> = focus(nested, 'user', 'name');

const objStore = createObjectStore(scope, { a: 1, b: 'x' });
const deepStore = createDeepStore(scope, { nested: { flag: true } });

const ext = fromExternalSource({
  getSnapshot: () => 1,
  subscribe: () => () => {},
}, { scope });
const unsubInsp = attachInspector(scope, {});
const bridge = createSyncBridge(scope, {
  push: () => {},
  subscribe: () => () => {},
});
deleteKeyed(scope, 'k');
const replayLog = new ReplayLog(16);
const encodedPing = encodeFrame({ v: 5, type: 'ping', ts: 1 });
const decodedPing: WireFrame = decodeFrame(encodedPing);
const session = createWireSession(
  scope,
  {
    send: () => {},
    subscribe: () => () => {},
  },
  { role: 'client', replayLog },
);

const col = createCollection({
  scope,
  getId: (r: { id: number; score: number }) => r.id,
  compare: (a, b) => b.score - a.score,
});
const colBridge = createCollectionSyncBridge(
  scope,
  {
    push: () => {},
    subscribe: () => () => {},
  },
  { collections: { items: col } },
);
const top = col.topK(5);

export {
  StmConflictError,
  bridge,
  colBridge,
  decodedPing,
  deepStore,
  doubled,
  ext,
  h,
  map,
  nameLens,
  namePath,
  objStore,
  runOptimistic,
  session,
  top,
  unsubInsp,
};
`;

  const adaptersSource = `
import { atom, computed, createScope, scoped, type Atom, type Computed } from '@zwire/core';
import { createCollection } from '@zwire/core/collections';
import {
  useDraft,
  useOptimisticAction,
  useOptimisticLayer,
  type DraftHandle,
  type OptimisticAction,
  type OptimisticLayerHandle,
} from '@zwire/react/tx';
import { useOptimisticLayer as useVueLayer } from '@zwire/vue/tx';
import { useOptimisticAction as useSolidAction } from '@zwire/solid/tx';
import { useDraft as useSvelteDraft } from '@zwire/svelte/tx';
import { useCollectionTopK } from '@zwire/vue/collections';
import {
  useCollectionItem,
  useCollectionRange,
  useCollectionSize,
} from '@zwire/react/collections';
import { useCollectionRange as useSolidRange } from '@zwire/solid/collections';
import { useCollectionItem as useSvelteItem } from '@zwire/svelte/collections';
import { createQueryCollection, createTransactionalCollection } from '@zwire/core/collections';
import { resource } from '@zwire/core/resource';
import type { HydratedState } from '@zwire/core/protocol';
import { useResource, useSuspenseResource, type ResourceView } from '@zwire/react/resource';
import { useResource as useVueResource } from '@zwire/vue/resource';
import { useSuspenseResource as useSolidSuspenseResource } from '@zwire/solid/resource';
import { useResource as useSvelteResource } from '@zwire/svelte/resource';
import { HydrationBoundary, useHydrate } from '@zwire/react/protocol';
import { HydrationBoundary as VueHydrationBoundary } from '@zwire/vue/protocol';
import { HydrationBoundary as SolidHydrationBoundary } from '@zwire/solid/protocol';
import { useHydrate as useSvelteHydrate } from '@zwire/svelte/protocol';
import SvelteScopeProvider from '@zwire/svelte/ScopeProvider.svelte';
import {
  ScopeProvider,
  SelectorStabilizer,
  useAtom as useReactAtom,
  useDeferredSignal,
  useScope,
  useScoped,
  useSelector,
  useSignal,
} from '@zwire/react';
import {
  ScopeKey,
  ScopeProvider as VueScopeProvider,
  provideScope as provideVueScope,
  useAtom as useVueAtom,
  useSelector as useVueSelector,
  useSignal as useVueSignal,
} from '@zwire/vue';
import {
  ScopeContext,
  ScopeProvider as SolidScopeProvider,
  useAtom as useSolidAtom,
  useSelector as useSolidSelector,
  useSignal as useSolidSignal,
  type MaybeAccessor,
} from '@zwire/solid';
import {
  provideScope as provideSvelteScope,
  toReadable,
  toWritable,
  useAtom as useSvelteAtom,
  useSelector as useSvelteSelector,
  useSignal as useSvelteSignal,
  type AtomRef,
  type SignalRef,
} from '@zwire/svelte';
import type { ComputedRef, Ref } from 'vue';
import type { Accessor } from 'solid-js';
import type { Readable, Writable } from 'svelte/store';

const scope = createScope();
const count: Atom<number> = atom(1, { scope });
const doubled: Computed<number> = computed(() => count.get() * 2, { scope });
const nested = atom({ user: { name: 'Ada' } }, { scope });

const col = createCollection({ scope, getId: (n: number) => n, compare: (a, b) => b - a });
const leaders: Readonly<Ref<readonly number[]>> = useCollectionTopK(col, 5, { scope });
const rows = createQueryCollection({ scope, getId: (n: number) => n, compare: (a, b) => a - b });
const ledger = createTransactionalCollection({
  scope,
  getId: (n: number) => n,
  compare: (a, b) => a - b,
});
const reactPage: readonly number[] = useCollectionRange(rows, 0, 10, { filter: (n) => n > 0 });
const reactLedger: readonly number[] = useCollectionRange(ledger, 0, 10);
const reactRow: number | undefined = useCollectionItem(rows, 1);
const reactSize: number = useCollectionSize(rows);
const solidPage: Accessor<readonly number[]> = useSolidRange(rows, () => 0, 10);
const svelteRow: SignalRef<number | undefined> = useSvelteItem(rows, () => 1);
const remote = resource(() => Promise.resolve('ok'), { scope, lazy: true });
const reactRemote: ResourceView<string> = useResource(remote);
const reactRemoteData: string | undefined =
  reactRemote.status === 'ready' ? reactRemote.data : undefined;
const reactSuspended: string = useSuspenseResource(remote);
const vueRemoteData: ComputedRef<string | undefined> = useVueResource(remote).data;
const solidSuspended: Accessor<string> = useSolidSuspenseResource(remote);
const svelteRemotePending: boolean = useSvelteResource(() => remote).pending;
const dehydrated: HydratedState = { count: 1 };
useHydrate(dehydrated, { scope });
useSvelteHydrate(dehydrated, { scope });
const reactDraft: DraftHandle = useDraft({ scope, base: 'committed' });
const reactLayer: OptimisticLayerHandle = useOptimisticLayer({ scope });
reactLayer.update(count, (n) => n + 1);
reactDraft.set(count, 3);
const reactAction: OptimisticAction<[number], string> = useOptimisticAction(
  async (tx, add: number) => {
    tx.update(count, (n) => n + add);
    return String(add);
  },
  { settle: (label) => count.set(label.length), concurrency: 'latest', abortOnUnmount: true, scope },
);
reactAction.run(1);
const reactActionResult: Promise<string> = reactAction.runAsync(2);
const reactPending: boolean = reactAction.pending && reactLayer.active && reactDraft.open;
const vueLayerActive: Readonly<Ref<boolean>> = useVueLayer().active;
const solidPending: Accessor<boolean> = useSolidAction(() => 1).pending;
const svelteDraftOpen: boolean = useSvelteDraft().open;
const [reactValue, setReact] = useReactAtom(count, { scope });
const [solidValue, setSolid] = useSolidAtom(() => count, { scope });
const model = scoped((sc) => ({ total: atom(0, { scope: sc }) }));
const reactTotal: Atom<number> = useScoped(model, { scope }).total;
const reactPick: string = useSelector(nested, (s) => s.user.name, { equals: Object.is, scope });
const reactPickShort: string = useSelector(nested, (s) => s.user.name, Object.is);
setReact(reactValue + solidValue());
setSolid((n) => n + 1);

const vueCount: Readonly<Ref<number>> = useVueSignal(() => count, { scope });
const vueModel: Ref<number> = useVueAtom(count, { scope });
const vueName: ComputedRef<string> = useVueSelector(nested, (s) => s.user.name);
const solidSource: MaybeAccessor<Atom<number>> = () => count;
const solidCount: Accessor<number> = useSolidSignal(solidSource, { scope });
const solidName: Accessor<string> = useSolidSelector(nested, (s) => s.user.name);
const svelteCount: SignalRef<number> = useSvelteSignal(() => count, { scope });
const svelteModel: AtomRef<number> = useSvelteAtom(count, { scope });
const svelteName: SignalRef<string> = useSvelteSelector(nested, (s) => s.user.name);
const svelteReadable: Readable<number> = toReadable(doubled, { scope });
const svelteWritable: Writable<number> = toWritable(count, { scope });

export {
  ScopeContext,
  ScopeKey,
  SvelteScopeProvider,
  HydrationBoundary,
  SolidHydrationBoundary,
  VueHydrationBoundary,
  leaders,
  reactLedger,
  reactPage,
  reactRemoteData,
  reactRow,
  reactSize,
  reactSuspended,
  solidPage,
  solidSuspended,
  svelteRemotePending,
  svelteRow,
  vueRemoteData,
  reactActionResult,
  reactPending,
  solidPending,
  svelteDraftOpen,
  vueLayerActive,
  ScopeProvider,
  SelectorStabilizer,
  SolidScopeProvider,
  VueScopeProvider,
  provideSvelteScope,
  provideVueScope,
  solidCount,
  solidName,
  svelteCount,
  svelteModel,
  svelteName,
  svelteReadable,
  svelteWritable,
  reactPick,
  reactPickShort,
  reactTotal,
  useDeferredSignal,
  useScope,
  useSelector,
  useSignal,
  vueCount,
  vueModel,
  vueName,
};
`;

  const corePkg = WORKSPACE_PACKAGES.find((p) => p.isCore)!;
  runConsumerSuite('core-only', coreOnlySource, [corePkg], []);

  runConsumerSuite('adapters', adaptersSource, WORKSPACE_PACKAGES, [
    'react',
    'vue',
    'solid-js',
    'svelte',
    '@types',
  ]);
}

const COMPANION_SUBPATHS = [
  'tx',
  'collections',
  'protocol',
  'store',
  'optics',
  'resource',
  'devtools',
] as const;

function verifyStarTopologyAndMirrorSubpaths(): void {
  // 1. Core never imports companion subpaths
  const coreDir = path.join(TS_ROOT_DIR, 'packages', 'core', 'src', 'core');
  const coreFiles: string[] = [];
  walkFiles(coreDir, coreFiles);
  for (const file of coreFiles) {
    if (!file.endsWith('.ts')) continue;
    const content = fs.readFileSync(file, 'utf8');
    const rel = path.relative(TS_ROOT_DIR, file);
    for (const spec of extractRelativeSpecifiers(content)) {
      for (const comp of COMPANION_SUBPATHS) {
        assert.strictEqual(
          spec.includes(`/${comp}/`) || spec.endsWith(`/${comp}`),
          false,
          `Star Topology violation: ${rel} imports companion "${spec}"`,
        );
      }
    }
  }

  // 2. Companions never import sibling companions (only core/ or self)
  for (const comp of COMPANION_SUBPATHS) {
    const compDir = path.join(TS_ROOT_DIR, 'packages', 'core', 'src', comp);
    if (!fs.existsSync(compDir)) continue;
    const files: string[] = [];
    walkFiles(compDir, files);
    for (const file of files) {
      if (!file.endsWith('.ts')) continue;
      const content = fs.readFileSync(file, 'utf8');
      const rel = path.relative(TS_ROOT_DIR, file);
      for (const spec of extractRelativeSpecifiers(content)) {
        const resolved = path.resolve(path.dirname(file), spec);
        for (const other of COMPANION_SUBPATHS) {
          if (other === comp) continue;
          const otherDir = path.join(TS_ROOT_DIR, 'packages', 'core', 'src', other) + path.sep;
          assert.strictEqual(
            resolved.startsWith(otherDir),
            false,
            `Star Topology violation: ${rel} imports sibling companion "${spec}"`,
          );
        }
      }
    }
  }

  // 3. UI adapters follow Mirror-Subpath rule
  for (const pkgSpec of WORKSPACE_PACKAGES) {
    if (pkgSpec.isCore) continue;
    const srcDir = path.join(pkgSpec.dir, 'src');
    const files: string[] = [];
    walkFiles(srcDir, files);
    for (const file of files) {
      if (!file.endsWith('.ts') && !file.endsWith('.svelte')) continue;
      const content = fs.readFileSync(file, 'utf8');
      const rel = path.relative(TS_ROOT_DIR, file);
      const base = path.basename(file, path.extname(file));
      const mirror = COMPANION_SUBPATHS.find((c) => base === c || base.startsWith(`${c}-`));
      for (const m of content.matchAll(/\bfrom\s+['"](@zwire\/[^'"]+)['"]/g)) {
        const spec = m[1]!;
        if (spec === '@zwire/core' || spec === pkgSpec.name) continue;
        assert.ok(
          mirror !== undefined && spec === `@zwire/core/${mirror}`,
          `Mirror-Subpath violation: ${rel} imports "${spec}" (allowed: @zwire/core${mirror ? `, @zwire/core/${mirror}` : ''})`,
        );
      }
    }
  }
}

function main(): void {
  verifyStarTopologyAndMirrorSubpaths();
  for (const pkgSpec of WORKSPACE_PACKAGES) {
    const manifest = JSON.parse(fs.readFileSync(pkgSpec.manifestPath, 'utf8')) as PackageManifest;
    verifyManifestAndExportPaths(pkgSpec, manifest);
    verifyDistFilesAndSourceMaps(pkgSpec);
    verifyDtsCompilerParity(pkgSpec, manifest);
  }
  verifyRuntimeExports();
  verifyConsumerTypecheck();
  const runtime =
    typeof (globalThis as { Bun?: { version: string } }).Bun !== 'undefined'
      ? `Bun ${(globalThis as unknown as { Bun: { version: string } }).Bun.version}`
      : `Node ${process.version}`;
  console.log(
    `ts/packages/**/dist/ verification passed on ${runtime} (${WORKSPACE_PACKAGES.length} packages: star-topology, exports, .d.ts, sourcemaps, tsrs/tsc declaration parity, runtime smoke, core-only & adapter NodeNext + Bundler consumer typechecks via tsrs + tsc).`,
  );
}

main();
