// Validates that `docs/API.md` stays in sync with emitted TypeScript `.d.ts` declarations,
// Rust public crate APIs, adapter peerDependencies, Cargo default features, and conformance version.
//
//   node ./scripts/check-docs.ts

import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WORKSPACE_PACKAGES, type WorkspacePackage } from '../ts/scripts/packages.ts';

const ROOT_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const API_DOC_PATH = path.join(ROOT_DIR, 'docs', 'API.md');
const CONFORMANCE_PATH = path.join(ROOT_DIR, 'spec', 'conformance.json');
const ZWIRE_CARGO_PATH = path.join(ROOT_DIR, 'rust', 'crates', 'zwire', 'Cargo.toml');

type ExportEntry = string | { types?: string; default?: string; svelte?: string };

interface PackageManifest {
  name: string;
  version: string;
  peerDependencies?: Record<string, string>;
  exports: Record<string, ExportEntry>;
}

const RUST_CRATE_LIBS = [
  { name: 'zwire-core', path: 'rust/crates/zwire-core/src/lib.rs' },
  { name: 'zwire-tx', path: 'rust/crates/zwire-tx/src/lib.rs' },
  { name: 'zwire-collections', path: 'rust/crates/zwire-collections/src/lib.rs' },
  { name: 'zwire-protocol', path: 'rust/crates/zwire-protocol/src/lib.rs' },
  { name: 'zwire', path: 'rust/crates/zwire/src/lib.rs' },
  { name: 'zwire-wasm', path: 'bridges/wasm/src/lib.rs' },
  { name: 'zwire-serde', path: 'bridges/serde/src/lib.rs' },
] as const;

const IGNORED_RUST_EXPORTS = new Set(['internal', 'readme_doctests', 'prelude']);

function stripLineAndBlockComments(text: string): string {
  return text.replace(/\/\*[\s\S]*?\*\//g, '').replace(/\/\/[^\n]*/g, '');
}

function collectDtsRuntimeExports(
  dtsPath: string,
  visited = new Set<string>(),
): { values: Set<string>; methods: Set<string> } {
  const abs = path.resolve(dtsPath);
  const values = new Set<string>();
  const methods = new Set<string>();
  if (visited.has(abs)) return { values, methods };
  visited.add(abs);

  const raw = fs.readFileSync(abs, 'utf8');
  const content = stripLineAndBlockComments(raw);

  // Follow re-exports: `export * from './...';` and `export { ... } from './...';`
  for (const m of content.matchAll(/\bexport\s+\*\s+from\s+['"](\.[^'"]+)['"]/g)) {
    const target = path.resolve(path.dirname(abs), m[1]!.replace(/\.js$/, '.d.ts'));
    if (fs.existsSync(target)) {
      const sub = collectDtsRuntimeExports(target, visited);
      for (const v of sub.values) values.add(v);
      for (const meth of sub.methods) methods.add(meth);
    }
  }

  for (const m of content.matchAll(
    /\bexport\s+declare\s+(?:const|let|var|function|class|enum)\s+([A-Za-z_$][\w$]*)/g,
  )) {
    values.add(m[1]!);
  }

  for (const m of content.matchAll(/\bexport\s+default\s+([A-Za-z_$][\w$]*)/g)) {
    values.add(m[1]!);
  }

  for (const m of content.matchAll(/\bexport\s+(\{[^}]+\})(?:\s+from\s+['"][^'"]+['"])?/g)) {
    const full = m[0]!;
    if (/^export\s+type\s*\{/.test(full)) continue;
    const inner = m[1]!.slice(1, -1);
    for (const part of inner.split(',')) {
      const trimmed = part.trim();
      if (!trimmed || /^type\s+/.test(trimmed)) continue;
      const asMatch = /\bas\s+([A-Za-z_$][\w$]*)$/.exec(trimmed);
      const name = asMatch ? asMatch[1]! : trimmed;
      if (/^[A-Za-z_$][\w$]*$/.test(name) && name !== 'default') {
        values.add(name);
      } else if (name === 'default') {
        const defaultAlias = /^default\s+as\s+([A-Za-z_$][\w$]*)$/.exec(trimmed);
        if (defaultAlias) values.add(defaultAlias[1]!);
      }
    }
  }

  // Collect method names on exported interfaces / classes for table verification (e.g. `col.topK`)
  for (const m of content.matchAll(/^\s+(?:readonly\s+)?([A-Za-z_$][\w$]*)\s*(?:<[^>]*>)?\s*\(/gm)) {
    methods.add(m[1]!);
  }

  return { values, methods };
}

function resolveExportTypesFiles(pkgSpec: WorkspacePackage, manifest: PackageManifest): string[] {
  const files: string[] = [];
  for (const [subpath, entry] of Object.entries(manifest.exports)) {
    if (subpath === './package.json') continue;
    if (typeof entry === 'string') continue;
    if (entry.types) {
      const abs = path.resolve(pkgSpec.dir, entry.types);
      if (!fs.existsSync(abs)) {
        throw new Error(
          `Missing built declaration ${path.relative(ROOT_DIR, abs)} for ${pkgSpec.name} (${subpath}). Run 'mise run build:ts' first.`,
        );
      }
      files.push(abs);
    }
  }
  return files;
}

function collectRustExports(libPath: string): Set<string> {
  const raw = stripLineAndBlockComments(fs.readFileSync(libPath, 'utf8'));
  const exports = new Set<string>();

  // 1. Top-level (column-0) `pub fn|struct|enum|trait|mod|type|const`
  for (const m of raw.matchAll(
    /^pub\s+(?:async\s+|const\s+|unsafe\s+)*(?:fn|struct|enum|trait|mod|type|const)\s+([A-Za-z_][A-Za-z0-9_]*)/gm,
  )) {
    const ident = m[1]!;
    if (!IGNORED_RUST_EXPORTS.has(ident)) exports.add(ident);
  }

  // 2. Top-level `pub use path::{A, B, c};` or `pub use path::Name;`
  for (const m of raw.matchAll(/^pub\s+use\s+([^;]+);/gm)) {
    const stmt = m[1]!.replace(/\s+/g, ' ').trim();
    const braceMatch = /\{([^}]+)\}/.exec(stmt);
    if (braceMatch) {
      for (const item of braceMatch[1]!.split(',')) {
        const cleaned = item.trim();
        if (!cleaned) continue;
        const asMatch = /\bas\s+([A-Za-z_][A-Za-z0-9_]*)$/.exec(cleaned);
        const ident = asMatch ? asMatch[1]! : cleaned.split('::').at(-1)!;
        if (
          ident !== 'self' &&
          ident !== '*' &&
          /^[A-Za-z_][A-Za-z0-9_]*$/.test(ident) &&
          !IGNORED_RUST_EXPORTS.has(ident)
        ) {
          exports.add(ident);
        }
      }
    } else {
      const asMatch = /\bas\s+([A-Za-z_][A-Za-z0-9_]*)$/.exec(stmt);
      const ident = asMatch ? asMatch[1]! : stmt.split('::').at(-1)!;
      if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(ident) && !IGNORED_RUST_EXPORTS.has(ident)) {
        exports.add(ident);
      }
    }
  }

  // 3. `#[wasm_bindgen]` pub impl methods in bridges/wasm/src/lib.rs
  if (libPath.endsWith(path.join('bridges', 'wasm', 'src', 'lib.rs'))) {
    for (const m of raw.matchAll(/#\[wasm_bindgen[^\]]*\]\s*pub\s+fn\s+([A-Za-z_][A-Za-z0-9_]*)/g)) {
      exports.add(m[1]!);
    }
    for (const m of raw.matchAll(/js_name\s*=\s*([A-Za-z_][A-Za-z0-9_]*)/g)) {
      exports.add(m[1]!);
    }
  }

  return exports;
}

function hasSymbolMention(docText: string, symbol: string): boolean {
  const escaped = symbol.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const pattern = new RegExp(`(?<![A-Za-z0-9_])${escaped}(?![A-Za-z0-9_])`);
  return pattern.test(docText);
}

function main(): void {
  const apiDoc = fs.readFileSync(API_DOC_PATH, 'utf8').replaceAll('\r\n', '\n');
  const part1Idx = apiDoc.indexOf('# Part I — TypeScript');
  const part2Idx = apiDoc.indexOf('# Part II — Rust');
  const part3Idx = apiDoc.indexOf('# Part III — Cross-Language');
  assert.ok(part1Idx !== -1 && part2Idx > part1Idx && part3Idx > part2Idx, 'Missing Parts in docs/API.md');

  const part1 = apiDoc.slice(part1Idx, part2Idx);
  const part2 = apiDoc.slice(part2Idx, part3Idx);
  const part3 = apiDoc.slice(part3Idx);

  const errors: string[] = [];

  // 1. TypeScript emitted .d.ts exports -> docs/API.md Part I
  const allTsValues = new Set<string>();
  const allTsMethods = new Set<string>();
  for (const pkgSpec of WORKSPACE_PACKAGES) {
    const manifest = JSON.parse(fs.readFileSync(pkgSpec.manifestPath, 'utf8')) as PackageManifest;
    const typesFiles = resolveExportTypesFiles(pkgSpec, manifest);
    for (const dtsPath of typesFiles) {
      const { values, methods } = collectDtsRuntimeExports(dtsPath);
      for (const v of values) {
        allTsValues.add(v);
        if (!hasSymbolMention(part1, v)) {
          errors.push(
            `TS runtime export '${v}' from ${pkgSpec.name} (${path.relative(ROOT_DIR, dtsPath)}) is missing from Part I of docs/API.md`,
          );
        }
      }
      for (const m of methods) allTsMethods.add(m);
    }

    // Adapter peerDependencies parity check
    if (!pkgSpec.isCore) {
      const expectedPeer = manifest.peerDependencies?.['@zwire/core'];
      const sectionHeading = `### 7.`;
      assert.ok(part1.includes(sectionHeading));
      const pkgHeaderIdx = part1.indexOf(`\`${pkgSpec.name}\``);
      if (pkgHeaderIdx !== -1 && expectedPeer !== undefined) {
        const nextSection = part1.indexOf('### ', pkgHeaderIdx + 10);
        const sectionSlice = part1.slice(pkgHeaderIdx, nextSection === -1 ? undefined : nextSection);
        if (!sectionSlice.includes(`"@zwire/core": "${expectedPeer}"`)) {
          errors.push(
            `${pkgSpec.name} declares peerDependencies "@zwire/core": "${expectedPeer}", which does not match docs/API.md`,
          );
        }
      }
    }
  }

  // Verify every documented export cell in Part I tables actually exists in emitted .d.ts
  for (const line of part1.split('\n')) {
    if (!line.startsWith('| `')) continue;
    const firstCell = line.split('|')[1]?.trim() ?? '';
    if (!firstCell || firstCell === '`Export`' || firstCell.startsWith('`:')) continue;
    for (const m of firstCell.matchAll(/`([^`]+)`/g)) {
      const rawName = m[1]!;
      const ident = rawName.includes('.') ? rawName.split('.').at(-1)! : rawName;
      if (!allTsValues.has(ident) && !allTsMethods.has(ident)) {
        errors.push(`Documented TS table symbol '${rawName}' in docs/API.md was not found in any emitted .d.ts`);
      }
    }
  }

  // 2. Rust public exports -> docs/API.md Part II
  for (const crate of RUST_CRATE_LIBS) {
    const abs = path.join(ROOT_DIR, crate.path);
    const exports = collectRustExports(abs);
    for (const ident of exports) {
      if (!hasSymbolMention(part2, ident)) {
        errors.push(`Rust public item '${ident}' from ${crate.name} (${crate.path}) is missing from Part II of docs/API.md`);
      }
    }
  }

  // Verify `zwire` Cargo default features match docs/API.md
  const zwireCargo = fs.readFileSync(ZWIRE_CARGO_PATH, 'utf8');
  const defaultFeaturesLine = /^default\s*=\s*\[([^\]]+)\]/m.exec(zwireCargo)?.[1];
  if (defaultFeaturesLine === undefined) {
    errors.push('Could not parse default features from rust/crates/zwire/Cargo.toml');
  } else {
    const expectedFeatures = defaultFeaturesLine
      .split(',')
      .map((s) => s.trim().replaceAll('"', ''))
      .filter(Boolean);
    for (const feat of expectedFeatures) {
      if (!part2.includes(`"${feat}"`)) {
        errors.push(`zwire Cargo default feature "${feat}" is missing from docs/API.md Section 12`);
      }
    }
  }

  // 3. Conformance version check
  const conformance = JSON.parse(fs.readFileSync(CONFORMANCE_PATH, 'utf8')) as { version: number };
  if (!part3.includes(`v${conformance.version}`)) {
    errors.push(
      `docs/API.md Section 13 does not reference current conformance version v${conformance.version}`,
    );
  }

  // 4. Scan docs/guides/* and bridges/wasm/README.md for deprecated JS `scope.dispose()` snippets
  const snippetPaths: string[] = [path.join(ROOT_DIR, 'bridges', 'wasm', 'README.md')];
  const guidesDir = path.join(ROOT_DIR, 'docs', 'guides');
  if (fs.existsSync(guidesDir)) {
    for (const entry of fs.readdirSync(guidesDir)) {
      if (entry.endsWith('.md')) snippetPaths.push(path.join(guidesDir, entry));
    }
  }
  for (const docPath of snippetPaths) {
    const content = fs.readFileSync(docPath, 'utf8');
    if (/\bscope\.dispose\(\)/.test(content)) {
      errors.push(
        `${path.relative(ROOT_DIR, docPath)} contains deprecated JS 'scope.dispose()' (use 'disposeScope(scope)')`,
      );
    }
  }

  if (errors.length > 0) {
    console.error(`docs/API.md drift check FAILED (${errors.length} issue(s)):`);
    for (const err of errors) console.error(`  - ${err}`);
    process.exit(1);
  }

  console.log(
    `docs check passed: ${allTsValues.size} TS exports across ${WORKSPACE_PACKAGES.length} packages, ${RUST_CRATE_LIBS.length} Rust crates, and spec v${conformance.version} match docs/API.md.`,
  );
}

main();
