// Synchronizes repository Markdown sources and wire-protocol artifacts into `apps/docs/` so
// the documentation website never drifts from the repository:
//
//   docs/why-zwire.md                          -> src/content/docs/why-zwire.md
//   docs/guides/*.md                           -> src/content/docs/guides/*.md
//   ts/packages/core/README.md, adapters/*     -> src/content/docs/typescript/*.md
//   rust/crates/zwire*/README.md, bridges/*    -> src/content/docs/rust/*.md
//   examples/*/README.md                       -> src/content/docs/examples/*.md
//   spec/protocol.md                           -> src/content/docs/protocol/specification.md
//   docs/API.md                                -> src/content/docs/reference/*.md (split by section)
//   docs/{ARCHITECTURE,BENCHMARKS,ADR-002,ADR-003,
//     RUST-1.100-GUIDELINES}.md                -> src/content/docs/architecture/*.md
//   docs/ADR-001-empirical-selection.md        -> src/content/docs/ko/architecture/adr-001.md
//   CONTRIBUTING.md, docs/RELEASING.md         -> src/content/docs/project/*.md
//   spec/{wire.schema,conformance}.json        -> public/spec/v<version>/*.json
//
// Every generated file is listed in apps/docs/.gitignore. Runs before `astro dev` and `astro build`.

import { copyFile, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { dirname, join, posix } from "node:path";
import { replaceNpmInstallBlocks } from "./pkg-tabs.ts";
import { demoFrame, mermaidBlock } from "./plain-markdown.ts";
import { previewLink } from "./preview.ts";
import { latestReleasedVersion, syncCargoVersions } from "./rust-versions.ts";
import { SPEC_PATH, SPEC_TITLE } from "./spec-version.ts";

const root = join(import.meta.dirname, "../../..");
const docsDir = join(import.meta.dirname, "..");
const content = join(docsDir, "src/content/docs");
const REPO = "https://github.com/kjmin-dev/zwire/blob/main";
const DEMO_MARKER = /<!-- demo: ([\w-]+) -->/g;
const MERMAID_FENCE = /```mermaid\n([\s\S]*?)```/g;

type LinkRule = [RegExp, string | ((match: string, ...groups: string[]) => string)];

async function page(
  relPath: string,
  frontmatter: { title: string; description?: string; order?: number; badge?: string },
  body: string,
) {
  const file = join(content, relPath);
  await mkdir(dirname(file), { recursive: true });
  const lines = [`title: ${JSON.stringify(frontmatter.title)}`];
  if (frontmatter.description) {
    lines.push(`description: ${JSON.stringify(frontmatter.description)}`);
  }
  if (frontmatter.order !== undefined || frontmatter.badge) lines.push("sidebar:");
  if (frontmatter.order !== undefined) lines.push(`  order: ${frontmatter.order}`);
  if (frontmatter.badge) {
    lines.push(`  badge:\n    text: ${frontmatter.badge}\n    variant: note`);
  }
  await writeFile(file, `---\n${lines.join("\n")}\n---\n\n${body.trim()}\n`, "utf8");
}

function assertNoBrokenLinks(source: string, body: string) {
  // Ignore links inside fenced code blocks.
  const stripped = body.replace(/```[\s\S]*?```/g, "");
  const unresolved = [
    ...stripped.matchAll(/\]\(((?:\.\.\/|[^)\s/]+?\.(?:md|ts|mjs|rs|json|toml|svelte)(?:#[^)\s]*)?))\)/g),
  ].map(([, target]) => target);
  if (unresolved.length > 0) {
    throw new Error(`${source}: unresolved relative link(s): ${unresolved.join(", ")}`);
  }
}

function applyLinks(body: string, links: LinkRule[]): string {
  let out = body;
  for (const [pattern, replacement] of links) {
    out =
      typeof replacement === "string"
        ? out.replace(pattern, replacement)
        : out.replace(pattern, replacement);
  }
  return out;
}

/** Rewrites links to sibling files inside a source directory to GitHub blob URLs. */
function repoRelativeLinks(sourceDir: string): LinkRule {
  const base = sourceDir === "." ? "" : `${sourceDir}/`;
  return [
    /\]\(((?!https?:\/\/|\/|#|mailto:)[^)\s]+)\)/g,
    (match: string, target: string) => {
      // Split hash if present
      const [filePart = "", hash] = target.split("#");
      const resolved = posix.normalize(posix.join(base, filePart));
      if (resolved.startsWith("..")) return match;
      return `](${REPO}/${resolved}${hash ? `#${hash}` : ""})`;
    },
  ];
}

/** Shared site-wide link rewrites from repository paths to website routes. */
const siteLinks: LinkRule[] = [
  [/\]\((?:\.\.\/)*docs\/ARCHITECTURE\.md(#[^)]+)?\)/g, "](/architecture/overview/$1)"],
  [/\]\((?:\.\.\/)*ARCHITECTURE\.md(#[^)]+)?\)/g, "](/architecture/overview/$1)"],
  [/\]\((?:\.\.\/)*docs\/BENCHMARKS\.md(#[^)]+)?\)/g, "](/architecture/benchmarks/$1)"],
  [/\]\((?:\.\.\/)*BENCHMARKS\.md(#[^)]+)?\)/g, "](/architecture/benchmarks/$1)"],
  [/\]\((?:\.\.\/)*docs\/ADR-001-empirical-selection\.md(#[^)]+)?\)/g, "](/architecture/adr-001/$1)"],
  [/\]\((?:\.\.\/)*ADR-001-empirical-selection\.md(#[^)]+)?\)/g, "](/architecture/adr-001/$1)"],
  [/\]\((?:\.\.\/)*docs\/ADR-002-adapter-ergonomics\.md(#[^)]+)?\)/g, "](/architecture/adr-002/$1)"],
  [/\]\((?:\.\.\/)*ADR-002-adapter-ergonomics\.md(#[^)]+)?\)/g, "](/architecture/adr-002/$1)"],
  [/\]\((?:\.\.\/)*(?:docs\/)?ADR-003-wire-intents\.md(#[^)]+)?\)/g, "](/architecture/adr-003/$1)"],
  [/\]\((?:\.\.\/)*docs\/RUST-1\.100-GUIDELINES\.md(#[^)]+)?\)/g, "](/architecture/rust-guidelines/$1)"],
  [/\]\((?:\.\.\/)*RUST-1\.100-GUIDELINES\.md(#[^)]+)?\)/g, "](/architecture/rust-guidelines/$1)"],
  [/\]\((?:\.\.\/)*docs\/RELEASING\.md(#[^)]+)?\)/g, "](/project/releasing/$1)"],
  [/\]\((?:\.\.\/)*RELEASING\.md(#[^)]+)?\)/g, "](/project/releasing/$1)"],
  [/\]\((?:\.\.\/)*docs\/API\.md(#[^)]+)?\)/g, "](/reference/ts-core/$1)"],
  [/\]\((?:\.\.\/)*API\.md(#[^)]+)?\)/g, "](/reference/ts-core/$1)"],
  [/\]\((?:\.\.\/)*CONTRIBUTING\.md(#[^)]+)?\)/g, "](/project/contributing/$1)"],
  [/\]\((?:\.\.\/)*spec\/protocol\.md(#[^)]+)?\)/g, "](/protocol/specification/$1)"],
  // Links between guides, which are siblings, or from elsewhere to docs/guides/.
  [
    /\]\((?:(?:\.\.\/)*(?:docs\/)?guides\/)?(collections|migration-v0\d|optimistic-tx|scopes-and-ssr|server-and-edge-sync|stores-optics-resources|wire-and-sync)\.md(#[^)]+)?\)/g,
    "](/guides/$1/$2)",
  ],
  [/\]\((?:\.\.\/)*spec\/wire\.schema\.json\)/g, `](${SPEC_PATH}/wire.schema.json)`],
  [/\]\((?:\.\.\/)*wire\.schema\.json\)/g, `](${SPEC_PATH}/wire.schema.json)`],
  [/\]\((?:\.\.\/)*spec\/conformance\.json\)/g, `](${SPEC_PATH}/conformance.json)`],
  [/\]\((?:\.\.\/)*conformance\.json\)/g, `](${SPEC_PATH}/conformance.json)`],
  [/\]\((?:\.\.\/)*ts\/packages\/core\/README\.md(#[^)]+)?\)/g, "](/typescript/core/$1)"],
  [/\]\((?:\.\.\/)*ts\/packages\/adapters\/(react|vue|solid|svelte)\/README\.md(#[^)]+)?\)/g, "](/typescript/$1/$2)"],
  [/\]\((?:\.\.\/)*rust\/crates\/zwire\/README\.md(#[^)]+)?\)/g, "](/rust/overview/$1)"],
  [/\]\((?:\.\.\/)*rust\/crates\/zwire-(core|tx|collections|protocol|derive)\/README\.md(#[^)]+)?\)/g, "](/rust/$1/$2)"],
  [/\]\((?:\.\.\/)*bridges\/(wasm|serde)\/README\.md(#[^)]+)?\)/g, "](/rust/$1-bridge/$2)"],
  [/\]\((?:\.\.\/)*examples\/(rust-ts-sync|wasm-orderbook|adapter-orders)\/README\.md(#[^)]+)?\)/g, "](/examples/$1/$2)"],
  [/\]\(\.\.\/(rust-ts-sync|wasm-orderbook|adapter-orders)\/README\.md(#[^)]+)?\)/g, "](/examples/$1/$2)"],
  [/\]\((?:\.\.\/)*README\.md(#[^)]+)?\)/g, "](/$1)"],
];

async function docPage(
  source: string,
  destination: string,
  frontmatter: { title: string; description: string; order?: number; badge?: string },
  extraLinks: LinkRule[] = [],
  prepend = "",
  options?: { pkgTabs?: boolean; syncRustVersion?: string },
) {
  const raw = (await readFile(join(root, source), "utf8")).replaceAll("\r\n", "\n");
  let body = raw.replace(/^# .*\n+/, "").trim();
  if (prepend) body = `${prepend.trim()}\n\n${body}`;
  const sourceDir = posix.dirname(source.replaceAll("\\", "/"));
  body = applyLinks(body, [...extraLinks, ...siteLinks, repoRelativeLinks(sourceDir)]);
  // Normalize rustdoc fence attributes (e.g. ```rust,ignore) for Expressive Code highlighting.
  body = body.replace(/^```rust,[a-z_]+$/gm, "```rust");
  if (options?.syncRustVersion) {
    body = syncCargoVersions(body, options.syncRustVersion);
  }
  assertNoBrokenLinks(source, body);

  let finalDest = destination;
  if (options?.pkgTabs) {
    const converted = replaceNpmInstallBlocks(body);
    if (converted.replaced > 0) {
      finalDest = destination.replace(/\.md$/, ".mdx");
      const importPath = posix.relative(
        posix.dirname(`src/content/docs/${finalDest}`),
        "src/components/InstallTabs.astro",
      );
      body = `import InstallTabs from "${importPath}";\n\n${converted.body}`;
    }
  }

  await page(finalDest, frontmatter, body);
}

// ---------------------------------------------------------------- API.md splitter

type Section = { title: string; body: string };

function parseApiSections(markdown: string): Section[] {
  const normalized = markdown.replaceAll("\r\n", "\n");
  // Drop top-level `# Part ...` banners and split on `## ` section headers.
  const withoutParts = normalized.replace(/^# Part .*$/gm, "");
  const [, ...rest] = withoutParts.split(/^## /m);
  return rest
    .map((part) => {
      const nl = part.indexOf("\n");
      return {
        title: (nl === -1 ? part : part.slice(0, nl)).trim(),
        body: (nl === -1 ? "" : part.slice(nl + 1)).trim(),
      };
    })
    .filter((s) => s.title !== "Table of Contents");
}

type ApiPlan = {
  path: string;
  title: string;
  description: string;
  take: string[];
  prepend?: string;
};

async function splitApiReference() {
  const source = "docs/API.md";
  const raw = await readFile(join(root, source), "utf8");
  const all = parseApiSections(raw);
  const used = new Set<string>();

  const plan: ApiPlan[] = [
    {
      path: "ts-core",
      title: "TypeScript: @zwire/core",
      description:
        "Complete API reference for @zwire/core Layer 0 scopes, signals, effects, batching, ownership, resource, and devtools.",
      take: ["1. `@zwire/core` (Layer 0 Core)"],
    },
    {
      path: "ts-extensions",
      title: "TypeScript: Extension Subpaths",
      description:
        "API reference for @zwire/core/tx, @zwire/core/collections, @zwire/core/protocol, @zwire/core/store, and @zwire/core/optics.",
      take: [
        "2. `@zwire/core/tx`",
        "3. `@zwire/core/collections`",
        "4. `@zwire/core/protocol`",
        "5. `@zwire/core/store`",
        "6. `@zwire/core/optics`",
      ],
    },
    {
      path: "ts-adapters",
      title: "TypeScript: UI Adapters",
      description:
        "API reference for @zwire/react, @zwire/vue, @zwire/solid, and @zwire/svelte plus mirror /tx, /collections, /resource, /protocol, and /devtools subpaths.",
      take: ["7. UI Framework Adapter Packages"],
    },
    {
      path: "rust",
      title: "Rust: zwire Crates",
      description:
        "API reference for zwire-core, zwire-tx, zwire-collections, zwire-protocol, zwire umbrella facade, zwire-wasm, and zwire-serde.",
      prepend:
        "> For complete rustdoc signatures, trait bounds, and generated examples, see [docs.rs/zwire](https://docs.rs/zwire).",
      take: [
        "8. `zwire-core`",
        "9. `zwire-tx`",
        "10. `zwire-collections`",
        "11. `zwire-protocol`",
        "12. `zwire` (Umbrella & `ReactiveCollection`)",
      ],
    },
    {
      path: "conformance",
      title: "Wire Format & Conformance",
      description:
        "Shared cross-language wire protocol specification, JSON Schema, and conformance test suite reference.",
      take: ["13. Shared Spec & Conformance (`spec/`)"],
    },
  ];

  for (const [index, entry] of plan.entries()) {
    const parts = entry.take.map((title) => {
      const found = all.find((s) => s.title === title);
      if (!found) {
        throw new Error(`${source}: expected section "## ${title}" not found`);
      }
      used.add(title);
      return found;
    });
    let body =
      parts.length === 1 && parts[0]
        ? parts[0].body.replace(/^###/gm, "##")
        : parts.map((s) => `## ${s.title}\n\n${s.body}`).join("\n\n");
    if (entry.prepend) body = `${entry.prepend}\n\n${body}`;
    body = applyLinks(body, [...siteLinks, repoRelativeLinks("docs")]);
    // Normalize rustdoc fence attributes (e.g. ```rust,ignore) for Expressive Code highlighting.
  body = body.replace(/^```rust,[a-z_]+$/gm, "```rust");
  assertNoBrokenLinks(source, body);
    await page(
      `reference/${entry.path}.md`,
      { title: entry.title, description: entry.description, order: index + 1 },
      body,
    );
  }

  const missed = all.filter((s) => !used.has(s.title)).map((s) => s.title);
  if (missed.length > 0) {
    throw new Error(`${source}: unmapped section(s): ${missed.join(", ")}`);
  }
}

// ---------------------------------------------------------------- run

const generatedDirs = [
  "guides",
  "typescript",
  "rust",
  "examples",
  "protocol",
  "reference",
  "project",
  "ko/architecture",
];
for (const dir of generatedDirs) {
  await rm(join(content, dir), { recursive: true, force: true });
}
for (const file of [
  "why-zwire.md",
  "architecture/overview.md",
  "architecture/benchmarks.md",
  "architecture/adr-002.md",
  "architecture/rust-guidelines.md",
]) {
  await rm(join(content, file), { force: true });
}

// Start
await docPage("docs/why-zwire.md", "why-zwire.md", {
  title: "Why zwire",
  description:
    "Why zwire combines zero-global scopes, rebaseable optimistic layers, incremental Top-K collections, and a shared TypeScript/Rust wire protocol.",
  order: 1,
});

// Guides
for (const [index, entry] of [
  {
    source: "docs/guides/scopes-and-ssr.md",
    path: "scopes-and-ssr",
    title: "Scopes, SSR & Ownership",
    description:
      "Per-request ReactiveScope and Rust Scope/SyncScope isolation, SSR mode, scoped() module definitions, Owner trees, and unwatched computed GC safety.",
  },
  {
    source: "docs/guides/optimistic-tx.md",
    path: "optimistic-tx",
    title: "Optimistic Layers & STM Drafts",
    description:
      "Rebaseable optimistic layers, atomic zero-flicker settle(), surgical revert(), and read-set verified STM drafts in TypeScript and Rust.",
  },
  {
    source: "docs/guides/collections.md",
    path: "collections",
    title: "Incremental Top-K Collections",
    description:
      "2-level Chunked Sorted Block Index with deterministic tie-breaking and O(1) Top-K boundary pruning across TypeScript and Rust.",
  },
  {
    source: "docs/guides/stores-optics-resources.md",
    path: "stores-optics-resources",
    title: "Stores, Optics & Resources",
    description:
      "Lazy CoW ObjectStore, DeepStore, selectors, bidirectional focus/lens optics, NotReady-aware async resources, and WeakRef devtools.",
  },
  {
    source: "docs/guides/wire-and-sync.md",
    path: "wire-and-sync",
    title: "Wire Protocol & Cross-Language Sync",
    description:
      "Out-of-order SSR hydration, coalesced echo-safe SyncBridge, browser transports, WASM transport, and lossless 64-bit integer transfer.",
  },
  {
    source: "docs/guides/server-and-edge-sync.md",
    path: "server-and-edge-sync",
    title: "Server & Edge Wire v5 Patterns",
    description:
      "Production patterns connecting Rust SyncWireSession (axum WebSockets) and Edge ReactiveScope authorities (Cloudflare Durable Objects, SSE) to browser clients.",
  },
  {
    source: "docs/guides/migration-v07.md",
    path: "migration-v07",
    title: "Migrating from v0.6 to v0.7",
    description:
      "Upgrade guide from v0.6 to v0.7: one authority instead of a session per client, every committed row in snapshots, open Rust enums, and dead connections that are replaced.",
  },
  {
    source: "docs/guides/migration-v06.md",
    path: "migration-v06",
    title: "Migrating from v0.5 to v0.6",
    description:
      "Upgrade guide from v0.5 to v0.6: ack and replay log rules of Wire Protocol v5 sessions, pure updaters, narrower draft commits, cached errors, and Rust Sync listeners.",
  },
  {
    source: "docs/guides/migration-v05.md",
    path: "migration-v05",
    title: "Migrating from v0.4 to v0.5",
    description:
      "Step-by-step upgrade guide from v0.4 to v0.5 covering free-function core APIs, Wire Protocol v5, WASM push/tx/collections, and UI adapter hooks.",
  },
].entries()) {
  await docPage(
    entry.source,
    `guides/${entry.path}.md`,
    { title: entry.title, description: entry.description, order: index + 1 },
    [[DEMO_MARKER, demoFrame]],
  );
}

// TypeScript packages
for (const [index, entry] of [
  {
    source: "ts/packages/core/README.md",
    path: "core",
    title: "@zwire/core",
    description:
      "Zero-dependency, tree-shakeable TypeScript reactive core and opt-in ESM subpaths (/tx, /collections, /protocol, /store, /optics, /resource, /devtools).",
  },
  {
    source: "ts/packages/adapters/react/README.md",
    path: "react",
    title: "@zwire/react",
    description:
      "React 18/19 Compiler-safe hooks, concurrent-abort-safe SelectorStabilizer, and mirror /tx, /collections, /resource, /protocol, and /devtools subpaths.",
  },
  {
    source: "ts/packages/adapters/vue/README.md",
    path: "vue",
    title: "@zwire/vue",
    description:
      "Vue 3.5+ read-through customRef bindings, v-model atoms, ScopeProvider, and mirror subpath composables.",
  },
  {
    source: "ts/packages/adapters/solid/README.md",
    path: "solid",
    title: "@zwire/solid",
    description:
      "Solid 2 read-through accessors, owner-scoped subscriptions, ScopeProvider, and mirror subpath helpers.",
  },
  {
    source: "ts/packages/adapters/svelte/README.md",
    path: "svelte",
    title: "@zwire/svelte",
    description:
      "Svelte 5.7+ createSubscriber reactive refs, store contract helpers, ScopeProvider.svelte, and mirror subpath APIs.",
  },
].entries()) {
  await docPage(
    entry.source,
    `typescript/${entry.path}.md`,
    {
      title: entry.title,
      description: entry.description,
      order: index + 1,
    },
    [],
    "",
    { pkgTabs: true },
  );
}

// Rust crates & optional bridges
const releasedVersion = await latestReleasedVersion(root);
for (const [index, entry] of [
  {
    source: "rust/crates/zwire/README.md",
    path: "overview",
    title: "zwire (Rust Facade)",
    description:
      "Zero-dependency, #![forbid(unsafe_code)], #![no_std] Rust 1.100 transactional reactive state engine with feature-gated crates and SyncScope.",
  },
  {
    source: "rust/crates/zwire-core/README.md",
    path: "core",
    title: "zwire-core",
    description:
      "Generational arena Scope and thread-safe SyncScope push-pull reactive engine for Rust.",
  },
  {
    source: "rust/crates/zwire-tx/README.md",
    path: "tx",
    title: "zwire-tx",
    description:
      "Rebaseable OptimisticLayer, zero-flicker atomic settle_with/try_settle, and read-set verified STM Draft in Rust.",
  },
  {
    source: "rust/crates/zwire-collections/README.md",
    path: "collections",
    title: "zwire-collections",
    description:
      "Zero-Clone #![no_std] incremental sorted collections (Collection and KeyedCollection) with O(1) Top-K boundary pruning.",
  },
  {
    source: "rust/crates/zwire-protocol/README.md",
    path: "protocol",
    title: "zwire-protocol",
    description:
      "Zero-dependency deterministic RFC-8259 JSON hydration, StatePatch, ExternalSource, and SyncBridge in Rust.",
  },
  {
    source: "rust/crates/zwire-derive/README.md",
    path: "derive",
    title: "zwire-derive",
    description:
      "Procedural macro crate providing #[derive(ReactiveStore)] and typed wire conversions for zwire.",
  },
  {
    source: "bridges/wasm/README.md",
    path: "wasm-bridge",
    title: "zwire-wasm (Bridge)",
    description:
      "Optional wasm-bindgen bridge connecting a Rust WireScope directly to @zwire/core/protocol/wasm in browsers.",
  },
  {
    source: "bridges/serde/README.md",
    path: "serde-bridge",
    title: "zwire-serde (Bridge)",
    description:
      "Optional #![no_std] serde serialization bridge for WireValue and StatePatch.",
  },
].entries()) {
  await docPage(
    entry.source,
    `rust/${entry.path}.md`,
    {
      title: entry.title,
      description: entry.description,
      order: index + 1,
    },
    [],
    "",
    { syncRustVersion: releasedVersion },
  );
}

// Examples (with optional live preview banners when PREVIEW_SITE is configured)
const wasmPreview = previewLink("/wasm-orderbook/");
const vuePreview = previewLink("/adapter-orders/vue/");
const solidPreview = previewLink("/adapter-orders/solid/");
const sveltePreview = previewLink("/adapter-orders/svelte/");

await docPage("examples/rust-ts-sync/README.md", "examples/rust-ts-sync.md", {
  title: "Rust ↔ TypeScript Sync",
  description:
    "Live cross-process Rust server and TypeScript client synchronizing ReactiveCollection, dehydrate_json, OptimisticLayer rebase, and 64-bit sequence numbers.",
  order: 1,
});

await docPage(
  "examples/wasm-orderbook/README.md",
  "examples/wasm-orderbook.md",
  {
    title: "React + Rust WASM Order Book",
    description:
      "Interactive React frontend connected to a compiled Rust zwire WASM engine via WireScope, ReactiveCollection, and @zwire/react/tx.",
    order: 2,
  },
  [],
  wasmPreview
    ? `:::tip[Live preview]\nTry this compiled Rust WASM + React order book directly in your browser: **[Open live WASM order book](${wasmPreview})**\n:::`
    : "",
);

await docPage(
  "examples/adapter-orders/README.md",
  "examples/adapter-orders.md",
  {
    title: "Vue, Solid & Svelte Order Boards",
    description:
      "The same order board built three times with @zwire/vue, @zwire/solid, and @zwire/svelte on one shared scoped model.",
    order: 3,
  },
  [],
  vuePreview && solidPreview && sveltePreview
    ? `:::tip[Live previews]\nOpen the compiled boards in your browser: **[Vue](${vuePreview})** · **[Solid](${solidPreview})** · **[Svelte](${sveltePreview})**\n:::`
    : "",
);

// Protocol specification & public JSON artifacts
await docPage(
  "spec/protocol.md",
  "protocol/specification.md",
  {
    title: SPEC_TITLE,
    description:
      "Canonical RFC-8259 JSON data model, lossless 64-bit integers, out-of-order hydration, StatePatch and CollectionPatch synchronization, and framed sessions with resume and ack/nack.",
    order: 1,
  },
  [],
  `> Machine-readable artifacts published with this site: [\`wire.schema.json\`](${SPEC_PATH}/wire.schema.json) · [\`conformance.json\`](${SPEC_PATH}/conformance.json)`,
);

const publicSpecDir = join(docsDir, "public", SPEC_PATH);
await rm(join(docsDir, "public/spec"), { recursive: true, force: true });
await mkdir(publicSpecDir, { recursive: true });
await copyFile(join(root, "spec/wire.schema.json"), join(publicSpecDir, "wire.schema.json"));
await copyFile(join(root, "spec/conformance.json"), join(publicSpecDir, "conformance.json"));

// API Reference (split from docs/API.md)
await splitApiReference();

// Architecture, Benchmarks, ADRs & Guidelines
await docPage(
  "docs/ARCHITECTURE.md",
  "architecture/overview.md",
  {
    title: "Architecture Specification",
    description:
      "3-layer star topology, five zero-cost lazy core extension slots, TypeScript and Rust invariants, and tsrs/tsc compiler pipeline.",
    order: 1,
  },
  [[MERMAID_FENCE, mermaidBlock]],
);

await docPage("docs/BENCHMARKS.md", "architecture/benchmarks.md", {
  title: "Benchmarks (V8, JSC & Rust)",
  description:
    "15-run process-isolated V8 (Node 26) and JavaScriptCore (Bun 1.3) benchmarks, Rolldown tree-shaken bundle budgets, and Rust 1.100 release measurements.",
  order: 2,
});

await docPage("docs/ADR-002-adapter-ergonomics.md", "architecture/adr-002.md", {
  title: "ADR-002: Adapter Ergonomics",
  description:
    "Adapter dependency rule, mirror subpaths (/tx, /collections, /resource, /protocol, /devtools), hook conventions, and per-flow APIs.",
  order: 3,
});

await docPage("docs/ADR-003-wire-intents.md", "architecture/adr-003.md", {
  title: "ADR-003: Wire Intents",
  description:
    "Proposal to send named intents instead of values, so that concurrent changes of one key add up at the authority.",
  order: 5,
});

// ADR-001 Korean original -> /ko/architecture/adr-001/ (English summary is committed at architecture/adr-001.md)
await docPage(
  "docs/ADR-001-empirical-selection.md",
  "ko/architecture/adr-001.md",
  {
    title: "ADR-001: 실측 기반 아키텍처 선정서",
    description:
      "Node v26 실측 데이터에 기반한 3-Layer 합성 아키텍처 선정 배경, 10대 성능·메모리·번들 비교 및 Rolldown 번들 예산.",
    order: 4,
  },
  // `../bench/results.json` lives in git history rather than current tree; link to Benchmarks.
  [[/\]\(\.\.\/bench\/results\.json(?:#[^)]+)?\)/g, "](/architecture/benchmarks/)"]],
);

await docPage("docs/RUST-1.100-GUIDELINES.md", "architecture/rust-guidelines.md", {
  title: "Rust 1.100 Guidelines",
  description:
    "Modern Rust 1.100 (Edition 2024) patterns, automated Clippy baseline, #![no_std] rules, and non-lintable safety checklist.",
  order: 5,
});

// Project
await docPage("CONTRIBUTING.md", "project/contributing.md", {
  title: "Contributing",
  description:
    "Development prerequisites, core architectural invariants, verification checklist, and conflict-free changelog workflow.",
  order: 1,
});

await docPage("docs/RELEASING.md", "project/releasing.md", {
  title: "Releasing",
  description:
    "Automated OIDC Trusted Publishing workflow for @zwire/* npm packages and zwire* crates.io releases.",
  order: 2,
});

console.log(`docs: generated all documentation pages and public${SPEC_PATH} artifacts`);
