import { fileURLToPath } from "node:url";
import react from "@astrojs/react";
import starlight from "@astrojs/starlight";
import { defineConfig } from "astro/config";
import starlightLlmsTxt from "starlight-llms-txt";
import { demoFrames } from "./scripts/demo-frames.ts";
import { previewLink } from "./scripts/preview.ts";
import {
  cleanSitemap,
  OG_IMAGE_ALT,
  OG_IMAGE_HEIGHT,
  OG_IMAGE_PATH,
  OG_IMAGE_WIDTH,
  REPOSITORY,
} from "./scripts/seo.ts";
import { SPEC_PATH, SPEC_TITLE, SPEC_VERSION } from "./scripts/spec-version.ts";

// Public site origin. `llms.txt`, `robots.txt`, sitemap, and canonical URLs derive from it.
const site = process.env.DOCS_SITE || "http://localhost:4321";
const preview = previewLink();
const ogImage = new URL(OG_IMAGE_PATH, site).href;
const contentDir = fileURLToPath(new URL("./src/content/docs", import.meta.url));
const tsCoreSrc = fileURLToPath(new URL("../../ts/packages/core/src", import.meta.url));
const tsReactSrc = fileURLToPath(new URL("../../ts/packages/adapters/react/src", import.meta.url));

export default defineConfig({
  site,
  trailingSlash: "always",
  prefetch: { prefetchAll: true, defaultStrategy: "hover" },
  integrations: [
    starlight({
      title: "zwire",
      logo: {
        light: "./src/assets/zwire-logo-light.svg",
        dark: "./src/assets/zwire-logo-dark.svg",
        replacesTitle: true,
      },
      description:
        "Zero-global, zero-dependency transactional reactive state engine for TypeScript (@zwire/*) and Rust (zwire): scoped push-pull graphs, rebaseable optimistic layers, STM drafts, O(1) incremental Top-K collections, and a shared RFC-8259 wire protocol.",
      head: [
        {
          tag: "link",
          attrs: {
            rel: "alternate",
            type: "text/plain",
            href: new URL("/llms.txt", site).href,
            title: "zwire documentation index for LLMs",
          },
        },
        { tag: "meta", attrs: { property: "og:image", content: ogImage } },
        { tag: "meta", attrs: { property: "og:image:width", content: OG_IMAGE_WIDTH } },
        { tag: "meta", attrs: { property: "og:image:height", content: OG_IMAGE_HEIGHT } },
        { tag: "meta", attrs: { property: "og:image:alt", content: OG_IMAGE_ALT } },
        { tag: "meta", attrs: { name: "twitter:image", content: ogImage } },
        { tag: "meta", attrs: { name: "twitter:image:alt", content: OG_IMAGE_ALT } },
      ],
      defaultLocale: "root",
      locales: {
        root: { label: "English", lang: "en" },
        ko: { label: "한국어", lang: "ko" },
      },
      social: [{ icon: "github", label: "GitHub", href: REPOSITORY }],
      editLink: { baseUrl: `${REPOSITORY}/edit/main/apps/docs/` },
      customCss: ["./src/styles/site.css"],
      components: {
        Head: "./src/components/Head.astro",
        Sidebar: "./src/components/Sidebar.astro",
        PageTitle: "./src/components/PageTitle.astro",
      },
      routeMiddleware: "./src/route-data.ts",
      plugins: [
        starlightLlmsTxt({
          projectName: "zwire",
          description:
            "Zero-global, zero-dependency transactional reactive state engine implemented identically in TypeScript (@zwire/*) and Rust (zwire, #![forbid(unsafe_code)], #![no_std] + alloc), sharing an open RFC-8259 JSON wire protocol and cross-language conformance suite.",
          details: [
            "Key facts and quick reference:",
            "",
            "- **TypeScript packages (npm)**: `@zwire/core` (subpaths: `/tx`, `/collections`, `/protocol`, `/protocol/authority`, `/protocol/transports`, `/protocol/wasm`, `/store`, `/optics`, `/resource`, `/devtools`), `@zwire/react`, `@zwire/vue`, `@zwire/solid`, `@zwire/svelte` (each mirroring `/tx`, `/collections`, `/resource`, `/protocol`, `/devtools`).",
            "- **Rust crates (crates.io)**: `zwire` (feature-gated umbrella facade), `zwire-core`, `zwire-tx`, `zwire-collections`, `zwire-protocol`, `zwire-derive`, plus optional `zwire-wasm` and `zwire-serde` bridges.",
            "- **Architecture**: Strict 2-tier star topology with five lazy extension slots; zero module-level mutable reactive state.",
            "- **Plain Markdown per page**: replace any English page's trailing `/` with `.md` (for example, `/why-zwire.md`, `/guides/optimistic-tx.md`, `/reference/ts-core.md`).",
          ].join("\n"),
          exclude: ["ko", "ko/**"],
          promote: [
            "index",
            "why-zwire",
            "getting-started",
            "guides/**",
            "typescript/**",
            "rust/overview",
            "reference/ts-core",
          ],
          demote: ["hosting", "project/releasing"],
          customSets: [
            {
              label: "Getting started and core concepts",
              description:
                "why zwire, installation, scopes & SSR, rebaseable optimistic layers & STM drafts, incremental Top-K collections, stores/optics/resources, and wire sync",
              paths: ["index", "why-zwire", "getting-started", "guides/**"],
            },
            {
              label: "TypeScript packages and UI adapters",
              description:
                "@zwire/core subpaths, @zwire/react, @zwire/vue, @zwire/solid, @zwire/svelte recipes, and TypeScript API reference",
              paths: ["typescript/**", "reference/ts-**"],
            },
            {
              label: "Rust crates and optional bridges",
              description:
                "zwire umbrella crate, zwire-core, zwire-tx, zwire-collections, zwire-protocol, zwire-derive, zwire-wasm, zwire-serde, Rust API reference, and Rust 1.100 guidelines",
              paths: ["rust/**", "reference/rust", "architecture/rust-guidelines"],
            },
            {
              label: "Wire protocol, architecture, and benchmarks",
              description:
                `RFC-8259 wire protocol v${SPEC_VERSION}, conformance suite, 3-layer star topology, V8/JSC/Rust benchmarks, and ADRs`,
              paths: ["protocol/**", "reference/conformance", "architecture/**"],
            },
          ],
          optionalLinks: [
            {
              label: "GitHub repository",
              url: REPOSITORY,
              description: "source code, issue tracker, and release notes",
            },
            {
              label: "Rust API docs (docs.rs)",
              url: "https://docs.rs/zwire",
              description: "generated rustdoc API reference for the zwire crate",
            },
            {
              label: `${SPEC_TITLE} JSON Schema`,
              url: new URL(`${SPEC_PATH}/wire.schema.json`, site).href,
              description: "canonical JSON Schema for HydratedState, StatePatch, CollectionPatch, and WireFrame",
            },
            {
              label: "Cross-language conformance vectors",
              url: new URL(`${SPEC_PATH}/conformance.json`, site).href,
              description: "shared TypeScript and Rust conformance test vectors",
            },
            ...(preview
              ? [
                  {
                    label: "Live example previews",
                    url: preview,
                    description:
                      "compiled Rust WASM + React order book and Vue, Solid, and Svelte order boards",
                  },
                ]
              : []),
          ],
        }),
      ],
      sidebar: [
        {
          label: "Core & Guides",
          translations: { ko: "코어 & 가이드" },
          items: [
            {
              label: "Start",
              translations: { ko: "시작하기" },
              items: [
                { slug: "why-zwire", translations: { ko: "왜 zwire인가" } },
                { slug: "getting-started", translations: { ko: "시작하기" } },
              ],
            },
            {
              label: "Core Guides",
              translations: { ko: "핵심 가이드" },
              items: [{ autogenerate: { directory: "guides" } }],
            },
          ],
        },
        {
          label: "TypeScript",
          items: [
            {
              label: "Packages & Adapters",
              translations: { ko: "패키지 & 어댑터" },
              items: [{ autogenerate: { directory: "typescript" } }],
            },
            {
              label: "TypeScript API",
              translations: { ko: "TypeScript API" },
              items: [
                { slug: "reference/ts-core" },
                { slug: "reference/ts-extensions" },
                { slug: "reference/ts-adapters" },
              ],
            },
            {
              label: "Design & Examples",
              translations: { ko: "설계 & 예제" },
              items: [
                { slug: "architecture/adr-002" },
                { slug: "examples/adapter-orders" },
                ...(preview
                  ? [
                      {
                        label: "Live adapter boards",
                        translations: { ko: "라이브 어댑터 보드" },
                        link: `${preview.replace(/\/+$/, "")}/adapter-orders/vue/`,
                      },
                    ]
                  : []),
              ],
            },
          ],
        },
        {
          label: "Rust",
          items: [
            {
              label: "Crates & Bridges",
              translations: { ko: "크레이트 & 브릿지" },
              items: [{ autogenerate: { directory: "rust" } }],
            },
            {
              label: "Rust API & Guidelines",
              translations: { ko: "Rust API & 가이드라인" },
              items: [
                { slug: "reference/rust" },
                { slug: "architecture/rust-guidelines" },
                { label: "docs.rs/zwire", link: "https://docs.rs/zwire" },
              ],
            },
            {
              label: "Cross-Language Examples",
              translations: { ko: "교차 언어 예제" },
              items: [
                { slug: "examples/rust-ts-sync" },
                { slug: "examples/wasm-orderbook" },
                ...(preview
                  ? [
                      {
                        label: "Live WASM order book",
                        translations: { ko: "라이브 WASM 오더북" },
                        link: `${preview.replace(/\/+$/, "")}/wasm-orderbook/`,
                      },
                    ]
                  : []),
              ],
            },
          ],
        },
        {
          label: "Protocol & Arch",
          translations: { ko: "프로토콜 & 아키텍처" },
          items: [
            {
              label: "Wire Protocol",
              translations: { ko: "와이어 프로토콜" },
              items: [
                { autogenerate: { directory: "protocol" } },
                { slug: "reference/conformance" },
              ],
            },
            {
              label: "Architecture & Benchmarks",
              translations: { ko: "아키텍처 & 벤치마크" },
              items: [
                { slug: "architecture/overview" },
                { slug: "architecture/benchmarks" },
                { slug: "architecture/adr-001" },
                { slug: "architecture/adr-003" },
              ],
            },
            {
              label: "Project",
              translations: { ko: "프로젝트" },
              items: [
                { autogenerate: { directory: "project" } },
                { slug: "hosting", translations: { ko: "사이트 호스팅" } },
              ],
            },
          ],
        },
      ],
    }),
    react(),
    demoFrames(),
    cleanSitemap(contentDir),
  ],
  vite: {
    resolve: {
      alias: [
        { find: "@zwire/core/tx", replacement: `${tsCoreSrc}/tx/index.ts` },
        { find: "@zwire/core/collections", replacement: `${tsCoreSrc}/collections/index.ts` },
        { find: "@zwire/core/protocol/authority", replacement: `${tsCoreSrc}/protocol/authority.ts` },
        { find: "@zwire/core/protocol/transports", replacement: `${tsCoreSrc}/protocol/transports/index.ts` },
        { find: "@zwire/core/protocol/wasm", replacement: `${tsCoreSrc}/protocol/wasm.ts` },
        { find: "@zwire/core/protocol", replacement: `${tsCoreSrc}/protocol/index.ts` },
        { find: "@zwire/core/store", replacement: `${tsCoreSrc}/store/index.ts` },
        { find: "@zwire/core/optics", replacement: `${tsCoreSrc}/optics/index.ts` },
        { find: "@zwire/core/resource", replacement: `${tsCoreSrc}/resource/index.ts` },
        { find: "@zwire/core/devtools", replacement: `${tsCoreSrc}/devtools/index.ts` },
        { find: "@zwire/core", replacement: `${tsCoreSrc}/index.ts` },
        { find: "@zwire/react/tx", replacement: `${tsReactSrc}/tx.ts` },
        { find: "@zwire/react/collections", replacement: `${tsReactSrc}/collections.ts` },
        { find: "@zwire/react/resource", replacement: `${tsReactSrc}/resource.ts` },
        { find: "@zwire/react/protocol", replacement: `${tsReactSrc}/protocol.ts` },
        { find: "@zwire/react/devtools", replacement: `${tsReactSrc}/devtools.ts` },
        { find: "@zwire/react", replacement: `${tsReactSrc}/index.ts` },
      ],
    },
  },
});
