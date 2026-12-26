// Converts MDX or generated Starlight Markdown into clean plain Markdown for the `.md` endpoints
// (`src/pages/[...slug].md.ts`), stripping browser-only demo frames and Astro component tags while
// keeping fenced code blocks (including `mermaid` diagrams) and tables intact.

import { installTabsMarkdown } from "./pkg-tabs.ts";

/** Whether a Starlight docs entry belongs to the default English locale rather than `/ko/`. */
export const isEnglishDoc = (id: string): boolean => id !== "ko" && !id.startsWith("ko/");

/**
 * Live-example iframe written into generated Markdown guides where `<!-- demo: <name> -->` appears.
 * `data-demo` must remain the first attribute so `scripts/demo-frames.ts` finds it.
 */
export const demoFrame = (_: string, name: string): string =>
  `<div class="demo-embed"><iframe data-demo="${name}" title="${name} interactive demo" src="/demo/${name}/" style="display: block; width: 100%; height: 18rem; border: 0"></iframe></div>`;

/**
 * Container that `src/components/Head.astro` replaces with a rendered diagram. It must stay on one
 * line: a blank line ends a Markdown HTML block, so a raw one in the source would break the markup.
 */
export function mermaidBlock(_: string, code: string): string {
  const source = code
    .trim()
    .replaceAll("&", "&amp;")
    .replaceAll('"', "&quot;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll("\n", "&#10;");
  return `<div class="zwire-mermaid" data-mermaid="${source}"><pre class="zwire-mermaid__fallback"><code>${source}</code></pre></div>`;
}

export function plainMarkdown(body: string): string {
  return body
    .replace(/^import .* from ["'](@astrojs\/starlight\/components|.*\.astro)["'];$/gm, "")
    .replace(/^\{\/\*.*\*\/\}$/gm, "")
    .replace(/^\s*<Demo\s+[^/]*\/>$/gm, "")
    .replace(
      /^([ \t]*)<InstallTabs\s+packages="([^"]+)"\s*\/>$/gm,
      (_, indent: string, packages: string) =>
        installTabsMarkdown(packages)
          .split("\n")
          .map((line) => `${indent}${line}`)
          .join("\n"),
    )
    .replace(
      /^\s*<TrackCards(?:\s+[^/]*)?\/>$/gm,
      [
        "## Documentation Tracks",
        "",
        "- **TypeScript (`@zwire/*`, npm)**: [@zwire/core](/typescript/core/) · [UI Adapters](/typescript/react/) · [TypeScript API](/reference/ts-core/)",
        "- **Rust (`zwire*`, crates.io)**: [zwire Facade](/rust/overview/) · [Rust API](/reference/rust/) · [docs.rs/zwire](https://docs.rs/zwire)",
      ].join("\n"),
    )
    .replace(/^<div class="demo-embed"><iframe data-demo="[^"]*"[^>]*><\/iframe><\/div>$/gm, "")
    .replace(
      /<div class="zwire-mermaid" data-mermaid="([^"]*)"><pre class="zwire-mermaid__fallback"><code>[\s\S]*?<\/code><\/pre><\/div>/g,
      (_, encoded: string) => {
        const raw = encoded
          .replaceAll("&#10;", "\n")
          .replaceAll("&quot;", '"')
          .replaceAll("&lt;", "<")
          .replaceAll("&gt;", ">")
          .replaceAll("&amp;", "&");
        return `\`\`\`mermaid\n${raw}\n\`\`\``;
      },
    )
    .replace(/^<\/?CardGrid>$/gm, "")
    .replace(/^<Tabs(?:\s+[^>]*)?>$/gm, "")
    .replace(/^<\/Tabs>$/gm, "")
    .replace(
      /^ {2}<TabItem label="([^"]+)"[^>]*>\n([\s\S]*?)\n {2}<\/TabItem>$/gm,
      (_, label: string, content: string) =>
        `\n### ${label}\n\n${content.replace(/^ {4}/gm, "")}\n`,
    )
    .replace(
      /^ {2}<Card title="([^"]+)"[^>]*>\n([\s\S]*?)\n {2}<\/Card>$/gm,
      (_, title: string, content: string) => `\n## ${title}\n\n${content.replace(/^ {4}/gm, "")}\n`,
    )
    .replace(/\n{3,}/g, "\n\n")
    .trim();
}
