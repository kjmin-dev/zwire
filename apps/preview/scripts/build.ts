// Builds the live example preview site into `apps/preview/dist/` by compiling both
// `examples/adapter-orders` (Vue, Solid, Svelte) and `examples/wasm-orderbook` (React + Rust WASM)
// and wrapping them with a clean dark/technical landing hub linking back to DOCS_SITE.

import { execFileSync } from "node:child_process";
import { copyFileSync, cpSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const previewDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const repoRoot = path.resolve(previewDir, "../..");
const distDir = path.join(previewDir, "dist");

// Unset DOCS_SITE defaults to the local docs dev server; empty string omits docs links.
const docsSite = (process.env.DOCS_SITE ?? "http://localhost:4321").replace(/\/+$/, "");

function runExampleBuild(relScript: string): void {
  execFileSync(process.execPath, [path.join(repoRoot, relScript)], {
    cwd: repoRoot,
    stdio: "inherit",
  });
}

function injectPreviewBanner(html: string, title: string, docsPath: string): string {
  const docsLink = docsSite
    ? `<a href="${docsSite}${docsPath}" style="color:#22d3ee;text-decoration:none">Docs ↗</a>`
    : "";
  const banner = `<header style="display:flex;align-items:center;justify-content:space-between;gap:1rem;padding:.6rem 1rem;background:#0d131c;border-bottom:1px solid #1e293b;color:#e2e8f0;font:600 .85rem/1.4 ui-monospace,SFMono-Regular,Menlo,monospace">
  <a href="/" style="color:#22d3ee;text-decoration:none">← zwire previews</a>
  <span>${title}</span>
  <span>${docsLink}</span>
</header>`;
  return html.replace(/<div id="(book|app)">/, `${banner}\n<div id="$1">`);
}

function renderHubHtml(): string {
  const docsHref = docsSite ? `${docsSite}/` : "";
  const docsButton = docsHref
    ? `<a class="btn" href="${docsHref}">Documentation ↗</a>`
    : "";
  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <meta name="robots" content="noindex" />
  <title>zwire · Live Example Previews</title>
  <style>
    :root { color-scheme: dark; }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      min-height: 100vh;
      background: #0a0e14;
      color: #e2e8f0;
      font: 1rem/1.6 ui-sans-serif, system-ui, -apple-system, sans-serif;
      padding: 2.5rem 1.25rem;
    }
    main { max-width: 56rem; margin: 0 auto; }
    header { display: flex; justify-content: space-between; align-items: center; gap: 1rem; flex-wrap: wrap; margin-bottom: 2rem; }
    h1 { margin: 0; font: 700 1.8rem/1.2 ui-monospace, SFMono-Regular, Menlo, monospace; color: #f8fafc; }
    .sub { color: #94a3b8; margin: .5rem 0 0; }
    .btn {
      display: inline-block;
      padding: .5rem .9rem;
      border: 1px solid #22d3ee;
      border-radius: .5rem;
      color: #22d3ee;
      text-decoration: none;
      font: 600 .88rem/1.2 ui-monospace, SFMono-Regular, Menlo, monospace;
    }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(16rem, 1fr)); gap: 1rem; }
    .card {
      display: flex;
      flex-direction: column;
      gap: .45rem;
      padding: 1.15rem;
      background: #0d131c;
      border: 1px solid #1e293b;
      border-radius: .75rem;
      text-decoration: none;
      color: inherit;
      transition: border-color .15s ease;
    }
    .card:hover { border-color: #22d3ee; }
    .tag { font: 600 .75rem/1.2 ui-monospace, SFMono-Regular, Menlo, monospace; color: #34d399; }
    .card h2 { margin: 0; font-size: 1.08rem; color: #f8fafc; }
    .card p { margin: 0; font-size: .9rem; color: #94a3b8; }
  </style>
</head>
<body>
  <main>
    <header>
      <div>
        <h1>zwire · live previews</h1>
        <p class="sub">Compiled browser examples running real <code>@zwire/*</code> adapters and Rust WASM.</p>
      </div>
      ${docsButton}
    </header>
    <section class="grid">
      <a class="card" href="/wasm-orderbook/">
        <span class="tag">Rust WASM + @zwire/react</span>
        <h2>React + Rust WASM Order Book</h2>
        <p>Rust <code>ReactiveCollection</code> &amp; <code>WireScope</code> synced over WASM with React optimistic rebase and rollback.</p>
      </a>
      <a class="card" href="/adapter-orders/vue/">
        <span class="tag">Vue 3.5 + @zwire/vue</span>
        <h2>Vue Order Board</h2>
        <p>Per-scope state, SSR hydration, Wire v5 session rebase, lazy resource, Top-K/aggregate/groupBy, and DevTools panel.</p>
      </a>
      <a class="card" href="/adapter-orders/solid/">
        <span class="tag">Solid 2 + @zwire/solid</span>
        <h2>Solid Order Board</h2>
        <p>The identical order board model bound through Solid 2 accessors, Wire v5 session, collection analytics, and DevTools.</p>
      </a>
      <a class="card" href="/adapter-orders/svelte/">
        <span class="tag">Svelte 5 + @zwire/svelte</span>
        <h2>Svelte Order Board</h2>
        <p>The identical order board model bound through Svelte 5 reactive refs, Wire v5 session, collection analytics, and DevTools.</p>
      </a>
    </section>
  </main>
</body>
</html>
`;
}

function main(): void {
  const coreDist = path.join(repoRoot, "ts/packages/core/dist/index.js");
  if (!existsSync(coreDist)) {
    throw new Error("ts/packages/core/dist is missing. Run `mise run build:ts` before `mise run preview:build`.");
  }

  runExampleBuild("examples/adapter-orders/build.mjs");
  runExampleBuild("examples/wasm-orderbook/build.mjs");

  rmSync(distDir, { recursive: true, force: true });
  mkdirSync(distDir, { recursive: true });

  // Copy compiled Rust WASM + React order book
  const wasmSrc = path.join(repoRoot, "examples/wasm-orderbook/dist");
  const wasmDst = path.join(distDir, "wasm-orderbook");
  cpSync(wasmSrc, wasmDst, { recursive: true });
  const wasmHtmlPath = path.join(wasmDst, "index.html");
  writeFileSync(
    wasmHtmlPath,
    injectPreviewBanner(readFileSync(wasmHtmlPath, "utf8"), "React + Rust WASM Order Book", "/examples/wasm-orderbook/"),
    "utf8",
  );

  // Copy compiled Vue, Solid, Svelte order boards
  const adapterSrc = path.join(repoRoot, "examples/adapter-orders/dist");
  const adapterDst = path.join(distDir, "adapter-orders");
  cpSync(adapterSrc, adapterDst, { recursive: true });
  for (const fw of ["vue", "solid", "svelte"] as const) {
    const htmlPath = path.join(adapterDst, fw, "index.html");
    writeFileSync(
      htmlPath,
      injectPreviewBanner(
        readFileSync(htmlPath, "utf8"),
        `${fw.charAt(0).toUpperCase()}${fw.slice(1)} Order Board`,
        "/examples/adapter-orders/",
      ),
      "utf8",
    );
  }

  writeFileSync(path.join(distDir, "index.html"), renderHubHtml(), "utf8");
  writeFileSync(
    path.join(distDir, "404.html"),
    `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="robots" content="noindex"><title>Not found · zwire previews</title><body style="margin:3rem auto;max-width:32rem;font:1rem/1.6 system-ui,sans-serif;background:#0a0e14;color:#e2e8f0"><h1>404</h1><p>Preview route not found. <a href="/" style="color:#22d3ee">Return to live previews</a>.</p></body></html>\n`,
    "utf8",
  );
  copyFileSync(path.join(previewDir, "public/_headers"), path.join(distDir, "_headers"));

  console.log("preview: built apps/preview/dist (wasm-orderbook + vue/solid/svelte order boards)");
}

main();
