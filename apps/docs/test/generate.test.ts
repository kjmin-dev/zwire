import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { test } from "node:test";
import { SPEC_PATH, SPEC_TITLE, SPEC_VERSION } from "../scripts/spec-version.ts";

const docsDir = join(import.meta.dirname, "..");
const repoRoot = join(docsDir, "../..");

test("generate.ts copies versioned JSON artifacts matching spec/", async () => {
  const srcSchema = await readFile(join(repoRoot, "spec/wire.schema.json"), "utf8");
  const pubSchema = await readFile(join(docsDir, "public", SPEC_PATH, "wire.schema.json"), "utf8");
  assert.equal(pubSchema, srcSchema);
  assert.doesNotThrow(() => JSON.parse(pubSchema));

  const srcConf = await readFile(join(repoRoot, "spec/conformance.json"), "utf8");
  const pubConf = await readFile(join(docsDir, "public", SPEC_PATH, "conformance.json"), "utf8");
  assert.equal(pubConf, srcConf);
  const parsed = JSON.parse(pubConf) as { version?: number };
  assert.equal(parsed.version, SPEC_VERSION);
});

test("pages name and link only the current wire protocol version", async () => {
  const contentDir = join(docsDir, "src/content/docs");
  const files = await readdir(contentDir, { recursive: true });
  for (const file of files.filter((name) => /\.mdx?$/.test(name))) {
    const text = await readFile(join(contentDir, file), "utf8");
    for (const [link] of text.matchAll(/\/spec\/v\d+(?=\/)/g)) {
      assert.equal(link, SPEC_PATH, `${file} links to ${link}`);
    }
    for (const [title] of text.matchAll(/\[Wire Protocol v\d+(?=\])/g)) {
      assert.equal(title, `[${SPEC_TITLE}`, `${file} names "${title.slice(1)}"`);
    }
  }
  const redirects = await readFile(join(docsDir, "public/_redirects"), "utf8");
  for (const [, target] of redirects.matchAll(/^\/spec\/\S+ (\S+)/gm)) {
    assert.equal(target, `${SPEC_PATH}/:splat`, "redirects of old addresses follow the version");
  }
});

test("generate.ts emits expected split API reference and Korean ADR-001", () => {
  for (const rel of [
    "src/content/docs/why-zwire.md",
    "src/content/docs/guides/optimistic-tx.md",
    "src/content/docs/guides/collections.md",
    "src/content/docs/guides/server-and-edge-sync.md",
    "src/content/docs/guides/migration-v06.md",
    "src/content/docs/guides/migration-v07.md",
    "src/content/docs/typescript/core.mdx",
    "src/content/docs/typescript/react.mdx",
    "src/content/docs/rust/overview.md",
    "src/content/docs/protocol/specification.md",
    "src/content/docs/reference/ts-core.md",
    "src/content/docs/reference/ts-extensions.md",
    "src/content/docs/reference/ts-adapters.md",
    "src/content/docs/reference/rust.md",
    "src/content/docs/reference/conformance.md",
    "src/content/docs/architecture/overview.md",
    "src/content/docs/architecture/benchmarks.md",
    "src/content/docs/ko/architecture/adr-001.md",
  ]) {
    assert.ok(existsSync(join(docsDir, rel)), `Expected generated page: ${rel}`);
  }
});
