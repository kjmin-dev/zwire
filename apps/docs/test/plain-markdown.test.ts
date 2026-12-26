import assert from "node:assert/strict";
import { test } from "node:test";
import { demoFrame, isEnglishDoc, mermaidBlock, plainMarkdown } from "../scripts/plain-markdown.ts";

test("isEnglishDoc excludes Korean index and nested Korean pages", () => {
  assert.equal(isEnglishDoc("index"), true);
  assert.equal(isEnglishDoc("why-zwire"), true);
  assert.equal(isEnglishDoc("guides/optimistic-tx"), true);
  assert.equal(isEnglishDoc("ko"), false);
  assert.equal(isEnglishDoc("ko/getting-started"), false);
  assert.equal(isEnglishDoc("ko/architecture/adr-001"), false);
});

test("plainMarkdown strips demo frames and MDX imports while keeping mermaid diagrams", () => {
  const body = [
    'import { Card, CardGrid } from "@astrojs/starlight/components";',
    'import Demo from "../../components/Demo.astro";',
    "",
    '<Demo name="optimistic-rebase" title="Live optimistic rebase demo" />',
    "",
    demoFrame("<!-- demo: topk-churn -->", "topk-churn"),
    "",
    "```mermaid",
    "flowchart TB",
    "  L1 --> L0",
    "```",
    "",
    "<CardGrid>",
    '  <Card title="Zero-Global" icon="laptop">',
    "    Isolated per-request scopes.",
    "  </Card>",
    "</CardGrid>",
  ].join("\n");

  assert.equal(
    plainMarkdown(body),
    [
      "```mermaid",
      "flowchart TB",
      "  L1 --> L0",
      "```",
      "",
      "## Zero-Global",
      "",
      "Isolated per-request scopes.",
    ].join("\n"),
  );
});

test("mermaidBlock stays on one line and plainMarkdown restores its source", () => {
  const source = 'flowchart TB\n  A["x &lt; y <T> & z"]\n\n  A --> B';
  const block = mermaidBlock("", `${source}\n`);
  assert.ok(!block.includes("\n"), "a blank line would end the Markdown HTML block");
  assert.equal(plainMarkdown(block), `\`\`\`mermaid\n${source}\n\`\`\``);
});

test("plainMarkdown turns Starlight Tabs into Markdown subsections", () => {
  const body = [
    'import { TabItem, Tabs } from "@astrojs/starlight/components";',
    "",
    '<Tabs syncKey="lang">',
    '  <TabItem label="TypeScript">',
    "    ```sh",
    "    npm install @zwire/core",
    "    ```",
    "  </TabItem>",
    '  <TabItem label="Rust">',
    "    ```sh",
    "    cargo add zwire",
    "    ```",
    "  </TabItem>",
    "</Tabs>",
  ].join("\n");

  assert.equal(
    plainMarkdown(body),
    [
      "### TypeScript",
      "",
      "```sh",
      "npm install @zwire/core",
      "```",
      "",
      "### Rust",
      "",
      "```sh",
      "cargo add zwire",
      "```",
    ].join("\n"),
  );
});

test("plainMarkdown converts TrackCards into plain Markdown ecosystem links", () => {
  const body = [
    'import TrackCards from "../../components/TrackCards.astro";',
    "",
    '<TrackCards lang="en" />',
  ].join("\n");
  const out = plainMarkdown(body);
  assert.ok(out.includes("## Documentation Tracks"));
  assert.ok(out.includes("[@zwire/core](/typescript/core/)"));
  assert.ok(out.includes("[zwire Facade](/rust/overview/)"));
  assert.ok(!out.includes("<TrackCards"));
});

test("plainMarkdown converts InstallTabs (top-level and nested inside Tabs) cleanly", () => {
  const body = [
    'import { TabItem, Tabs } from "@astrojs/starlight/components";',
    'import InstallTabs from "../../components/InstallTabs.astro";',
    "",
    '<Tabs syncKey="lang">',
    '  <TabItem label="TypeScript">',
    '    <InstallTabs packages="@zwire/core" />',
    "  </TabItem>",
    "</Tabs>",
  ].join("\n");
  const out = plainMarkdown(body);
  assert.ok(out.includes("### TypeScript"));
  assert.ok(out.includes("npm install @zwire/core"));
  assert.ok(out.includes("pnpm add @zwire/core"));
  assert.ok(!out.includes("<InstallTabs"));
});
