import assert from "node:assert/strict";
import { test } from "node:test";
import { trackAccentCss, trackForPathname, trackHref } from "../scripts/tracks.ts";

test("trackForPathname classifies English and Korean routes into the 4 documentation tracks", () => {
  // Core & Guides
  assert.equal(trackForPathname("/"), "guides");
  assert.equal(trackForPathname("/ko/"), "guides");
  assert.equal(trackForPathname("/why-zwire/"), "guides");
  assert.equal(trackForPathname("/ko/getting-started/"), "guides");
  assert.equal(trackForPathname("/guides/optimistic-tx/"), "guides");

  // TypeScript
  assert.equal(trackForPathname("/typescript/core/"), "ts");
  assert.equal(trackForPathname("/typescript/react/"), "ts");
  assert.equal(trackForPathname("/ko/typescript/vue/"), "ts");
  assert.equal(trackForPathname("/reference/ts-core/"), "ts");
  assert.equal(trackForPathname("/reference/ts-extensions/"), "ts");
  assert.equal(trackForPathname("/reference/ts-adapters/"), "ts");
  assert.equal(trackForPathname("/architecture/adr-002/"), "ts");
  assert.equal(trackForPathname("/examples/adapter-orders/"), "ts");

  // Rust
  assert.equal(trackForPathname("/rust/overview/"), "rust");
  assert.equal(trackForPathname("/rust/wasm-bridge/"), "rust");
  assert.equal(trackForPathname("/ko/rust/core/"), "rust");
  assert.equal(trackForPathname("/reference/rust/"), "rust");
  assert.equal(trackForPathname("/architecture/rust-guidelines/"), "rust");
  assert.equal(trackForPathname("/examples/rust-ts-sync/"), "rust");
  assert.equal(trackForPathname("/examples/wasm-orderbook/"), "rust");

  // Protocol & Architecture
  assert.equal(trackForPathname("/protocol/specification/"), "protocol");
  assert.equal(trackForPathname("/reference/conformance/"), "protocol");
  assert.equal(trackForPathname("/architecture/overview/"), "protocol");
  assert.equal(trackForPathname("/architecture/benchmarks/"), "protocol");
  assert.equal(trackForPathname("/architecture/adr-001/"), "protocol");
  assert.equal(trackForPathname("/architecture/adr-003/"), "protocol");
  assert.equal(trackForPathname("/ko/architecture/adr-001/"), "protocol");
  assert.equal(trackForPathname("/project/contributing/"), "protocol");
  assert.equal(trackForPathname("/hosting/"), "protocol");
});

test("trackHref respects Korean translated entry points when available", () => {
  assert.equal(trackHref("guides"), "/why-zwire/");
  assert.equal(trackHref("guides", "ko"), "/ko/why-zwire/");
  assert.equal(trackHref("ts"), "/typescript/core/");
  assert.equal(trackHref("ts", "ko"), "/ko/typescript/core/");
  assert.equal(trackHref("rust"), "/rust/overview/");
  assert.equal(trackHref("rust", "ko"), "/ko/rust/overview/");
  assert.equal(trackHref("protocol"), "/protocol/specification/");
  assert.equal(trackHref("protocol", "ko"), "/ko/protocol/specification/");
});

test("trackAccentCss emits distinct ecosystem accents for TypeScript and Rust", () => {
  const tsCss = trackAccentCss("ts");
  const rustCss = trackAccentCss("rust");
  const protocolCss = trackAccentCss("protocol");
  assert.ok(tsCss.includes("#3b82f6"), "TS track should use blue accent");
  assert.ok(rustCss.includes("#ea580c"), "Rust track should use orange accent");
  assert.ok(protocolCss.includes("#10b981"), "Protocol track should use emerald accent");
  assert.notEqual(tsCss, rustCss);
});
