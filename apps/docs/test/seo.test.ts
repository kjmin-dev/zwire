import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "node:test";
import {
  applyRouteSeo,
  entryIdToPath,
  HOME_TITLE,
  type HeadEntry,
  isDemoPathname,
  jsonLdForPage,
  OG_IMAGE_PATH,
  pruneSitemapXml,
  robotsTxt,
  shouldExcludeFromSitemap,
  stripLocalePrefix,
  translatedKoPaths,
} from "../scripts/seo.ts";

const site = new URL("https://zwire.studiocyf.app");
const translatedKo = new Set([
  "/ko/",
  "/ko/getting-started/",
  "/ko/why-zwire/",
  "/ko/architecture/adr-001/",
]);

function sampleHead(pathname: string, lang: string): HeadEntry[] {
  const url = new URL(pathname, site).href;
  const enPath = lang === "ko" ? stripLocalePrefix(pathname, "ko") : pathname;
  const koPath = enPath === "/" ? "/ko/" : `/ko${enPath}`;
  return [
    { tag: "title", content: "Page | zwire" },
    { tag: "link", attrs: { rel: "canonical", href: url } },
    {
      tag: "link",
      attrs: { rel: "alternate", hreflang: "en", href: new URL(enPath, site).href },
    },
    {
      tag: "link",
      attrs: { rel: "alternate", hreflang: "ko", href: new URL(koPath, site).href },
    },
    {
      tag: "link",
      attrs: { rel: "alternate", hreflang: "x-default", href: new URL(enPath, site).href },
    },
    { tag: "meta", attrs: { property: "og:title", content: "Page" } },
    { tag: "meta", attrs: { property: "og:type", content: "article" } },
    { tag: "meta", attrs: { property: "og:url", content: url } },
    { tag: "meta", attrs: { property: "og:locale", content: lang } },
  ];
}

test("robotsTxt advertises the configured sitemap origin without blocking demo iframes", () => {
  const text = robotsTxt(site);
  assert.equal(
    text,
    "User-agent: *\nAllow: /\n\nSitemap: https://zwire.studiocyf.app/sitemap-index.xml\n",
  );
  assert.ok(!text.includes("Disallow: /demo"));
});

test("pathname helpers classify demos, locales, and entry ids consistently", () => {
  assert.equal(isDemoPathname("/demo/optimistic-rebase/"), true);
  assert.equal(isDemoPathname("/guides/optimistic-tx/"), false);
  assert.equal(stripLocalePrefix("/ko/", "ko"), "/");
  assert.equal(stripLocalePrefix("/ko/guides/optimistic-tx/", "ko"), "/guides/optimistic-tx/");
  assert.equal(entryIdToPath("index.mdx"), "/");
  assert.equal(entryIdToPath("ko/index.mdx"), "/ko/");
  assert.equal(entryIdToPath("ko/architecture/adr-001.md"), "/ko/architecture/adr-001/");
  assert.equal(shouldExcludeFromSitemap("/demo/optimistic-rebase/", translatedKo), true);
  assert.equal(shouldExcludeFromSitemap("/ko/guides/optimistic-tx/", translatedKo), true);
  assert.equal(shouldExcludeFromSitemap("/ko/", translatedKo), false);
  assert.equal(shouldExcludeFromSitemap("/ko/architecture/adr-001/", translatedKo), false);
  assert.equal(shouldExcludeFromSitemap("/guides/optimistic-tx/", translatedKo), false);
});

test("pruneSitemapXml drops demo pages, untranslated ko fallbacks, and dangling hreflang links", () => {
  const input = [
    '<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" xmlns:xhtml="http://www.w3.org/1999/xhtml">',
    '<url><loc>https://zwire.studiocyf.app/</loc><xhtml:link rel="alternate" hreflang="en" href="https://zwire.studiocyf.app/"/><xhtml:link rel="alternate" hreflang="ko" href="https://zwire.studiocyf.app/ko/"/></url>',
    '<url><loc>https://zwire.studiocyf.app/ko/</loc><xhtml:link rel="alternate" hreflang="en" href="https://zwire.studiocyf.app/"/><xhtml:link rel="alternate" hreflang="ko" href="https://zwire.studiocyf.app/ko/"/></url>',
    '<url><loc>https://zwire.studiocyf.app/guides/optimistic-tx/</loc><xhtml:link rel="alternate" hreflang="en" href="https://zwire.studiocyf.app/guides/optimistic-tx/"/><xhtml:link rel="alternate" hreflang="ko" href="https://zwire.studiocyf.app/ko/guides/optimistic-tx/"/></url>',
    '<url><loc>https://zwire.studiocyf.app/ko/guides/optimistic-tx/</loc><xhtml:link rel="alternate" hreflang="en" href="https://zwire.studiocyf.app/guides/optimistic-tx/"/><xhtml:link rel="alternate" hreflang="ko" href="https://zwire.studiocyf.app/ko/guides/optimistic-tx/"/></url>',
    "<url><loc>https://zwire.studiocyf.app/demo/optimistic-rebase/</loc></url>",
    "</urlset>",
  ].join("");

  const { xml, removedUrls, removedAlternates } = pruneSitemapXml(input, translatedKo);
  assert.equal(removedUrls, 2);
  assert.equal(removedAlternates, 2);
  assert.ok(xml.includes("<loc>https://zwire.studiocyf.app/</loc>"));
  assert.ok(xml.includes('href="https://zwire.studiocyf.app/ko/"'));
  assert.ok(xml.includes("<loc>https://zwire.studiocyf.app/guides/optimistic-tx/</loc></url>"));
  assert.ok(!xml.includes("/ko/guides/optimistic-tx/"));
  assert.ok(!xml.includes("/demo/optimistic-rebase/"));
});

test("applyRouteSeo enriches homepage metadata and JSON-LD while preserving valid hreflang", () => {
  const head = sampleHead("/", "en");
  applyRouteSeo(head, {
    pathname: "/",
    site,
    title: "zwire",
    description: "Zero-global reactive engine.",
    lang: "en",
    isHome: true,
    isFallback: false,
    translatedKo,
    version: "0.4.0",
  });

  assert.equal(head.find((e) => e.tag === "title")?.content, HOME_TITLE.en);
  assert.equal(
    head.find((e) => e.tag === "meta" && e.attrs?.property === "og:type")?.attrs?.content,
    "website",
  );
  assert.equal(head.filter((e) => e.tag === "link" && e.attrs?.hreflang).length, 3);

  const ldTag = head.find((e) => e.tag === "script" && e.attrs?.type === "application/ld+json");
  assert.ok(ldTag?.content);
  const parsed = JSON.parse(ldTag.content) as { "@graph": Record<string, unknown>[] };
  assert.equal(parsed["@graph"][0]?.["@type"], "WebSite");
  assert.deepEqual(parsed["@graph"][1]?.["@type"], ["SoftwareApplication", "SoftwareSourceCode"]);
  assert.equal(parsed["@graph"][1]?.softwareVersion, "0.4.0");
  assert.equal(parsed["@graph"][1]?.image, `https://zwire.studiocyf.app${OG_IMAGE_PATH}`);
});

test("applyRouteSeo marks untranslated ko fallbacks noindex with English canonical", () => {
  const head = sampleHead("/ko/guides/optimistic-tx/", "ko");
  applyRouteSeo(head, {
    pathname: "/ko/guides/optimistic-tx/",
    site,
    title: "Optimistic Layers & STM Drafts",
    description: "Optimistic layers.",
    lang: "ko",
    locale: "ko",
    isHome: false,
    isFallback: true,
    translatedKo,
    version: "0.4.0",
  });

  assert.equal(
    head.find((e) => e.tag === "meta" && e.attrs?.name === "robots")?.attrs?.content,
    "noindex, follow",
  );
  assert.equal(
    head.find((e) => e.tag === "link" && e.attrs?.rel === "canonical")?.attrs?.href,
    "https://zwire.studiocyf.app/guides/optimistic-tx/",
  );
  assert.equal(head.filter((e) => e.tag === "link" && e.attrs?.hreflang).length, 0);
  assert.equal(
    head.some((e) => e.tag === "script" && e.attrs?.type === "application/ld+json"),
    false,
  );
});

test("jsonLdForPage emits TechArticle and BreadcrumbList for inner pages", () => {
  const doc = jsonLdForPage({
    pathname: "/typescript/react/",
    site,
    title: "@zwire/react",
    description: "React adapter.",
    lang: "en",
    isHome: false,
  }) as {
    "@graph": [
      { "@type": string; headline: string },
      { "@type": string; itemListElement: { position: number; name: string; item: string }[] },
    ];
  };
  assert.equal(doc["@graph"][0]["@type"], "TechArticle");
  assert.deepEqual(doc["@graph"][1].itemListElement, [
    { "@type": "ListItem", position: 1, name: "Home", item: "https://zwire.studiocyf.app/" },
    {
      "@type": "ListItem",
      position: 2,
      name: "TypeScript",
      item: "https://zwire.studiocyf.app/typescript/core/",
    },
    {
      "@type": "ListItem",
      position: 3,
      name: "@zwire/react",
      item: "https://zwire.studiocyf.app/typescript/react/",
    },
  ]);
});

test("translatedKoPaths discovers real Korean pages including guides, tracks, and ADR-001", async () => {
  const paths = await translatedKoPaths(join(import.meta.dirname, "../src/content/docs"));
  assert.equal(paths.has("/ko/"), true);
  assert.equal(paths.has("/ko/getting-started/"), true);
  assert.equal(paths.has("/ko/why-zwire/"), true);
  assert.equal(paths.has("/ko/architecture/adr-001/"), true);
  assert.equal(paths.has("/ko/guides/optimistic-tx/"), true);
  assert.equal(paths.has("/ko/guides/server-and-edge-sync/"), true);
  assert.equal(paths.has("/ko/typescript/core/"), true);
  assert.equal(paths.has("/ko/rust/overview/"), true);
  assert.equal(paths.has("/ko/protocol/specification/"), true);
  assert.equal(paths.has("/ko/project/releasing/"), false);
});
