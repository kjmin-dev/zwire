// Documentation track registry separating TypeScript, Rust, Core & Guides, and Protocol & Arch.
// Used by the sidebar track switcher, route middleware (sidebar + pagination scoping), page
// eyebrow badges, and zero-FOUC per-track CSS accent theming.

import { normalizePath, stripLocalePrefix } from "./seo.ts";

export type TrackId = "guides" | "ts" | "rust" | "protocol";

export interface TrackMeta {
  readonly id: TrackId;
  readonly label: { readonly en: string; readonly ko: string };
  readonly badge: string;
  readonly eyebrow: { readonly en: string; readonly ko: string };
  readonly href: string;
  readonly koHref?: string;
}

export const TRACKS: readonly TrackMeta[] = [
  {
    id: "guides",
    label: { en: "Core & Guides", ko: "코어 & 가이드" },
    badge: "TS + Rust",
    eyebrow: { en: "Core & Guides · TS + Rust", ko: "코어 & 가이드 · TS + Rust" },
    href: "/why-zwire/",
    koHref: "/ko/why-zwire/",
  },
  {
    id: "ts",
    label: { en: "TypeScript", ko: "TypeScript" },
    badge: "npm",
    eyebrow: { en: "TypeScript · @zwire/* · npm", ko: "TypeScript · @zwire/* · npm" },
    href: "/typescript/core/",
    koHref: "/ko/typescript/core/",
  },
  {
    id: "rust",
    label: { en: "Rust", ko: "Rust" },
    badge: "crates.io",
    eyebrow: { en: "Rust · zwire · crates.io · #![no_std]", ko: "Rust · zwire · crates.io · #![no_std]" },
    href: "/rust/overview/",
    koHref: "/ko/rust/overview/",
  },
  {
    id: "protocol",
    label: { en: "Protocol & Arch", ko: "프로토콜 & 아키텍처" },
    badge: "RFC-8259",
    eyebrow: { en: "Wire Protocol & Architecture", ko: "와이어 프로토콜 & 아키텍처" },
    href: "/protocol/specification/",
    koHref: "/ko/protocol/specification/",
  },
] as const;

export function getTrackMeta(id: TrackId): TrackMeta {
  const found = TRACKS.find((t) => t.id === id);
  return found ?? TRACKS[0]!;
}

/** Deterministically maps any documentation URL pathname (English or `/ko/`) to its track. */
export function trackForPathname(pathname: string): TrackId {
  const normalized = normalizePath(pathname);
  const path = normalized === "/ko/" || normalized.startsWith("/ko/")
    ? stripLocalePrefix(normalized, "ko")
    : normalized;

  if (
    path.startsWith("/typescript/") ||
    path.startsWith("/reference/ts-") ||
    path === "/architecture/adr-002/" ||
    path === "/examples/adapter-orders/"
  ) {
    return "ts";
  }

  if (
    path.startsWith("/rust/") ||
    path === "/reference/rust/" ||
    path === "/architecture/rust-guidelines/" ||
    path === "/examples/rust-ts-sync/" ||
    path === "/examples/wasm-orderbook/"
  ) {
    return "rust";
  }

  if (
    path.startsWith("/protocol/") ||
    path === "/reference/conformance/" ||
    path === "/architecture/overview/" ||
    path === "/architecture/benchmarks/" ||
    path === "/architecture/adr-001/" ||
    path === "/architecture/adr-003/" ||
    path.startsWith("/project/") ||
    path === "/hosting/"
  ) {
    return "protocol";
  }

  return "guides";
}

/** Resolves the locale-appropriate entry URL for a track switcher button. */
export function trackHref(id: TrackId, locale?: string): string {
  const meta = getTrackMeta(id);
  if (locale === "ko" && meta.koHref) return meta.koHref;
  return meta.href;
}

const TRACK_PALETTES: Record<
  TrackId,
  {
    dark: { low: string; base: string; high: string; bg: string };
    light: { low: string; base: string; high: string; bg: string };
  }
> = {
  guides: {
    dark: { low: "#082f49", base: "#06b6d4", high: "#67e8f9", bg: "rgba(6, 182, 212, 0.14)" },
    light: { low: "#cffafe", base: "#0e7490", high: "#155e75", bg: "rgba(14, 116, 144, 0.10)" },
  },
  ts: {
    dark: { low: "#0c2340", base: "#3b82f6", high: "#7dd3fc", bg: "rgba(59, 130, 246, 0.16)" },
    light: { low: "#dbeafe", base: "#1d4ed8", high: "#1e40af", bg: "rgba(29, 78, 216, 0.10)" },
  },
  rust: {
    dark: { low: "#3b1808", base: "#ea580c", high: "#fdba74", bg: "rgba(234, 88, 12, 0.16)" },
    light: { low: "#ffedd5", base: "#c2410c", high: "#9a3412", bg: "rgba(194, 65, 12, 0.10)" },
  },
  protocol: {
    dark: { low: "#062e23", base: "#10b981", high: "#6ee7b7", bg: "rgba(16, 185, 129, 0.15)" },
    light: { low: "#d1fae5", base: "#047857", high: "#065f46", bg: "rgba(4, 120, 87, 0.10)" },
  },
};

/** Zero-JS per-page CSS custom properties matching the active track's ecosystem accent. */
export function trackAccentCss(track: TrackId): string {
  const { dark, light } = TRACK_PALETTES[track];
  return [
    `:root { --sl-color-accent-low: ${dark.low}; --sl-color-accent: ${dark.base}; --sl-color-accent-high: ${dark.high}; --zw-track-accent: ${dark.high}; --zw-track-border: ${dark.base}; --zw-track-bg: ${dark.bg}; }`,
    `:root[data-theme="light"] { --sl-color-accent-low: ${light.low}; --sl-color-accent: ${light.base}; --sl-color-accent-high: ${light.high}; --zw-track-accent: ${light.base}; --zw-track-border: ${light.base}; --zw-track-bg: ${light.bg}; }`,
  ].join("\n");
}
