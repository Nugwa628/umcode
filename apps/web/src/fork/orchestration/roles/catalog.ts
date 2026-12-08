/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
export const ROLE_GLYPH_KEYS = [
  "hammer",
  "pencil-ruler",
  "scan-eye",
  "brain-circuit",
  "file-search",
  "telescope",
  "flask-conical",
  "users-round",
  "bot",
  "wrench",
  "shield-check",
  "book-open",
  "bug",
  "rocket",
  "palette",
  "database",
  "terminal",
] as const;
export type RoleGlyphKey = (typeof ROLE_GLYPH_KEYS)[number];

export const ROLE_TINT_KEYS = [
  "blue",
  "violet",
  "amber",
  "indigo",
  "orange",
  "cyan",
  "emerald",
  "slate",
  "rose",
  "lime",
] as const;
export type RoleTintKey = (typeof ROLE_TINT_KEYS)[number];

export type RoleKind = "core" | "preset" | "custom";

export interface RoleView {
  readonly slug: string;
  readonly label: string;
  readonly kind: RoleKind;
  readonly glyph: RoleGlyphKey;
  readonly tint: RoleTintKey;
}

export interface CatalogRole extends RoleView {
  readonly base: string | null;
  readonly upstreamRole: "implementation" | "research" | "review" | "design" | "test" | "general";
  readonly canDelegate: boolean;
  readonly batchCompletions: boolean;
  readonly ownedBy: string | null;
}

export const ROLE_CATALOG: ReadonlyArray<CatalogRole> = [
  {
    slug: "implementer",
    label: "Implementer",
    kind: "core",
    base: null,
    upstreamRole: "implementation",
    glyph: "hammer",
    tint: "blue",
    canDelegate: false,
    batchCompletions: false,
    ownedBy: null,
  },
  {
    slug: "speccer",
    label: "Speccer",
    kind: "core",
    base: null,
    upstreamRole: "design",
    glyph: "pencil-ruler",
    tint: "violet",
    canDelegate: false,
    batchCompletions: false,
    ownedBy: null,
  },
  {
    slug: "reviewer",
    label: "Reviewer",
    kind: "core",
    base: null,
    upstreamRole: "review",
    glyph: "scan-eye",
    tint: "amber",
    canDelegate: false,
    batchCompletions: false,
    ownedBy: null,
  },
  {
    slug: "high-reasoning-implementer",
    label: "High-Reasoning Implementer",
    kind: "preset",
    base: "implementer",
    upstreamRole: "implementation",
    glyph: "brain-circuit",
    tint: "indigo",
    canDelegate: false,
    batchCompletions: false,
    ownedBy: null,
  },
  {
    slug: "spec-reviewer",
    label: "Spec Reviewer",
    kind: "preset",
    base: "reviewer",
    upstreamRole: "review",
    glyph: "file-search",
    tint: "orange",
    canDelegate: false,
    batchCompletions: false,
    ownedBy: null,
  },
  {
    slug: "researcher",
    label: "Researcher",
    kind: "preset",
    base: "speccer",
    upstreamRole: "research",
    glyph: "telescope",
    tint: "cyan",
    canDelegate: false,
    batchCompletions: false,
    ownedBy: null,
  },
  {
    slug: "tester",
    label: "Tester",
    kind: "preset",
    base: "implementer",
    upstreamRole: "test",
    glyph: "flask-conical",
    tint: "emerald",
    canDelegate: false,
    batchCompletions: false,
    ownedBy: null,
  },
  {
    slug: "lead",
    label: "Lead",
    kind: "preset",
    base: "speccer",
    upstreamRole: "general",
    glyph: "users-round",
    tint: "slate",
    canDelegate: true,
    batchCompletions: false,
    ownedBy: null,
  },
  {
    slug: "fanout-orchestrator",
    label: "Fan-out",
    kind: "preset",
    base: "speccer",
    upstreamRole: "general",
    glyph: "rocket",
    tint: "rose",
    canDelegate: true,
    batchCompletions: true,
    ownedBy: null,
  },
  {
    slug: "mechanical-implementer",
    label: "Fan-out Worker",
    kind: "preset",
    base: "implementer",
    upstreamRole: "implementation",
    glyph: "wrench",
    tint: "rose",
    canDelegate: false,
    batchCompletions: false,
    ownedBy: "fanout-orchestrator",
  },
];

export const CATALOG_VERSION = 1;

export const UNASSIGNED_ROLE = { label: "Agent", glyph: "bot", tint: "slate" } as const;
