import {
  GUIDELINES_V1,
  GUIDELINES_V18,
  GUIDELINES_V21,
  GUIDELINES_V22,
  GUIDELINES_V23,
} from "./shippedDefaults.ts";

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

export type UpstreamRole = "implementation" | "research" | "review" | "design" | "test" | "general";
export type CoreRoleSlug = "implementer" | "speccer" | "reviewer";

export interface CatalogRole {
  readonly slug: string;
  readonly label: string;
  readonly kind: "core" | "preset";
  readonly base: CoreRoleSlug | null;
  readonly upstreamRole: UpstreamRole;
  readonly glyph: RoleGlyphKey;
  readonly tint: RoleTintKey;
  readonly canDelegate: boolean;
  readonly batchCompletions: boolean;
  readonly ownedBy: string | null;
}

export const CATALOG_VERSION = 1;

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

export const UNASSIGNED_ROLE = { label: "Agent", glyph: "bot", tint: "slate" } as const;

/** `general` maps to no role: `lead` is only ever chosen explicitly. */
export const UPSTREAM_ROLE_MAP: Readonly<Record<UpstreamRole, string | null>> = {
  implementation: "implementer",
  design: "speccer",
  review: "reviewer",
  research: "researcher",
  test: "tester",
  general: null,
};

export interface RoleView {
  readonly slug: string;
  readonly label: string;
  readonly kind: "core" | "preset" | "custom";
  readonly glyph: RoleGlyphKey;
  readonly tint: RoleTintKey;
}

export const roleViews = (): ReadonlyArray<RoleView> =>
  ROLE_CATALOG.map(({ slug, label, kind, glyph, tint }) => ({ slug, label, kind, glyph, tint }));

export const roleView = (slug: string | null): RoleView | null =>
  slug === null ? null : (roleViews().find((role) => role.slug === slug) ?? null);

export const roleSlugFromUpstream = (role: UpstreamRole | undefined): string | null =>
  role === undefined ? null : UPSTREAM_ROLE_MAP[role];

export const ROLE_HINTS: Readonly<Record<string, string>> = {
  implementer: "edits needing judgment",
  "high-reasoning-implementer": "hard: architecture, concurrency, migrations",
  "fanout-orchestrator": "mechanical recipe edits, any size; batches workers",
  lead: "owns one multi-part feature",
  speccer: "designs and slices a plan",
  reviewer: "reviews a diff",
  "spec-reviewer": "reviews a plan",
  researcher: "read-only research",
  tester: "writes and runs tests",
  "mechanical-implementer": "your worker part: one recipe lane",
};

/** Built-in guideline text seeded at global scope; owners edit, clear or reset it like any row. */
export const DEFAULT_ROLE_GUIDELINES: Readonly<Record<string, string>> = {
  ...GUIDELINES_V1,
  ...GUIDELINES_V18,
  ...GUIDELINES_V21,
  ...GUIDELINES_V22,
  ...GUIDELINES_V23,
};

export const defaultRoleGuideline = (slug: string): string | null =>
  Object.hasOwn(DEFAULT_ROLE_GUIDELINES, slug) ? DEFAULT_ROLE_GUIDELINES[slug]! : null;
