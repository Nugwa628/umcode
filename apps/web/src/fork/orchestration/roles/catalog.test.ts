import { describe, expect, it } from "vite-plus/test";

import {
  CATALOG_VERSION,
  ROLE_CATALOG,
  ROLE_GLYPH_KEYS,
  ROLE_TINT_KEYS,
  UNASSIGNED_ROLE,
} from "./catalog";
import { ROLE_GLYPH_ICON, ROLE_TINT_COLOR } from "./RoleGlyph";

const server = Object.values(
  import.meta.glob<typeof import("./catalog")>(
    "../../../../../server/src/fork/orchestration/roles/catalog.ts",
    { eager: true },
  ),
)[0]!;

// SPEC H §3.13, slug / label / kind / base / upstream role / glyph / tint / batchCompletions
const SPEC_TABLE = [
  ["implementer", "Implementer", "core", null, "implementation", "hammer", "blue", false],
  ["speccer", "Speccer", "core", null, "design", "pencil-ruler", "violet", false],
  ["reviewer", "Reviewer", "core", null, "review", "scan-eye", "amber", false],
  [
    "high-reasoning-implementer",
    "High-Reasoning Implementer",
    "preset",
    "implementer",
    "implementation",
    "brain-circuit",
    "indigo",
    false,
  ],
  [
    "spec-reviewer",
    "Spec Reviewer",
    "preset",
    "reviewer",
    "review",
    "file-search",
    "orange",
    false,
  ],
  ["researcher", "Researcher", "preset", "speccer", "research", "telescope", "cyan", false],
  ["tester", "Tester", "preset", "implementer", "test", "flask-conical", "emerald", false],
  ["lead", "Lead", "preset", "speccer", "general", "users-round", "slate", false],
  [
    "fanout-orchestrator",
    "Fan-out Orchestrator",
    "preset",
    "speccer",
    "general",
    "rocket",
    "rose",
    true,
  ],
  [
    "mechanical-implementer",
    "Mechanical Implementer",
    "preset",
    "implementer",
    "implementation",
    "wrench",
    "lime",
    false,
  ],
] as const;

describe("role catalog", () => {
  it("is the spec's three core roles and seven presets", () => {
    expect(
      ROLE_CATALOG.map((r) => [
        r.slug,
        r.label,
        r.kind,
        r.base,
        r.upstreamRole,
        r.glyph,
        r.tint,
        r.batchCompletions,
      ]),
    ).toEqual(SPEC_TABLE.map((row) => [...row]));
  });

  it("mirrors the server's catalog exactly", () => {
    expect(ROLE_CATALOG).toEqual(server.ROLE_CATALOG);
    expect(ROLE_GLYPH_KEYS).toEqual(server.ROLE_GLYPH_KEYS);
    expect(ROLE_TINT_KEYS).toEqual(server.ROLE_TINT_KEYS);
    expect(CATALOG_VERSION).toBe(server.CATALOG_VERSION);
    expect(UNASSIGNED_ROLE).toEqual(server.UNASSIGNED_ROLE);
  });

  it("draws every glyph key from a static icon and every tint key from a static custom property", () => {
    expect(Object.keys(ROLE_GLYPH_ICON).toSorted()).toEqual([...ROLE_GLYPH_KEYS].toSorted());
    expect(Object.keys(ROLE_TINT_COLOR).toSorted()).toEqual([...ROLE_TINT_KEYS].toSorted());
    for (const key of ROLE_TINT_KEYS) {
      expect(ROLE_TINT_COLOR[key]).toBe(`var(--umcode-role-${key})`);
    }
  });

  it("gives every catalog role a glyph and tint from the closed sets", () => {
    for (const role of ROLE_CATALOG) {
      expect(ROLE_GLYPH_KEYS).toContain(role.glyph);
      expect(ROLE_TINT_KEYS).toContain(role.tint);
    }
  });
});
