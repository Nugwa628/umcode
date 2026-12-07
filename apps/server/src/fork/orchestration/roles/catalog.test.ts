import { describe, expect, it } from "@effect/vitest";

import type { RoleGuidelineRow } from "../store.ts";
import { DEFAULT_ROLE_GUIDELINES, defaultRoleGuideline, ROLE_CATALOG } from "./catalog.ts";
import { checkGuidelineText, GUIDELINES_MAX_BYTES, renderRoleGuidelines } from "./guidelines.ts";

const seededRows: ReadonlyArray<RoleGuidelineRow> = Object.entries(DEFAULT_ROLE_GUIDELINES).map(
  ([slug, text]) => ({
    layer: "global",
    slug,
    text,
    revision: 1,
    updatedAt: "2026-12-05T00:00:00.000Z",
  }),
);

describe("DEFAULT_ROLE_GUIDELINES", () => {
  it("names only the wildcard and catalog roles", () => {
    const known = new Set(["*", ...ROLE_CATALOG.map((role) => role.slug)]);
    expect(Object.keys(DEFAULT_ROLE_GUIDELINES).filter((slug) => !known.has(slug))).toEqual([]);
    expect(Object.keys(DEFAULT_ROLE_GUIDELINES).toSorted()).toEqual(
      [
        "*",
        "fanout-orchestrator",
        "implementer",
        "lead",
        "mechanical-implementer",
        "researcher",
        "reviewer",
        "speccer",
        "tester",
      ].toSorted(),
    );
  });

  it("holds only text the guideline check accepts unchanged", () => {
    for (const [slug, text] of Object.entries(DEFAULT_ROLE_GUIDELINES)) {
      expect(checkGuidelineText(text), slug).toEqual({ ok: true, text });
    }
  });

  it("never mentions retired tools or wording", () => {
    for (const [slug, text] of Object.entries(DEFAULT_ROLE_GUIDELINES)) {
      for (const banned of ["t3_thread_send", "t3_orch_question ask_parent", "open fronts"]) {
        expect(text.includes(banned), `${slug} contains ${banned}`).toBe(false);
      }
    }
  });

  it("looks a default up by own key only", () => {
    expect(defaultRoleGuideline("toString")).toBeNull();
    expect(defaultRoleGuideline("spec-reviewer")).toBeNull();
    expect(defaultRoleGuideline("lead")).toBe(DEFAULT_ROLE_GUIDELINES["lead"]);
    expect(defaultRoleGuideline("fanout-orchestrator")).toBe(
      DEFAULT_ROLE_GUIDELINES["fanout-orchestrator"],
    );
    expect(defaultRoleGuideline("mechanical-implementer")).toBe(
      DEFAULT_ROLE_GUIDELINES["mechanical-implementer"],
    );
  });

  it("enables batchCompletions only on fanout-orchestrator in the catalog", () => {
    expect(ROLE_CATALOG.filter((role) => role.batchCompletions).map((role) => role.slug)).toEqual([
      "fanout-orchestrator",
    ]);
    expect(ROLE_CATALOG.filter((role) => role.canDelegate).map((role) => role.slug)).toEqual([
      "lead",
      "fanout-orchestrator",
    ]);
  });

  it("renders for every catalog role without dropping or truncating a section", () => {
    for (const role of ROLE_CATALOG) {
      const out = renderRoleGuidelines({
        role: { slug: role.slug, base: role.base },
        rows: seededRows,
        repo: [],
      });
      const statuses = out.sections.map((section) => section.status);
      expect(statuses, role.slug).not.toContain("dropped");
      expect(statuses, role.slug).not.toContain("truncated");
      expect(statuses, role.slug).not.toContain("duplicate");
      expect(out.bytes, role.slug).toBeLessThan(GUIDELINES_MAX_BYTES / 2);
    }
  });
});
