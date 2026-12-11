import { describe, expect, it } from "@effect/vitest";

import type { RoleGuidelineRow } from "../store.ts";
import {
  DEFAULT_ROLE_GUIDELINES,
  defaultRoleGuideline,
  ROLE_CATALOG,
  ROLE_HINTS,
} from "./catalog.ts";
import {
  GUIDELINES_V1,
  GUIDELINES_V18,
  GUIDELINES_V21,
  GUIDELINES_V22,
  GUIDELINES_V23,
} from "./shippedDefaults.ts";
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

describe("fan-out parts", () => {
  it("makes the mechanical implementer the only worker part, owned by the fan-out", () => {
    expect(
      ROLE_CATALOG.filter((role) => role.ownedBy !== null).map((role) => [role.slug, role.ownedBy]),
    ).toEqual([["mechanical-implementer", "fanout-orchestrator"]]);
    expect(ROLE_CATALOG.find((role) => role.slug === "fanout-orchestrator")).toMatchObject({
      label: "Fan-out",
      glyph: "rocket",
      tint: "rose",
      canDelegate: true,
      batchCompletions: true,
      ownedBy: null,
    });
    expect(ROLE_CATALOG.find((role) => role.slug === "mechanical-implementer")).toMatchObject({
      label: "Fan-out Worker",
      glyph: "wrench",
      tint: "rose",
      canDelegate: false,
      batchCompletions: false,
      ownedBy: "fanout-orchestrator",
    });
  });

  it("hints every catalog role and nothing else", () => {
    expect(Object.keys(ROLE_HINTS).toSorted()).toEqual(
      ROLE_CATALOG.map((role) => role.slug).toSorted(),
    );
    for (const [slug, hint] of Object.entries(ROLE_HINTS)) {
      expect(hint.trim().length, slug).toBeGreaterThan(0);
    }
  });

  it("ships the v18, v21, v22 and v23 guidelines over the frozen v1 text", () => {
    expect(DEFAULT_ROLE_GUIDELINES["lead"]).toBe(GUIDELINES_V22.lead);
    expect(DEFAULT_ROLE_GUIDELINES["speccer"]).toBe(GUIDELINES_V22.speccer);
    expect(GUIDELINES_V22.lead.startsWith(`${GUIDELINES_V21.lead}\n`)).toBe(true);
    expect(GUIDELINES_V22.speccer.startsWith(`${GUIDELINES_V21.speccer}\n`)).toBe(true);
    expect(GUIDELINES_V22.lead).toContain("mid-to-large");
    expect(GUIDELINES_V22.lead).toContain("sub-lead");
    expect(GUIDELINES_V22.speccer).toContain("its own `lead`");
    expect(DEFAULT_ROLE_GUIDELINES["reviewer"]).toBe(GUIDELINES_V21.reviewer);
    expect(GUIDELINES_V21.lead.startsWith(`${GUIDELINES_V18.lead}\n`)).toBe(true);
    expect(GUIDELINES_V21.speccer.startsWith(`${GUIDELINES_V18.speccer}\n`)).toBe(true);
    expect(GUIDELINES_V21.reviewer.startsWith(`${GUIDELINES_V1.reviewer}\n`)).toBe(true);
    for (const text of Object.values(GUIDELINES_V21)) {
      expect(text).toContain("3 reviews");
      expect(text).toContain("related");
    }
    expect(DEFAULT_ROLE_GUIDELINES["fanout-orchestrator"]).toBe(
      GUIDELINES_V23["fanout-orchestrator"],
    );
    expect(GUIDELINES_V23["fanout-orchestrator"]).toContain(
      "shard into a few `fanout-orchestrator` children",
    );
    expect(GUIDELINES_V23["fanout-orchestrator"]).toContain("at depth 1");
    expect(GUIDELINES_V23["fanout-orchestrator"]).toContain("not mechanical");
    expect(GUIDELINES_V23["fanout-orchestrator"]).not.toContain("Send every lane");
    expect(GUIDELINES_V18.lead.startsWith(`${GUIDELINES_V1.lead}\n`)).toBe(true);
    expect(GUIDELINES_V18.speccer.startsWith(`${GUIDELINES_V1.speccer}\n`)).toBe(true);
    expect(GUIDELINES_V18.lead).toContain("`fanout-orchestrator`");
    expect(GUIDELINES_V18.speccer).toContain("`mechanical`");
    expect(GUIDELINES_V18["fanout-orchestrator"]).toContain("not mechanical");
    for (const slug of Object.keys(GUIDELINES_V1).filter(
      (key) =>
        !Object.hasOwn(GUIDELINES_V18, key) &&
        !Object.hasOwn(GUIDELINES_V21, key) &&
        !Object.hasOwn(GUIDELINES_V22, key) &&
        !Object.hasOwn(GUIDELINES_V23, key),
    )) {
      expect(DEFAULT_ROLE_GUIDELINES[slug], slug).toBe(
        GUIDELINES_V1[slug as keyof typeof GUIDELINES_V1],
      );
    }
  });
});
