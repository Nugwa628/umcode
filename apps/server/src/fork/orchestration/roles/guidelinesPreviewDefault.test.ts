// @effect-diagnostics nodeBuiltinImport:off -- resolves this repo's committed .umcode/roles files.
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { layerMemory } from "../store.ts";
import { layerMemoryBare } from "../testkit.ts";
import { DEFAULT_ROLE_GUIDELINES, ROLE_CATALOG } from "./catalog.ts";
import { GUIDELINES_MAX_BYTES, roleGuidelinesPreview } from "./guidelines.ts";

const REPO_ROOT = NodePath.resolve(NodeURL.fileURLToPath(import.meta.url), "../../../../../../..");
const REPO_ROLE_FILES = ["implementer", "reviewer", "speccer", "lead"] as const;

describe("roleGuidelinesPreview defaultText", () => {
  it.effect("returns the exact built-in text for the wildcard and every seeded role", () =>
    Effect.gen(function* () {
      const seeded = Object.keys(DEFAULT_ROLE_GUIDELINES);
      expect(seeded).toEqual(expect.arrayContaining(["*", "lead", "implementer"]));
      for (const slug of seeded) {
        const base =
          slug === "*" ? null : (ROLE_CATALOG.find((r) => r.slug === slug)?.base ?? null);
        const preview = yield* roleGuidelinesPreview({
          root: null,
          cwd: null,
          role: { slug, base },
        });
        expect(preview.defaultText).toBe(DEFAULT_ROLE_GUIDELINES[slug]);
      }
    }).pipe(Effect.provide(layerMemoryBare)),
  );

  it.effect("returns null for a role without a built-in default and for custom slugs", () =>
    Effect.gen(function* () {
      for (const role of [
        { slug: "spec-reviewer", base: "reviewer" },
        { slug: "docs-writer", base: null },
        { slug: "toString", base: null },
      ]) {
        const preview = yield* roleGuidelinesPreview({ root: null, cwd: null, role });
        expect(preview.defaultText).toBeNull();
      }
    }).pipe(Effect.provide(layerMemoryBare)),
  );
});

describe("seeded defaults with this repo's committed .umcode/roles files", () => {
  it.effect("renders every catalog role with every section ok and well inside the budget", () =>
    Effect.gen(function* () {
      expect(REPO_ROLE_FILES.length).toBe(4);
      let widest = 0;
      for (const { slug, base } of ROLE_CATALOG) {
        const preview = yield* roleGuidelinesPreview({
          root: null,
          cwd: REPO_ROOT,
          role: { slug, base },
        });
        const expectedRepo = new Set([slug, ...(base === null ? [] : [base])]);
        const repoOk = preview.sections.filter(
          (section) => section.layer === "repo" && section.status === "ok",
        );
        for (const section of preview.sections) {
          expect(["dropped", "truncated", "duplicate"]).not.toContain(section.status);
        }
        for (const target of expectedRepo) {
          const section = preview.sections.find(
            (candidate) => candidate.layer === "repo" && candidate.applies === target,
          );
          const committed = (REPO_ROLE_FILES as ReadonlyArray<string>).includes(target);
          expect(section?.status, `${slug}: repo:${target}`).toBe(committed ? "ok" : "missing");
        }
        expect(repoOk.every((section) => expectedRepo.has(section.applies))).toBe(true);
        expect(preview.rendered).not.toBe("");
        expect(preview.bytes).toBeLessThanOrEqual(Math.floor(GUIDELINES_MAX_BYTES * 0.65));
        widest = Math.max(widest, preview.bytes);
      }
      expect(widest).toBeGreaterThan(0);
    }).pipe(Effect.provide(layerMemory)),
  );
});
