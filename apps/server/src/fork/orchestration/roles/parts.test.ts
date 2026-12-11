import { describe, expect, it } from "@effect/vitest";

import { ROLE_CATALOG } from "./catalog.ts";
import { ownedParts, partLaunchRefusal, visibleTo } from "./parts.ts";

const fanout = { slug: "fanout-orchestrator", ownedBy: null };
const worker = { slug: "mechanical-implementer", ownedBy: "fanout-orchestrator" };
const implementer = { slug: "implementer", ownedBy: null };
const lead = { slug: "lead", ownedBy: null };
const roles = [implementer, lead, fanout, worker];

const refusal = (
  callerRoleSlug: string | null,
  target: (typeof roles)[number],
  childDepth = 2,
  maxDepth = 3,
) => partLaunchRefusal({ callerRoleSlug, target, roles, childDepth, maxDepth });

describe("ownedParts", () => {
  it("returns only the roles a slug owns", () => {
    expect(ownedParts(roles, "fanout-orchestrator")).toEqual([worker]);
    expect(ownedParts(roles, "lead")).toEqual([]);
    expect(ownedParts(roles, "unknown")).toEqual([]);
  });

  it("finds the shipped worker part in the catalog", () => {
    expect(ownedParts(ROLE_CATALOG, "fanout-orchestrator").map((role) => role.slug)).toEqual([
      "mechanical-implementer",
    ]);
  });
});

describe("visibleTo", () => {
  it("shows free roles to everyone and a worker part only to its owner", () => {
    expect(roles.filter(visibleTo(null)).map((role) => role.slug)).toEqual([
      "implementer",
      "lead",
      "fanout-orchestrator",
    ]);
    expect(roles.filter(visibleTo("lead")).map((role) => role.slug)).toEqual([
      "implementer",
      "lead",
      "fanout-orchestrator",
    ]);
    expect(roles.filter(visibleTo("fanout-orchestrator")).map((role) => role.slug)).toEqual([
      "implementer",
      "lead",
      "fanout-orchestrator",
      "mechanical-implementer",
    ]);
  });
});

describe("partLaunchRefusal", () => {
  it("refuses a worker part launched by anyone but its owner", () => {
    const expected =
      "`mechanical-implementer` is the worker part of `fanout-orchestrator`; only a fanout-orchestrator launches it. Delegate `fanout-orchestrator` with the recipe, the files (or a search that finds them) and the check; it runs the workers and wakes you once.";
    expect(refusal(null, worker)).toBe(expected);
    expect(refusal("lead", worker)).toBe(expected);
    expect(refusal("mechanical-implementer", worker)).toBe(expected);
  });

  it("lets the owner launch its worker part, even at the depth limit", () => {
    expect(refusal("fanout-orchestrator", worker)).toBeNull();
    expect(refusal("fanout-orchestrator", worker, 3, 3)).toBeNull();
  });

  it("lets a depth-1 fan-out shard into a depth-2 fan-out", () => {
    expect(refusal("fanout-orchestrator", fanout, 2, 3)).toBeNull();
    expect(refusal("fanout-orchestrator", fanout, 2, 4)).toBeNull();
  });

  it("refuses a fan-out launching another fan-out below depth 2", () => {
    const nesting =
      "You are a fan-out; launch lanes as `mechanical-implementer`, not another fan-out.";
    expect(refusal("fanout-orchestrator", fanout, 3, 4)).toBe(nesting);
    expect(refusal("fanout-orchestrator", fanout, 3, 3)).toBe(nesting);
  });

  it("refuses a depth-2 fan-out shard that could not launch its workers", () => {
    expect(refusal("fanout-orchestrator", fanout, 2, 2)).toBe(
      "`fanout-orchestrator` must launch its workers, but a child here is at depth 2 of 2 and cannot delegate. Hand the wave to your parent.",
    );
  });

  it("refuses an owner whose child could not delegate", () => {
    const expected = (depth: number, max: number) =>
      `\`fanout-orchestrator\` must launch its workers, but a child here is at depth ${depth} of ${max} and cannot delegate. Hand the wave to your parent.`;
    expect(refusal("lead", fanout, 3, 3)).toBe(expected(3, 3));
    expect(refusal(null, fanout, 4, 3)).toBe(expected(4, 3));
  });

  it("allows an owner below the depth limit", () => {
    expect(refusal("lead", fanout, 2, 3)).toBeNull();
    expect(refusal(null, fanout, 1, 3)).toBeNull();
  });

  it("allows free roles that own nothing, at any depth", () => {
    expect(refusal(null, implementer)).toBeNull();
    expect(refusal("lead", lead, 3, 3)).toBeNull();
    expect(refusal("fanout-orchestrator", implementer, 3, 3)).toBeNull();
  });
});
