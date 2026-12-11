import type { ProviderOptionDescriptor, ServerProvider } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import type {
  CooldownView,
  GuidelineSection,
  RoleChainEntry,
  RoleConfigView,
  RoleRoute,
} from "../wire";
import {
  applyRoleEdit,
  checkGuidelineDraft,
  defaultEffortOf,
  effortOf,
  entryState,
  guidelinesBadge,
  hasNothingToShow,
  moveEntry,
  parseConcurrency,
  reasoningDescriptor,
  routeDetail,
  routeSummary,
  sectionStatus,
  sectionTarget,
  sharedBadge,
  setEntryEffort,
  sharedStamp,
  showUseDefault,
  splitRoles,
  toggleDisabled,
  validateSlug,
  withEffort,
} from "./rolesLogic";

const entry = (providerInstanceId: string, model = "m", over: object = {}): RoleChainEntry => ({
  providerInstanceId,
  model,
  ...over,
});

const NOW = Date.parse("2026-12-04T12:00:00.000Z");
const nameOf = (id: string) => id.toUpperCase();

describe("validateSlug", () => {
  it("accepts the closed pattern and names the failure", () => {
    expect(validateSlug("", [])).toBeNull();
    expect(validateSlug("docs-writer", [])).toBeNull();
    for (const bad of ["a", "Docs", "1docs", "docs_writer", "x".repeat(41)]) {
      expect(validateSlug(bad, [])).toMatch(/Use 2–40/);
    }
    expect(validateSlug("tester", ["tester"])).toBe("That slug is already used.");
  });
});

describe("splitRoles", () => {
  const make = (slug: string, over: Partial<RoleConfigView> = {}): RoleConfigView => ({
    slug,
    label: slug,
    kind: "preset",
    glyph: "hammer",
    tint: "blue",
    inheritsFrom: null,
    upstreamRole: "general",
    chain: [],
    effectiveChain: [],
    overridden: false,
    rootChain: null,
    rootRevision: 1,
    maxConcurrent: null,
    poolName: null,
    canDelegate: false,
    batchCompletions: false,
    ownedBy: null,
    sortKey: 0,
    revision: 1,
    guidelines: { bytes: 0, sources: [], revision: 0 },
    ...over,
  });
  const slugs = (roles: ReadonlyArray<RoleConfigView>) => roles.map((role) => role.slug);

  it("keeps owned parts out of core and other and groups them under their owner", () => {
    const roles = [
      make("implementer", { kind: "core" }),
      make("mechanical-implementer", { ownedBy: "fanout-orchestrator", sortKey: 2 }),
      make("fanout-orchestrator", { ownedBy: null, sortKey: 5 }),
      make("tester", { sortKey: 1 }),
    ];
    const { core, other, partsOf } = splitRoles(roles);
    expect(slugs(core)).toEqual(["implementer"]);
    expect(slugs(other)).toEqual(["tester", "fanout-orchestrator"]);
    expect([...partsOf.keys()]).toEqual(["fanout-orchestrator"]);
    expect(slugs(partsOf.get("fanout-orchestrator") ?? [])).toEqual(["mechanical-implementer"]);
  });

  it("orders several parts of one owner by sort key", () => {
    const { partsOf } = splitRoles([
      make("owner"),
      make("late", { ownedBy: "owner", sortKey: 9 }),
      make("early", { ownedBy: "owner", sortKey: 3 }),
    ]);
    expect(slugs(partsOf.get("owner") ?? [])).toEqual(["early", "late"]);
  });

  it("leaves partsOf empty when nothing is owned", () => {
    const { core, other, partsOf } = splitRoles([make("a", { kind: "core" }), make("b")]);
    expect(slugs(core)).toEqual(["a"]);
    expect(slugs(other)).toEqual(["b"]);
    expect(partsOf.size).toBe(0);
  });

  it("keeps a part standalone when its owner is missing or itself owned", () => {
    const { other, partsOf } = splitRoles([
      make("orphan", { ownedBy: "ghost", sortKey: 1 }),
      make("middle", { ownedBy: "ghost", sortKey: 2 }),
      make("leaf", { ownedBy: "middle", sortKey: 3 }),
    ]);
    expect(slugs(other)).toEqual(["orphan", "middle", "leaf"]);
    expect(partsOf.size).toBe(0);
  });

  it("only exposes top-level owners to reordering", () => {
    const { other } = splitRoles([
      make("a", { sortKey: 1 }),
      make("part", { ownedBy: "b", sortKey: 2 }),
      make("b", { sortKey: 3 }),
    ]);
    const order = slugs(other);
    expect(order).toEqual(["a", "b"]);
    expect(moveEntry(order, 1, 0)).toEqual(["b", "a"]);
  });
});

describe("parseConcurrency", () => {
  it("treats empty as unlimited and bounds 1 to 64", () => {
    expect(parseConcurrency("")).toEqual({ ok: true, value: null });
    expect(parseConcurrency("64")).toEqual({ ok: true, value: 64 });
    for (const bad of ["0", "65", "1.5", "x"]) expect(parseConcurrency(bad)).toEqual({ ok: false });
  });
});

describe("chain edits", () => {
  const chain = [entry("a"), entry("b"), entry("c")];

  it("moves within bounds and returns the same array when nothing moves", () => {
    expect(moveEntry(chain, 0, 1).map((row) => row.providerInstanceId)).toEqual(["b", "a", "c"]);
    expect(moveEntry(chain, 2, 0).map((row) => row.providerInstanceId)).toEqual(["c", "a", "b"]);
    expect(moveEntry(chain, 0, -1)).toBe(chain);
    expect(moveEntry(chain, 2, 3)).toBe(chain);
  });

  it("toggles disabled on one entry only", () => {
    const off = toggleDisabled(chain, 1);
    expect(off[1]).toEqual({ ...entry("b"), disabled: true });
    expect(off[0]).toBe(chain[0]);
    expect(toggleDisabled(off, 1)[1]).toEqual(entry("b"));
  });
});

describe("applyRoleEdit", () => {
  const [a, b, c] = [entry("a"), entry("b"), entry("c")] as [
    RoleChainEntry,
    RoleChainEntry,
    RoleChainEntry,
  ];
  const role = (over: Partial<RoleConfigView> = {}): RoleConfigView => ({
    slug: "reviewer",
    label: "Reviewer",
    kind: "core",
    glyph: "scan-eye",
    tint: "amber",
    inheritsFrom: null,
    upstreamRole: "review",
    chain: [a, b],
    effectiveChain: [],
    overridden: false,
    rootChain: null,
    rootRevision: 4,
    maxConcurrent: null,
    poolName: null,
    canDelegate: false,
    batchCompletions: false,
    ownedBy: null,
    sortKey: 0,
    revision: 7,
    guidelines: { bytes: 0, sources: [], revision: 0 },
    ...over,
  });
  const chainOf = (write: ReturnType<typeof applyRoleEdit>) => write?.request.chain;

  it("sends a global chain edit on the shown role's revision", () => {
    expect(applyRoleEdit(role(), "global", { kind: "addEntry", entry: c })).toEqual({
      scope: "global",
      revision: 7,
      request: { chain: [a, b, c] },
    });
    expect(
      chainOf(applyRoleEdit(role(), "global", { kind: "removeEntry", entry: a, index: 0 })),
    ).toEqual([b]);
    expect(
      chainOf(applyRoleEdit(role(), "global", { kind: "moveEntry", entry: a, index: 0, delta: 1 })),
    ).toEqual([b, a]);
    expect(
      chainOf(applyRoleEdit(role(), "global", { kind: "toggleEntry", entry: b, index: 1 })),
    ).toEqual([a, { ...b, disabled: true }]);
  });

  it("sends a root chain edit only on an override, on the root revision", () => {
    const overridden = role({ overridden: true, rootChain: [c] });
    expect(applyRoleEdit(overridden, "root", { kind: "addEntry", entry: a })).toEqual({
      scope: "root",
      revision: 4,
      request: { chain: [c, a] },
    });
    expect(applyRoleEdit(role(), "root", { kind: "addEntry", entry: a })).toBeNull();
  });

  it("keeps the other editor's chain when only the limits are edited", () => {
    const fresh = role({ chain: [a, b, c], revision: 9 });
    const limits = { maxConcurrent: 2, poolName: "gpu" };
    expect(applyRoleEdit(fresh, "global", { kind: "setLimits", limits }, true)).toEqual({
      scope: "global",
      revision: 9,
      request: { chain: [a, b, c], ...limits },
    });
    expect(applyRoleEdit(fresh, "root", { kind: "setLimits", limits }, true)).toBeNull();
  });

  it("sends only canDelegate when it is the one limit edited", () => {
    const fresh = role({ chain: [a], revision: 9, maxConcurrent: 3, poolName: "pool-b" });
    const write = applyRoleEdit(
      fresh,
      "global",
      { kind: "setLimits", limits: { canDelegate: true } },
      true,
    );
    expect(write).toEqual({
      scope: "global",
      revision: 9,
      request: { chain: [a], canDelegate: true },
    });
  });

  it("sends only batchCompletions when it is the one limit edited", () => {
    const fresh = role({
      chain: [a],
      revision: 9,
      maxConcurrent: 3,
      poolName: "pool-b",
      canDelegate: true,
    });
    const write = applyRoleEdit(
      fresh,
      "global",
      { kind: "setLimits", limits: { batchCompletions: true } },
      true,
    );
    expect(write).toEqual({
      scope: "global",
      revision: 9,
      request: { chain: [a], batchCompletions: true },
    });
    expect(write?.request).not.toHaveProperty("maxConcurrent");
    expect(write?.request).not.toHaveProperty("poolName");
    expect(write?.request).not.toHaveProperty("canDelegate");
  });

  it("rebases a cap-only edit without the old pool name", () => {
    const fresh = role({ chain: [a], revision: 9, maxConcurrent: 3, poolName: "pool-b" });
    const write = applyRoleEdit(
      fresh,
      "global",
      { kind: "setLimits", limits: { maxConcurrent: 4 } },
      true,
    );
    expect(write).toEqual({
      scope: "global",
      revision: 9,
      request: { chain: [a], maxConcurrent: 4 },
    });
    expect(write?.request).not.toHaveProperty("poolName");
  });

  it("rebases a pool-only edit without the old cap", () => {
    const fresh = role({ chain: [a], revision: 9, maxConcurrent: 5, poolName: "pool-a" });
    const limits = { poolName: "pool-c" };
    const write = applyRoleEdit(fresh, "global", { kind: "setLimits", limits }, true);
    expect(write).toEqual({
      scope: "global",
      revision: 9,
      request: { chain: [a], poolName: "pool-c" },
    });
    expect(write?.request).not.toHaveProperty("maxConcurrent");
  });

  it("appends to the fresh chain so both editors' fallbacks stay, unless it is already there", () => {
    const fresh = role({ chain: [a, b, c], revision: 9 });
    const d = entry("d");
    expect(chainOf(applyRoleEdit(fresh, "global", { kind: "addEntry", entry: d }, true))).toEqual([
      a,
      b,
      c,
      d,
    ]);
    expect(applyRoleEdit(fresh, "global", { kind: "addEntry", entry: c }, true)).toBeNull();
    expect(chainOf(applyRoleEdit(fresh, "global", { kind: "addEntry", entry: c }))).toEqual([
      a,
      b,
      c,
      c,
    ]);
  });

  it("finds the same entry where it moved, and refuses when it is gone, changed or ambiguous", () => {
    const shifted = role({ chain: [c, a, b], revision: 9 });
    expect(
      chainOf(applyRoleEdit(shifted, "global", { kind: "removeEntry", entry: b, index: 1 }, true)),
    ).toEqual([c, a]);
    expect(
      chainOf(
        applyRoleEdit(shifted, "global", { kind: "moveEntry", entry: a, index: 0, delta: 1 }, true),
      ),
    ).toEqual([c, b, a]);
    const gone = role({ chain: [a, c], revision: 9 });
    expect(
      applyRoleEdit(gone, "global", { kind: "removeEntry", entry: b, index: 1 }, true),
    ).toBeNull();
    const changed = role({ chain: [a, { ...b, disabled: true }], revision: 9 });
    expect(
      applyRoleEdit(changed, "global", { kind: "toggleEntry", entry: b, index: 1 }, true),
    ).toBeNull();
    const twins = role({ chain: [c, b, b], revision: 9 });
    expect(
      applyRoleEdit(twins, "global", { kind: "removeEntry", entry: b, index: 0 }, true),
    ).toBeNull();
    expect(
      chainOf(applyRoleEdit(twins, "global", { kind: "removeEntry", entry: b, index: 2 }, true)),
    ).toEqual([c, b]);
  });

  it("refuses a move that would leave the chain", () => {
    expect(
      applyRoleEdit(role(), "global", { kind: "moveEntry", entry: b, index: 1, delta: 1 }),
    ).toBeNull();
  });

  it("copies the fresh chain into an override, and refuses when another editor already did", () => {
    const fresh = role({ chain: [a, b, c], revision: 9, rootRevision: 6 });
    expect(applyRoleEdit(fresh, "root", { kind: "setOverride", on: true }, true)).toEqual({
      scope: "root",
      revision: 6,
      request: { chain: [a, b, c] },
    });
    const taken = role({ overridden: true, rootChain: [c] });
    expect(applyRoleEdit(taken, "root", { kind: "setOverride", on: true }, true)).toBeNull();
    expect(applyRoleEdit(taken, "root", { kind: "setOverride", on: false }, true)).toEqual({
      scope: "root",
      revision: 4,
      request: { chain: null },
    });
  });
});

describe("entryState", () => {
  const route: RoleRoute = {
    roleSlug: "reviewer",
    via: "reviewer",
    entryIndex: 1,
    target: null,
    skipped: [
      {
        entry: { providerInstanceId: "a", model: "m" },
        from: "reviewer",
        reason: "usage_exhausted",
      },
      { entry: { providerInstanceId: "b", model: "m" }, from: "reviewer", reason: "model_missing" },
    ],
  };
  const cooldown = (providerInstanceId: string, model: string, minutes: number): CooldownView => ({
    providerInstanceId,
    model,
    reason: "usage_limit",
    sourceThreadId: null,
    detail: null,
    startedAt: "2026-12-04T11:00:00.000Z",
    until: new Date(NOW + minutes * 60_000).toISOString(),
  });
  const state = (e: RoleChainEntry, cooldowns: ReadonlyArray<CooldownView> = [], missing = false) =>
    entryState({ entry: e, route, cooldowns, now: NOW, missing });

  it("ranks disabled, live cooldown, route skip, missing, then ready", () => {
    expect(state(entry("a", "m", { disabled: true }), [cooldown("a", "m", 5)])).toEqual({
      text: "disabled",
      tone: "muted",
    });
    expect(state(entry("a"), [cooldown("a", "*", 12)])).toMatchObject({
      text: "cooling down · 12m",
      tone: "warn",
    });
    expect(state(entry("a"))).toMatchObject({ text: "limit reached", tone: "warn" });
    expect(state(entry("b"))).toMatchObject({ text: "missing", tone: "bad" });
    expect(state(entry("c"))).toEqual({ text: "ready", tone: "ok" });
    expect(state(entry("c"), [], true)).toEqual({ text: "missing", tone: "bad" });
  });

  it("ignores an expired cooldown", () => {
    expect(state(entry("c"), [cooldown("c", "m", -3)])).toEqual({ text: "ready", tone: "ok" });
  });
});

describe("route text", () => {
  const target = { providerInstanceId: "codex", model: "gpt-6.2-sol", effort: "high" };
  const base: RoleRoute = {
    roleSlug: "reviewer",
    via: "reviewer",
    entryIndex: 0,
    target,
    skipped: [],
  };

  it("summarises a target with its effort", () => {
    expect(routeSummary(base, nameOf)).toEqual({ ok: true, text: "→ CODEX gpt-6.2-sol · high" });
    expect(routeSummary(undefined, nameOf)).toBeNull();
  });

  it("reads an unconfigured role with no models as inheriting, not as a failure", () => {
    const unconfigured: RoleRoute = { ...base, via: "unconfigured", target: null, skipped: [] };
    expect(routeSummary(unconfigured, nameOf)).toEqual({
      ok: true,
      text: "Inherits orchestrator model",
    });
  });

  it("lists every skip reason when nothing is usable", () => {
    const none: RoleRoute = {
      ...base,
      target: null,
      skipped: [
        { entry: { providerInstanceId: "a", model: "m" }, from: "reviewer", reason: "cooldown" },
        {
          entry: { providerInstanceId: "b", model: "n" },
          from: "reviewer",
          reason: "instance_disabled",
        },
      ],
    };
    expect(routeSummary(none, nameOf)).toEqual({
      ok: false,
      text: "No usable target · A m: cooling down; B n: disabled",
    });
  });

  it("describes where a role resolved and what was skipped", () => {
    const detail = routeDetail(
      {
        ...base,
        via: "implementer",
        roleSlug: "tester",
        skipped: [
          {
            entry: { providerInstanceId: "claude", model: "opus" },
            from: "implementer",
            reason: "excluded_by_caller",
          },
        ],
      },
      nameOf,
    );
    expect(detail).toBe(
      "via implementer → CODEX gpt-6.2-sol (high); skipped CLAUDE opus: excluded by the requester",
    );
    expect(routeDetail({ ...base, via: "unconfigured", target: null }, nameOf)).toBe(
      "Not configured",
    );
    expect(routeDetail(null, nameOf)).toBeNull();
  });
});

describe("guideline helpers", () => {
  it("labels the collapsed header from bytes and sources, or nothing when empty", () => {
    expect(guidelinesBadge({ bytes: 0, sources: [] })).toBeNull();
    expect(guidelinesBadge({ bytes: 561, sources: ["global", "root"] })).toBe(
      "2 sources · ~141 tok",
    );
    expect(guidelinesBadge({ bytes: 40, sources: ["repo"] })).toBe("1 source · ~10 tok");
  });

  it("counts UTF-8 bytes without trailing whitespace and refuses over the cap or NUL", () => {
    expect(checkGuidelineDraft("héllo  \n")).toEqual({ ok: true, bytes: 6 });
    expect(checkGuidelineDraft("a".repeat(4096)).ok).toBe(true);
    expect(checkGuidelineDraft("a".repeat(4097))).toMatchObject({ ok: false, bytes: 4097 });
    expect(checkGuidelineDraft("é".repeat(2049))).toMatchObject({ ok: false, bytes: 4098 });
    expect(checkGuidelineDraft("a\u0000b")).toMatchObject({ ok: false });
  });

  it("gives every skip status a reason and keeps loaded and missing quiet", () => {
    expect(sectionStatus("ok")).toMatchObject({ label: "loaded", reason: null });
    expect(sectionStatus("missing")).toMatchObject({ tone: "muted", reason: null });
    for (const status of [
      "too_large",
      "symlink",
      "outside_root",
      "unreadable",
      "not_utf8",
    ] as const) {
      expect(sectionStatus(status)).toMatchObject({ label: "skipped", tone: "warn" });
      expect(sectionStatus(status).reason).not.toBeNull();
    }
    expect(sectionStatus("dropped").label).toBe("over budget");
  });

  it("summarises the shared row per layer", () => {
    const empty = { bytes: 0, revision: 0 };
    expect(sharedBadge({ global: empty, root: empty })).toBeNull();
    expect(
      sharedBadge({ global: empty, root: empty, repo: { bytes: 40, fingerprint: "abc" } }),
    ).toBe("repo ~10 tok");
    expect(sharedBadge({ global: { bytes: 80, revision: 1 }, root: empty })).toBe("global ~20 tok");
    expect(
      sharedBadge({
        repo: { bytes: 40, fingerprint: "abc" },
        global: { bytes: 80, revision: 1 },
        root: { bytes: 9, revision: 2 },
      }),
    ).toBe("repo ~10 tok · global ~20 tok · root ~3 tok");
    expect(
      sharedStamp({ global: empty, root: empty, repo: { bytes: 40, fingerprint: "aaa" } }),
    ).not.toBe(
      sharedStamp({ global: empty, root: empty, repo: { bytes: 40, fingerprint: "bbb" } }),
    );
  });

  const section = (over: Partial<GuidelineSection>): GuidelineSection => ({
    layer: "global",
    applies: "*",
    inherited: false,
    path: null,
    status: "missing",
    bytes: 0,
    text: null,
    revision: 0,
    ...over,
  });

  it("names the applying role, and reads an all-missing preview as empty", () => {
    const roles = [
      { slug: "reviewer", label: "Reviewer" },
    ] as unknown as ReadonlyArray<RoleConfigView>;
    expect(sectionTarget(section({}), roles)).toBe("all roles");
    expect(sectionTarget(section({ applies: "reviewer" }), roles)).toBe("Reviewer");
    expect(sectionTarget(section({ applies: "ghost" }), roles)).toBe("ghost");
    expect(hasNothingToShow([section({}), section({ layer: "root" })])).toBe(true);
    expect(hasNothingToShow([section({}), section({ status: "ok" })])).toBe(false);
  });
});

describe("showUseDefault", () => {
  it("offers the default only at global scope when it exists and differs from the value", () => {
    expect(showUseDefault("global", "Default.", "")).toBe(true);
    expect(showUseDefault("global", "Default.", "Edited.")).toBe(true);
    expect(showUseDefault("global", "Default.", "Default.")).toBe(false);
    expect(showUseDefault("root", "Default.", "Edited.")).toBe(false);
    expect(showUseDefault("global", null, "Edited.")).toBe(false);
    expect(showUseDefault("global", undefined, "Edited.")).toBe(false);
    expect(showUseDefault("root", null, "")).toBe(false);
  });
});

describe("reasoningDescriptor", () => {
  const select = (id: string, extra: object = {}): ProviderOptionDescriptor =>
    ({
      id,
      label: id,
      type: "select",
      options: [
        { id: "high", label: "High" },
        { id: "max", label: "Max" },
        { id: "ultrathink", label: "Ultrathink" },
      ],
      ...extra,
    }) as ProviderOptionDescriptor;
  const providerOf = (
    ...models: ReadonlyArray<{
      slug: string;
      aliases?: ReadonlyArray<string>;
      descriptors: ReadonlyArray<ProviderOptionDescriptor>;
    }>
  ) =>
    ({
      models: models.map(({ slug, aliases, descriptors }) => ({
        slug,
        name: slug,
        isCustom: false,
        ...(aliases === undefined ? {} : { aliases }),
        capabilities: { optionDescriptors: descriptors },
      })),
    }) as unknown as ServerProvider;

  it.each(["effort", "reasoningEffort", "variant"])(
    "finds a %s select that carries no reasoning role",
    (id) => {
      const provider = providerOf({ slug: "m", descriptors: [select(id)] });
      expect(reasoningDescriptor(provider, "m")?.id).toBe(id);
    },
  );

  it("prefers an agent-marked reasoning select over a known id", () => {
    const provider = providerOf({
      slug: "m",
      descriptors: [select("effort"), select("thought_level", { role: "reasoning" })],
    });
    expect(reasoningDescriptor(provider, "m")?.id).toBe("thought_level");
  });

  it("ignores boolean toggles and selects that are not reasoning", () => {
    const provider = providerOf({
      slug: "m",
      descriptors: [
        select("agent_mode", { role: "mode" }),
        { id: "effort", label: "Effort", type: "boolean" } as ProviderOptionDescriptor,
      ],
    });
    expect(reasoningDescriptor(provider, "m")).toBeNull();
  });

  it("matches the model by slug, then by alias in any case, and reports none for unknowns", () => {
    const provider = providerOf(
      { slug: "claude-opus", aliases: ["Opus"], descriptors: [select("effort")] },
      { slug: "plain", descriptors: [] },
    );
    expect(reasoningDescriptor(provider, "claude-opus")?.id).toBe("effort");
    expect(reasoningDescriptor(provider, "opus")?.id).toBe("effort");
    expect(reasoningDescriptor(provider, "plain")).toBeNull();
    expect(reasoningDescriptor(provider, "ghost")).toBeNull();
    expect(reasoningDescriptor(undefined, "claude-opus")).toBeNull();
  });

  it("reads the chosen level, including max and ultrathink, as the entry's effort", () => {
    const descriptor = reasoningDescriptor(
      providerOf({ slug: "m", descriptors: [select("effort")] }),
      "m",
    );
    for (const [value, label] of [
      ["max", "Max"],
      ["ultrathink", "Ultrathink"],
    ] as const) {
      expect(
        effortOf(entry("claude", "m", { options: [{ id: "effort", value }] }), descriptor),
      ).toEqual({ value, label });
    }
    expect(effortOf(entry("claude", "m"), descriptor)).toBeNull();
    expect(withEffort(descriptor!, "max")).toEqual([{ id: "effort", value: "max" }]);
    expect(withEffort(descriptor!, null)).toBeUndefined();
  });

  it("resolves the default level from the current value, else the flagged default", () => {
    const current = reasoningDescriptor(
      providerOf({ slug: "m", descriptors: [select("effort", { currentValue: "max" })] }),
      "m",
    );
    expect(defaultEffortOf(current)).toEqual({ value: "max", label: "Max" });
    const flagged = reasoningDescriptor(
      providerOf({
        slug: "m",
        descriptors: [
          select("effort", {
            currentValue: "gone",
            options: [
              { id: "high", label: "High", isDefault: true },
              { id: "max", label: "Max" },
            ],
          }),
        ],
      }),
      "m",
    );
    expect(defaultEffortOf(flagged)).toEqual({ value: "high", label: "High" });
    const none = reasoningDescriptor(
      providerOf({ slug: "m", descriptors: [select("effort")] }),
      "m",
    );
    expect(defaultEffortOf(none)).toBeNull();
    expect(defaultEffortOf(null)).toBeNull();
  });

  it("sets and clears only the reasoning option, keeping unrelated ones", () => {
    const descriptor = reasoningDescriptor(
      providerOf({ slug: "m", descriptors: [select("effort")] }),
      "m",
    )!;
    const other = { id: "fast", value: true };
    expect(setEntryEffort(undefined, descriptor, "max")).toEqual([{ id: "effort", value: "max" }]);
    expect(setEntryEffort([other, { id: "effort", value: "high" }], descriptor, "max")).toEqual([
      other,
      { id: "effort", value: "max" },
    ]);
    expect(setEntryEffort([other, { id: "effort", value: "high" }], descriptor, null)).toEqual([
      other,
    ]);
    expect(setEntryEffort([{ id: "effort", value: "high" }], descriptor, null)).toBeUndefined();
    expect(setEntryEffort(undefined, descriptor, null)).toBeUndefined();
  });
});

describe("setEntryOptions", () => {
  const high = [{ id: "effort", value: "high" }];
  const [a, b] = [entry("a", "m", { options: high }), entry("b")] as [
    RoleChainEntry,
    RoleChainEntry,
  ];
  const role = (chain: ReadonlyArray<RoleChainEntry>): RoleConfigView => ({
    slug: "reviewer",
    label: "Reviewer",
    kind: "core",
    glyph: "scan-eye",
    tint: "amber",
    inheritsFrom: null,
    upstreamRole: "review",
    chain,
    effectiveChain: [],
    overridden: false,
    rootChain: null,
    rootRevision: 4,
    maxConcurrent: null,
    poolName: null,
    canDelegate: false,
    batchCompletions: false,
    ownedBy: null,
    sortKey: 0,
    revision: 7,
    guidelines: { bytes: 0, sources: [], revision: 0 },
  });
  const set = (target: RoleChainEntry, index: number, options: typeof high | undefined) =>
    ({ kind: "setEntryOptions", entry: target, index, options }) as const;

  it("updates the matched entry's options", () => {
    expect(applyRoleEdit(role([a, b]), "global", set(b, 1, high))?.request.chain).toEqual([
      a,
      { ...b, options: high },
    ]);
  });

  it("clears back to Default by omitting the options key", () => {
    const chain = applyRoleEdit(role([a, b]), "global", set(a, 0, undefined))?.request.chain;
    expect(chain).toEqual([entry("a", "m"), b]);
    expect(chain?.[0]).not.toHaveProperty("options");
    const emptied = applyRoleEdit(role([a, b]), "global", set(a, 0, []))?.request.chain;
    expect(emptied?.[0]).not.toHaveProperty("options");
  });

  it("is a no-op when the options are unchanged", () => {
    expect(applyRoleEdit(role([a, b]), "global", set(a, 0, [...high]))).toBeNull();
    expect(applyRoleEdit(role([a, b]), "global", set(b, 1, undefined))).toBeNull();
  });

  it("follows the entry when another editor moved it, and drops it when it is gone", () => {
    expect(
      applyRoleEdit(role([b, a]), "global", set(a, 0, undefined), true)?.request.chain,
    ).toEqual([b, entry("a", "m")]);
    expect(applyRoleEdit(role([b]), "global", set(a, 0, undefined), true)).toBeNull();
  });
});
