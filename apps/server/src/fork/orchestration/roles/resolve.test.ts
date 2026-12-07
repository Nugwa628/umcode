import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts";

import { layerMemory } from "../store.ts";
import { FakeRouting, fakeProvider } from "../testkit.ts";
import type { EffectiveChainEntry, RoleChainEntry } from "../wire.ts";
import {
  inheritedExclusionText,
  noTargetText,
  pickTarget,
  resolveRoleTarget,
  type PickInput,
} from "./resolve.ts";
import { resetRolesSnapshotForTests, saveRole } from "./store.ts";

const NOW = Date.parse("2026-12-04T12:00:00.000Z");
const LATER = "2026-12-04T15:00:00.000Z";

const reasoning = {
  id: "effort",
  label: "Effort",
  type: "select",
  role: "reasoning",
  options: [
    { id: "low", label: "Low" },
    { id: "high", label: "High" },
  ],
} as const;
const { role: _role, ...unmarked } = reasoning;
const agentMode = {
  id: "agent_mode",
  label: "Mode",
  type: "select",
  role: "mode",
  options: [
    { id: "default", label: "Default" },
    { id: "yolo", label: "Yolo" },
  ],
} as const;

const claude = fakeProvider({
  instanceId: "claudeAgent",
  models: [
    { slug: "claude-opus", capabilities: { optionDescriptors: [reasoning, agentMode] } },
    { slug: "claude-sonnet", capabilities: null },
  ],
});
const codex = fakeProvider({
  instanceId: "codex",
  driver: "codex",
  models: [{ slug: "gpt-5", capabilities: { optionDescriptors: [reasoning] } }],
});

const chainOf = (...entries: ReadonlyArray<RoleChainEntry>): Array<EffectiveChainEntry> =>
  entries.map((entry) => ({ entry, from: "reviewer", inherited: false }));

const enabledInstances = {
  ...DEFAULT_SERVER_SETTINGS,
  providerInstances: {
    cursor: { driver: "cursor", enabled: true },
    antigravity: { driver: "antigravity", enabled: true },
  },
} as never;

const input = (over: Partial<PickInput> = {}): PickInput => ({
  roleSlug: "reviewer",
  providers: [claude, codex],
  capable: new Set(["claudeAgent", "codex"]),
  settings: DEFAULT_SERVER_SETTINGS,
  projectId: null,
  cooldowns: [],
  callerRuntimeMode: "full-access",
  now: NOW,
  ...over,
});

const opus: RoleChainEntry = { providerInstanceId: "claudeAgent", model: "claude-opus" };
const gpt: RoleChainEntry = { providerInstanceId: "codex", model: "gpt-5" };

describe("pickTarget", () => {
  it("is unconfigured for an empty chain and picks the first usable entry otherwise", () => {
    expect(pickTarget([], input())).toEqual({
      roleSlug: "reviewer",
      via: "unconfigured",
      entryIndex: -1,
      target: null,
      skipped: [],
    });
    expect(pickTarget(chainOf(opus, gpt), input())).toMatchObject({
      via: "reviewer",
      entryIndex: 0,
      target: { providerInstanceId: "claudeAgent", model: "claude-opus", effort: null },
      skipped: [],
    });
  });

  it("falls back past an exhausted usage window and a cooldown, recording the until", () => {
    const exhausted = fakeProvider({
      instanceId: "claudeAgent",
      models: ["claude-opus"],
      exhausted: { resetsAt: LATER },
    });
    const route = pickTarget(
      chainOf(opus, { providerInstanceId: "codex", model: "gpt-5" }),
      input({ providers: [exhausted, codex] }),
    );
    expect(route).toMatchObject({
      entryIndex: 1,
      target: { providerInstanceId: "codex", model: "gpt-5" },
      skipped: [{ reason: "usage_exhausted", until: LATER }],
    });
    const cooled = pickTarget(
      chainOf(opus, gpt),
      input({ cooldowns: [{ providerInstanceId: "claudeAgent", model: "*", untilAt: LATER }] }),
    );
    expect(cooled.skipped).toEqual([
      expect.objectContaining({ reason: "cooldown", until: "2026-12-04T15:00:00.000Z" }),
    ]);
    const expired = pickTarget(
      chainOf(opus),
      input({
        cooldowns: [
          {
            providerInstanceId: "claudeAgent",
            model: "claude-opus",
            untilAt: "2026-12-04T11:00:00.000Z",
          },
        ],
      }),
    );
    expect(expired.target?.model).toBe("claude-opus");
  });

  it("refuses with every reason when nothing is usable", () => {
    const disabled = fakeProvider({
      instanceId: "codex",
      driver: "codex",
      models: ["gpt-5"],
      enabled: false,
    });
    const notReady = {
      ...fakeProvider({ instanceId: "cursor", models: ["c-1"] }),
      status: "error",
      message: "broken",
    };
    const route = pickTarget(
      chainOf(
        { ...opus, disabled: true },
        { providerInstanceId: "missing", model: "x" },
        { providerInstanceId: "claudeAgent", model: "claude-ghost" },
        gpt,
        { providerInstanceId: "cursor", model: "c-1" },
        {
          providerInstanceId: "claudeAgent",
          model: "claude-opus",
          options: [{ id: "bogus", value: "1" }],
        },
      ),
      input({
        providers: [claude, disabled, notReady as never],
        capable: new Set(["claudeAgent", "codex", "cursor"]),
        settings: enabledInstances,
      }),
    );
    expect(route.target).toBeNull();
    expect(route.via).toBe("reviewer");
    expect(route.skipped.map((skip) => skip.reason)).toEqual([
      "disabled_entry",
      "instance_missing",
      "model_missing",
      "instance_disabled",
      "not_ready",
      "options_invalid",
    ]);
    expect(noTargetText(route)).toContain("missing/x → instance_missing");
  });

  it("rejects an instance without an orchestration adapter or disabled for the project", () => {
    const notCapable = pickTarget(chainOf(opus, gpt), input({ capable: new Set(["codex"]) }));
    expect(notCapable).toMatchObject({
      entryIndex: 1,
      skipped: [{ reason: "not_orchestration_capable" }],
    });
    const projectOff = pickTarget(
      chainOf(opus, gpt),
      input({
        projectId: "project-1",
        settings: {
          ...DEFAULT_SERVER_SETTINGS,
          projectSettingsOverrides: {
            "project-1": { providerInstances: { claudeAgent: { enabled: false } } },
          } as never,
        },
      }),
    );
    expect(projectOff).toMatchObject({ entryIndex: 1, skipped: [{ reason: "project_disabled" }] });
  });

  it("skips models the caller excludes, by slug or instance/model, raw or canonical", () => {
    const aliased = fakeProvider({ instanceId: "claudeAgent", models: [] });
    const withAlias = {
      ...aliased,
      models: [
        {
          slug: "claude-opus",
          name: "Opus",
          isCustom: false,
          capabilities: null,
          aliases: ["opus"],
        },
      ],
    } as never;
    const bySlug = pickTarget(chainOf(opus, gpt), input({ excludeModels: ["claude-opus"] }));
    expect(bySlug.skipped).toEqual([expect.objectContaining({ reason: "excluded_by_caller" })]);
    const byPair = pickTarget(chainOf(opus, gpt), input({ excludeModels: ["codex/gpt-5"] }));
    expect(byPair.target?.model).toBe("claude-opus");
    const canonical = pickTarget(
      chainOf({ providerInstanceId: "claudeAgent", model: "OPUS" }, gpt),
      input({ providers: [withAlias, codex], excludeModels: ["claude-opus"] }),
    );
    expect(canonical).toMatchObject({ entryIndex: 1, skipped: [{ reason: "excluded_by_caller" }] });
  });

  it("sends an alias as configured, as upstream would, with the effort from the reasoning option", () => {
    const withAlias = {
      ...claude,
      models: [{ ...claude.models[0]!, aliases: ["opus"] }],
    } as never;
    const route = pickTarget(
      chainOf({
        providerInstanceId: "claudeAgent",
        model: "Opus",
        options: [{ id: "effort", value: "high" }],
      }),
      input({ providers: [withAlias] }),
    );
    expect(route.target).toEqual({
      providerInstanceId: "claudeAgent",
      model: "Opus",
      options: [{ id: "effort", value: "high" }],
      effort: "high",
    });
  });

  it.each([
    ["claudeAgent", "effort", false],
    ["codex", "reasoningEffort", false],
    ["opencode", "variant", false],
    ["antigravity", "thought_level", true],
  ] as const)("reports the effort of a %s model from its %s select", (instanceId, id, marked) => {
    const driver = instanceId;
    const provider = fakeProvider({
      instanceId,
      driver,
      models: [
        {
          slug: "m",
          capabilities: {
            optionDescriptors: [marked ? { ...reasoning, id } : { ...unmarked, id }, agentMode],
          },
        },
      ],
    });
    const route = pickTarget(
      chainOf({ providerInstanceId: instanceId, model: "m", options: [{ id, value: "high" }] }),
      input({
        providers: [provider],
        capable: new Set([instanceId]),
        settings: {
          ...DEFAULT_SERVER_SETTINGS,
          providerInstances: {
            antigravity: { driver: "antigravity", enabled: true },
            opencode: { driver: "opencode", enabled: true },
          },
        } as never,
      }),
    );
    expect(route.skipped).toEqual([]);
    expect(route.target).toMatchObject({ options: [{ id, value: "high" }], effort: "high" });
  });

  it("drops the entry's agent-mode pick for a narrower caller and overlays the caller's options", () => {
    const entry: RoleChainEntry = {
      ...opus,
      options: [
        { id: "agent_mode", value: "yolo" },
        { id: "effort", value: "low" },
      ],
    };
    const narrow = pickTarget(chainOf(entry), input({ callerRuntimeMode: "approval-required" }));
    expect(narrow.target?.options).toEqual([{ id: "effort", value: "low" }]);
    const full = pickTarget(chainOf(entry), input());
    expect(full.target?.options).toEqual([
      { id: "agent_mode", value: "yolo" },
      { id: "effort", value: "low" },
    ]);
    const merged = pickTarget(
      chainOf(entry),
      input({
        callerRuntimeMode: "approval-required",
        callerOptions: [{ id: "effort", value: "high" }],
      }),
    );
    expect(merged.target).toMatchObject({
      options: [{ id: "effort", value: "high" }],
      effort: "high",
    });
  });

  it("skips an entry that already refused this request", () => {
    const route = pickTarget(
      chainOf(opus, gpt),
      input({
        failed: [
          { providerInstanceId: "claudeAgent", model: "claude-opus", reason: "start_refused" },
        ],
      }),
    );
    expect(route).toMatchObject({ entryIndex: 1, skipped: [{ reason: "start_refused" }] });
  });

  it("accepts an Antigravity suffixed id and sends it as configured for upstream to split", () => {
    const thinking = { ...reasoning, id: "thinking", options: [{ id: "high", label: "High" }] };
    const agy = fakeProvider({
      instanceId: "antigravity",
      driver: "antigravity",
      models: [{ slug: "gemini-3-pro", capabilities: { optionDescriptors: [thinking] } }],
    });
    const route = pickTarget(
      chainOf({ providerInstanceId: "antigravity", model: "gemini-3-pro-high" }),
      input({ providers: [agy], capable: new Set(["antigravity"]), settings: enabledInstances }),
    );
    expect(route.skipped).toEqual([]);
    expect(route.target).toEqual({
      providerInstanceId: "antigravity",
      model: "gemini-3-pro-high",
      effort: "high",
    });
  });
});

it.effect("refreshes a skipped instance once before a model_missing skip is final", () => {
  const stale = fakeProvider({ instanceId: "claudeAgent", models: ["claude-sonnet"] });
  const routing = new FakeRouting([stale, codex]);
  return Effect.gen(function* () {
    resetRolesSnapshotForTests();
    routing.onRefresh.set("claudeAgent", () => [claude, codex]);
    yield* saveRole("reviewer", { chain: [opus, gpt], expectedRevision: 1 });
    const launched = yield* resolveRoleTarget(null, "reviewer", {
      projectId: null,
      cwd: "/work",
      callerRuntimeMode: "full-access",
      refresh: true,
    });
    expect(launched.target?.model).toBe("claude-opus");
    expect(routing.refreshed).toEqual(["claudeAgent"]);
    routing.providers = [stale, codex];
    routing.onRefresh.clear();
    const preview = yield* resolveRoleTarget(null, "reviewer", {
      projectId: null,
      cwd: null,
      callerRuntimeMode: "full-access",
      refresh: false,
    });
    expect(preview).toMatchObject({ entryIndex: 1, skipped: [{ reason: "model_missing" }] });
    expect(routing.refreshed).toEqual(["claudeAgent"]);
    const gone = yield* resolveRoleTarget(null, "reviewer", {
      projectId: null,
      cwd: null,
      callerRuntimeMode: "full-access",
      refresh: true,
    });
    expect(gone.entryIndex).toBe(1);
    expect(routing.refreshed).toEqual(["claudeAgent", "claudeAgent"]);
  }).pipe(Effect.provide(Layer.mergeAll(layerMemory, routing.layer())));
});

describe("inheritedExclusionText", () => {
  it("passes without excludeModels, refuses an excluded or unknown inherited target", () => {
    const target = { instanceId: "claudeAgent", model: "opus" };
    const withAlias = { ...claude, models: [{ ...claude.models[0]!, aliases: ["opus"] }] } as never;
    expect(inheritedExclusionText("reviewer", undefined, null, undefined)).toBeUndefined();
    expect(inheritedExclusionText("reviewer", [], null, undefined)).toBeUndefined();
    expect(inheritedExclusionText("reviewer", ["gpt-5"], target, withAlias)).toBeUndefined();
    expect(inheritedExclusionText("reviewer", ["claude-opus"], target, withAlias)).toContain(
      "would inherit claudeAgent/opus",
    );
    expect(inheritedExclusionText("reviewer", ["gpt-5"], null, undefined)).toContain("is unknown");
  });
});
