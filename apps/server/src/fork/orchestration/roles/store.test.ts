import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { OrchStale, OrchStore, type CooldownRow } from "../store.ts";
import { layerMemoryBare } from "../testkit.ts";
import { ROLE_CATALOG } from "./catalog.ts";
import {
  deleteRole,
  effectiveChain,
  reorderRoles,
  resetRolesSnapshotForTests,
  roleRow,
  rootRoleViews,
  saveRole,
  saveRoleGuideline,
  setRootOverride,
} from "./store.ts";

const inMemory = <A, E>(body: Effect.Effect<A, E, OrchStore>) =>
  Effect.sync(resetRolesSnapshotForTests).pipe(
    Effect.andThen(body),
    Effect.provide(layerMemoryBare),
  );

const opus = { providerInstanceId: "claudeAgent", model: "claude-opus" };
const gpt = { providerInstanceId: "codex", model: "gpt-5" };

it.effect("seeds the catalog in catalog order, with migration 18 bumping the fan-out parts", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const roles = yield* store.listRoles();
      expect(roles.map((role) => role.slug)).toEqual(ROLE_CATALOG.map((role) => role.slug));
      expect(roles.every((role) => role.chainJson === "[]")).toBe(true);
      expect(
        roles.map((role) => [role.slug, role.revision, role.label, role.tint, role.ownedBy]),
      ).toEqual(
        ROLE_CATALOG.map((role) => [
          role.slug,
          role.slug === "fanout-orchestrator" || role.slug === "mechanical-implementer" ? 2 : 1,
          role.label,
          role.tint,
          role.ownedBy,
        ]),
      );
      expect(roles.find((role) => role.slug === "implementer")).toMatchObject({
        kind: "core",
        inheritsFrom: null,
        upstreamRole: "implementation",
      });
    }),
  ),
);

it.effect("creates, updates and deletes a custom role with stale and identity checks", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const created = yield* saveRole("db-expert", {
        label: "DB expert",
        inheritsFrom: "reviewer",
        chain: [gpt],
        expectedRevision: 0,
      });
      expect(created).toMatchObject({ kind: "custom", revision: 1, upstreamRole: "review" });
      expect(roleRow("db-expert")?.label).toBe("DB expert");
      const stale = yield* Effect.flip(saveRole("db-expert", { chain: [], expectedRevision: 0 }));
      expect(stale).toBeInstanceOf(OrchStale);
      expect(stale).toMatchObject({ currentRevision: 1 });
      const duplicate = yield* Effect.flip(
        saveRole("db-expert", { chain: [gpt, { ...gpt, model: " gpt-5 " }], expectedRevision: 1 }),
      );
      expect(duplicate).toMatchObject({ _tag: "RoleInvalid", field: "chain[1]" });
      const badInstance = yield* Effect.flip(
        saveRole("db-expert", {
          chain: [{ providerInstanceId: "Not An Id", model: "x" }],
          expectedRevision: 1,
        }),
      );
      expect(badInstance).toMatchObject({ field: "chain[0].providerInstanceId" });
      const badCap = yield* Effect.flip(
        saveRole("db-expert", { chain: [], maxConcurrent: 65, expectedRevision: 1 }),
      );
      expect(badCap).toMatchObject({ field: "maxConcurrent" });
      const badPool = yield* Effect.flip(
        saveRole("db-expert", { chain: [], poolName: "Big Pool", expectedRevision: 1 }),
      );
      expect(badPool).toMatchObject({ field: "poolName" });
      expect(
        yield* Effect.flip(saveRole("reviewer", { chain: [], expectedRevision: 0 })),
      ).toMatchObject({
        _tag: "OrchStale",
      });
      expect(
        yield* Effect.flip(
          saveRole("implementer", { chain: [], inheritsFrom: "reviewer", expectedRevision: 1 }),
        ),
      ).toMatchObject({ field: "inheritsFrom" });
      const preset = ROLE_CATALOG.find((role) => role.kind === "preset")!;
      const moved = yield* saveRole(preset.slug, {
        chain: [],
        inheritsFrom: "reviewer",
        expectedRevision: 1,
      });
      expect(moved).toMatchObject({ inheritsFrom: "reviewer", upstreamRole: preset.upstreamRole });
      expect(
        yield* Effect.flip(
          saveRole("speccer2", { label: "Speccer 2", chain: [], expectedRevision: 1 }),
        ),
      ).toMatchObject({ _tag: "OrchStale" });
      yield* setRootOverride("root", "db-expert", [opus], 0);
      expect(yield* deleteRole("db-expert")).toBe(true);
      expect(yield* store.listRootRoles("root")).toEqual([]);
      expect(yield* Effect.flip(deleteRole("reviewer"))).toMatchObject({ _tag: "RoleInvalid" });
      expect(yield* Effect.flip(deleteRole("nobody"))).toMatchObject({ _tag: "RoleNotFound" });
    }),
  ),
);

it.effect("orders roles, overrides a root's chain and inherits the base without repeats", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* saveRole("reviewer", { chain: [opus, gpt], expectedRevision: 1 });
      yield* saveRole("critic", {
        label: "Critic",
        inheritsFrom: "reviewer",
        chain: [gpt],
        expectedRevision: 0,
      });
      expect(
        (yield* effectiveChain(null, "critic")).map(({ entry, from, inherited }) => [
          entry.model,
          from,
          inherited,
        ]),
      ).toEqual([
        ["gpt-5", "critic", false],
        ["claude-opus", "reviewer", true],
      ]);
      const override = yield* setRootOverride(
        "root",
        "reviewer",
        [{ ...gpt, model: "gpt-5-mini" }],
        0,
      );
      expect(override).toEqual({ overridden: true, revision: 1 });
      expect((yield* effectiveChain("root", "critic")).map(({ entry }) => entry.model)).toEqual([
        "gpt-5",
        "gpt-5-mini",
      ]);
      expect(
        (yield* effectiveChain("other-root", "critic")).map(({ entry }) => entry.model),
      ).toEqual(["gpt-5", "claude-opus"]);
      expect(yield* Effect.flip(setRootOverride("root", "reviewer", null, 0))).toBeInstanceOf(
        OrchStale,
      );
      expect(yield* setRootOverride("root", "reviewer", null, 1)).toEqual({
        overridden: false,
        revision: 2,
      });
      expect((yield* rootRoleViews("root")).find((view) => view.slug === "reviewer")).toMatchObject(
        { overridden: false, rootChain: null, rootRevision: 2 },
      );
      expect(yield* setRootOverride("root", "reviewer", [gpt], 2)).toEqual({
        overridden: true,
        revision: 3,
      });
      expect(yield* Effect.flip(setRootOverride("root", "reviewer", [opus], 1))).toEqual(
        new OrchStale({ currentRevision: 3 }),
      );
      expect(yield* setRootOverride("root", "critic", null, 0)).toEqual({
        overridden: false,
        revision: 0,
      });
      expect(yield* Effect.flip(setRootOverride("root", "nobody", [], 0))).toMatchObject({
        _tag: "RoleNotFound",
      });
      yield* reorderRoles(["critic", "reviewer"]);
      const sorted = yield* store.listRoles();
      expect(sorted.findIndex((role) => role.slug === "critic")).toBeLessThan(
        sorted.findIndex((role) => role.slug === "reviewer"),
      );
      expect(yield* Effect.flip(reorderRoles(["critic", "critic"]))).toMatchObject({
        field: "slugs",
      });
    }),
  ),
);

const reservation = (key: string, roleSlug: string) => ({
  id: `id-${key}`,
  rootThreadId: `root-${key}`,
  parentThreadId: `root-${key}`,
  kind: "local_delegate" as const,
  requestKey: key,
  requestNamespace: "ns",
  clientRequestId: key,
  roleSlug,
});

it.effect("caps a role or pool across trees inside the reservation transaction", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const cap = { slugs: ["reviewer", "critic"], limit: 2 };
      const first = yield* store.reserve(reservation("a", "reviewer"), 24, cap);
      const second = yield* store.reserve(reservation("b", "critic"), 24, cap);
      expect(first).not.toBe("role_full");
      expect(second).not.toBe("role_full");
      expect(yield* store.reserve(reservation("c", "reviewer"), 24, cap)).toBe("role_full");
      expect(yield* store.reserve(reservation("d", "implementer"), 24, null)).not.toBe("role_full");
      expect(yield* store.reserve(reservation("a", "reviewer"), 24, cap)).toMatchObject({
        created: false,
      });
      if (typeof first !== "string" && "row" in first)
        yield* store.releaseReservation(first.row.id, "terminal");
      expect(yield* store.reserve(reservation("c", "reviewer"), 24, cap)).toMatchObject({
        created: true,
      });
    }),
  ),
);

it.effect("a revived reservation passes the same role cap as a new one, across roots", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const cap = { slugs: ["reviewer"], limit: 1 };
      const a = yield* store.reserve(reservation("a", "reviewer"), 24, cap);
      if (typeof a === "string" || !("row" in a)) return expect.unreachable();
      yield* store.releaseReservation(a.row.id, "refused");
      const b = yield* store.reserve(
        { ...reservation("b", "reviewer"), rootThreadId: "other-root" },
        24,
        cap,
      );
      expect(b).toMatchObject({ created: true });
      expect(yield* store.reserve(reservation("a", "reviewer"), 24, cap)).toBe("role_full");
      expect(yield* store.getReservation(a.row.id)).toMatchObject({ state: "released" });
      if (typeof b === "string" || !("row" in b)) return expect.unreachable();
      yield* store.releaseReservation(b.row.id, "terminal");
      expect(yield* store.reserve(reservation("a", "reviewer"), 24, cap)).toMatchObject({
        created: true,
        row: { id: a.row.id, state: "reserved" },
      });
      yield* store.releaseReservation(a.row.id, "refused");
      yield* store.reserve({ ...reservation("c", "implementer"), rootThreadId: "root-a" }, 1, null);
      expect(yield* store.reserve(reservation("a", "reviewer"), 1, null)).toBe("full");
    }),
  ),
);

const cooldown = (over: Partial<CooldownRow>): CooldownRow => ({
  providerInstanceId: "claudeAgent",
  model: "claude-opus",
  reason: "rate_limit",
  sourceThreadId: "thread-a",
  detail: "429",
  startedAt: "2026-12-04T12:00:00.000Z",
  untilAt: "2026-12-04T12:05:00.000Z",
  ...over,
});

it.effect("extends a cooldown to the later until, replaces an expired one and prunes", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putCooldown(cooldown({}));
      const shorter = yield* store.putCooldown(
        cooldown({ untilAt: "2026-12-04T12:03:00.000Z", startedAt: "2026-12-04T12:01:00.000Z" }),
      );
      expect(shorter.untilAt).toBe("2026-12-04T12:05:00.000Z");
      const longer = yield* store.putCooldown(
        cooldown({ untilAt: "2026-12-04T13:00:00.000Z", reason: "usage_limit" }),
      );
      expect(longer).toMatchObject({ untilAt: "2026-12-04T13:00:00.000Z", reason: "usage_limit" });
      yield* store.putCooldown(cooldown({ model: "*", untilAt: "2026-12-04T12:10:00.000Z" }));
      expect(
        (yield* store.listCooldowns("2026-12-04T12:30:00.000Z")).map((row) => row.model),
      ).toEqual(["claude-opus"]);
      const renewed = yield* store.putCooldown(
        cooldown({
          model: "*",
          reason: "owner",
          startedAt: "2026-12-04T14:00:00.000Z",
          untilAt: "2026-12-04T14:15:00.000Z",
        }),
      );
      expect(renewed).toMatchObject({ reason: "owner", startedAt: "2026-12-04T14:00:00.000Z" });
      expect(yield* store.pruneCooldowns("2026-12-04T13:30:00.000Z")).toBe(1);
      expect(yield* store.deleteCooldown("claudeAgent", "*")).toBe(true);
      expect(yield* store.deleteCooldown("claudeAgent", "*")).toBe(false);
    }),
  ),
);

it.effect(
  "saves guidelines at global and root scope with checks, and deleteRole tombstones a role's rows",
  () =>
    inMemory(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* saveRole("db-expert", { label: "DB expert", chain: [], expectedRevision: 0 });
        expect(
          yield* saveRoleGuideline(null, "db-expert", {
            text: "Use indexes.  \n",
            expectedRevision: 0,
          }),
        ).toEqual({
          revision: 1,
          bytes: 12,
        });
        yield* saveRoleGuideline(null, "*", { text: "All hands.", expectedRevision: 0 });
        yield* saveRoleGuideline("root-1", "db-expert", {
          text: "Root only.",
          expectedRevision: 0,
        });
        expect(
          (yield* store.listRoleGuidelines("root-1")).map(
            (row) => `${row.layer}:${row.slug}:${row.text}`,
          ),
        ).toEqual([
          "global:*:All hands.",
          "global:db-expert:Use indexes.",
          "root:db-expert:Root only.",
        ]);
        expect(
          yield* Effect.flip(saveRoleGuideline(null, "nobody", { text: "x", expectedRevision: 0 })),
        ).toMatchObject({ _tag: "RoleNotFound" });
        expect(
          yield* Effect.flip(
            saveRoleGuideline(null, "db-expert", { text: "x".repeat(4097), expectedRevision: 1 }),
          ),
        ).toMatchObject({ _tag: "RoleInvalid", field: "text" });
        expect(
          yield* Effect.flip(
            saveRoleGuideline(null, "db-expert", { text: "a\u0000", expectedRevision: 1 }),
          ),
        ).toMatchObject({ _tag: "RoleInvalid", field: "text" });
        expect(
          yield* Effect.flip(
            saveRoleGuideline(null, "db-expert", { text: "y", expectedRevision: 0 }),
          ),
        ).toBeInstanceOf(OrchStale);
        expect(
          yield* saveRoleGuideline(null, "db-expert", { text: "   ", expectedRevision: 1 }),
        ).toEqual({ revision: 2, bytes: 0 });
        expect(
          yield* Effect.flip(
            saveRoleGuideline(null, "db-expert", { text: "again", expectedRevision: 0 }),
          ),
        ).toMatchObject({ currentRevision: 2 });
        yield* saveRoleGuideline(null, "db-expert", { text: "again", expectedRevision: 2 });
        expect(yield* deleteRole("db-expert")).toBe(true);
        expect(
          (yield* store.listRoleGuidelines("root-1")).map(
            (row) => `${row.layer}:${row.slug}:${row.text}:${row.revision}`,
          ),
        ).toEqual(["global:*:All hands.:1", "global:db-expert::4", "root:db-expert::2"]);
      }),
    ),
);

it.effect("never lets a guideline save outlive its role, even when it races deleteRole", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* saveRole("db-expert", { label: "DB expert", chain: [], expectedRevision: 0 });
      yield* saveRoleGuideline(null, "db-expert", { text: "one", expectedRevision: 0 });
      const [, put] = yield* Effect.all(
        [
          deleteRole("db-expert"),
          Effect.result(saveRoleGuideline(null, "db-expert", { text: "two", expectedRevision: 1 })),
        ],
        { concurrency: "unbounded" },
      );
      expect(put._tag === "Success" || put.failure._tag === "RoleNotFound").toBe(true);
      const late = yield* Effect.flip(
        saveRoleGuideline("root-1", "db-expert", { text: "late", expectedRevision: 0 }),
      );
      expect(late).toMatchObject({ _tag: "RoleNotFound", slug: "db-expert" });
      const rows = yield* store.listRoleGuidelines("root-1");
      expect(rows.filter((row) => row.slug === "db-expert" && row.text !== "")).toEqual([]);
    }),
  ),
);

it.effect("keeps a recreated role's guideline revision above every revision it ever had", () =>
  inMemory(
    Effect.gen(function* () {
      yield* saveRole("db-expert", { label: "DB expert", chain: [], expectedRevision: 0 });
      yield* saveRoleGuideline(null, "db-expert", { text: "one", expectedRevision: 0 });
      yield* deleteRole("db-expert");
      yield* saveRole("db-expert", { label: "DB expert", chain: [], expectedRevision: 0 });
      expect(
        yield* Effect.flip(
          saveRoleGuideline(null, "db-expert", { text: "stale", expectedRevision: 1 }),
        ),
      ).toMatchObject({ _tag: "OrchStale", currentRevision: 2 });
      expect(
        yield* saveRoleGuideline(null, "db-expert", { text: "fresh", expectedRevision: 2 }),
      ).toMatchObject({ revision: 3 });
    }),
  ),
);

it.effect("shows global guideline sizes on the saved role and per-root sizes on the views", () =>
  inMemory(
    Effect.gen(function* () {
      yield* saveRoleGuideline(null, "*", { text: "All hands.", expectedRevision: 0 });
      const saved = yield* saveRole("db-expert", {
        label: "DB expert",
        chain: [],
        expectedRevision: 0,
      });
      expect(saved.guidelines.sources).toEqual(["global"]);
      expect(saved.guidelines.bytes).toBeGreaterThan(0);
      const views = yield* rootRoleViews("root-1");
      expect(views.every((view) => view.guidelines.bytes === 0)).toBe(true);
    }),
  ),
);

it.effect("defaults, merges and toggles batchCompletions on saveRole", () =>
  inMemory(
    Effect.gen(function* () {
      const views = yield* rootRoleViews(null);
      expect(views.find((view) => view.slug === "fanout-orchestrator")).toMatchObject({
        canDelegate: true,
        batchCompletions: true,
      });
      expect(views.find((view) => view.slug === "mechanical-implementer")).toMatchObject({
        canDelegate: false,
        batchCompletions: false,
      });
      const created = yield* saveRole("wave-runner", {
        label: "Wave Runner",
        chain: [],
        canDelegate: true,
        expectedRevision: 0,
      });
      expect(created.batchCompletions).toBe(false);
      expect(roleRow("wave-runner")?.batchCompletions).toBe(false);
      const enabled = yield* saveRole("wave-runner", {
        chain: [],
        batchCompletions: true,
        expectedRevision: created.revision,
      });
      expect(enabled.batchCompletions).toBe(true);
      expect(roleRow("wave-runner")?.batchCompletions).toBe(true);
      const preserved = yield* saveRole("wave-runner", {
        chain: [gpt],
        expectedRevision: enabled.revision,
      });
      expect(preserved.batchCompletions).toBe(true);
      const disabled = yield* saveRole("wave-runner", {
        chain: [gpt],
        batchCompletions: false,
        expectedRevision: preserved.revision,
      });
      expect(disabled.batchCompletions).toBe(false);
      expect(roleRow("wave-runner")?.batchCompletions).toBe(false);
    }),
  ),
);

it.effect("shows ownedBy on views and never lets a save set or change it", () =>
  inMemory(
    Effect.gen(function* () {
      const views = yield* rootRoleViews(null);
      expect(views.map((view) => [view.slug, view.ownedBy])).toEqual(
        ROLE_CATALOG.map((role) => [role.slug, role.ownedBy]),
      );
      const created = yield* saveRole("my-worker", {
        label: "My Worker",
        chain: [],
        ownedBy: "fanout-orchestrator",
        expectedRevision: 0,
      } as Parameters<typeof saveRole>[1]);
      expect(created.ownedBy).toBeNull();
      expect(roleRow("my-worker")?.ownedBy).toBeNull();
      const worker = views.find((view) => view.slug === "mechanical-implementer")!;
      const saved = yield* saveRole("mechanical-implementer", {
        chain: [gpt],
        ownedBy: null,
        expectedRevision: worker.revision,
      } as Parameters<typeof saveRole>[1]);
      expect(saved).toMatchObject({ ownedBy: "fanout-orchestrator", chain: [gpt] });
      expect(roleRow("mechanical-implementer")?.ownedBy).toBe("fanout-orchestrator");
    }),
  ),
);

it.effect("locks delegation and batching on an owner and delegation on a worker part", () =>
  inMemory(
    Effect.gen(function* () {
      const views = yield* rootRoleViews(null);
      const owner = views.find((view) => view.slug === "fanout-orchestrator")!;
      const worker = views.find((view) => view.slug === "mechanical-implementer")!;
      expect(
        yield* Effect.flip(
          saveRole("fanout-orchestrator", {
            chain: [],
            canDelegate: false,
            expectedRevision: owner.revision,
          }),
        ),
      ).toMatchObject({ _tag: "RoleInvalid", field: "canDelegate" });
      expect(
        yield* Effect.flip(
          saveRole("fanout-orchestrator", {
            chain: [],
            batchCompletions: false,
            expectedRevision: owner.revision,
          }),
        ),
      ).toMatchObject({ _tag: "RoleInvalid", field: "batchCompletions" });
      expect(
        yield* Effect.flip(
          saveRole("mechanical-implementer", {
            chain: [],
            canDelegate: true,
            expectedRevision: worker.revision,
          }),
        ),
      ).toMatchObject({ _tag: "RoleInvalid", field: "canDelegate" });
      const ownerSaved = yield* saveRole("fanout-orchestrator", {
        chain: [opus],
        canDelegate: true,
        batchCompletions: true,
        expectedRevision: owner.revision,
      });
      expect(ownerSaved).toMatchObject({
        canDelegate: true,
        batchCompletions: true,
        chain: [opus],
      });
      const workerSaved = yield* saveRole("mechanical-implementer", {
        chain: [gpt],
        batchCompletions: true,
        expectedRevision: worker.revision,
      });
      expect(workerSaved).toMatchObject({ canDelegate: false, batchCompletions: true });
      const free = yield* saveRole("lead", {
        chain: [],
        canDelegate: false,
        expectedRevision: views.find((view) => view.slug === "lead")!.revision,
      });
      expect(free.canDelegate).toBe(false);
    }),
  ),
);
