import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import {
  BLOAT_ITEMS,
  BLOAT_TOKENS,
  bloatMetricText,
  isLeafWorker,
  parseBloatSeq,
} from "./bloat.ts";
import { member, Phase3World } from "./phase3.testkit.ts";
import { resetLiveRolesForTests } from "./roles/cache.ts";
import { OrchStore } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";
import { noteActivity, quietPass, resetWatchdogForTests } from "./watchdog.ts";

const ROOT = "thread:bloat-root";
const WORKER = "thread:bloat-worker";
const KIND = "worker_bloat";

const provide = (world: Phase3World) =>
  Effect.provide(Layer.mergeAll(layerWithRoots([ROOT]), world.layer));

const identity = (roleSlug: string | null) => ({
  roleSlug,
  roleSource: roleSlug === null ? null : ("delegate_role" as const),
});

const setup = (over: Partial<Parameters<typeof member>[3]> = {}) =>
  Effect.gen(function* () {
    resetWatchdogForTests();
    resetLiveRolesForTests();
    const row = yield* member(WORKER, ROOT, ROOT, {
      taskId: "task-bloat",
      ...identity("implementer"),
      ...over,
    });
    noteActivity(WORKER, 1);
    return row;
  });

interface Observed {
  readonly threadId?: string;
  readonly context?: string | null;
  readonly runId?: string;
  readonly items?: number;
  readonly tokens?: number | null;
  readonly idle?: boolean;
}

const observe = (world: Phase3World, seen: Observed) => {
  const threadId = seen.threadId ?? WORKER;
  const context = seen.context === undefined ? "ctx-1" : seen.context;
  const over = {
    activeProviderThreadId: context as never,
    itemCount: seen.items ?? 0,
    ...(seen.runId === undefined ? {} : { activeRunId: seen.runId as never }),
  };
  if (seen.idle === true) world.idle(threadId, over);
  else world.working(threadId, over);
  if (seen.tokens === undefined || seen.tokens === null) world.providerTurns.delete(threadId);
  else world.providerTurns.set(threadId, [{ tokenUsage: { usedTokens: seen.tokens } }]);
};

const latest = Effect.gen(function* () {
  const store = yield* OrchStore;
  return yield* store.todos.latestFlag(WORKER, KIND);
});

const openBloat = Effect.gen(function* () {
  const store = yield* OrchStore;
  return (yield* store.todos.openFlags([WORKER])).filter((flag) => flag.kind === KIND);
});

const baseline = Effect.gen(function* () {
  const store = yield* OrchStore;
  const raw = yield* store.getMeta(`bloat_ctx:${WORKER}`);
  return raw === null
    ? null
    : (JSON.parse(raw) as {
        context: string;
        runId: string | null;
        baseItemCount: number;
        baseTokens: number | null;
      });
});

const bloatNotes = (world: Phase3World) =>
  world.sent.filter((entry) => entry.commandId.includes(":worker_bloat:"));

it.effect("an implementer at 410k tokens raises a passive b1 flag and sends no chat note", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup();
    observe(world, { tokens: 410_000, items: 10 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({
      episode: "b1",
      clearedAt: null,
      detail: {
        tokens: 410_000,
        items: 10,
        context: "ctx-1",
        message: "410k tokens · 10 items",
      },
    });
    yield* quietPass();
    expect(world.sent).toEqual([]);
    expect(yield* openBloat).toHaveLength(1);
  }).pipe(provide(world));
});

it.effect("items alone fire at 200 and not at 199, also without any token usage", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup();
    expect([BLOAT_TOKENS, BLOAT_ITEMS]).toEqual([400_000, 200]);
    observe(world, { items: 199 });
    yield* quietPass();
    expect(yield* latest).toBeNull();
    world.providerTurns.set(WORKER, [{ tokenUsage: null }]);
    yield* quietPass();
    expect(yield* latest).toBeNull();
    observe(world, { items: 200 });
    world.providerTurns.set(WORKER, [{ tokenUsage: null }]);
    yield* quietPass();
    expect(yield* latest).toMatchObject({
      episode: "b1",
      detail: { items: 200, message: "200 items" },
    });
    expect((yield* latest)?.detail).not.toHaveProperty("tokens");
    expect(bloatNotes(world)).toEqual([]);
  }).pipe(provide(world));
});

it.effect("a lead is skipped: no baseline, no flag, no note", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup(identity("lead"));
    observe(world, { tokens: 450_000, items: 400 });
    yield* quietPass();
    expect(yield* latest).toBeNull();
    expect(yield* baseline).toBeNull();
    expect(world.sent).toEqual([]);
  }).pipe(provide(world));
});

it.effect("a lead at max depth is a leaf worker and fires", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup({ ...identity("lead"), depth: 3 });
    observe(world, { tokens: 450_000 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b1" });
    expect(bloatNotes(world)).toEqual([]);
  }).pipe(provide(world));
});

it.effect("a null role follows unassignedCanDelegate: skipped when true, fires when false", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* setup(identity(null));
    observe(world, { tokens: 450_000 });
    const mode = (yield* store.getMode(ROOT))!;
    const on = yield* store.putMode(
      ROOT,
      { enabled: true, unassignedCanDelegate: true, source: "owner" },
      mode.revision,
    );
    yield* quietPass();
    expect(yield* latest).toBeNull();
    yield* store.putMode(
      ROOT,
      { enabled: true, unassignedCanDelegate: false, source: "owner" },
      on.revision,
    );
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b1" });
  }).pipe(provide(world));
});

it.effect("a script worker raises the passive flag and sends no chat note", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup({
      kind: "script_worker",
      taskId: null,
      scriptRunId: "run-7",
      callName: "review",
      attempt: 1,
      ...identity("lead"),
    });
    observe(world, { tokens: 401_000, items: 20 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({
      episode: "b1",
      detail: { message: "401k tokens · 20 items" },
    });
    expect(world.sent).toEqual([]);
  }).pipe(provide(world));
});

it.effect("a custom role is judged from the store, not from a hydrated cache", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  const write = {
    slug: "scout",
    label: "Scout",
    kind: "custom" as const,
    glyph: "bot",
    tint: "slate",
    inheritsFrom: null,
    upstreamRole: "general",
    chainJson: "[]",
    maxConcurrent: null,
    poolName: null,
    canDelegate: true,
    batchCompletions: false,
  };
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* setup(identity("scout"));
    const created = yield* store.putRole(write, 0);
    observe(world, { tokens: 450_000 });
    yield* quietPass();
    expect(yield* latest).toBeNull();
    yield* store.putRole({ ...write, canDelegate: false }, created.revision);
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b1" });
    expect(bloatNotes(world)).toEqual([]);
  }).pipe(provide(world));
});

it.effect("an owner dismissal while still over neither re-raises nor notes again", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* setup();
    observe(world, { tokens: 410_000 });
    yield* quietPass();
    yield* store.todos.clearFlags({ threadId: WORKER, kind: KIND, episode: "b1" });
    yield* quietPass();
    yield* quietPass();
    expect(yield* openBloat).toEqual([]);
    expect((yield* latest)?.episode).toBe("b1");
    expect(bloatNotes(world)).toEqual([]);
  }).pipe(provide(world));
});

it.effect("a dismissed flag re-arms after recovery so a new crossing raises b2 and notes", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* setup();
    observe(world, { tokens: 410_000 });
    yield* quietPass();
    yield* store.todos.clearFlags({ threadId: WORKER, kind: KIND, episode: "b1" });
    observe(world, { tokens: 80_000, items: 40 });
    yield* quietPass();
    expect((yield* latest)?.detail.recovered).toBe(true);
    observe(world, { tokens: 420_000, items: 41 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b2", clearedAt: null });
    expect(bloatNotes(world)).toEqual([]);
  }).pipe(provide(world));
});

it.effect(
  "an open flag is cleared as recovered when the worker drops under, then b2 on crossing",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      yield* setup();
      observe(world, { tokens: 410_000 });
      yield* quietPass();
      observe(world, { tokens: 60_000 });
      yield* quietPass();
      expect(yield* openBloat).toEqual([]);
      expect(yield* latest).toMatchObject({ episode: "b1", detail: { recovered: true } });
      expect((yield* latest)?.clearedAt).not.toBeNull();
      observe(world, { tokens: 405_000 });
      yield* quietPass();
      expect(yield* latest).toMatchObject({ episode: "b2", clearedAt: null });
      expect(bloatNotes(world)).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect("a new context counts items from its own start and fires b2 200 items later", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup();
    observe(world, { items: 230 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b1" });
    observe(world, { items: 400 });
    yield* quietPass();
    observe(world, { context: "ctx-2", items: 401 });
    yield* quietPass();
    expect(yield* baseline).toEqual({
      context: "ctx-2",
      runId: `run:${WORKER}`,
      baseItemCount: 401,
      baseTokens: null,
    });
    expect(yield* openBloat).toEqual([]);
    observe(world, { context: "ctx-2", items: 401 + 199 });
    yield* quietPass();
    expect(yield* openBloat).toEqual([]);
    expect(bloatNotes(world)).toEqual([]);
    observe(world, { context: "ctx-2", items: 401 + 200 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({
      episode: "b2",
      detail: { items: 200, context: "ctx-2" },
    });
    expect(bloatNotes(world)).toEqual([]);
  }).pipe(provide(world));
});

it.effect("a fresh context before any flag takes its starting item count as the base", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup();
    observe(world, { context: "ctx-1", items: 20 });
    yield* quietPass();
    observe(world, { context: "ctx-2", items: 500 });
    yield* quietPass();
    expect(yield* baseline).toEqual({
      context: "ctx-2",
      runId: `run:${WORKER}`,
      baseItemCount: 500,
      baseTokens: null,
    });
    expect(yield* latest).toBeNull();
    observe(world, { context: "ctx-2", items: 699 });
    yield* quietPass();
    expect(yield* latest).toBeNull();
    expect(bloatNotes(world)).toEqual([]);
  }).pipe(provide(world));
});

it.effect("a context change while idle lets the sweep clear the prior-context open flag", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup();
    observe(world, { tokens: 410_000 });
    yield* quietPass();
    expect(yield* openBloat).toHaveLength(1);
    observe(world, { context: "ctx-2", items: 5, idle: true });
    yield* quietPass();
    expect(yield* openBloat).toEqual([]);
    expect(yield* latest).toMatchObject({
      episode: "b1",
      detail: { recovered: true, context: "ctx-1" },
    });
  }).pipe(provide(world));
});

it.effect(
  "an idle pass clears the open flag as recovered and a quiet later run adds no note",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      yield* setup();
      observe(world, { runId: "run-1", tokens: 410_000 });
      yield* quietPass();
      expect(yield* openBloat).toHaveLength(1);
      observe(world, { tokens: 410_000, idle: true });
      yield* quietPass();
      expect(yield* openBloat).toEqual([]);
      expect(yield* latest).toMatchObject({ episode: "b1", detail: { recovered: true } });
      observe(world, { runId: "run-2", tokens: 261_000 });
      yield* quietPass();
      expect(yield* openBloat).toEqual([]);
      expect(yield* latest).toMatchObject({ episode: "b1", detail: { recovered: true } });
      expect(bloatNotes(world)).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect("a null or deleted shell clears the flag and its baseline", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup();
    observe(world, { tokens: 410_000 });
    yield* quietPass();
    expect(yield* baseline).not.toBeNull();
    world.shells.delete(WORKER);
    yield* quietPass();
    expect(yield* openBloat).toEqual([]);
    expect(yield* baseline).toBeNull();
    observe(world, { tokens: 410_000 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b2" });
    world.thread(WORKER, { deletedAt: "2026-12-05T00:00:00.000Z" as never });
    yield* quietPass();
    expect(yield* openBloat).toEqual([]);
    expect(yield* baseline).toBeNull();
  }).pipe(provide(world));
});

it.effect("a transient shell read failure preserves the flag and the baseline", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    yield* setup();
    observe(world, { tokens: 410_000, items: 12 });
    yield* quietPass();
    world.shellFailOnce.add(WORKER);
    yield* quietPass();
    expect(world.shellFailOnce.size).toBe(0);
    expect(yield* openBloat).toHaveLength(1);
    expect(yield* baseline).toEqual({
      context: "ctx-1",
      runId: `run:${WORKER}`,
      baseItemCount: 0,
      baseTokens: 0,
    });
    expect(bloatNotes(world)).toEqual([]);
  }).pipe(provide(world));
});

it.effect("an ended member's sweep clears its flag and deletes its baseline", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* setup();
    observe(world, { tokens: 410_000 });
    yield* quietPass();
    expect(yield* baseline).not.toBeNull();
    yield* store.markEnded(WORKER, "2026-12-05T00:00:00.000Z");
    yield* quietPass();
    expect(yield* openBloat).toEqual([]);
    expect(yield* baseline).toBeNull();
    expect((yield* latest)?.detail.recovered).toBe(true);
  }).pipe(provide(world));
});

it.effect(
  "a role edit that makes the worker a lead and back re-raises b2 on the original baseline",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    const write = {
      slug: "scout",
      label: "Scout",
      kind: "custom" as const,
      glyph: "bot",
      tint: "slate",
      inheritsFrom: null,
      upstreamRole: "general",
      chainJson: "[]",
      maxConcurrent: null,
      poolName: null,
      canDelegate: false,
      batchCompletions: false,
    };
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* setup(identity("scout"));
      const created = yield* store.putRole(write, 0);
      observe(world, { tokens: 410_000, items: 30 });
      yield* quietPass();
      const original = yield* baseline;
      expect(original).toEqual({
        context: "ctx-1",
        runId: `run:${WORKER}`,
        baseItemCount: 0,
        baseTokens: 0,
      });
      const asLead = yield* store.putRole({ ...write, canDelegate: true }, created.revision);
      yield* quietPass();
      expect(yield* openBloat).toEqual([]);
      expect(yield* latest).toMatchObject({ episode: "b1", detail: { recovered: true } });
      expect(yield* baseline).toEqual(original);
      yield* store.putRole({ ...write, canDelegate: false }, asLead.revision);
      yield* quietPass();
      expect(yield* latest).toMatchObject({
        episode: "b2",
        clearedAt: null,
        detail: { items: 30 },
      });
      expect(bloatNotes(world)).toEqual([]);
      expect(yield* baseline).toEqual(original);
    }).pipe(provide(world));
  },
);

it.effect("episodes b9, b10 and b11 sort numerically and the next one is b12", () => {
  const world = new Phase3World().idle(ROOT).working(WORKER);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* setup();
    for (const episode of ["b9", "b10", "b11"]) {
      yield* store.todos.raiseFlag({
        threadId: WORKER,
        kind: KIND,
        episode,
        detail: { context: "old", recovered: true },
      });
      expect((yield* latest)?.episode).toBe(episode);
      yield* store.todos.clearFlags({ threadId: WORKER, kind: KIND, episode });
    }
    expect([parseBloatSeq("b11"), parseBloatSeq("bx"), parseBloatSeq("b")]).toEqual([11, 0, 0]);
    observe(world, { tokens: 410_000 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({ episode: "b12", clearedAt: null });
  }).pipe(provide(world));
});

it("formats metrics and leaf eligibility without any store", () => {
  expect(bloatMetricText({ tokens: null, items: 183 })).toBe("183 items");
  expect(bloatMetricText({ tokens: 412_400, items: 183 })).toBe("412k tokens · 183 items");
  const mode = { maxDepth: 3, unassignedCanDelegate: false } as never;
  const worker = { kind: "subagent", depth: 1, roleSlug: null } as never;
  expect(isLeafWorker(worker, mode, new Map())).toBe(true);
});

const EXEMPT_ROLES = ["researcher", "speccer", "reviewer", "spec-reviewer"] as const;

const customRole = (slug: string, upstreamRole: string) => ({
  slug,
  label: slug,
  kind: "custom" as const,
  glyph: "bot",
  tint: "slate",
  inheritsFrom: null,
  upstreamRole,
  chainJson: "[]",
  maxConcurrent: null,
  poolName: null,
  canDelegate: false,
  batchCompletions: false,
});

it("research, design and review upstream roles are never leaf workers, even at max depth", () => {
  const mode = { maxDepth: 3, unassignedCanDelegate: false } as never;
  const roles = new Map(
    (["research", "design", "review", "implementation"] as const).map(
      (upstreamRole) => [`up-${upstreamRole}`, { upstreamRole, canDelegate: false }] as const,
    ),
  ) as never;
  for (const depth of [1, 3, 4]) {
    for (const roleSlug of ["up-research", "up-design", "up-review"]) {
      expect(isLeafWorker({ kind: "subagent", depth, roleSlug } as never, mode, roles)).toBe(false);
      expect(isLeafWorker({ kind: "script_worker", depth, roleSlug } as never, mode, roles)).toBe(
        false,
      );
    }
    expect(
      isLeafWorker(
        { kind: "subagent", depth, roleSlug: "up-implementation" } as never,
        mode,
        roles,
      ),
    ).toBe(true);
  }
});

const EXEMPT_AT_DEPTH = EXEMPT_ROLES.flatMap((roleSlug) =>
  [1, 3].map((depth) => ({ roleSlug, depth })),
);

it.effect.each(EXEMPT_AT_DEPTH)(
  "an exempt role raises no bloat flag past both thresholds: %o",
  ({ roleSlug, depth }) => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      yield* setup({ ...identity(roleSlug), depth });
      observe(world, { tokens: BLOAT_TOKENS + 50_000, items: BLOAT_ITEMS + 100 });
      yield* quietPass();
      yield* quietPass();
      expect(yield* latest).toBeNull();
      expect(yield* baseline).toBeNull();
      expect(world.sent).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect.each(["research", "design", "review"])(
  "a custom role with upstreamRole %s at max depth raises no bloat flag",
  (upstreamRole) => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* setup({ ...identity("custom-exempt"), depth: 3 });
      yield* store.putRole(customRole("custom-exempt", upstreamRole), 0);
      observe(world, { tokens: BLOAT_TOKENS + 50_000, items: BLOAT_ITEMS + 100 });
      yield* quietPass();
      expect(yield* latest).toBeNull();
      expect(world.sent).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect.each(["researcher", "speccer"])(
  "a pre-existing worker_bloat flag on a %s is cleared by the next pass",
  (roleSlug) => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* setup(identity(roleSlug));
      yield* store.todos.raiseFlag({
        threadId: WORKER,
        kind: KIND,
        episode: "b1",
        detail: { context: "ctx-1", tokens: 450_000, items: 250 },
      });
      expect(yield* openBloat).toHaveLength(1);
      observe(world, { tokens: 450_000, items: 250 });
      yield* quietPass();
      expect(yield* openBloat).toEqual([]);
      expect(yield* latest).toMatchObject({ episode: "b1", detail: { recovered: true } });
      expect((yield* latest)?.clearedAt).not.toBeNull();
    }).pipe(provide(world));
  },
);

it.effect(
  "a resumed implementer finishing round 1 at 380k tokens and 160 items does not false-alarm in round 2",
  () => {
    const world = new Phase3World().idle(ROOT).idle(WORKER);
    return Effect.gen(function* () {
      yield* setup(identity("implementer"));
      observe(world, { tokens: 380_000, items: 160, idle: true });
      yield* quietPass();
      expect(yield* baseline).toEqual({
        context: "ctx-1",
        runId: null,
        baseItemCount: 160,
        baseTokens: 380_000,
      });
      expect(bloatNotes(world)).toEqual([]);

      // Round 2 launches on the same provider thread: stale 380k/160 must not alarm.
      observe(world, { runId: "run-2", tokens: 380_000, items: 160 });
      yield* quietPass();
      expect(yield* latest).toBeNull();
      expect(bloatNotes(world)).toEqual([]);

      // Normal round 2 (+30k tokens, +20 items) stays quiet.
      observe(world, { runId: "run-2", tokens: 410_000, items: 180 });
      yield* quietPass();
      expect(yield* latest).toBeNull();
      expect(bloatNotes(world)).toEqual([]);

      // Back-to-back round 3 without an idle pass snapshots round 3's start and stays quiet.
      observe(world, { runId: "run-3", tokens: 415_000, items: 185 });
      yield* quietPass();
      expect(yield* baseline).toEqual({
        context: "ctx-1",
        runId: "run-3",
        baseItemCount: 185,
        baseTokens: 415_000,
      });
      expect(yield* latest).toBeNull();
      expect(bloatNotes(world)).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect(
  "a resumed implementer whose round 2 genuinely runs heavy raises with the current-run delta",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      yield* setup(identity("implementer"));
      // Round 1 bloats and raises b1.
      observe(world, { runId: "run-1", tokens: 410_000, items: 210 });
      yield* quietPass();
      expect(yield* latest).toMatchObject({ episode: "b1", clearedAt: null });
      expect(bloatNotes(world)).toEqual([]);

      // Round 1 ends idle; no delayed note is sent.
      observe(world, { tokens: 410_000, items: 210, idle: true });
      yield* quietPass();
      expect(bloatNotes(world)).toEqual([]);

      // Round 2 starts light (+10k tokens, +5 items), clearing b1 as recovered.
      observe(world, { runId: "run-2", tokens: 420_000, items: 215 });
      yield* quietPass();
      expect(yield* openBloat).toEqual([]);
      expect(bloatNotes(world)).toEqual([]);

      // Round 2 then burns +400k tokens inside round 2 -> raises b2 with current-run delta.
      observe(world, { runId: "run-2", tokens: 820_000, items: 245 });
      yield* quietPass();
      expect(yield* latest).toMatchObject({
        episode: "b2",
        clearedAt: null,
        detail: {
          tokens: 410_000,
          items: 35,
          context: "ctx-1",
          message: "410k tokens · 35 items",
        },
      });
      expect(bloatNotes(world)).toEqual([]);

      // Round 2 ends idle, then round 3 immediately runs +200 items before the first tick -> raises b3.
      observe(world, { tokens: 820_000, items: 245, idle: true });
      yield* quietPass();
      observe(world, { runId: "run-3", tokens: 840_000, items: 445 });
      yield* quietPass();
      expect(yield* latest).toMatchObject({
        episode: "b3",
        clearedAt: null,
        detail: {
          tokens: 20_000,
          items: 200,
          context: "ctx-1",
          message: "20k tokens · 200 items",
        },
      });
      expect(bloatNotes(world)).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect(
  "four resumed implementers starting new rounds simultaneously produce zero wakeups",
  () => {
    const workers = ["thread:impl-1", "thread:impl-2", "thread:impl-3", "thread:impl-4"] as const;
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      resetWatchdogForTests();
      resetLiveRolesForTests();
      for (const [idx, threadId] of workers.entries()) {
        yield* member(threadId, ROOT, ROOT, {
          taskId: `task-impl-${idx + 1}`,
          ...identity("implementer"),
        });
        noteActivity(threadId, 1);
        observe(world, {
          threadId,
          context: `ctx-impl-${idx + 1}`,
          tokens: 347_000 + idx * 25_000,
          items: 160 + idx * 15,
          idle: true,
        });
      }
      yield* quietPass();
      expect(bloatNotes(world)).toEqual([]);

      for (const [idx, threadId] of workers.entries()) {
        observe(world, {
          threadId,
          context: `ctx-impl-${idx + 1}`,
          runId: `run-13-${idx + 1}`,
          tokens: 347_000 + idx * 25_000 + 28_000,
          items: 160 + idx * 15 + 18,
        });
      }
      yield* quietPass();
      expect(bloatNotes(world)).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect(
  "legacy bloat_ctx JSON without runId or baseTokens upgrades without double-alerting",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* setup();
      yield* store.setMeta(
        `bloat_ctx:${WORKER}`,
        JSON.stringify({ context: "ctx-1", baseItemCount: 0 }),
      );
      yield* store.todos.raiseFlag({
        threadId: WORKER,
        kind: KIND,
        episode: "b1",
        detail: { tokens: 410_000, items: 10, context: "ctx-1", message: "260k tokens · 10 items" },
      });
      observe(world, { runId: "run-legacy", tokens: 420_000, items: 15 });
      yield* quietPass();
      expect(yield* baseline).toEqual({
        context: "ctx-1",
        runId: "run-legacy",
        baseItemCount: 0,
        baseTokens: 0,
      });
      expect((yield* latest)?.episode).toBe("b1");
      expect(bloatNotes(world)).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect("mid-run compaction lowers baseTokens so subsequent +400k growth still fires", () => {
  const world = new Phase3World().idle(ROOT).idle(WORKER);
  return Effect.gen(function* () {
    yield* setup(identity("implementer"));
    observe(world, { tokens: 380_000, items: 160, idle: true });
    yield* quietPass();
    observe(world, { runId: "run-2", tokens: 60_000, items: 165 });
    yield* quietPass();
    expect(yield* baseline).toEqual({
      context: "ctx-1",
      runId: "run-2",
      baseItemCount: 160,
      baseTokens: 60_000,
    });
    expect(bloatNotes(world)).toEqual([]);
    observe(world, { runId: "run-2", tokens: 460_000, items: 180 });
    yield* quietPass();
    expect(yield* latest).toMatchObject({
      episode: "b1",
      detail: { tokens: 400_000, items: 20, message: "400k tokens · 20 items" },
    });
    expect(bloatNotes(world)).toEqual([]);
  }).pipe(provide(world));
});

it.effect(
  "a pre-existing resumed implementer first seen active in round 13 or with legacy bloat_ctx does not false-alarm",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* setup(identity("implementer"));
      world.run(WORKER, { id: "run-12", ordinal: 12, status: "completed" });
      world.run(WORKER, {
        id: "run-13",
        ordinal: 13,
        status: "running",
        activeAttemptId: "att-13",
      } as never);
      observe(world, { runId: "run-13", items: 200 });
      world.providerTurns.set(WORKER, [
        {
          runAttemptId: "att-12",
          tokenUsage: { usedTokens: 380_000, updatedAt: "2026-12-07T00:00:00.000Z" },
        },
        {
          runAttemptId: "att-13",
          tokenUsage: { usedTokens: 395_000, updatedAt: "2026-12-07T00:01:00.000Z" },
        },
      ] as never);
      world.turnItems.set(
        WORKER,
        Array.from({ length: 12 }, () => ({ type: "tool_call", status: "completed" })),
      );
      yield* quietPass();
      expect(yield* latest).toBeNull();
      expect(bloatNotes(world)).toEqual([]);
      expect(yield* baseline).toEqual({
        context: "ctx-1",
        runId: "run-13",
        baseItemCount: 188,
        baseTokens: 380_000,
      });

      // Legacy bloat_ctx without runId/baseTokens and without an existing flag also does not false-alarm.
      yield* store.setMeta(
        `bloat_ctx:${WORKER}`,
        JSON.stringify({ context: "ctx-1", baseItemCount: 0 }),
      );
      yield* quietPass();
      expect(yield* latest).toBeNull();
      expect(bloatNotes(world)).toEqual([]);
      expect(yield* baseline).toEqual({
        context: "ctx-1",
        runId: "run-13",
        baseItemCount: 188,
        baseTokens: 380_000,
      });
    }).pipe(provide(world));
  },
);

it.effect(
  "back-to-back run-1 to run-2 catches genuine +400k/+200 growth before the first poll of run-2",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      yield* setup(identity("implementer"));
      world.run(WORKER, {
        id: "run-1",
        ordinal: 1,
        status: "running",
        activeAttemptId: "att-1",
      } as never);
      observe(world, { runId: "run-1", items: 100 });
      world.providerTurns.set(WORKER, [
        {
          runAttemptId: "att-1",
          tokenUsage: { usedTokens: 120_000, updatedAt: "2026-12-07T00:00:00.000Z" },
        },
      ] as never);
      yield* quietPass();
      expect(bloatNotes(world)).toEqual([]);

      // run-1 finishes at 380k/160 and run-2 immediately burns +400k tokens and +200 items before the next tick.
      world.run(WORKER, { id: "run-1", ordinal: 1, status: "completed" });
      world.run(WORKER, {
        id: "run-2",
        ordinal: 2,
        status: "running",
        activeAttemptId: "att-2",
      } as never);
      observe(world, { runId: "run-2", items: 360 });
      world.providerTurns.set(WORKER, [
        {
          runAttemptId: "att-1",
          tokenUsage: { usedTokens: 380_000, updatedAt: "2026-12-07T00:01:00.000Z" },
        },
        {
          runAttemptId: "att-2",
          tokenUsage: { usedTokens: 780_000, updatedAt: "2026-12-07T00:02:00.000Z" },
        },
      ] as never);
      world.turnItems.set(
        WORKER,
        Array.from({ length: 200 }, () => ({ type: "tool_call", status: "completed" })),
      );
      yield* quietPass();
      expect(yield* latest).toMatchObject({
        episode: "b1",
        clearedAt: null,
        detail: {
          tokens: 400_000,
          items: 200,
          message: "400k tokens · 200 items",
        },
      });
      expect(bloatNotes(world)).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect(
  "mid-run provider-thread attach preserves baseItemCount so items before attach are still counted",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      yield* setup();
      observe(world, { context: null, runId: "run-1", items: 130, tokens: null });
      yield* quietPass();
      expect(yield* baseline).toEqual({
        context: "none",
        runId: "run-1",
        baseItemCount: 0,
        baseTokens: null,
      });
      expect(bloatNotes(world)).toEqual([]);

      // Provider thread attaches mid-run on the same run-1 once itemCount hits 200.
      observe(world, { context: "prov-1", runId: "run-1", items: 200, tokens: 90_000 });
      yield* quietPass();
      expect(yield* baseline).toEqual({
        context: "prov-1",
        runId: "run-1",
        baseItemCount: 0,
        baseTokens: 0,
      });
      expect(yield* latest).toMatchObject({
        episode: "b1",
        clearedAt: null,
        detail: { tokens: 90_000, items: 200, context: "prov-1" },
      });
      expect(bloatNotes(world)).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect(
  "unknown token usage stays null rather than 0 and anchors cleanly when the first sample arrives on a resumed thread",
  () => {
    const world = new Phase3World().idle(ROOT).idle(WORKER);
    return Effect.gen(function* () {
      yield* setup(identity("implementer"));
      observe(world, { items: 160, tokens: null, idle: true });
      yield* quietPass();
      expect(yield* baseline).toEqual({
        context: "ctx-1",
        runId: null,
        baseItemCount: 160,
        baseTokens: null,
      });

      world.run(WORKER, { id: "run-1", ordinal: 1, status: "completed" });
      world.run(WORKER, { id: "run-2", ordinal: 2, status: "running" });
      observe(world, { runId: "run-2", items: 165, tokens: null });
      yield* quietPass();
      expect(yield* baseline).toEqual({
        context: "ctx-1",
        runId: "run-2",
        baseItemCount: 160,
        baseTokens: null,
      });
      expect(bloatNotes(world)).toEqual([]);

      // First token sample arrives at 380k on this resumed multi-round thread: anchors to 380k, not 0.
      observe(world, { runId: "run-2", items: 170, tokens: 380_000 });
      yield* quietPass();
      expect(yield* baseline).toEqual({
        context: "ctx-1",
        runId: "run-2",
        baseItemCount: 160,
        baseTokens: 380_000,
      });
      expect(yield* latest).toBeNull();
      expect(bloatNotes(world)).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect(
  "mid-run compaction with prior-run provider turns keeps baseTokens clamped downward and catches subsequent +400k growth",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    return Effect.gen(function* () {
      yield* setup(identity("implementer"));
      world.run(WORKER, { id: "run-1", ordinal: 1, status: "completed" });
      world.run(WORKER, {
        id: "run-2",
        ordinal: 2,
        status: "running",
        activeAttemptId: "att-2",
      } as never);
      observe(world, { runId: "run-2", items: 165 });
      world.providerTurns.set(WORKER, [
        {
          runAttemptId: "att-1",
          tokenUsage: { usedTokens: 380_000, updatedAt: "2026-12-07T00:00:00.000Z" },
        },
        {
          runAttemptId: "att-2",
          tokenUsage: { usedTokens: 60_000, updatedAt: "2026-12-07T00:01:00.000Z" },
        },
      ] as never);
      world.turnItems.set(
        WORKER,
        Array.from({ length: 5 }, () => ({ type: "tool_call", status: "completed" })),
      );
      yield* quietPass();
      expect(yield* baseline).toEqual({
        context: "ctx-1",
        runId: "run-2",
        baseItemCount: 160,
        baseTokens: 60_000,
      });
      expect(bloatNotes(world)).toEqual([]);

      // Later in the same run, context grows from 60k to 460k (+400k): priorRunTokens (380k) must NOT raise baseTokens.
      observe(world, { runId: "run-2", items: 180 });
      world.providerTurns.set(WORKER, [
        {
          runAttemptId: "att-2",
          tokenUsage: { usedTokens: 460_000, updatedAt: "2026-12-07T00:02:00.000Z" },
        },
        {
          runAttemptId: "att-1",
          tokenUsage: { usedTokens: 380_000, updatedAt: "2026-12-07T00:00:00.000Z" },
        },
      ] as never);
      yield* quietPass();
      expect(yield* baseline).toEqual({
        context: "ctx-1",
        runId: "run-2",
        baseItemCount: 160,
        baseTokens: 60_000,
      });
      expect(yield* latest).toMatchObject({
        episode: "b1",
        detail: { tokens: 400_000, items: 20, message: "400k tokens · 20 items" },
      });
      expect(bloatNotes(world)).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect(
  "omits providerTurns when activeProviderThreadId is null and uses single-row usage polling in steady state",
  () => {
    const world = new Phase3World().idle(ROOT).working(WORKER);
    const calls: Array<{
      readonly slices: ReadonlyArray<string>;
      readonly latestOnly: boolean | undefined;
    }> = [];
    const baseLayer = Layer.mergeAll(layerWithRoots([ROOT]), world.layer);
    const spyLayer = Layer.effect(
      ThreadManagementService.ThreadManagementService,
      Effect.gen(function* () {
        const inner = yield* ThreadManagementService.ThreadManagementService;
        return {
          ...inner,
          getThreadRecords: (threadId, slices, opts) => {
            calls.push({
              slices: [...slices],
              latestOnly: opts?.latestProviderTurnUsageOnly,
            });
            return inner.getThreadRecords(threadId, slices, opts);
          },
        };
      }),
    ).pipe(Layer.provide(baseLayer));

    return Effect.gen(function* () {
      yield* setup(identity("implementer"));
      // Historical provider turns exist on the thread, but activeProviderThreadId is null.
      observe(world, { runId: "run-1", context: null, items: 10 });
      world.providerTurns.set(WORKER, [
        {
          runAttemptId: "att-old",
          tokenUsage: { usedTokens: 380_000, updatedAt: "2026-12-07T00:00:00.000Z" },
        },
      ] as never);

      yield* quietPass();
      expect(yield* baseline).toEqual({
        context: "none",
        runId: "run-1",
        baseItemCount: 0,
        baseTokens: null,
      });
      expect(calls.at(-1)?.slices).not.toContain("providerTurns");

      // Attach provider thread without token usage yet: repeated polls stay O(1) while waiting for the first sample.
      observe(world, { runId: "run-1", context: "ctx-1", items: 12, tokens: null });
      yield* quietPass();
      calls.length = 0;
      observe(world, { runId: "run-1", context: "ctx-1", items: 14, tokens: null });
      yield* quietPass();
      expect(calls).toEqual([{ slices: ["providerTurns"], latestOnly: true }]);

      // First token sample arrives -> initializes baseTokens once, then steady-state polls stay O(1).
      observe(world, { runId: "run-1", context: "ctx-1", items: 15, tokens: 40_000 });
      yield* quietPass();
      calls.length = 0;
      observe(world, { runId: "run-1", context: "ctx-1", items: 20, tokens: 55_000 });
      yield* quietPass();
      expect(calls).toEqual([{ slices: ["providerTurns"], latestOnly: true }]);
    }).pipe(Effect.provide(Layer.merge(baseLayer, spyLayer)));
  },
);
