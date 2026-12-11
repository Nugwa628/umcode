import { beforeEach, describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";

import * as McpToolAccessTestkit from "../../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import { turnsUsage } from "../../workflows/driver.ts";
import * as Bus from "../bus.ts";
import { resetLiveRolesForTests, setProviders } from "../roles/cache.ts";
import { layerMemory, OrchStore } from "../store.ts";
import { fakeProvider } from "../testkit.ts";
import { resetTreeCacheForTests } from "../treeCache.ts";
import {
  burnRetainedForTests,
  invalidateThreadBurn,
  noteBurnEvent,
  publishBurn,
  resetBurnForTests,
  threadBurn,
  threadBurnOf,
  treeBurn,
} from "./burn.ts";

const done = (id: string, attempt: string | null, tokens: number, over: object = {}) => ({
  id,
  runAttemptId: attempt,
  status: "completed",
  turnTokenUsage: { usageStatus: "complete", inputTokens: tokens, outputTokens: 0 },
  ...over,
});

const records = (
  providerTurns: ReadonlyArray<object>,
  runs: ReadonlyArray<readonly [run: string, instance: string, model: string]> = [],
  attempts: ReadonlyArray<readonly [attempt: string, run: string]> = [],
) => ({
  providerTurns: providerTurns as never,
  attempts: attempts.map(([id, runId]) => ({ id, runId })),
  runs: runs.map(([id, instanceId, model]) => ({ id, modelSelection: { instanceId, model } })),
});

const SHELL = { instanceId: "claudeAgent", model: "claude-sonnet" };

// Burn reads its fallback selection through the shell-facts cache.
beforeEach(() => resetTreeCacheForTests());

describe("threadBurnOf", () => {
  it("attributes turns through attempt and run, and falls back to the shell for a null attempt", () => {
    const burn = threadBurnOf(
      records(
        [done("t1", "a1", 100), done("t2", "a2", 50), done("t3", null, 7)],
        [
          ["r1", "claudeAgent", "claude-opus"],
          ["r2", "codex", "gpt-5"],
        ],
        [
          ["a1", "r1"],
          ["a2", "r2"],
        ],
      ),
      SHELL,
    );
    expect(burn).toEqual({
      tokens: 157,
      unknown: false,
      byModel: [
        { providerInstanceId: "claudeAgent", model: "claude-opus", tokens: 100, unknown: false },
        { providerInstanceId: "codex", model: "gpt-5", tokens: 50, unknown: false },
        { providerInstanceId: "claudeAgent", model: "claude-sonnet", tokens: 7, unknown: false },
      ],
    });
  });

  it("counts compaction, snapshot-only and duplicate turns the way turnsUsage does", () => {
    const turns = [
      done("t1", null, 40),
      done("t2", null, 999, { promptDropped: true }),
      {
        id: "t3",
        runAttemptId: null,
        status: "completed",
        tokenUsage: { inputTokens: 5, outputTokens: 6 },
      },
      done("t1", null, 40),
    ];
    const burn = threadBurnOf(records(turns), SHELL);
    expect(burn.tokens).toBe(51);
    expect(turnsUsage(turns.slice(0, 3) as never).tokens).toBe(burn.tokens);
  });

  it("marks a thread and all its rows unknown when any turn lacks counts", () => {
    const burn = threadBurnOf(
      records(
        [done("t1", "a1", 10), { id: "t2", runAttemptId: null, status: "running" }],
        [["r1", "codex", "gpt-5"]],
        [["a1", "r1"]],
      ),
      SHELL,
    );
    expect(burn.unknown).toBe(true);
    expect(burn.byModel.every((share) => share.unknown)).toBe(true);
    expect(threadBurnOf(records([]), SHELL)).toEqual({
      tokens: 0,
      unknown: true,
      byModel: [
        { providerInstanceId: "claudeAgent", model: "claude-sonnet", tokens: 0, unknown: true },
      ],
    });
  });

  it("uses the reported model and canonicalizes it against the instance catalog", () => {
    setProviders([
      {
        ...fakeProvider({ instanceId: "claudeAgent" }),
        models: [
          {
            slug: "claude-opus",
            name: "Opus",
            isCustom: false,
            capabilities: null,
            aliases: ["opus"],
          },
        ],
      } as never,
    ]);
    const burn = threadBurnOf(records([done("t1", null, 3, { model: "OPUS" })]), SHELL);
    expect(burn.byModel[0]).toMatchObject({ model: "claude-opus" });
    resetLiveRolesForTests();
  });
});

const perThread: Record<string, ReturnType<typeof records>> = {
  root: records([done("r-1", null, 1000)]),
  lead: records(
    [done("l-1", "la", 300), done("l-2", "lb", 200)],
    [
      ["lr1", "claudeAgent", "claude-opus"],
      ["lr2", "claudeAgent", "claude-opus"],
    ],
    [
      ["la", "lr1"],
      ["lb", "lr2"],
    ],
  ),
  "worker-a0": records(
    [done("w0-1", "wa", 20)],
    [["wr", "claudeAgent", "claude-opus"]],
    [["wa", "wr"]],
  ),
  "worker-a1": records([done("w1-1", "wb", 30)], [["wr", "codex", "gpt-5"]], [["wb", "wr"]]),
  gone: records([{ id: "g-1", runAttemptId: null, status: "running" }]),
};

const calls: Array<string> = [];

const threads = Layer.mock(ThreadManagementService.ThreadManagementService)({
  getThreadShell: (id) =>
    Effect.succeed({
      ...McpToolAccessTestkit.liveThreadShell(id),
      modelSelection: SHELL,
    } as never),
  getThreadRecords: (id) => {
    calls.push(id);
    return Effect.succeed(perThread[id] as never);
  },
});

it.effect(
  "sums a tree once per thread, keeps ended and deleted members, and subtotals scripts",
  () =>
    Effect.gen(function* () {
      resetBurnForTests();
      calls.length = 0;
      const store = yield* OrchStore;
      const add = (threadId: string, over: object) =>
        store.upsertMember({
          threadId,
          rootThreadId: "root",
          parentThreadId: "root",
          depth: 1,
          kind: "subagent",
          source: "delegate",
          ...over,
        });
      yield* add("lead", { roleSlug: "reviewer", roleSource: "orch_delegate" });
      yield* add("worker-a0", {
        kind: "script_worker",
        parentThreadId: "lead",
        scriptRunId: "run-1",
        callName: "fix",
        attempt: 0,
        roleSlug: "implementer",
        roleSource: "script_opt",
      });
      yield* add("worker-a1", {
        kind: "script_worker",
        parentThreadId: "lead",
        scriptRunId: "run-1",
        callName: "fix",
        attempt: 1,
        roleSlug: "implementer",
        roleSource: "script_opt",
      });
      yield* add("gone", {});
      yield* store.softDeleteMember("gone", "2026-12-04T12:00:00.000Z");
      const burn = yield* treeBurn("root");
      expect(burn.total).toEqual({ tokens: 1550, unknownThreads: 1, threads: 5 });
      expect(burn.scripts).toEqual({ tokens: 50, unknown: false, threads: 2 });
      expect(burn.byModel).toEqual([
        expect.objectContaining({
          model: "claude-sonnet",
          tokens: 1000,
          threads: 2,
          unknown: true,
        }),
        expect.objectContaining({ model: "claude-opus", tokens: 520, threads: 2, unknown: false }),
        expect.objectContaining({
          providerInstanceId: "codex",
          model: "gpt-5",
          tokens: 30,
          threads: 1,
        }),
      ]);
      expect(burn.byRole).toEqual([
        { roleSlug: null, isRoot: true, tokens: 1000, threads: 1, unknown: false },
        { roleSlug: "reviewer", isRoot: false, tokens: 500, threads: 1, unknown: false },
        { roleSlug: "implementer", isRoot: false, tokens: 50, threads: 2, unknown: false },
        { roleSlug: null, isRoot: false, tokens: 0, threads: 1, unknown: true },
      ]);
      const before = calls.length;
      yield* treeBurn("root");
      expect(calls.length).toBe(before);
      invalidateThreadBurn("lead", "root");
      yield* treeBurn("root");
      expect(calls.slice(before)).toEqual(["lead"]);
    }).pipe(Effect.provide(Layer.mergeAll(layerMemory, threads))),
);

it.effect("never caches a read that an invalidation overtook", () =>
  Effect.gen(function* () {
    resetBurnForTests();
    let tokens = 10;
    const gate = yield* Deferred.make<void>();
    const reading = yield* Deferred.make<void>();
    let held = true;
    const slow = Layer.mock(ThreadManagementService.ThreadManagementService)({
      getThreadShell: (id) =>
        Effect.succeed({
          ...McpToolAccessTestkit.liveThreadShell(id),
          modelSelection: SHELL,
        } as never),
      getThreadRecords: () => {
        const snapshot = records([done("t", null, tokens)]);
        if (!held) return Effect.succeed(snapshot as never);
        held = false;
        return Deferred.succeed(reading, undefined).pipe(
          Effect.andThen(Deferred.await(gate)),
          Effect.as(snapshot as never),
        );
      },
    });
    yield* Effect.gen(function* () {
      const stale = yield* Effect.forkChild(threadBurn("thread"));
      yield* Deferred.await(reading);
      tokens = 20;
      invalidateThreadBurn("thread", undefined);
      yield* Deferred.succeed(gate, undefined);
      expect((yield* Fiber.join(stale)).tokens).toBe(10);
      expect((yield* threadBurn("thread")).tokens).toBe(20);
      expect((yield* threadBurn("thread")).tokens).toBe(20);
      expect(burnRetainedForTests()).toEqual({ cache: 1, inFlight: 0 });
    }).pipe(Effect.provide(slow));
  }),
);

it("retains nothing for threads that never read burn", () => {
  resetBurnForTests();
  for (let index = 0; index < 1000; index++) invalidateThreadBurn(`standard-${index}`, undefined);
  expect(burnRetainedForTests()).toEqual({ cache: 0, inFlight: 0 });
});

it.effect(
  "follows run, attempt and turn events in place and re-reads only for an unknown attempt",
  () =>
    Effect.gen(function* () {
      resetBurnForTests();
      const reads: Array<string> = [];
      const live = Layer.mock(ThreadManagementService.ThreadManagementService)({
        getThreadShell: (id) =>
          Effect.succeed({
            ...McpToolAccessTestkit.liveThreadShell(id),
            modelSelection: SHELL,
          } as never),
        getThreadRecords: (id) => {
          reads.push(id);
          return Effect.succeed(
            records(
              [done("t1", "a1", 100)],
              [["r1", "claudeAgent", "claude-opus"]],
              [["a1", "r1"]],
            ) as never,
          );
        },
      });
      const event = (type: string, payload: object) =>
        ({ type, threadId: "thread", payload }) as never;
      yield* Effect.gen(function* () {
        expect((yield* threadBurn("thread")).tokens).toBe(100);
        noteBurnEvent(
          event("run.created", {
            id: "r2",
            modelSelection: { instanceId: "codex", model: "gpt-5" },
          }),
          "root",
        );
        noteBurnEvent(event("run-attempt.created", { id: "a2", runId: "r2" }), "root");
        noteBurnEvent(event("provider-turn.updated", done("t2", "a2", 50)), "root");
        const updated = yield* threadBurn("thread");
        expect(updated.tokens).toBe(150);
        expect(updated.byModel).toEqual(
          expect.arrayContaining([
            expect.objectContaining({ providerInstanceId: "codex", model: "gpt-5", tokens: 50 }),
            expect.objectContaining({ model: "claude-opus", tokens: 100 }),
          ]),
        );
        noteBurnEvent(event("provider-turn.updated", done("t1", "a1", 120)), "root");
        expect((yield* threadBurn("thread")).tokens).toBe(170);
        expect(reads).toEqual(["thread"]);

        noteBurnEvent(event("provider-turn.updated", done("t3", "a-unknown", 5)), "root");
        expect(burnRetainedForTests().cache).toBe(0);
        expect((yield* threadBurn("thread")).tokens).toBe(100);
        expect(reads).toEqual(["thread", "thread"]);
      }).pipe(Effect.provide(live));
    }),
);

const publishedOps = (publish: Effect.Effect<void>, count: number) =>
  Effect.gen(function* () {
    const feed = yield* Bus.subscribe;
    const collected = yield* Effect.forkChild(Stream.runCollect(Stream.take(feed, count)), {
      startImmediately: true,
    });
    yield* publish;
    Bus.publish({ type: "roles" });
    return [...(yield* Fiber.join(collected))];
  }).pipe(Effect.scoped);

it.effect("marks the tree only for roots whose token totals moved", () => {
  const live = Layer.mock(ThreadManagementService.ThreadManagementService)({
    getThreadShell: (id) =>
      Effect.succeed({
        ...McpToolAccessTestkit.liveThreadShell(id),
        modelSelection: SHELL,
      } as never),
    getThreadRecords: () => Effect.succeed(records([done("t1", null, 100)]) as never),
  });
  const event = (threadId: string, payload: object) =>
    ({ type: "provider-turn.updated", threadId, payload }) as never;
  return Effect.gen(function* () {
    resetBurnForTests();
    yield* threadBurn("moved");
    yield* threadBurn("steady");
    noteBurnEvent(event("moved", done("t1", null, 150)), "root-moved");
    noteBurnEvent(event("steady", done("t1", null, 100)), "root-steady");
    expect(yield* publishedOps(publishBurn, 2)).toEqual([
      { type: "ops", rootThreadId: "root-moved", sections: ["burn", "tree"] },
      { type: "ops", rootThreadId: "root-steady", sections: ["burn"] },
    ]);
    noteBurnEvent(event("moved", done("t1", null, 150)), "root-moved");
    expect(yield* publishedOps(publishBurn, 1)).toEqual([
      { type: "ops", rootThreadId: "root-moved", sections: ["burn"] },
    ]);
  }).pipe(Effect.provide(live));
});

it.effect("publishes nothing when no root is dirty", () =>
  Effect.gen(function* () {
    resetBurnForTests();
    expect(yield* publishedOps(publishBurn, 1)).toEqual([{ type: "roles" }]);
  }),
);

it.effect("reads a cached thread burn without a span or a record read", () => {
  const reads: Array<string> = [];
  const live = Layer.mock(ThreadManagementService.ThreadManagementService)({
    getThreadShell: (id) =>
      Effect.succeed({
        ...McpToolAccessTestkit.liveThreadShell(id),
        modelSelection: SHELL,
      } as never),
    getThreadRecords: (id) => {
      reads.push(id);
      return Effect.succeed(records([done("t1", null, 100)]) as never);
    },
  });
  const names: Array<string> = [];
  const tracer = Tracer.make({
    span: (options) => {
      names.push(options.name);
      return new Tracer.NativeSpan(options);
    },
  });
  return Effect.gen(function* () {
    resetBurnForTests();
    yield* threadBurn("thread");
    expect(names).toContain("OrchBurn.read");
    names.length = 0;
    expect((yield* threadBurn("thread")).tokens).toBe(100);
    expect(names).toEqual([]);
    expect(reads).toEqual(["thread"]);
  }).pipe(Effect.provide(live), Effect.withTracer(tracer));
});
