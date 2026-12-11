import { describe, expect, it } from "@effect/vitest";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";

import {
  makeThreadCache,
  nativeProgressCache,
  noteTreeEvent,
  readShellFacts,
  readShellFactsMany,
  resetTreeCache,
  resetTreeCacheForTests,
  shellFactsCache,
  shellFactsOf,
  subagentKey,
  subagentStatusCache,
  treeCacheRetainedForTests,
  type NodeShellFacts,
  type UnitCount,
} from "./treeCache.ts";

const sampleFacts: NodeShellFacts = {
  title: "Worker",
  providerInstanceId: "claudeAgent",
  modelInstanceId: "claudeAgent",
  model: "claude-sonnet",
  status: "running",
  activityRunStatus: "running",
  activityRunStartedAtMs: null,
  activeRunId: "run-1",
  updatedAtMs: 1_000,
  blockedOnThreadWait: false,
  deleted: false,
  pendingRequestKind: null,
  pendingRequest: null,
  activeBackground: 0,
  activeSubagents: 0,
  backgroundTasks: [],
  watchedPullRequests: [],
};

const sampleProgress: UnitCount = { done: 2, total: 5 };

const eventFor = (
  threadId: string,
  type: OrchestrationV2DomainEvent["type"],
  payload: Record<string, unknown> = {},
  occurredAtMs = 2_000,
): OrchestrationV2DomainEvent =>
  ({
    threadId,
    type,
    payload,
    occurredAt: DateTime.makeUnsafe(occurredAtMs),
  }) as unknown as OrchestrationV2DomainEvent;

describe("makeThreadCache", () => {
  it.effect("returns cached value on hit without calling read again", () =>
    Effect.gen(function* () {
      const cache = makeThreadCache<number>();
      let reads = 0;
      const read = Effect.sync(() => {
        reads += 1;
        return 42;
      });

      const first = yield* cache.get("t1", read, () => true);
      const second = yield* cache.get("t1", read, () => true);

      expect(first).toBe(42);
      expect(second).toBe(42);
      expect(reads).toBe(1);
      expect(cache.retained()).toEqual({ entries: 1, inFlight: 0 });
    }),
  );

  it.effect("drops stale result when invalidate runs while a read is in flight", () =>
    Effect.gen(function* () {
      const cache = makeThreadCache<string>();
      const started = yield* Deferred.make<void>();
      const release = yield* Deferred.make<string>();
      let reads = 0;

      const fiber = yield* Effect.forkChild(
        cache.get(
          "t1",
          Effect.gen(function* () {
            reads += 1;
            yield* Deferred.succeed(started, undefined);
            return yield* Deferred.await(release);
          }),
          () => true,
        ),
      );

      yield* Deferred.await(started);
      expect(cache.retained()).toEqual({ entries: 0, inFlight: 1 });

      cache.invalidate("t1");
      yield* Deferred.succeed(release, "stale");
      expect(yield* Fiber.join(fiber)).toBe("stale");
      expect(cache.retained()).toEqual({ entries: 0, inFlight: 0 });

      const fresh = yield* cache.get(
        "t1",
        Effect.sync(() => {
          reads += 1;
          return "fresh";
        }),
        () => true,
      );
      expect(fresh).toBe("fresh");
      expect(reads).toBe(2);
      expect(cache.retained()).toEqual({ entries: 1, inFlight: 0 });
    }),
  );

  it.effect(
    "drops stale result when clear runs while a read is in flight and cleans up inFlight",
    () =>
      Effect.gen(function* () {
        const cache = makeThreadCache<string>();
        const started = yield* Deferred.make<void>();
        const release = yield* Deferred.make<string>();
        let reads = 0;

        const fiber = yield* Effect.forkChild(
          cache.get(
            "t1",
            Effect.gen(function* () {
              reads += 1;
              yield* Deferred.succeed(started, undefined);
              return yield* Deferred.await(release);
            }),
            () => true,
          ),
        );

        yield* Deferred.await(started);
        expect(cache.retained()).toEqual({ entries: 0, inFlight: 1 });

        cache.clear();
        expect(cache.retained()).toEqual({ entries: 0, inFlight: 0 });

        yield* Deferred.succeed(release, "stale-before-clear");
        expect(yield* Fiber.join(fiber)).toBe("stale-before-clear");
        expect(cache.retained()).toEqual({ entries: 0, inFlight: 0 });

        const next = yield* cache.get(
          "t1",
          Effect.sync(() => {
            reads += 1;
            return "after-clear";
          }),
          () => true,
        );
        expect(next).toBe("after-clear");
        expect(reads).toBe(2);
        expect(cache.retained()).toEqual({ entries: 1, inFlight: 0 });
      }),
  );

  it.effect("evicts least recently used entry when exceeding maxEntries", () =>
    Effect.gen(function* () {
      const cache = makeThreadCache<string>(2);
      const reads: Array<string> = [];
      const readKey = (k: string) =>
        cache.get(
          k,
          Effect.sync(() => {
            reads.push(k);
            return `val-${k}`;
          }),
          () => true,
        );

      yield* readKey("A");
      yield* readKey("B");
      // Hit A to refresh its recency so B is oldest.
      yield* readKey("A");
      // Insert C; should evict B, keeping A and C.
      yield* readKey("C");

      expect(reads).toEqual(["A", "B", "C"]);
      expect(cache.retained()).toEqual({ entries: 2, inFlight: 0 });

      // A is still cached; B must be re-read.
      yield* readKey("A");
      expect(reads).toEqual(["A", "B", "C"]);

      yield* readKey("B");
      expect(reads).toEqual(["A", "B", "C", "B"]);
    }),
  );

  it.effect("does not store value when keep returns false", () =>
    Effect.gen(function* () {
      const cache = makeThreadCache<string | null>();
      let reads = 0;

      const first = yield* cache.get(
        "t1",
        Effect.sync(() => {
          reads += 1;
          return null;
        }),
        (value) => value !== null,
      );
      const second = yield* cache.get(
        "t1",
        Effect.sync(() => {
          reads += 1;
          return "ok";
        }),
        (value) => value !== null,
      );

      expect(first).toBeNull();
      expect(second).toBe("ok");
      expect(reads).toBe(2);
      expect(cache.retained()).toEqual({ entries: 1, inFlight: 0 });
    }),
  );

  it.effect("propagates error on failed read, stores nothing, and clears inFlight", () =>
    Effect.gen(function* () {
      const cache = makeThreadCache<string>();
      const exit = yield* Effect.exit(cache.get("t1", Effect.fail("boom"), () => true));

      expect(Exit.isFailure(exit)).toBe(true);
      expect(cache.retained()).toEqual({ entries: 0, inFlight: 0 });
    }),
  );
});

describe("noteTreeEvent", () => {
  const cases: ReadonlyArray<{
    readonly name: string;
    readonly event: OrchestrationV2DomainEvent;
    readonly dropsShell: boolean;
    readonly dropsNative: boolean;
  }> = [
    {
      name: "plan.updated keeps facts and drops native progress",
      event: eventFor("t1", "plan.updated", { kind: "proposed_plan" }),
      dropsShell: false,
      dropsNative: true,
    },
    {
      name: "a todo_list item keeps facts and drops native progress",
      event: eventFor("t1", "turn-item.updated", { type: "todo_list" }),
      dropsShell: false,
      dropsNative: true,
    },
    {
      name: "an assistant_message item keeps both",
      event: eventFor("t1", "turn-item.updated", { type: "assistant_message" }),
      dropsShell: false,
      dropsNative: false,
    },
    ...(["message.updated", "provider-turn.updated", "node.updated"] as const).map((type) => ({
      name: `${type} keeps both`,
      event: eventFor("t1", type, { id: "x" }),
      dropsShell: false,
      dropsNative: false,
    })),
    {
      name: "an assistant message.updated keeps both",
      event: eventFor("t1", "message.updated", { role: "assistant", createdBy: "provider" }),
      dropsShell: false,
      dropsNative: false,
    },
    {
      name: "a user-authored message.updated drops facts only",
      event: eventFor("t1", "message.updated", { role: "user", createdBy: "user" }),
      dropsShell: true,
      dropsNative: false,
    },
    ...(
      [
        "command_execution",
        "dynamic_tool",
        "subagent",
        "file_change",
        "file_search",
        "web_search",
        "compaction",
        "user_input_request",
        "approval_request",
        "secret_request",
        "link_request",
        "error",
      ] as const
    ).map((type) => ({
      name: `a ${type} item drops facts only`,
      event: eventFor("t1", "turn-item.updated", { type }),
      dropsShell: true,
      dropsNative: false,
    })),
    {
      name: "run.created drops both caches",
      event: eventFor("t1", "run.created"),
      dropsShell: true,
      dropsNative: true,
    },
    {
      name: "run.updated drops both caches",
      event: eventFor("t1", "run.updated"),
      dropsShell: true,
      dropsNative: true,
    },
    {
      name: "thread.deleted drops both caches",
      event: eventFor("t1", "thread.deleted"),
      dropsShell: true,
      dropsNative: true,
    },
    ...(
      [
        "provider-thread.updated",
        "runtime-request.updated",
        "run.background-work-cancelled",
        "run.output-submitted",
        "subagent.updated",
        "provider-session.attached",
        "provider-session.updated",
        "provider-session.detached",
        "thread.metadata-updated",
        "thread.model-selection-updated",
        "thread.provider-switched",
        "thread.pull-request-link-updated",
        "thread.pull-request-synced",
      ] as const
    ).map((type) => ({
      name: `${type} drops facts only`,
      event: eventFor("t1", type),
      dropsShell: true,
      dropsNative: false,
    })),
  ];

  it.effect.each(cases)("$name", (tc) =>
    Effect.gen(function* () {
      resetTreeCacheForTests();
      yield* shellFactsCache.get("t1", Effect.succeed(sampleFacts), () => true);
      yield* nativeProgressCache.get("t1", Effect.succeed(sampleProgress), () => true);
      expect(treeCacheRetainedForTests()).toEqual({
        shell: { entries: 1, inFlight: 0 },
        native: { entries: 1, inFlight: 0 },
      });

      noteTreeEvent(tc.event);

      expect(treeCacheRetainedForTests()).toEqual({
        shell: { entries: tc.dropsShell ? 0 : 1, inFlight: 0 },
        native: { entries: tc.dropsNative ? 0 : 1, inFlight: 0 },
      });
      if (!tc.dropsShell) {
        expect(shellFactsCache.peek("t1")?.value).toEqual({ ...sampleFacts, updatedAtMs: 2_000 });
      }
    }),
  );

  it.effect("a kept entry's updatedAtMs only moves forward", () =>
    Effect.gen(function* () {
      resetTreeCacheForTests();
      yield* shellFactsCache.get("t1", Effect.succeed(sampleFacts), () => true);
      noteTreeEvent(eventFor("t1", "message.updated", {}, 500));
      expect(shellFactsCache.peek("t1")?.value).toBe(sampleFacts);
      noteTreeEvent(eventFor("t1", "message.updated", {}, 3_000));
      expect(shellFactsCache.peek("t1")?.value?.updatedAtMs).toBe(3_000);
    }),
  );

  it.effect("a kept event during a read leaves that read uncached", () =>
    Effect.gen(function* () {
      resetTreeCacheForTests();
      const gate = yield* Deferred.make<void>();
      const fiber = yield* shellFactsCache
        .get("t1", Deferred.await(gate).pipe(Effect.as(sampleFacts)), () => true)
        .pipe(Effect.forkChild);
      yield* Effect.yieldNow;
      noteTreeEvent(eventFor("t1", "message.updated", {}, 3_000));
      yield* Deferred.succeed(gate, undefined);
      expect(yield* Fiber.join(fiber)).toBe(sampleFacts);
      expect(treeCacheRetainedForTests().shell).toEqual({ entries: 0, inFlight: 0 });
    }),
  );

  it.effect("resetTreeCache clears both caches", () =>
    Effect.gen(function* () {
      resetTreeCacheForTests();
      yield* shellFactsCache.get("t1", Effect.succeed(sampleFacts), () => true);
      yield* nativeProgressCache.get("t1", Effect.succeed(sampleProgress), () => true);
      resetTreeCache();
      expect(treeCacheRetainedForTests()).toEqual({
        shell: { entries: 0, inFlight: 0 },
        native: { entries: 0, inFlight: 0 },
      });
    }),
  );
});

describe("shellFactsOf", () => {
  it("extracts shell facts including pendingRequestKind and activeBackground", () => {
    const base = {
      title: "Lead",
      providerInstanceId: "claudeAgent",
      modelSelection: { instanceId: "claudeAgent", model: "claude-opus" },
      status: "running",
      activityRunStatus: "waiting",
      activeRunId: "run-1",
      updatedAt: DateTime.makeUnsafe(5_000),
      blockedOnThreadWait: true,
      deletedAt: null,
      pendingRuntimeRequest: null,
      pendingBackgroundTasks: [
        {
          taskId: "outliving:bg-1",
          kind: "command",
          command: "vp test",
          runId: "run-1",
          awaited: true,
        },
        { taskId: "bg-2", kind: "subagent", description: "child" },
        { taskId: "bg-3", kind: "monitor", description: "tail logs" },
      ],
      pullRequests: [
        { url: "https://x/pull/1", number: 1, watch: { since: "now" } },
        { url: "https://x/pull/2", number: 2 },
      ],
    };

    expect(shellFactsOf(base as never)).toEqual({
      title: "Lead",
      providerInstanceId: "claudeAgent",
      modelInstanceId: "claudeAgent",
      model: "claude-opus",
      status: "running",
      activityRunStatus: "waiting",
      activityRunStartedAtMs: null,
      activeRunId: "run-1",
      updatedAtMs: 5_000,
      blockedOnThreadWait: true,
      deleted: false,
      pendingRequestKind: null,
      pendingRequest: null,
      activeBackground: 2,
      activeSubagents: 1,
      backgroundTasks: [
        {
          taskId: "outliving:bg-1",
          kind: "command",
          title: "vp test",
          identity: "bg-1",
          awaited: true,
          runId: "run-1",
        },
        {
          taskId: "bg-3",
          kind: "monitor",
          title: "tail logs",
          identity: "bg-3",
          awaited: false,
          runId: null,
        },
      ],
      watchedPullRequests: [{ url: "https://x/pull/1", number: 1 }],
    });

    const bare = { ...base, pendingBackgroundTasks: [], pullRequests: [] };
    const [one, two] = [shellFactsOf(bare as never), shellFactsOf(bare as never)];
    expect(one.backgroundTasks).toBe(two.backgroundTasks);
    expect(one.watchedPullRequests).toBe(two.watchedPullRequests);

    expect(
      shellFactsOf({
        ...base,
        pendingRuntimeRequest: { id: "req-1", kind: "user_input" },
      } as never),
    ).toMatchObject({
      pendingRequestKind: "user_input",
      pendingRequest: { id: "req-1", kind: "user_input" },
    });

    expect(
      shellFactsOf({ ...base, pendingRuntimeRequest: { kind: "command_approval" } } as never)
        .pendingRequestKind,
    ).toBe("approval");
  });

  it("never counts running agents as background work", () => {
    const shell = (pendingBackgroundTasks: ReadonlyArray<{ taskId: string; kind: string }>) =>
      ({
        title: "Lead",
        providerInstanceId: "claudeAgent",
        modelSelection: { instanceId: "claudeAgent", model: "claude-opus" },
        status: "running",
        activityRunStatus: null,
        activeRunId: null,
        updatedAt: DateTime.makeUnsafe(5_000),
        deletedAt: null,
        pendingRuntimeRequest: null,
        pendingBackgroundTasks,
        pullRequests: [],
      }) as never;

    const agentsOnly = shellFactsOf(
      shell([
        { taskId: "delegated", kind: "subagent" },
        { taskId: "native", kind: "subagent" },
      ]),
    );
    expect(agentsOnly).toMatchObject({
      activeBackground: 0,
      activeSubagents: 2,
      backgroundTasks: [],
    });

    const mixed = shellFactsOf(
      shell([
        { taskId: "delegated", kind: "subagent" },
        { taskId: "c", kind: "command" },
        { taskId: "m", kind: "monitor" },
        { taskId: "b", kind: "background_task" },
      ]),
    );
    expect(mixed).toMatchObject({ activeBackground: 3, activeSubagents: 1 });
    expect(mixed.backgroundTasks.map((task) => task.taskId)).toEqual(["c", "m", "b"]);
  });
});

describe("readShellFactsMany", () => {
  const shellOf = (id: string, over: Record<string, unknown> = {}) => ({
    id,
    title: id,
    providerInstanceId: "claudeAgent",
    modelSelection: { instanceId: "claudeAgent", model: "claude-sonnet" },
    status: "idle",
    activityRunStatus: null,
    activeRunId: null,
    updatedAt: DateTime.makeUnsafe(1_000),
    deletedAt: null,
    archivedAt: null,
    pendingRuntimeRequest: null,
    pendingBackgroundTasks: [],
    pullRequests: [],
    ...over,
  });

  const fakeThreads = (input: {
    readonly known: ReadonlySet<string>;
    readonly archived?: ReadonlySet<string>;
    readonly gate?: Effect.Effect<void>;
    readonly snapshot?: false | "fails";
  }) => {
    const batches: Array<ReadonlyArray<string>> = [];
    const singles: Array<string> = [];
    const shell = (id: string) =>
      shellOf(
        id,
        input.archived?.has(id) === true ? { archivedAt: "2026-12-01T00:00:00.000Z" } : {},
      );
    const threads = {
      getThreadShell: (id: string) =>
        Effect.sync(() => {
          singles.push(id);
          return input.known.has(id) ? shell(id) : null;
        }),
      ...(input.snapshot === false
        ? {}
        : {
            getShellSnapshot: ({ threadIds }: { readonly threadIds: ReadonlyArray<string> }) =>
              (input.gate ?? Effect.void).pipe(
                Effect.andThen(
                  Effect.suspend(() => {
                    batches.push([...threadIds]);
                    if (input.snapshot === "fails") return Effect.fail({ _tag: "Unavailable" });
                    const shells = threadIds.filter((id) => input.known.has(id)).map(shell);
                    return Effect.succeed({
                      threads: shells.filter((s) => s.archivedAt === null),
                      archivedThreads: shells.filter((s) => s.archivedAt !== null),
                    });
                  }),
                ),
              ),
          }),
    };
    return { threads: threads as never, batches, singles };
  };

  it.effect(
    "batches misses in chunks, serves warm reads from cache and re-reads after an event",
    () =>
      Effect.gen(function* () {
        resetTreeCacheForTests();
        const ids = Array.from({ length: 599 }, (_, index) => `t-${index}`);
        const fake = fakeThreads({ known: new Set(ids), archived: new Set(["t-7"]) });
        const cold = yield* readShellFactsMany(fake.threads, [...ids, "missing"]);
        expect(fake.batches.map((batch) => batch.length)).toEqual([250, 250, 100]);
        expect(fake.singles).toEqual([]);
        expect(cold.get("t-7")?.title).toBe("t-7");
        expect(cold.get("missing")).toBeNull();

        yield* readShellFactsMany(fake.threads, [...ids, "missing"]);
        expect(fake.batches.slice(3)).toEqual([["missing"]]);

        noteTreeEvent(eventFor("t-5", "run.updated"));
        yield* readShellFactsMany(fake.threads, [...ids, "missing"]);
        expect(fake.batches.slice(4)).toEqual([["t-5", "missing"]]);
        expect(fake.singles).toEqual([]);
      }),
  );

  it.effect("never caches a batch an event overtook, and joins concurrent reads", () =>
    Effect.gen(function* () {
      resetTreeCacheForTests();
      const started = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      let gated = true;
      const fake = fakeThreads({
        known: new Set(["a", "b"]),
        gate: Effect.suspend(() => {
          if (!gated) return Effect.void;
          gated = false;
          return Deferred.succeed(started, undefined).pipe(Effect.andThen(Deferred.await(release)));
        }),
      });
      const leader = yield* Effect.forkChild(readShellFactsMany(fake.threads, ["a", "b"]));
      yield* Deferred.await(started);
      const joiner = yield* Effect.forkChild(readShellFacts(fake.threads as never, "b"), {
        startImmediately: true,
      });
      noteTreeEvent(eventFor("a", "run.updated"));
      yield* Deferred.succeed(release, undefined);
      expect((yield* Fiber.join(leader)).get("a")?.title).toBe("a");
      expect((yield* Fiber.join(joiner))?.title).toBe("b");
      expect(fake.batches).toEqual([["a", "b"]]);
      expect(fake.singles).toEqual([]);
      expect(treeCacheRetainedForTests().shell).toEqual({ entries: 1, inFlight: 0 });

      yield* readShellFactsMany(fake.threads, ["a", "b"]);
      expect(fake.batches).toEqual([["a", "b"], ["a"]]);
    }),
  );

  it.effect("falls back to one read per thread when the batch read fails or is missing", () =>
    Effect.gen(function* () {
      resetTreeCacheForTests();
      const failing = fakeThreads({ known: new Set(["a"]), snapshot: "fails" });
      const facts = yield* readShellFactsMany(failing.threads, ["a", "gone"]);
      expect(facts.get("a")?.title).toBe("a");
      expect(facts.get("gone")).toBeNull();
      expect(failing.singles).toEqual(["a", "gone"]);

      resetTreeCacheForTests();
      const plain = fakeThreads({ known: new Set(["a"]), snapshot: false });
      yield* readShellFactsMany(plain.threads, ["a", "a"]);
      yield* readShellFactsMany(plain.threads, ["a"]);
      expect(plain.singles).toEqual(["a"]);
    }),
  );
});

describe("subagentStatusCache", () => {
  it.effect("subagent.updated drops only that owner's task status", () =>
    Effect.gen(function* () {
      resetTreeCacheForTests();
      yield* subagentStatusCache.get(
        subagentKey("owner", "task-1"),
        Effect.succeed("running"),
        () => true,
      );
      yield* subagentStatusCache.get(
        subagentKey("other", "task-1"),
        Effect.succeed("running"),
        () => true,
      );
      noteTreeEvent(eventFor("owner", "subagent.updated", { id: "task-1", status: "completed" }));
      expect(subagentStatusCache.peek(subagentKey("owner", "task-1"))).toBeUndefined();
      expect(subagentStatusCache.peek(subagentKey("other", "task-1"))?.value).toBe("running");
      resetTreeCache();
      expect(subagentStatusCache.retained()).toEqual({ entries: 0, inFlight: 0 });
    }),
  );
});
