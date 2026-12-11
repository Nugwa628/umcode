import { expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";

import { linkOf } from "./context.ts";
import { computeHolds } from "./holds.ts";
import { endMember, member, Phase3World, seedTodos } from "./phase3.testkit.ts";
import { resetLiveRolesForTests, setProviders } from "./roles/cache.ts";
import { OrchStore, OrchStoreError, type MemberRow } from "./store.ts";
import { fakeProvider, layerWithRoots } from "./testkit.ts";
import { afterAgentWrite, logTodo, recheckKey, recheckSet, upsertTodo } from "./todos.ts";
import {
  noteTreeEvent,
  readShellFacts,
  resetTreeCacheForTests,
  shellFactsCache,
} from "./treeCache.ts";
import {
  clearQuietFlags,
  evaluateQuiet,
  noteActivity,
  quietNoteText,
  quietPass,
  recheckScan,
  refreshLiveWork,
  resetWatchdogForTests as resetWatchdogState,
} from "./watchdog.ts";

// Tests mutate fake shells without events and treat this reset as a restart, which empties the tree cache too.
const resetWatchdogForTests = () => {
  resetWatchdogState();
  resetTreeCacheForTests();
};

const ROOT = "thread:dog-root";
const CHILD = "thread:dog-child";
const T0 = 1_800_000_000_000;
const QUIET = 9 * 60_000;

const provide = (world: Phase3World) =>
  Effect.provide(Layer.mergeAll(layerWithRoots([ROOT]), world.layer));

const setup = (world: Phase3World, over: Partial<Parameters<typeof member>[3]> = {}) =>
  Effect.gen(function* () {
    resetWatchdogForTests();
    resetLiveRolesForTests();
    const row = yield* member(CHILD, ROOT, ROOT, { taskId: "task-dog", ...over });
    noteActivity(CHILD, T0);
    return row;
  });

// Reads fresh facts each call, since these tests mutate shells without events.
const evaluate = (row: MemberRow, quietAfterMs: number, nowMs: number) =>
  Effect.gen(function* () {
    const threads = yield* ThreadManagementService.ThreadManagementService;
    shellFactsCache.invalidate(row.threadId);
    const facts = yield* readShellFacts(threads, row.threadId);
    return yield* evaluateQuiet(row, facts, quietAfterMs, nowMs);
  });

const quietFlags = Effect.gen(function* () {
  const store = yield* OrchStore;
  return (yield* store.todos.openFlags([CHILD])).filter((flag) => flag.kind === "quiet");
});

it.effect(
  "a working child quiet past the threshold is flagged once per episode with one note to its parent",
  () => {
    const world = new Phase3World().idle(ROOT).working(CHILD);
    return Effect.gen(function* () {
      const row = yield* setup(world);
      expect(yield* evaluate(row, QUIET, T0 + QUIET - 1)).toBe(false);
      expect(yield* evaluate(row, QUIET, T0 + QUIET + 60_000)).toBe(true);
      expect(yield* evaluate(row, QUIET, T0 + QUIET + 120_000)).toBe(false);
      const [flag] = yield* quietFlags;
      expect(flag).toMatchObject({ episode: String(T0), detail: { minutes: 10 } });
      expect(flag!.notifiedAt).not.toBeNull();
      expect(world.sent).toEqual([
        expect.objectContaining({
          threadId: ROOT,
          commandId: `command:umcode-orch:quiet:${CHILD}:${T0}`,
          text: `[Umcode watchdog] thread ${CHILD} has shown no activity for 10 min and has no running background command, open question or child. Inspect with t3_thread_read; stop with task_cancel task-dog if it is stuck.`,
        }),
      ]);
    }).pipe(provide(world));
  },
);

it.effect("activity clears the flag and starts a new episode", () => {
  const world = new Phase3World().idle(ROOT).working(CHILD);
  return Effect.gen(function* () {
    const row = yield* setup(world);
    yield* evaluate(row, QUIET, T0 + QUIET);
    noteActivity(CHILD, T0 + QUIET + 1_000);
    expect(yield* evaluate(row, QUIET, T0 + QUIET + 2_000)).toBe(false);
    yield* clearQuietFlags([CHILD]);
    expect(yield* quietFlags).toEqual([]);
    expect(yield* evaluate(row, QUIET, T0 + 2 * QUIET + 1_000)).toBe(true);
    expect((yield* quietFlags)[0]?.episode).toBe(String(T0 + QUIET + 1_000));
    expect(world.sent).toHaveLength(2);
  }).pipe(provide(world));
});

it.effect(
  "an idle child, a background command, an open question, a thread wait or a live delegate is never quiet",
  () => {
    const world = new Phase3World().idle(ROOT).idle(CHILD);
    return Effect.gen(function* () {
      const row = yield* setup(world);
      const late = T0 + 60 * 60_000;
      expect(yield* evaluate(row, QUIET, late)).toBe(false);
      const blockers: ReadonlyArray<() => void> = [
        () =>
          world.working(CHILD, {
            pendingBackgroundTasks: [{ kind: "command", taskId: "bg-1", awaited: true }] as never,
          }),
        () =>
          world.working(CHILD, {
            pendingBackgroundTasks: [
              { kind: "command", taskId: "bg-2", runId: `run:${CHILD}` },
            ] as never,
          }),
        () =>
          world.working(CHILD, {
            pendingRuntimeRequest: { id: "req-1", kind: "approval" } as never,
          }),
        () => world.working(CHILD, { blockedOnThreadWait: true }),
        () => world.runtimeRequests.set(CHILD, [{ id: "req-2", status: "pending" }]),
        () => world.turnItems.set(CHILD, [{ type: "command_execution", status: "running" }]),
        () => world.turnItems.set(CHILD, [{ type: "command_execution", status: "waiting" }]),
        () => world.turnItems.set(CHILD, [{ type: "command_execution", status: "pending" }]),
        () =>
          world.task(CHILD, {
            id: "task-grand",
            childThreadId: "thread:dog-grand",
            status: "running",
          }),
      ];
      const clean = () => {
        world.working(CHILD, {
          pendingBackgroundTasks: [],
          pendingRuntimeRequest: null,
          blockedOnThreadWait: false,
        });
        world.runtimeRequests.delete(CHILD);
        world.turnItems.delete(CHILD);
        world.tasks.delete(CHILD);
      };
      for (const block of blockers) {
        clean();
        block();
        expect(yield* evaluate(row, QUIET, late)).toBe(false);
      }
      clean();
      world.working(CHILD, {
        pendingBackgroundTasks: [{ kind: "subagent", taskId: "native" }] as never,
      });
      world.turnItems.set(CHILD, [
        { type: "command_execution", status: "completed" },
        { type: "command_execution", status: "failed" },
      ]);
      world.task(CHILD, { id: "task-done", childThreadId: "thread:dog-done", status: "completed" });
      expect(yield* evaluate(row, QUIET, late)).toBe(true);
      expect(world.sent).toHaveLength(1);
    }).pipe(provide(world));
  },
);

it.effect(
  "a prior run's unawaited command or a pull request watch does not mute a quiet run",
  () => {
    const world = new Phase3World().idle(ROOT).working(CHILD);
    return Effect.gen(function* () {
      const row = yield* setup(world);
      const late = T0 + 60 * 60_000;
      world.working(CHILD, {
        pendingBackgroundTasks: [
          { kind: "command", taskId: "dev-server", runId: "run:previous" },
          { kind: "monitor", taskId: "pull-request-watch:github.com/acme/app#1", awaited: true },
        ] as never,
      });
      expect(yield* evaluate(row, QUIET, late)).toBe(true);
    }).pipe(provide(world));
  },
);

it.effect(
  "activity noted while the records read is in flight raises no flag and sends no note",
  () => {
    const world = new Phase3World().idle(ROOT).working(CHILD);
    return Effect.gen(function* () {
      const row = yield* setup(world);
      const store = yield* OrchStore;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const paused = {
        ...threads,
        getThreadRecords: ((...args: Parameters<typeof threads.getThreadRecords>) =>
          Deferred.succeed(entered, undefined).pipe(
            Effect.andThen(Deferred.await(release)),
            Effect.andThen(threads.getThreadRecords(...args)),
          )) as typeof threads.getThreadRecords,
      };
      const fiber = yield* evaluate(row, QUIET, T0 + QUIET + 60_000).pipe(
        Effect.provideService(ThreadManagementService.ThreadManagementService, paused),
        Effect.forkChild,
      );
      yield* Deferred.await(entered);
      noteActivity(CHILD, T0 + QUIET + 30_000);
      yield* Deferred.succeed(release, undefined);
      expect(yield* Fiber.join(fiber)).toBe(false);
      expect(yield* quietFlags).toEqual([]);
      expect(yield* store.getOutbox(`command:umcode-orch:quiet:${CHILD}:${T0}`)).toBeNull();
      expect(world.sent).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect("a failed note enqueue rolls the quiet flag back so the next pass retries", () => {
  const world = new Phase3World().idle(ROOT).working(CHILD);
  return Effect.gen(function* () {
    const row = yield* setup(world);
    const store = yield* OrchStore;
    const broken = {
      ...store,
      enqueueOutbox: () => Effect.fail(new OrchStoreError({ message: "disk full" })),
    };
    const failed = yield* evaluate(row, QUIET, T0 + QUIET).pipe(
      Effect.provideService(OrchStore, broken),
      Effect.flip,
    );
    expect(failed).toMatchObject({ _tag: "OrchStoreError" });
    expect(yield* quietFlags).toEqual([]);
    expect(yield* evaluate(row, QUIET, T0 + QUIET)).toBe(true);
    expect((yield* quietFlags)[0]?.notifiedAt).not.toBeNull();
    expect(world.sent).toHaveLength(1);
  }).pipe(provide(world));
});

it.effect(
  "an Antigravity child waits at least 30 minutes and says its background is unknown",
  () => {
    const world = new Phase3World()
      .idle(ROOT)
      .working(CHILD, { providerInstanceId: "agy" as never });
    return Effect.gen(function* () {
      const row = yield* setup(world);
      setProviders([fakeProvider({ instanceId: "agy", driver: "antigravity" as never })]);
      world.working(CHILD, { pendingBackgroundTasks: [] });
      expect(yield* evaluate(row, QUIET, T0 + 29 * 60_000)).toBe(false);
      expect(yield* evaluate(row, QUIET, T0 + 30 * 60_000)).toBe(true);
      expect((yield* quietFlags)[0]?.detail).toEqual({ minutes: 30, bgUnknown: true });
      expect(world.sent[0]?.text).toBe(
        `[Umcode watchdog] thread ${CHILD} has shown no activity for 30 min. Its provider does not report background commands, so a long build may still be running. Inspect with t3_thread_read before you stop it with task_cancel task-dog.`,
      );
      resetLiveRolesForTests();
    }).pipe(provide(world));
  },
);

it.effect("a quiet script worker's note names the script stop and never task_cancel", () => {
  const world = new Phase3World().idle(ROOT).working(CHILD);
  return Effect.gen(function* () {
    const row: MemberRow = yield* setup(world, {
      kind: "script_worker",
      taskId: null,
      scriptRunId: "run-7",
      callName: "review",
      attempt: 1,
    });
    expect(yield* evaluate(row, QUIET, T0 + QUIET)).toBe(true);
    const text = world.sent[0]!.text;
    expect(text).toBe(
      `[Umcode watchdog] thread ${CHILD} (worker review (attempt 1) of script run-7) has shown no activity for 9 min and has no running background command, open question or child. Inspect with t3_thread_read; stop the script with t3_workflow_script action=stop runId=run-7 if it is stuck (this stops the whole script; there is no per-worker stop).`,
    );
    expect(text).not.toContain("task_cancel");
    expect(
      quietNoteText({
        childLink: "x",
        minutes: 40,
        bgUnknown: true,
        taskId: null,
        worker: { label: "a", scriptRunId: "r" },
      }),
    ).not.toContain("task_cancel");
  }).pipe(provide(world));
});

it.effect(
  "needs_recheck marks todos whose running owner or PR watch did not survive the restart",
  () => {
    const pr = "https://github.test/o/r/pull/9";
    const world = new Phase3World()
      .idle(ROOT)
      .idle(CHILD)
      .task(ROOT, { id: "task-dog", childThreadId: CHILD, status: "running" });
    return Effect.gen(function* () {
      resetWatchdogForTests();
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-dog" });
      yield* upsertTodo(store, ROOT, { id: "owned", title: "Owned work" });
      yield* store.todos.write({
        ...(yield* store.todos.get(ROOT, "owned"))!,
        ownerThreadId: CHILD,
      });
      yield* upsertTodo(store, ROOT, { id: "gone", title: "Gone owner" });
      yield* store.todos.write({
        ...(yield* store.todos.get(ROOT, "gone"))!,
        ownerThreadId: "thread:dog-vanished",
      });
      yield* upsertTodo(store, ROOT, { id: "watch", title: "Watch PR #9", ref: pr });
      yield* upsertTodo(store, ROOT, { id: "plain", title: "Plain" });
      expect(yield* recheckScan("boot-1")).toBe(3);
      expect(yield* recheckScan("boot-1")).toBe(0);
      const flags = (yield* store.todos.openFlags([ROOT])).filter(
        (flag) => flag.kind === "needs_recheck",
      );
      expect(flags.map((flag) => flag.detail.todoId).sort()).toEqual(["gone", "owned", "watch"]);
      expect(flags.find((flag) => flag.detail.todoId === "owned")).toMatchObject({
        episode: "boot:boot-1:owned",
        detail: {
          message: `Recheck "Owned work": its owner thread ${CHILD} was running before the restart and is not running now.`,
        },
      });
      expect(recheckSet(flags).has(recheckKey(ROOT, "plain"))).toBe(false);
      const holds = yield* computeHolds(ROOT);
      const holdOf = (id: string) => holds.waiting.find((item) => item.id === `todo:${ROOT}:${id}`);
      expect(holdOf("owned")?.needsRecheck).toBe(true);
      expect(holdOf("plain")?.needsRecheck).toBeUndefined();
      expect(
        holds.waiting.filter((item) => item.kind === "flag" && item.flagKind === "needs_recheck"),
      ).toHaveLength(3);
      yield* logTodo(store, ROOT, "owned", "checked: still needed");
      yield* afterAgentWrite(store, ROOT, ["owned"]);
      const left = (yield* store.todos.openFlags([ROOT])).map((flag) => flag.detail.todoId).sort();
      expect(left).toEqual(["gone", "watch"]);
    }).pipe(provide(world));
  },
);

it.effect("needs_recheck leaves a running owner, a live PR watch and closed todos alone", () => {
  const pr = "https://github.test/o/r/pull/9";
  const world = new Phase3World()
    .idle(ROOT, { pullRequests: [{ url: pr, number: 9, watch: {} }] as never })
    .working(CHILD)
    .task(ROOT, { id: "task-dog", childThreadId: CHILD, status: "running" });
  return Effect.gen(function* () {
    resetWatchdogForTests();
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-dog" });
    yield* upsertTodo(store, ROOT, { id: "owned", title: "Owned work" });
    yield* store.todos.write({ ...(yield* store.todos.get(ROOT, "owned"))!, ownerThreadId: CHILD });
    yield* upsertTodo(store, ROOT, { id: "watch", title: "Watch PR #9", ref: pr });
    yield* upsertTodo(store, ROOT, { id: "closed", title: "Closed" });
    const closed = (yield* store.todos.get(ROOT, "closed"))!;
    yield* store.todos.write({
      ...closed,
      status: "done",
      ownerThreadId: "thread:dog-vanished",
      closedAt: closed.updatedAt,
      closedBy: "agent",
    });
    expect(yield* recheckScan("boot-2")).toBe(0);
  }).pipe(provide(world));
});

it.effect(
  "needs_recheck marks an ordinary todo whose thread's background command vanished in the restart",
  () => {
    const world = new Phase3World()
      .idle(ROOT)
      .working(CHILD, {
        pendingBackgroundTasks: [{ kind: "command", taskId: "bg-build" }] as never,
      })
      .task(ROOT, { id: "task-dog", childThreadId: CHILD, status: "running" });
    return Effect.gen(function* () {
      resetWatchdogForTests();
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-dog" });
      yield* upsertTodo(store, CHILD, { id: "build", title: "Ship the build" });
      yield* upsertTodo(store, ROOT, { id: "steady", title: "Steady work" });
      yield* refreshLiveWork([ROOT, CHILD]);
      expect(yield* store.getMeta(`live_work:${CHILD}`)).not.toBeNull();
      resetWatchdogForTests();
      world.working(CHILD, { pendingBackgroundTasks: [] });
      expect(yield* recheckScan("boot-3")).toBe(1);
      const flags = (yield* store.todos.openFlags([ROOT, CHILD])).filter(
        (flag) => flag.kind === "needs_recheck",
      );
      expect(flags).toEqual([
        expect.objectContaining({
          threadId: CHILD,
          detail: {
            todoId: "build",
            message: `Recheck "Ship the build": background work on its thread did not survive the restart.`,
          },
        }),
      ]);
      expect(JSON.parse((yield* store.getMeta(`live_work:${CHILD}`))!)).toEqual({
        run: true,
        tasks: [],
        prs: [],
      });
      resetWatchdogForTests();
      expect(yield* recheckScan("boot-4")).toBe(0);
    }).pipe(provide(world));
  },
);

it.effect(
  "needs_recheck marks a todo whose owner's running turn did not survive the restart",
  () => {
    const world = new Phase3World().idle(ROOT).working(CHILD);
    return Effect.gen(function* () {
      resetWatchdogForTests();
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: null });
      yield* upsertTodo(store, ROOT, { id: "owned", title: "Owned work" });
      yield* store.todos.write({
        ...(yield* store.todos.get(ROOT, "owned"))!,
        ownerThreadId: CHILD,
      });
      yield* refreshLiveWork([ROOT, CHILD]);
      resetWatchdogForTests();
      world.idle(CHILD);
      expect(yield* recheckScan("boot-5")).toBe(1);
      expect(yield* store.getMeta(`live_work:${CHILD}`)).toBeNull();
    }).pipe(provide(world));
  },
);

it.effect("needs_recheck reaches every list in a tree holding more than 2,000 open todos", () => {
  const pr = "https://github.test/o/r/pull/11";
  const siblings = Array.from(
    { length: 11 },
    (_, index) => `thread:dog-sib-${String(index).padStart(2, "0")}`,
  );
  const last = siblings.at(-1)!;
  const world = new Phase3World().idle(ROOT).idle(last, {
    pullRequests: [{ url: pr, number: 11, watch: {} }] as never,
  });
  for (const sibling of siblings.slice(0, -1)) world.idle(sibling);
  return Effect.gen(function* () {
    resetWatchdogForTests();
    const store = yield* OrchStore;
    for (const sibling of siblings) {
      yield* member(sibling, ROOT, ROOT, { taskId: null });
      yield* seedTodos(sibling, 199);
    }
    yield* upsertTodo(store, last, { id: "watch", title: "Watch PR #11", ref: pr });
    yield* refreshLiveWork([ROOT, ...siblings]);
    resetWatchdogForTests();
    world.idle(last, { pullRequests: [] });
    expect(yield* recheckScan("boot-6")).toBe(200);
    const flags = (yield* store.todos.openFlags([last])).filter(
      (flag) => flag.kind === "needs_recheck",
    );
    expect(flags).toHaveLength(200);
    expect(flags.find((flag) => flag.detail.todoId === "watch")?.detail.message).toBe(
      `Recheck "Watch PR #11": a PR watch on its thread did not survive the restart.`,
    );
    expect(yield* store.getMeta(`live_work:${last}`)).toBeNull();
  }).pipe(provide(world));
});

const heldTask = {
  taskId: "outliving:T",
  nativeItemId: "T",
  kind: "command",
  awaited: true,
  runId: `run:${CHILD}`,
} as const;

it.effect(
  "a held Antigravity tool mutes the quiet flag, and without one the background is unknown",
  () => {
    const world = new Phase3World()
      .idle(ROOT)
      .working(CHILD, { providerInstanceId: "agy" as never });
    return Effect.gen(function* () {
      const row = yield* setup(world);
      setProviders([fakeProvider({ instanceId: "agy", driver: "antigravity" as never })]);
      const late = T0 + 90 * 60_000;
      world.working(CHILD, {
        providerInstanceId: "agy" as never,
        pendingBackgroundTasks: [heldTask] as never,
      });
      expect(yield* evaluate(row, QUIET, late)).toBe(false);
      expect(yield* quietFlags).toEqual([]);
      world.working(CHILD, { providerInstanceId: "agy" as never, pendingBackgroundTasks: [] });
      expect(yield* evaluate(row, QUIET, late)).toBe(true);
      expect((yield* quietFlags)[0]?.detail).toMatchObject({ bgUnknown: true });
      resetLiveRolesForTests();
    }).pipe(provide(world));
  },
);

const ownedTodo = (store: OrchStore["Service"]) =>
  Effect.gen(function* () {
    yield* upsertTodo(store, ROOT, { id: "owned", title: "Owned work" });
    yield* store.todos.write({ ...(yield* store.todos.get(ROOT, "owned"))!, ownerThreadId: CHILD });
  });

const recheckMessages = (store: OrchStore["Service"]) =>
  Effect.gen(function* () {
    const flags = (yield* store.todos.openFlags([ROOT, CHILD])).filter(
      (flag) => flag.kind === "needs_recheck",
    );
    return flags.map((flag) => flag.detail.message);
  });

it.effect("a snapshot written before outliving ids still matches a Claude task's own id", () => {
  const world = new Phase3World()
    .idle(ROOT)
    .idle(CHILD, {
      pendingBackgroundTasks: [
        { kind: "command", taskId: "b1htjkjev", nativeItemId: "toolu-1" },
      ] as never,
    })
    .task(ROOT, { id: "task-dog", childThreadId: CHILD, status: "running" });
  return Effect.gen(function* () {
    resetWatchdogForTests();
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-dog" });
    yield* ownedTodo(store);
    yield* store.setMeta(
      `live_work:${CHILD}`,
      JSON.stringify({ run: false, tasks: ["b1htjkjev"], prs: [] }),
    );
    expect(yield* recheckScan("boot-claude")).toBe(0);
    expect(yield* recheckMessages(store)).toEqual([]);
  }).pipe(provide(world));
});

it.effect(
  "an ACP snapshot of a held turn names the item, and each loss keeps its own reason",
  () => {
    const world = new Phase3World()
      .idle(ROOT)
      .working(CHILD, { pendingBackgroundTasks: [heldTask] as never })
      .task(ROOT, { id: "task-dog", childThreadId: CHILD, status: "running" });
    return Effect.gen(function* () {
      resetWatchdogForTests();
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-dog" });
      yield* ownedTodo(store);
      yield* refreshLiveWork([ROOT, CHILD]);
      expect(JSON.parse((yield* store.getMeta(`live_work:${CHILD}`))!)).toEqual({
        run: true,
        tasks: ["T"],
        prs: [],
      });

      resetWatchdogForTests();
      world.idle(CHILD, { pendingBackgroundTasks: [{ kind: "command", taskId: "T" }] as never });
      expect(yield* recheckScan("boot-handoff")).toBe(1);
      expect(yield* recheckMessages(store)).toEqual([
        `Recheck "Owned work": its owner ${linkOf(CHILD)} was running before the restart and is not running now.`,
      ]);
    }).pipe(provide(world));
  },
);

it.effect("an ACP snapshot whose item is gone as well reports the lost background work", () => {
  const world = new Phase3World()
    .idle(ROOT)
    .working(CHILD, { pendingBackgroundTasks: [heldTask] as never })
    .task(ROOT, { id: "task-dog", childThreadId: CHILD, status: "running" });
  return Effect.gen(function* () {
    resetWatchdogForTests();
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-dog" });
    yield* ownedTodo(store);
    yield* refreshLiveWork([ROOT, CHILD]);
    resetWatchdogForTests();
    world.idle(CHILD, { pendingBackgroundTasks: [] });
    expect(yield* recheckScan("boot-gone")).toBe(1);
    expect(yield* recheckMessages(store)).toEqual([
      `Recheck "Owned work": background work on its owner ${linkOf(CHILD)} did not survive the restart.`,
    ]);
  }).pipe(provide(world));
});

it.effect("refreshLiveWork and recheckScan read shells through the cache until an event", () => {
  const world = new Phase3World().idle(ROOT).working(CHILD, {
    pendingBackgroundTasks: [{ kind: "command", taskId: "bg-build" }] as never,
  });
  const reads: Array<string> = [];
  world.shellGate = (id) => Effect.sync(() => void reads.push(id));
  return Effect.gen(function* () {
    resetWatchdogForTests();
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: null });
    yield* refreshLiveWork([ROOT, CHILD]);
    expect(reads.toSorted()).toEqual([CHILD, ROOT].toSorted());

    reads.length = 0;
    yield* refreshLiveWork([ROOT, CHILD]);
    expect(yield* recheckScan("boot-cached")).toBe(0);
    expect(reads).toEqual([]);

    world.working(CHILD, { pendingBackgroundTasks: [] });
    noteTreeEvent({ type: "provider-thread.updated", threadId: CHILD, payload: {} } as never);
    yield* refreshLiveWork([CHILD]);
    expect(reads).toEqual([CHILD]);
    expect(JSON.parse((yield* store.getMeta(`live_work:${CHILD}`))!)).toEqual({
      run: true,
      tasks: [],
      prs: [],
    });
  }).pipe(provide(world));
});

const ENDED = "thread:dog-ended";

const runUpdated = (threadId: string, atMs: number) =>
  ({
    type: "run.updated",
    threadId,
    occurredAt: DateTime.makeUnsafe(atMs),
    payload: {},
  }) as never;

/** A live non-leaf CHILD and an ENDED member under ROOT, so the bloat check reads no shell. */
const passSetup = (world: Phase3World, reads: Array<string>) =>
  Effect.gen(function* () {
    resetWatchdogForTests();
    resetLiveRolesForTests();
    const store = yield* OrchStore;
    const mode = (yield* store.getMode(ROOT))!;
    yield* store.putMode(
      ROOT,
      { enabled: true, unassignedCanDelegate: true, source: "owner" },
      mode.revision,
    );
    world.shellGate = (id) => Effect.sync(() => void reads.push(id));
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-dog" });
    yield* member(ENDED, ROOT, ROOT, { taskId: "task-ended" });
    yield* endMember(ENDED);
    noteActivity(CHILD, T0);
    noteActivity(ENDED, T0);
    yield* TestClock.setTime(T0 + QUIET + 60_000);
  });

it.effect("a quiet pass reads only live candidates and rereads nothing until an event", () => {
  const world = new Phase3World().idle(ROOT).working(CHILD).idle(ENDED);
  const reads: Array<string> = [];
  return Effect.gen(function* () {
    yield* passSetup(world, reads);
    yield* quietPass();
    // The facts batch reads CHILD and ROOT; delivering the note reads its parent ROOT once more.
    expect(reads.toSorted()).toEqual([CHILD, ROOT, ROOT].toSorted());
    expect(world.sent.map((note) => note.commandId)).toEqual([
      `command:umcode-orch:quiet:${CHILD}:${T0}`,
    ]);

    reads.length = 0;
    yield* quietPass();
    yield* quietPass();
    expect(reads).toEqual([]);

    noteTreeEvent(runUpdated(CHILD, T0 + 1));
    yield* quietPass();
    expect(reads).toEqual([CHILD]);
  }).pipe(provide(world));
});

it.effect("an ended member whose run is still alive stays in the quiet pass until it stops", () => {
  const world = new Phase3World().idle(ROOT).idle(CHILD).working(ENDED);
  const reads: Array<string> = [];
  return Effect.gen(function* () {
    yield* passSetup(world, reads);
    yield* refreshLiveWork([ENDED]);
    yield* quietPass();
    expect(world.sent.map((note) => note.commandId)).toEqual([
      `command:umcode-orch:quiet:${ENDED}:${T0}`,
    ]);

    world.idle(ENDED);
    noteTreeEvent(runUpdated(ENDED, T0 + 1));
    yield* quietPass();
    reads.length = 0;
    yield* quietPass();
    noteTreeEvent(runUpdated(ENDED, T0 + 2));
    yield* quietPass();
    expect(reads).toEqual([]);
  }).pipe(provide(world));
});

it.effect("an early return still records the member's last activity", () => {
  const world = new Phase3World().idle(ROOT).idle(CHILD);
  return Effect.gen(function* () {
    resetWatchdogForTests();
    const row = yield* member(CHILD, ROOT, ROOT, { taskId: "task-dog" });
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const idle = (yield* readShellFacts(threads, CHILD))!;
    const late = T0 + QUIET + 60_000;
    expect(yield* evaluateQuiet(row, { ...idle, updatedAtMs: T0 }, QUIET, late)).toBe(false);
    const working = { ...idle, activeRunId: `run:${CHILD}`, updatedAtMs: late };
    expect(yield* evaluateQuiet(row, working, QUIET, late)).toBe(true);
    expect(world.sent[0]?.commandId).toBe(`command:umcode-orch:quiet:${CHILD}:${T0}`);
  }).pipe(provide(world));
});
