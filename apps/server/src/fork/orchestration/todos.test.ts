import { expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import type { AiError } from "effect/ai";

import type * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import { FrontsNotifier, notifierLayer } from "../fronts/notify.ts";
import { unparkOnly } from "./frontsFacade.ts";
import { deliver } from "./outbox.ts";
import { applyMode } from "./membership.ts";
import { member, Phase3World, scopeFor, seedTodos } from "./phase3.testkit.ts";
import { OrchStore, OrchStoreError } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";
import {
  ackHandedUp,
  dropDeletedThread,
  handedUpUntouched,
  logTodo,
  ownerTodoAction,
  setFront,
  setStatus,
  SUPERSEDED,
  upsertTodo,
} from "./todos.ts";
import { TodosToolkit, todosHandlersLayer } from "./todosTool.ts";
import { TODO_CHECKLIST_TEXT_LIMIT, TodosToolInput } from "./wire.ts";

const ROOT = "thread:todo-root";
const CHILD = "thread:todo-child";
const GRANDCHILD = "thread:todo-grandchild";

type Reply = Record<string, any>;
type Provided =
  | OrchStore
  | McpInvocationContext.McpInvocationContext
  | ThreadManagement.ThreadManagementService;

const run = <E>(
  world: Phase3World,
  body: (
    call: (params: Record<string, unknown>) => Effect.Effect<Reply, AiError.AiError, Provided>,
  ) => Effect.Effect<void, E, Provided>,
) =>
  Effect.gen(function* () {
    yield* member(CHILD, ROOT, ROOT);
    yield* member(GRANDCHILD, CHILD, ROOT);
    const toolkit = yield* TodosToolkit;
    const call = (params: Record<string, unknown>) =>
      toolkit.handle("t3_todos", params as never).pipe(
        Stream.unwrap,
        Stream.runCollect,
        Effect.map((parts) => parts.at(-1)?.result as Reply),
      );
    yield* body(call);
  }).pipe(
    Effect.provide(
      McpToolAccess.HandlersLayer.layer(todosHandlersLayer).pipe(
        Layer.provideMerge(Layer.mergeAll(scopeFor(ROOT), world.layer, layerWithRoots([ROOT]))),
      ),
    ),
  );

const freshWorld = () =>
  new Phase3World()
    .thread(ROOT)
    .thread(CHILD)
    .thread(GRANDCHILD)
    .task(ROOT, { id: "task-child", childThreadId: CHILD, status: "running" });

it.effect("upserts, edits, checklists, logs and lists with the open count", () =>
  run(freshWorld(), (call) =>
    Effect.gen(function* () {
      const created = yield* call({
        action: "upsert",
        title: "Write the spec",
        doneCondition: "spec merged",
      });
      expect(created.changed).toMatchObject({
        id: "write-the-spec",
        status: "pending",
        revision: 1,
        front: null,
      });
      const edited = yield* call({
        action: "upsert",
        id: "write-the-spec",
        checklist: [
          { text: "outline", done: true },
          { id: "c1", text: "draft", done: false },
        ],
      });
      expect(edited.changed.checklist.map((item: Reply) => item.id)).toEqual(["c2", "c1"]);
      expect(edited.changed.title).toBe("Write the spec");
      for (let n = 1; n <= 7; n++)
        yield* call({ action: "log", id: "write-the-spec", line: `line ${n}` });
      const logged = yield* call({ action: "list" });
      expect(logged.items[0].journal.map((entry: Reply) => entry.text)).toEqual([
        "line 3",
        "line 4",
        "line 5",
        "line 6",
        "line 7",
      ]);
      yield* call({ action: "status", id: "write-the-spec", status: "in_progress" });
      yield* call({
        action: "upsert",
        title: "Bench",
      });
      yield* call({
        action: "front",
        id: "bench",
        front: { state: "parked", why: "needs a build", unparkCondition: "#1 merged" },
      });
      const listed = yield* call({ action: "list" });
      expect(listed.open).toEqual({
        total: 3,
        runningDelegates: 1,
        watchedPullRequests: 0,
        parked: 1,
        needsOwner: 0,
        pending: 0,
        inProgress: 1,
      });
    }),
  ),
);

it.effect("status done closes with the front kept in last_front_state, and upsert revives", () =>
  run(freshWorld(), (call) =>
    Effect.gen(function* () {
      yield* call({ action: "upsert", title: "Park me" });
      yield* call({
        action: "front",
        id: "park-me",
        front: { state: "needs_owner", why: "w", unparkCondition: "u" },
      });
      const done = yield* call({ action: "status", id: "park-me", status: "done" });
      expect(done.changed).toMatchObject({ status: "done", closedBy: "agent", front: null });
      const store = yield* OrchStore;
      expect((yield* store.todos.get(ROOT, "park-me"))?.lastFrontState).toBe("needs_owner");
      const revived = yield* call({ action: "upsert", id: "park-me", title: "Park me again" });
      expect(revived.changed).toMatchObject({
        status: "pending",
        closedAt: null,
        title: "Park me again",
      });
      const closedFront = yield* call({ action: "status", id: "park-me", status: "dropped" });
      expect(closedFront.changed.status).toBe("dropped");
      const refused = yield* call({
        action: "front",
        id: "park-me",
        front: { state: "parked", why: "w", unparkCondition: "u" },
      });
      expect(JSON.stringify(refused)).toContain("closed");
    }),
  ),
);

it.effect("assign takes a direct child by taskId or threadId and refuses anyone else", () =>
  run(freshWorld(), (call) =>
    Effect.gen(function* () {
      yield* call({ action: "upsert", title: "Review" });
      const byTask = yield* call({
        action: "assign",
        id: "review",
        owner: { taskId: "task-child" },
      });
      expect(byTask.changed.ownerThreadId).toBe(CHILD);
      const grandchild = yield* call({
        action: "assign",
        id: "review",
        owner: { threadId: GRANDCHILD },
      });
      expect(JSON.stringify(grandchild)).toContain("direct child");
      const unknownTask = yield* call({
        action: "assign",
        id: "review",
        owner: { taskId: "task-nope" },
      });
      expect(JSON.stringify(unknownTask)).toContain("No child thread");
      const cleared = yield* call({ action: "assign", id: "review", owner: null });
      expect(cleared.changed.ownerThreadId).toBeNull();
    }),
  ),
);

it.effect("list reads a descendant's list; writes stay on the caller's own list", () =>
  run(freshWorld(), (call) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* upsertTodo(store, GRANDCHILD, { id: "deep", title: "Deep work" });
      const deep = yield* call({ action: "list", threadId: GRANDCHILD });
      expect(deep.items.map((item: Reply) => item.id)).toEqual(["deep"]);
      const elsewhere = yield* call({ action: "list", threadId: "thread:stranger" });
      expect(JSON.stringify(elsewhere)).toContain("descendants");
      const write = yield* call({ action: "upsert", title: "x", threadId: CHILD });
      expect(JSON.stringify(write)).toContain("own list");
    }),
  ),
);

it.effect("caps open todos at 200 and fronts at 50", () =>
  run(freshWorld(), (call) =>
    Effect.gen(function* () {
      yield* seedTodos(ROOT, 200);
      const over = yield* call({ action: "upsert", title: "One too many" });
      expect(JSON.stringify(over)).toContain("200 open todos");
      yield* call({ action: "status", id: "t-1", status: "done" });
      expect((yield* call({ action: "upsert", title: "Fits now" })).changed.id).toBe("fits-now");
      for (let n = 2; n <= 52; n++) {
        const reply = yield* call({
          action: "front",
          id: `t-${n}`,
          front: { state: "parked", why: "w", unparkCondition: "u" },
        });
        if (n <= 51) expect(reply.changed?.front?.state).toBe("parked");
        else expect(JSON.stringify(reply)).toContain("50 open fronts");
      }
    }),
  ),
);

it.effect("the checklist is capped at 20 items by the contract", () =>
  run(freshWorld(), (call) =>
    Effect.gen(function* () {
      const items = Array.from({ length: 21 }, (_, n) => ({ text: `step ${n}`, done: false }));
      const reply = yield* call({ action: "upsert", title: "Long", checklist: items }).pipe(
        Effect.map((value) => JSON.stringify(value)),
        Effect.catch((error) => Effect.succeed(String(error))),
      );
      expect(reply).not.toContain('"changed"');
    }),
  ),
);

it.effect("owner actions apply once, replay the same POST and refuse a stale revision", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* upsertTodo(store, ROOT, {
      id: "a",
      title: "A",
      front: { state: "parked", why: "w", unparkCondition: "when ready" },
    });
    const first = yield* ownerTodoAction(store, ROOT, "a", 1, "unpark", true);
    expect(first).toMatchObject({
      replayed: false,
      row: { frontState: null, lastFrontState: "parked", revision: 2 },
    });
    expect(first.notify).toMatchObject({
      commandId: `fork-fronts-unpark:${ROOT}:a:1`,
      messageId: `fork-fronts-unpark-message:${ROOT}:a:1`,
      state: "pending",
    });
    const again = yield* ownerTodoAction(store, ROOT, "a", 1, "unpark", true);
    expect(again).toMatchObject({ replayed: true, notify: { commandId: first.notify!.commandId } });
    const stale = yield* ownerTodoAction(store, ROOT, "a", 1, "done", false).pipe(Effect.flip);
    expect(stale).toMatchObject({ _tag: "TodoStale", currentRevision: 2 });
    const done = yield* ownerTodoAction(store, ROOT, "a", 2, "done", false);
    expect(done.row).toMatchObject({ status: "done", closedBy: "owner" });
    expect((yield* ownerTodoAction(store, ROOT, "a", 2, "done", false)).replayed).toBe(true);
    const reopened = yield* ownerTodoAction(store, ROOT, "a", 3, "reopen", false);
    expect(reopened.row.status).toBe("pending");
    expect((yield* ownerTodoAction(store, ROOT, "a", 3, "reopen", false)).replayed).toBe(true);
    const retired = yield* ownerTodoAction(store, ROOT, "a", 4, "retire", false);
    expect(retired.row).toMatchObject({ status: "dropped", closeReason: "retired" });
    expect((yield* ownerTodoAction(store, ROOT, "a", 4, "retire", false)).replayed).toBe(true);
    expect(
      yield* ownerTodoAction(store, ROOT, "nope", 1, "retire", false).pipe(Effect.flip),
    ).toMatchObject({
      _tag: "TodoNotFound",
    });
  }).pipe(Effect.provide(layerWithRoots([ROOT]))),
);

it.effect("a deleted thread drops its open todos with a journal line and clears its flags", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
    yield* store.todos.raiseFlag({ threadId: CHILD, kind: "quiet", episode: "1", detail: {} });
    yield* dropDeletedThread(store, CHILD);
    const row = yield* store.todos.get(CHILD, "a");
    expect(row).toMatchObject({ status: "dropped", closedBy: "system" });
    expect(row?.journal.at(-1)?.text).toBe("thread deleted");
    expect(yield* store.todos.openFlags([CHILD])).toEqual([]);
  }).pipe(Effect.provide(layerWithRoots([ROOT]))),
);

const parkedA = {
  id: "a",
  title: "A",
  front: { state: "parked", why: "w", unparkCondition: "when ready" },
} as const;

it.effect("a Retry during a paused daemon send waits for it and never sends twice", () => {
  const entered = Deferred.makeUnsafe<void>();
  const gate = Deferred.makeUnsafe<void>();
  const sent: Array<string> = [];
  const threads = Layer.mock(ThreadManagement.ThreadManagementService)({
    getThreadShell: (id) => Effect.succeed(liveThreadShell(id as never)),
    sendToThread: (input) =>
      Effect.gen(function* () {
        sent.push(input.commandId);
        if (sent.length === 1) {
          yield* Deferred.succeed(entered, undefined);
          yield* Deferred.await(gate);
        }
        return { delivery: "queued" } as never;
      }),
  });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const notifier = yield* FrontsNotifier;
    yield* upsertTodo(store, ROOT, parkedA);
    const note = (yield* ownerTodoAction(store, ROOT, "a", 1, "unpark", true)).notify!;
    const daemon = yield* deliver(note).pipe(Effect.forkChild({ startImmediately: true }));
    yield* Deferred.await(entered);
    const retry = yield* ownerTodoAction(store, ROOT, "a", 1, "unpark", true).pipe(
      Effect.flatMap((replay) => notifier.deliver(unparkOnly(replay.notify)!)),
      Effect.forkChild({ startImmediately: true }),
    );
    for (let tick = 0; tick < 5; tick++) yield* Effect.yieldNow;
    expect(retry.pollUnsafe()).toBeUndefined();
    yield* Deferred.succeed(gate, undefined);
    expect((yield* Fiber.join(daemon))?.state).toBe("sent");
    expect((yield* Fiber.join(retry))?.state).toBe("sent");
    expect(sent).toEqual([note.commandId]);
  }).pipe(
    Effect.provide(
      notifierLayer.pipe(Layer.provideMerge(Layer.mergeAll(layerWithRoots([ROOT]), threads))),
    ),
  );
});

it.effect("re-parking or closing an unparked todo abandons its pending unpark note", () => {
  const world = freshWorld();
  return run(world, (call) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* upsertTodo(store, ROOT, parkedA);
      const first = (yield* ownerTodoAction(store, ROOT, "a", 1, "unpark", true)).notify!;
      const parked = yield* call({
        action: "front",
        id: "a",
        front: { state: "parked", why: "still blocked", unparkCondition: "later" },
      });
      expect(parked.changed).toMatchObject({ revision: 3, front: { state: "parked" } });
      expect(yield* store.getOutbox(first.commandId)).toMatchObject({
        state: "abandoned",
        lastError: SUPERSEDED,
      });
      expect((yield* deliver(first))?.state).toBe("abandoned");
      const second = (yield* ownerTodoAction(store, ROOT, "a", 3, "unpark", true)).notify!;
      yield* call({ action: "status", id: "a", status: "done" });
      expect((yield* deliver(second))?.state).toBe("abandoned");
      expect(world.sent).toEqual([]);
    }),
  );
});

it.effect(
  "Retry after an agent journal edit still replays the pending unpark and delivers it",
  () => {
    const world = freshWorld();
    world.sendFailures = 1;
    return run(world, (call) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* upsertTodo(store, ROOT, parkedA);
        const note = (yield* ownerTodoAction(store, ROOT, "a", 1, "unpark", true)).notify!;
        expect((yield* deliver(note))?.state).toBe("pending");
        const logged = yield* call({ action: "log", id: "a", line: "picked it back up" });
        expect(logged.changed.revision).toBe(3);
        const retry = yield* ownerTodoAction(store, ROOT, "a", 1, "unpark", true);
        expect(retry).toMatchObject({
          replayed: true,
          row: { revision: 3 },
          notify: { commandId: note.commandId, state: "pending" },
        });
        expect((yield* deliver(retry.notify!))?.state).toBe("sent");
        expect(world.sent.map((sent) => sent.commandId)).toEqual([note.commandId]);
      }),
    );
  },
);

it.effect("Retry after the agent re-parks the todo is stale because the note was abandoned", () => {
  const world = freshWorld();
  world.sendFailures = 1;
  return run(world, (call) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* upsertTodo(store, ROOT, parkedA);
      const note = (yield* ownerTodoAction(store, ROOT, "a", 1, "unpark", true)).notify!;
      expect((yield* deliver(note))?.state).toBe("pending");
      yield* call({ action: "log", id: "a", line: "still blocked" });
      yield* call({
        action: "front",
        id: "a",
        front: { state: "parked", why: "blocked again", unparkCondition: "later" },
      });
      expect((yield* store.getOutbox(note.commandId))?.state).toBe("abandoned");
      const stale = yield* ownerTodoAction(store, ROOT, "a", 1, "unpark", true).pipe(Effect.flip);
      expect(stale).toMatchObject({ _tag: "TodoStale", currentRevision: 4 });
      expect(world.sent).toEqual([]);
    }),
  );
});

it.effect("handed-up tombstones reject reopen/status/log and reuse cleanly only via upsert", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* upsertTodo(store, ROOT, {
      ...parkedA,
      doneCondition: "Old done",
      ref: "https://example.com/old",
      checklist: [{ text: "Old step", done: true }],
    });
    yield* logTodo(store, ROOT, "a", "episode 1 note");
    const open = (yield* store.todos.get(ROOT, "a"))!;
    yield* store.todos.write({
      ...open,
      status: "dropped",
      frontState: null,
      lastFrontState: "parked",
      ownerThreadId: CHILD,
      handedUpFrom: null,
      closedAt: open.updatedAt,
      closedBy: "system",
      closeReason: "handed_up",
      revision: 5,
    });
    expect(
      (yield* ownerTodoAction(store, ROOT, "a", 5, "reopen", false).pipe(Effect.flip))._tag,
    ).toBe("TodoNotFound");
    expect((yield* setStatus(store, ROOT, "a", "pending").pipe(Effect.flip))._tag).toBe(
      "TodoNotFound",
    );
    expect((yield* logTodo(store, ROOT, "a", "late log").pipe(Effect.flip))._tag).toBe(
      "TodoNotFound",
    );
    const revived = yield* upsertTodo(store, ROOT, { id: "a", title: "A again" });
    expect(revived).toMatchObject({
      status: "pending",
      title: "A again",
      revision: 6,
      frontState: null,
      lastFrontState: null,
      ownerThreadId: null,
      handedUpFrom: null,
      doneCondition: null,
      ref: null,
      checklist: [],
      journal: [],
      closedAt: null,
      closedBy: null,
      closeReason: null,
    });
  }).pipe(Effect.provide(layerWithRoots([ROOT]))),
);

const LEAD1 = "thread:todo-lead1";
const LEAD_N = "thread:todo-lead-n";
const WORKER1 = "thread:todo-worker1";
const OUTSIDER = "thread:todo-outsider";
const OWNER_FRONT = { state: "needs_owner", why: "w", unparkCondition: "u" } as const;
const MODE_OFF = "t3_todos works only in Umcode Orchestration Mode threads";

const seedTierMembers = Effect.gen(function* () {
  yield* member(LEAD1, ROOT, ROOT, { roleSlug: "lead", roleSource: "orch_delegate" });
  yield* member(LEAD_N, LEAD1, ROOT, { roleSlug: "lead", roleSource: "orch_delegate" });
  yield* member(WORKER1, ROOT, ROOT, { roleSlug: "implementer", roleSource: "orch_delegate" });
});

const message = (error: unknown) => String((error as { message: string }).message);

const modeOffAfterFirstRead = (store: OrchStore["Service"]) => {
  const state = { reads: 0 };
  const flipping = {
    ...store,
    getMode: (threadId: string) =>
      store.getMode(threadId).pipe(
        Effect.map((row) => {
          state.reads += 1;
          return row === null || state.reads === 1 ? row : { ...row, enabled: false };
        }),
      ),
  } as typeof store;
  return { flipping, state };
};

it.effect("keeps needs_owner for the root and depth-1 leads", () =>
  run(freshWorld(), () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* seedTierMembers;
      yield* upsertTodo(store, LEAD1, { id: "lead-front", title: "Lead", front: OWNER_FRONT });
      yield* upsertTodo(store, ROOT, { id: "root-front", title: "Root", front: OWNER_FRONT });
      expect((yield* store.todos.get(LEAD1, "lead-front"))?.frontState).toBe("needs_owner");
      expect((yield* store.todos.get(ROOT, "root-front"))?.frontState).toBe("needs_owner");
    }),
  ),
);

const OWNER_FRONT_REFUSAL_TEXT =
  "Only root and depth-1 leads raise owner fronts; ask your parent with t3_orch_ask_parent. Park it with front parked if it waits on something else.";

it.effect(
  "refuses needs_owner for a depth-1 worker, a role-less depth-1 member and a depth-2 lead",
  () =>
    run(freshWorld(), () =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedTierMembers;
        for (const thread of [WORKER1, CHILD, LEAD_N]) {
          const viaUpsert = yield* upsertTodo(store, thread, {
            id: "ask",
            title: "Ask",
            front: OWNER_FRONT,
          }).pipe(Effect.flip);
          expect(message(viaUpsert), thread).toContain(OWNER_FRONT_REFUSAL_TEXT);
          yield* upsertTodo(store, thread, { id: "ask", title: "Ask" });
          const viaFront = yield* setFront(store, thread, "ask", OWNER_FRONT).pipe(Effect.flip);
          expect(message(viaFront), thread).toContain(OWNER_FRONT_REFUSAL_TEXT);
          yield* setFront(store, thread, "ask", {
            state: "parked",
            why: "w",
            unparkCondition: "u",
          });
        }
      }),
    ),
);

it.effect("reads the live mode and roles, not the caches, when it grants needs_owner", () =>
  run(freshWorld(), () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* seedTierMembers;
      const live = (yield* store.getMode(ROOT))!;
      applyMode({ ...live, unassignedCanDelegate: true });
      const overGrant = yield* upsertTodo(store, CHILD, {
        id: "ask",
        title: "Ask",
        front: OWNER_FRONT,
      }).pipe(Effect.flip);
      expect(message(overGrant)).toContain(OWNER_FRONT_REFUSAL_TEXT);
      applyMode({ ...live, maxDepth: 1 });
      yield* upsertTodo(store, LEAD1, { id: "ask", title: "Ask", front: OWNER_FRONT });
      expect((yield* store.todos.get(LEAD1, "ask"))?.frontState).toBe("needs_owner");
    }),
  ),
);

it.effect("refuses a front-carrying upsert with requireEnabledTree once the mode is off", () =>
  run(freshWorld(), () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const { flipping, state } = modeOffAfterFirstRead(store);
      yield* flipping.getMode(ROOT);
      const refused = yield* upsertTodo(
        flipping,
        ROOT,
        { id: "ask", title: "Ask", front: OWNER_FRONT },
        { requireEnabledTree: true },
      ).pipe(Effect.flip);
      expect(message(refused)).toContain(MODE_OFF);
      expect(state.reads).toBeGreaterThan(1);
      expect(yield* store.todos.get(ROOT, "ask")).toBeNull();
    }),
  ),
);

it.effect(
  "refuses the MCP upsert action with front when the mode goes off after requireMember",
  () =>
    run(freshWorld(), (call) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        const { flipping, state } = modeOffAfterFirstRead(store);
        const exit = yield* call({
          action: "upsert",
          id: "ask-upsert",
          title: "Ask",
          front: OWNER_FRONT,
        }).pipe(Effect.provideService(OrchStore, flipping), Effect.exit);
        expect(state.reads).toBeGreaterThan(1);
        expect(JSON.stringify(exit)).toContain(MODE_OFF);
        expect(yield* store.todos.get(ROOT, "ask-upsert")).toBeNull();
      }),
    ),
);

it.effect("refuses the MCP front action when the mode goes off after requireMember", () =>
  run(freshWorld(), (call) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* call({ action: "upsert", id: "ask", title: "Ask" });
      const { flipping, state } = modeOffAfterFirstRead(store);
      const exit = yield* call({ action: "front", id: "ask", front: OWNER_FRONT }).pipe(
        Effect.provideService(OrchStore, flipping),
        Effect.exit,
      );
      expect(state.reads).toBeGreaterThan(1);
      expect(JSON.stringify(exit)).toContain(MODE_OFF);
      expect((yield* store.todos.get(ROOT, "ask"))?.frontState).toBeNull();
    }),
  ),
);

it.effect("lets owner-UI and facade writes raise needs_owner on a thread outside any tree", () =>
  run(freshWorld(), () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* upsertTodo(store, OUTSIDER, { id: "ask", title: "Ask", front: OWNER_FRONT });
      expect((yield* store.todos.get(OUTSIDER, "ask"))?.frontState).toBe("needs_owner");
      yield* setFront(store, OUTSIDER, "ask", null);
      yield* setFront(store, OUTSIDER, "ask", OWNER_FRONT);
      const strict = yield* setFront(store, OUTSIDER, "ask", OWNER_FRONT, {
        requireEnabledTree: true,
      }).pipe(Effect.flip);
      expect(message(strict)).toContain(MODE_OFF);
    }),
  ),
);

it.effect(
  "upsert applies status atomically, preserves open status when omitted, and clears fronts on close",
  () =>
    run(freshWorld(), (call) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        const started = yield* call({
          action: "upsert",
          title: "Build pipeline",
          status: "in_progress",
        });
        expect(started.changed).toMatchObject({
          id: "build-pipeline",
          status: "in_progress",
          closedAt: null,
          closedBy: null,
        });
        const kept = yield* call({
          action: "upsert",
          id: "build-pipeline",
          doneCondition: "green CI",
        });
        expect(kept.changed).toMatchObject({
          id: "build-pipeline",
          status: "in_progress",
          doneCondition: "green CI",
        });
        yield* call({
          action: "front",
          id: "build-pipeline",
          front: { state: "parked", why: "waiting on runner", unparkCondition: "runner up" },
        });
        const unpark = (yield* ownerTodoAction(store, ROOT, "build-pipeline", 3, "unpark", true))
          .notify!;
        const closedDone = yield* call({
          action: "upsert",
          id: "build-pipeline",
          title: "Build pipeline shipped",
          status: "done",
        });
        expect(closedDone.changed).toMatchObject({
          id: "build-pipeline",
          title: "Build pipeline shipped",
          status: "done",
          closedBy: "agent",
          front: null,
        });
        expect(closedDone.changed.closedAt).toEqual(expect.any(String));
        expect((yield* store.todos.get(ROOT, "build-pipeline"))?.lastFrontState).toBe("parked");
        expect((yield* store.getOutbox(unpark.commandId))?.state).toBe("abandoned");
        const revived = yield* call({
          action: "upsert",
          id: "build-pipeline",
          status: "in_progress",
        });
        expect(revived.changed).toMatchObject({
          status: "in_progress",
          closedAt: null,
          closedBy: null,
        });
        const dropped = yield* call({
          action: "upsert",
          title: "Already obsolete",
          status: "dropped",
        });
        expect(dropped.changed).toMatchObject({
          id: "already-obsolete",
          status: "dropped",
          closedBy: "agent",
          front: null,
        });
        expect(dropped.changed.closedAt).toEqual(expect.any(String));

        const closedWithFront = yield* call({
          action: "upsert",
          title: "Cannot close with front",
          status: "done",
          front: { state: "parked", why: "waiting", unparkCondition: "later" },
        }).pipe(
          Effect.map((value) => JSON.stringify(value)),
          Effect.catch((error) => Effect.succeed(String(error))),
        );
        expect(closedWithFront).toContain("Cannot set a front on a closed todo");
      }),
    ),
);

it.effect(
  "mutation responses return only changed and open, while list returns items and open",
  () =>
    run(freshWorld(), (call) =>
      Effect.gen(function* () {
        yield* call({ action: "upsert", title: "Background item" });
        const upserted = yield* call({ action: "upsert", title: "Active item" });
        expect("items" in upserted).toBe(false);
        expect(upserted.changed.id).toBe("active-item");
        expect(upserted.open.pending).toBe(2);

        const statused = yield* call({
          action: "status",
          id: "active-item",
          status: "in_progress",
        });
        expect("items" in statused).toBe(false);
        expect(statused.changed.status).toBe("in_progress");
        expect(statused.open.inProgress).toBe(1);

        const fronted = yield* call({
          action: "front",
          id: "active-item",
          front: { state: "parked", why: "w", unparkCondition: "u" },
        });
        expect("items" in fronted).toBe(false);
        expect(fronted.changed.front?.state).toBe("parked");
        expect(fronted.open.parked).toBe(1);

        const assigned = yield* call({
          action: "assign",
          id: "active-item",
          owner: { taskId: "task-child" },
        });
        expect("items" in assigned).toBe(false);
        expect(assigned.changed.ownerThreadId).toBe(CHILD);

        const logged = yield* call({ action: "log", id: "active-item", line: "progress note" });
        expect("items" in logged).toBe(false);
        expect(logged.changed.journal.at(-1)?.text).toBe("progress note");

        const listed = yield* call({ action: "list" });
        expect("changed" in listed).toBe(false);
        expect(listed.items.map((item: Reply) => item.id)).toEqual([
          "background-item",
          "active-item",
        ]);
        expect(listed.open.parked).toBe(1);
      }),
    ),
);

it.effect(
  "exposes maxLength 200 on checklist[].text in JSON schema and enforces it at runtime",
  () =>
    run(freshWorld(), (call) =>
      Effect.gen(function* () {
        const doc = Schema.toJsonSchemaDocument(TodosToolInput);
        const properties = (doc.schema as Record<string, any>).properties;
        expect(properties.checklist.items.properties.text.maxLength).toBe(
          TODO_CHECKLIST_TEXT_LIMIT,
        );
        expect(TODO_CHECKLIST_TEXT_LIMIT).toBe(200);

        const ok = yield* call({
          action: "upsert",
          title: `  ${"t".repeat(120)}  `,
          doneCondition: `  ${"d".repeat(300)}  `,
          ref: `  ${"r".repeat(300)}  `,
          checklist: [{ text: "x".repeat(TODO_CHECKLIST_TEXT_LIMIT), done: false }],
        });
        expect(ok.changed.title).toHaveLength(120);
        expect(ok.changed.doneCondition).toHaveLength(300);
        expect(ok.changed.ref).toHaveLength(300);
        expect(ok.changed.checklist[0].text).toHaveLength(TODO_CHECKLIST_TEXT_LIMIT);

        const paddedFront = yield* call({
          action: "front",
          id: ok.changed.id,
          front: {
            state: "parked",
            why: `  ${"w".repeat(500)}  `,
            unparkCondition: `  ${"u".repeat(300)}  `,
          },
        });
        expect(paddedFront.changed.front?.why).toHaveLength(500);
        expect(paddedFront.changed.front?.unparkCondition).toHaveLength(300);

        const paddedLog = yield* call({
          action: "log",
          id: ok.changed.id,
          line: `  ${"l".repeat(300)}  `,
        });
        expect(paddedLog.changed.journal.at(-1)?.text).toHaveLength(300);

        const tooLong = yield* call({
          action: "upsert",
          id: ok.changed.id,
          checklist: [{ text: "x".repeat(TODO_CHECKLIST_TEXT_LIMIT + 1), done: false }],
        }).pipe(
          Effect.map((value) => JSON.stringify(value)),
          Effect.catch((error) => Effect.succeed(String(error))),
        );
        expect(tooLong).not.toContain('"changed"');
      }),
    ),
);

const handUp = (id: string) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const row = yield* upsertTodo(store, ROOT, { id, title: `Handed ${id}` });
    yield* store.todos.write({
      ...row,
      revision: row.revision + 1,
      journal: [
        { at: row.updatedAt, by: "system", text: `handed up from thread ${CHILD}: child ended` },
      ],
    });
  });

const untouchedIds = Effect.gen(function* () {
  const store = yield* OrchStore;
  return (yield* store.todos.list(ROOT)).filter(handedUpUntouched).map((row) => row.id);
});

it.effect("ack_handed_up acknowledges one id or every untouched todo without closing them", () =>
  run(freshWorld(), (call) =>
    Effect.gen(function* () {
      for (const id of ["a", "b", "c"]) yield* handUp(id);
      yield* call({ action: "upsert", id: "own", title: "Own work" });
      expect(yield* untouchedIds).toEqual(["a", "b", "c"]);

      const single = yield* call({ action: "ack_handed_up", ids: ["a"] });
      expect(yield* untouchedIds).toEqual(["b", "c"]);
      const a = single.items.find((item: Reply) => item.id === "a");
      expect(a).toMatchObject({ status: "pending", closedAt: null });
      expect(a.journal.at(-1)).toMatchObject({ by: "agent", text: "acknowledged handed-up todo" });
      expect(a.revision).toBe(3);

      yield* call({ action: "ack_handed_up", ids: ["a"] });
      const replayed = yield* call({ action: "list" });
      expect(replayed.items.find((item: Reply) => item.id === "a").revision).toBe(3);

      yield* call({ action: "ack_handed_up" });
      expect(yield* untouchedIds).toEqual([]);
      const listed = yield* call({ action: "list" });
      expect(listed.items.map((item: Reply) => [item.id, item.status])).toEqual([
        ["a", "pending"],
        ["b", "pending"],
        ["c", "pending"],
        ["own", "pending"],
      ]);
      expect(listed.items.find((item: Reply) => item.id === "own").journal).toEqual([]);
    }),
  ),
);

it.effect("ack_handed_up refuses an unknown id and acknowledges nothing", () =>
  run(freshWorld(), (call) =>
    Effect.gen(function* () {
      yield* handUp("a");
      const error = yield* call({ action: "ack_handed_up", ids: ["a", "missing"] }).pipe(
        Effect.map((value) => JSON.stringify(value)),
        Effect.catch((failure) => Effect.succeed(String(failure))),
      );
      expect(error).toContain('No todo \\"missing\\".');
      expect(yield* untouchedIds).toEqual(["a"]);
    }),
  ),
);

it.effect("ack_handed_up treats singular id as a one-item selection and rejects id+ids", () =>
  run(freshWorld(), (call) =>
    Effect.gen(function* () {
      for (const id of ["a", "b"]) yield* handUp(id);
      yield* call({ action: "ack_handed_up", id: "a" });
      expect(yield* untouchedIds).toEqual(["b"]);

      const conflict = yield* call({ action: "ack_handed_up", id: "b", ids: ["b"] }).pipe(
        Effect.map((value) => JSON.stringify(value)),
        Effect.catch((failure) => Effect.succeed(String(failure))),
      );
      expect(conflict).toContain("ack_handed_up takes ids or id, not both.");
      expect(yield* untouchedIds).toEqual(["b"]);
    }),
  ),
);

it.effect(
  "ack_handed_up skips already-closed todos in ids while still acknowledging open ones",
  () =>
    run(freshWorld(), (call) =>
      Effect.gen(function* () {
        for (const id of ["a", "b"]) yield* handUp(id);
        yield* call({ action: "status", id: "a", status: "done" });
        yield* call({ action: "ack_handed_up", ids: ["a", "b"] });
        expect(yield* untouchedIds).toEqual([]);
      }),
    ),
);

it.effect(
  "ack_handed_up leaves unrelated silent_exit flags intact on empty or unrelated acks and rolls back batch failures",
  () =>
    run(freshWorld(), (call) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        for (const id of ["a", "b"]) yield* handUp(id);
        yield* store.todos.raiseFlag({
          threadId: CHILD,
          kind: "silent_exit",
          episode: "ep-unmoved",
          detail: { parentThreadId: ROOT, count: 2, moved: [] },
        });
        // Empty selection and acknowledging unrelated todos must not clear a silent_exit with no matched moved todo.
        yield* call({ action: "ack_handed_up", ids: [] });
        expect(yield* store.todos.silentExitsFor(ROOT)).toHaveLength(1);
        yield* call({ action: "ack_handed_up", ids: ["a"] });
        expect(yield* store.todos.silentExitsFor(ROOT)).toHaveLength(1);

        // Batch write failure rolls back earlier writes in the same transaction.
        yield* handUp("c");
        let writes = 0;
        const flakyStore: typeof store = {
          ...store,
          todos: {
            ...store.todos,
            write: (row) => {
              writes += 1;
              if (writes === 2) {
                return Effect.fail(new OrchStoreError({ message: "injected batch write failure" }));
              }
              return store.todos.write(row);
            },
          },
        };
        const failed = yield* ackHandedUp(flakyStore, ROOT, ["b", "c"]).pipe(Effect.flip);
        expect(message(failed)).toContain("injected batch write failure");
        expect(yield* untouchedIds).toEqual(["b", "c"]);
      }),
    ),
);
