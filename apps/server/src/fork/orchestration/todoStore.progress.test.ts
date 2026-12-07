import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { layerMemory, OrchStore } from "./store.ts";
import type { TodoRow } from "./todoStore.ts";

const inMemory = <A, E>(body: Effect.Effect<A, E, OrchStore>) =>
  body.pipe(Effect.provide(layerMemory));

const NOW = "2026-12-05T12:00:00.000Z";

const makeTodo = (
  threadId: string,
  id: string,
  over: Partial<Omit<TodoRow, "threadId" | "id">> = {},
): TodoRow => {
  const status = over.status ?? "pending";
  const closed = status === "done" || status === "dropped";
  return {
    threadId,
    id,
    title: `Todo ${id}`,
    status,
    frontState: null,
    why: null,
    unparkCondition: null,
    doneCondition: null,
    ref: null,
    ownerThreadId: null,
    originThreadId: threadId,
    checklist: [],
    journal: [],
    sortKey: 0,
    revision: 1,
    createdAt: NOW,
    updatedAt: NOW,
    closedAt: closed ? NOW : null,
    closedBy: closed ? "agent" : null,
    closeReason: null,
    lastFrontState: null,
    handedUpFrom: null,
    ...over,
  };
};

it.effect("returns an empty array for an empty threadIds list", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.todos.write(makeTodo("thread-a", "t1", { status: "pending" }));
      const rows = yield* store.todos.progressUnits([]);
      expect(rows).toEqual([]);
    }),
  ),
);

it.effect("excludes dropped todos and handed-up tombstones", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.todos.write(
        makeTodo("thread-a", "t-dropped", {
          status: "dropped",
          closedAt: NOW,
          closedBy: "agent",
          closeReason: "obsolete",
          checklist: [
            { id: "c1", text: "one", done: true },
            { id: "c2", text: "two", done: false },
          ],
        }),
      );
      yield* store.todos.write(
        makeTodo("thread-a", "t-tombstone", {
          status: "dropped",
          closedAt: NOW,
          closedBy: "system",
          closeReason: "handed_up",
          handedUpFrom: "thread-child",
        }),
      );
      const rows = yield* store.todos.progressUnits(["thread-a"]);
      expect(rows).toEqual([]);
    }),
  ),
);

it.effect("counts plain todos with empty checklists as 0/1 when open and 1/1 when done", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.todos.write(makeTodo("thread-a", "t1", { status: "pending" }));
      yield* store.todos.write(makeTodo("thread-a", "t2", { status: "in_progress" }));
      yield* store.todos.write(makeTodo("thread-a", "t3", { status: "done" }));

      const rows = yield* store.todos.progressUnits(["thread-a"]);
      expect(rows).toEqual([
        {
          threadId: "thread-a",
          done: 1,
          total: 3,
          hasDelegated: false,
          latestUpdatedAt: NOW,
        },
      ]);
    }),
  ),
);

it.effect("counts checklist items for open todos and marks done todos fully complete", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.todos.write(
        makeTodo("thread-open", "t1", {
          status: "in_progress",
          checklist: [
            { id: "c1", text: "step 1", done: true },
            { id: "c2", text: "step 2", done: false },
            { id: "c3", text: "step 3", done: true },
          ],
        }),
      );
      yield* store.todos.write(
        makeTodo("thread-done", "t2", {
          status: "done",
          checklist: [
            { id: "c1", text: "step 1", done: false },
            { id: "c2", text: "step 2", done: false },
            { id: "c3", text: "step 3", done: true },
          ],
        }),
      );

      const rows = yield* store.todos.progressUnits(["thread-open", "thread-done"]);
      const byThread = new Map(rows.map((r) => [r.threadId, r]));
      expect(byThread.get("thread-open")).toEqual({
        threadId: "thread-open",
        done: 2,
        total: 3,
        hasDelegated: false,
        latestUpdatedAt: NOW,
      });
      expect(byThread.get("thread-done")).toEqual({
        threadId: "thread-done",
        done: 3,
        total: 3,
        hasDelegated: false,
        latestUpdatedAt: NOW,
      });
    }),
  ),
);

it.effect("aggregates per threadId with hasDelegated and latestUpdatedAt in one batch call", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const later = "2026-12-05T12:05:00.000Z";
      // thread-1: unassigned (1/2) + child-a (2/4) + child-b (1/1) = 4/7, delegated
      yield* store.todos.write(makeTodo("thread-1", "t1", { status: "done", ownerThreadId: null }));
      yield* store.todos.write(
        makeTodo("thread-1", "t2", { status: "pending", ownerThreadId: null }),
      );
      yield* store.todos.write(
        makeTodo("thread-1", "t3", {
          status: "in_progress",
          ownerThreadId: "child-a",
          updatedAt: later,
          checklist: [
            { id: "c1", text: "a1", done: true },
            { id: "c2", text: "a2", done: false },
            { id: "c3", text: "a3", done: false },
          ],
        }),
      );
      yield* store.todos.write(
        makeTodo("thread-1", "t4", { status: "done", ownerThreadId: "child-a" }),
      );
      yield* store.todos.write(
        makeTodo("thread-1", "t5", { status: "done", ownerThreadId: "child-b" }),
      );
      // dropped row on thread-1 should not affect counts
      yield* store.todos.write(
        makeTodo("thread-1", "t6", { status: "dropped", ownerThreadId: "child-b" }),
      );

      // thread-2: unassigned only (0/1)
      yield* store.todos.write(
        makeTodo("thread-2", "t1", { status: "pending", ownerThreadId: null }),
      );

      // thread-other: not requested, should not appear
      yield* store.todos.write(
        makeTodo("thread-other", "t1", { status: "done", ownerThreadId: null }),
      );

      const rows = yield* store.todos.progressUnits(["thread-1", "thread-2", "thread-empty"]);
      const sorted = [...rows].sort((a, b) => a.threadId.localeCompare(b.threadId));
      expect(sorted).toEqual([
        {
          threadId: "thread-1",
          done: 4,
          total: 7,
          hasDelegated: true,
          latestUpdatedAt: later,
        },
        {
          threadId: "thread-2",
          done: 0,
          total: 1,
          hasDelegated: false,
          latestUpdatedAt: NOW,
        },
      ]);
    }),
  ),
);

it.effect(
  "excludes ancient done todos on rootThreadId while keeping open, recently closed, and non-root done todos",
  () =>
    inMemory(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        const ancient = "2026-12-05T10:00:00.000Z";
        const cutoff = "2026-12-05T11:59:00.000Z";
        const recent = "2026-12-05T11:59:30.000Z";

        yield* store.todos.write(
          makeTodo("root", "old-done", {
            status: "done",
            closedAt: ancient,
            checklist: [
              { id: "c1", text: "a", done: true },
              { id: "c2", text: "b", done: true },
            ],
          }),
        );
        yield* store.todos.write(
          makeTodo("root", "recent-done", { status: "done", closedAt: recent }),
        );
        yield* store.todos.write(makeTodo("root", "open-todo", { status: "in_progress" }));

        yield* store.todos.write(
          makeTodo("lead", "lead-old-done", { status: "done", closedAt: ancient }),
        );
        yield* store.todos.write(makeTodo("lead", "lead-open", { status: "pending" }));

        const scoped = yield* store.todos.progressUnits(["root", "lead"], {
          rootThreadId: "root",
          recentClosedSince: cutoff,
        });
        const byThread = new Map(scoped.map((r) => [r.threadId, r]));
        expect(byThread.get("root")).toEqual({
          threadId: "root",
          done: 1,
          total: 2,
          hasDelegated: false,
          latestUpdatedAt: NOW,
        });
        expect(byThread.get("lead")).toEqual({
          threadId: "lead",
          done: 1,
          total: 2,
          hasDelegated: false,
          latestUpdatedAt: NOW,
        });

        const unscoped = yield* store.todos.progressUnits(["root", "lead"]);
        const unscopedByThread = new Map(unscoped.map((r) => [r.threadId, r]));
        expect(unscopedByThread.get("root")).toEqual({
          threadId: "root",
          done: 3,
          total: 4,
          hasDelegated: false,
          latestUpdatedAt: NOW,
        });
      }),
    ),
);

it.effect("enforces exact 60s lower bound, upper future bound, and hasNonDroppedTodo on root", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const cutoff = "2026-12-05T11:59:00.000Z";
      const justBefore = "2026-12-05T11:58:59.999Z";
      const until = "2026-12-05T12:00:05.000Z";
      const future = "2026-12-05T12:10:00.000Z";

      expect(yield* store.todos.hasNonDroppedTodo("root")).toBe(false);
      yield* store.todos.write(
        makeTodo("root", "dropped-only", { status: "dropped", closedAt: cutoff }),
      );
      expect(yield* store.todos.hasNonDroppedTodo("root")).toBe(false);

      yield* store.todos.write(
        makeTodo("root", "exact-cutoff", { status: "done", closedAt: cutoff }),
      );
      yield* store.todos.write(
        makeTodo("root", "before-cutoff", { status: "done", closedAt: justBefore }),
      );
      yield* store.todos.write(
        makeTodo("root", "future-done", { status: "done", closedAt: future }),
      );

      expect(yield* store.todos.hasNonDroppedTodo("root")).toBe(true);
      const rows = yield* store.todos.progressUnits(["root"], {
        rootThreadId: "root",
        recentClosedSince: cutoff,
        recentClosedUntil: until,
      });
      expect(rows).toEqual([
        {
          threadId: "root",
          done: 1,
          total: 1,
          hasDelegated: false,
          latestUpdatedAt: NOW,
        },
      ]);
    }),
  ),
);
