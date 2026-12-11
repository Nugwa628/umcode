import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { pendingParents, queued } from "./bubbleQueue.ts";
import { putMember } from "./membershipCache.ts";
import { makeLayer as makeHubLayer } from "./opsHub.ts";
import { member, Phase3World } from "./phase3.testkit.ts";
import { statusNoteFor } from "./status.ts";
import { OrchStore } from "./store.ts";
import { FakeRouting, layerWithRoots } from "./testkit.ts";
import { ackHandedUp, upsertTodo } from "./todos.ts";

const ROOT = "thread:status-root";
const CHILD = "thread:status-child";

it.effect("the status note requests a bubble pass and reads holds from the hub", () => {
  const world = new Phase3World().idle(ROOT).working(CHILD);
  const services = Layer.mergeAll(layerWithRoots([ROOT]), world.layer, new FakeRouting().layer());
  return Effect.gen(function* () {
    queued.clear();
    pendingParents.clear();
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    putMember(CHILD, {
      rootThreadId: ROOT,
      depth: 1,
      kind: "subagent",
      parentThreadId: ROOT,
      roleSlug: null,
    });
    const note = yield* statusNoteFor(ROOT);
    expect(note?.text).toContain("Tree holds: 1 running, 0 waiting.");
    expect(queued.has(ROOT)).toBe(true);
    expect(pendingParents.has(ROOT)).toBe(true);
    queued.clear();
    pendingParents.clear();
  }).pipe(Effect.provide(makeHubLayer().pipe(Layer.provideMerge(services))));
});

it.effect("the handed-up line names t3_todos ack_handed_up and clears once acknowledged", () => {
  const world = new Phase3World().idle(ROOT).working(CHILD);
  const services = Layer.mergeAll(layerWithRoots([ROOT]), world.layer, new FakeRouting().layer());
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    putMember(CHILD, {
      rootThreadId: ROOT,
      depth: 1,
      kind: "subagent",
      parentThreadId: ROOT,
      roleSlug: null,
    });
    for (const id of ["a", "b"]) {
      const row = yield* upsertTodo(store, ROOT, { id, title: `Handed ${id}` });
      yield* store.todos.write({
        ...row,
        revision: row.revision + 1,
        journal: [{ at: row.updatedAt, by: "system", text: `handed up from ${CHILD}: ended` }],
      });
    }
    const before = (yield* statusNoteFor(ROOT))?.text ?? "";
    expect(before).toContain('Handed up to you, not touched yet: 2 ("Handed a", "Handed b").');
    expect(before).toContain("t3_todos ack_handed_up");
    yield* ackHandedUp(store, ROOT, ["a"]);
    expect((yield* statusNoteFor(ROOT))?.text).toContain("not touched yet: 1 (");
    yield* ackHandedUp(store, ROOT, undefined);
    expect((yield* statusNoteFor(ROOT))?.text).not.toContain("Handed up to you");
  }).pipe(Effect.provide(makeHubLayer().pipe(Layer.provideMerge(services))));
});

it.effect(
  "keeps the handed-up counter and ack hint visible when the status note is near 1,500 bytes",
  () => {
    const world = new Phase3World().idle(ROOT).working(CHILD);
    const services = Layer.mergeAll(layerWithRoots([ROOT]), world.layer, new FakeRouting().layer());
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      putMember(CHILD, {
        rootThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        parentThreadId: ROOT,
        roleSlug: null,
      });
      // Fill ~1,310 bytes with silent_exit flags so a long handed-up title list would overflow 1,500 bytes.
      for (let i = 0; i < 8; i += 1) {
        yield* store.todos.raiseFlag({
          threadId: `thread:quiet-child-${i}-${"x".repeat(40)}`,
          kind: "silent_exit",
          episode: `ep-${i}`,
          detail: { parentThreadId: ROOT, count: 1, moved: [] },
        });
      }
      for (const id of ["a", "b", "c"]) {
        const row = yield* upsertTodo(store, ROOT, {
          id,
          title: `Very long handed-up todo title ${id} ${"z".repeat(40)}`,
        });
        yield* store.todos.write({
          ...row,
          revision: row.revision + 1,
          journal: [{ at: row.updatedAt, by: "system", text: `handed up from ${CHILD}: ended` }],
        });
      }
      const text = (yield* statusNoteFor(ROOT))?.text ?? "";
      expect(new TextEncoder().encode(text).length).toBeLessThanOrEqual(1500);
      expect(text).toContain("Handed up to you, not touched yet: 3");
      expect(text).toContain("t3_todos ack_handed_up");

      // Even with only ~45 bytes left, the minimal fallback keeps both the count and t3_todos ack_handed_up.
      yield* store.todos.raiseFlag({
        threadId: `thread:quiet-child-tight-${"x".repeat(16)}`,
        kind: "silent_exit",
        episode: "ep-tight",
        detail: { parentThreadId: ROOT, count: 1, moved: [] },
      });
      const tightText = (yield* statusNoteFor(ROOT))?.text ?? "";
      expect(new TextEncoder().encode(tightText).length).toBeLessThanOrEqual(1500);
      expect(tightText).toContain("3 handed up. t3_todos ack_handed_up.");
    }).pipe(Effect.provide(makeHubLayer().pipe(Layer.provideMerge(services))));
  },
);
