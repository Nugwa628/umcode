import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { pendingParents, queued } from "./bubbleQueue.ts";
import { putMember } from "./membershipCache.ts";
import { makeLayer as makeHubLayer } from "./opsHub.ts";
import { member, Phase3World } from "./phase3.testkit.ts";
import { statusNoteFor } from "./status.ts";
import { FakeRouting, layerWithRoots } from "./testkit.ts";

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
