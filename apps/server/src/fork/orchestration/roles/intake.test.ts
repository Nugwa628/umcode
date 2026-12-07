import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as McpToolAccessTestkit from "../../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import { putMember, resetForTests } from "../membershipCache.ts";
import { layerMemory, OrchStore } from "../store.ts";
import { fakeProvider } from "../testkit.ts";
import type { RoleRoute } from "../wire.ts";
import { cacheRootRoles, resetLiveRolesForTests, setProviders } from "./cache.ts";
import { enqueueFailoverNote, intakeTurnError } from "./intake.ts";
import { resetRolesSnapshotForTests } from "./store.ts";

const NOW = Date.parse("2026-12-04T12:00:00.000Z");

const limit = {
  class: "usage_limit",
  message: "5-hour limit reached",
  code: null,
  retryable: false,
} as const;

const threads = (providerTurns: ReadonlyArray<object>) =>
  Layer.mock(ThreadManagementService.ThreadManagementService)({
    getThreadShell: (id) =>
      Effect.succeed({
        ...McpToolAccessTestkit.liveThreadShell(id),
        modelSelection: { instanceId: "claudeAgent", model: "claude-opus" },
      } as never),
    getThreadRecords: () =>
      Effect.succeed({
        turnItems: [{ type: "error", failure: limit }],
        providerTurns,
      } as never),
  });

const route: RoleRoute = {
  roleSlug: "reviewer",
  via: "reviewer",
  entryIndex: 0,
  target: { providerInstanceId: "claudeAgent", model: "claude-opus", effort: null },
  skipped: [],
};

const setup = Effect.sync(() => {
  resetForTests();
  resetLiveRolesForTests();
  resetRolesSnapshotForTests();
  setProviders([fakeProvider({ instanceId: "claudeAgent", models: ["claude-opus"] })]);
});

it.effect("cools a member's model on a limit error and ignores standard threads", () =>
  Effect.gen(function* () {
    yield* setup;
    const store = yield* OrchStore;
    const deferred: Array<Effect.Effect<void>> = [];
    yield* intakeTurnError("thread-plain", limit, NOW, (effect) => deferred.push(effect));
    expect(yield* store.listCooldowns("2026-12-04T12:00:00.000Z")).toEqual([]);
    putMember("thread-kid", {
      rootThreadId: "root",
      depth: 1,
      kind: "subagent",
      roleSlug: null,
      parentThreadId: "root",
    });
    yield* intakeTurnError("thread-kid", limit, NOW, (effect) => deferred.push(effect));
    expect(yield* store.listCooldowns("2026-12-04T12:00:00.000Z")).toEqual([
      expect.objectContaining({
        providerInstanceId: "claudeAgent",
        model: "claude-opus",
        reason: "usage_limit",
        sourceThreadId: "thread-kid",
        untilAt: "2026-12-04T12:15:00.000Z",
      }),
    ]);
    expect(deferred).toHaveLength(1);
  }).pipe(Effect.provide(Layer.mergeAll(layerMemory, threads([])))),
);

const member = (threadId: string, routeJson: string | null) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    return yield* store.upsertMember({
      threadId,
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      roleSlug: "reviewer",
      roleSource: "orch_delegate",
      routeJson,
      source: "delegate",
    });
  });

it.effect(
  "tells the parent once, conservatively, even when a routed child left no provider turn",
  () =>
    Effect.gen(function* () {
      yield* setup;
      const store = yield* OrchStore;
      const row = yield* member("thread-kid", JSON.stringify(route));
      yield* enqueueFailoverNote(row, "task-1", "2026-12-04T12:00:00.000Z");
      yield* enqueueFailoverNote(row, "task-1", "2026-12-04T12:00:00.000Z");
      const notes = yield* store.pendingOutbox("2026-12-04T12:01:00.000Z", 10);
      expect(notes).toHaveLength(1);
      expect(notes[0]).toMatchObject({ threadId: "root", kind: "failover" });
      expect(notes[0]!.text).toContain("after it started, so it may have done part of the task");
      expect(notes[0]!.text).toContain("Check its thread before you re-delegate");
      const unrouted = yield* member("thread-plain-kid", null);
      yield* enqueueFailoverNote(unrouted, "task-2", "2026-12-04T12:00:00.000Z");
      expect(yield* store.pendingOutbox("2026-12-04T12:01:00.000Z", 10)).toHaveLength(1);
    }).pipe(Effect.provide(Layer.mergeAll(layerMemory, threads([])))),
);

it.effect("says a child that stopped after a provider turn may have done part of the task", () =>
  Effect.gen(function* () {
    yield* setup;
    const store = yield* OrchStore;
    const row = yield* member("thread-kid", JSON.stringify(route));
    yield* enqueueFailoverNote(row, "task-1", "2026-12-04T12:00:00.000Z");
    const [note] = yield* store.pendingOutbox("2026-12-04T12:01:00.000Z", 10);
    expect(note!.text).toContain("after it started, so it may have done part of the task");
  }).pipe(Effect.provide(Layer.mergeAll(layerMemory, threads([{ id: "turn-1" }])))),
);

it.effect.each([
  ["claudeAgent", "effort"],
  ["codex", "reasoningEffort"],
  ["opencode", "variant"],
  ["antigravity", "thought_level"],
] as const)("names the next target's %s effort from its %s option", ([instanceId, id]) =>
  Effect.gen(function* () {
    yield* setup;
    const store = yield* OrchStore;
    cacheRootRoles("root", {
      roles: [
        {
          slug: "reviewer",
          effectiveChain: [
            { entry: route.target!, from: "reviewer", inherited: false },
            {
              entry: {
                providerInstanceId: instanceId,
                model: "next",
                options: [{ id, value: "high" }],
              },
              from: "reviewer",
              inherited: false,
            },
            {
              entry: { providerInstanceId: "codex", model: "bare" },
              from: "reviewer",
              inherited: false,
            },
          ],
        },
      ],
      routes: {},
      cooldowns: [],
      shared: {},
    } as never);
    const row = yield* member("thread-kid", JSON.stringify(route));
    yield* enqueueFailoverNote(row, "task-1", "2026-12-04T12:00:00.000Z");
    const [note] = yield* store.pendingOutbox("2026-12-04T12:01:00.000Z", 10);
    expect(note!.text).toContain(`the role's next target is ${instanceId}/next (high)`);
  }).pipe(Effect.provide(Layer.mergeAll(layerMemory, threads([])))),
);
