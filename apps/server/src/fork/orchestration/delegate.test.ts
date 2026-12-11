import { expect, it } from "@effect/vitest";
import {
  CommandId,
  OrchestratorMcpDelegateTaskInput as DelegateTaskInputSchema,
  OrchestratorMcpFailure,
} from "@t3tools/contracts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import type {
  OrchestratorMcpDelegateTaskInput,
  OrchestratorMcpDelegateTaskResult,
} from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";

import type * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import { lowerBarrier, raiseBarrier, sweep } from "./admission.ts";
import { delegateRouted, forkDelegate } from "./delegate.ts";
import { hasRoleGuidelines, MEMBER_TASK_LIMIT } from "./instructions.ts";
import {
  initPlan,
  launchPlanNode,
  planDelegateNamespace,
  resetPlanRuntimeForTests,
} from "./plan.ts";
import { approvePlanForTest } from "./planV9.testkit.ts";
import { ownerSetPlanReview, requestPlanReview } from "./planReview.ts";
import { applyMode, refreshCache, resolveMembership } from "./membership.ts";
import { adoptChain, membershipOf, putMember, resetForTests } from "./membershipCache.ts";
import { agentPolicyOf } from "./agentPolicy.ts";
import { resetLiveRolesForTests } from "./roles/cache.ts";
import { DEFAULT_ROLE_GUIDELINES } from "./roles/catalog.ts";
import { resetRolesSnapshotForTests, roleRow, saveRole } from "./roles/store.ts";
import {
  FakeRouting,
  FakeWorld,
  fakeProvider,
  layerMemoryBare,
  layerWithRoots,
} from "./testkit.ts";
import { layerMemory, OrchStore, OrchStoreError } from "./store.ts";

const scopeOf = (threadId: string, namespace = "ns"): McpInvocationContext.McpInvocationScope =>
  ({
    environmentId: "environment:local",
    requestNamespace: namespace,
    thread: { threadId, providerSessionId: "s", providerInstanceId: "codex" },
    client: undefined,
    capabilities: new Set(["orchestration"]),
    issuedAt: 1,
  }) as never;

const resultOf = (taskId: string, childThreadId: string | null) =>
  ({
    taskId,
    childThreadId,
    childRunId: null,
    childNodeId: taskId,
    status: "running",
    workState: "working",
    next: "wait",
  }) as unknown as OrchestratorMcpDelegateTaskResult;

const input = (
  over: Partial<OrchestratorMcpDelegateTaskInput> = {},
): OrchestratorMcpDelegateTaskInput => ({ task: "Do the thing", ...over }) as never;

const world = () => {
  const fake = new FakeWorld();
  fake.add("root");
  return fake;
};

const env = (fake: FakeWorld, roots: ReadonlyArray<string> = ["root"]) =>
  Layer.mergeAll(layerWithRoots(roots, layerMemoryBare), fake.layer);

it.effect("leaves a non-member's delegation untouched", () => {
  const fake = world();
  fake.add("outsider");
  return Effect.gen(function* () {
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const result = yield* forkDelegate(scopeOf("outsider"), input(), (next) => {
      seen.push(next);
      return Effect.succeed(resultOf("t", "c"));
    });
    expect(seen[0]).toEqual(input());
    expect(result.taskId).toBe("t");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("adds one brief line, fills the request id and records role and child", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    yield* forkDelegate(scopeOf("root"), input({ role: "review" }), (next) => {
      seen.push(next);
      return Effect.succeed(resultOf("task-1", "child-1"));
    });
    const sent = seen[0]!;
    expect(sent.task.startsWith("Do the thing")).toBe(true);
    expect(sent.task).toContain("[Umcode orchestration: you are depth 1 of 3.");
    expect(sent.task.length - "Do the thing".length).toBeLessThanOrEqual(256);
    expect(sent.clientRequestId).toMatch(/^umcode-/);
    expect(sent.role).toBe("review");
    expect(yield* store.getMember("child-1")).toMatchObject({
      parentThreadId: "root",
      depth: 1,
      taskId: "task-1",
      roleSlug: "reviewer",
      roleSource: "delegate_role",
      source: "delegate",
    });
    const [reservation] = yield* store.liveReservations("root");
    expect(reservation).toMatchObject({
      state: "bound",
      childThreadId: "child-1",
      taskId: "task-1",
    });
    const again = yield* forkDelegate(
      scopeOf("root"),
      input({ task: sent.task, clientRequestId: sent.clientRequestId! }),
      (next) => {
        seen.push(next);
        return Effect.succeed(resultOf("task-1", "child-1"));
      },
    );
    expect(again.taskId).toBe("task-1");
    expect(seen[1]!.task).toBe(sent.task);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keys the reservation by the URI-encoded command id upstream receipts use", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* forkDelegate(scopeOf("root", "a b/c"), input({ clientRequestId: "x:y" as never }), () =>
      Effect.succeed(resultOf("task-1", "child-1")),
    );
    const row = yield* store.reservationByKey(
      "local_delegate",
      "command:mcp:a%20b%2Fc:delegate-task:x%3Ay",
    );
    expect(row).not.toBeNull();
  }).pipe(Effect.provide(env(fake)));
});

it.effect("refuses at the depth cap and over the task budget, reserving nothing", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    fake.child("root", "mid1", "task-mid1");
    fake.child("mid1", "mid2", "task-mid2");
    fake.child("mid2", "deep", "task-deep");
    const deep = yield* forkDelegate(scopeOf("deep"), input(), () =>
      Effect.succeed(resultOf("t", "c")),
    ).pipe(Effect.flip);
    expect(deep.message).toContain("Orchestration depth limit 3 reached (you are depth 3)");
    const long = yield* forkDelegate(
      scopeOf("root"),
      input({ task: "x".repeat(MEMBER_TASK_LIMIT + 1) }),
      () => Effect.succeed(resultOf("t", "c")),
    ).pipe(Effect.flip);
    expect(long.message).toContain("12,544 characters");
    expect(yield* store.liveReservations("root")).toHaveLength(0);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("refuses past the active limit and frees the slot when the launch fails", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    applyMode(yield* store.putMode("root", { enabled: true, maxActive: 1, source: "owner" }, 1));
    const gate = yield* Deferred.make<void>();
    const first = yield* forkDelegate(scopeOf("root"), input(), () =>
      Deferred.await(gate).pipe(Effect.as(resultOf("t1", "c1"))),
    ).pipe(Effect.forkChild({ startImmediately: true }));
    yield* Effect.yieldNow;
    const full = yield* forkDelegate(scopeOf("root"), input(), () =>
      Effect.succeed(resultOf("t2", "c2")),
    ).pipe(Effect.flip);
    expect(full.message).toContain("already runs 1 agents (limit 1)");
    yield* Deferred.succeed(gate, undefined);
    yield* Fiber.join(first);
    yield* store.releaseByChild({ threadId: "c1" }, "terminal");
    yield* store.markEnded("c1", "2026-01-01T00:00:00.000Z");
    const failing = yield* forkDelegate(scopeOf("root"), input(), () =>
      Effect.fail(new (class extends Error {})() as never),
    ).pipe(Effect.ignore);
    expect(failing).toBeUndefined();
    expect(yield* store.activeCount("root")).toBe(0);
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "never holds the tree lock while launching, so a waiting parent cannot stall a child",
  () => {
    const fake = world();
    fake.child("root", "lead", "task-lead");
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "lead",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        roleSlug: "lead",
        roleSource: "orch_delegate",
        source: "delegate",
      });
      putMember("lead", {
        rootThreadId: "root",
        depth: 1,
        kind: "subagent",
        parentThreadId: "root",
        roleSlug: "lead",
      });
      const parentWaits = yield* Deferred.make<void>();
      const parent = yield* forkDelegate(scopeOf("root"), input({ mode: "wait" }), () =>
        Deferred.await(parentWaits).pipe(Effect.as(resultOf("t-root", "c-root"))),
      ).pipe(Effect.forkChild({ startImmediately: true }));
      yield* Effect.yieldNow;
      const childResult = yield* forkDelegate(scopeOf("lead"), input(), () =>
        Effect.succeed(resultOf("t-lead", "c-lead")),
      ).pipe(Effect.timeout("2 seconds"));
      expect(childResult.taskId).toBe("t-lead");
      yield* Deferred.succeed(parentWaits, undefined);
      yield* Fiber.join(parent);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "releases a local reservation on interruption, and keeps a linked one under its lease",
  () => {
    const fake = world();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const hang = yield* forkDelegate(
        scopeOf("root"),
        input({ clientRequestId: "local-1" as never }),
        () => Effect.never,
      ).pipe(Effect.forkChild({ startImmediately: true }));
      yield* Effect.yieldNow;
      expect(yield* store.activeCount("root")).toBe(1);
      yield* Fiber.interrupt(hang);
      expect(yield* store.activeCount("root")).toBe(0);
      expect(
        (yield* store.reservationByKey("local_delegate", "command:mcp:ns:delegate-task:local-1"))
          ?.releaseReason,
      ).toBe("interrupted");
      const remote = input({
        clientRequestId: "remote-1" as never,
        target: { environmentId: "environment:peer" } as never,
      });
      yield* forkDelegate(scopeOf("root"), remote, () =>
        Effect.fail(new Error("peer down") as never),
      ).pipe(Effect.ignore);
      const row = yield* store.reservationByKey(
        "remote_delegate",
        "command:mcp:ns:remote-delegate:remote-1",
      );
      expect(row).toMatchObject({ state: "reserved", environmentId: "environment:peer" });
      expect(row?.leaseUntil).not.toBeNull();
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect("keeps a reservation that already has a receipt for the follower to bind", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* forkDelegate(scopeOf("root"), input({ clientRequestId: "with-receipt" as never }), () =>
      Effect.sync(() => fake.receipts.add("command:mcp:ns:delegate-task:with-receipt")).pipe(
        Effect.andThen(Effect.fail(new Error("late") as never)),
      ),
    ).pipe(Effect.ignore);
    expect(
      (yield* store.reservationByKey("local_delegate", "command:mcp:ns:delegate-task:with-receipt"))
        ?.state,
    ).toBe("reserved");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("stops a launch at the fence when an ancestor is being cancelled", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    raiseBarrier(["root"], "token");
    const refused = yield* forkDelegate(scopeOf("root"), input(), () =>
      Effect.succeed(resultOf("t", "c")),
    ).pipe(Effect.flip, Effect.ensuring(Effect.sync(() => lowerBarrier(["root"], "token"))));
    expect(refused.message).toContain("is being cancelled; this delegation was not started.");
    expect(yield* store.activeCount("root")).toBe(0);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("frees the slot of a remote delegation whose replayed result is already terminal", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const terminal = { ...resultOf("task-r", null), status: "completed" };
    yield* forkDelegate(
      scopeOf("root"),
      input({
        clientRequestId: "remote-done" as never,
        target: { environmentId: "environment:peer" } as never,
      }),
      () => Effect.succeed(terminal as OrchestratorMcpDelegateTaskResult),
    );
    expect(yield* store.activeCount("root")).toBe(0);
    expect(
      (yield* store.reservationByKey(
        "remote_delegate",
        "command:mcp:ns:remote-delegate:remote-done",
      ))?.releaseReason,
    ).toBe("terminal");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps a revived reservation whose launch is still in flight through a sweep", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    applyMode(yield* store.putMode("root", { enabled: true, maxActive: 1, source: "owner" }, 1));
    const request = input({ clientRequestId: "slow" as never });
    yield* forkDelegate(scopeOf("root"), request, () =>
      Effect.fail(new Error("launch failed") as never),
    ).pipe(Effect.ignore);
    expect(yield* store.activeCount("root")).toBe(0);
    yield* TestClock.adjust("3 minutes");
    const gate = yield* Deferred.make<void>();
    const revived = yield* forkDelegate(scopeOf("root"), request, () =>
      Deferred.await(gate).pipe(Effect.as(resultOf("t-slow", "c-slow"))),
    ).pipe(Effect.forkChild({ startImmediately: true }));
    yield* Effect.yieldNow;
    yield* TestClock.adjust("3 minutes");
    yield* sweep();
    const row = yield* store.reservationByKey(
      "local_delegate",
      "command:mcp:ns:delegate-task:slow",
    );
    expect(row?.state).toBe("reserved");
    const second = yield* forkDelegate(scopeOf("root"), input(), () =>
      Effect.succeed(resultOf("t2", "c2")),
    ).pipe(Effect.flip);
    expect(second.message).toContain("already runs 1 agents (limit 1)");
    yield* Deferred.succeed(gate, undefined);
    expect((yield* Fiber.join(revived)).taskId).toBe("t-slow");
  }).pipe(Effect.provide(env(fake)));
});

const staleRow = {
  id: "stale",
  rootThreadId: "root",
  parentThreadId: "root",
  kind: "local_delegate" as const,
  requestKey: "command:mcp:ns:delegate-task:stale",
  requestNamespace: "ns",
  clientRequestId: "stale",
};

const sweepPausedBeforeRootLock = () => {
  const gate = {
    armed: false,
    reached: Deferred.makeUnsafe<void>(),
    resume: Deferred.makeUnsafe<void>(),
  };
  const layer = Layer.effect(
    OrchStore,
    Effect.map(Effect.service(OrchStore), (store) => ({
      ...store,
      withRootLock: <A, E, R>(rootThreadId: string, effect: Effect.Effect<A, E, R>) =>
        Effect.suspend(() => {
          if (!gate.armed) return store.withRootLock(rootThreadId, effect);
          gate.armed = false;
          return Deferred.succeed(gate.reached, undefined).pipe(
            Effect.andThen(Deferred.await(gate.resume)),
            Effect.andThen(store.withRootLock(rootThreadId, effect)),
          );
        }),
    })),
  ).pipe(Layer.provide(layerMemory));
  return { gate, layer: layer as unknown as typeof layerMemory };
};

it.effect(
  "never abandons a stale reservation whose replay entered dispatch during the sweep",
  () => {
    const fake = world();
    const paused = sweepPausedBeforeRootLock();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      applyMode(yield* store.putMode("root", { enabled: true, maxActive: 1, source: "owner" }, 1));
      yield* store.reserve(staleRow, 1);
      yield* TestClock.adjust("3 minutes");
      paused.gate.armed = true;
      const sweeping = yield* sweep().pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(paused.gate.reached);
      const dispatched = yield* Deferred.make<void>();
      const gate = yield* Deferred.make<void>();
      const replay = yield* forkDelegate(
        scopeOf("root"),
        input({ clientRequestId: "stale" as never }),
        () =>
          Deferred.succeed(dispatched, undefined).pipe(
            Effect.andThen(Deferred.await(gate)),
            Effect.as(resultOf("t-stale", "c-stale")),
          ),
      ).pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(dispatched);
      yield* Deferred.succeed(paused.gate.resume, undefined);
      yield* Fiber.join(sweeping);
      expect(yield* store.getReservation("stale")).toMatchObject({ state: "reserved" });
      const second = yield* forkDelegate(scopeOf("root"), input(), () =>
        Effect.succeed(resultOf("t2", "c2")),
      ).pipe(Effect.flip);
      expect(second.message).toContain("already runs 1 agents (limit 1)");
      yield* Deferred.succeed(gate, undefined);
      expect((yield* Fiber.join(replay)).taskId).toBe("t-stale");
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"], paused.layer), fake.layer)));
  },
);

it.effect(
  "keeps a stale reservation whose replay committed and failed while the sweep waited for the root lock",
  () => {
    const fake = world();
    const paused = sweepPausedBeforeRootLock();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.reserve(staleRow, 1);
      yield* TestClock.adjust("3 minutes");
      paused.gate.armed = true;
      const sweeping = yield* sweep().pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(paused.gate.reached);
      const failed = yield* forkDelegate(
        scopeOf("root"),
        input({ clientRequestId: "stale" as never }),
        () =>
          Effect.sync(() => fake.receipts.add(staleRow.requestKey)).pipe(
            Effect.andThen(Effect.fail(new Error("could not read the result") as never)),
          ),
      ).pipe(Effect.flip);
      expect(failed).toBeInstanceOf(Error);
      expect(yield* store.getReservation("stale")).toMatchObject({ state: "reserved" });
      yield* Deferred.succeed(paused.gate.resume, undefined);
      yield* Fiber.join(sweeping);
      const row = yield* store.getReservation("stale");
      expect(row).toMatchObject({ state: "bound", releaseReason: null });
      expect(yield* store.activeCount("root")).toBe(1);
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"], paused.layer), fake.layer)));
  },
);

it.effect("never abandons a reservation revived after the sweep read it", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const request = {
      id: "r",
      rootThreadId: "root",
      parentThreadId: "root",
      kind: "local_delegate" as const,
      requestKey: "command:mcp:ns:delegate-task:revived",
      requestNamespace: "ns",
      clientRequestId: "revived",
    };
    yield* store.reserve(request, 1);
    const observed = (yield* store.getReservation("r"))!;
    yield* TestClock.adjust("3 minutes");
    yield* store.releaseReservation("r", "failed");
    yield* store.reserve(request, 1);
    expect(yield* store.abandonReservation("r", observed.createdAt)).toBe(false);
    expect(yield* store.getReservation("r")).toMatchObject({ state: "reserved" });
  }).pipe(Effect.provide(env(fake)));
});

it.effect("dates a revived reservation from its revival, so a sweep judges the new launch", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const request = {
      id: "r",
      rootThreadId: "root",
      parentThreadId: "root",
      kind: "local_delegate" as const,
      requestKey: "command:mcp:ns:delegate-task:old",
      requestNamespace: "ns",
      clientRequestId: "old",
    };
    yield* store.reserve(request, 1);
    yield* store.releaseReservation("r", "failed");
    yield* TestClock.adjust("3 minutes");
    yield* store.reserve(request, 1);
    yield* sweep();
    expect(yield* store.getReservation("r")).toMatchObject({ state: "reserved" });
  }).pipe(Effect.provide(env(fake)));
});

const runWith =
  (seen: Array<OrchestratorMcpDelegateTaskInput>) => (next: OrchestratorMcpDelegateTaskInput) => {
    seen.push(next);
    return Effect.succeed(resultOf("task-1", "child-1"));
  };

it.effect("prepends the seeded default guidelines to a review delegation", () => {
  const fake = world();
  return Effect.gen(function* () {
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const delegated = yield* delegateRouted(
      scopeOf("root"),
      input({ role: "review" }),
      runWith(seen),
    );
    const task = seen[0]!.task;
    expect(task.startsWith('<role_guidelines role="reviewer" bytes="')).toBe(true);
    expect(task).toContain(DEFAULT_ROLE_GUIDELINES["*"]!);
    expect(task).toContain(DEFAULT_ROLE_GUIDELINES["reviewer"]!);
    expect(task).toContain("don't invent unrelated cold-start findings");
    expect(delegated.guidelines?.sources).toEqual(["global"]);
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), fake.layer)));
});

it.effect("prepends the role's guidelines before the task and keeps the brief line last", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.putRoleGuideline(null, "*", "GLOBAL-ALL", 0);
    yield* store.putRoleGuideline(null, "reviewer", "GLOBAL-REVIEWER", 0);
    yield* store.putRoleGuideline("root", "reviewer", "ROOT-REVIEWER", 0);
    yield* store.putRoleGuideline("other", "reviewer", "OTHER-ROOT", 0);
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const delegated = yield* delegateRouted(
      scopeOf("root"),
      input({ role: "review" }),
      runWith(seen),
    );
    const task = seen[0]!.task;
    const at = (text: string) => task.indexOf(text);
    expect(task.startsWith('<role_guidelines role="reviewer" bytes="')).toBe(true);
    expect(at("GLOBAL-ALL")).toBeLessThan(at("GLOBAL-REVIEWER"));
    expect(at("GLOBAL-REVIEWER")).toBeLessThan(at("ROOT-REVIEWER"));
    expect(task).not.toContain("OTHER-ROOT");
    expect(at("</role_guidelines>\n\nDo the thing")).toBeGreaterThan(0);
    expect(at("[Umcode orchestration: you are depth 1 of 3.")).toBeGreaterThan(at("Do the thing"));
    expect(task.endsWith("don't re-decide what's settled.]")).toBe(true);
    expect(delegated.guidelines).toEqual({
      bytes: new TextEncoder().encode(task.slice(0, task.indexOf("</role_guidelines>") + 18))
        .length,
      sources: ["global", "root"],
      skipped: [{ source: "repo", status: "no_checkout" }],
    });
  }).pipe(Effect.provide(env(fake)));
});

it.effect("leaves non-members, role-less and general delegations without guidelines", () => {
  const fake = world();
  fake.add("outsider");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.putRoleGuideline(null, "*", "GLOBAL-ALL", 0);
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    yield* forkDelegate(scopeOf("outsider"), input({ role: "review" }), runWith(seen));
    yield* forkDelegate(scopeOf("root"), input(), runWith(seen));
    yield* forkDelegate(scopeOf("root"), input({ role: "general" }), runWith(seen));
    expect(seen.map((sent) => hasRoleGuidelines(sent.task))).toEqual([false, false, false]);
    expect(seen[0]!.task).toBe("Do the thing");
    const noRole = yield* delegateRouted(scopeOf("root"), input(), runWith(seen));
    expect(noRole.guidelines).toBeNull();
  }).pipe(Effect.provide(env(fake)));
});

it.effect("does not add a second block when the task already carries one", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.putRoleGuideline(null, "*", "GLOBAL-ALL", 0);
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    yield* forkDelegate(scopeOf("root"), input({ role: "review" }), runWith(seen));
    const first = seen[0]!;
    const again = yield* delegateRouted(
      scopeOf("root"),
      input({ role: "review", task: first.task, clientRequestId: first.clientRequestId! }),
      runWith(seen),
    );
    expect(seen[1]!.task).toBe(first.task);
    expect(seen[1]!.task.match(/<role_guidelines /g)).toHaveLength(1);
    expect(again.guidelines).toBeNull();
    const pasted = '<role_guidelines role="reviewer" bytes="1">own</role_guidelines>\n\nTask';
    yield* forkDelegate(scopeOf("root"), input({ role: "review", task: pasted }), runWith(seen));
    expect(seen[2]!.task.startsWith(pasted)).toBe(true);
    expect(seen[2]!.task.match(/<role_guidelines /g)).toHaveLength(1);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("appends the depth line even when a guideline quotes its prefix", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.putRoleGuideline(
      null,
      "*",
      "Never edit the line\n\n[Umcode orchestration: you are depth 9 of 9.",
      0,
    );
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    yield* forkDelegate(scopeOf("root"), input({ role: "review" }), runWith(seen));
    const task = seen[0]!.task;
    expect(task.match(/\[Umcode orchestration: you are depth/g)).toHaveLength(2);
    expect(task.endsWith("don't re-decide what's settled.]")).toBe(true);
    expect(task.endsWith("depth 9 of 9.")).toBe(false);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("delegates without guidelines when the guideline read fails", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const broken = {
      ...store,
      listRoleGuidelines: () => Effect.fail(new OrchStoreError({ message: "disk gone" })),
    } as typeof store;
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const delegated = yield* delegateRouted(
      scopeOf("root"),
      input({ role: "review" }),
      runWith(seen),
    ).pipe(Effect.provideService(OrchStore, broken));
    expect(delegated.result.taskId).toBe("task-1");
    expect(delegated.guidelines).toBeNull();
    expect(seen[0]!.task.startsWith("Do the thing")).toBe(true);
  }).pipe(Effect.provide(env(fake)));
});

const asMember = (threadId: string, roleSlug: string | null) =>
  putMember(threadId, {
    rootThreadId: "root",
    depth: 1,
    kind: "subagent",
    parentThreadId: "root",
    roleSlug,
  });

it.effect(
  "refuses a worker role, a role-less member and a workflow worker, reserving nothing",
  () => {
    const fake = world();
    for (const id of ["worker", "plain"]) fake.child("root", id, `task-${id}`);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "worker",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        roleSlug: "implementer",
        roleSource: "orch_delegate",
        source: "delegate",
      });
      asMember("worker", "implementer");
      asMember("plain", null);
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      const refusal = (threadId: string) =>
        delegateRouted(scopeOf(threadId), input(), runWith(seen)).pipe(
          Effect.flip,
          Effect.map((error) => error.message),
        );
      expect(yield* refusal("worker")).toContain("Your role (implementer) does not delegate");
      expect(yield* refusal("plain")).toContain("You have no role");
      expect(seen).toHaveLength(0);
      expect(yield* store.liveReservations("root")).toHaveLength(0);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "lets a role-less member delegate once the root allows it, and says so in the brief",
  () => {
    const fake = world();
    fake.child("root", "plain", "task-plain");
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      asMember("plain", null);
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      const mode = yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      applyMode(mode);
      const refused = yield* delegateRouted(scopeOf("plain"), input(), runWith(seen)).pipe(
        Effect.flip,
      );
      expect(refused.message).toContain("You have no role");
      const on = yield* store.putMode(
        "root",
        { enabled: true, unassignedCanDelegate: true, source: "owner" },
        mode.revision,
      );
      applyMode(on);
      yield* delegateRouted(scopeOf("plain"), input(), runWith(seen));
      expect(seen[0]!.task).toContain(
        "[Umcode orchestration: you are depth 2 of 3. You may delegate",
      );
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect("tells a delegated worker role and a role-less child that they may not delegate", () => {
  const fake = world();
  return Effect.gen(function* () {
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    yield* delegateRouted(scopeOf("root"), input({ role: "implementation" }), runWith(seen));
    yield* delegateRouted(scopeOf("root"), input({ role: "general" }), runWith(seen));
    expect(seen[0]!.task).toContain("You may not delegate sub-tasks");
    expect(seen[1]!.task).toContain("You may not delegate sub-tasks");
  }).pipe(Effect.provide(env(fake)));
});

const firstTurn = (next: OrchestratorMcpDelegateTaskInput) => {
  const key = `command:mcp:ns:delegate-task:${encodeURIComponent(next.clientRequestId!)}`;
  const id = derive.delegatedTaskThread({ commandId: CommandId.make(key) });
  adoptChain(
    [{ id, parent: "root", kind: "subagent", taskId: null, childRunId: null, origin: null }],
    {
      rootThreadId: "root",
      depth: 0,
      kind: "root",
      parentThreadId: null,
      roleSlug: null,
    },
  );
  return { id, roleSlug: membershipOf(id)?.roleSlug, policy: agentPolicyOf(id)?.kind };
};

it.effect("gives each delegated child its own role on its very first turn", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const mode = yield* store.putMode("root", { enabled: true, source: "owner" }, null);
    applyMode(
      yield* store.putMode(
        "root",
        { enabled: true, unassignedCanDelegate: true, source: "owner" },
        mode.revision,
      ),
    );
    const seen: Array<ReturnType<typeof firstTurn>> = [];
    const launch = (next: OrchestratorMcpDelegateTaskInput) =>
      Effect.sync(() => {
        seen.push(firstTurn(next));
        return resultOf(`task-${seen.length}`, `child-${seen.length}`);
      });
    yield* forkDelegate(scopeOf("root"), input({ role: "implementation" }), launch);
    yield* forkDelegate(scopeOf("root"), input({ task: "Plan it" }), launch, { roleSlug: "lead" });
    yield* forkDelegate(scopeOf("root"), input({ task: "Free" }), launch);
    expect(seen.map((turn) => [turn.roleSlug, turn.policy])).toEqual([
      ["implementer", "worker"],
      ["lead", "lead"],
      [null, "lead"],
    ]);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("forgets the pending role of a delegation that failed to launch", () => {
  const fake = world();
  return Effect.gen(function* () {
    let failed: ReturnType<typeof firstTurn> | undefined;
    const launch = (next: OrchestratorMcpDelegateTaskInput) =>
      Effect.suspend(() => {
        failed = { id: firstTurn(next).id, roleSlug: undefined, policy: undefined };
        return Effect.fail(new OrchestratorMcpFailure({ code: "invalid_request", message: "no" }));
      });
    yield* forkDelegate(scopeOf("root"), input({ role: "implementation" }), launch).pipe(
      Effect.flip,
    );
    putMember(failed!.id, {
      rootThreadId: "root",
      depth: 1,
      kind: "subagent",
      parentThreadId: "root",
      roleSlug: null,
    });
    expect(membershipOf(failed!.id)?.roleSlug).toBeNull();
  }).pipe(Effect.provide(env(fake)));
});

const childOf = (clientRequestId: string) =>
  derive.delegatedTaskThread({
    commandId: CommandId.make(
      `command:mcp:ns:delegate-task:${encodeURIComponent(clientRequestId)}`,
    ),
  });

it.effect("keeps the assigned role when a first-turn lookup stored the member without one", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const mode = yield* store.putMode("root", { enabled: true, source: "owner" }, null);
    applyMode(
      yield* store.putMode(
        "root",
        { enabled: true, unassignedCanDelegate: true, source: "owner" },
        mode.revision,
      ),
    );
    const childId = childOf("first-turn");
    yield* forkDelegate(
      scopeOf("root"),
      input({ role: "implementation", clientRequestId: "first-turn" as never }),
      () =>
        Effect.gen(function* () {
          yield* store.upsertMember({
            threadId: childId,
            rootThreadId: "root",
            parentThreadId: "root",
            depth: 1,
            kind: "subagent",
            source: "fallback",
          });
          expect((yield* store.getMember(childId))?.roleSlug).toBeNull();
          return resultOf("task-1", childId);
        }).pipe(Effect.orDie),
    );
    expect(yield* store.getMember(childId)).toMatchObject({
      roleSlug: "implementer",
      roleSource: "delegate_role",
    });
    yield* refreshCache();
    expect(membershipOf(childId)?.roleSlug).toBe("implementer");
    expect(agentPolicyOf(childId)?.kind).toBe("worker");
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "leaves no pending role behind when the reservation check fails before the launch",
  () => {
    const fake = world();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const broken = {
        ...store,
        getReservation: () => Effect.fail(new OrchStoreError({ message: "disk gone" })),
      } as typeof store;
      const launched: Array<string> = [];
      const refused = yield* forkDelegate(
        scopeOf("root"),
        input({ role: "implementation", clientRequestId: "never-launched" as never }),
        (next) =>
          Effect.suspend(() => {
            launched.push(next.task);
            return Effect.succeed(resultOf("task-1", childOf("never-launched")));
          }),
      ).pipe(Effect.provideService(OrchStore, broken), Effect.flip);
      expect(refused.message).toContain("disk gone");
      expect(launched).toHaveLength(0);
      const childId = childOf("never-launched");
      const held = yield* store.reservationByKey(
        "local_delegate",
        "command:mcp:ns:delegate-task:never-launched",
      );
      yield* store.releaseReservation(held!.id, "refused");
      yield* refreshCache();
      putMember(childId, {
        rootThreadId: "root",
        depth: 1,
        kind: "subagent",
        parentThreadId: "root",
        roleSlug: null,
      });
      expect(membershipOf(childId)?.roleSlug).toBeNull();
    }).pipe(Effect.provide(env(fake)));
  },
);

const allowRoleless = Effect.gen(function* () {
  const store = yield* OrchStore;
  const mode = yield* store.putMode("root", { enabled: true, source: "owner" }, null);
  applyMode(
    yield* store.putMode(
      "root",
      { enabled: true, unassignedCanDelegate: true, source: "owner" },
      mode.revision,
    ),
  );
});

it.effect("keeps a committed child's role from its reservation when the member write fails", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* allowRoleless;
    const store = yield* OrchStore;
    const childId = childOf("member-write-fails");
    const broken = {
      ...store,
      upsertMember: () => Effect.fail(new OrchStoreError({ message: "disk gone" })),
    } as typeof store;
    yield* forkDelegate(
      scopeOf("root"),
      input({ role: "implementation", clientRequestId: "member-write-fails" as never }),
      () =>
        Effect.sync(() => {
          fake.child("root", childId, "task-1");
          return resultOf("task-1", childId);
        }),
    ).pipe(Effect.provideService(OrchStore, broken));
    expect(yield* store.getMember(childId)).toBeNull();
    yield* resolveMembership(childId);
    expect(membershipOf(childId)?.roleSlug).toBe("implementer");
    expect(agentPolicyOf(childId)?.kind).toBe("worker");
    expect((yield* store.getMember(childId))?.roleSlug).toBe("implementer");
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "keeps a child's role from its reservation when the launch fails after its receipt",
  () => {
    const fake = world();
    return Effect.gen(function* () {
      yield* allowRoleless;
      const store = yield* OrchStore;
      const childId = childOf("late-failure");
      yield* forkDelegate(
        scopeOf("root"),
        input({ role: "implementation", clientRequestId: "late-failure" as never }),
        () =>
          Effect.sync(() => {
            fake.receipts.add("command:mcp:ns:delegate-task:late-failure");
            fake.child("root", childId, "task-1");
          }).pipe(Effect.andThen(Effect.fail(new Error("late") as never))),
      ).pipe(Effect.ignore);
      expect((yield* store.reservedRoleForChild(childId))?.roleSlug).toBe("implementer");
      yield* store.upsertMember({
        threadId: childId,
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        source: "follower",
      });
      yield* refreshCache();
      expect(membershipOf(childId)?.roleSlug).toBe("implementer");
      expect(agentPolicyOf(childId)?.kind).toBe("worker");
      expect((yield* store.getMember(childId))?.roleSlug).toBe("implementer");
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect("forgets the durable role of a delegation the server refused", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const childId = childOf("refused-start");
    yield* forkDelegate(
      scopeOf("root"),
      input({ role: "implementation", clientRequestId: "refused-start" as never }),
      () => Effect.fail(new OrchestratorMcpFailure({ code: "invalid_request", message: "no" })),
    ).pipe(Effect.ignore);
    expect(yield* store.reservedRoleForChild(childId)).toBeNull();
  }).pipe(Effect.provide(env(fake)));
});

it.effect("gives the synchronous first lookup the durable role when no member row exists", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* allowRoleless;
    const store = yield* OrchStore;
    const childId = childOf("restart-lookup");
    const broken = {
      ...store,
      upsertMember: () => Effect.fail(new OrchStoreError({ message: "disk gone" })),
    } as typeof store;
    yield* forkDelegate(
      scopeOf("root"),
      input({ role: "implementation", clientRequestId: "restart-lookup" as never }),
      () => Effect.sync(() => resultOf("task-1", childId)),
    ).pipe(Effect.provideService(OrchStore, broken));
    expect(yield* store.getMember(childId)).toBeNull();
    resetForTests();
    yield* refreshCache();
    const turn = adoptChain(
      [
        {
          id: childId,
          parent: "root",
          kind: "subagent",
          taskId: null,
          childRunId: null,
          origin: null,
        },
      ],
      { rootThreadId: "root", depth: 0, kind: "root", parentThreadId: null, roleSlug: null },
    );
    expect(turn).toHaveLength(1);
    expect(membershipOf(childId)?.roleSlug).toBe("implementer");
    expect(agentPolicyOf(childId)?.kind).toBe("worker");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("gives a retried request key the new role, not the refused attempt's", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* allowRoleless;
    const store = yield* OrchStore;
    const key = "command:mcp:ns:delegate-task:retry-role";
    const childId = childOf("retry-role");
    const retry = (roleSlug: string, launch: Parameters<typeof forkDelegate>[2]) =>
      forkDelegate(scopeOf("root"), input({ clientRequestId: "retry-role" as never }), launch, {
        roleSlug,
      });
    yield* retry("lead", () =>
      Effect.fail(new OrchestratorMcpFailure({ code: "invalid_request", message: "no" })),
    ).pipe(Effect.ignore);
    expect((yield* store.reservationByKey("local_delegate", key))?.state).toBe("released");
    expect(yield* store.reservedRoleForChild(childId)).toBeNull();
    yield* retry("implementer", () =>
      Effect.sync(() => {
        fake.child("root", childId, "task-1");
        return resultOf("task-1", childId);
      }),
    );
    expect(yield* store.reservationByKey("local_delegate", key)).toMatchObject({
      roleSlug: "implementer",
      childThreadId: childId,
    });
    resetForTests();
    yield* refreshCache();
    yield* resolveMembership(childId);
    expect(membershipOf(childId)?.roleSlug).toBe("implementer");
    expect(agentPolicyOf(childId)?.kind).toBe("worker");
  }).pipe(Effect.provide(env(fake)));
});

const decodeDelegateInput = Schema.decodeSync(DelegateTaskInputSchema);
const decodeDelegateInputStrict = Schema.decodeSync(DelegateTaskInputSchema, {
  onExcessProperty: "error",
});

it("keeps the plan workspace out of the agent-facing delegate_task input", () => {
  const fields = Object.keys(DelegateTaskInputSchema.fields);
  expect(fields.filter((name) => /workspace|worktree|path|cwd/i.test(name))).toEqual([]);

  const hostile = { task: "x", worktreePath: "/tmp/x", planWorkspace: { worktreePath: "/tmp/x" } };
  const decoded = decodeDelegateInput(hostile);
  expect(Object.keys(decoded)).toEqual(["task"]);
  expect(() => decodeDelegateInputStrict(hostile)).toThrow();
});

const REQUIRE_PLAN = "This tree requires a reviewed plan before implementation work starts";

const requireReviewedPlan = (value: boolean) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const current = (yield* store.getMode("root"))!;
    applyMode(
      yield* store.putMode(
        "root",
        { enabled: true, source: "owner", requireReviewedPlan: value },
        current.revision,
      ),
    );
  });

const receiptLayer = (state: { status: "accepted" | "rejected" | null; failReads: boolean }) =>
  Layer.mock(CommandReceiptStore.CommandReceiptStoreV2)({
    getByCommandId: (commandId) =>
      state.failReads
        ? Effect.fail(new CommandReceiptStore.CommandReceiptStoreReadError({ commandId }))
        : Effect.succeed(
            state.status === null
              ? Option.none()
              : Option.some({
                  commandId,
                  threadId: "root",
                  commandType: "delegated_task.create",
                  acceptedAt: undefined,
                  resultSequence: 1,
                  status: state.status,
                  error: null,
                } as never),
          ),
    getProjectByCommandId: () => Effect.succeedNone,
    insertIfAbsent: () => Effect.succeed(true),
    upsert: () => Effect.void,
  });

const absentReceipts = () => receiptLayer({ status: null, failReads: false });

const delegateAs = (role: string | undefined, clientRequestId?: string) =>
  delegateRouted(
    scopeOf("root"),
    input({
      ...(role === undefined ? {} : { role }),
      ...(clientRequestId === undefined ? {} : { clientRequestId }),
    } as never),
    runWith([]),
  ).pipe(Effect.flip);

it.effect("refuses implementation delegations until the plan is approved, by role", () => {
  resetPlanRuntimeForTests();
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* requireReviewedPlan(true);
    for (const role of ["implementation", "test", undefined]) {
      const refusal = yield* delegateAs(role);
      expect(refusal.message, String(role)).toContain(REQUIRE_PLAN);
      expect(refusal.message).toContain("it has no active plan");
    }
    expect(yield* store.liveReservations("root")).toHaveLength(0);
    for (const role of ["review", "design", "research"] as const) {
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      yield* delegateRouted(scopeOf("root"), input({ role }), runWith(seen));
      expect(seen, role).toHaveLength(1);
    }
  }).pipe(Effect.provide(Layer.mergeAll(env(fake), absentReceipts())));
});

it.effect("names the plan's review state when the plan exists but is not approved", () => {
  resetPlanRuntimeForTests();
  const fake = world();
  return Effect.gen(function* () {
    yield* requireReviewedPlan(true);
    const view = yield* initPlan({
      rootThreadId: "root",
      callerId: "root",
      title: "Gate Two",
      nodes: [{ nodeId: "a", title: "A", kind: "build" }],
    });
    const planId = view.plan!.planId;
    const unreviewed = yield* delegateAs("implementation");
    expect(unreviewed.message).toContain(`${REQUIRE_PLAN}. Plan ${planId} is not approved.`);
    expect(unreviewed.message).toContain("Delegate a spec-reviewer");

    yield* approvePlanForTest("root", planId);
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    yield* delegateRouted(scopeOf("root"), input({ role: "implementation" }), runWith(seen));
    expect(seen).toHaveLength(1);
  }).pipe(Effect.provide(Layer.mergeAll(env(fake), absentReceipts())));
});

it.effect("admits everything while the tree does not require a reviewed plan", () => {
  resetPlanRuntimeForTests();
  const fake = world();
  return Effect.gen(function* () {
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    yield* delegateRouted(scopeOf("root"), input({ role: "implementation" }), runWith(seen));
    yield* requireReviewedPlan(true);
    expect((yield* delegateAs("implementation")).message).toContain(REQUIRE_PLAN);
    yield* requireReviewedPlan(false);
    yield* delegateRouted(scopeOf("root"), input({ role: "implementation" }), runWith(seen));
    expect(seen).toHaveLength(2);
  }).pipe(Effect.provide(Layer.mergeAll(env(fake), absentReceipts())));
});

it.effect(
  "replays a delegation whose receipt was accepted, and fails closed on an unreadable store",
  () => {
    resetPlanRuntimeForTests();
    const fake = world();
    const state = { status: null as "accepted" | "rejected" | null, failReads: false };
    return Effect.gen(function* () {
      yield* requireReviewedPlan(true);
      const key = "req-replay";
      expect((yield* delegateAs("implementation", key)).message).toContain(REQUIRE_PLAN);

      state.status = "rejected";
      expect((yield* delegateAs("implementation", key)).message).toContain(REQUIRE_PLAN);

      state.failReads = true;
      expect((yield* delegateAs("implementation", key)).message).toContain(
        "Could not check whether this delegation already started",
      );

      state.failReads = false;
      state.status = "accepted";
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      yield* delegateRouted(
        scopeOf("root"),
        input({ role: "implementation", clientRequestId: key }),
        runWith(seen),
      );
      expect(seen).toHaveLength(1);
    }).pipe(Effect.provide(Layer.mergeAll(env(fake), receiptLayer(state))));
  },
);

it.effect("treats a missing receipt store as unreadable instead of admitting", () => {
  resetPlanRuntimeForTests();
  const fake = world();
  return Effect.gen(function* () {
    yield* requireReviewedPlan(true);
    expect((yield* delegateAs("implementation", "req-no-store")).message).toContain(
      "Could not check whether this delegation already started",
    );
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "stops admitting a revoked plan and lets a reviewer run against an unapproved one",
  () => {
    resetPlanRuntimeForTests();
    const fake = world();
    fake.add("rev", { parent: "root" });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* requireReviewedPlan(true);
      const view = yield* initPlan({
        rootThreadId: "root",
        callerId: "root",
        title: "Revocable",
        nodes: [{ nodeId: "a", title: "A", kind: "build" }],
      });
      const planId = view.plan!.planId;
      yield* store.upsertMember({
        threadId: "rev",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        source: "delegate",
        roleSlug: "spec-reviewer",
        roleSource: "orch_delegate",
      });
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      yield* delegateRouted(scopeOf("root"), input({ role: "review" }), runWith(seen));
      yield* requestPlanReview({ rootThreadId: "root", planId, reviewerThreadId: "rev" });
      yield* delegateRouted(scopeOf("root"), input({ role: "review" }), runWith(seen));
      expect(seen).toHaveLength(2);
      expect((yield* delegateAs("implementation")).message).toContain("it is in review by");

      yield* approvePlanForTest("root", planId);
      yield* delegateRouted(scopeOf("root"), input({ role: "implementation" }), runWith(seen));
      const plan = (yield* store.plans.get(planId))!;
      yield* store.plans.transitionReview(planId, {
        from: ["owner_approved"],
        generation: plan.reviewGeneration,
        structuralRevision: plan.structuralRevision,
        to: "unreviewed",
        reason: "revoked",
        note: null,
        reviewedAt: null,
      });
      expect((yield* delegateAs("implementation")).message).toContain(
        "The owner revoked its approval",
      );
    }).pipe(Effect.provide(Layer.mergeAll(env(fake), absentReceipts())));
  },
);

it.live(
  "admits a delegation made from inside a plan launch without taking the plan lock twice",
  () => {
    resetPlanRuntimeForTests();
    const fake = world();
    return Effect.gen(function* () {
      yield* requireReviewedPlan(true);
      const view = yield* initPlan({
        rootThreadId: "root",
        callerId: "root",
        title: "Nested",
        nodes: [{ nodeId: "rv", title: "Review", kind: "review" }],
      });
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      const launched = yield* launchPlanNode({
        scope: scopeOf("root", "plan-ns"),
        rootThreadId: "root",
        callerKind: "root",
        planNodeId: "rv",
        task: "Review the plan",
        dispatch: () =>
          delegateRouted(scopeOf("root"), input({ role: "review" }), runWith(seen)).pipe(
            Effect.map(() => ({ childThreadId: "child-1", taskId: "task-1", raw: "ok" })),
          ),
      }).pipe(Effect.timeout("5 seconds"));
      expect(launched).toBe("ok");
      expect(seen).toHaveLength(1);
      expect(view.plan!.planId).toBeDefined();
    }).pipe(Effect.provide(Layer.mergeAll(env(fake), absentReceipts())));
  },
);

const revokePlan = (planId: string) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const plan = (yield* store.plans.get(planId))!;
    yield* ownerSetPlanReview({
      rootThreadId: "root",
      planId,
      action: "revoke",
      structuralRevision: plan.structuralRevision,
      reviewGeneration: plan.reviewGeneration,
    });
  });

const approvedWorkPlan = Effect.gen(function* () {
  const view = yield* initPlan({
    rootThreadId: "root",
    callerId: "root",
    title: "Hard gate",
    nodes: [
      { nodeId: "a", title: "A", kind: "build" },
      { nodeId: "rv", title: "Review", kind: "review" },
    ],
  });
  const planId = view.plan!.planId;
  yield* approvePlanForTest("root", planId);
  return planId;
});

const planNodeScope = (planId: string, nodeId: string) =>
  scopeOf("root", planDelegateNamespace(planId, nodeId));

const delegateNode = (
  planId: string,
  nodeId: string,
  role: string,
  run: (
    next: OrchestratorMcpDelegateTaskInput,
  ) => Effect.Effect<OrchestratorMcpDelegateTaskResult, OrchestratorMcpFailure>,
) =>
  delegateRouted(
    planNodeScope(planId, nodeId),
    input({ role, clientRequestId: `plan:${planId}:${nodeId}:la_1` } as never),
    run,
    { roleSlug: role === "review" ? "reviewer" : "implementer" },
  );

it.effect(
  "refuses a plan work node whose approval was revoked, even when the tree does not require a reviewed plan",
  () => {
    resetPlanRuntimeForTests();
    const fake = world();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const planId = yield* approvedWorkPlan;
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      yield* delegateNode(planId, "a", "implementation", runWith(seen));
      expect(seen).toHaveLength(1);
      yield* revokePlan(planId);
      const refusal = yield* delegateNode(planId, "a", "implementation", runWith(seen)).pipe(
        Effect.flip,
      );
      expect(refusal.message).toContain(REQUIRE_PLAN);
      expect(refusal.message).toContain("The owner revoked its approval");
      expect(seen).toHaveLength(1);
      expect(yield* store.liveReservations("root")).toHaveLength(1);
    }).pipe(Effect.provide(Layer.mergeAll(env(fake), absentReceipts())));
  },
);

it.effect("refuses a plan work node whose plan is no longer the active one", () => {
  resetPlanRuntimeForTests();
  const fake = world();
  return Effect.gen(function* () {
    const planId = yield* approvedWorkPlan;
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const refusal = yield* delegateNode("plan_gone", "a", "implementation", runWith(seen)).pipe(
      Effect.flip,
    );
    expect(refusal.message).toContain(REQUIRE_PLAN);
    expect(seen).toHaveLength(0);
    expect(planId).not.toBe("plan_gone");
  }).pipe(Effect.provide(Layer.mergeAll(env(fake), absentReceipts())));
});

it.effect(
  "still admits the exact attempt whose receipt was already accepted after a revoke",
  () => {
    resetPlanRuntimeForTests();
    const fake = world();
    const state = { status: "accepted" as "accepted" | "rejected" | null, failReads: false };
    return Effect.gen(function* () {
      const planId = yield* approvedWorkPlan;
      yield* revokePlan(planId);
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      yield* delegateNode(planId, "a", "implementation", runWith(seen));
      expect(seen).toHaveLength(1);
      state.status = "rejected";
      const refusal = yield* delegateNode(planId, "a", "implementation", runWith(seen)).pipe(
        Effect.flip,
      );
      expect(refusal.message).toContain(REQUIRE_PLAN);
      state.status = "accepted";
      state.failReads = true;
      expect(
        (yield* delegateNode(planId, "a", "implementation", runWith(seen)).pipe(Effect.flip))
          .message,
      ).toContain("Could not check whether this delegation already started");
    }).pipe(Effect.provide(Layer.mergeAll(env(fake), receiptLayer(state))));
  },
);

it.effect("lets a plan review node run after the approval was revoked", () => {
  resetPlanRuntimeForTests();
  const fake = world();
  return Effect.gen(function* () {
    const planId = yield* approvedWorkPlan;
    yield* revokePlan(planId);
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    yield* delegateNode(planId, "rv", "review", runWith(seen));
    expect(seen).toHaveLength(1);
  }).pipe(Effect.provide(Layer.mergeAll(env(fake), absentReceipts())));
});

it.effect(
  "refuses a failover attempt when the approval was revoked after the first attempt",
  () => {
    resetPlanRuntimeForTests();
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    const fake = world();
    const claude = fakeProvider({
      instanceId: "claudeAgent",
      models: [{ slug: "claude-opus", capabilities: { optionDescriptors: [] } }],
    });
    const codex = fakeProvider({
      instanceId: "codex",
      driver: "codex",
      models: [{ slug: "gpt-5", capabilities: { optionDescriptors: [] } }],
    });
    const routing = new FakeRouting([claude, codex]);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* saveRole("implementer", {
        chain: [
          { providerInstanceId: "claudeAgent", model: "claude-opus" },
          { providerInstanceId: "codex", model: "gpt-5" },
        ] as never,
        expectedRevision: 1,
      });
      const planId = yield* approvedWorkPlan;
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      const refusal = yield* delegateNode(planId, "a", "implementation", (next) => {
        seen.push(next);
        return revokePlan(planId).pipe(
          Effect.provideService(OrchStore, store),
          Effect.orDie,
          Effect.andThen(
            Effect.fail(
              new OrchestratorMcpFailure({
                code: "provider_unavailable",
                message: "Claude is down",
              }),
            ),
          ),
        );
      }).pipe(Effect.flip);
      expect(refusal.message).toContain(REQUIRE_PLAN);
      expect(seen.map((next) => next.target?.providerInstanceId)).toEqual(["claudeAgent"]);
    }).pipe(
      Effect.ensuring(Effect.sync(resetRolesSnapshotForTests)),
      Effect.provide(Layer.mergeAll(env(fake), absentReceipts(), routing.layer())),
    );
  },
);

it.effect("never lets an edited spec-reviewer role delegate or lead", () => {
  resetPlanRuntimeForTests();
  resetRolesSnapshotForTests();
  const fake = world();
  fake.add("rev", { parent: "root" });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* saveRole("spec-reviewer", { chain: [], canDelegate: true, expectedRevision: 1 });
    expect(roleRow("spec-reviewer")?.canDelegate).toBe(true);
    yield* store.upsertMember({
      threadId: "rev",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      source: "delegate",
      roleSlug: "spec-reviewer",
      roleSource: "orch_delegate",
    });
    yield* resolveMembership("rev");
    expect(agentPolicyOf("rev")).toMatchObject({ kind: "worker" });
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const refusal = yield* delegateRouted(scopeOf("rev"), input(), runWith(seen)).pipe(Effect.flip);
    expect(refusal.message).toContain("does not delegate");
    expect(seen).toHaveLength(0);
  }).pipe(
    Effect.ensuring(Effect.sync(resetRolesSnapshotForTests)),
    Effect.provide(Layer.mergeAll(env(fake), absentReceipts())),
  );
});

const PART_REFUSAL = "is the worker part of `fanout-orchestrator`; only a fanout-orchestrator";

const partCaller = (
  threadId: string,
  roleSlug: string | null,
  depth = 1,
  parentThreadId = "root",
) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId,
      rootThreadId: "root",
      parentThreadId,
      depth,
      kind: "subagent",
      roleSlug,
      roleSource: "orch_delegate",
      source: "delegate",
    });
    putMember(threadId, {
      rootThreadId: "root",
      depth,
      kind: "subagent",
      parentThreadId,
      roleSlug,
    });
  });

const delegatesAs = (
  threadId: string,
  roleSlug: string,
  seen: Array<OrchestratorMcpDelegateTaskInput>,
) => delegateRouted(scopeOf(threadId), input(), runWith(seen), { roleSlug });

const partWorld = (...callers: ReadonlyArray<readonly [id: string, parent: string]>) => {
  resetRolesSnapshotForTests();
  const fake = world();
  for (const [id, parent] of callers) fake.child(parent, id, `task-${id}`);
  return fake;
};

it.effect(
  "refuses a worker part to the root and a lead at the final guard, reserving nothing",
  () => {
    const fake = partWorld(["lead", "root"]);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* partCaller("lead", "lead");
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      for (const threadId of ["root", "lead"]) {
        const refusal = yield* delegatesAs(threadId, "mechanical-implementer", seen).pipe(
          Effect.flip,
        );
        expect(refusal.message, threadId).toContain(PART_REFUSAL);
      }
      expect(seen).toHaveLength(0);
      expect(yield* store.liveReservations("root")).toHaveLength(0);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect("lets a fan-out launch its own worker part and records the worker role", () => {
  const fake = partWorld(["fan", "root"]);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* partCaller("fan", "fanout-orchestrator");
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const delegated = yield* delegatesAs("fan", "mechanical-implementer", seen);
    expect(seen).toHaveLength(1);
    expect(delegated.result.taskId).toBe("task-1");
    expect(yield* store.getMember("child-1")).toMatchObject({
      parentThreadId: "fan",
      roleSlug: "mechanical-implementer",
    });
  }).pipe(Effect.provide(env(fake)));
});

it.effect("refuses a fan-out below depth 2 and a launch at the depth that cannot delegate", () => {
  const fake = partWorld(["fan", "root"], ["shard", "fan"], ["mid", "root"], ["deep", "mid"]);
  return Effect.gen(function* () {
    yield* partCaller("fan", "fanout-orchestrator");
    yield* partCaller("shard", "fanout-orchestrator", 2, "fan");
    yield* partCaller("mid", "lead");
    yield* partCaller("deep", "lead", 2, "mid");
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const nested = yield* delegatesAs("shard", "fanout-orchestrator", seen).pipe(Effect.flip);
    expect(nested.message).toContain(
      "You are a fan-out; launch lanes as `mechanical-implementer`, not another fan-out.",
    );
    const tooDeep = yield* delegatesAs("deep", "fanout-orchestrator", seen).pipe(Effect.flip);
    expect(tooDeep.message).toContain("a child here is at depth 3 of 3 and cannot delegate");
    yield* delegatesAs("root", "fanout-orchestrator", seen);
    yield* delegatesAs("deep", "lead", seen);
    expect(seen).toHaveLength(2);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("lets a depth-1 fan-out shard into a depth-2 fan-out that counts against the cap", () => {
  const fake = partWorld(["fan", "root"]);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    applyMode(yield* store.putMode("root", { enabled: true, maxActive: 2, source: "owner" }, 1));
    yield* partCaller("fan", "fanout-orchestrator");
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const delegated = yield* delegatesAs("fan", "fanout-orchestrator", seen);
    expect(seen).toHaveLength(1);
    expect(delegated.result.taskId).toBe("task-1");
    expect(yield* store.getMember("child-1")).toMatchObject({
      parentThreadId: "fan",
      depth: 2,
      roleSlug: "fanout-orchestrator",
    });
    expect(yield* store.liveReservations("root")).toHaveLength(1);
    const full = yield* delegatesAs("fan", "fanout-orchestrator", seen).pipe(Effect.flip);
    expect(full.message).toContain("already runs 2 agents (limit 2)");
    expect(yield* store.liveReservations("root")).toHaveLength(1);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("refuses a depth-2 fan-out when the depth limit is 2", () => {
  const fake = partWorld(["fan", "root"]);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    applyMode(yield* store.putMode("root", { enabled: true, maxDepth: 2, source: "owner" }, 1));
    yield* partCaller("fan", "fanout-orchestrator");
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const refusal = yield* delegatesAs("fan", "fanout-orchestrator", seen).pipe(Effect.flip);
    expect(refusal.message).toContain("a child here is at depth 2 of 2 and cannot delegate");
    expect(seen).toHaveLength(0);
    expect(yield* store.liveReservations("root")).toHaveLength(0);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("does not apply the launch gate to a recorded replay of the same request", () => {
  const fake = partWorld();
  return Effect.gen(function* () {
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const first = yield* delegateRouted(
      scopeOf("root"),
      input({ clientRequestId: "replay-1" }),
      runWith(seen),
      { roleSlug: "fanout-orchestrator" },
    );
    expect(first.result.taskId).toBe("task-1");
    const again = yield* delegateRouted(
      scopeOf("root"),
      input({ clientRequestId: "replay-1" }),
      runWith(seen),
      { roleSlug: "fanout-orchestrator" },
    );
    expect(again.result.taskId).toBe("task-1");
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "does not regress a newer task_id or reopen ended_at when a delegate finalizer finishes late",
  () => {
    const fake = world();
    return Effect.gen(function* () {
      yield* allowRoleless;
      const store = yield* OrchStore;
      const childId = childOf("late-finalizer");
      yield* forkDelegate(
        scopeOf("root"),
        input({ clientRequestId: "late-finalizer" as never }),
        () =>
          Effect.gen(function* () {
            yield* store.upsertMember({
              threadId: childId,
              rootThreadId: "root",
              parentThreadId: "root",
              depth: 1,
              kind: "subagent",
              taskId: "task-2",
              source: "follower",
            });
            yield* store.markEnded(childId, "2026-01-02T00:00:00.000Z");
            return resultOf("task-1", childId);
          }).pipe(Effect.orDie),
      );
      expect(yield* store.getMember(childId)).toMatchObject({
        taskId: "task-2",
        endedAt: "2026-01-02T00:00:00.000Z",
      });
    }).pipe(Effect.provide(env(fake)));
  },
);
