import { expect, it } from "@effect/vitest";
import type {
  OrchestratorMcpDelegateTaskInput,
  OrchestratorMcpDelegateTaskResult,
} from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";

import type * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import { delegateRouted, forkDelegate } from "./delegate.ts";
import { makeAgentPolicy } from "@t3tools/provider-core/server/agentPolicy";
import { t3CodeOrchestrationSections } from "@t3tools/provider-core/server/orchestrationInstructions";
import { memberNote, NOTE_MAX_BYTES, rootNote } from "./instructions.ts";
import { putMember } from "./membershipCache.ts";
import {
  lineKeyOf,
  normalizeReason,
  normalizeSubject,
  planCrossNodeHeader,
  planRecheckHeader,
  planReviewSubject,
  planSubject,
  type ReviewOptions,
} from "./reviewContinuity.ts";
import { cacheRootRoles, resetLiveRolesForTests, setProviders } from "./roles/cache.ts";
import { FakeWorld, fakeProvider, layerWithRoots } from "./testkit.ts";
import { OrchStore } from "./store.ts";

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
): OrchestratorMcpDelegateTaskInput => ({ task: "Review it", role: "review", ...over }) as never;

const review = (over: Partial<ReviewOptions> = {}): ReviewOptions => ({
  subject: "pr-1",
  fresh: null,
  ...over,
});

const reviewer = { roleSlug: "reviewer" } as const;

const world = () => {
  const fake = new FakeWorld();
  fake.add("root");
  return fake;
};

const env = (fake: FakeWorld) => Layer.mergeAll(layerWithRoots(["root"]), fake.layer);

const setTask = (fake: FakeWorld, owner: string, taskId: string, status: string) => {
  fake.threads.get(owner)!.tasks.find((task) => task.id === taskId)!.status = status;
};

const spawn = (
  fake: FakeWorld,
  childId: string,
  taskId: string,
  options: Partial<ReviewOptions> = {},
  caller = "root",
) => {
  fake.child(caller, childId, taskId);
  return delegateRouted(scopeOf(caller), input(), () => Effect.succeed(resultOf(taskId, childId)), {
    ...reviewer,
    review: review(options),
  });
};

const attemptSpawn = (
  fake: FakeWorld,
  childId: string,
  taskId: string,
  options: Partial<ReviewOptions> = {},
  extra: Partial<OrchestratorMcpDelegateTaskInput> = {},
) => {
  fake.child("root", childId, taskId);
  return delegateRouted(
    scopeOf("root"),
    input(extra),
    () => Effect.succeed(resultOf(taskId, childId)),
    { ...reviewer, review: review(options) },
  );
};

it("normalizes subjects and reasons", () => {
  expect(normalizeSubject("  PR-123 ")).toBe("pr-123");
  expect(normalizeSubject("lane:auth/v2 #1")).toBe("lane:auth/v2 #1");
  expect(normalizeSubject("")).toBeUndefined();
  expect(normalizeSubject("   ")).toBeUndefined();
  expect(normalizeSubject("bad!")).toBeUndefined();
  expect(normalizeSubject("x".repeat(80))).toBe("x".repeat(80));
  expect(normalizeSubject("x".repeat(81))).toBeUndefined();
  expect(normalizeReason("  second opinion ")).toBe("second opinion");
  expect(normalizeReason("   ")).toBeUndefined();
  expect(normalizeReason("r".repeat(200))).toBe("r".repeat(200));
  expect(normalizeReason("r".repeat(201))).toBeUndefined();
});

it("keys a line by root, caller, role and subject", () => {
  const line = { rootThreadId: "r", parentThreadId: "p", roleSlug: "reviewer", subject: "pr-1" };
  expect(lineKeyOf(line)).not.toBe(lineKeyOf({ ...line, subject: null }));
  expect(lineKeyOf(line)).not.toBe(lineKeyOf({ ...line, roleSlug: "spec-reviewer" }));
  expect(lineKeyOf(line)).not.toBe(lineKeyOf({ ...line, parentThreadId: "q" }));
  expect(planSubject("plan_1", "rv")).toBe("plan:plan_1:rv");
});

it("shares one reviewer subject per slot and keeps a per-node subject otherwise", () => {
  expect(planReviewSubject("plan_1", { nodeId: "rv", reviewSlot: null })).toBe("plan:plan_1:rv");
  expect(planReviewSubject("plan_1", { nodeId: "rv", reviewSlot: "rev-a" })).toBe(
    "plan:plan_1:@rev-a",
  );
  expect(planReviewSubject("plan_1", { nodeId: "other", reviewSlot: "rev-a" })).toBe(
    planReviewSubject("plan_1", { nodeId: "rv", reviewSlot: "rev-a" }),
  );
  expect(planReviewSubject("plan_1", { nodeId: "rv", reviewSlot: "rev-a" })).not.toBe(
    planReviewSubject("plan_2", { nodeId: "rv", reviewSlot: "rev-a" }),
  );
});

it("writes the cross-node header with and without a slot and source node", () => {
  expect(planCrossNodeHeader({ planId: "p1", nodeId: "b", slot: "rev-a", fromNodeId: "a" })).toBe(
    "[Plan p1 node b, reviewer slot rev-a, continuing from node a]",
  );
  expect(planCrossNodeHeader({ planId: "p1", nodeId: "b", slot: null, fromNodeId: "a" })).toBe(
    "[Plan p1 node b, continuing from node a]",
  );
  expect(planCrossNodeHeader({ planId: "p1", nodeId: "b", slot: "rev-a", fromNodeId: null })).toBe(
    "[Plan p1 node b, reviewer slot rev-a]",
  );
});

it("writes the re-check header with and without heads", () => {
  expect(
    planRecheckHeader({ planId: "p1", nodeId: "rv", round: 2, head: "abc", previousHead: "def" }),
  ).toBe("[Plan p1 node rv, re-check round 2] Review head abc (previous def).");
  expect(
    planRecheckHeader({ planId: "p1", nodeId: "rv", round: 3, head: "abc", previousHead: null }),
  ).toBe("[Plan p1 node rv, re-check round 3] Review head abc.");
  expect(
    planRecheckHeader({ planId: "p1", nodeId: "rv", round: 2, head: null, previousHead: null }),
  ).toBe("[Plan p1 node rv, re-check round 2]");
});

it("keeps the review-rounds rule in the system instructions, not in the fork notes", () => {
  const encoder = new TextEncoder();
  const widest = rootNote({
    maxDepth: 4,
    maxActive: 64,
    achatIdentity: `@${"n".repeat(200)}/${"x".repeat(200)}`,
  });
  expect(encoder.encode(widest).length).toBeLessThan(NOTE_MAX_BYTES);
  expect(widest).not.toContain("Review rounds:");
  expect(memberNote({ depth: 1, maxDepth: 3, rootLink: "root" })).not.toContain("Review rounds:");
  for (const kind of ["root", "lead"] as const) {
    const [section] = t3CodeOrchestrationSections({
      agentPolicy: makeAgentPolicy({
        kind,
        depth: kind === "root" ? 0 : 1,
        maxDepth: 3,
        scriptsForLeads: true,
        nativeTodos: false,
      }),
    });
    expect(section).toContain("Review rounds:");
    expect(section).toContain("t3_orch_send");
    expect(section).toContain("freshReview");
  }
});

it.effect(
  "refuses a second reviewer for work a finished reviewer covers and names the send",
  () => {
    const fake = world();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* spawn(fake, "rev1", "t1");
      setTask(fake, "root", "t1", "completed");
      let launched = 0;
      const refused = yield* delegateRouted(
        scopeOf("root"),
        input(),
        () => Effect.sync(() => void launched++).pipe(Effect.as(resultOf("t2", "rev2"))),
        { ...reviewer, review: review() },
      ).pipe(Effect.flip);
      expect(refused.code).toBe("invalid_request");
      expect(refused.message).toContain("Reviewer continuity:");
      expect(refused.message).toContain("thread rev1, role reviewer");
      expect(refused.message).toContain(
        't3_orch_send({"threadId":"rev1","mode":"queue","message":"Round 2: <fixes and new head SHA>; verify each prior finding and review the new diff."})',
      );
      expect(refused.message).toContain("Its completion wakes you like a delegate.");
      expect(refused.message).toContain("t3_orch_delegate {role, subject}");
      expect(refused.message).toContain("t3_orch_delegate {role, freshReview:true, reason}");
      expect(launched).toBe(0);
      expect(yield* store.liveReservations("root")).toHaveLength(1);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect("starts a fresh reviewer for delegate_task with the review role and no subject", () => {
  const fake = world();
  return Effect.gen(function* () {
    fake.child("root", "rev1", "t1");
    yield* forkDelegate(scopeOf("root"), input(), () => Effect.succeed(resultOf("t1", "rev1")));
    setTask(fake, "root", "t1", "completed");
    fake.child("root", "rev2", "t2");
    const next = yield* forkDelegate(scopeOf("root"), input(), () =>
      Effect.succeed(resultOf("t2", "rev2")),
    );
    expect(next.taskId).toBe("t2");
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "tells a caller whose reviewer is still running to wait or steer, not re-delegate",
  () => {
    const fake = world();
    return Effect.gen(function* () {
      yield* spawn(fake, "rev1", "t1");
      const refused = yield* attemptSpawn(fake, "rev2", "t2").pipe(Effect.flip);
      expect(refused.message).toContain("is still reviewing this");
      expect(refused.message).toContain('"mode":"steer"');
      expect(refused.message).not.toContain("Round 2");
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect("tells a caller whose reviewer waits on a request to answer it first", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* spawn(fake, "rev1", "t1");
    setTask(fake, "root", "t1", "waiting");
    const refused = yield* attemptSpawn(fake, "rev2", "t2").pipe(Effect.flip);
    expect(refused.message).toContain("waiting on a question or approval");
    expect(refused.message).toContain("t3_pending_request");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("allows a new reviewer after the old one was cancelled and says why", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* spawn(fake, "rev1", "t1");
    setTask(fake, "root", "t1", "cancelled");
    const next = yield* attemptSpawn(fake, "rev2", "t2");
    expect(next.result.taskId).toBe("t2");
    expect(next.note).toContain("was not reused: its task was cancelled");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("allows a new reviewer after the old thread or its member was deleted", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* spawn(fake, "rev1", "t1");
    setTask(fake, "root", "t1", "completed");
    fake.threads.get("rev1")!.deleted = true;
    const afterThread = yield* attemptSpawn(fake, "rev2", "t2");
    expect(afterThread.note).toContain("its thread was deleted");
    setTask(fake, "root", "t2", "completed");
    yield* store.softDeleteMember("rev2", "2026-01-01T00:00:00.000Z");
    const afterMember = yield* attemptSpawn(fake, "rev3", "t3");
    expect(afterMember.result.taskId).toBe("t3");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps a failed reviewer reachable unless its model is cooling down", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* spawn(fake, "rev1", "t1");
    setTask(fake, "root", "t1", "failed");
    const reachable = yield* attemptSpawn(fake, "rev2", "t2").pipe(Effect.flip);
    expect(reachable.message).toContain("t3_orch_send(");
    expect(reachable.message).not.toContain("freshContext");
    yield* store.putCooldown({
      providerInstanceId: "codex",
      model: "gpt-5",
      reason: "usage_limit",
      sourceThreadId: null,
      detail: null,
      startedAt: "2026-01-01T00:00:00.000Z",
      untilAt: "2999-01-01T00:00:00.000Z",
    });
    const cooled = yield* attemptSpawn(fake, "rev2", "t2");
    expect(cooled.note).toContain("its model is in cooldown");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("allows a new reviewer when an interrupted one's provider is unavailable", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* spawn(fake, "rev1", "t1");
    setTask(fake, "root", "t1", "interrupted");
    const reachable = yield* attemptSpawn(fake, "rev2", "t2").pipe(Effect.flip);
    expect(reachable.message).toContain("t3_orch_send(");
    setProviders([fakeProvider({ instanceId: "codex", enabled: false, models: ["gpt-5"] })]);
    const unavailable = yield* attemptSpawn(fake, "rev2", "t2");
    expect(unavailable.note).toContain("its provider is unavailable");
  }).pipe(Effect.ensuring(Effect.sync(resetLiveRolesForTests)), Effect.provide(env(fake)));
});

it.effect("suggests a fresh context when the failed reviewer ran out of context", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* spawn(fake, "rev1", "t1");
    setTask(fake, "root", "t1", "failed");
    fake.lastErrors.set("rev1", "Prompt exceeds the context window");
    const refused = yield* attemptSpawn(fake, "rev2", "t2").pipe(Effect.flip);
    expect(refused.message).toContain('"freshContext":true');
  }).pipe(Effect.provide(env(fake)));
});

it.effect("mentions a changed role route and still reuses the reviewer", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* spawn(fake, "rev1", "t1");
    setTask(fake, "root", "t1", "completed");
    cacheRootRoles("root", {
      roles: [],
      cooldowns: [],
      shared: { global: { present: false }, root: { present: false } },
      routes: {
        reviewer: {
          roleSlug: "reviewer",
          via: "reviewer",
          entryIndex: 0,
          target: { providerInstanceId: "claudeAgent", model: "opus", effort: null },
          skipped: [],
        },
      },
    } as never);
    const refused = yield* attemptSpawn(fake, "rev2", "t2").pipe(Effect.flip);
    expect(refused.message).toContain(
      "The reviewer runs codex/gpt-5; role reviewer now routes to claudeAgent/opus; add freshReview to switch.",
    );
    expect(refused.message).toContain("t3_orch_send(");
  }).pipe(Effect.ensuring(Effect.sync(resetLiveRolesForTests)), Effect.provide(env(fake)));
});

it.effect(
  "treats subjects as separate lines and never ties a review without one to a reviewer",
  () => {
    const fake = world();
    return Effect.gen(function* () {
      yield* spawn(fake, "rev1", "t1", { subject: "pr-1" });
      setTask(fake, "root", "t1", "completed");
      const other = yield* attemptSpawn(fake, "rev2", "t2", { subject: "pr-2" });
      expect(other.result.taskId).toBe("t2");
      const none = yield* attemptSpawn(fake, "rev3", "t3", { subject: null });
      expect(none.result.taskId).toBe("t3");
      expect(none.note).toBeUndefined();
      setTask(fake, "root", "t3", "completed");
      const unrelated = yield* attemptSpawn(fake, "rev5", "t5", { subject: null });
      expect(unrelated.result.taskId).toBe("t5");
      const same = yield* attemptSpawn(fake, "rev4", "t4", { subject: "pr-1" }).pipe(Effect.flip);
      expect(same.message).toContain('subject "pr-1"');
      expect(same.message).toContain('"threadId":"rev1"');
    }).pipe(Effect.provide(env(fake)));
  },
);

const runOf = (ordinal: number, over: Record<string, unknown> = {}) => ({
  id: `run-${ordinal}`,
  ordinal,
  status: "completed",
  ...over,
});

const withRuns = (fake: FakeWorld, threadId: string, runs: ReadonlyArray<object>) => {
  fake.records.set(threadId, { runs });
};

it.effect(
  "reuses a reviewer on its subject until its third review, then starts a fresh one",
  () => {
    const fake = world();
    return Effect.gen(function* () {
      yield* spawn(fake, "rev1", "t1");
      setTask(fake, "root", "t1", "completed");
      for (const runs of [[runOf(1)], [runOf(1), runOf(2)]]) {
        withRuns(fake, "rev1", runs);
        const refused = yield* attemptSpawn(fake, "rev2", "t2").pipe(Effect.flip);
        expect(refused.message).toContain('"threadId":"rev1"');
      }
      withRuns(fake, "rev1", [runOf(1), runOf(2), runOf(3)]);
      const fresh = yield* attemptSpawn(fake, "rev2", "t2");
      expect(fresh.result.taskId).toBe("t2");
      expect(fresh.note).toContain("was not reused: it has reached the 3-review limit");
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect("counts neither rolled-back runs nor continuations of a review as reviews", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* spawn(fake, "rev1", "t1");
    setTask(fake, "root", "t1", "completed");
    withRuns(fake, "rev1", [
      runOf(1),
      runOf(2, { status: "rolled_back" }),
      runOf(3, { restartContinuationOfRunId: "run-1" }),
      runOf(4, { usageLimitContinuationOfRunId: "run-1" }),
      runOf(5, { manualContinuationOfRunId: "run-1" }),
      runOf(6),
    ]);
    const refused = yield* attemptSpawn(fake, "rev2", "t2").pipe(Effect.flip);
    expect(refused.message).toContain('"threadId":"rev1"');
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps pointing at a reviewer whose third review is still running", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* spawn(fake, "rev1", "t1");
    withRuns(fake, "rev1", [runOf(1), runOf(2), runOf(3, { status: "running" })]);
    const refused = yield* attemptSpawn(fake, "rev2", "t2").pipe(Effect.flip);
    expect(refused.message).toContain("is still reviewing this");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("reads a reviewer without any run records as unused", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* spawn(fake, "rev1", "t1");
    setTask(fake, "root", "t1", "completed");
    const refused = yield* attemptSpawn(fake, "rev2", "t2").pipe(Effect.flip);
    expect(refused.message).toContain('"threadId":"rev1"');
  }).pipe(Effect.provide(env(fake)));
});

it.effect("persists the subject on the reservation and the member and keeps it on a reopen", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* spawn(fake, "rev1", "t1", { subject: "pr-1" });
    expect(yield* store.getMember("rev1")).toMatchObject({ reviewSubject: "pr-1" });
    const [reservation] = yield* store.liveReservations("root");
    expect(reservation).toMatchObject({ reviewSubject: "pr-1" });
    const member = (yield* store.getMember("rev1"))!;
    yield* store.markEnded("rev1", "2026-01-01T00:00:00.000Z");
    yield* store.upsertMember({
      threadId: "rev1",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: member.depth,
      kind: "subagent",
      taskId: "t1-round2",
      source: "follower",
    });
    expect(yield* store.getMember("rev1")).toMatchObject({
      reviewSubject: "pr-1",
      taskId: "t1-round2",
      endedAt: null,
      roleSlug: "reviewer",
    });
  }).pipe(Effect.provide(env(fake)));
});

it.effect("lets freshReview start a second reviewer and records the reason on the route", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* spawn(fake, "rev1", "t1");
    setTask(fake, "root", "t1", "completed");
    const second = yield* attemptSpawn(fake, "rev2", "t2", {
      fresh: { reason: "independent second opinion" },
    });
    expect(second.result.taskId).toBe("t2");
    expect(second.route?.freshReview).toEqual({ reason: "independent second opinion" });
    const reservations = yield* store.liveReservations("root");
    const stamped = reservations.find((row) => row.childThreadId === "rev2")!;
    expect(JSON.parse(stamped.routeJson!)).toMatchObject({
      freshReview: { reason: "independent second opinion" },
    });
    expect(JSON.parse((yield* store.getMember("rev2"))!.routeJson!)).toMatchObject({
      freshReview: { reason: "independent second opinion" },
    });
    setTask(fake, "root", "t2", "completed");
    const third = yield* attemptSpawn(fake, "rev3", "t3").pipe(Effect.flip);
    expect(third.message).toContain('"threadId":"rev2"');
  }).pipe(Effect.provide(env(fake)));
});

it.effect("does not refuse the replay of the request that started the reviewer", () => {
  const fake = world();
  return Effect.gen(function* () {
    fake.child("root", "rev1", "t1");
    const run = () => Effect.succeed(resultOf("t1", "rev1"));
    const first = yield* delegateRouted(
      scopeOf("root"),
      input({ clientRequestId: "round-1" as never }),
      run,
      { ...reviewer, review: review({ subject: "pr-1" }) },
    );
    setTask(fake, "root", "t1", "completed");
    const replay = yield* delegateRouted(
      scopeOf("root"),
      input({ clientRequestId: "round-1" as never }),
      run,
      { ...reviewer, review: review({ subject: "pr-1" }) },
    );
    expect(replay.result.taskId).toBe(first.result.taskId);
    const fresh = yield* delegateRouted(
      scopeOf("root"),
      input({ clientRequestId: "round-2" as never }),
      run,
      { ...reviewer, review: review({ subject: "pr-1" }) },
    ).pipe(Effect.flip);
    expect(fresh.message).toContain("t3_orch_send(");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("lets only one of two parallel reviewer spawns on a line through", () => {
  const fake = world();
  fake.child("root", "rev1", "t1");
  fake.child("root", "rev2", "t2");
  return Effect.gen(function* () {
    const gate = yield* Deferred.make<void>();
    let launches = 0;
    const call = (taskId: string, childId: string, wait: boolean) =>
      delegateRouted(
        scopeOf("root"),
        input(),
        () =>
          Effect.sync(() => void launches++).pipe(
            Effect.andThen(wait ? Deferred.await(gate) : Effect.void),
            Effect.as(resultOf(taskId, childId)),
          ),
        { ...reviewer, review: review() },
      );
    const first = yield* call("t1", "rev1", true).pipe(
      Effect.forkChild({ startImmediately: true }),
    );
    yield* Effect.yieldNow;
    const second = yield* call("t2", "rev2", false).pipe(
      Effect.forkChild({ startImmediately: true }),
    );
    yield* Effect.yieldNow;
    expect(launches).toBe(1);
    yield* Deferred.succeed(gate, undefined);
    const exits = [yield* Fiber.await(first), yield* Fiber.await(second)];
    expect(exits.filter(Exit.isSuccess)).toHaveLength(1);
    expect(launches).toBe(1);
    const failed = exits.find(Exit.isFailure)!;
    expect(String(failed.cause)).toContain("Reviewer continuity");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("counts a reviewer that is still being started as covering the line", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.reserve(
      {
        id: "starting",
        rootThreadId: "root",
        parentThreadId: "root",
        kind: "local_delegate",
        requestKey: "k-starting",
        requestNamespace: "ns",
        clientRequestId: "k-starting",
        roleSlug: "reviewer",
        roleSource: "orch_delegate",
        reviewSubject: "pr-1",
      },
      5,
    );
    const refused = yield* attemptSpawn(fake, "rev2", "t2", { subject: "pr-1" }).pipe(Effect.flip);
    expect(refused.message).toContain("is being started");
    const other = yield* attemptSpawn(fake, "rev3", "t3", { subject: "pr-2" });
    expect(other.result.taskId).toBe("t3");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("checks only the caller's own children, local subagents and review roles", () => {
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
      taskId: "task-lead",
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
    yield* spawn(fake, "rev-lead", "t-lead", {}, "lead");
    setTask(fake, "lead", "t-lead", "completed");
    const rootOwn = yield* attemptSpawn(fake, "rev-root", "t-root");
    expect(rootOwn.result.taskId).toBe("t-root");
    yield* store.upsertMember({
      threadId: "worker",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "script_worker",
      scriptRunId: "run",
      callName: "w",
      attempt: 0,
      roleSlug: "reviewer",
      roleSource: "script_opt",
      source: "follower",
    });
    fake.add("worker", { parent: "root" });
    setTask(fake, "root", "t-root", "cancelled");
    const afterScript = yield* attemptSpawn(fake, "rev-root-2", "t-root-2");
    expect(afterScript.result.taskId).toBe("t-root-2");
    const implementer = yield* delegateRouted(
      scopeOf("root"),
      input({ role: "implementation" }),
      () => Effect.succeed(resultOf("t-impl", "impl")),
      { roleSlug: "implementer", review: undefined },
    );
    const second = yield* delegateRouted(
      scopeOf("root"),
      input({ role: "implementation" }),
      () => Effect.succeed(resultOf("t-impl-2", "impl-2")),
      { roleSlug: "implementer", review: undefined },
    );
    expect([implementer.result.taskId, second.result.taskId]).toEqual(["t-impl", "t-impl-2"]);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("never checks a caller outside Orchestration Mode", () => {
  const fake = world();
  fake.add("outsider");
  return Effect.gen(function* () {
    const first = yield* delegateRouted(
      scopeOf("outsider"),
      input(),
      () => Effect.succeed(resultOf("o1", "orev1")),
      { ...reviewer, review: review() },
    );
    const second = yield* delegateRouted(
      scopeOf("outsider"),
      input(),
      () => Effect.succeed(resultOf("o2", "orev2")),
      { ...reviewer, review: review() },
    );
    expect([first.result.taskId, second.result.taskId]).toEqual(["o1", "o2"]);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("counts a bound reservation whose member is not written yet as covering the line", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.reserve(
      {
        id: "bound",
        rootThreadId: "root",
        parentThreadId: "root",
        kind: "local_delegate",
        requestKey: "k-bound",
        requestNamespace: "ns",
        clientRequestId: "k-bound",
        roleSlug: "reviewer",
        roleSource: "orch_delegate",
        reviewSubject: "pr-1",
      },
      5,
    );
    yield* store.bindReservation("bound", { taskId: "t1", childThreadId: "rev1" });
    const refused = yield* attemptSpawn(fake, "rev2", "t2", { subject: "pr-1" }).pipe(Effect.flip);
    expect(refused.message).toContain("is being started");

    yield* store.upsertMember({
      threadId: "rev1",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "t1",
      roleSlug: "reviewer",
      roleSource: "orch_delegate",
      reviewSubject: "pr-1",
      source: "delegate",
    });
    fake.child("root", "rev1", "t1");
    setTask(fake, "root", "t1", "cancelled");
    const next = yield* attemptSpawn(fake, "rev2", "t2", { subject: "pr-1" });
    expect(next.result.taskId).toBe("t2");
    expect(next.note).toContain("was not reused: its task was cancelled");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("does not reuse an archived reviewer and says why", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* spawn(fake, "rev1", "t1");
    setTask(fake, "root", "t1", "completed");
    fake.threads.get("rev1")!.archived = true;
    const next = yield* attemptSpawn(fake, "rev2", "t2");
    expect(next.result.taskId).toBe("t2");
    expect(next.note).toContain("was not reused: its thread is archived");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("refuses a duplicate when a bound reservation's member appears mid-check", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.reserve(
      {
        id: "bound-mid",
        rootThreadId: "root",
        parentThreadId: "root",
        kind: "local_delegate",
        requestKey: "k-bound-mid",
        requestNamespace: "ns",
        clientRequestId: "k-bound-mid",
        roleSlug: "reviewer",
        roleSource: "orch_delegate",
        reviewSubject: "pr-race",
      },
      5,
    );
    yield* store.bindReservation("bound-mid", { taskId: "t1", childThreadId: "rev1" });
    fake.child("root", "rev1", "t1");
    setTask(fake, "root", "t1", "completed");

    const origMembersByParent = store.membersByParent;
    const origGetMember = store.getMember;
    let firstLookup = true;
    const patched = {
      ...store,
      membersByParent: (parentId: string) =>
        origMembersByParent(parentId).pipe(
          Effect.tap(() =>
            firstLookup
              ? Effect.sync(() => {
                  firstLookup = false;
                }).pipe(
                  Effect.andThen(
                    store.upsertMember({
                      threadId: "rev1",
                      rootThreadId: "root",
                      parentThreadId: "root",
                      depth: 1,
                      kind: "subagent",
                      taskId: "t1",
                      roleSlug: "reviewer",
                      roleSource: "orch_delegate",
                      reviewSubject: "pr-race",
                      source: "follower",
                    }),
                  ),
                )
              : Effect.void,
          ),
        ),
      getMember: origGetMember,
    };
    const err = yield* attemptSpawn(fake, "rev2", "t2", { subject: "pr-race" }).pipe(
      Effect.provideService(OrchStore, patched),
      Effect.flip,
    );
    expect(err.message).toContain("rev1");
    expect(err.message).toContain("t3_orch_send");
  }).pipe(Effect.provide(env(fake)));
});
