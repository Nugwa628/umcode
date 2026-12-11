import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { compactPlan, ensureLiveCapacity } from "./planCompact.ts";
import { resetPlanRuntimeForTests } from "./plan.ts";
import { PLAN_LIMITS } from "./planWire.ts";
import { OrchStore } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";

const ROOT = "thread:compact-root";
const SHA = "a".repeat(40);

const flipMessage = <A, R>(effect: Effect.Effect<A, { readonly message: string }, R>) =>
  Effect.map(Effect.flip(effect), (error) => error.message);

const markDone = (store: OrchStore["Service"], planId: string, nodeId: string) =>
  store.plans.transitionNodeStatus(planId, nodeId, {
    status: "done",
    doneVia: "direct",
    expectedStatus: "pending",
  });

const setup = (options: { readonly running?: boolean } = {}) =>
  Effect.gen(function* () {
    resetPlanRuntimeForTests();
    const store = yield* OrchStore;
    const planId = "plan_compact";
    yield* store.plans.init({
      planId,
      rootThreadId: ROOT,
      title: "Compact",
      createdBy: ROOT,
      nodes: [
        { nodeId: "a", title: "A", kind: "lane" },
        { nodeId: "b", title: "B", kind: "lane" },
        { nodeId: "c", title: "C", kind: "lane" },
        { nodeId: "w", title: "W", kind: "lane" },
        { nodeId: "p", title: "P", kind: "lane" },
      ],
      edges: [
        { nodeId: "w", dependsOn: "a" },
        { nodeId: "p", dependsOn: "w" },
      ],
    });
    for (const id of ["a", "b", "c"]) yield* markDone(store, planId, id);
    if (options.running === true) {
      yield* store.plans.claimNode(planId, "w", {
        launchAttemptId: "la_w",
        dispatchCommandId: "cmd-la_w",
        clientRequestAlias: null,
        claimRootHead: SHA,
      });
      yield* store.plans.bindNodeExecution(planId, "w", {
        launchAttemptId: "la_w",
        threadId: "t-w",
        taskId: "task-w",
        worktreePath: "/wt/w",
        baseCommitSha: SHA,
        baseSource: "manual",
      });
    }
    return { store, planId };
  });

const approve = (store: OrchStore["Service"], planId: string) =>
  Effect.gen(function* () {
    const plan = (yield* store.plans.get(planId))!;
    return (yield* store.plans.transitionReview(planId, {
      from: ["unreviewed", "in_review", "approved", "owner_approved"],
      generation: plan.reviewGeneration,
      structuralRevision: plan.structuralRevision,
      to: "owner_approved",
      reason: null,
      note: null,
      reviewedAt: "now",
      nodeFlags: "clear",
    }))!;
  });

const env = layerWithRoots([ROOT]);

it.effect("compacts every done node, bumps only the revision and keeps approval", () =>
  Effect.gen(function* () {
    const { store, planId } = yield* setup();
    const approved = yield* approve(store, planId);
    const result = yield* compactPlan({
      rootThreadId: ROOT,
      callerId: ROOT,
      planId,
      expectedRevision: approved.revision,
    });
    expect(result).toMatchObject({
      planId,
      planRevision: approved.revision + 1,
      compactedCount: 3,
      compactedIds: ["a", "b", "c"],
      node: { nodeId: "compacted", kind: "milestone", status: "done", compactedCount: 3 },
    });
    expect(result).not.toHaveProperty("warning");
    const after = (yield* store.plans.get(planId))!;
    expect(after.revision).toBe(approved.revision + 1);
    expect(after.structuralRevision).toBe(approved.structuralRevision);
    expect(after.reviewState).toBe("owner_approved");
    expect(after.reviewGeneration).toBe(approved.reviewGeneration);
  }).pipe(Effect.provide(env)),
);

it.effect("leaves running nodes, findings and decisions untouched", () =>
  Effect.gen(function* () {
    const { store, planId } = yield* setup({ running: true });
    const finding = yield* store.plans.addFinding(planId, {
      source: "review",
      severity: "P1",
      summary: "Open issue",
      nodeId: null,
      createdBy: ROOT,
    });
    const { decision } = yield* store.plans.addDecision(planId, {
      nodeId: "d-gate",
      title: "Decision",
      question: "Proceed?",
      createdBy: ROOT,
    });
    const before = (yield* store.plans.getNode(planId, "w"))!;
    const plan = (yield* store.plans.get(planId))!;
    const result = yield* compactPlan({
      rootThreadId: ROOT,
      callerId: ROOT,
      expectedRevision: plan.revision,
    });
    expect(result.compactedIds).toEqual(["a", "b", "c"]);
    const running = (yield* store.plans.getNode(planId, "w"))!;
    expect(running).toMatchObject({
      status: "running",
      threadId: "t-w",
      revision: before.revision,
      launchAttemptId: "la_w",
      reviewSlot: before.reviewSlot,
      exclusiveResource: before.exclusiveResource,
    });
    expect(yield* store.plans.getFinding(planId, finding.findingId)).toMatchObject({
      status: "open",
      revision: finding.revision,
    });
    expect(yield* store.plans.getDecision(planId, decision.decisionId)).toMatchObject({
      status: decision.status,
    });
  }).pipe(Effect.provide(env)),
);

it.effect("compacts a subset and names every bad id", () =>
  Effect.gen(function* () {
    const { store, planId } = yield* setup({ running: true });
    const plan = (yield* store.plans.get(planId))!;
    const subset = yield* compactPlan({
      rootThreadId: ROOT,
      callerId: ROOT,
      expectedRevision: plan.revision,
      nodeIds: ["b"],
      note: "only b",
    });
    expect(subset).toMatchObject({ compactedIds: ["b"], compactedCount: 1 });
    expect(subset.node?.notes).toBe("only b");

    const revision = subset.planRevision;
    const message = yield* flipMessage(
      compactPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        expectedRevision: revision,
        nodeIds: ["a", "w", "p", "zzz", "b", "compacted"],
      }),
    );
    expect(message).toContain("Cannot compact nodes (must be live, done, and not the milestone):");
    for (const id of ["b", "compacted", "p", "w", "zzz"]) expect(message).toContain(id);
    expect(message).not.toMatch(/: .*\ba\b/);
    expect((yield* store.plans.get(planId))!.revision).toBe(revision);
    expect((yield* store.plans.getNode(planId, "a"))!.compactedInto).toBeNull();
  }).pipe(Effect.provide(env)),
);

it.effect("rejects an empty or duplicate nodeIds list before touching the store", () =>
  Effect.gen(function* () {
    const { store, planId } = yield* setup();
    const plan = (yield* store.plans.get(planId))!;
    const base = { rootThreadId: ROOT, callerId: ROOT, expectedRevision: plan.revision };
    expect(yield* flipMessage(compactPlan({ ...base, nodeIds: [] }))).toContain("at least one");
    expect(yield* flipMessage(compactPlan({ ...base, nodeIds: ["a", "a"] }))).toContain(
      "duplicates",
    );
    expect((yield* store.plans.get(planId))!.revision).toBe(plan.revision);
  }).pipe(Effect.provide(env)),
);

it.effect("is a no-op with a warning when nothing is compactable", () =>
  Effect.gen(function* () {
    const { store, planId } = yield* setup();
    const plan = (yield* store.plans.get(planId))!;
    const first = yield* compactPlan({
      rootThreadId: ROOT,
      callerId: ROOT,
      expectedRevision: plan.revision,
    });
    const again = yield* compactPlan({
      rootThreadId: ROOT,
      callerId: ROOT,
      expectedRevision: first.planRevision,
    });
    expect(again).toMatchObject({
      planId,
      planRevision: first.planRevision,
      compactedCount: 3,
      compactedIds: [],
      warning: "Nothing to compact.",
      node: { nodeId: "compacted", kind: "milestone" },
    });
    expect((yield* store.plans.get(planId))!.revision).toBe(first.planRevision);
  }).pipe(Effect.provide(env)),
);

it.effect("omits node on a no-op when no milestone exists", () =>
  Effect.gen(function* () {
    resetPlanRuntimeForTests();
    const store = yield* OrchStore;
    yield* store.plans.init({
      planId: "plan_empty",
      rootThreadId: ROOT,
      title: "Empty",
      createdBy: ROOT,
      nodes: [{ nodeId: "a", title: "A", kind: "lane" }],
      edges: [],
    });
    const plan = (yield* store.plans.get("plan_empty"))!;
    const result = yield* compactPlan({
      rootThreadId: ROOT,
      callerId: ROOT,
      expectedRevision: plan.revision,
    });
    expect(result).toEqual({
      planId: "plan_empty",
      planRevision: plan.revision,
      compactedCount: 0,
      compactedIds: [],
      warning: "Nothing to compact.",
    });
  }).pipe(Effect.provide(env)),
);

it.effect("rejects a stale expectedRevision and a non-root caller", () =>
  Effect.gen(function* () {
    const { store, planId } = yield* setup();
    const plan = (yield* store.plans.get(planId))!;
    expect(
      yield* flipMessage(
        compactPlan({ rootThreadId: ROOT, callerId: ROOT, expectedRevision: plan.revision - 1 }),
      ),
    ).toContain("Plan changed since you read it.");
    expect(
      yield* flipMessage(
        compactPlan({
          rootThreadId: ROOT,
          callerId: "thread:compact-lead",
          expectedRevision: plan.revision,
        }),
      ),
    ).toContain("Only the orchestration root");
    expect(
      yield* flipMessage(
        compactPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId: "plan_other",
          expectedRevision: plan.revision,
        }),
      ),
    ).toContain("no longer active");
    expect((yield* store.plans.get(planId))!.revision).toBe(plan.revision);
  }).pipe(Effect.provide(env)),
);

it.effect("ensureLiveCapacity is a no-op under the limits and writes nothing", () =>
  Effect.gen(function* () {
    const { store, planId } = yield* setup();
    const snap = (yield* store.plans.getSnapshot(planId))!;
    const result = yield* ensureLiveCapacity(snap, {
      addedNodes: 1,
      addedEdges: 1,
      addedDecisions: 1,
      addedThreadIdBytes: 10,
    });
    expect(result).toEqual({ snap, compacted: 0, milestoneId: null });
    expect((yield* store.plans.get(planId))!.revision).toBe(snap.plan.revision);
    expect(yield* store.plans.getNode(planId, "compacted")).toBeNull();
  }).pipe(Effect.provide(env)),
);

it.effect.each([
  { label: "nodes", need: { addedNodes: PLAN_LIMITS.maxNodes } },
  { label: "edges", need: { addedEdges: PLAN_LIMITS.maxEdges } },
  { label: "decisions", need: { addedDecisions: PLAN_LIMITS.maxDecisions + 1 } },
  {
    label: "thread id bytes",
    need: { addedThreadIdBytes: PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal + 1 },
  },
] as const)("ensureLiveCapacity compacts done nodes when added $label would overflow", ({ need }) =>
  Effect.gen(function* () {
    const { store, planId } = yield* setup({ running: true });
    const snap = (yield* store.plans.getSnapshot(planId))!;
    const result = yield* ensureLiveCapacity(snap, need);
    expect(result.compacted).toBe(3);
    expect(result.milestoneId).toBe("compacted");
    expect(result.warning).toBe(
      "Compacted 3 done nodes into compacted to stay within the live-node budget.",
    );
    expect(result.snap.nodes.map((node) => node.nodeId).toSorted()).toEqual([
      "compacted",
      "p",
      "w",
    ]);
    expect(result.snap.plan.revision).toBe(snap.plan.revision + 1);
    expect((yield* store.plans.get(planId))!.revision).toBe(snap.plan.revision + 1);
  }).pipe(Effect.provide(env)),
);

it.effect("ensureLiveCapacity counts bound thread ids against the byte budget", () =>
  Effect.gen(function* () {
    const { store, planId } = yield* setup({ running: true });
    const snap = (yield* store.plans.getSnapshot(planId))!;
    const bound = "t-w".length;
    const fits = yield* ensureLiveCapacity(snap, {
      addedThreadIdBytes: PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal - bound,
    });
    expect(fits.compacted).toBe(0);
    const over = yield* ensureLiveCapacity(snap, {
      addedThreadIdBytes: PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal - bound + 1,
    });
    expect(over.compacted).toBe(3);
  }).pipe(Effect.provide(env)),
);

it.effect("ensureLiveCapacity leaves the snapshot alone when no done nodes exist", () =>
  Effect.gen(function* () {
    resetPlanRuntimeForTests();
    const store = yield* OrchStore;
    yield* store.plans.init({
      planId: "plan_pending",
      rootThreadId: ROOT,
      title: "Pending",
      createdBy: ROOT,
      nodes: [{ nodeId: "a", title: "A", kind: "lane" }],
      edges: [],
    });
    const snap = (yield* store.plans.getSnapshot("plan_pending"))!;
    const result = yield* ensureLiveCapacity(snap, { addedNodes: PLAN_LIMITS.maxNodes });
    expect(result).toEqual({ snap, compacted: 0, milestoneId: null });
    expect((yield* store.plans.get("plan_pending"))!.revision).toBe(snap.plan.revision);
  }).pipe(Effect.provide(env)),
);
