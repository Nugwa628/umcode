import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import {
  addPlanDecision,
  addPlanFinding,
  addPlanNode,
  initPlan,
  removePlanNode,
  resetPlanRuntimeForTests,
  updatePlanNode,
  updatePlanPolicy,
} from "./plan.ts";
import { Phase3World, member } from "./phase3.testkit.ts";
import { applyMode } from "./membership.ts";
import {
  admitReviewedPlan,
  decidePlanReview,
  getPlanFull,
  ownerSetPlanReview,
  requestPlanReview,
} from "./planReview.ts";
import { PLAN_FULL_PAGE_MAX_BYTES } from "./planWire.ts";
import { resetLiveRolesForTests } from "./roles/cache.ts";
import { resetRolesSnapshotForTests, saveRole } from "./roles/store.ts";
import { layerMemory, OrchStore } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";

const ROOT = "thread:review-root";
const REVIEWER = "thread:review-reviewer";
const OTHER = "thread:review-other";
const WORKER = "thread:review-worker";

const env = (world: Phase3World) =>
  Layer.mergeAll(layerWithRoots([ROOT]), world.layer, NodeServices.layer);

const flipMessage = <A, R>(effect: Effect.Effect<A, { readonly message: string }, R>) =>
  Effect.map(Effect.flip(effect), (error) => error.message);

const setup = (
  nodes: Parameters<typeof initPlan>[0]["nodes"] = [{ nodeId: "a", title: "A", kind: "build" }],
) =>
  Effect.gen(function* () {
    yield* member(REVIEWER, ROOT, ROOT, { roleSlug: "spec-reviewer", roleSource: "orch_delegate" });
    yield* member(OTHER, ROOT, ROOT, { roleSlug: "spec-reviewer", roleSource: "orch_delegate" });
    yield* member(WORKER, ROOT, ROOT, { roleSlug: "implementer", roleSource: "orch_delegate" });
    const store = yield* OrchStore;
    const view = yield* initPlan({ rootThreadId: ROOT, callerId: ROOT, title: "Reviewed", nodes });
    const planId = view.plan!.planId;
    return { store, planId };
  });

const removeMember = (threadId: string) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.softDeleteMember(threadId, "2026-01-01T00:00:00.000Z");
  });

const decide = (
  planId: string,
  over: Partial<Parameters<typeof decidePlanReview>[0]> & { readonly callerId?: string } = {},
) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const plan = (yield* store.plans.get(planId))!;
    return yield* decidePlanReview({
      rootThreadId: ROOT,
      callerId: REVIEWER,
      planId,
      reviewRevision: plan.structuralRevision,
      reviewGeneration: plan.reviewGeneration,
      verdict: "approve",
      ...over,
    });
  });

const world = () => new Phase3World().idle(ROOT).idle(REVIEWER).idle(OTHER).idle(WORKER);

it.effect("starts unreviewed and moves unreviewed -> in_review -> approved", () => {
  resetPlanRuntimeForTests();
  return Effect.gen(function* () {
    const { store, planId } = yield* setup();
    const fresh = (yield* store.plans.get(planId))!;
    expect(fresh.reviewState).toBe("unreviewed");
    const requested = yield* requestPlanReview({
      rootThreadId: ROOT,
      planId,
      reviewerThreadId: REVIEWER,
    });
    expect(requested.review).toMatchObject({ state: "in_review", reviewerThreadId: REVIEWER });
    const approved = yield* decide(planId);
    expect(approved.review).toMatchObject({
      state: "approved",
      reviewerThreadId: REVIEWER,
      reason: null,
    });
    expect(approved.review.reviewedAt).not.toBeNull();
    expect(approved.review.reviewRevision).toBe(approved.review.structuralRevision);
  }).pipe(Effect.provide(env(world())));
});

it.effect("refuses a reviewer that is not a live spec-reviewer of this tree", () => {
  resetPlanRuntimeForTests();
  return Effect.gen(function* () {
    const { planId } = yield* setup();
    for (const reviewerThreadId of [ROOT, WORKER, "thread:review-stranger"]) {
      expect(
        yield* flipMessage(requestPlanReview({ rootThreadId: ROOT, planId, reviewerThreadId })),
      ).toContain("is not a live spec-reviewer of this tree");
    }
    yield* removeMember(REVIEWER);
    expect(
      yield* flipMessage(
        requestPlanReview({ rootThreadId: ROOT, planId, reviewerThreadId: REVIEWER }),
      ),
    ).toContain("is not a live spec-reviewer of this tree");
  }).pipe(Effect.provide(env(world())));
});

it.effect("lets only the assigned reviewer decide, and re-assignment moves the authority", () => {
  resetPlanRuntimeForTests();
  return Effect.gen(function* () {
    const { planId } = yield* setup();
    expect(yield* flipMessage(decide(planId))).toContain("is not in review");
    yield* requestPlanReview({ rootThreadId: ROOT, planId, reviewerThreadId: REVIEWER });
    expect(yield* flipMessage(decide(planId, { callerId: OTHER }))).toContain(
      "Only the assigned spec-reviewer",
    );
    expect(yield* flipMessage(decide(planId, { callerId: ROOT }))).toContain(
      "Only the assigned spec-reviewer",
    );
    const reassigned = yield* requestPlanReview({
      rootThreadId: ROOT,
      planId,
      reviewerThreadId: OTHER,
    });
    expect(reassigned.review.reviewerThreadId).toBe(OTHER);
    expect(yield* flipMessage(decide(planId))).toContain("Only the assigned spec-reviewer");
    expect((yield* decide(planId, { callerId: OTHER })).review.state).toBe("approved");
  }).pipe(Effect.provide(env(world())));
});

it.effect("stops honoring an assigned reviewer whose membership was deleted", () => {
  resetPlanRuntimeForTests();
  return Effect.gen(function* () {
    const { planId } = yield* setup();
    yield* requestPlanReview({ rootThreadId: ROOT, planId, reviewerThreadId: REVIEWER });
    yield* removeMember(REVIEWER);
    expect(yield* flipMessage(decide(planId))).toContain("Only a live spec-reviewer");
    const reassigned = yield* requestPlanReview({
      rootThreadId: ROOT,
      planId,
      reviewerThreadId: OTHER,
    });
    expect(reassigned.review.state).toBe("in_review");
  }).pipe(Effect.provide(env(world())));
});

it.effect("rejects with a required bounded note and returns to unreviewed", () => {
  resetPlanRuntimeForTests();
  return Effect.gen(function* () {
    const { planId } = yield* setup();
    yield* requestPlanReview({ rootThreadId: ROOT, planId, reviewerThreadId: REVIEWER });
    expect(yield* flipMessage(decide(planId, { verdict: "reject" }))).toContain(
      "plan_reject requires a note",
    );
    expect(yield* flipMessage(decide(planId, { verdict: "reject", note: "  " }))).toContain(
      "plan_reject requires a note",
    );
    expect(
      yield* flipMessage(decide(planId, { verdict: "reject", note: "x".repeat(1001) })),
    ).toContain("plan_reject requires a note");
    expect(yield* flipMessage(decide(planId, { note: "x".repeat(1001) }))).toContain(
      "note exceeds 1000 characters",
    );
    const rejected = yield* decide(planId, { verdict: "reject", note: " add a rollback node " });
    expect(rejected.review).toMatchObject({
      state: "unreviewed",
      reason: "rejected",
      note: "add a rollback node",
      reviewedAt: null,
    });
    const again = yield* requestPlanReview({
      rootThreadId: ROOT,
      planId,
      reviewerThreadId: REVIEWER,
    });
    expect(again.review.state).toBe("in_review");
  }).pipe(Effect.provide(env(world())));
});

it.effect("refuses stale decisions after a structural change and bumps the generation", () => {
  resetPlanRuntimeForTests();
  return Effect.gen(function* () {
    const { store, planId } = yield* setup();
    yield* requestPlanReview({ rootThreadId: ROOT, planId, reviewerThreadId: REVIEWER });
    const before = (yield* store.plans.get(planId))!;
    yield* addPlanNode({
      rootThreadId: ROOT,
      planId,
      node: { nodeId: "b", title: "B", kind: "build" },
    });
    const after = (yield* store.plans.get(planId))!;
    expect(after.structuralRevision).toBeGreaterThan(before.structuralRevision);
    expect(after.reviewState).toBe("unreviewed");
    expect(after.reviewReason).toBe("changed");
    expect(after.reviewGeneration).toBeGreaterThan(before.reviewGeneration);
    expect(
      yield* flipMessage(
        decide(planId, {
          reviewRevision: before.structuralRevision,
          reviewGeneration: before.reviewGeneration,
        }),
      ),
    ).toContain("is not in review");
    yield* requestPlanReview({ rootThreadId: ROOT, planId, reviewerThreadId: REVIEWER });
    expect(
      yield* flipMessage(
        decide(planId, {
          reviewRevision: before.structuralRevision,
          reviewGeneration: before.reviewGeneration,
        }),
      ),
    ).toContain("Re-read with plan_full");
    expect((yield* decide(planId)).review.state).toBe("approved");
  }).pipe(Effect.provide(env(world())));
});

it.effect(
  "drops an approval on a structural change but keeps it across non-structural writes",
  () => {
    resetPlanRuntimeForTests();
    return Effect.gen(function* () {
      const { store, planId } = yield* setup([
        { nodeId: "a", title: "A", kind: "build" },
        { nodeId: "b", title: "B", kind: "build", dependsOn: ["a"] },
      ]);
      yield* requestPlanReview({ rootThreadId: ROOT, planId, reviewerThreadId: REVIEWER });
      yield* decide(planId);
      yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "done",
        notes: "ok",
      });
      expect((yield* store.plans.get(planId))!.reviewState).toBe("approved");
      expect(
        yield* flipMessage(
          requestPlanReview({ rootThreadId: ROOT, planId, reviewerThreadId: REVIEWER }),
        ),
      ).toContain("is already approved");
      yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "b", title: "B2" });
      const changed = (yield* store.plans.get(planId))!;
      expect(changed.reviewState).toBe("unreviewed");
      expect(changed.reviewReason).toBe("changed");
    }).pipe(Effect.provide(env(world())));
  },
);

it.effect("lets the owner approve, revoke and fail closed on stale input", () => {
  resetPlanRuntimeForTests();
  return Effect.gen(function* () {
    const { store, planId } = yield* setup();
    const plan = (yield* store.plans.get(planId))!;
    const key = {
      rootThreadId: ROOT,
      planId,
      structuralRevision: plan.structuralRevision,
      reviewGeneration: plan.reviewGeneration,
    };
    expect(yield* flipMessage(ownerSetPlanReview({ ...key, action: "revoke" }))).toContain(
      "Plan review changed since you opened it.",
    );
    expect(
      yield* flipMessage(
        ownerSetPlanReview({
          ...key,
          action: "approve",
          structuralRevision: plan.structuralRevision + 1,
        }),
      ),
    ).toContain("Plan review changed since you opened it.");
    const approved = yield* ownerSetPlanReview({ ...key, action: "approve" });
    expect(approved.review).toMatchObject({ state: "owner_approved", reviewerThreadId: null });
    expect(approved.review.reviewedAt).not.toBeNull();
    const current = (yield* store.plans.get(planId))!;
    const next = {
      ...key,
      structuralRevision: current.structuralRevision,
      reviewGeneration: current.reviewGeneration,
    };
    const revoked = yield* ownerSetPlanReview({ ...next, action: "revoke" });
    expect(revoked.review).toMatchObject({ state: "unreviewed", reason: "revoked" });
    const after = (yield* store.plans.get(planId))!;
    expect(
      yield* flipMessage(
        ownerSetPlanReview({
          ...next,
          reviewGeneration: after.reviewGeneration,
          action: "revoke",
        }),
      ),
    ).toContain("Plan review changed since you opened it.");
  }).pipe(Effect.provide(env(world())));
});

it.effect("lets the owner override an in-review plan and ends the reviewer's authority", () => {
  resetPlanRuntimeForTests();
  return Effect.gen(function* () {
    const { store, planId } = yield* setup();
    yield* requestPlanReview({ rootThreadId: ROOT, planId, reviewerThreadId: REVIEWER });
    const plan = (yield* store.plans.get(planId))!;
    yield* ownerSetPlanReview({
      rootThreadId: ROOT,
      planId,
      action: "approve",
      structuralRevision: plan.structuralRevision,
      reviewGeneration: plan.reviewGeneration,
    });
    expect(yield* flipMessage(decide(planId))).toContain("is not in review");
  }).pipe(Effect.provide(env(world())));
});

it.effect("returns a null full view without a plan and refuses a foreign cursor", () => {
  resetPlanRuntimeForTests();
  return Effect.gen(function* () {
    expect(yield* getPlanFull({ rootThreadId: ROOT })).toEqual({
      action: "plan_full",
      planId: null,
      full: null,
      nextCursor: null,
    });
    const { planId } = yield* setup();
    expect(yield* flipMessage(getPlanFull({ rootThreadId: ROOT, cursor: "nope" }))).toContain(
      "not a plan_full cursor",
    );
    expect(
      yield* flipMessage(
        getPlanFull({ rootThreadId: ROOT, planId, cursor: "pf2:plan_other:1:1:0" }),
      ),
    ).toContain("call plan_full again without cursor");
  }).pipe(Effect.provide(env(world())));
});

it.effect("pages plan_full with meta on page one only and a stable cursor", () => {
  resetPlanRuntimeForTests();
  const nodes = Array.from({ length: 7 }, (_, index) => ({
    nodeId: `n${index}`,
    title: `Node ${index}`,
    kind: "build" as const,
    ...(index > 0 ? { dependsOn: [`n${index - 1}`] } : {}),
  }));
  return Effect.gen(function* () {
    const { store, planId } = yield* setup(nodes);
    const first = yield* getPlanFull({ rootThreadId: ROOT, planId, limit: 3 });
    expect(first.full!.meta).toMatchObject({ title: "Reviewed" });
    expect(first.full!.nodes.map((node) => node.nodeId)).toEqual(["n0", "n1", "n2"]);
    expect(first.full!.nodes[1]!.dependsOn).toEqual(["n0"]);
    expect(first.full!.page).toMatchObject({ offset: 0, total: 7 });
    expect(first.review).toMatchObject({ state: "unreviewed" });
    const plan = (yield* store.plans.get(planId))!;
    expect(first.nextCursor).toBe(
      `pf2:${planId}:${plan.structuralRevision}:${plan.nextDecision}:3`,
    );

    const second = yield* getPlanFull({
      rootThreadId: ROOT,
      cursor: first.nextCursor!,
      limit: 3,
    });
    expect(second.full!.nodes.map((node) => node.nodeId)).toEqual(["n3", "n4", "n5"]);
    expect(second.full!.page).toMatchObject({ offset: 3, total: 7 });
    expect("meta" in second.full!).toBe(false);
    expect("decisions" in second.full!).toBe(false);

    const last = yield* getPlanFull({ rootThreadId: ROOT, cursor: second.nextCursor!, limit: 3 });
    expect(last.full!.nodes.map((node) => node.nodeId)).toEqual(["n6"]);
    expect(last.nextCursor).toBeNull();

    // Concurrent decision_add (even with low sortKey) invalidates the cursor without dropping plan approval.
    yield* addPlanDecision({
      rootThreadId: ROOT,
      callerId: ROOT,
      canGate: true,
      planId,
      question: "Mid-page decision?",
      sortKey: 0,
    });
    expect(
      yield* flipMessage(getPlanFull({ rootThreadId: ROOT, cursor: second.nextCursor!, limit: 3 })),
    ).toContain("call plan_full again without cursor");

    const refreshed = yield* getPlanFull({ rootThreadId: ROOT, planId, limit: 3 });
    expect(refreshed.nextCursor).not.toBeNull();
    yield* addPlanNode({
      rootThreadId: ROOT,
      planId,
      node: { nodeId: "late", title: "L", kind: "build" },
    });
    expect(
      yield* flipMessage(
        getPlanFull({ rootThreadId: ROOT, cursor: refreshed.nextCursor!, limit: 3 }),
      ),
    ).toContain("call plan_full again without cursor");
  }).pipe(Effect.provide(env(world())));
});

it.effect("splits plan_full pages by bytes and never drops or repeats a node", () => {
  resetPlanRuntimeForTests();
  const nodes = Array.from({ length: 100 }, (_, index) => ({
    nodeId: `n${index}`,
    title: `Node ${index}`,
    kind: "build" as const,
    notes: "\u0001".repeat(1000),
    spec: "\u0001".repeat(1000),
    ...(index > 0 ? { dependsOn: [`n${index - 1}`] } : {}),
  }));
  return Effect.gen(function* () {
    const { planId } = yield* setup(nodes);
    for (let i = 0; i < 120; i += 1) {
      yield* addPlanFinding({
        rootThreadId: ROOT,
        callerId: ROOT,
        planId,
        source: "review",
        severity: "P2",
        summary: `Finding ${i}`,
        note: "\u0001".repeat(1000),
      });
    }
    const seen: Array<string> = [];
    let cursor: string | undefined;
    let pages = 0;
    do {
      const page = yield* getPlanFull({
        rootThreadId: ROOT,
        planId: cursor === undefined ? planId : undefined,
        ...(cursor === undefined ? {} : { cursor }),
        limit: 100,
      });
      expect(Buffer.byteLength(JSON.stringify(page))).toBeLessThanOrEqual(PLAN_FULL_PAGE_MAX_BYTES);
      expect(page.full!.nodes.length).toBeGreaterThan(0);
      seen.push(...page.full!.nodes.map((node) => node.nodeId));
      cursor = page.nextCursor ?? undefined;
      pages += 1;
    } while (cursor !== undefined);
    expect(pages).toBeGreaterThan(1);
    expect(seen).toEqual(nodes.map((node) => node.nodeId));
  }).pipe(Effect.provide(env(world())));
});

it.effect("classifies writes: only structural ones drop an approval", () => {
  resetPlanRuntimeForTests();
  const fake = world();
  return Effect.gen(function* () {
    const { store, planId } = yield* setup([
      { nodeId: "a", title: "A", kind: "build" },
      { nodeId: "b", title: "B", kind: "build", dependsOn: ["a"] },
      { nodeId: "r", title: "R", kind: "review" },
    ]);
    const approve = Effect.gen(function* () {
      const plan = (yield* store.plans.get(planId))!;
      yield* ownerSetPlanReview({
        rootThreadId: ROOT,
        planId,
        action: "approve",
        structuralRevision: plan.structuralRevision,
        reviewGeneration: plan.reviewGeneration,
      });
    });
    const stateAfter = <A, E, R>(write: Effect.Effect<A, E, R>) =>
      Effect.gen(function* () {
        yield* approve;
        const before = (yield* store.plans.get(planId))!;
        yield* write;
        const after = (yield* store.plans.get(planId))!;
        return {
          state: after.reviewState,
          structuralBumped: after.structuralRevision > before.structuralRevision,
        };
      });
    const keeps = { state: "owner_approved", structuralBumped: false };
    const drops = { state: "unreviewed", structuralBumped: true };

    expect(
      yield* stateAfter(
        updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "a", status: "done", notes: "ok" }),
      ),
    ).toEqual(keeps);
    expect(
      yield* stateAfter(
        addPlanFinding({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          source: "review",
          severity: "P2",
          summary: "nit",
        }),
      ),
    ).toEqual(keeps);
    expect(
      yield* stateAfter(updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "r", notes: "rev" })),
    ).toEqual(keeps);
    expect(
      yield* stateAfter(
        addPlanDecision({
          rootThreadId: ROOT,
          callerId: ROOT,
          canGate: true,
          planId,
          question: "A or B?",
          options: [
            { id: "opt-a", label: "A" },
            { id: "opt-b", label: "B" },
          ],
        }),
      ),
    ).toEqual(keeps);
    // Runtime lifecycle transitions and runtime notes keep approval.
    expect(
      yield* stateAfter(
        updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "b",
          status: "running",
          threadId: WORKER,
        }),
      ),
    ).toEqual(keeps);
    expect(
      yield* stateAfter(
        updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "b", notes: "in-flight log" }),
      ),
    ).toEqual(keeps);
    fake.idle(WORKER);
    expect(
      yield* stateAfter(
        updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "b",
          status: "failed",
          notes: "flake on first run",
        }),
      ),
    ).toEqual(keeps);
    expect(
      yield* stateAfter(
        updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "b",
          status: "pending",
          notes: "retrying cleanly",
        }),
      ),
    ).toEqual(keeps);
    expect(
      yield* stateAfter(
        updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "b",
          status: "running",
          threadId: WORKER,
        }),
      ),
    ).toEqual(keeps);
    fake.idle(WORKER);
    expect(
      yield* stateAfter(
        updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "b",
          status: "blocked",
          notes: "waiting on external fix",
        }),
      ),
    ).toEqual(keeps);
    expect(
      yield* stateAfter(
        updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "b", status: "pending" }),
      ),
    ).toEqual(keeps);
    // Runtime notes never invalidate approval; spec edits, reopening done work, policy edits, and node removal drop approval.
    expect(
      yield* stateAfter(updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "b", notes: "n" })),
    ).toEqual(keeps);
    expect(
      yield* stateAfter(
        updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "b", spec: "Build B cleanly" }),
      ),
    ).toEqual(drops);
    expect(
      yield* stateAfter(
        updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "b",
          status: "running",
          threadId: WORKER,
        }),
      ),
    ).toEqual(keeps);
    expect(
      yield* stateAfter(
        updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "b", status: "failed", notes: "oom" }),
      ),
    ).toEqual(keeps);
    expect(
      yield* stateAfter(
        updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "b", spec: "Build B with less RAM" }),
      ),
    ).toEqual(drops);
    expect(
      yield* stateAfter(
        updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "b",
          status: "blocked",
          notes: "waiting on fix",
        }),
      ),
    ).toEqual(keeps);
    expect(
      yield* stateAfter(
        updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "b", spec: "Updated blocked spec" }),
      ),
    ).toEqual(drops);
    expect(
      yield* stateAfter(
        updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "b",
          status: "pending",
          notes: "retry",
        }),
      ),
    ).toEqual(keeps);
    expect(
      yield* stateAfter(
        updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "a", status: "pending" }),
      ),
    ).toEqual(drops);
    expect(
      yield* stateAfter(
        updatePlanPolicy({
          rootThreadId: ROOT,
          planId,
          policy: { rules: [], builtins: ["no_multiline_comments"] },
        }),
      ),
    ).toEqual(drops);
    expect(yield* stateAfter(removePlanNode({ rootThreadId: ROOT, planId, nodeId: "b" }))).toEqual(
      drops,
    );
  }).pipe(Effect.provide(env(fake)));
});

it.effect("refuses an archived or deleted reviewer thread and accepts an unarchived one", () => {
  resetPlanRuntimeForTests();
  const fake = world();
  return Effect.gen(function* () {
    const { planId } = yield* setup();
    const reject = () =>
      flipMessage(requestPlanReview({ rootThreadId: ROOT, planId, reviewerThreadId: REVIEWER }));
    fake.thread(REVIEWER, { archivedAt: "2026-01-01T00:00:00.000Z" } as never);
    expect(yield* reject()).toContain("archived and cannot act through MCP");
    fake.thread(REVIEWER, { archivedAt: null, deletedAt: "2026-01-01T00:00:00.000Z" } as never);
    expect(yield* reject()).toContain("deleted and cannot act through MCP");
    fake.thread(REVIEWER, { deletedAt: null, status: "idle" } as never);
    expect(
      (yield* requestPlanReview({ rootThreadId: ROOT, planId, reviewerThreadId: REVIEWER })).review,
    ).toMatchObject({ state: "in_review", reviewerThreadId: REVIEWER });
  }).pipe(Effect.provide(env(fake)));
});

const classify = (slug: string, upstream?: string) =>
  admitReviewedPlan({ root: ROOT, slug, upstream, commandId: `command:${slug}` }).pipe(
    Effect.map((admission) => admission._tag),
  );

it.effect("keeps built-in roles in their gate class when their settings are edited", () => {
  resetPlanRuntimeForTests();
  resetRolesSnapshotForTests();
  resetLiveRolesForTests();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const mode = (yield* store.getMode(ROOT))!;
    applyMode(
      yield* store.putMode(
        ROOT,
        { enabled: true, source: "owner", requireReviewedPlan: true },
        mode.revision,
      ),
    );
    yield* saveRole("spec-reviewer", {
      chain: [],
      inheritsFrom: "implementer",
      expectedRevision: 1,
    });
    yield* saveRole("tester", { chain: [], inheritsFrom: "reviewer", expectedRevision: 1 });
    const seeded = yield* store.listRoles();
    const revisionOf = (slug: string) => seeded.find((role) => role.slug === slug)!.revision;
    yield* saveRole("fanout-orchestrator", {
      chain: [],
      inheritsFrom: "implementer",
      expectedRevision: revisionOf("fanout-orchestrator"),
    });
    yield* saveRole("mechanical-implementer", {
      chain: [],
      inheritsFrom: "reviewer",
      expectedRevision: revisionOf("mechanical-implementer"),
    });
    expect(yield* classify("spec-reviewer", "review")).toBe("Admitted");
    expect(yield* classify("fanout-orchestrator", "general")).toBe("Admitted");
    expect(yield* classify("mechanical-implementer", "implementation")).toBe("Refused");
    expect(yield* classify("tester", "test")).toBe("Refused");
    expect(yield* classify("implementer", "implementation")).toBe("Refused");
    yield* saveRole("custom-tester", {
      label: "Custom tester",
      chain: [],
      upstreamRole: "test",
      expectedRevision: 0,
    });
    yield* saveRole("custom-impl", {
      label: "Custom impl",
      chain: [],
      inheritsFrom: "implementer",
      upstreamRole: "general",
      expectedRevision: 0,
    });
    yield* saveRole("custom-reader", {
      label: "Custom reader",
      chain: [],
      inheritsFrom: "reviewer",
      upstreamRole: "research",
      expectedRevision: 0,
    });
    expect(yield* classify("custom-tester", "test")).toBe("Refused");
    expect(yield* classify("custom-impl", "general")).toBe("Refused");
    expect(yield* classify("custom-reader", "research")).toBe("Admitted");
    expect(yield* classify("researcher", "research")).toBe("Admitted");
  }).pipe(
    Effect.ensuring(
      Effect.sync(() => {
        resetRolesSnapshotForTests();
        resetLiveRolesForTests();
      }),
    ),
    Effect.provide(env(world())),
  );
});

it.effect("reads plan_full inside one transaction", () => {
  resetPlanRuntimeForTests();
  let depth = 0;
  const seenDepth: Array<number> = [];
  const spied = Layer.effect(
    OrchStore,
    Effect.map(Effect.service(OrchStore), (inner) =>
      OrchStore.of({
        ...inner,
        transaction: (effect) =>
          Effect.acquireUseRelease(
            Effect.sync(() => {
              depth += 1;
            }),
            () => inner.transaction(effect),
            () =>
              Effect.sync(() => {
                depth -= 1;
              }),
          ),
        plans: {
          ...inner.plans,
          getActiveSnapshot: (root) =>
            Effect.suspend(() => {
              seenDepth.push(depth);
              return inner.plans.getActiveSnapshot(root);
            }),
        },
      }),
    ),
  ).pipe(Layer.provide(layerMemory));
  const w = world();
  return Effect.gen(function* () {
    yield* setup();
    seenDepth.length = 0;
    const page = yield* getPlanFull({ rootThreadId: ROOT });
    expect(page.full?.nodes).toHaveLength(1);
    expect(seenDepth).toEqual([1]);
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        layerWithRoots([ROOT], spied as unknown as typeof layerMemory),
        w.layer,
        NodeServices.layer,
      ),
    ),
  );
});

it.effect(
  "returns doneVia, attestedSha, workspace, ambientFiles, and untruncated finding notes in plan_full",
  () => {
    resetPlanRuntimeForTests();
    const longNote = "detailed finding context ".repeat(40);
    return Effect.gen(function* () {
      const { store, planId } = yield* setup([
        { nodeId: "done-direct", title: "Done Direct", kind: "build", status: "done" },
        { nodeId: "work", title: "Work", kind: "build", dependsOn: ["done-direct"] },
      ]);
      const sha = "a".repeat(40);
      yield* store.plans.transitionNodeStatus(planId, "work", {
        status: "done",
        doneVia: "direct",
        attestedSha: sha,
      });
      yield* addPlanFinding({
        rootThreadId: ROOT,
        callerId: ROOT,
        planId,
        source: "review",
        severity: "P1",
        summary: "Unbound long finding",
        note: longNote,
      });

      const full = yield* getPlanFull({ rootThreadId: ROOT, planId });
      expect(full.full?.meta).toMatchObject({
        title: "Reviewed",
        workspace: { mode: "worktree" },
        ambientFiles: [],
      });
      const directNode = full.full?.nodes.find((n) => n.nodeId === "done-direct");
      const attestedNode = full.full?.nodes.find((n) => n.nodeId === "work");
      expect(directNode).toMatchObject({ doneVia: "direct", attestedSha: null });
      expect(attestedNode).toMatchObject({ doneVia: "direct", attestedSha: sha });
      expect(full.full?.openFindings).toHaveLength(1);
      expect(full.full?.openFindings?.[0]?.note).toBe(longNote);
      expect(full.full?.openFindings?.[0]?.note?.length).toBe(1000);

      // PlanView keeps finding note truncated to 80 chars for wire budgets.
      const view = yield* store.plans.getPlanView(ROOT);
      expect(view.findings[0]?.note?.length).toBe(80);
      expect(view.findings[0]?.noteTruncated).toBe(true);
    }).pipe(Effect.provide(env(world())));
  },
);

it.effect(
  "returns node spec and decision context/supersedesDecisionId in plan_full while omitting spec from PlanNodeView",
  () => {
    resetPlanRuntimeForTests();
    const longSpec = "detailed node instructions ".repeat(35).trim();
    const longContext = "decision background context ".repeat(40).trim();
    return Effect.gen(function* () {
      const { store, planId } = yield* setup([
        { nodeId: "work", title: "Work", kind: "build", spec: longSpec },
        { nodeId: "plain", title: "Plain", kind: "build" },
      ]);
      const d1 = yield* addPlanDecision({
        rootThreadId: ROOT,
        callerId: ROOT,
        canGate: true,
        planId,
        question: "Initial approach?",
        context: longContext,
      });
      const d2 = yield* addPlanDecision({
        rootThreadId: ROOT,
        callerId: ROOT,
        canGate: true,
        planId,
        question: "Follow-up approach?",
        supersedesDecisionId: d1.decision.decisionId,
      });

      const full = yield* getPlanFull({ rootThreadId: ROOT, planId });
      const workFull = full.full?.nodes.find((node) => node.nodeId === "work");
      const plainFull = full.full?.nodes.find((node) => node.nodeId === "plain");
      expect(workFull?.spec).toBe(longSpec);
      expect(plainFull?.spec).toBeNull();
      expect(full.full?.decisions).toEqual([
        expect.objectContaining({
          decisionId: d1.decision.decisionId,
          context: longContext,
          supersedesDecisionId: null,
        }),
        expect.objectContaining({
          decisionId: d2.decision.decisionId,
          context: null,
          supersedesDecisionId: d1.decision.decisionId,
        }),
      ]);

      const view = yield* store.plans.getPlanView(ROOT);
      const workView = view.nodes.find((node) => node.nodeId === "work")!;
      expect("spec" in workView).toBe(false);
      expect(view.decisions.find((d) => d.decisionId === d1.decision.decisionId)).toMatchObject({
        context: longContext,
        supersedesDecisionId: null,
      });
      expect(view.decisions.find((d) => d.decisionId === d2.decision.decisionId)).toMatchObject({
        context: null,
        supersedesDecisionId: d1.decision.decisionId,
      });
    }).pipe(Effect.provide(env(world())));
  },
);
