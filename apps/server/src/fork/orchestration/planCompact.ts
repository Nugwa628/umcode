import * as Effect from "effect/Effect";

import {
  failInvalid,
  failStale,
  PlanForbidden,
  publishPlanAndDecisions,
  requireLiveRootAndPlan,
} from "./plan.ts";
import { buildPlanView, type PlanNodeRow, type PlanSnapshot } from "./planStore.ts";
import { PLAN_LIMITS, type PlanNodeView } from "./planWire.ts";
import { OrchStore } from "./store.ts";

export interface PlanCompactArgs {
  readonly rootThreadId: string;
  readonly callerId: string;
  readonly planId?: string | undefined;
  readonly expectedRevision: number;
  readonly nodeIds?: ReadonlyArray<string> | undefined;
  readonly note?: string | undefined;
}

export interface LiveCapacityNeed {
  readonly addedNodes?: number;
  readonly addedEdges?: number;
  readonly addedDecisions?: number;
  readonly addedThreadIdBytes?: number;
}

export interface EnsureLiveCapacityResult {
  readonly snap: PlanSnapshot;
  readonly compacted: number;
  readonly milestoneId: string | null;
  readonly warning?: string;
}

const NOTHING_TO_COMPACT = "Nothing to compact.";

const milestoneViewOf = (snap: PlanSnapshot): PlanNodeView | undefined =>
  buildPlanView(snap).nodes.find((node) => node.kind === "milestone");

export const compactPlan = Effect.fn("OrchPlanCompact.compactPlan")(function* (
  args: PlanCompactArgs,
) {
  const store = yield* OrchStore;
  if (args.callerId !== args.rootThreadId) {
    return yield* new PlanForbidden({
      message: "Only the orchestration root can compact the plan.",
    });
  }
  if (args.nodeIds !== undefined) {
    if (args.nodeIds.length === 0) {
      return yield* failInvalid("nodeIds must list at least one node; omit it to compact all.");
    }
    if (new Set(args.nodeIds).size !== args.nodeIds.length) {
      return yield* failInvalid("nodeIds must not contain duplicates.");
    }
  }
  const result = yield* store.withPlanLock(
    args.rootThreadId,
    store.transaction(
      Effect.gen(function* () {
        const { plan } = yield* requireLiveRootAndPlan(store, args.rootThreadId, args.planId);
        if (plan.revision !== args.expectedRevision) {
          return yield* failStale("Plan changed since you read it.", {
            currentRevision: plan.revision,
          });
        }
        const compacted = yield* store.plans.compactDone(plan.planId, {
          nodeIds: args.nodeIds,
          note: args.note,
        });
        if (compacted.invalidIds !== undefined && compacted.invalidIds.length > 0) {
          return yield* failInvalid(
            `Cannot compact nodes (must be live, done, and not the milestone): ${compacted.invalidIds.join(", ")}`,
          );
        }
        const snap = (yield* store.plans.getSnapshot(plan.planId))!;
        const node = milestoneViewOf(snap);
        return {
          planId: plan.planId,
          planRevision: compacted.planRevision,
          ...(node === undefined ? {} : { node }),
          compactedCount: compacted.compactedCount,
          compactedIds: compacted.compactedIds,
          changed: compacted.compactedIds.length > 0,
        };
      }),
    ),
  );
  const { changed, ...view } = result;
  if (!changed) return { ...view, warning: NOTHING_TO_COMPACT };
  publishPlanAndDecisions(args.rootThreadId);
  return view;
});

const threadIdBytes = (nodes: ReadonlyArray<PlanNodeRow>): number =>
  nodes.reduce(
    (sum, node) =>
      sum +
      (node.threadId === null ? 0 : Buffer.byteLength(node.threadId)) +
      (node.reuseThreadId === null ? 0 : Buffer.byteLength(node.reuseThreadId)),
    0,
  );

const exceedsLiveLimits = (snap: PlanSnapshot, need: LiveCapacityNeed): boolean =>
  snap.nodes.length + (need.addedNodes ?? 0) > PLAN_LIMITS.maxNodes ||
  snap.edges.length + (need.addedEdges ?? 0) > PLAN_LIMITS.maxEdges ||
  snap.decisions.length + (need.addedDecisions ?? 0) > PLAN_LIMITS.maxDecisions ||
  threadIdBytes(snap.nodes) + (need.addedThreadIdBytes ?? 0) >
    PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal;

/** Compacts done nodes only when a live-snapshot limit would be exceeded; the caller owns the lock and transaction. */
export const ensureLiveCapacity = Effect.fn("OrchPlanCompact.ensureLiveCapacity")(function* (
  snap: PlanSnapshot,
  need: LiveCapacityNeed,
) {
  const unchanged: EnsureLiveCapacityResult = { snap, compacted: 0, milestoneId: null };
  if (
    !exceedsLiveLimits(snap, need) ||
    !snap.nodes.some((node) => node.status === "done" && node.kind !== "milestone")
  ) {
    return unchanged;
  }
  const store = yield* OrchStore;
  const compacted = yield* store.plans.compactDone(snap.plan.planId);
  if (compacted.compactedIds.length === 0) return unchanged;
  const fresh = (yield* store.plans.getSnapshot(snap.plan.planId))!;
  const milestoneId = compacted.milestone?.nodeId ?? null;
  return {
    snap: fresh,
    compacted: compacted.compactedIds.length,
    milestoneId,
    warning: `Compacted ${compacted.compactedIds.length} done nodes into ${milestoneId} to stay within the live-node budget.`,
  } satisfies EnsureLiveCapacityResult;
});
