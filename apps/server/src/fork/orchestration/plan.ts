import { CommandId, MessageId, ThreadId, type ProjectId } from "@t3tools/contracts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";
import { isSqlError } from "effect/sql/SqlError";

import type * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import { delegateRequestKey, isDispatching } from "./admission.ts";
import * as Bus from "./bus.ts";
import { linkOf } from "./context.ts";
import { MEMBER_TASK_LIMIT } from "./instructions.ts";
import type { PlanMetadataUpdate } from "./membership.ts";
import {
  assessExplicitPlanReviewer,
  decidePlanReuse,
  PLAN_REUSE_PREFIX,
  planCrossNodeHeader,
  planRecheckHeader,
  planReviewSubject,
  reviewerCheckoutMismatch,
  type PlanReuse,
} from "./reviewContinuity.ts";
import { renderPlanBrief, renderPlanTree, type PlanTreeHoldInfo } from "./planBrief.ts";
import {
  canonicalizeNewOwnedPatterns,
  compareUtf8,
  incompletePrerequisitesForNode,
  parseOwnedPattern,
  readySet,
  validatePlanGate1,
  type GateNodeInput,
  type GateValidationResult,
  type WithheldNode,
} from "./planGate.ts";
import { validatePolicyRegex, type PolicyScanOptions } from "./planPolicyWorker.ts";
import {
  applyShapeOps,
  checkGraphLimits,
  DECISION_ONLY_OWNER,
  enforceGateWrite,
  failForbidden,
  failInvalid,
  failNotFound,
  MILESTONE_READ_ONLY,
  normalizeShapeOp,
  orderCarryOverAdds,
  PlanForbidden,
  PlanInvalid,
  PlanNotFound,
  toGateEdges,
  toGateFindings,
  toGateNodes,
  type NormalizedNode,
  type NormalizedOp,
  type NormalizedPatch,
  type ShapeOpInput,
} from "./planShape.ts";
import { ensureLiveCapacity, type LiveCapacityNeed } from "./planCompact.ts";
import {
  buildPlanView,
  findingViewOf,
  isNodeApproved,
  planFindingsLimitOf,
  type PlanEdgeRow,
  type PlanNodeRow,
  type PlanRow,
  type PlanSnapshot,
} from "./planStore.ts";
import {
  resolveExplicitBaseRef,
  runRawGit,
  snapshotTree,
  verifyCheckoutDiff,
  verifySharedFreshness,
  verifySharedWorkspace,
  verifyWorktreeFreshness,
  type VerifyCheckoutDiffHooks,
} from "./planVerify.ts";
import {
  authorizePlanWorkspace,
  type AuthorizedWorkspace,
  type WorkspaceAuthResult,
} from "./planWorkspace.ts";
import {
  emptyPlanView,
  exclusiveHoldText,
  findExclusiveHolder,
  PLAN_COMMIT_SHA_PATTERN,
  PLAN_LIMITS,
  PLAN_VIEW_MAX_BYTES,
  PlanThreadId,
  type DecisionOption,
  type DecisionPrerequisite,
  type DecisionView,
  type FindingView,
  type NodeInput,
  type PlanBaseSource,
  type PlanConflictReason,
  type PlanExclusiveHold,
  type PlanFindingSeverity,
  type PlanFindingStatus,
  type PlanMutateOp,
  type PlanNodeKind,
  type PlanNodeStatus,
  type PlanNodeView,
  type PlanView,
  type PlanVerifyResult,
  type PlanWorkspace,
  type Policy,
} from "./planWire.ts";
import { OrchStore, type OrchStoreError } from "./store.ts";

export {
  failInvalid,
  failNotFound,
  PlanForbidden,
  PlanInvalid,
  PlanNotFound,
  toGateEdges,
  toGateFindings,
  toGateNodes,
} from "./planShape.ts";

export class PlanStale extends Schema.TaggedError<PlanStale>()("PlanStale", {
  message: Schema.String,
  currentPlanId: Schema.optionalKey(Schema.NullOr(Schema.String)),
  currentRevision: Schema.optionalKey(Schema.Int),
}) {}

export class PlanConflictError extends Schema.TaggedError<PlanConflictError>()(
  "PlanConflictError",
  {
    message: Schema.String,
    reason: Schema.Literals([
      "already_resolved",
      "not_resolved",
      "prerequisites",
      "downstream_progressed",
      "running",
    ]),
    affected: Schema.optionalKey(Schema.Array(Schema.String)),
    prerequisites: Schema.optionalKey(
      Schema.Array(
        Schema.Struct({
          nodeId: Schema.String,
          status: Schema.Literals(["pending", "running", "done", "failed", "blocked"]),
        }),
      ),
    ),
  },
) {}

/** Internal: a launch replay was refused by the review gate; settled outside the plan lock. */
export class PlanReplayGated extends Schema.TaggedError<PlanReplayGated>()("PlanReplayGated", {
  message: Schema.String,
  planId: Schema.String,
  nodeId: Schema.String,
  launchAttemptId: Schema.String,
}) {}

export type PlanError =
  | PlanStale
  | PlanNotFound
  | PlanConflictError
  | PlanInvalid
  | PlanForbidden
  | OrchStoreError;

export type ReceiptProbe = "accepted" | "rejected" | "absent" | "store_error";

export type RecoverOutcome =
  | { readonly outcome: "noop" }
  | { readonly outcome: "live" }
  | { readonly outcome: "already_bound"; readonly threadId: string }
  | { readonly outcome: "bound"; readonly threadId: string; readonly taskId: string | null }
  | { readonly outcome: "released" }
  | { readonly outcome: "unknown"; readonly reason: string };

type RecoverClaimDetail =
  | { readonly outcome: "noop" }
  | { readonly outcome: "live" }
  | { readonly outcome: "already_bound"; readonly threadId: string }
  | {
      readonly outcome: "bound";
      readonly threadId: string;
      readonly taskId: string | null;
      readonly revision: number;
    }
  | { readonly outcome: "released"; readonly revision: number; readonly epoch: number }
  | { readonly outcome: "unknown"; readonly reason: string };

const FINDING_ON_DECISION_MSG =
  "Findings belong to work nodes. Link this finding to the decision with decision_add linkedFindingIds instead.";
const RUNNING_TO_BLOCKED_MSG =
  "A running node cannot be blocked. Cancel its thread and mark it failed, then block it.";
const BASE_UNKNOWN_MSG =
  "Base commit could not be proven; supply an explicit baseRef via plan_update_node {nodeId, baseRef} or plan_verify_lane {nodeId, baseRef}, or release and relaunch.";
const STALE_CLAIM_AGE_MS = 60_000;
const POLICY_JSON_MAX_CHARS = 60_000;
const SMALL_GIT_OUTPUT_BYTES = 64 * 1024;
const EMPTY_STAMP_COUNTS: ReadonlyMap<string, number> = new Map();
const EMPTY_AMEND_ATTEMPTS: ReadonlyMap<string, string> = new Map();
const isPlanThreadId = Schema.is(PlanThreadId);
const isReplayGated = Schema.is(PlanReplayGated);

const withSortedThreadLocks = <A, E, R>(
  store: OrchStore["Service"],
  threadIds: ReadonlyArray<string>,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> => {
  const unique = [...new Set(threadIds)].toSorted(compareUtf8);
  return unique.reduceRight((acc, id) => store.withThreadLock(id, acc), effect);
};

const withChildCommandLock = Effect.fn("OrchPlan.withChildCommandLock")(function* <A, E, R>(
  threadId: string | null,
  effect: Effect.Effect<A, E, R>,
) {
  if (threadId === null) return yield* effect;
  const executorOpt = yield* Effect.serviceOption(ThreadCommandExecutor.ThreadCommandExecutor);
  if (Option.isNone(executorOpt)) return yield* effect;
  return yield* executorOpt.value.withLock(ThreadId.make(threadId), effect);
});

const withSortedChildCommandLocks = <A, E, R>(
  threadIds: ReadonlyArray<string | null>,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> => {
  const unique = [...new Set(threadIds.filter((id): id is string => id !== null))].toSorted(
    compareUtf8,
  );
  return unique.reduceRight((acc, id) => withChildCommandLock(id, acc), effect);
};

const canDelegatePlanNode = (node: PlanNodeRow): boolean =>
  node.ownedFiles.length > 0 ||
  node.kind === "review" ||
  node.kind === "build" ||
  node.kind === "seam" ||
  (node.kind === "lane" && node.allowEmpty);

const reuseTargetOf = (node: PlanNodeRow): string | null =>
  node.reuseThreadId ??
  (node.dispatchCommandId?.startsWith(PLAN_REUSE_PREFIX) === true ? node.lastThreadId : null);

const runningHolderOf = (
  running: ReadonlyArray<PlanNodeRow>,
  threadId: string,
): PlanNodeRow | undefined =>
  running.find((n) => n.threadId === threadId || n.reuseThreadId === threadId);

const newestFirst = (a: PlanNodeRow, b: PlanNodeRow): number =>
  compareUtf8(b.finishedAt ?? b.updatedAt, a.finishedAt ?? a.updatedAt);

const pickReviewCandidate = (
  snap: PlanSnapshot,
  node: PlanNodeRow,
  reviewerThreadId: string | undefined,
): string | null => {
  if (reviewerThreadId !== undefined) return reviewerThreadId;
  if (node.lastThreadId !== null) return node.lastThreadId;
  if (node.reviewSlot === null) return null;
  const sibling = snap.nodes
    .filter(
      (other) =>
        other.nodeId !== node.nodeId &&
        other.reviewSlot === node.reviewSlot &&
        other.status !== "running" &&
        (other.threadId ?? other.lastThreadId) !== null,
    )
    .toSorted(newestFirst)[0];
  return sibling === undefined ? null : (sibling.threadId ?? sibling.lastThreadId);
};

const planReviewBusy = (input: {
  readonly running: ReadonlyArray<PlanNodeRow>;
  readonly reviewerThreadId: string | undefined;
}): string | null => {
  if (input.reviewerThreadId === undefined) return null;
  const holder = runningHolderOf(input.running, input.reviewerThreadId);
  if (holder === undefined) return null;
  return `reviewer ${linkOf(input.reviewerThreadId)} is busy on node ${holder.nodeId} of plan ${holder.planId}; finish or reset it first`;
};

const formatExclusiveHoldRefusal = (
  nodeId: string,
  hold: PlanExclusiveHold,
  holder: Pick<PlanNodeRow, "nodeId" | "threadId">,
): string => {
  const holderThreadPart = holder.threadId === null ? "" : ` (thread ${linkOf(holder.threadId)})`;
  return `Node "${nodeId}" waits on ${exclusiveHoldText(hold)} held by running node "${holder.nodeId}"${holderThreadPart}; finish or reset it first.`;
};

const formatWithheldRefusal = (
  withheld: WithheldNode,
  nodes: ReadonlyArray<PlanNodeRow>,
): string => {
  if (withheld.reason === "files" || withheld.key === undefined) {
    return `Node "${withheld.nodeId}" overlaps with running node "${withheld.runningNodeId}".`;
  }
  const holder = nodes.find((n) => n.nodeId === withheld.runningNodeId);
  return formatExclusiveHoldRefusal(
    withheld.nodeId,
    { kind: withheld.reason, key: withheld.key },
    holder ?? { nodeId: withheld.runningNodeId, threadId: null },
  );
};

const sqlCauseMessage = (error: OrchStoreError): string | null => {
  if (!isSqlError(error.cause)) return null;
  const raw = error.cause.reason.cause;
  if (raw instanceof Error) return raw.message;
  return raw === undefined ? null : String(raw);
};

const delegateResourceRefusal = Effect.fn("OrchPlan.delegateResourceRefusal")(function* (
  store: OrchStore["Service"],
  rootThreadId: string,
  node: PlanNodeRow,
) {
  if (node.exclusiveResource === null) return null;
  const holder = yield* store.resourceHolder(rootThreadId, node.exclusiveResource);
  if (holder?.kind !== "delegate") return null;
  const by =
    holder.threadId === null
      ? "another delegation that is still starting"
      : `delegation ${linkOf(holder.threadId)}`;
  return `Node "${node.nodeId}" waits on ${exclusiveHoldText({ kind: "resource", key: node.exclusiveResource })} held by ${by}; wait for it to finish first.`;
});

const claimNodeChecked = (
  store: OrchStore["Service"],
  plan: Pick<PlanRow, "planId" | "rootThreadId">,
  node: PlanNodeRow,
  snapNodes: ReadonlyArray<PlanNodeRow>,
  input: Parameters<OrchStore["Service"]["plans"]["claimNode"]>[2],
) =>
  store.plans.claimNode(plan.planId, node.nodeId, input).pipe(
    Effect.tap((claimed) =>
      claimed !== null
        ? Effect.void
        : delegateResourceRefusal(store, plan.rootThreadId, node).pipe(
            Effect.flatMap((refusal) => (refusal === null ? Effect.void : failInvalid(refusal))),
          ),
    ),
    Effect.catchTags({
      OrchStoreError: Effect.fnUntraced(function* (error) {
        if (!isSqlError(error.cause) || error.cause.reason._tag !== "UniqueViolation") {
          return yield* error;
        }
        const constraint = error.cause.reason.constraint ?? sqlCauseMessage(error) ?? "";
        const isResource =
          constraint.includes("exclusive_resource") ||
          constraint.includes("fork_orch_plan_nodes_running_resource");
        const isSlot =
          constraint.includes("review_slot") ||
          constraint.includes("fork_orch_plan_nodes_running_slot");
        if (!isResource && !isSlot) return yield* error;
        let held = findExclusiveHolder(snapNodes, node);
        if (held === null) {
          const running = yield* store.plans
            .listRunningNodes(plan.planId)
            .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<PlanNodeRow>));
          held = findExclusiveHolder(running, node);
        }
        if (held !== null) {
          return yield* failInvalid(
            formatExclusiveHoldRefusal(node.nodeId, held.hold, held.holder),
          );
        }
        const hold: PlanExclusiveHold | null =
          isResource && node.exclusiveResource !== null
            ? { kind: "resource", key: node.exclusiveResource }
            : isSlot && node.reviewSlot !== null
              ? { kind: "slot", key: node.reviewSlot }
              : null;
        return yield* hold === null
          ? Effect.fail(error)
          : failInvalid(
              `Node "${node.nodeId}" waits on ${exclusiveHoldText(hold)} held by another running node; finish or reset it first.`,
            );
      }),
    }),
  );

const reuseMessage = (input: {
  readonly planId: string;
  readonly node: PlanNodeRow;
  readonly snap: PlanSnapshot;
  readonly brief: string;
  readonly task: string;
  readonly threadId: string;
  readonly round: number;
  readonly head: string | null;
}): string => {
  const { node } = input;
  if (input.threadId === node.lastThreadId) {
    return `${planRecheckHeader({
      planId: input.planId,
      nodeId: node.nodeId,
      round: input.round,
      head: input.head,
      previousHead: node.lastHead,
    })}\n\n${input.task}`;
  }
  const from = input.snap.nodes
    .filter(
      (other) =>
        other.nodeId !== node.nodeId &&
        (other.threadId === input.threadId || other.lastThreadId === input.threadId),
    )
    .toSorted(newestFirst)[0];
  const header = planCrossNodeHeader({
    planId: input.planId,
    nodeId: node.nodeId,
    slot: node.reviewSlot,
    fromNodeId: from?.nodeId ?? null,
  });
  return `${header}\n\n${input.brief}\n\n${input.task}`;
};

const reservedNodeThreadIdBytes = (node: PlanNodeRow): number => {
  if (node.threadId !== null) return node.threadId.length;
  if (node.status === "running" && node.reuseThreadId !== null) {
    return node.reuseThreadId.length;
  }
  if (node.status === "running" && node.dispatchCommandId?.startsWith(PLAN_REUSE_PREFIX) === true) {
    return node.lastThreadId?.length ?? 0;
  }
  if (node.status === "running" && node.dispatchCommandId !== null) {
    return derive.delegatedTaskThread({ commandId: CommandId.make(node.dispatchCommandId) }).length;
  }
  return 0;
};

const planNodeThreadIdBytesExcluding = (
  nodes: ReadonlyArray<PlanNodeRow>,
  excludeNodeId: string,
): number =>
  nodes.reduce(
    (sum, item) => (item.nodeId === excludeNodeId ? sum : sum + reservedNodeThreadIdBytes(item)),
    0,
  );

/** Runs inside `store.transaction`, which admits no services, so the store is passed in. */
const ensureCapacity = (store: OrchStore["Service"], snap: PlanSnapshot, need: LiveCapacityNeed) =>
  ensureLiveCapacity(snap, need).pipe(Effect.provideService(OrchStore, store));

const projectedEdgeCount = (
  edges: ReadonlyArray<PlanEdgeRow>,
  ops: ReadonlyArray<NormalizedOp>,
  aliases: ReadonlyMap<string, string>,
): number => {
  const depsByNode = new Map<string, Set<string>>();
  for (const edge of edges) {
    const deps = depsByNode.get(edge.nodeId) ?? new Set<string>();
    deps.add(edge.dependsOn);
    depsByNode.set(edge.nodeId, deps);
  }
  const setDeps = (nodeId: string, deps: ReadonlyArray<string>) =>
    depsByNode.set(
      nodeId,
      new Set(deps.map((dep) => aliases.get(dep) ?? dep).filter((dep) => dep !== nodeId)),
    );
  for (const op of ops) {
    if (op.op === "add") setDeps(op.node.nodeId, op.node.dependsOn);
    else if (op.op === "update") {
      if (op.patch.dependsOn !== undefined) setDeps(op.nodeId, op.patch.dependsOn);
    } else {
      depsByNode.delete(op.nodeId);
      for (const deps of depsByNode.values()) deps.delete(op.nodeId);
    }
  }
  let count = 0;
  for (const deps of depsByNode.values()) count += deps.size;
  return count;
};

/** Net live growth of a shape batch, so restating existing dependencies never forces compaction. */
const shapeGrowth = (
  snap: PlanSnapshot,
  ops: ReadonlyArray<NormalizedOp>,
  aliases: ReadonlyMap<string, string>,
): LiveCapacityNeed => {
  const adds = ops.filter((op) => op.op === "add").length;
  const removes = ops.filter((op) => op.op === "remove").length;
  return {
    addedNodes: Math.max(0, adds - removes),
    addedEdges: Math.max(0, projectedEdgeCount(snap.edges, ops, aliases) - snap.edges.length),
  };
};

/** Landed producers for the snapshot plus the interfaces proposed nodes reference, in one O(proposed) read. */
const landedProducersFor = Effect.fn("OrchPlan.landedProducersFor")(function* (
  store: OrchStore["Service"],
  snap: PlanSnapshot,
  ops: ReadonlyArray<NormalizedOp>,
) {
  if (snap.compactedCount === 0) return snap.landedProducers;
  const missing = new Set<string>();
  for (const op of ops) {
    const refs = op.op === "add" ? op.node : op.op === "update" ? op.patch : null;
    for (const iface of [...(refs?.produces ?? []), ...(refs?.consumes ?? [])]) {
      if (!snap.landedProducers.has(iface)) missing.add(iface);
    }
  }
  if (missing.size === 0) return snap.landedProducers;
  const fetched = yield* store.plans.listLandedProducers(snap.plan.planId, [...missing]);
  return fetched.size === 0 ? snap.landedProducers : new Map([...snap.landedProducers, ...fetched]);
});

const PLAN_VIEW_BUDGET_MSG =
  "Plan view exceeds the 4 MiB wire budget; shorten specs/notes or compact completed nodes.";

const planViewBytes = (view: PlanView): number => Buffer.byteLength(JSON.stringify(view), "utf8");

/** Caller holds the plan lock and transaction; compacts done nodes (except `keep`) when the view would overflow the wire budget. */
export const enforcePlanViewByteBudget = Effect.fn("OrchPlan.enforcePlanViewByteBudget")(function* (
  store: OrchStore["Service"],
  snap: PlanSnapshot,
  keep: ReadonlyArray<string> = [],
) {
  const view = buildPlanView(snap);
  if (planViewBytes(view) <= PLAN_VIEW_MAX_BYTES) {
    return { snap, view, warning: undefined as string | undefined };
  }
  const kept = new Set(keep);
  const keepsDone = snap.nodes.some((n) => n.status === "done" && kept.has(n.nodeId));
  // An explicit list must name only eligible nodes; done decisions qualify only once progressed.
  const compactable = snap.nodes.filter(
    (n) =>
      n.status === "done" &&
      n.kind !== "milestone" &&
      !(keepsDone && (n.kind === "decision" || kept.has(n.nodeId))),
  );
  if (compactable.length === 0) return yield* failInvalid(PLAN_VIEW_BUDGET_MSG);
  const compacted = yield* store.plans.compactDone(
    snap.plan.planId,
    keepsDone ? { nodeIds: compactable.map((n) => n.nodeId) } : {},
  );
  if (compacted.compactedIds.length === 0) return yield* failInvalid(PLAN_VIEW_BUDGET_MSG);
  const fresh = (yield* store.plans.getSnapshot(snap.plan.planId))!;
  const freshView = buildPlanView(fresh);
  if (planViewBytes(freshView) > PLAN_VIEW_MAX_BYTES) {
    return yield* failInvalid(PLAN_VIEW_BUDGET_MSG);
  }
  return {
    snap: fresh,
    view: freshView,
    warning: `Compacted ${compacted.compactedIds.length} done nodes into ${compacted.milestone?.nodeId ?? "the milestone"} to stay within the 4 MiB plan view budget.`,
  };
});

const joinWarnings = (...warnings: ReadonlyArray<string | undefined>): string | undefined => {
  const present = warnings.filter((w): w is string => w !== undefined);
  return present.length === 0 ? undefined : present.join(" ");
};

/** Caller holds the plan lock and transaction; compacts done nodes when a bind would overflow the budget. */
const ensureThreadIdBudget = Effect.fn("OrchPlan.ensureThreadIdBudget")(function* (
  store: OrchStore["Service"],
  snap: PlanSnapshot,
  nodeId: string,
  addedBytes: number,
) {
  const total = planNodeThreadIdBytesExcluding(snap.nodes, nodeId) + addedBytes;
  if (total <= PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal) return { snap, total };
  // Reservations include dispatch-derived ids ensureLiveCapacity cannot see, so request the full total.
  const capacity = yield* ensureCapacity(store, snap, { addedThreadIdBytes: total });
  return {
    snap: capacity.snap,
    total: planNodeThreadIdBytesExcluding(capacity.snap.nodes, nodeId) + addedBytes,
  };
});

// Mutated strictly under `store.withPlanLock(rootThreadId)`.
const inFlightLaunches = new Map<string, number>();
const planThreads = new Map<string, string>();

const clearInFlightLaunch = (attemptId: string, dispatchEpoch: number): void => {
  if (inFlightLaunches.get(attemptId) === dispatchEpoch) {
    inFlightLaunches.delete(attemptId);
  }
};

export const resetPlanRuntimeForTests = (): void => {
  inFlightLaunches.clear();
  planThreads.clear();
};

export const planDelegateNamespace = (planId: string, nodeId: string): string =>
  `fork-plan:${planId}:${nodeId}`;

const publishPlan = (rootThreadId: string): void => {
  Bus.publish({ type: "ops", rootThreadId, sections: ["plan"] });
};

export const publishPlanAndDecisions = (rootThreadId: string): void => {
  Bus.publish({ type: "ops", rootThreadId, sections: ["plan"] });
  Bus.publish({ type: "ops", rootThreadId, sections: ["holds", "summary"] });
  Bus.publish({ type: "summary", rootThreadId });
};

export const clearPlanThreadsForRoot = (rootThreadId: string): void => {
  for (const [threadId, root] of planThreads) {
    if (root === rootThreadId) planThreads.delete(threadId);
  }
};

const newPlanId = Effect.sync(() => `plan_${SecureRandom.uuidV4Unsafe().replaceAll("-", "")}`);
const newAttemptId = Effect.sync(() => `la_${SecureRandom.uuidV4Unsafe().replaceAll("-", "")}`);

export const failStale = (
  message: string,
  extra?: { readonly currentPlanId?: string | null; readonly currentRevision?: number },
) =>
  Effect.fail(
    new PlanStale({
      message,
      ...(extra?.currentPlanId !== undefined ? { currentPlanId: extra.currentPlanId } : {}),
      ...(extra?.currentRevision !== undefined ? { currentRevision: extra.currentRevision } : {}),
    }),
  );
export const planUnreviewedText = (plan: PlanRow): string => {
  const head = `Plan ${plan.planId} is not approved`;
  if (plan.reviewState === "in_review") {
    const reviewer =
      plan.reviewerThreadId === null ? "a spec-reviewer" : linkOf(plan.reviewerThreadId);
    return `${head}: it is in review by ${reviewer}. Wait for the verdict.`;
  }
  if (plan.reviewState !== "unreviewed") {
    return `${head} at structural revision ${plan.structuralRevision}. Request a new review.`;
  }
  const why =
    plan.reviewReason === "rejected"
      ? ` Its reviewer rejected it: ${plan.reviewNote ?? "no note"}`
      : plan.reviewReason === "changed"
        ? ` ${plan.reviewNote ?? "It changed after review."}`
        : plan.reviewReason === "revoked"
          ? " The owner revoked its approval."
          : "";
  return `${head}.${why} Delegate a spec-reviewer (t3_orch_delegate role "spec-reviewer"), assign it with t3_orch_plan plan_request_review, and launch work after it approves; the owner can also approve the plan in the Ops dock.`;
};

const nodeUnreviewedText = (plan: PlanRow, node: Pick<PlanNodeRow, "nodeId">): string =>
  plan.reviewState === "unreviewed" && plan.reviewReason === "changed"
    ? `Node "${node.nodeId}" changed after review; request a review (other approved nodes stay launchable).`
    : `Node "${node.nodeId}" is not approved yet. ${planUnreviewedText(plan)}`;

/** Exempt kinds and nodes untouched since the last approval launch; other nodes wait for review. */
const requireNodeApproved = (
  node: Pick<PlanNodeRow, "nodeId" | "kind" | "reviewPending">,
  plan: PlanRow,
): Effect.Effect<void, PlanForbidden> =>
  isNodeApproved(node) ? Effect.void : failForbidden(nodeUnreviewedText(plan, node));

export const failConflict = (
  reason: PlanConflictReason,
  message: string,
  extra?: {
    readonly affected?: ReadonlyArray<string>;
    readonly prerequisites?: ReadonlyArray<DecisionPrerequisite>;
  },
) =>
  Effect.fail(
    new PlanConflictError({
      reason,
      message,
      ...(extra?.affected !== undefined ? { affected: [...extra.affected] } : {}),
      ...(extra?.prerequisites !== undefined ? { prerequisites: [...extra.prerequisites] } : {}),
    }),
  );

export const truncateCodeUnits = (text: string, maxChars: number): string => {
  if (text.length <= maxChars) return text;
  if (maxChars <= 0) return "";
  let end = maxChars;
  const last = text.charCodeAt(end - 1);
  if (last >= 0xd800 && last <= 0xdbff) end -= 1;
  return text.slice(0, end);
};

const validatePolicyInput = (policy: Policy): Effect.Effect<Policy, PlanInvalid> => {
  if (policy.rules.length > PLAN_LIMITS.maxPolicyRules) {
    return failInvalid(`Policy allows at most ${PLAN_LIMITS.maxPolicyRules} rules.`);
  }
  const seenIds = new Set<string>();
  const normalizedRules: Array<Policy["rules"][number]> = [];
  for (const rule of policy.rules) {
    if (seenIds.has(rule.id)) {
      return failInvalid(`Duplicate policy rule id "${rule.id}".`);
    }
    seenIds.add(rule.id);
    const regexCheck = validatePolicyRegex(rule.pattern, rule.flags);
    if (!regexCheck.ok) {
      return failInvalid(`Policy rule "${rule.id}" pattern invalid: ${regexCheck.message}`);
    }
    let pathGlob: string | undefined;
    if (rule.pathGlob !== undefined) {
      const parsedGlob = parseOwnedPattern(rule.pathGlob);
      if (!parsedGlob.ok) {
        return failInvalid(`Policy rule "${rule.id}" pathGlob invalid: ${parsedGlob.reason}.`);
      }
      pathGlob = parsedGlob.pattern.canonical;
    }
    normalizedRules.push({
      id: rule.id,
      description: rule.description,
      pattern: rule.pattern,
      ...(rule.flags === undefined ? {} : { flags: rule.flags }),
      ...(pathGlob === undefined ? {} : { pathGlob }),
      scope: rule.scope,
    });
  }
  const builtins = [...new Set(policy.builtins)].toSorted(compareUtf8);
  const normalized: Policy = { rules: normalizedRules, builtins };
  if (JSON.stringify(normalized).length > POLICY_JSON_MAX_CHARS) {
    return failInvalid(`Serialized policy exceeds ${POLICY_JSON_MAX_CHARS} characters.`);
  }
  return Effect.succeed(normalized);
};

const rebindHint = (nodeId: string, workspacePath: string | null): string =>
  `Re-bind its child thread with plan_update_node { nodeId: "${nodeId}", status: "running", threadId${workspacePath === null ? ", baseRef" : ""} }`;

export const requireLiveRootAndPlan = Effect.fn("OrchPlan.requireLiveRootAndPlan")(function* (
  store: OrchStore["Service"],
  rootThreadId: string,
  expectedPlanId?: string,
) {
  const mode = yield* store.getMode(rootThreadId);
  if (mode === null || mode.deletedAt !== null) {
    return yield* failStale("Orchestration root no longer exists.", { currentPlanId: null });
  }
  const active = yield* store.plans.getActive(rootThreadId);
  if (expectedPlanId !== undefined) {
    if (active === null || active.planId !== expectedPlanId) {
      return yield* failStale("Plan is no longer active.", {
        currentPlanId: active?.planId ?? null,
      });
    }
    return { mode, plan: active };
  }
  if (active === null) {
    return yield* failNotFound("No active plan for this orchestration tree.");
  }
  return { mode, plan: active };
});

export const transitiveDependents = (
  nodeId: string,
  edges: ReadonlyArray<PlanEdgeRow>,
): ReadonlySet<string> => {
  const reverse = new Map<string, Array<string>>();
  for (const edge of edges) {
    const list = reverse.get(edge.dependsOn) ?? [];
    list.push(edge.nodeId);
    reverse.set(edge.dependsOn, list);
  }
  const visited = new Set<string>();
  const stack = [...(reverse.get(nodeId) ?? [])];
  while (stack.length > 0) {
    const next = stack.pop()!;
    if (visited.has(next)) continue;
    visited.add(next);
    for (const dep of reverse.get(next) ?? []) {
      if (!visited.has(dep)) stack.push(dep);
    }
  }
  return visited;
};

const isChildQuiescent = Effect.fn("OrchPlan.isChildQuiescent")(function* (threadId: string) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const result = yield* threads.getThreadShell(ThreadId.make(threadId)).pipe(Effect.result);
  if (result._tag === "Failure") {
    return {
      quiescent: false,
      worktreePath: null as string | null,
      reason: "shell_unreadable" as const,
    };
  }
  const shell = result.success;
  if (shell === null || shell.deletedAt !== null) {
    return { quiescent: true, worktreePath: null as string | null, reason: null };
  }
  const quiescent = shell.activeRunId === null && (shell.pendingBackgroundTasks?.length ?? 0) === 0;
  return {
    quiescent,
    worktreePath: shell.worktreePath ?? null,
    reason: quiescent ? null : ("still_running" as const),
  };
});

const resolveRealpathOrSelf = Effect.fn("OrchPlan.resolveRealpathOrSelf")(function* (
  targetPath: string,
) {
  const fsOpt = yield* Effect.serviceOption(FileSystem.FileSystem);
  if (Option.isNone(fsOpt)) return targetPath;
  return yield* fsOpt.value.realPath(targetPath).pipe(Effect.orElseSucceed(() => targetPath));
});

const collectExcludedCheckouts = Effect.fn("OrchPlan.collectExcludedCheckouts")(function* (
  store: OrchStore["Service"],
  rootThreadId: string,
  planId: string,
  excludeNodeId: string,
) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const projects = yield* Effect.serviceOption(ProjectService.ProjectService);
  const excluded: Array<string> = [];
  const rootShellRes = yield* threads
    .getThreadShell(ThreadId.make(rootThreadId))
    .pipe(Effect.result);
  if (
    rootShellRes._tag === "Failure" ||
    rootShellRes.success === null ||
    rootShellRes.success.deletedAt !== null
  ) {
    return { ok: false as const, reason: "root_shell_unavailable" as const };
  }
  const rootShell = rootShellRes.success;
  if (rootShell.worktreePath !== null) excluded.push(rootShell.worktreePath);
  if (Option.isSome(projects)) {
    const projectRes = yield* projects.value.getById(rootShell.projectId).pipe(Effect.result);
    if (projectRes._tag === "Failure" || Option.isNone(projectRes.success)) {
      return { ok: false as const, reason: "project_unavailable" as const };
    }
    excluded.push(projectRes.success.value.workspaceRoot);
  }
  const runningNodes = yield* store.plans.listRunningNodes(planId);
  for (const node of runningNodes) {
    if (node.nodeId === excludeNodeId || node.worktreePath === null) continue;
    excluded.push(node.worktreePath);
  }
  return { ok: true as const, excluded: excluded as ReadonlyArray<string> };
});

const isCheckoutIsolated = Effect.fn("OrchPlan.isCheckoutIsolated")(function* (
  candidatePath: string,
  excludedPaths: ReadonlyArray<string>,
) {
  const candidateReal = yield* resolveRealpathOrSelf(candidatePath);
  for (const excluded of excludedPaths) {
    const excludedReal = yield* resolveRealpathOrSelf(excluded);
    if (excludedReal === candidateReal) return { isolated: false, realPath: candidateReal };
  }
  return { isolated: true, realPath: candidateReal };
});

const resolveIsolatedWorktree = Effect.fn("OrchPlan.resolveIsolatedWorktree")(function* (
  store: OrchStore["Service"],
  rootThreadId: string,
  planId: string,
  nodeId: string,
  rawWorktreePath: string | null,
  isFileOwning: boolean,
) {
  if (rawWorktreePath === null) return null;
  if (!isFileOwning) return yield* resolveRealpathOrSelf(rawWorktreePath);
  const excludedRes = yield* collectExcludedCheckouts(store, rootThreadId, planId, nodeId);
  if (!excludedRes.ok) return null;
  const iso = yield* isCheckoutIsolated(rawWorktreePath, excludedRes.excluded);
  return iso.isolated ? iso.realPath : null;
});

const hasConflictingRunningWorktree = Effect.fn("OrchPlan.hasConflictingRunningWorktree")(
  function* (store: OrchStore["Service"], planId: string, nodeId: string, realWorktree: string) {
    const runningNodes = yield* store.plans.listRunningNodes(planId);
    return runningNodes.some(
      (other) => other.nodeId !== nodeId && other.worktreePath === realWorktree,
    );
  },
);

const resolveRootCwd = Effect.fn("OrchPlan.resolveRootCwd")(function* (rootThreadId: string) {
  const threadsOpt = yield* Effect.serviceOption(ThreadManagementService.ThreadManagementService);
  if (Option.isNone(threadsOpt)) {
    return yield* failInvalid("Root thread checkout could not be resolved.");
  }
  const projects = yield* Effect.serviceOption(ProjectService.ProjectService);
  const rootShell = yield* threadsOpt.value
    .getThreadShell(ThreadId.make(rootThreadId))
    .pipe(Effect.orElseSucceed(() => null));
  if (rootShell === null) {
    return yield* failInvalid("Root thread checkout could not be resolved.");
  }
  let cwd = rootShell.worktreePath;
  if (cwd === null && Option.isSome(projects)) {
    const project = yield* projects.value.getById(rootShell.projectId).pipe(
      Effect.map(Option.getOrUndefined),
      Effect.orElseSucceed(() => undefined),
    );
    cwd = project?.workspaceRoot ?? null;
  }
  return cwd;
});

const verifyAttestedSha = Effect.fn("OrchPlan.verifyAttestedSha")(function* (
  rootThreadId: string,
  sha: string,
  workspacePath: string | null = null,
) {
  const vcsOpt = yield* Effect.serviceOption(VcsProcess.VcsProcess);
  if (Option.isNone(vcsOpt)) {
    return yield* failInvalid("workspace_invalid: git is unavailable here.");
  }
  const cwd = workspacePath ?? (yield* resolveRootCwd(rootThreadId));
  if (cwd === null) {
    return yield* failInvalid("workspace_invalid: attestedSha needs a git repository checkout.");
  }
  const res = yield* runRawGit({
    operation: "OrchPlan.verifyAttestedSha",
    cwd,
    args: [
      "--no-optional-locks",
      "rev-parse",
      "--verify",
      "--quiet",
      "--end-of-options",
      `${sha}^{commit}`,
    ],
    maxOutputBytes: SMALL_GIT_OUTPUT_BYTES,
  }).pipe(
    Effect.provideService(VcsProcess.VcsProcess, vcsOpt.value),
    Effect.orElseSucceed(() => null),
  );
  if (res === null) {
    return yield* failInvalid("workspace_invalid: the root checkout is not a git repository.");
  }
  const resolved = res.exitCode === 0 ? res.stdout.toString("ascii").trim().toLowerCase() : "";
  if (!PLAN_COMMIT_SHA_PATTERN.test(resolved)) {
    return yield* failInvalid(
      `attestedSha "${sha}" is ambiguous or not a commit; pass more characters.`,
    );
  }
  return resolved;
});

const resolveRootHead = Effect.fn("OrchPlan.resolveRootHead")(function* (rootThreadId: string) {
  const cwd = yield* resolveRootCwd(rootThreadId);
  if (cwd === null) {
    return yield* failInvalid("File-owning plan nodes require a git repository checkout.");
  }
  return yield* resolveHeadAt(cwd);
});

const resolveHeadAt = Effect.fn("OrchPlan.resolveHeadAt")(function* (cwd: string) {
  const vcsOpt = yield* Effect.serviceOption(VcsProcess.VcsProcess);
  if (Option.isNone(vcsOpt)) {
    return yield* failInvalid("git is unavailable here");
  }
  const headRes = yield* runRawGit({
    operation: "OrchPlan.resolveRootHead",
    cwd,
    args: ["rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"],
    maxOutputBytes: SMALL_GIT_OUTPUT_BYTES,
  }).pipe(
    Effect.provideService(VcsProcess.VcsProcess, vcsOpt.value),
    Effect.orElseSucceed(() => null),
  );
  if (headRes === null || headRes.exitCode !== 0) {
    return yield* failInvalid("File-owning plan nodes require a git repository with a valid HEAD.");
  }
  const head = headRes.stdout.toString("ascii").trim();
  if (!PLAN_COMMIT_SHA_PATTERN.test(head)) {
    return yield* failInvalid("Resolved root HEAD is not a valid commit OID.");
  }
  return head;
});

const resolveBaseRefWithServices = Effect.fn("OrchPlan.resolveBaseRefWithServices")(function* (
  worktreePath: string,
  baseRef: string,
) {
  const vcsOpt = yield* Effect.serviceOption(VcsProcess.VcsProcess);
  const fsOpt = yield* Effect.serviceOption(FileSystem.FileSystem);
  if (Option.isNone(vcsOpt) || Option.isNone(fsOpt)) {
    return yield* failInvalid("git is unavailable here");
  }
  const resolved = yield* resolveExplicitBaseRef(worktreePath, baseRef).pipe(
    Effect.provideService(VcsProcess.VcsProcess, vcsOpt.value),
    Effect.provideService(FileSystem.FileSystem, fsOpt.value),
  );
  if (!resolved.ok) return yield* failInvalid(resolved.detail);
  return resolved;
});

const sharedWorkspaceOf = (plan: PlanRow): AuthorizedWorkspace | null =>
  plan.workspacePath === null
    ? null
    : { path: plan.workspacePath, commonDir: plan.workspaceCommonDir ?? "" };

const authorizeWorkspaceResult = Effect.fn("OrchPlan.authorizeWorkspaceResult")(function* (
  rootThreadId: string,
  path: string,
  expected: AuthorizedWorkspace | null,
): Effect.fn.Return<WorkspaceAuthResult> {
  const git = yield* Effect.serviceOption(GitVcsDriver.GitVcsDriver);
  const fsOpt = yield* Effect.serviceOption(FileSystem.FileSystem);
  const threads = yield* Effect.serviceOption(ThreadManagementService.ThreadManagementService);
  const projects = yield* Effect.serviceOption(ProjectService.ProjectService);
  if (Option.isNone(git) || Option.isNone(fsOpt) || Option.isNone(threads)) {
    return { ok: false, detail: "git is unavailable here" };
  }
  if (Option.isNone(projects)) return { ok: false, detail: "the project is unavailable" };
  return yield* authorizePlanWorkspace(rootThreadId, path, expected).pipe(
    Effect.provideService(GitVcsDriver.GitVcsDriver, git.value),
    Effect.provideService(FileSystem.FileSystem, fsOpt.value),
    Effect.provideService(ThreadManagementService.ThreadManagementService, threads.value),
    Effect.provideService(ProjectService.ProjectService, projects.value),
  );
});

const requireSharedWorkspace = Effect.fn("OrchPlan.requireSharedWorkspace")(function* (
  rootThreadId: string,
  plan: PlanRow,
) {
  const expected = sharedWorkspaceOf(plan);
  if (expected === null) return yield* failInvalid("The plan has no shared workspace.");
  const result = yield* authorizeWorkspaceResult(rootThreadId, expected.path, expected);
  if (!result.ok) return yield* failInvalid(`workspace_invalid: ${result.detail}`);
  return result.workspace;
});

/** The checkout a thread works in: its worktree, else the project's own checkout. */
const effectiveCheckoutOf = Effect.fn("OrchPlan.effectiveCheckoutOf")(function* (
  shell: { readonly worktreePath: string | null; readonly projectId: ProjectId | null } | null,
) {
  if (shell === null) return null;
  const projectId = shell.projectId;
  const checkout =
    shell.worktreePath ??
    (yield* Effect.serviceOption(ProjectService.ProjectService).pipe(
      Effect.flatMap((projects) =>
        Option.isNone(projects) || projectId === null
          ? Effect.succeed(null)
          : projects.value.getById(projectId).pipe(
              Effect.map((project) => Option.getOrNull(project)?.workspaceRoot ?? null),
              Effect.orElseSucceed(() => null),
            ),
      ),
    ));
  return checkout === null ? null : yield* resolveRealpathOrSelf(checkout);
});

const takeBaseTree = Effect.fn("OrchPlan.takeBaseTree")(function* (workspace: string) {
  const vcsOpt = yield* Effect.serviceOption(VcsProcess.VcsProcess);
  const fsOpt = yield* Effect.serviceOption(FileSystem.FileSystem);
  if (Option.isNone(vcsOpt) || Option.isNone(fsOpt)) {
    return yield* failInvalid("workspace_invalid: git is unavailable here.");
  }
  const snap = yield* snapshotTree(workspace).pipe(
    Effect.provideService(VcsProcess.VcsProcess, vcsOpt.value),
    Effect.provideService(FileSystem.FileSystem, fsOpt.value),
  );
  if (!snap.ok) return yield* failInvalid(`${snap.code}: ${snap.detail}`);
  return snap.tree;
});

/** Where a child may bind: the plan workspace in shared mode, an isolated worktree otherwise. */
const resolveBindWorktree = Effect.fn("OrchPlan.resolveBindWorktree")(function* (
  store: OrchStore["Service"],
  rootThreadId: string,
  planId: string,
  nodeId: string,
  shell: { readonly worktreePath: string | null; readonly projectId: ProjectId | null } | null,
  isFileOwning: boolean,
) {
  const plan = yield* store.plans.get(planId);
  const expected = plan === null ? null : sharedWorkspaceOf(plan);
  if (expected === null) {
    const worktree = yield* resolveIsolatedWorktree(
      store,
      rootThreadId,
      planId,
      nodeId,
      shell?.worktreePath ?? null,
      isFileOwning,
    );
    return { worktree, shared: false };
  }
  const auth = yield* authorizeWorkspaceResult(rootThreadId, expected.path, expected);
  if (!auth.ok) return { worktree: null, shared: true };
  const checkout = yield* effectiveCheckoutOf(shell);
  return { worktree: checkout === auth.workspace.path ? auth.workspace.path : null, shared: true };
});

export const probeReceipt = Effect.fn("OrchPlan.probeReceipt")(function* (
  commandId: string,
): Effect.fn.Return<ReceiptProbe> {
  const receipts = yield* Effect.serviceOption(CommandReceiptStore.CommandReceiptStoreV2);
  if (Option.isNone(receipts)) return "store_error";
  const result = yield* receipts.value
    .getByCommandId(CommandId.make(commandId))
    .pipe(Effect.result);
  if (result._tag === "Failure") return "store_error";
  if (Option.isNone(result.success)) return "absent";
  return result.success.value.status;
});

const resolveActiveCommandId = Effect.fn("OrchPlan.resolveActiveCommandId")(function* (
  store: OrchStore["Service"],
  planId: string,
  nodeId: string,
  launchAttemptId: string,
  dispatchCommandId: string,
) {
  const sendIds = dispatchCommandId.startsWith(PLAN_REUSE_PREFIX)
    ? planReuseSendIds(planId, nodeId, launchAttemptId)
    : null;
  const route = sendIds === null ? yield* store.getRoute(dispatchCommandId) : null;
  const activeCommandId = sendIds?.commandId ?? route?.activeCommandId ?? dispatchCommandId;
  return { sendIds, route, activeCommandId };
});

/** The ids `sendToThread` derives for a plan re-check; mirrors stableCommandId and stableOperationMessageId in OrchestratorMcpService. */
export const planReuseSendIds = (planId: string, nodeId: string, attemptId: string) => {
  const tail = `${encodeURIComponent(planDelegateNamespace(planId, nodeId))}:thread-send:${encodeURIComponent(`plan:${planId}:${nodeId}:${attemptId}`)}`;
  return { commandId: `command:mcp:${tail}`, messageId: `message:mcp:${tail}` };
};

const resolveSentRecheck = Effect.fn("OrchPlan.resolveSentRecheck")(function* (
  threadId: string,
  messageId: string,
) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const records = yield* threads
    .getThreadRecords(ThreadId.make(threadId), ["runs", "messages"], {
      messageIds: [MessageId.make(messageId)],
    })
    .pipe(Effect.orElseSucceed(() => null));
  const message = records?.messages.find((candidate) => candidate.id === messageId);
  const run =
    message?.runId == null
      ? undefined
      : records?.runs.find((candidate) => candidate.id === message.runId);
  return run === undefined
    ? null
    : { threadId, taskId: (run.delegatedTaskId ?? null) as string | null };
});

const resolveChildForAcceptedCommand = Effect.fn("OrchPlan.resolveChildForAcceptedCommand")(
  function* (store: OrchStore["Service"], rootThreadId: string, activeCommandId: string) {
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const taskId = derive.delegatedTaskNode({ commandId: CommandId.make(activeCommandId) });
    const records = yield* threads
      .getThreadRecords(ThreadId.make(rootThreadId), ["subagents"], { subagentIds: [taskId] })
      .pipe(Effect.orElseSucceed(() => null));
    const subagent = records?.subagents?.find(
      (candidate) => candidate.id === taskId && candidate.origin === "app_owned",
    );
    if (subagent?.childThreadId != null) {
      return { threadId: subagent.childThreadId, taskId };
    }
    const member = yield* store.memberByTask(taskId).pipe(Effect.orElseSucceed(() => null));
    if (member !== null) {
      return { threadId: member.threadId, taskId };
    }
    return null;
  },
);

const pinPlanNodeWorktree = Effect.fn("OrchPlan.pinPlanNodeWorktree")(function* (input: {
  readonly rootThreadId: string;
  readonly planId: string;
  readonly nodeId: string;
  readonly launchAttemptId: string;
  readonly threadId: string;
  readonly worktreePathHint?: string | null | undefined;
}) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const prelimNode = yield* store.plans.getNode(input.planId, input.nodeId);
  if (
    prelimNode === null ||
    prelimNode.status !== "running" ||
    prelimNode.launchAttemptId !== input.launchAttemptId ||
    prelimNode.threadId !== input.threadId
  ) {
    return false;
  }
  const isFileOwning = prelimNode.ownedFiles.length > 0;
  const liveShell = yield* threads
    .getThreadShell(ThreadId.make(input.threadId))
    .pipe(Effect.orElseSucceed(() => null));
  const shell = {
    worktreePath: input.worktreePathHint ?? liveShell?.worktreePath ?? null,
    projectId: liveShell?.projectId ?? null,
  };
  const { worktree: realWorktree, shared } = yield* resolveBindWorktree(
    store,
    input.rootThreadId,
    input.planId,
    input.nodeId,
    shell,
    isFileOwning,
  );
  if (realWorktree === null) return false;
  const updated = yield* store.withPlanLock(
    input.rootThreadId,
    store.transaction(
      Effect.gen(function* () {
        const mode = yield* store.getMode(input.rootThreadId);
        if (mode === null || mode.deletedAt !== null) return false;
        const active = yield* store.plans.getActive(input.rootThreadId);
        if (active === null || active.planId !== input.planId) return false;
        const node = yield* store.plans.getNode(input.planId, input.nodeId);
        if (
          node === null ||
          node.status !== "running" ||
          node.launchAttemptId !== input.launchAttemptId ||
          node.threadId !== input.threadId
        ) {
          return false;
        }
        if (shared) {
          if (node.worktreePath !== null) return false;
          const boundShared = yield* store.plans.bindNodeExecution(input.planId, input.nodeId, {
            launchAttemptId: input.launchAttemptId,
            threadId: input.threadId,
            taskId: node.taskId,
            worktreePath: realWorktree,
          });
          return boundShared !== null;
        }
        if (node.ownedFiles.length === 0) {
          if (node.worktreePath !== null) return false;
          const bound = yield* store.plans.bindNodeExecution(input.planId, input.nodeId, {
            launchAttemptId: input.launchAttemptId,
            threadId: input.threadId,
            taskId: node.taskId,
            worktreePath: realWorktree,
          });
          return bound !== null;
        }
        if (!isFileOwning) return false;
        if (yield* hasConflictingRunningWorktree(store, input.planId, input.nodeId, realWorktree)) {
          return false;
        }
        if (node.baseSource !== null) return false;
        const pinned = yield* store.plans.pinNodeBase(input.planId, input.nodeId, {
          launchAttemptId: input.launchAttemptId,
          worktreePath: realWorktree,
          baseCommitSha: null,
          baseSource: "unknown",
        });
        return pinned !== null;
      }),
    ),
  );
  if (updated) publishPlan(input.rootThreadId);
  return updated;
});

export const handlePlanMetadataUpdate = Effect.fn("OrchPlan.handlePlanMetadataUpdate")(function* (
  update: PlanMetadataUpdate,
) {
  const store = yield* OrchStore;
  const node = yield* store.plans.getNode(update.planId, update.nodeId);
  if (
    node === null ||
    node.status !== "running" ||
    node.launchAttemptId === null ||
    node.threadId !== update.threadId
  ) {
    return;
  }
  if (node.worktreePath !== null && (node.ownedFiles.length === 0 || node.baseSource !== null)) {
    return;
  }
  yield* pinPlanNodeWorktree({
    rootThreadId: update.rootThreadId,
    planId: update.planId,
    nodeId: update.nodeId,
    launchAttemptId: node.launchAttemptId,
    threadId: update.threadId,
    worktreePathHint: update.worktreePath,
  });
});

const recoverPlanClaimDetail = Effect.fn("OrchPlan.recoverPlanClaim")(function* (
  rootThreadId: string,
  planId: string,
  nodeId: string,
  launchAttemptId: string,
  expectedRevision?: number,
): Effect.fn.Return<
  RecoverClaimDetail,
  OrchStoreError,
  OrchStore | ThreadManagementService.ThreadManagementService
> {
  const store = yield* OrchStore;
  const snapshot = yield* store.withPlanLock(
    rootThreadId,
    Effect.gen(function* () {
      const mode = yield* store.getMode(rootThreadId);
      if (mode === null || mode.deletedAt !== null) return { kind: "noop" as const };
      const active = yield* store.plans.getActive(rootThreadId);
      if (active === null || active.planId !== planId) return { kind: "noop" as const };
      const node = yield* store.plans.getNode(planId, nodeId);
      if (
        node === null ||
        node.status !== "running" ||
        node.launchAttemptId !== launchAttemptId ||
        (expectedRevision !== undefined && node.revision !== expectedRevision)
      ) {
        return { kind: "noop" as const };
      }
      if (inFlightLaunches.has(launchAttemptId)) return { kind: "live" as const };
      if (node.threadId !== null) {
        return {
          kind: "already_bound" as const,
          threadId: node.threadId,
          needsPin:
            node.ownedFiles.length > 0 && (node.worktreePath === null || node.baseSource === null),
        };
      }
      return {
        kind: "probe" as const,
        epoch: node.dispatchEpoch,
        origin: node.dispatchCommandId,
        reuseThreadId: reuseTargetOf(node),
        ownedFiles: node.ownedFiles,
      };
    }),
  );

  if (snapshot.kind === "noop") return { outcome: "noop" };
  if (snapshot.kind === "live") return { outcome: "live" };
  if (snapshot.kind === "already_bound") {
    if (snapshot.needsPin) {
      yield* pinPlanNodeWorktree({
        rootThreadId,
        planId,
        nodeId,
        launchAttemptId,
        threadId: snapshot.threadId,
      }).pipe(Effect.ignore);
    }
    return { outcome: "already_bound", threadId: snapshot.threadId };
  }

  if (snapshot.origin === null) {
    return { outcome: "unknown", reason: "missing_dispatch_command_id" };
  }

  const { sendIds, route, activeCommandId } = yield* resolveActiveCommandId(
    store,
    planId,
    nodeId,
    launchAttemptId,
    snapshot.origin,
  );
  const receipt = yield* probeReceipt(activeCommandId);
  const reservation =
    sendIds === null ? yield* store.reservationByKey("local_delegate", activeCommandId) : null;
  const dispatchingNow = reservation !== null && isDispatching(reservation.id);

  if (receipt === "accepted") {
    const resolved =
      sendIds === null
        ? yield* resolveChildForAcceptedCommand(store, rootThreadId, activeCommandId)
        : snapshot.reuseThreadId === null
          ? null
          : yield* resolveSentRecheck(snapshot.reuseThreadId, sendIds.messageId);
    if (resolved === null) {
      return { outcome: "unknown", reason: "child_not_projected" };
    }
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const childShell = yield* threads
      .getThreadShell(ThreadId.make(resolved.threadId))
      .pipe(Effect.orElseSucceed(() => null));
    const { worktree: isolatedWorktree, shared: sharedBind } = yield* resolveBindWorktree(
      store,
      rootThreadId,
      planId,
      nodeId,
      childShell,
      snapshot.ownedFiles.length > 0,
    );

    const boundResult = yield* store.withPlanLock(
      rootThreadId,
      store.transaction(
        Effect.gen(function* () {
          if (inFlightLaunches.has(launchAttemptId)) return { tag: "noop" as const };
          const mode = yield* store.getMode(rootThreadId);
          if (mode === null || mode.deletedAt !== null) return { tag: "noop" as const };
          const active = yield* store.plans.getActive(rootThreadId);
          if (active === null || active.planId !== planId) return { tag: "noop" as const };
          const snap = yield* store.plans.getSnapshot(planId);
          const node = snap?.nodes.find((n) => n.nodeId === nodeId) ?? null;
          if (
            snap === null ||
            node === null ||
            node.status !== "running" ||
            node.launchAttemptId !== launchAttemptId ||
            node.dispatchEpoch !== snapshot.epoch ||
            (expectedRevision !== undefined && node.revision !== expectedRevision)
          ) {
            return { tag: "noop" as const };
          }
          if (!isPlanThreadId(resolved.threadId)) {
            return { tag: "invalid_thread_id" as const };
          }
          const budget = yield* ensureThreadIdBudget(store, snap, nodeId, resolved.threadId.length);
          if (budget.total > PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal) {
            return { tag: "budget_exceeded" as const };
          }
          const alreadyBound =
            node.threadId === resolved.threadId &&
            node.worktreePath !== null &&
            (node.ownedFiles.length === 0 || node.baseSource !== null);
          if (alreadyBound) {
            planThreads.set(resolved.threadId, rootThreadId);
            return { tag: "noop" as const };
          }
          const worktreeToBind =
            !sharedBind &&
            isolatedWorktree !== null &&
            node.ownedFiles.length > 0 &&
            (yield* hasConflictingRunningWorktree(store, planId, nodeId, isolatedWorktree))
              ? null
              : isolatedWorktree;
          const preserveBase =
            node.baseSource === "prepared" ||
            node.baseSource === "manual" ||
            node.baseCommitSha !== null;
          const shouldSetUnknownBase =
            !preserveBase &&
            node.baseSource === null &&
            node.ownedFiles.length > 0 &&
            worktreeToBind !== null;
          const updated = yield* store.plans.bindNodeExecution(planId, nodeId, {
            launchAttemptId,
            expectedEpoch: snapshot.epoch,
            threadId: resolved.threadId,
            taskId: resolved.taskId,
            ...(worktreeToBind !== null ? { worktreePath: worktreeToBind } : {}),
            ...(shouldSetUnknownBase
              ? { baseCommitSha: null, baseSource: "unknown" as PlanBaseSource }
              : {}),
          });
          if (updated === null) return { tag: "noop" as const };
          planThreads.set(resolved.threadId, rootThreadId);
          return { tag: "bound" as const, revision: updated.revision };
        }),
      ),
    );
    if (boundResult.tag === "bound") {
      publishPlan(rootThreadId);
      return {
        outcome: "bound",
        threadId: resolved.threadId,
        taskId: resolved.taskId,
        revision: boundResult.revision,
      };
    }
    if (boundResult.tag === "budget_exceeded") {
      return { outcome: "unknown", reason: "thread_id_budget_exceeded" };
    }
    if (boundResult.tag === "invalid_thread_id") {
      return { outcome: "unknown", reason: "invalid_thread_id" };
    }
    return { outcome: "noop" };
  }

  if (receipt === "store_error") {
    return { outcome: "unknown", reason: "store_error" };
  }

  // Narrow (a) live check: a stranded dispatching route whose reservation was already released falls through to (c).
  const isLive =
    dispatchingNow ||
    reservation?.state === "reserved" ||
    (route?.state === "dispatching" && reservation?.state !== "released");
  if (isLive) {
    return { outcome: "live" };
  }

  const confirmedPreDispatchFailure =
    receipt === "rejected" ||
    reservation?.state === "released" ||
    route?.state === "refused" ||
    (route === null && reservation === null);

  if (!confirmedPreDispatchFailure) {
    return { outcome: "unknown", reason: "unclassified" };
  }

  const released = yield* store.withPlanLock(
    rootThreadId,
    store.transaction(
      Effect.gen(function* () {
        if (inFlightLaunches.has(launchAttemptId)) return null;
        const mode = yield* store.getMode(rootThreadId);
        if (mode === null || mode.deletedAt !== null) return null;
        const active = yield* store.plans.getActive(rootThreadId);
        if (active === null || active.planId !== planId) return null;
        const node = yield* store.plans.getNode(planId, nodeId);
        if (
          node === null ||
          node.status !== "running" ||
          node.launchAttemptId !== launchAttemptId ||
          node.dispatchEpoch !== snapshot.epoch ||
          (expectedRevision !== undefined && node.revision !== expectedRevision)
        ) {
          return null;
        }
        return yield* store.plans.transitionNodeToPending(planId, nodeId, {
          expectedAttemptId: launchAttemptId,
          expectedEpoch: snapshot.epoch,
        });
      }),
    ),
  );
  if (released !== null) {
    publishPlan(rootThreadId);
    return {
      outcome: "released",
      revision: released.revision,
      epoch: released.dispatchEpoch,
    };
  }
  return { outcome: "noop" };
});

export const recoverPlanClaim = (
  rootThreadId: string,
  planId: string,
  nodeId: string,
  launchAttemptId: string,
): Effect.Effect<
  RecoverOutcome,
  OrchStoreError,
  OrchStore | ThreadManagementService.ThreadManagementService
> =>
  recoverPlanClaimDetail(rootThreadId, planId, nodeId, launchAttemptId).pipe(
    Effect.map((result): RecoverOutcome => {
      if (result.outcome === "bound") {
        return { outcome: "bound", threadId: result.threadId, taskId: result.taskId };
      }
      if (result.outcome === "released") return { outcome: "released" };
      return result;
    }),
  );

const recoverStalePlanClaimsForRoot = Effect.fn("OrchPlan.recoverStalePlanClaimsForRoot")(
  function* (rootThreadId: string) {
    const store = yield* OrchStore;
    const plan = yield* store.plans.getActive(rootThreadId);
    if (plan === null) return;
    const running = yield* store.plans.listRunningNodes(plan.planId);
    const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
    for (const node of running) {
      if (node.launchAttemptId === null) continue;
      if (node.threadId === null) {
        const claimedMs = node.claimedAt === null ? 0 : Date.parse(node.claimedAt);
        if (nowMs - claimedMs >= STALE_CLAIM_AGE_MS) {
          yield* recoverPlanClaim(
            rootThreadId,
            plan.planId,
            node.nodeId,
            node.launchAttemptId,
          ).pipe(Effect.ignore);
        }
      } else if (
        node.ownedFiles.length > 0 &&
        (node.worktreePath === null || node.baseSource === null)
      ) {
        yield* pinPlanNodeWorktree({
          rootThreadId,
          planId: plan.planId,
          nodeId: node.nodeId,
          launchAttemptId: node.launchAttemptId,
          threadId: node.threadId,
        }).pipe(Effect.ignore);
      }
    }
  },
);

export const bootPlanRecover = Effect.fn("OrchPlan.bootPlanRecover")(function* () {
  const store = yield* OrchStore;
  planThreads.clear();
  const bound = yield* store.plans.listRunningBoundThreads();
  for (const row of bound) {
    planThreads.set(row.threadId, row.rootThreadId);
  }
  const running = yield* store.plans.listRunningNodes();
  const rootByPlan = new Map<string, string>();
  for (const node of running) {
    if (node.launchAttemptId === null) continue;
    let rootThreadId = rootByPlan.get(node.planId);
    if (rootThreadId === undefined) {
      const resolvedRoot = yield* store.plans.getPlanRoot(node.planId);
      if (resolvedRoot === null) continue;
      rootThreadId = resolvedRoot;
      rootByPlan.set(node.planId, rootThreadId);
    }
    if (node.threadId === null) {
      yield* recoverPlanClaim(rootThreadId, node.planId, node.nodeId, node.launchAttemptId).pipe(
        Effect.catch((error) =>
          Effect.logWarning("Boot plan claim recovery failed for node.", {
            planId: node.planId,
            nodeId: node.nodeId,
            message: error.message,
          }),
        ),
      );
    } else if (
      node.ownedFiles.length > 0 &&
      (node.worktreePath === null || node.baseSource === null)
    ) {
      yield* pinPlanNodeWorktree({
        rootThreadId,
        planId: node.planId,
        nodeId: node.nodeId,
        launchAttemptId: node.launchAttemptId,
        threadId: node.threadId,
      }).pipe(Effect.ignore);
    }
  }
});

const emptyGateResult: GateValidationResult = validatePlanGate1([], [], []);

const topoOrderDoneNodes = Effect.fn("OrchPlan.topoOrderDoneNodes")(function* (
  nodes: ReadonlyArray<{
    readonly nodeId: string;
    readonly dependsOn: ReadonlyArray<string>;
    readonly done: boolean;
  }>,
) {
  const doneIds = new Set(nodes.filter((n) => n.done).map((n) => n.nodeId));
  for (const node of nodes) {
    if (!node.done) continue;
    for (const dep of node.dependsOn) {
      if (!doneIds.has(dep)) {
        return yield* failInvalid(`Node ${node.nodeId} is done but prerequisite ${dep} is not`);
      }
    }
  }
  const order: Array<string> = [];
  const placed = new Set<string>();
  const remaining = nodes.filter((n) => n.done).toSorted((a, b) => compareUtf8(a.nodeId, b.nodeId));
  while (placed.size < doneIds.size) {
    const next = remaining.find(
      (n) => !placed.has(n.nodeId) && n.dependsOn.every((dep) => placed.has(dep)),
    );
    if (next === undefined) return yield* failInvalid("Done nodes contain a dependency cycle.");
    placed.add(next.nodeId);
    order.push(next.nodeId);
  }
  return order;
});

type PlanNodeCreateArg = Omit<NodeInput, "kind"> & { readonly kind: PlanNodeKind };

export interface PlanInitArgs {
  readonly rootThreadId: string;
  readonly callerId: string;
  readonly title: string;
  readonly replace?: boolean | undefined;
  readonly expectedRevision?: number | undefined;
  readonly policy?: Policy | undefined;
  readonly nodes?: ReadonlyArray<PlanNodeCreateArg> | undefined;
  readonly workspace?: PlanWorkspace | undefined;
  readonly ambientFiles?: ReadonlyArray<string> | undefined;
  readonly carryOverActive?: boolean | undefined;
}

export type PlanInitResult = PlanView & { readonly warning?: string };

const CARRY_OVER_HINT = "; to keep active work, use carryOverActive: true.";

const sameStringSet = (a: ReadonlyArray<string>, b: ReadonlyArray<string>): boolean => {
  if (a.length !== b.length) return false;
  const sortedB = b.toSorted(compareUtf8);
  return a.toSorted(compareUtf8).every((value, index) => value === sortedB[index]);
};

/** Fields of a live node the input explicitly sets to a different value; omitted fields stay as they are. */
const carryOverPatch = (
  item: PlanNodeCreateArg,
  node: NormalizedNode,
  live: PlanNodeRow,
  liveDeps: ReadonlyArray<string>,
  aliases: ReadonlyMap<string, string>,
): NormalizedPatch => {
  const resolvedDeps = [...new Set(node.dependsOn.map((dep) => aliases.get(dep) ?? dep))];
  const changed = <K extends keyof NormalizedPatch>(
    key: K,
    provided: boolean,
    next: NormalizedPatch[K],
    differs: boolean,
  ): NormalizedPatch => (provided && differs ? { [key]: next } : {});
  return {
    ...changed("title", true, node.title, node.title !== live.title),
    ...changed(
      "dependsOn",
      item.dependsOn !== undefined,
      node.dependsOn,
      !sameStringSet(resolvedDeps, liveDeps),
    ),
    ...changed(
      "ownedFiles",
      item.ownedFiles !== undefined,
      node.ownedFiles,
      !sameStringSet(node.ownedFiles, live.ownedFiles),
    ),
    ...changed(
      "produces",
      item.produces !== undefined,
      node.produces,
      !sameStringSet(node.produces, live.produces),
    ),
    ...changed(
      "consumes",
      item.consumes !== undefined,
      node.consumes,
      !sameStringSet(node.consumes, live.consumes),
    ),
    ...changed(
      "allowEmpty",
      item.allowEmpty !== undefined,
      node.allowEmpty,
      node.allowEmpty !== live.allowEmpty,
    ),
    ...changed(
      "artifactPath",
      item.artifactPath !== undefined,
      node.artifactPath,
      node.artifactPath !== live.artifactPath,
    ),
    ...changed("notes", item.notes !== undefined, node.notes, node.notes !== live.notes),
    ...changed("spec", item.spec !== undefined, node.spec, node.spec !== live.spec),
    ...changed("sortKey", node.sortKey !== undefined, node.sortKey, node.sortKey !== live.sortKey),
    ...changed(
      "reviewSlot",
      item.reviewSlot !== undefined,
      node.reviewSlot,
      node.reviewSlot !== live.reviewSlot,
    ),
    ...changed(
      "exclusiveResource",
      item.exclusiveResource !== undefined,
      node.exclusiveResource,
      node.exclusiveResource !== live.exclusiveResource,
    ),
  };
};

/** Replans the active plan in place: landed work is compacted, listed nodes are updated or added, and unlisted active work is kept. Returns null when no plan is active. */
const carryOverActivePlan = Effect.fn("OrchPlan.carryOverActivePlan")(function* (input: {
  readonly args: PlanInitArgs;
  readonly title: string;
  readonly policy: Policy | null;
  readonly workspacePath: string | null | undefined;
  readonly ambientFiles: ReadonlyArray<string> | undefined;
}) {
  const store = yield* OrchStore;
  const { args } = input;
  const rawNodes = args.nodes ?? [];
  const seen = new Set<string>();
  const inputs: Array<{ readonly item: PlanNodeCreateArg; readonly node: NormalizedNode }> = [];
  for (let i = 0; i < rawNodes.length; i++) {
    const item = rawNodes[i]!;
    if (seen.has(item.nodeId)) {
      return yield* failInvalid(`Duplicate nodeId "${item.nodeId}" in plan_init.`);
    }
    seen.add(item.nodeId);
    if (item.status === "done" || item.attestedSha !== undefined) {
      return yield* failInvalid(
        `Node "${item.nodeId}" is marked done or attested; carryOverActive keeps landed work as it is, so omit done nodes or add them with plan_add_node and plan_update_node.`,
      );
    }
    const { node } = yield* normalizeShapeOp({ op: "add", node: item }, i, {
      prefixErrors: false,
    });
    inputs.push({ item, node });
  }

  const body = store.transaction(
    Effect.gen(function* () {
      const mode = yield* store.getMode(args.rootThreadId);
      if (mode === null || mode.deletedAt !== null) {
        return yield* failStale("Orchestration root no longer exists.", { currentPlanId: null });
      }
      const existing = yield* store.plans.getActive(args.rootThreadId);
      if (existing === null) return null;
      if (args.expectedRevision !== undefined && existing.revision !== args.expectedRevision) {
        return yield* failStale("Plan changed since you read it.", {
          currentRevision: existing.revision,
        });
      }
      if (input.workspacePath !== undefined && input.workspacePath !== existing.workspacePath) {
        return yield* failInvalid(
          "workspace differs from the active plan; carryOverActive keeps the plan workspace, so omit workspace or pass the same one.",
        );
      }
      if (
        input.ambientFiles !== undefined &&
        !sameStringSet(input.ambientFiles, existing.ambientFiles)
      ) {
        return yield* failInvalid(
          "ambientFiles differ from the active plan; carryOverActive keeps them, so omit ambientFiles or pass the same list.",
        );
      }
      const planId = existing.planId;
      const compacted = yield* store.plans.compactDone(planId);
      const snap = (yield* store.plans.getSnapshot(planId))!;
      const aliases = yield* store.plans.listCompactedAliases(planId);
      const liveById = new Map(snap.nodes.map((n) => [n.nodeId, n] as const));
      const adds: Array<NormalizedNode> = [];
      const updates: Array<NormalizedOp> = [];
      const amendAttemptIds = new Map<string, string>();
      for (const { item, node } of inputs) {
        const live = liveById.get(node.nodeId);
        if (aliases.has(node.nodeId) || live?.status === "done" || live?.kind === "milestone") {
          return yield* failInvalid(
            `Node "${node.nodeId}" is already done; omit it when using carryOverActive: true.`,
          );
        }
        if (live === undefined) {
          adds.push(node);
          continue;
        }
        if (live.kind !== node.kind) {
          return yield* failInvalid(
            `Node "${node.nodeId}" is a ${live.kind} node; carryOverActive cannot change its kind.`,
          );
        }
        const liveDeps = snap.edges.filter((e) => e.nodeId === live.nodeId).map((e) => e.dependsOn);
        const patch = carryOverPatch(item, node, live, liveDeps, aliases);
        if (Object.keys(patch).length === 0) continue;
        if (patch.ownedFiles !== undefined) amendAttemptIds.set(live.nodeId, yield* newAttemptId);
        updates.push({ op: "update", nodeId: live.nodeId, patch });
      }
      const orderedAdds = yield* orderCarryOverAdds(adds, aliases);
      const ops: ReadonlyArray<NormalizedOp> = [
        ...orderedAdds.map((node) => ({ op: "add" as const, node })),
        ...updates,
      ];
      if (ops.length > 0) {
        const shapePlan = yield* applyShapeOps({
          snap,
          ops,
          stampCounts: EMPTY_STAMP_COUNTS,
          amendAttemptIds,
          inFlight: (attemptId) => inFlightLaunches.has(attemptId),
          prefixErrors: false,
          compactedAliases: aliases,
          landedProducers: yield* landedProducersFor(store, snap, ops),
        });
        yield* store.plans.applyShape(planId, shapePlan);
      }
      if (input.title !== existing.title) yield* store.plans.setTitle(planId, input.title);
      if (input.policy !== null) yield* store.plans.updatePolicy(planId, input.policy);
      const budget = yield* enforcePlanViewByteBudget(
        store,
        (yield* store.plans.getSnapshot(planId))!,
      );
      const count = compacted.compactedIds.length;
      const warning = joinWarnings(
        count === 0
          ? undefined
          : `Compacted ${count} done nodes into ${compacted.milestone?.nodeId ?? "the milestone"}; active work was carried over in place.`,
        budget.warning,
      );
      const result: PlanInitResult = {
        ...budget.view,
        ...(warning === undefined ? {} : { warning }),
      };
      return result;
    }),
  );

  // Same lock order as `replace: true`: thread lock before plan lock.
  const carried = yield* store.withThreadLock(
    args.rootThreadId,
    store.withPlanLock(args.rootThreadId, body),
  );
  if (carried !== null) publishPlanAndDecisions(args.rootThreadId);
  return carried;
});

const canonicalizeAmbientFiles = (
  raw: ReadonlyArray<string>,
): Effect.Effect<ReadonlyArray<string>, PlanInvalid> => {
  if (raw.length > PLAN_LIMITS.maxAmbientFiles) {
    return failInvalid(`ambientFiles exceeds ${PLAN_LIMITS.maxAmbientFiles} patterns.`);
  }
  const canonical = canonicalizeNewOwnedPatterns(raw);
  if (!canonical.ok) {
    return failInvalid(`Invalid ambientFiles[${canonical.index}]: ${canonical.reason}.`);
  }
  if (JSON.stringify(canonical.patterns).length > 4000) {
    return failInvalid("ambientFiles serialize to more than 4000 characters.");
  }
  return Effect.succeed(canonical.patterns);
};

export const initPlan = Effect.fn("OrchPlan.initPlan")(function* (args: PlanInitArgs) {
  const store = yield* OrchStore;
  if (!isPlanThreadId(args.rootThreadId)) {
    return yield* failInvalid(
      `Invalid rootThreadId; must be 1..${PLAN_LIMITS.maxThreadIdBytes} printable ASCII characters without quotes or backslashes.`,
    );
  }
  const title = args.title.trim();
  if (title.length === 0 || title.length > PLAN_LIMITS.maxPlanTitle) {
    return yield* failInvalid(`Plan title must be 1..${PLAN_LIMITS.maxPlanTitle} characters.`);
  }
  const normalizedPolicy =
    args.policy === undefined
      ? { rules: [], builtins: [] }
      : yield* validatePolicyInput(args.policy);

  const sharedRequested = args.workspace?.mode === "shared";
  if ((args.ambientFiles?.length ?? 0) > 0 && !sharedRequested) {
    return yield* failInvalid('ambientFiles requires workspace.mode "shared".');
  }
  const ambientFiles = yield* canonicalizeAmbientFiles(args.ambientFiles ?? []);
  let sharedWorkspace: AuthorizedWorkspace | null = null;
  if (args.workspace?.mode === "shared") {
    const auth = yield* authorizeWorkspaceResult(args.rootThreadId, args.workspace.path, null);
    if (!auth.ok) return yield* failInvalid(`workspace_invalid: ${auth.detail}`);
    sharedWorkspace = auth.workspace;
  }

  if (args.replace === true && args.carryOverActive === true) {
    const carried = yield* carryOverActivePlan({
      args,
      title,
      policy: args.policy === undefined ? null : normalizedPolicy,
      workspacePath: args.workspace === undefined ? undefined : (sharedWorkspace?.path ?? null),
      ambientFiles: args.ambientFiles === undefined ? undefined : ambientFiles,
    });
    if (carried !== null) return carried;
  }

  const rawNodes = args.nodes ?? [];
  const seenNodeIds = new Set<string>();
  const normalizedNodes: Array<{
    readonly nodeId: string;
    readonly title: string;
    readonly kind: PlanNodeKind;
    readonly allowEmpty: boolean;
    readonly ownedFiles: ReadonlyArray<string>;
    readonly produces: ReadonlyArray<string>;
    readonly consumes: ReadonlyArray<string>;
    readonly artifactPath: string | null;
    readonly notes: string | null;
    readonly spec: string | null;
    readonly sortKey: number;
    readonly dependsOn: ReadonlyArray<string>;
    readonly reviewSlot: string | null;
    readonly exclusiveResource: string | null;
    readonly done: boolean;
    readonly attestedSha: string | null;
  }> = [];
  const edges: Array<{ readonly nodeId: string; readonly dependsOn: string }> = [];

  for (let i = 0; i < rawNodes.length; i++) {
    const item = rawNodes[i]!;
    if (seenNodeIds.has(item.nodeId)) {
      return yield* failInvalid(`Duplicate nodeId "${item.nodeId}" in plan_init.`);
    }
    seenNodeIds.add(item.nodeId);
    if (item.kind === "hotfix") {
      return yield* failInvalid(
        "Hotfix nodes cannot be created in plan_init; add hotfixes to an existing plan.",
      );
    }
    const { node } = yield* normalizeShapeOp({ op: "add", node: item }, i, {
      prefixErrors: false,
    });
    if (item.attestedSha !== undefined && item.status !== "done") {
      return yield* failInvalid(`attestedSha requires status "done" ("${item.nodeId}").`);
    }
    if (
      item.status === "done" &&
      node.ownedFiles.length > 0 &&
      (item.notes === undefined || item.notes === null || item.notes.trim().length === 0)
    ) {
      return yield* failInvalid(
        `Adopting file-owning node "${item.nodeId}" as done requires notes describing the evidence.`,
      );
    }
    for (const dep of node.dependsOn) {
      edges.push({ nodeId: node.nodeId, dependsOn: dep });
    }
    normalizedNodes.push({
      nodeId: node.nodeId,
      title: node.title,
      kind: node.kind,
      allowEmpty: node.allowEmpty,
      ownedFiles: node.ownedFiles,
      produces: node.produces,
      consumes: node.consumes,
      artifactPath: node.artifactPath,
      notes: node.notes,
      spec: node.spec,
      sortKey: node.sortKey ?? i,
      dependsOn: node.dependsOn,
      reviewSlot: node.reviewSlot,
      exclusiveResource: node.exclusiveResource,
      done: item.status === "done",
      attestedSha: item.attestedSha ?? null,
    });
  }

  yield* checkGraphLimits(
    normalizedNodes.map((n) => ({
      ...n,
      status: n.done ? ("done" as const) : ("pending" as const),
    })),
    edges.length,
  );

  const gateNodes: ReadonlyArray<GateNodeInput> = normalizedNodes.map((n) => ({
    nodeId: n.nodeId,
    kind: n.kind,
    status: n.done ? "done" : "pending",
    ownedFiles: n.ownedFiles,
    interfacesProduced: n.produces,
    interfacesConsumed: n.consumes,
    dependsOn: n.dependsOn,
    sortKey: n.sortKey,
    reviewSlot: n.reviewSlot,
    exclusiveResource: n.exclusiveResource,
  }));
  const afterGate = validatePlanGate1(gateNodes, [], [], { ambientFiles });
  yield* enforceGateWrite(emptyGateResult, afterGate);

  const doneOrder = yield* topoOrderDoneNodes(normalizedNodes);
  const attestedShas = [
    ...new Set(normalizedNodes.flatMap((n) => (n.attestedSha === null ? [] : [n.attestedSha]))),
  ];
  const resolvedShas = new Map<string, string>();
  for (const sha of attestedShas) {
    resolvedShas.set(
      sha,
      yield* verifyAttestedSha(args.rootThreadId, sha, sharedWorkspace?.path ?? null),
    );
  }

  const workspaceFields =
    sharedWorkspace === null
      ? {}
      : {
          workspacePath: sharedWorkspace.path,
          workspaceCommonDir: sharedWorkspace.commonDir,
          ambientFiles,
        };

  const planId = yield* newPlanId;
  const runBody = store.transaction(
    Effect.gen(function* () {
      const mode = yield* store.getMode(args.rootThreadId);
      if (mode === null || mode.deletedAt !== null) {
        return yield* failStale("Orchestration root no longer exists.", { currentPlanId: null });
      }
      const existing = yield* store.plans.getActive(args.rootThreadId);
      if (existing !== null) {
        if (args.replace !== true) {
          return yield* failInvalid(
            "An active plan already exists; pass replace: true to replace it.",
          );
        }
        if (args.carryOverActive === true) {
          return yield* failStale("A plan became active meanwhile; retry plan_init.", {
            currentPlanId: existing.planId,
          });
        }
        if (args.expectedRevision !== undefined && existing.revision !== args.expectedRevision) {
          return yield* failStale("Plan changed since you read it.", {
            currentRevision: existing.revision,
          });
        }
        const snap = (yield* store.plans.getSnapshot(existing.planId))!;
        const running = snap.nodes.filter((n) => n.status === "running");
        if (running.length > 0) {
          return yield* failConflict(
            "running",
            `Cannot replace plan while nodes are running${CARRY_OVER_HINT}`,
            { affected: running.map((n) => n.nodeId).toSorted(compareUtf8) },
          );
        }
        const pendingDecisions = snap.decisions.filter((d) => d.status === "pending");
        if (pendingDecisions.length > 0) {
          return yield* failInvalid(
            `Cannot replace plan while owner decisions are pending; the owner must resolve or archive it${CARRY_OVER_HINT}`,
          );
        }
        const openFindings = snap.findings.filter(
          (f) => f.status === "open" || f.status === "assigned",
        );
        if (openFindings.length > 0) {
          return yield* failInvalid(
            `Cannot replace plan while findings are open or assigned; close them or ask the owner to archive${CARRY_OVER_HINT}`,
          );
        }
        yield* store.plans.replace({
          planId,
          rootThreadId: args.rootThreadId,
          title,
          createdBy: args.callerId,
          policy: normalizedPolicy,
          nodes: normalizedNodes,
          edges,
          abandonReason: "plan replaced",
          ...workspaceFields,
        });
        clearPlanThreadsForRoot(args.rootThreadId);
      } else {
        yield* store.plans.init({
          planId,
          rootThreadId: args.rootThreadId,
          title,
          createdBy: args.callerId,
          policy: normalizedPolicy,
          nodes: normalizedNodes,
          edges,
          ...workspaceFields,
        });
      }
      for (const doneId of doneOrder) {
        const doneNode = normalizedNodes.find((n) => n.nodeId === doneId)!;
        yield* store.plans.transitionNodeStatus(planId, doneId, {
          status: "done",
          doneVia: "direct",
          attestedSha:
            doneNode.attestedSha === null ? null : resolvedShas.get(doneNode.attestedSha)!,
          expectedStatus: "pending",
        });
      }
      const budget = yield* enforcePlanViewByteBudget(
        store,
        (yield* store.plans.getSnapshot(planId))!,
      );
      const result: PlanInitResult = {
        ...budget.view,
        ...(budget.warning === undefined ? {} : { warning: budget.warning }),
      };
      return result;
    }),
  );

  // `replace: true` abandons outbox rows, so take thread lock before plan lock.
  const result =
    args.replace === true
      ? yield* store.withThreadLock(
          args.rootThreadId,
          store.withPlanLock(args.rootThreadId, runBody),
        )
      : yield* store.withPlanLock(args.rootThreadId, runBody);

  publishPlanAndDecisions(args.rootThreadId);
  return result;
});

export interface PlanMutateArgs {
  readonly rootThreadId: string;
  readonly planId?: string | undefined;
  readonly expectedRevision: number;
  readonly ops: ReadonlyArray<PlanMutateOp>;
}

const runShapeBatch = Effect.fn("OrchPlan.runShapeBatch")(function* (args: {
  readonly rootThreadId: string;
  readonly planId?: string | undefined;
  readonly expectedRevision?: number | undefined;
  readonly ops: ReadonlyArray<ShapeOpInput>;
  readonly prefixErrors: boolean;
}) {
  const store = yield* OrchStore;
  if (args.ops.length === 0) {
    return yield* failInvalid("plan_mutate requires at least one operation.");
  }
  if (args.ops.length > PLAN_LIMITS.maxMutateOps) {
    const msg = `Plan mutation cannot exceed ${PLAN_LIMITS.maxMutateOps} operations.`;
    return yield* failInvalid(args.prefixErrors ? `batch: ${msg}` : msg);
  }
  const normalizedOps: Array<NormalizedOp> = [];
  for (let i = 0; i < args.ops.length; i++) {
    normalizedOps.push(
      yield* normalizeShapeOp(args.ops[i]!, i, { prefixErrors: args.prefixErrors }),
    );
  }
  const amendAttemptIds = new Map<string, string>();
  for (const op of normalizedOps) {
    if (
      op.op === "update" &&
      op.patch.ownedFiles !== undefined &&
      !amendAttemptIds.has(op.nodeId)
    ) {
      amendAttemptIds.set(op.nodeId, yield* newAttemptId);
    }
  }
  const result = yield* store.withPlanLock(
    args.rootThreadId,
    store.transaction(
      Effect.gen(function* () {
        const { plan } = yield* requireLiveRootAndPlan(store, args.rootThreadId, args.planId);
        if (args.expectedRevision !== undefined && plan.revision !== args.expectedRevision) {
          return yield* failStale("Plan changed since you read it.", {
            currentRevision: plan.revision,
          });
        }
        const before = (yield* store.plans.getSnapshot(plan.planId))!;
        const beforeAliases = yield* store.plans.listCompactedAliases(plan.planId);
        const capacity = yield* ensureCapacity(
          store,
          before,
          shapeGrowth(before, normalizedOps, beforeAliases),
        );
        const snap = capacity.snap;
        const compactedAliases =
          capacity.compacted === 0
            ? beforeAliases
            : yield* store.plans.listCompactedAliases(plan.planId);
        const stampCounts = new Map<string, number>();
        for (const op of normalizedOps) {
          if (op.op === "remove" && !stampCounts.has(op.nodeId)) {
            stampCounts.set(op.nodeId, yield* store.plans.countStamps(plan.planId, op.nodeId));
          }
        }
        const shapePlan = yield* applyShapeOps({
          snap,
          ops: normalizedOps,
          stampCounts,
          amendAttemptIds,
          inFlight: (attemptId) => inFlightLaunches.has(attemptId),
          prefixErrors: args.prefixErrors,
          compactedAliases,
          landedProducers: yield* landedProducersFor(store, snap, normalizedOps),
        });
        yield* store.plans.applyShape(plan.planId, {
          writes: shapePlan.writes,
          structural: shapePlan.structural,
          reviewDelta: shapePlan.reviewDelta,
        });
        const budget = yield* enforcePlanViewByteBudget(
          store,
          (yield* store.plans.getSnapshot(plan.planId))!,
          shapePlan.touched,
        );
        const view = budget.view;
        const nodeById = new Map(view.nodes.map((n) => [n.nodeId, n] as const));
        const nodes = shapePlan.touched
          .map((id) => nodeById.get(id))
          .filter((n): n is PlanNodeView => n !== undefined);
        const warning = joinWarnings(capacity.warning, budget.warning);
        return {
          planId: plan.planId,
          planRevision: budget.snap.plan.revision,
          nodes,
          removedNodeIds: shapePlan.removed,
          view,
          ...(warning === undefined ? {} : { warning }),
        };
      }),
    ),
  );
  publishPlan(args.rootThreadId);
  return result;
});

export const mutatePlan = Effect.fn("OrchPlan.mutatePlan")(function* (args: PlanMutateArgs) {
  return yield* runShapeBatch({
    rootThreadId: args.rootThreadId,
    planId: args.planId,
    expectedRevision: args.expectedRevision,
    ops: args.ops,
    prefixErrors: true,
  });
});

export interface PlanAddNodeArgs {
  readonly rootThreadId: string;
  readonly planId?: string | undefined;
  readonly expectedRevision?: number | undefined;
  readonly node: PlanNodeCreateArg;
}

export const addPlanNode = Effect.fn("OrchPlan.addPlanNode")(function* (args: PlanAddNodeArgs) {
  if (args.node.status === "done") {
    return yield* failInvalid(
      "plan_add_node creates pending nodes; mark it done with plan_update_node.",
    );
  }
  if (args.node.attestedSha !== undefined) {
    return yield* failInvalid("plan_add_node does not take attestedSha; use plan_update_node.");
  }
  const res = yield* runShapeBatch({
    rootThreadId: args.rootThreadId,
    planId: args.planId,
    expectedRevision: args.expectedRevision,
    ops: [{ op: "add", node: args.node }],
    prefixErrors: false,
  });
  return {
    planId: res.planId,
    planRevision: res.planRevision,
    node: res.nodes[0]!,
    view: res.view,
    ...(res.warning === undefined ? {} : { warning: res.warning }),
  };
});

export interface PlanUpdateNodeArgs {
  readonly rootThreadId: string;
  readonly planId?: string | undefined;
  readonly expectedRevision?: number | undefined;
  readonly nodeId: string;
  readonly title?: string | undefined;
  readonly status?: PlanNodeStatus | undefined;
  readonly dependsOn?: ReadonlyArray<string> | undefined;
  readonly ownedFiles?: ReadonlyArray<string> | undefined;
  readonly produces?: ReadonlyArray<string> | undefined;
  readonly consumes?: ReadonlyArray<string> | undefined;
  readonly allowEmpty?: boolean | undefined;
  readonly artifactPath?: string | null | undefined;
  readonly notes?: string | null | undefined;
  readonly spec?: string | null | undefined;
  readonly sortKey?: number | undefined;
  readonly threadId?: string | undefined;
  readonly baseRef?: string | undefined;
  readonly attestedSha?: string | undefined;
  readonly reviewSlot?: string | null | undefined;
  readonly exclusiveResource?: string | null | undefined;
}

export const updatePlanNode = Effect.fn("OrchPlan.updatePlanNode")(function* (
  args: PlanUpdateNodeArgs,
) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;

  const prelim = yield* store.withPlanLock(
    args.rootThreadId,
    Effect.gen(function* () {
      const { plan } = yield* requireLiveRootAndPlan(store, args.rootThreadId, args.planId);
      const node = yield* store.plans.getNode(plan.planId, args.nodeId);
      if (node === null) return yield* failNotFound(`Node "${args.nodeId}" not found.`);
      if (args.expectedRevision !== undefined && node.revision !== args.expectedRevision) {
        return yield* failStale("Node changed since you read it.", {
          currentRevision: node.revision,
        });
      }
      return { plan, node };
    }),
  );

  if (prelim.node.kind === "milestone") return yield* failInvalid(MILESTONE_READ_ONLY);

  if (
    prelim.node.kind === "decision" &&
    args.status !== undefined &&
    args.status !== prelim.node.status
  ) {
    return yield* failForbidden(DECISION_ONLY_OWNER);
  }

  if (args.attestedSha !== undefined && (args.status !== "done" || prelim.node.status === "done")) {
    return yield* failInvalid('attestedSha is only accepted together with status "done".');
  }
  const attestedSha =
    args.attestedSha === undefined
      ? undefined
      : yield* verifyAttestedSha(args.rootThreadId, args.attestedSha, prelim.plan.workspacePath);

  const hasShapeInput =
    args.title !== undefined ||
    args.dependsOn !== undefined ||
    args.ownedFiles !== undefined ||
    args.produces !== undefined ||
    args.consumes !== undefined ||
    args.allowEmpty !== undefined ||
    args.artifactPath !== undefined ||
    (args.notes !== undefined && args.status === undefined) ||
    args.spec !== undefined ||
    args.sortKey !== undefined ||
    args.reviewSlot !== undefined ||
    args.exclusiveResource !== undefined;

  const normalizedShapeUpdate = hasShapeInput
    ? yield* normalizeShapeOp(
        {
          op: "update",
          nodeId: args.nodeId,
          ...(args.title === undefined ? {} : { title: args.title }),
          ...(args.dependsOn === undefined ? {} : { dependsOn: args.dependsOn }),
          ...(args.ownedFiles === undefined ? {} : { ownedFiles: args.ownedFiles }),
          ...(args.produces === undefined ? {} : { produces: args.produces }),
          ...(args.consumes === undefined ? {} : { consumes: args.consumes }),
          ...(args.allowEmpty === undefined ? {} : { allowEmpty: args.allowEmpty }),
          ...(args.artifactPath === undefined ? {} : { artifactPath: args.artifactPath }),
          ...(args.notes !== undefined && args.status === undefined ? { notes: args.notes } : {}),
          ...(args.spec === undefined ? {} : { spec: args.spec }),
          ...(args.sortKey === undefined ? {} : { sortKey: args.sortKey }),
          ...(args.reviewSlot === undefined ? {} : { reviewSlot: args.reviewSlot }),
          ...(args.exclusiveResource === undefined
            ? {}
            : { exclusiveResource: args.exclusiveResource }),
        },
        0,
        { prefixErrors: false },
      )
    : null;
  const normalizedOwned = normalizedShapeUpdate?.patch.ownedFiles;
  if (
    prelim.node.kind === "review" &&
    normalizedOwned !== undefined &&
    normalizedOwned.length > 0
  ) {
    return yield* failInvalid(`Nodes of kind "${prelim.node.kind}" cannot own files.`);
  }

  const effectiveOwnedFiles = normalizedOwned ?? prelim.node.ownedFiles;
  const checkedOwnedCount = effectiveOwnedFiles.length;
  let checkedStatus = prelim.node.status;
  let checkedAttemptId = prelim.node.launchAttemptId;
  let checkedEpoch = prelim.node.dispatchEpoch;
  let checkedThreadId = prelim.node.threadId;
  let checkedRevision = args.expectedRevision;

  // External checks (quiescence, recovery, manual bind worktree, explicit baseRef) run outside the plan lock.
  let manualBindInfo: {
    readonly threadId: string;
    readonly taskId: string | null;
    readonly worktreePath: string | null;
    readonly baseCommitSha: string | null;
    readonly baseSource: PlanBaseSource | null;
    readonly baseTree: string | null;
  } | null = null;
  let explicitBasePin: { readonly baseCommitSha: string; readonly launchAttemptId: string } | null =
    null;

  const reboundFromInactive = prelim.node.status === "failed" || prelim.node.status === "blocked";

  if (args.status === "running" && (prelim.node.status === "pending" || reboundFromInactive)) {
    if (prelim.node.kind === "decision") return yield* failForbidden(DECISION_ONLY_OWNER);
    if (args.threadId === undefined) {
      return yield* failInvalid('Manual bind to "running" requires threadId.');
    }
    if (!isPlanThreadId(args.threadId)) {
      return yield* failInvalid(
        `Invalid threadId; must be 1..${PLAN_LIMITS.maxThreadIdBytes} printable ASCII characters without quotes or backslashes.`,
      );
    }
    const member = yield* store.getMember(args.threadId);
    if (member === null || member.deletedAt !== null || member.rootThreadId !== args.rootThreadId) {
      return yield* failInvalid(`Thread ${args.threadId} is not a live member of this tree.`);
    }
    const shell = yield* threads
      .getThreadShell(ThreadId.make(args.threadId))
      .pipe(Effect.orElseSucceed(() => null));
    if (shell === null || shell.deletedAt !== null) {
      return yield* failInvalid(`Thread ${args.threadId} is no longer live.`);
    }
    if (prelim.plan.workspacePath !== null && effectiveOwnedFiles.length > 0) {
      if (args.baseRef !== undefined) {
        return yield* failInvalid("baseRef is not used in shared-workspace plans.");
      }
      const workspace = yield* requireSharedWorkspace(args.rootThreadId, prelim.plan);
      const checkout = yield* effectiveCheckoutOf(shell);
      if (checkout !== workspace.path) {
        return yield* failInvalid(
          `workspace_invalid: ${linkOf(args.threadId)} works in ${checkout ?? "no checkout"}, not the plan workspace ${workspace.path}.`,
        );
      }
      manualBindInfo =
        reboundFromInactive &&
        args.threadId === prelim.node.threadId &&
        prelim.node.worktreePath === workspace.path &&
        prelim.node.baseTree !== null
          ? {
              threadId: args.threadId,
              taskId: member.taskId,
              worktreePath: workspace.path,
              baseCommitSha: prelim.node.baseCommitSha,
              baseSource: prelim.node.baseSource ?? "prepared",
              baseTree: prelim.node.baseTree,
            }
          : {
              threadId: args.threadId,
              taskId: member.taskId,
              worktreePath: workspace.path,
              baseCommitSha: yield* resolveHeadAt(workspace.path),
              baseSource: "prepared",
              baseTree: yield* takeBaseTree(workspace.path),
            };
    } else if (effectiveOwnedFiles.length > 0) {
      if (shell.worktreePath === null) {
        return yield* failInvalid("File-owning nodes require an isolated worktree checkout.");
      }
      const excludedRes = yield* collectExcludedCheckouts(
        store,
        args.rootThreadId,
        prelim.plan.planId,
        prelim.node.nodeId,
      );
      if (!excludedRes.ok) {
        return yield* failInvalid(
          "Cannot verify checkout isolation because root or project checkout identity is unavailable.",
        );
      }
      const iso = yield* isCheckoutIsolated(shell.worktreePath, excludedRes.excluded);
      if (!iso.isolated) {
        return yield* failInvalid(
          "File-owning nodes require an isolated worktree distinct from root, project, and other running lanes.",
        );
      }
      const { baseCommitSha: pinnedSha, baseSource: pinnedSource } = prelim.node;
      const keepPinnedBase =
        args.baseRef === undefined &&
        reboundFromInactive &&
        args.threadId === prelim.node.threadId &&
        prelim.node.worktreePath === iso.realPath &&
        pinnedSha !== null &&
        (pinnedSource === "prepared" || pinnedSource === "manual");
      const baseRefToResolve = args.baseRef ?? (keepPinnedBase ? pinnedSha : undefined);
      if (baseRefToResolve === undefined) {
        return yield* failInvalid(
          "Manual bind of a file-owning node requires an explicit baseRef ancestor of HEAD.",
        );
      }
      const resolved = yield* resolveBaseRefWithServices(iso.realPath, baseRefToResolve);
      manualBindInfo = {
        threadId: args.threadId,
        taskId: member.taskId,
        worktreePath: iso.realPath,
        baseCommitSha: resolved.baseCommitSha,
        baseSource: keepPinnedBase ? pinnedSource : "manual",
        baseTree: null,
      };
    } else {
      const worktreePath =
        shell.worktreePath === null ? null : yield* resolveRealpathOrSelf(shell.worktreePath);
      manualBindInfo = {
        threadId: args.threadId,
        taskId: member.taskId,
        worktreePath,
        baseCommitSha: null,
        baseSource: null,
        baseTree: null,
      };
    }
  } else if (args.baseRef !== undefined) {
    if (prelim.node.status !== "running" || effectiveOwnedFiles.length === 0) {
      return yield* failInvalid(
        "baseRef can only be supplied for a running file-owning node or manual bind.",
      );
    }
    if (prelim.node.baseSource === "prepared" || prelim.node.baseSource === "manual") {
      return yield* failInvalid(
        `Base commit is already pinned (${prelim.node.baseSource}) and cannot be overwritten.`,
      );
    }
    if (prelim.node.worktreePath === null || prelim.node.launchAttemptId === null) {
      return yield* failInvalid("The worktree is still being prepared.");
    }
    const resolved = yield* resolveBaseRefWithServices(prelim.node.worktreePath, args.baseRef);
    explicitBasePin = {
      baseCommitSha: resolved.baseCommitSha,
      launchAttemptId: prelim.node.launchAttemptId,
    };
  }

  const leavingRunning =
    prelim.node.status === "running" && args.status !== undefined && args.status !== "running";
  const retryingInactive = reboundFromInactive && args.status === "pending";
  const rebindingInactiveToOther =
    reboundFromInactive &&
    args.status === "running" &&
    manualBindInfo !== null &&
    prelim.node.threadId !== null &&
    manualBindInfo.threadId !== prelim.node.threadId;

  const requireQuiescent = Effect.fn("OrchPlan.requireQuiescent")(function* (
    targetThreadId: string,
  ) {
    const q = yield* isChildQuiescent(targetThreadId).pipe(
      Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
    );
    if (!q.quiescent) {
      return yield* failInvalid(
        q.reason === "shell_unreadable"
          ? `Could not verify that ${linkOf(targetThreadId)} has stopped; retry once thread state is readable.`
          : prelim.node.status === "running" && args.status === "blocked"
            ? RUNNING_TO_BLOCKED_MSG
            : `${linkOf(targetThreadId)} is still running; cancel it with task_cancel first.`,
      );
    }
  });

  if (leavingRunning) {
    if (prelim.node.launchAttemptId !== null && inFlightLaunches.has(prelim.node.launchAttemptId)) {
      return yield* failInvalid(
        `Launch ${prelim.node.launchAttemptId} is still in flight; wait for it to settle.`,
      );
    }
    if (prelim.node.threadId === null && prelim.node.launchAttemptId !== null) {
      const recovered = yield* recoverPlanClaimDetail(
        args.rootThreadId,
        prelim.plan.planId,
        prelim.node.nodeId,
        prelim.node.launchAttemptId,
        args.expectedRevision,
      );
      if (recovered.outcome === "live" || recovered.outcome === "unknown") {
        return yield* failInvalid(
          `Launch ${prelim.node.launchAttemptId} has not settled yet (${recovered.outcome}); cannot transition out of running.`,
        );
      }
      if (recovered.outcome === "noop") {
        return yield* failStale("Node execution state changed before transition.");
      }
      if (recovered.outcome === "released") {
        if (args.status === "pending") {
          const snap = (yield* store.plans.getSnapshot(prelim.plan.planId))!;
          const view = buildPlanView(snap);
          return {
            planId: prelim.plan.planId,
            planRevision: snap.plan.revision,
            node: view.nodes.find((n) => n.nodeId === args.nodeId)!,
            view,
          };
        }
        if (args.status === "blocked") {
          checkedStatus = "pending";
          checkedAttemptId = null;
          checkedEpoch = recovered.epoch;
          checkedThreadId = null;
          if (checkedRevision !== undefined) checkedRevision = recovered.revision;
        }
      }
      if (recovered.outcome === "bound" || recovered.outcome === "already_bound") {
        yield* requireQuiescent(recovered.threadId);
        checkedThreadId = recovered.threadId;
        if (recovered.outcome === "bound" && checkedRevision !== undefined) {
          checkedRevision = recovered.revision;
        }
      }
    } else if (prelim.node.threadId !== null) {
      yield* requireQuiescent(prelim.node.threadId);
    }
  } else if ((retryingInactive || rebindingInactiveToOther) && prelim.node.threadId !== null) {
    yield* requireQuiescent(prelim.node.threadId);
  }

  const manualAttemptId = manualBindInfo !== null ? yield* newAttemptId : null;
  const amendAttemptId = normalizedOwned !== undefined ? yield* newAttemptId : null;
  const lockThreadIds = [
    args.rootThreadId,
    ...(leavingRunning || retryingInactive || rebindingInactiveToOther
      ? checkedThreadId !== null
        ? [checkedThreadId]
        : []
      : []),
    ...(manualBindInfo !== null ? [manualBindInfo.threadId] : []),
  ];
  const needsThreadLocks = leavingRunning || retryingInactive || manualBindInfo !== null;

  const commitSqlLocked = store.withPlanLock(
    args.rootThreadId,
    store.transaction(
      Effect.gen(function* () {
        const { plan } = yield* requireLiveRootAndPlan(
          store,
          args.rootThreadId,
          prelim.plan.planId,
        );
        let snap = (yield* store.plans.getSnapshot(plan.planId))!;
        const node = snap.nodes.find((n) => n.nodeId === args.nodeId);
        if (node === null || node === undefined) {
          return yield* failNotFound(`Node "${args.nodeId}" not found.`);
        }
        if (checkedRevision !== undefined && node.revision !== checkedRevision) {
          return yield* failStale("Node changed since you read it.", {
            currentRevision: node.revision,
          });
        }
        if (args.status !== undefined || manualBindInfo !== null || explicitBasePin !== null) {
          if (
            node.status !== checkedStatus ||
            node.launchAttemptId !== checkedAttemptId ||
            node.dispatchEpoch !== checkedEpoch ||
            ((leavingRunning || retryingInactive || rebindingInactiveToOther) &&
              node.threadId !== checkedThreadId)
          ) {
            return yield* failStale("Node execution state changed since preflight check.", {
              currentRevision: node.revision,
            });
          }
          if (
            leavingRunning &&
            node.launchAttemptId !== null &&
            inFlightLaunches.has(node.launchAttemptId)
          ) {
            return yield* failInvalid(
              `Launch ${node.launchAttemptId} is still in flight; wait for it to settle.`,
            );
          }
        }
        if (manualBindInfo !== null) {
          const liveMember = yield* store.getMember(manualBindInfo.threadId);
          if (
            liveMember === null ||
            liveMember.deletedAt !== null ||
            liveMember.rootThreadId !== args.rootThreadId
          ) {
            return yield* failInvalid(
              `Thread ${manualBindInfo.threadId} is no longer a live member of this tree.`,
            );
          }
          const budget = yield* ensureThreadIdBudget(
            store,
            snap,
            node.nodeId,
            manualBindInfo.threadId.length,
          );
          if (budget.total > PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal) {
            return yield* failInvalid(
              `Plan node threadId budget exceeded (${budget.total} > ${PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal} bytes).`,
            );
          }
          snap = budget.snap;
          const commitOwnedCount = (normalizedOwned ?? node.ownedFiles).length;
          if (commitOwnedCount > 0 && checkedOwnedCount === 0) {
            return yield* failStale("Node ownedFiles changed since preflight check.", {
              currentRevision: node.revision,
            });
          }
          if (commitOwnedCount > 0) {
            if (manualBindInfo.worktreePath === null) {
              return yield* failInvalid("File-owning nodes require an isolated worktree checkout.");
            }
            if (plan.workspacePath === null) {
              const runningConflict = snap.nodes.some(
                (other) =>
                  other.nodeId !== node.nodeId &&
                  other.status === "running" &&
                  other.worktreePath === manualBindInfo.worktreePath,
              );
              if (runningConflict) {
                return yield* failInvalid(
                  "File-owning nodes require an isolated worktree distinct from root, project, and other running lanes.",
                );
              }
            }
          }
        }

        if (node.kind === "decision" && args.status !== undefined && args.status !== node.status) {
          return yield* failForbidden(DECISION_ONLY_OWNER);
        }

        if (
          node.status === "running" &&
          args.ownedFiles !== undefined &&
          args.status !== undefined
        ) {
          return yield* failInvalid(
            `ownedFiles of running node "${node.nodeId}" can only be edited on their own, without other fields or a status change.`,
          );
        }

        const guard = {
          expectedStatus: node.status,
          expectedAttemptId: node.launchAttemptId,
          expectedEpoch: node.dispatchEpoch,
        };

        let capacityWarning: string | undefined;
        if (normalizedShapeUpdate !== null) {
          const shapeOps = [normalizedShapeUpdate];
          let aliases = yield* store.plans.listCompactedAliases(plan.planId);
          if (normalizedShapeUpdate.patch.dependsOn !== undefined) {
            const capacity = yield* ensureCapacity(
              store,
              snap,
              shapeGrowth(snap, shapeOps, aliases),
            );
            if (capacity.compacted > 0) {
              snap = capacity.snap;
              aliases = yield* store.plans.listCompactedAliases(plan.planId);
              capacityWarning = capacity.warning;
            }
          }
          const shapePlan = yield* applyShapeOps({
            snap,
            ops: shapeOps,
            stampCounts: EMPTY_STAMP_COUNTS,
            amendAttemptIds:
              amendAttemptId === null
                ? EMPTY_AMEND_ATTEMPTS
                : new Map([[node.nodeId, amendAttemptId]]),
            inFlight: (attemptId) => inFlightLaunches.has(attemptId),
            prefixErrors: false,
            compactedAliases: aliases,
            landedProducers: yield* landedProducersFor(store, snap, shapeOps),
          });
          yield* store.plans.applyShape(plan.planId, shapePlan);
        }

        if (explicitBasePin !== null) {
          if (
            node.status !== "running" ||
            node.launchAttemptId !== explicitBasePin.launchAttemptId
          ) {
            return yield* failStale("Node launch attempt changed while resolving baseRef.");
          }
          if (node.baseSource === "prepared" || node.baseSource === "manual") {
            return yield* failInvalid(
              `Base commit is already pinned (${node.baseSource}) and cannot be overwritten.`,
            );
          }
          yield* store.plans.pinNodeBase(plan.planId, node.nodeId, {
            launchAttemptId: explicitBasePin.launchAttemptId,
            baseCommitSha: explicitBasePin.baseCommitSha,
            baseSource: "manual",
            allowOverwriteUnknown: true,
          });
        }

        if (args.status !== undefined && args.status !== node.status) {
          const from = node.status;
          const to = args.status;

          if ((from === "pending" || from === "failed" || from === "blocked") && to === "running") {
            if (manualBindInfo === null || manualAttemptId === null) {
              return yield* failInvalid("Manual bind metadata missing.");
            }
            const currentSnap = (yield* store.plans.getSnapshot(plan.planId))!;
            const gNodes = toGateNodes(currentSnap.nodes);
            const gEdges = toGateEdges(currentSnap.edges);
            const gate = validatePlanGate1(gNodes, gEdges, toGateFindings(currentSnap.findings), {
              ambientFiles: currentSnap.plan.ambientFiles,
              landedProducers: currentSnap.landedProducers,
            });
            if (!gate.valid) {
              return yield* failInvalid(
                "Plan failed Gate-1 validation; fix errors before starting.",
              );
            }
            const readyNodes =
              from === "failed" || from === "blocked"
                ? gNodes.map((n) =>
                    n.nodeId === node.nodeId ? { ...n, status: "pending" as const } : n,
                  )
                : gNodes;
            const ready = readySet(readyNodes, gEdges, gate);
            if (!ready.ready.includes(node.nodeId)) {
              const withheld = ready.withheld.find((w) => w.nodeId === node.nodeId);
              if (withheld !== undefined) {
                return yield* failInvalid(formatWithheldRefusal(withheld, currentSnap.nodes));
              }
              return yield* failInvalid(`Node "${node.nodeId}" is not ready to start.`);
            }
            const currentNode = currentSnap.nodes.find((n) => n.nodeId === node.nodeId) ?? node;
            yield* requireNodeApproved(currentNode, currentSnap.plan).pipe(
              Effect.catchTags({
                PlanForbidden: (refusal) =>
                  failForbidden(
                    isNodeApproved(node)
                      ? `${refusal.message} Apply plan edits in a separate plan_update_node call.`
                      : refusal.message,
                  ),
              }),
            );
            const runningAll = yield* store.plans.listRunningNodes();
            const threadHolder = runningHolderOf(runningAll, manualBindInfo.threadId);
            if (threadHolder !== undefined) {
              return yield* failInvalid(
                `Thread ${linkOf(manualBindInfo.threadId)} is already bound to running node "${threadHolder.nodeId}" of plan ${threadHolder.planId}; finish or reset it first.`,
              );
            }
            const claimed = yield* claimNodeChecked(store, plan, currentNode, currentSnap.nodes, {
              launchAttemptId: manualAttemptId,
              dispatchCommandId: `manual:${plan.planId}:${node.nodeId}:${manualAttemptId}`,
              clientRequestAlias: null,
              claimRootHead: null,
              threadId: manualBindInfo.threadId,
              taskId: manualBindInfo.taskId,
              worktreePath: manualBindInfo.worktreePath,
              baseCommitSha: manualBindInfo.baseCommitSha,
              baseSource: manualBindInfo.baseSource,
              baseTree: manualBindInfo.baseTree,
              ...(from === "failed" ? { allowFromFailed: true } : {}),
              ...(from === "blocked" ? { allowFromBlocked: true } : {}),
              ...(args.notes !== undefined &&
              (from === "failed" || from === "blocked" || node.kind === "review")
                ? { notes: args.notes }
                : {}),
            });
            if (claimed === null) {
              return yield* failStale("Node execution state changed during manual bind.", {
                currentRevision: node.revision,
              });
            }
            if (rebindingInactiveToOther && checkedThreadId !== null) {
              planThreads.delete(checkedThreadId);
            }
            planThreads.set(manualBindInfo.threadId, args.rootThreadId);
          } else if (from === "running" && to === "done") {
            if (node.ownedFiles.length > 0) {
              return yield* failInvalid(
                "File-owning nodes can only be marked done through plan_verify_lane with markDone: true.",
              );
            }
            const currentSnap = (yield* store.plans.getSnapshot(plan.planId))!;
            const waiting = incompletePrerequisitesForNode(
              toGateNodes(currentSnap.nodes),
              toGateEdges(currentSnap.edges),
              node.nodeId,
            );
            if (waiting.length > 0) {
              return yield* failInvalid(
                `Node "${node.nodeId}" is waiting on prerequisites: ${waiting.join(", ")}.`,
              );
            }
            const openOnNode = currentSnap.findings.filter(
              (f) => f.nodeId === node.nodeId && (f.status === "open" || f.status === "assigned"),
            );
            if (openOnNode.length > 0) {
              return yield* failInvalid(
                `Cannot mark "${node.nodeId}" done while findings are open: ${openOnNode.map((f) => f.findingId).join(", ")}.`,
              );
            }
            const transitioned = yield* store.plans.transitionNodeStatus(plan.planId, node.nodeId, {
              status: "done",
              doneVia: "report",
              ...(attestedSha === undefined ? {} : { attestedSha }),
              ...(args.notes === undefined ? {} : { notes: args.notes }),
              ...guard,
            });
            if (transitioned === null) {
              return yield* failStale("Node execution state changed during transition.", {
                currentRevision: node.revision,
              });
            }
            if (node.threadId !== null) planThreads.delete(node.threadId);
          } else if (from === "pending" && to === "done") {
            const currentSnap = (yield* store.plans.getSnapshot(plan.planId))!;
            const waiting = incompletePrerequisitesForNode(
              toGateNodes(currentSnap.nodes),
              toGateEdges(currentSnap.edges),
              node.nodeId,
            );
            if (waiting.length > 0) {
              return yield* failInvalid(
                `Node "${node.nodeId}" is waiting on prerequisites: ${waiting.join(", ")}.`,
              );
            }
            const openOnNode = currentSnap.findings.filter(
              (f) => f.nodeId === node.nodeId && (f.status === "open" || f.status === "assigned"),
            );
            if (openOnNode.length > 0) {
              return yield* failInvalid(
                `Cannot mark "${node.nodeId}" done while findings are open: ${openOnNode.map((f) => f.findingId).join(", ")}.`,
              );
            }
            const currentNode = currentSnap.nodes.find((n) => n.nodeId === node.nodeId) ?? node;
            if (currentNode.ownedFiles.length > 0) {
              const attempts = yield* store.plans.listAttempts(plan.planId, node.nodeId);
              if (node.launchCount > 0 || attempts.length > 0) {
                return yield* failInvalid(
                  `"${node.nodeId}" owns files and has launch history; it can only be marked done through plan_verify_lane with markDone: true. ${rebindHint(node.nodeId, plan.workspacePath)} and then run plan_verify_lane.`,
                );
              }
              if (
                args.notes === undefined ||
                args.notes === null ||
                args.notes.trim().length === 0
              ) {
                return yield* failInvalid(
                  `Adopting file-owning node "${node.nodeId}" as done requires notes describing the evidence.`,
                );
              }
            }
            const transitioned = yield* store.plans.transitionNodeStatus(plan.planId, node.nodeId, {
              status: "done",
              doneVia: "direct",
              ...(attestedSha === undefined ? {} : { attestedSha }),
              ...(args.notes === undefined ? {} : { notes: args.notes }),
              ...guard,
            });
            if (transitioned === null) {
              return yield* failStale("Node execution state changed during transition.", {
                currentRevision: node.revision,
              });
            }
          } else if (from === "running" && to === "failed") {
            if (args.notes === undefined || args.notes === null || args.notes.trim().length === 0) {
              return yield* failInvalid('Transitioning a running node to "failed" requires notes.');
            }
            const transitioned = yield* store.plans.transitionNodeStatus(plan.planId, node.nodeId, {
              status: "failed",
              notes: args.notes,
              ...guard,
            });
            if (transitioned === null) {
              return yield* failStale("Node execution state changed during transition.", {
                currentRevision: node.revision,
              });
            }
            if (node.threadId !== null) planThreads.delete(node.threadId);
          } else if (from === "running" && to === "pending") {
            const reset = yield* store.plans.transitionNodeToPending(plan.planId, node.nodeId, {
              ...(args.notes === undefined ? {} : { notes: args.notes }),
              ...guard,
            });
            if (reset === null) {
              return yield* failStale("Node execution state changed during reset.", {
                currentRevision: node.revision,
              });
            }
            if (node.threadId !== null) planThreads.delete(node.threadId);
          } else if (
            (from === "pending" || from === "failed" || from === "running") &&
            to === "blocked"
          ) {
            if (args.notes === undefined || args.notes === null || args.notes.trim().length === 0) {
              return yield* failInvalid('Transitioning a node to "blocked" requires notes.');
            }
            const transitioned = yield* store.plans.transitionNodeStatus(plan.planId, node.nodeId, {
              status: "blocked",
              notes: args.notes,
              ...guard,
            });
            if (transitioned === null) {
              return yield* failStale("Node execution state changed during transition.", {
                currentRevision: node.revision,
              });
            }
            if (from === "running" && node.threadId !== null) planThreads.delete(node.threadId);
          } else if (from === "blocked" && to === "pending") {
            const reset = yield* store.plans.transitionNodeToPending(plan.planId, node.nodeId, {
              ...(args.notes === undefined ? {} : { notes: args.notes }),
              ...guard,
            });
            if (reset === null) {
              return yield* failStale("Node execution state changed during reset.", {
                currentRevision: node.revision,
              });
            }
          } else if (from === "blocked" && to === "failed") {
            const transitioned = yield* store.plans.transitionNodeStatus(plan.planId, node.nodeId, {
              status: "failed",
              ...(args.notes === undefined ? {} : { notes: args.notes }),
              ...guard,
            });
            if (transitioned === null) {
              return yield* failStale("Node execution state changed during transition.", {
                currentRevision: node.revision,
              });
            }
          } else if (from === "failed" && to === "pending") {
            const reset = yield* store.plans.transitionNodeToPending(plan.planId, node.nodeId, {
              ...(args.notes === undefined ? {} : { notes: args.notes }),
              ...guard,
            });
            if (reset === null) {
              return yield* failStale("Node execution state changed during reset.", {
                currentRevision: node.revision,
              });
            }
          } else if (from === "done" && to === "pending") {
            const dependents = transitiveDependents(node.nodeId, snap.edges);
            const progressed = snap.nodes
              .filter(
                (n) => dependents.has(n.nodeId) && (n.status === "running" || n.status === "done"),
              )
              .map((n) => n.nodeId)
              .toSorted(compareUtf8);
            if (progressed.length > 0) {
              return yield* failConflict(
                "downstream_progressed",
                `Cannot reopen "${node.nodeId}" because downstream nodes are running or done: ${progressed.join(", ")}.`,
                { affected: progressed.slice(0, PLAN_LIMITS.maxConflictItems) },
              );
            }
            const reset = yield* store.plans.transitionNodeToPending(plan.planId, node.nodeId, {
              ...(args.notes === undefined ? {} : { notes: args.notes }),
              ...guard,
            });
            if (reset === null) {
              return yield* failStale("Node execution state changed during reset.", {
                currentRevision: node.revision,
              });
            }
          } else {
            return yield* failInvalid(
              `Transition "${from}" -> "${to}" is not allowed for node "${node.nodeId}".`,
            );
          }
        }

        const updatedSnap = (yield* store.plans.getSnapshot(plan.planId))!;
        const budget =
          normalizedShapeUpdate === null
            ? { snap: updatedSnap, view: buildPlanView(updatedSnap), warning: undefined }
            : yield* enforcePlanViewByteBudget(store, updatedSnap, [args.nodeId]);
        const view = budget.view;
        const updatedNode = view.nodes.find((n) => n.nodeId === args.nodeId)!;
        const warning = joinWarnings(capacityWarning, budget.warning);
        return {
          planId: plan.planId,
          planRevision: budget.snap.plan.revision,
          node: updatedNode,
          view,
          ...(warning === undefined ? {} : { warning }),
        };
      }),
    ),
  );

  const commitUnderChildLock =
    leavingRunning || retryingInactive
      ? withChildCommandLock(
          checkedThreadId,
          Effect.gen(function* () {
            if (checkedThreadId !== null) {
              yield* requireQuiescent(checkedThreadId);
            }
            return yield* commitSqlLocked;
          }),
        )
      : manualBindInfo !== null
        ? withSortedChildCommandLocks(
            rebindingInactiveToOther
              ? [checkedThreadId, manualBindInfo.threadId]
              : [manualBindInfo.threadId],
            Effect.gen(function* () {
              if (rebindingInactiveToOther && checkedThreadId !== null) {
                yield* requireQuiescent(checkedThreadId);
              }
              const liveShellResult = yield* threads
                .getThreadShell(ThreadId.make(manualBindInfo.threadId))
                .pipe(Effect.result);
              if (
                liveShellResult._tag === "Failure" ||
                liveShellResult.success === null ||
                liveShellResult.success.deletedAt !== null
              ) {
                return yield* failInvalid(`Thread ${manualBindInfo.threadId} is no longer live.`);
              }
              const liveWorktree =
                liveShellResult.success.worktreePath === null
                  ? null
                  : yield* resolveRealpathOrSelf(liveShellResult.success.worktreePath);
              if (liveWorktree !== manualBindInfo.worktreePath) {
                return yield* failStale("Child thread worktree changed during manual bind; retry.");
              }
              if (checkedOwnedCount > 0 && liveWorktree === null) {
                return yield* failInvalid(
                  "File-owning nodes require an isolated worktree checkout.",
                );
              }
              return yield* commitSqlLocked;
            }),
          )
        : commitSqlLocked;

  const result = needsThreadLocks
    ? yield* withSortedThreadLocks(store, lockThreadIds, commitUnderChildLock)
    : yield* commitUnderChildLock;

  publishPlan(args.rootThreadId);
  return result;
});

export const removePlanNode = Effect.fn("OrchPlan.removePlanNode")(function* (args: {
  readonly rootThreadId: string;
  readonly planId?: string | undefined;
  readonly expectedRevision?: number | undefined;
  readonly nodeId: string;
}) {
  const res = yield* runShapeBatch({
    rootThreadId: args.rootThreadId,
    planId: args.planId,
    expectedRevision: args.expectedRevision,
    ops: [{ op: "remove", nodeId: args.nodeId }],
    prefixErrors: false,
  });
  return {
    planId: res.planId,
    planRevision: res.planRevision,
    removedNodeId: res.removedNodeIds[0]!,
    view: res.view,
  };
});

export const updatePlanPolicy = Effect.fn("OrchPlan.updatePlanPolicy")(function* (args: {
  readonly rootThreadId: string;
  readonly planId?: string | undefined;
  readonly expectedRevision?: number | undefined;
  readonly policy: Policy;
}) {
  const store = yield* OrchStore;
  const normalized = yield* validatePolicyInput(args.policy);
  const updated = yield* store.withPlanLock(
    args.rootThreadId,
    store.transaction(
      Effect.gen(function* () {
        const { plan } = yield* requireLiveRootAndPlan(store, args.rootThreadId, args.planId);
        if (args.expectedRevision !== undefined && plan.revision !== args.expectedRevision) {
          return yield* failStale("Plan changed since you read it.", {
            currentRevision: plan.revision,
          });
        }
        const updatedPlan = (yield* store.plans.updatePolicy(plan.planId, normalized))!;
        const afterSnap = (yield* store.plans.getSnapshot(updatedPlan.planId))!;
        const budgeted = yield* enforcePlanViewByteBudget(store, afterSnap);
        return {
          plan: budgeted.snap.plan,
          warning: budgeted.warning,
        };
      }),
    ),
  );
  publishPlan(args.rootThreadId);
  return {
    planId: updated.plan.planId,
    planRevision: updated.plan.revision,
    policy: updated.plan.policy,
    policyRevision: updated.plan.policyRevision,
    ...(updated.warning !== undefined ? { warning: updated.warning } : {}),
  };
});

export const addPlanFinding = Effect.fn("OrchPlan.addPlanFinding")(function* (args: {
  readonly rootThreadId: string;
  readonly callerId: string;
  readonly planId?: string | undefined;
  readonly source: string;
  readonly severity: PlanFindingSeverity;
  readonly summary: string;
  readonly nodeId?: string | undefined;
  readonly note?: string | null | undefined;
}) {
  const store = yield* OrchStore;
  if (args.summary.trim().length === 0) {
    return yield* failInvalid("Finding summary must not be blank.");
  }
  const result = yield* store.withPlanLock(
    args.rootThreadId,
    store.transaction(
      Effect.gen(function* () {
        const { plan } = yield* requireLiveRootAndPlan(store, args.rootThreadId, args.planId);
        const { counts } = yield* store.plans.listFindings(plan.planId, { limit: 1 });
        if (counts.open + counts.assigned >= PLAN_LIMITS.maxFindings) {
          return yield* failInvalid(
            `Plan already has ${PLAN_LIMITS.maxFindings} open or assigned findings; close some first.`,
          );
        }
        const snap = (yield* store.plans.getSnapshot(plan.planId))!;
        if (args.nodeId !== undefined) {
          const target = snap.nodes.find((n) => n.nodeId === args.nodeId);
          if (target === undefined) {
            return yield* failNotFound(`Node "${args.nodeId}" not found.`);
          }
          if (target.kind === "decision") {
            return yield* failInvalid(FINDING_ON_DECISION_MSG);
          }
          if (target.status === "done") {
            return yield* failInvalid(
              `Cannot attach open finding to done node "${target.nodeId}"; reopen the node first or attach the finding to the review node.`,
            );
          }
        }
        const created = yield* store.plans.addFinding(plan.planId, {
          source: args.source,
          severity: args.severity,
          summary: args.summary,
          nodeId: args.nodeId ?? null,
          status: args.nodeId !== undefined ? "assigned" : "open",
          note: args.note ?? null,
          createdBy: args.callerId,
        });
        const budget = yield* enforcePlanViewByteBudget(
          store,
          (yield* store.plans.getSnapshot(plan.planId))!,
        );
        const { view } = budget;
        const finding = view.findings.find((f) => f.findingId === created.findingId)!;
        return {
          planId: plan.planId,
          planRevision: budget.snap.plan.revision,
          finding,
          view,
          ...(budget.warning === undefined ? {} : { warning: budget.warning }),
        };
      }),
    ),
  );
  publishPlan(args.rootThreadId);
  return result;
});

export const updatePlanFinding = Effect.fn("OrchPlan.updatePlanFinding")(function* (args: {
  readonly rootThreadId: string;
  readonly callerId: string;
  readonly planId?: string | undefined;
  readonly expectedRevision?: number | undefined;
  readonly findingId: string;
  readonly nodeId?: string | undefined;
  readonly status?: PlanFindingStatus | undefined;
  readonly note?: string | null | undefined;
}) {
  const store = yield* OrchStore;
  if (args.status === "owner_deferred") {
    return yield* failForbidden(
      "Findings can only be deferred by the owner when resolving a decision in the Ops dock.",
    );
  }
  const result = yield* store.withPlanLock(
    args.rootThreadId,
    store.transaction(
      Effect.gen(function* () {
        const { plan } = yield* requireLiveRootAndPlan(store, args.rootThreadId, args.planId);
        const snap = (yield* store.plans.getSnapshot(plan.planId))!;
        const finding =
          snap.findings.find((f) => f.findingId === args.findingId) ??
          (yield* store.plans.getFinding(plan.planId, args.findingId)) ??
          undefined;
        if (finding === undefined) {
          return yield* failNotFound(`Finding "${args.findingId}" not found.`);
        }
        if (args.expectedRevision !== undefined && finding.revision !== args.expectedRevision) {
          return yield* failStale("Finding changed since you read it.", {
            currentRevision: finding.revision,
          });
        }
        if (finding.status === "owner_deferred") {
          return yield* failForbidden(
            "Owner-deferred findings can only be reopened by the owner in the Ops dock.",
          );
        }

        const nextNodeId = args.nodeId !== undefined ? args.nodeId : finding.nodeId;
        const nextStatus = args.status ?? finding.status;

        if (args.nodeId !== undefined) {
          const target = snap.nodes.find((n) => n.nodeId === args.nodeId);
          if (target === undefined) {
            return yield* failNotFound(`Node "${args.nodeId}" not found.`);
          }
          if (target.kind === "decision") {
            return yield* failInvalid(FINDING_ON_DECISION_MSG);
          }
          if ((nextStatus === "open" || nextStatus === "assigned") && target.status === "done") {
            return yield* failInvalid(
              `Cannot attach open finding to done node "${target.nodeId}"; reopen the node first or attach the finding to the review node.`,
            );
          }
        }

        if (nextStatus === "assigned" && nextNodeId === null) {
          return yield* failInvalid('Status "assigned" requires a nodeId.');
        }

        let closedBy: string | null | undefined;
        let nextNote = args.note;
        if (nextStatus === "verified_closed") {
          if (args.note === undefined || args.note === null || args.note.trim().length === 0) {
            return yield* failInvalid('Closing a finding as "verified_closed" requires a note.');
          }
          closedBy = args.callerId;
        } else if (finding.status === "verified_closed" && nextStatus === "open") {
          if (nextNodeId !== null) {
            const target = snap.nodes.find((n) => n.nodeId === nextNodeId);
            if (target?.status === "done") {
              return yield* failInvalid(
                `Cannot reopen finding on done node "${nextNodeId}"; reopen the node first.`,
              );
            }
          }
          closedBy = null;
        } else if (finding.status === "verified_closed" && nextStatus === "assigned") {
          if (nextNodeId !== null) {
            const target = snap.nodes.find((n) => n.nodeId === nextNodeId);
            if (target?.status === "done") {
              return yield* failInvalid(`Cannot assign finding to done node "${nextNodeId}".`);
            }
          }
          closedBy = null;
        }

        yield* store.plans
          .updateFinding(plan.planId, finding.findingId, {
            ...(args.nodeId === undefined ? {} : { nodeId: args.nodeId }),
            ...(args.status === undefined ? {} : { status: args.status }),
            ...(nextNote === undefined ? {} : { note: nextNote }),
            ...(closedBy === undefined ? {} : { closedBy }),
          })
          .pipe(
            Effect.catchTags({
              OrchStoreError: (error) => {
                const limit = planFindingsLimitOf(error);
                return limit === null
                  ? Effect.fail(error)
                  : failInvalid(
                      `Cannot reopen finding: active findings would exceed the limit of ${limit.limit}.`,
                    );
              },
            }),
          );

        const budget = yield* enforcePlanViewByteBudget(
          store,
          (yield* store.plans.getSnapshot(plan.planId))!,
        );
        const { view } = budget;
        const updatedFinding =
          view.findings.find((f) => f.findingId === finding.findingId) ??
          findingViewOf((yield* store.plans.getFinding(plan.planId, finding.findingId))!);
        return {
          planId: plan.planId,
          planRevision: budget.snap.plan.revision,
          finding: updatedFinding,
          view,
          ...(budget.warning === undefined ? {} : { warning: budget.warning }),
        };
      }),
    ),
  );
  publishPlan(args.rootThreadId);
  return result;
});

export const addPlanDecision = Effect.fn("OrchPlan.addPlanDecision")(function* (args: {
  readonly rootThreadId: string;
  readonly callerId: string;
  readonly canGate: boolean;
  readonly planId?: string | undefined;
  readonly expectedRevision?: number | undefined;
  readonly question: string;
  readonly context?: string | undefined;
  readonly supersedesDecisionId?: string | undefined;
  readonly options?: ReadonlyArray<DecisionOption> | undefined;
  readonly linkedFindingIds?: ReadonlyArray<string> | undefined;
  readonly nodeId?: string | undefined;
  readonly title?: string | undefined;
  readonly dependsOn?: ReadonlyArray<string> | undefined;
  readonly gates?: ReadonlyArray<string> | undefined;
  readonly sortKey?: number | undefined;
}) {
  const store = yield* OrchStore;
  const question = args.question.trim();
  if (question.length === 0 || question.length > PLAN_LIMITS.maxDecisionQuestion) {
    return yield* failInvalid(
      `Decision question must be 1..${PLAN_LIMITS.maxDecisionQuestion} characters.`,
    );
  }
  const trimmedContext = args.context?.trim();
  const context =
    trimmedContext === undefined || trimmedContext.length === 0 ? null : trimmedContext;
  if (context !== null && context.length > PLAN_LIMITS.maxDecisionContext) {
    return yield* failInvalid(
      `Decision context must be at most ${PLAN_LIMITS.maxDecisionContext} characters.`,
    );
  }
  const gates = [...new Set(args.gates ?? [])].toSorted(compareUtf8);
  if (gates.length > 0 && !args.canGate) {
    return yield* failForbidden("Only the orchestration root can attach decision gates to nodes.");
  }
  const options = args.options ?? [];
  const seenOptionIds = new Set<string>();
  for (const option of options) {
    if (seenOptionIds.has(option.id)) {
      return yield* failInvalid(`Duplicate decision option id "${option.id}".`);
    }
    seenOptionIds.add(option.id);
  }
  const linkedFindingIds = [...new Set(args.linkedFindingIds ?? [])].toSorted(compareUtf8);
  const requestedDeps = [...new Set(args.dependsOn ?? [])];
  if (requestedDeps.length > PLAN_LIMITS.maxDependsOnPerNode) {
    return yield* failInvalid(`dependsOn exceeds ${PLAN_LIMITS.maxDependsOnPerNode} items.`);
  }

  const result = yield* store.withPlanLock(
    args.rootThreadId,
    store.transaction(
      Effect.gen(function* () {
        const { plan } = yield* requireLiveRootAndPlan(store, args.rootThreadId, args.planId);
        if (args.expectedRevision !== undefined && plan.revision !== args.expectedRevision) {
          return yield* failStale("Plan changed since you read it.", {
            currentRevision: plan.revision,
          });
        }
        const capacity = yield* ensureCapacity(
          store,
          (yield* store.plans.getSnapshot(plan.planId))!,
          { addedNodes: 1, addedDecisions: 1, addedEdges: requestedDeps.length + gates.length },
        );
        const snap = capacity.snap;
        const aliases = yield* store.plans.listCompactedAliases(plan.planId);
        const deps = [...new Set(requestedDeps.map((dep) => aliases.get(dep) ?? dep))].toSorted(
          compareUtf8,
        );
        if (snap.decisions.length >= PLAN_LIMITS.maxDecisions) {
          return yield* failInvalid(`Plan already has ${PLAN_LIMITS.maxDecisions} decisions.`);
        }
        const pendingCount = snap.decisions.filter((d) => d.status === "pending").length;
        if (pendingCount >= PLAN_LIMITS.maxPendingDecisionsAgent) {
          return yield* failInvalid(
            `${PLAN_LIMITS.maxPendingDecisionsAgent} owner decisions are already pending.`,
          );
        }
        if (
          args.supersedesDecisionId !== undefined &&
          (yield* store.plans.getDecision(plan.planId, args.supersedesDecisionId)) === null
        ) {
          return yield* failInvalid(
            `Superseded decision "${args.supersedesDecisionId}" does not exist in this plan.`,
          );
        }

        const nodeId = args.nodeId ?? `decision-d${plan.nextDecision}`;
        if (snap.nodes.some((n) => n.nodeId === nodeId) || aliases.has(nodeId)) {
          return yield* failInvalid(`Node "${nodeId}" already exists in this plan.`);
        }
        if (deps.includes(nodeId) || gates.includes(nodeId)) {
          return yield* failInvalid(`Decision node "${nodeId}" cannot reference itself.`);
        }
        const nodeById = new Map(snap.nodes.map((n) => [n.nodeId, n] as const));
        for (const dep of deps) {
          const depNode = nodeById.get(dep);
          if (depNode === undefined) {
            return yield* failInvalid(`Prerequisite node "${dep}" does not exist in this plan.`);
          }
          if (
            depNode.status === "running" &&
            (depNode.threadId === args.callerId || depNode.reuseThreadId === args.callerId)
          ) {
            return yield* failInvalid(
              `Cannot list your own running node "${dep}" in dependsOn; omit "${dep}" from dependsOn or complete it first.`,
            );
          }
        }
        const incompletePrereqIds = incompletePrerequisitesForNode(
          [
            ...toGateNodes(snap.nodes),
            {
              nodeId,
              kind: "decision",
              status: "pending",
            },
          ],
          [...toGateEdges(snap.edges), ...deps.map((dependsOn) => ({ nodeId, dependsOn }))],
          nodeId,
        );
        const incompletePrereqs = incompletePrereqIds
          .map((depId) => nodeById.get(depId))
          .filter((depNode): depNode is PlanNodeRow => depNode !== undefined);
        const warning =
          incompletePrereqs.length > 0
            ? `Prerequisites not yet done: ${incompletePrereqs.map((n) => `${n.nodeId} (${n.status})`).join(", ")}. The owner can resolve this decision immediately, while downstream nodes gated by this decision will still wait until those prerequisites finish.`
            : undefined;
        for (const gated of gates) {
          const target = nodeById.get(gated);
          if (target === undefined) {
            return yield* failInvalid(`Gated node "${gated}" does not exist in this plan.`);
          }
          if (target.status === "running" || target.status === "done") {
            return yield* failInvalid(
              `Cannot gate ${target.status} node "${gated}"; only idle nodes can be gated.`,
            );
          }
          if (target.kind === "decision") {
            const targetDec = snap.decisions.find((d) => d.nodeId === target.nodeId);
            if (targetDec !== undefined && targetDec.status === "pending") {
              return yield* failForbidden(
                `${targetDec.decisionId}'s prerequisites are fixed until the owner answers.`,
              );
            }
          }
          const existingPrereqCount = snap.edges.filter((e) => e.nodeId === gated).length;
          if (existingPrereqCount + 1 > PLAN_LIMITS.maxDependsOnPerNode) {
            return yield* failInvalid(
              `Gating node "${gated}" would exceed ${PLAN_LIMITS.maxDependsOnPerNode} prerequisites.`,
            );
          }
        }
        const findingIds = new Set(snap.findings.map((f) => f.findingId));
        for (const fid of linkedFindingIds) {
          // The snapshot caps closed findings, so older ones are looked up directly.
          if (!findingIds.has(fid) && (yield* store.plans.getFinding(plan.planId, fid)) === null) {
            return yield* failInvalid(`Linked finding "${fid}" does not exist in this plan.`);
          }
        }

        const nextEdgeCount = snap.edges.length + deps.length + gates.length;
        yield* checkGraphLimits(
          [
            ...snap.nodes,
            {
              kind: "decision",
              status: "pending",
              ownedFiles: [],
              produces: [],
              consumes: [],
            },
          ],
          nextEdgeCount,
        );

        const gateOptions = {
          ambientFiles: snap.plan.ambientFiles,
          landedProducers: snap.landedProducers,
        };
        const beforeGate = validatePlanGate1(
          toGateNodes(snap.nodes),
          toGateEdges(snap.edges),
          toGateFindings(snap.findings),
          gateOptions,
        );
        const afterGate = validatePlanGate1(
          [
            ...toGateNodes(snap.nodes),
            {
              nodeId,
              kind: "decision",
              status: "pending",
              ownedFiles: [],
              interfacesProduced: [],
              interfacesConsumed: [],
              sortKey: args.sortKey ?? snap.nodes.length,
            },
          ],
          [
            ...toGateEdges(snap.edges),
            ...deps.map((dependsOn) => ({ nodeId, dependsOn })),
            ...gates.map((gated) => ({ nodeId: gated, dependsOn: nodeId })),
          ],
          toGateFindings(snap.findings),
          gateOptions,
        );
        yield* enforceGateWrite(beforeGate, afterGate);

        const title = truncateCodeUnits(
          (args.title ?? question).trim() || nodeId,
          PLAN_LIMITS.maxNodeTitle,
        );
        const created = yield* store.plans.addDecision(plan.planId, {
          nodeId,
          title,
          question,
          context,
          supersedesDecisionId: args.supersedesDecisionId ?? null,
          options,
          linkedFindingIds,
          dependsOn: deps,
          gates,
          sortKey: args.sortKey,
          createdBy: args.callerId,
        });
        const budget = yield* enforcePlanViewByteBudget(
          store,
          (yield* store.plans.getSnapshot(plan.planId))!,
        );
        const { view } = budget;
        const decision = view.decisions.find((d) => d.decisionId === created.decision.decisionId)!;
        const node = view.nodes.find((n) => n.nodeId === created.node.nodeId)!;
        const allWarnings = joinWarnings(capacity.warning, warning, budget.warning);
        return {
          planId: plan.planId,
          planRevision: budget.snap.plan.revision,
          decision,
          node,
          view,
          ...(allWarnings === undefined ? {} : { warning: allWarnings }),
        };
      }),
    ),
  );
  publishPlanAndDecisions(args.rootThreadId);
  return result;
});

export const readActiveSnapshotChecked = Effect.fn("OrchPlan.readActiveSnapshotChecked")(function* (
  rootThreadId: string,
  expectedPlanId?: string,
) {
  const store = yield* OrchStore;
  const snap = yield* store.plans.getActiveSnapshot(rootThreadId);
  if (expectedPlanId !== undefined && (snap === null || snap.plan.planId !== expectedPlanId)) {
    return yield* failStale("Plan is no longer active.", {
      currentPlanId: snap?.plan.planId ?? null,
    });
  }
  return snap;
});

export const getPlanTree = Effect.fn("OrchPlan.getPlanTree")(function* (
  rootThreadId: string,
  planId?: string,
  options?: { readonly includeDone?: boolean | undefined },
) {
  yield* recoverStalePlanClaimsForRoot(rootThreadId);
  const snap = yield* readActiveSnapshotChecked(rootThreadId, planId);
  if (snap === null) {
    return {
      planId: null as string | null,
      tree: "No active plan.",
      view: emptyPlanView(),
    };
  }
  const view = buildPlanView(snap);
  const gateNodes = toGateNodes(snap.nodes);
  const gateEdges = toGateEdges(snap.edges);
  const gate = validatePlanGate1(gateNodes, gateEdges, toGateFindings(snap.findings), {
    ambientFiles: snap.plan.ambientFiles,
    landedProducers: snap.landedProducers,
  });
  const ready = readySet(gateNodes, gateEdges, gate);
  const heldBy = new Map<string, PlanTreeHoldInfo>();
  for (const item of ready.withheld) {
    heldBy.set(item.nodeId, {
      heldBy: item.runningNodeId,
      reason: item.reason,
      ...(item.key === undefined ? {} : { key: item.key }),
    });
  }
  const tree = renderPlanTree({
    planId: snap.plan.planId,
    title: snap.plan.title,
    revision: snap.plan.revision,
    nodes: snap.nodes.map((n) => ({
      nodeId: n.nodeId,
      title: n.title,
      kind: n.kind,
      status: n.status,
      sortKey: n.sortKey,
      ownedFiles: n.ownedFiles,
      threadId: n.threadId,
      baseCommitSha: n.baseCommitSha,
      baseSource: n.baseSource,
      verifiedHeadSha: n.verifiedHeadSha,
      exclusiveResource: n.exclusiveResource,
      reviewPending: n.reviewPending,
    })),
    edges: snap.edges.map((e) => ({ nodeId: e.nodeId, dependsOn: e.dependsOn })),
    counts: view.counts,
    readyNodeIds: ready.ready,
    heldBy,
    includeDone: options?.includeDone === true,
    findings: snap.findings.map((f) => ({
      findingId: f.findingId,
      severity: f.severity,
      summary: f.summary,
      nodeId: f.nodeId,
      status: f.status,
    })),
    decisions: snap.decisions.map((d) => ({
      decisionId: d.decisionId,
      nodeId: d.nodeId,
      status: d.status,
      question: d.question,
    })),
  });
  return { planId: snap.plan.planId, planRevision: snap.plan.revision, tree, view };
});

export interface PlanHeldNode {
  readonly nodeId: string;
  readonly heldBy: string;
  readonly reason: "files" | "slot" | "resource";
  readonly key?: string;
}

export const getPlanReady = Effect.fn("OrchPlan.getPlanReady")(function* (
  rootThreadId: string,
  planId?: string,
) {
  yield* recoverStalePlanClaimsForRoot(rootThreadId);
  const snap = yield* readActiveSnapshotChecked(rootThreadId, planId);
  if (snap === null) {
    return {
      planId: null as string | null,
      ready: [] as ReadonlyArray<PlanNodeView>,
      held: [] as ReadonlyArray<PlanHeldNode>,
      view: emptyPlanView(),
    };
  }
  const view = buildPlanView(snap);
  const gateNodes = toGateNodes(snap.nodes);
  const gateEdges = toGateEdges(snap.edges);
  const gate = validatePlanGate1(gateNodes, gateEdges, toGateFindings(snap.findings), {
    ambientFiles: snap.plan.ambientFiles,
    landedProducers: snap.landedProducers,
  });
  const readyRes = readySet(gateNodes, gateEdges, gate);
  const held: ReadonlyArray<PlanHeldNode> = readyRes.withheld.map((w) => ({
    nodeId: w.nodeId,
    heldBy: w.runningNodeId,
    reason: w.reason,
    ...(w.key === undefined ? {} : { key: w.key }),
  }));
  if (readyRes.withheld.some((w) => w.reason === "files")) {
    yield* Effect.logWarning("Plan readySet withheld overlapping or unmemoized pairs.", {
      planId: snap.plan.planId,
      withheld: readyRes.withheld,
    });
  }
  const nodeRowById = new Map(snap.nodes.map((n) => [n.nodeId, n] as const));
  const nodeViewById = new Map(view.nodes.map((n) => [n.nodeId, n] as const));
  const readyNodes = readyRes.ready
    .filter((id) => {
      const row = nodeRowById.get(id);
      return row !== undefined && isNodeApproved(row);
    })
    .map((id) => nodeViewById.get(id))
    .filter((n): n is PlanNodeView => n !== undefined);
  return {
    planId: snap.plan.planId,
    planRevision: snap.plan.revision,
    ready: readyNodes,
    held,
    view,
  };
});

export const getPlanValidate = Effect.fn("OrchPlan.getPlanValidate")(function* (
  rootThreadId: string,
  planId?: string,
) {
  const snap = yield* readActiveSnapshotChecked(rootThreadId, planId);
  if (snap === null) {
    const empty = emptyPlanView();
    return { planId: null as string | null, gate: empty.gate, counts: empty.counts };
  }
  const view = buildPlanView(snap);
  return {
    planId: snap.plan.planId,
    planRevision: snap.plan.revision,
    gate: view.gate,
    counts: view.counts,
  };
});

export const getPlanBrief = Effect.fn("OrchPlan.getPlanBrief")(function* (
  rootThreadId: string,
  nodeId: string,
  planId?: string,
) {
  const snap = yield* readActiveSnapshotChecked(rootThreadId, planId);
  if (snap === null) {
    return yield* failNotFound("No active plan for this orchestration tree.");
  }
  const nodeRow = snap.nodes.find((n) => n.nodeId === nodeId);
  if (nodeRow === undefined) {
    return yield* failNotFound(`Node "${nodeId}" not found.`);
  }
  const brief = yield* renderBriefFromSnapshot(
    yield* OrchStore,
    snap,
    nodeId,
    yield* readWorkspaceBranch(snap.plan),
  );
  const view = buildPlanView(snap);
  const node = view.nodes.find((n) => n.nodeId === nodeId)!;
  return { planId: snap.plan.planId, planRevision: snap.plan.revision, brief, node };
});

export const getPlanCoverage = Effect.fn("OrchPlan.getPlanCoverage")(function* (
  rootThreadId: string,
  planId?: string,
) {
  const snap = yield* readActiveSnapshotChecked(rootThreadId, planId);
  if (snap === null) {
    const empty = emptyPlanView();
    return {
      planId: null as string | null,
      findings: [] as ReadonlyArray<FindingView>,
      counts: empty.counts,
    };
  }
  const view = buildPlanView(snap);
  return {
    planId: snap.plan.planId,
    planRevision: snap.plan.revision,
    findings: view.findings,
    counts: view.counts,
  };
});

export const getPlanDecisions = Effect.fn("OrchPlan.getPlanDecisions")(function* (
  rootThreadId: string,
  planId?: string,
) {
  const snap = yield* readActiveSnapshotChecked(rootThreadId, planId);
  if (snap === null) {
    const empty = emptyPlanView();
    return {
      planId: null as string | null,
      decisions: [] as ReadonlyArray<DecisionView>,
      counts: empty.counts,
    };
  }
  const view = buildPlanView(snap);
  return {
    planId: snap.plan.planId,
    planRevision: snap.plan.revision,
    decisions: view.decisions,
    counts: view.counts,
  };
});

const readWorkspaceBranch = Effect.fn("OrchPlan.readWorkspaceBranch")(function* (plan: PlanRow) {
  if (plan.workspacePath === null) return null;
  const vcsOpt = yield* Effect.serviceOption(VcsProcess.VcsProcess);
  if (Option.isNone(vcsOpt)) return null;
  const res = yield* runRawGit({
    operation: "OrchPlan.readWorkspaceBranch",
    cwd: plan.workspacePath,
    args: ["--no-optional-locks", "symbolic-ref", "--quiet", "--short", "HEAD"],
    maxOutputBytes: SMALL_GIT_OUTPUT_BYTES,
  }).pipe(
    Effect.provideService(VcsProcess.VcsProcess, vcsOpt.value),
    Effect.orElseSucceed(() => null),
  );
  return res?.exitCode === 0 ? res.stdout.toString("utf8").trim() : null;
});

const renderBriefFromSnapshot = Effect.fn("OrchPlan.renderBriefFromSnapshot")(function* (
  store: OrchStore["Service"],
  snap: PlanSnapshot,
  nodeId: string,
  workspaceBranch: string | null = null,
) {
  const consumes = snap.nodes.find((n) => n.nodeId === nodeId)?.consumes ?? [];
  const compactedProducers =
    consumes.length === 0 || snap.compactedCount === 0
      ? []
      : yield* store.plans.listCompactedProducers(snap.plan.planId, consumes);
  return renderPlanBrief({
    compactedProducers,
    planId: snap.plan.planId,
    planTitle: snap.plan.title,
    nodeId,
    ...(snap.plan.workspacePath === null
      ? {}
      : { workspace: { path: snap.plan.workspacePath, branch: workspaceBranch } }),
    nodes: snap.nodes.map((n) => ({
      nodeId: n.nodeId,
      title: n.title,
      kind: n.kind,
      status: n.status,
      ownedFiles: n.ownedFiles,
      produces: n.produces,
      consumes: n.consumes,
      allowEmpty: n.allowEmpty,
      baseCommitSha: n.baseCommitSha,
      baseSource: n.baseSource,
      verifiedHeadSha: n.verifiedHeadSha,
      verifiedCommitSha:
        n.stampId === null
          ? null
          : (snap.stamps.find((s) => s.nodeId === n.nodeId && s.stampId === n.stampId)
              ?.verifiedCommitSha ?? null),
      attestedSha: n.attestedSha,
      artifactPath: n.artifactPath,
      notes: n.notes,
      spec: n.spec,
      launchCount: n.launchCount,
      sortKey: n.sortKey,
      exclusiveResource: n.exclusiveResource,
    })),
    edges: snap.edges.map((e) => ({ nodeId: e.nodeId, dependsOn: e.dependsOn })),
    findings: snap.findings.map((f) => ({
      findingId: f.findingId,
      severity: f.severity,
      summary: f.summary,
      nodeId: f.nodeId,
      status: f.status,
    })),
    policy: snap.plan.policy,
  });
});

const encodeVerifyStats = (stats: PlanVerifyResult["stats"]): string =>
  truncateCodeUnits(JSON.stringify(stats), 2000);

const emptyVerifyResult = (
  node: PlanNodeRow,
  policyError: PlanVerifyResult["policyErrors"][number],
): PlanVerifyResult => ({
  ok: false,
  nodeId: node.nodeId,
  launchAttemptId: node.launchAttemptId,
  base: node.baseCommitSha,
  baseSource: node.baseSource,
  head: null,
  diffHash: null,
  changed: [],
  changedCount: 0,
  strays: [],
  straysCount: 0,
  dirty: [],
  dirtyCount: 0,
  violations: [],
  violationsCount: 0,
  policyErrors: [policyError],
  policyErrorsCount: 1,
  stats: {
    changedCount: 0,
    scannedFiles: 0,
    totalBytes: 0,
    unscanned: [],
    unscannedCount: 0,
    binary: [],
    binaryCount: 0,
  },
  stamped: false,
  done: false,
});

export interface VerifyPlanLaneArgs {
  readonly rootThreadId: string;
  readonly callerId: string;
  readonly nodeId: string;
  readonly planId?: string | undefined;
  readonly expectedRevision?: number | undefined;
  readonly baseRef?: string | undefined;
  readonly markDone?: boolean | undefined;
  readonly hooks?: VerifyCheckoutDiffHooks | undefined;
  readonly policyWorkerOptions?: PolicyScanOptions | undefined;
}

type SharedLateFailure = {
  readonly code: "lane_active" | "checkout_changed" | "workspace_invalid";
  readonly detail: string;
  readonly dirty?: ReadonlyArray<string>;
};

const verifySharedPlanLane = Effect.fn("OrchPlan.verifySharedPlanLane")(function* (
  args: VerifyPlanLaneArgs,
  initial: { readonly plan: PlanRow; readonly node: PlanNodeRow },
) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const vcsOpt = yield* Effect.serviceOption(VcsProcess.VcsProcess);
  const fsOpt = yield* Effect.serviceOption(FileSystem.FileSystem);
  if (Option.isNone(vcsOpt) || Option.isNone(fsOpt)) {
    return yield* failInvalid("git is unavailable here");
  }
  if (args.baseRef !== undefined) {
    return yield* failInvalid("baseRef is not used in shared-workspace plans.");
  }
  const provideGit = <A, E>(
    effect: Effect.Effect<A, E, VcsProcess.VcsProcess | FileSystem.FileSystem>,
  ) =>
    effect.pipe(
      Effect.provideService(VcsProcess.VcsProcess, vcsOpt.value),
      Effect.provideService(FileSystem.FileSystem, fsOpt.value),
    );

  const early = Effect.fn("OrchPlan.verifySharedPlanLane.early")(function* (
    planId: string,
    node: PlanNodeRow,
    error: PlanVerifyResult["policyErrors"][number],
  ) {
    const snap = (yield* store.plans.getSnapshot(planId))!;
    const view = buildPlanView(snap);
    return {
      planId,
      planRevision: snap.plan.revision,
      verify: { ...emptyVerifyResult(node, error), mode: "shared" as const },
      node: view.nodes.find((n) => n.nodeId === node.nodeId)!,
    };
  });

  let current = initial;
  const expected = sharedWorkspaceOf(current.plan)!;
  const auth = yield* authorizeWorkspaceResult(args.rootThreadId, expected.path, expected);
  if (!auth.ok) {
    return yield* early(current.plan.planId, current.node, {
      code: "workspace_invalid",
      detail: auth.detail,
    });
  }
  const workspace = auth.workspace;

  if (current.node.worktreePath === null) {
    yield* pinPlanNodeWorktree({
      rootThreadId: args.rootThreadId,
      planId: current.plan.planId,
      nodeId: current.node.nodeId,
      launchAttemptId: current.node.launchAttemptId!,
      threadId: current.node.threadId!,
    });
    const reread = yield* store.withPlanLock(
      args.rootThreadId,
      requireLiveRootAndPlan(store, args.rootThreadId, current.plan.planId).pipe(
        Effect.flatMap(({ plan }) =>
          store.plans
            .getNode(plan.planId, current.node.nodeId)
            .pipe(Effect.map((node) => ({ plan, node }))),
        ),
      ),
    );
    if (reread.node === null) return yield* failNotFound(`Node "${args.nodeId}" not found.`);
    current = { plan: reread.plan, node: reread.node };
  }
  if (current.node.worktreePath !== workspace.path) {
    return yield* early(current.plan.planId, current.node, {
      code: "workspace_invalid",
      detail: "The bound thread's checkout is not the plan workspace.",
    });
  }
  const baseTree = current.node.baseTree;
  if (baseTree === null || current.node.baseCommitSha === null || current.node.claimedAt === null) {
    return yield* early(current.plan.planId, current.node, {
      code: "baseline_lost",
      detail: "The node has no recorded base tree; reset the node and relaunch.",
    });
  }

  const S = {
    planId: current.plan.planId,
    nodeId: current.node.nodeId,
    nodeRevision: current.node.revision,
    launchAttemptId: current.node.launchAttemptId!,
    baseCommitSha: current.node.baseCommitSha,
    baseTree,
    claimedAt: current.node.claimedAt,
    policyRevision: current.plan.policyRevision,
    policy: current.plan.policy,
    ownedFiles: current.node.ownedFiles,
    allowEmpty: current.node.allowEmpty,
    threadId: current.node.threadId!,
  };
  const selfBound = S.threadId === args.rootThreadId;

  const boundCheckout = Effect.fn("OrchPlan.verifySharedPlanLane.boundCheckout")(function* () {
    const shell = yield* threads
      .getThreadShell(ThreadId.make(S.threadId))
      .pipe(Effect.orElseSucceed(() => null));
    return yield* effectiveCheckoutOf(shell);
  });
  if ((yield* boundCheckout()) !== workspace.path) {
    return yield* early(S.planId, current.node, {
      code: "workspace_invalid",
      detail: "The bound thread's checkout is not the plan workspace.",
    });
  }

  const verifyTime = DateTime.formatIso(yield* DateTime.now);
  const attempts = yield* store.plans.listOverlappingAttempts(S.planId, {
    excludeNodeId: S.nodeId,
    claimedAt: S.claimedAt,
    verifyTime,
  });
  const planSnap = (yield* store.plans.getSnapshot(S.planId))!;
  const outcome = yield* provideGit(
    verifySharedWorkspace({
      nodeId: S.nodeId,
      launchAttemptId: S.launchAttemptId,
      workspacePath: workspace.path,
      baseTree: S.baseTree,
      baseCommitSha: S.baseCommitSha,
      baseSource: current.node.baseSource,
      ownedFiles: S.ownedFiles,
      ambientFiles: current.plan.ambientFiles,
      foreignOwned: attempts.map((attempt) => attempt.ownedFiles),
      idleOwned: planSnap.nodes
        .filter((n) => n.nodeId !== S.nodeId && n.ownedFiles.length > 0)
        .map((n) => n.ownedFiles),
      allowEmpty: S.allowEmpty,
      policy: S.policy,
      ...(selfBound
        ? {}
        : {
            checkChildState: () =>
              isChildQuiescent(S.threadId).pipe(
                Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
                Effect.map((state) => ({
                  quiescent: state.quiescent,
                  worktreePath: state.worktreePath,
                  threadLink: linkOf(S.threadId),
                })),
              ),
          }),
      ...(args.hooks === undefined ? {} : { hooks: args.hooks }),
      ...(args.policyWorkerOptions === undefined
        ? {}
        : { policyWorkerOptions: args.policyWorkerOptions }),
    }),
  );
  const verifyResult = outcome.result;

  const committed = yield* withSortedThreadLocks(
    store,
    [args.rootThreadId, S.threadId],
    withChildCommandLock(
      selfBound ? null : S.threadId,
      Effect.gen(function* () {
        let lateFailure: SharedLateFailure | null = null;
        const verifiedTree = outcome.tree;
        const verifiedCommit = outcome.commit;
        if (verifyResult.ok && verifiedTree !== null && verifiedCommit !== null) {
          if (!selfBound) {
            const finalChild = yield* isChildQuiescent(S.threadId).pipe(
              Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
            );
            if (!finalChild.quiescent) {
              lateFailure = {
                code: "lane_active",
                detail:
                  finalChild.reason === "shell_unreadable"
                    ? `Could not verify that ${linkOf(S.threadId)} has stopped before committing verification.`
                    : `${linkOf(S.threadId)} is still running; cancel it before verifying.`,
              };
            }
          }
          if (lateFailure === null) {
            const reauth = yield* authorizeWorkspaceResult(
              args.rootThreadId,
              expected.path,
              expected,
            );
            if (!reauth.ok) {
              lateFailure = { code: "workspace_invalid", detail: reauth.detail };
            } else if ((yield* boundCheckout()) !== workspace.path) {
              lateFailure = {
                code: "workspace_invalid",
                detail: "The bound thread's checkout is no longer the plan workspace.",
              };
            }
          }
          if (lateFailure === null) {
            const fresh = yield* provideGit(
              verifySharedFreshness(workspace.path, verifiedTree, S.ownedFiles),
            );
            if (!fresh.ok) {
              lateFailure = {
                code: "checkout_changed",
                detail: fresh.detail,
                ...(fresh.dirty === undefined ? {} : { dirty: fresh.dirty }),
              };
            }
          }
        }

        const failedResult = (
          snap: PlanSnapshot,
          extra: PlanVerifyResult["policyErrors"][number],
          dirty?: ReadonlyArray<string>,
        ) => ({
          planId: S.planId,
          planRevision: snap.plan.revision,
          changed: false,
          verify: {
            ...verifyResult,
            ok: false,
            stamped: false,
            done: false,
            ...(dirty === undefined
              ? {}
              : {
                  dirty: dirty.slice(0, PLAN_LIMITS.maxVerifyListItems),
                  dirtyCount: verifyResult.dirtyCount + dirty.length,
                }),
            policyErrors:
              verifyResult.policyErrors.length < PLAN_LIMITS.maxVerifyListItems
                ? [...verifyResult.policyErrors, extra]
                : verifyResult.policyErrors,
            policyErrorsCount:
              (verifyResult.policyErrorsCount ?? verifyResult.policyErrors.length) + 1,
          } satisfies PlanVerifyResult,
          node: buildPlanView(snap).nodes.find((n) => n.nodeId === S.nodeId)!,
        });

        return yield* store.withPlanLock(
          args.rootThreadId,
          store.transaction(
            Effect.gen(function* () {
              const mode = yield* store.getMode(args.rootThreadId);
              if (mode === null || mode.deletedAt !== null) {
                return yield* failStale("Orchestration root no longer exists.", {
                  currentPlanId: null,
                });
              }
              const active = yield* store.plans.getActive(args.rootThreadId);
              if (active === null || active.planId !== S.planId) {
                return yield* failStale("Plan changed during verification.", {
                  currentPlanId: active?.planId ?? null,
                });
              }
              const live = yield* store.plans.getNode(S.planId, S.nodeId);
              if (live === null) {
                return yield* failStale("Node was removed during verification.");
              }
              if (live.worktreePath !== workspace.path || live.baseTree !== S.baseTree) {
                const snap = (yield* store.plans.getSnapshot(S.planId))!;
                return failedResult(snap, {
                  code: "checkout_changed",
                  detail: "Node workspace or base tree changed during verification.",
                });
              }
              if (
                live.status !== "running" ||
                live.launchAttemptId !== S.launchAttemptId ||
                live.threadId !== S.threadId ||
                live.revision !== S.nodeRevision ||
                active.policyRevision !== S.policyRevision
              ) {
                return yield* failStale(
                  "Node state or plan policy changed during verification; re-run plan_verify_lane.",
                  { currentRevision: live.revision },
                );
              }

              const verifiedTree = outcome.tree;
              const verifiedCommit = outcome.commit;
              if (verifyResult.ok && verifiedTree !== null && verifiedCommit !== null) {
                if (lateFailure !== null) {
                  const snap = (yield* store.plans.getSnapshot(S.planId))!;
                  return failedResult(
                    snap,
                    { code: lateFailure.code, detail: lateFailure.detail },
                    lateFailure.dirty,
                  );
                }
                const existingStamps = yield* store.plans.listStamps(S.planId, S.nodeId);
                const duplicate = existingStamps.some(
                  (st) =>
                    st.launchAttemptId === S.launchAttemptId &&
                    st.verifiedHeadSha === verifiedTree &&
                    st.policyRevision === S.policyRevision,
                );
                if (!duplicate && existingStamps.length >= PLAN_LIMITS.maxStampsPerNode) {
                  return yield* failInvalid(
                    `Node "${S.nodeId}" reached the maximum of ${PLAN_LIMITS.maxStampsPerNode} verification stamps.`,
                  );
                }
                const { stamp } = yield* store.plans.appendStamp(S.planId, S.nodeId, {
                  launchAttemptId: S.launchAttemptId,
                  worktreePath: workspace.path,
                  baseCommitSha: S.baseCommitSha,
                  verifiedHeadSha: verifiedTree,
                  diffHash: verifyResult.diffHash!,
                  policyRevision: S.policyRevision,
                  changedCount: verifyResult.changedCount,
                  statsJson: encodeVerifyStats(verifyResult.stats),
                  verifiedBy: args.callerId,
                  evidenceKind: "tree",
                  baseTree: S.baseTree,
                  verifiedCommitSha: verifiedCommit,
                });
                const findings = yield* store.plans.listFindings(S.planId);
                const openFindings = findings
                  .filter(
                    (f) =>
                      f.nodeId === S.nodeId && (f.status === "open" || f.status === "assigned"),
                  )
                  .map((f) => f.findingId);
                const wantDone = args.markDone === true;
                const canMarkDone = wantDone && openFindings.length === 0;
                if (canMarkDone) {
                  const snapForDone = (yield* store.plans.getSnapshot(S.planId))!;
                  const waiting = incompletePrerequisitesForNode(
                    toGateNodes(snapForDone.nodes),
                    toGateEdges(snapForDone.edges),
                    S.nodeId,
                  );
                  if (waiting.length > 0) {
                    return yield* failInvalid(
                      `Node "${S.nodeId}" is waiting on prerequisites: ${waiting.join(", ")}.`,
                    );
                  }
                }
                yield* store.plans.attachStampToNode(
                  S.planId,
                  S.nodeId,
                  stamp.stampId,
                  verifiedTree,
                  canMarkDone,
                );
                if (canMarkDone) planThreads.delete(S.threadId);
                const updatedSnap = (yield* store.plans.getSnapshot(S.planId))!;
                const view = buildPlanView(updatedSnap);
                return {
                  planId: S.planId,
                  planRevision: updatedSnap.plan.revision,
                  changed: true,
                  verify: {
                    ...verifyResult,
                    stamped: true,
                    done: canMarkDone,
                    stampId: stamp.stampId,
                    ...(wantDone && openFindings.length > 0
                      ? { blockedBy: { findings: openFindings } }
                      : {}),
                  } satisfies PlanVerifyResult,
                  node: view.nodes.find((n) => n.nodeId === S.nodeId)!,
                };
              }

              yield* store.plans.attachStampToNode(S.planId, S.nodeId, null, null, false);
              const updatedSnap = (yield* store.plans.getSnapshot(S.planId))!;
              const view = buildPlanView(updatedSnap);
              return {
                planId: S.planId,
                planRevision: updatedSnap.plan.revision,
                changed: true,
                verify: { ...verifyResult, stamped: false, done: false } satisfies PlanVerifyResult,
                node: view.nodes.find((n) => n.nodeId === S.nodeId)!,
              };
            }),
          ),
        );
      }),
    ),
  );

  if (committed.changed) publishPlan(args.rootThreadId);
  return {
    planId: committed.planId,
    planRevision: committed.planRevision,
    verify: committed.verify,
    node: committed.node,
  };
});

export const verifyPlanLane = Effect.fn("OrchPlan.verifyPlanLane")(function* (
  args: VerifyPlanLaneArgs,
) {
  const store = yield* OrchStore;
  yield* recoverStalePlanClaimsForRoot(args.rootThreadId);

  const readVerifySnapshot = (expectedPlanId?: string) =>
    store.withPlanLock(
      args.rootThreadId,
      Effect.gen(function* () {
        const { plan } = yield* requireLiveRootAndPlan(store, args.rootThreadId, expectedPlanId);
        const node = yield* store.plans.getNode(plan.planId, args.nodeId);
        if (node === null) return yield* failNotFound(`Node "${args.nodeId}" not found.`);
        if (args.expectedRevision !== undefined && node.revision !== args.expectedRevision) {
          return yield* failStale("Node changed since you read it.", {
            currentRevision: node.revision,
          });
        }
        return { plan, node };
      }),
    );

  let current = yield* readVerifySnapshot(args.planId);

  if (current.node.status !== "running") {
    const rebindable =
      current.node.status === "pending" ||
      current.node.status === "failed" ||
      current.node.status === "blocked";
    return yield* failInvalid(
      `Node "${current.node.nodeId}" must be running to verify (current status: ${current.node.status}).${
        rebindable
          ? ` ${rebindHint(current.node.nodeId, current.plan.workspacePath)} first, then re-run plan_verify_lane.`
          : ""
      }`,
    );
  }
  if (current.node.ownedFiles.length === 0) {
    return yield* failInvalid(
      `Node "${current.node.nodeId}" has no owned files to verify; use plan_update_node to mark it done.`,
    );
  }
  if (current.node.threadId === null || current.node.launchAttemptId === null) {
    return yield* failInvalid(`Node "${current.node.nodeId}" has no bound child thread yet.`);
  }

  if (current.plan.workspacePath !== null) {
    return yield* verifySharedPlanLane(args, current);
  }

  if (current.node.worktreePath === null) {
    yield* pinPlanNodeWorktree({
      rootThreadId: args.rootThreadId,
      planId: current.plan.planId,
      nodeId: current.node.nodeId,
      launchAttemptId: current.node.launchAttemptId,
      threadId: current.node.threadId,
    });
    current = yield* readVerifySnapshot(current.plan.planId);
    if (current.node.worktreePath === null) {
      return yield* failInvalid("the worktree is still being prepared");
    }
  }

  const vcsOpt = yield* Effect.serviceOption(VcsProcess.VcsProcess);
  const fsOpt = yield* Effect.serviceOption(FileSystem.FileSystem);
  if (Option.isNone(vcsOpt) || Option.isNone(fsOpt)) {
    return yield* failInvalid("git is unavailable here");
  }

  if (args.baseRef !== undefined) {
    if (current.node.baseSource === "prepared" || current.node.baseSource === "manual") {
      return yield* failInvalid(
        `Base commit is already pinned (${current.node.baseSource}) and cannot be overwritten.`,
      );
    }
    const resolved = yield* resolveExplicitBaseRef(current.node.worktreePath, args.baseRef).pipe(
      Effect.provideService(VcsProcess.VcsProcess, vcsOpt.value),
      Effect.provideService(FileSystem.FileSystem, fsOpt.value),
    );
    if (!resolved.ok) return yield* failInvalid(resolved.detail);
    const pinned = yield* store.withPlanLock(
      args.rootThreadId,
      store.transaction(
        Effect.gen(function* () {
          const { plan } = yield* requireLiveRootAndPlan(
            store,
            args.rootThreadId,
            current.plan.planId,
          );
          const live = yield* store.plans.getNode(plan.planId, current.node.nodeId);
          if (
            live === null ||
            live.status !== "running" ||
            live.launchAttemptId === null ||
            live.launchAttemptId !== current.node.launchAttemptId ||
            live.worktreePath !== current.node.worktreePath
          ) {
            return yield* failStale("Node state changed while pinning baseRef.");
          }
          if (live.baseSource === "prepared" || live.baseSource === "manual") {
            return yield* failInvalid(
              `Base commit is already pinned (${live.baseSource}) and cannot be overwritten.`,
            );
          }
          const next = yield* store.plans.pinNodeBase(plan.planId, live.nodeId, {
            launchAttemptId: live.launchAttemptId,
            baseCommitSha: resolved.baseCommitSha,
            baseSource: "manual",
            allowOverwriteUnknown: true,
          });
          if (next === null) {
            return yield* failStale("Node state changed while pinning baseRef.");
          }
          const refreshedPlan = (yield* store.plans.get(plan.planId))!;
          return { plan: refreshedPlan, node: next };
        }),
      ),
    );
    publishPlan(args.rootThreadId);
    current = pinned;
  }

  if (
    current.node.baseCommitSha === null ||
    current.node.baseSource === null ||
    current.node.baseSource === "unknown"
  ) {
    const snap = (yield* store.plans.getSnapshot(current.plan.planId))!;
    const view = buildPlanView(snap);
    return {
      planId: current.plan.planId,
      planRevision: snap.plan.revision,
      verify: emptyVerifyResult(current.node, { code: "base_unknown", detail: BASE_UNKNOWN_MSG }),
      node: view.nodes.find((n) => n.nodeId === current.node.nodeId)!,
    };
  }

  const S = {
    planId: current.plan.planId,
    nodeId: current.node.nodeId,
    nodeRevision: current.node.revision,
    launchAttemptId: current.node.launchAttemptId!,
    worktreePath: current.node.worktreePath!,
    baseCommitSha: current.node.baseCommitSha,
    baseSource: current.node.baseSource,
    policyRevision: current.plan.policyRevision,
    policy: current.plan.policy,
    ownedFiles: current.node.ownedFiles,
    allowEmpty: current.node.allowEmpty,
    threadId: current.node.threadId!,
  };

  const excludedRes = yield* collectExcludedCheckouts(store, args.rootThreadId, S.planId, S.nodeId);
  if (!excludedRes.ok) {
    return yield* failInvalid(
      "Cannot verify checkout isolation because root or project checkout identity is unavailable.",
    );
  }
  const excludedCheckouts = excludedRes.excluded;
  const threads = yield* ThreadManagementService.ThreadManagementService;

  const verifyResult = yield* verifyCheckoutDiff({
    nodeId: S.nodeId,
    launchAttemptId: S.launchAttemptId,
    worktreePath: S.worktreePath,
    expectedWorktreeRealpath: S.worktreePath,
    baseCommitSha: S.baseCommitSha,
    baseSource: S.baseSource,
    ownedFiles: S.ownedFiles,
    allowEmpty: S.allowEmpty,
    policy: S.policy,
    excludedCheckouts,
    checkChildState: () =>
      isChildQuiescent(S.threadId).pipe(
        Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
        Effect.map((state) => ({
          quiescent: state.quiescent,
          worktreePath: state.worktreePath,
          threadLink: linkOf(S.threadId),
        })),
      ),
    ...(args.hooks === undefined ? {} : { hooks: args.hooks }),
    ...(args.policyWorkerOptions === undefined
      ? {}
      : { policyWorkerOptions: args.policyWorkerOptions }),
  }).pipe(
    Effect.provideService(VcsProcess.VcsProcess, vcsOpt.value),
    Effect.provideService(FileSystem.FileSystem, fsOpt.value),
  );

  const committed = yield* withSortedThreadLocks(
    store,
    [args.rootThreadId, S.threadId],
    withChildCommandLock(
      S.threadId,
      Effect.gen(function* () {
        let lateFailure: {
          readonly code: "lane_active" | "checkout_changed" | "shared_checkout";
          readonly detail: string;
          readonly dirty?: ReadonlyArray<string>;
          readonly dirtyCount?: number;
        } | null = null;

        if (verifyResult.ok && verifyResult.head !== null && verifyResult.diffHash !== null) {
          const finalChild = yield* isChildQuiescent(S.threadId).pipe(
            Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
          );
          if (!finalChild.quiescent) {
            const detail =
              finalChild.reason === "shell_unreadable"
                ? `Could not verify that ${linkOf(S.threadId)} has stopped before committing verification.`
                : `${linkOf(S.threadId)} is still running; cancel it before verifying.`;
            lateFailure = { code: "lane_active", detail };
          }
          if (lateFailure === null) {
            const finalWorktree =
              finalChild.worktreePath === null
                ? null
                : yield* resolveRealpathOrSelf(finalChild.worktreePath).pipe(
                    Effect.provideService(FileSystem.FileSystem, fsOpt.value),
                  );
            if (finalWorktree !== S.worktreePath) {
              lateFailure = {
                code: "checkout_changed",
                detail: "Child thread worktreePath changed before verification committed.",
              };
            }
          }
          if (lateFailure === null) {
            const lateExcludedRes = yield* collectExcludedCheckouts(
              store,
              args.rootThreadId,
              S.planId,
              S.nodeId,
            );
            if (!lateExcludedRes.ok) {
              lateFailure = {
                code: "shared_checkout",
                detail:
                  "Cannot verify checkout isolation because root or project checkout identity is unavailable.",
              };
            } else {
              const lateIso = yield* isCheckoutIsolated(
                S.worktreePath,
                lateExcludedRes.excluded,
              ).pipe(Effect.provideService(FileSystem.FileSystem, fsOpt.value));
              if (!lateIso.isolated) {
                lateFailure = {
                  code: "shared_checkout",
                  detail:
                    "File-owning nodes require an isolated worktree distinct from root, project, and other running lanes.",
                };
              }
            }
          }
          if (lateFailure === null) {
            const fresh = yield* verifyWorktreeFreshness(S.worktreePath, verifyResult.head).pipe(
              Effect.provideService(VcsProcess.VcsProcess, vcsOpt.value),
              Effect.provideService(FileSystem.FileSystem, fsOpt.value),
            );
            if (!fresh.ok) {
              const mergedDirty =
                fresh.dirty === undefined
                  ? undefined
                  : [...verifyResult.dirty, ...fresh.dirty].slice(
                      0,
                      PLAN_LIMITS.maxVerifyListItems,
                    );
              const mergedDirtyCount =
                fresh.dirty === undefined
                  ? undefined
                  : verifyResult.dirtyCount + fresh.dirty.length;
              lateFailure = {
                code: "checkout_changed",
                detail: fresh.detail,
                ...(mergedDirty === undefined ? {} : { dirty: mergedDirty }),
                ...(mergedDirtyCount === undefined ? {} : { dirtyCount: mergedDirtyCount }),
              };
            }
          }
        }

        return yield* store.withPlanLock(
          args.rootThreadId,
          store.transaction(
            Effect.gen(function* () {
              const mode = yield* store.getMode(args.rootThreadId);
              if (mode === null || mode.deletedAt !== null) {
                return yield* failStale("Orchestration root no longer exists.", {
                  currentPlanId: null,
                });
              }
              const active = yield* store.plans.getActive(args.rootThreadId);
              if (active === null || active.planId !== S.planId) {
                return yield* failStale("Plan changed during verification.", {
                  currentPlanId: active?.planId ?? null,
                });
              }
              const live = yield* store.plans.getNode(S.planId, S.nodeId);
              if (live === null) {
                return yield* failStale("Node was removed during verification.");
              }
              if (live.worktreePath !== S.worktreePath || live.baseCommitSha !== S.baseCommitSha) {
                const snap = (yield* store.plans.getSnapshot(S.planId))!;
                const view = buildPlanView(snap);
                return {
                  planId: S.planId,
                  planRevision: snap.plan.revision,
                  changed: false,
                  verify: {
                    ...verifyResult,
                    ok: false,
                    stamped: false,
                    done: false,
                    policyErrors:
                      verifyResult.policyErrors.length < PLAN_LIMITS.maxVerifyListItems
                        ? [
                            ...verifyResult.policyErrors,
                            {
                              code: "checkout_changed" as const,
                              detail: "Node worktree or base commit changed during verification.",
                            },
                          ]
                        : verifyResult.policyErrors,
                    policyErrorsCount:
                      (verifyResult.policyErrorsCount ?? verifyResult.policyErrors.length) + 1,
                  } satisfies PlanVerifyResult,
                  node: view.nodes.find((n) => n.nodeId === S.nodeId)!,
                };
              }
              if (
                live.status !== "running" ||
                live.launchAttemptId !== S.launchAttemptId ||
                live.threadId !== S.threadId ||
                live.revision !== S.nodeRevision ||
                active.policyRevision !== S.policyRevision
              ) {
                return yield* failStale(
                  "Node state or plan policy changed during verification; re-run plan_verify_lane.",
                  { currentRevision: live.revision },
                );
              }

              if (verifyResult.ok && verifyResult.head !== null && verifyResult.diffHash !== null) {
                const commitFailure =
                  lateFailure ??
                  ((yield* hasConflictingRunningWorktree(store, S.planId, S.nodeId, S.worktreePath))
                    ? {
                        code: "shared_checkout" as const,
                        detail:
                          "File-owning nodes require an isolated worktree distinct from root, project, and other running lanes.",
                      }
                    : null);
                if (commitFailure !== null) {
                  const snap = (yield* store.plans.getSnapshot(S.planId))!;
                  const view = buildPlanView(snap);
                  return {
                    planId: S.planId,
                    planRevision: snap.plan.revision,
                    changed: false,
                    verify: {
                      ...verifyResult,
                      ok: false,
                      stamped: false,
                      done: false,
                      ...(commitFailure.dirty === undefined ? {} : { dirty: commitFailure.dirty }),
                      ...(commitFailure.dirtyCount === undefined
                        ? {}
                        : { dirtyCount: commitFailure.dirtyCount }),
                      policyErrors: [
                        ...verifyResult.policyErrors,
                        { code: commitFailure.code, detail: commitFailure.detail },
                      ],
                      policyErrorsCount:
                        (verifyResult.policyErrorsCount ?? verifyResult.policyErrors.length) + 1,
                    } satisfies PlanVerifyResult,
                    node: view.nodes.find((n) => n.nodeId === S.nodeId)!,
                  };
                }
                const existingStamps = yield* store.plans.listStamps(S.planId, S.nodeId);
                const duplicate = existingStamps.some(
                  (st) =>
                    st.launchAttemptId === S.launchAttemptId &&
                    st.verifiedHeadSha === verifyResult.head &&
                    st.policyRevision === S.policyRevision,
                );
                if (!duplicate && existingStamps.length >= PLAN_LIMITS.maxStampsPerNode) {
                  return yield* failInvalid(
                    `Node "${S.nodeId}" reached the maximum of ${PLAN_LIMITS.maxStampsPerNode} verification stamps.`,
                  );
                }
                const { stamp } = yield* store.plans.appendStamp(S.planId, S.nodeId, {
                  launchAttemptId: S.launchAttemptId,
                  worktreePath: S.worktreePath,
                  baseCommitSha: S.baseCommitSha,
                  verifiedHeadSha: verifyResult.head,
                  diffHash: verifyResult.diffHash,
                  policyRevision: S.policyRevision,
                  changedCount: verifyResult.changedCount,
                  statsJson: encodeVerifyStats(verifyResult.stats),
                  verifiedBy: args.callerId,
                });
                const findings = yield* store.plans.listFindings(S.planId);
                const openFindings = findings
                  .filter(
                    (f) =>
                      f.nodeId === S.nodeId && (f.status === "open" || f.status === "assigned"),
                  )
                  .map((f) => f.findingId);
                const wantDone = args.markDone === true;
                const canMarkDone = wantDone && openFindings.length === 0;
                if (canMarkDone) {
                  const snapForDone = (yield* store.plans.getSnapshot(S.planId))!;
                  const waiting = incompletePrerequisitesForNode(
                    toGateNodes(snapForDone.nodes),
                    toGateEdges(snapForDone.edges),
                    S.nodeId,
                  );
                  if (waiting.length > 0) {
                    return yield* failInvalid(
                      `Node "${S.nodeId}" is waiting on prerequisites: ${waiting.join(", ")}.`,
                    );
                  }
                }
                yield* store.plans.attachStampToNode(
                  S.planId,
                  S.nodeId,
                  stamp.stampId,
                  verifyResult.head,
                  canMarkDone,
                );
                if (canMarkDone) planThreads.delete(S.threadId);
                const updatedSnap = (yield* store.plans.getSnapshot(S.planId))!;
                const view = buildPlanView(updatedSnap);
                const finalVerify: PlanVerifyResult = {
                  ...verifyResult,
                  stamped: true,
                  done: canMarkDone,
                  stampId: stamp.stampId,
                  ...(wantDone && openFindings.length > 0
                    ? { blockedBy: { findings: openFindings } }
                    : {}),
                };
                return {
                  planId: S.planId,
                  planRevision: updatedSnap.plan.revision,
                  changed: true,
                  verify: finalVerify,
                  node: view.nodes.find((n) => n.nodeId === S.nodeId)!,
                };
              }

              // Verification failed while live row still matched S: clear any prior stamp and bump revisions.
              yield* store.plans.attachStampToNode(S.planId, S.nodeId, null, null, false);
              const updatedSnap = (yield* store.plans.getSnapshot(S.planId))!;
              const view = buildPlanView(updatedSnap);
              return {
                planId: S.planId,
                planRevision: updatedSnap.plan.revision,
                changed: true,
                verify: { ...verifyResult, stamped: false, done: false } satisfies PlanVerifyResult,
                node: view.nodes.find((n) => n.nodeId === S.nodeId)!,
              };
            }),
          ),
        );
      }),
    ),
  );

  if (committed.changed) publishPlan(args.rootThreadId);
  return {
    planId: committed.planId,
    planRevision: committed.planRevision,
    verify: committed.verify,
    node: committed.node,
  };
});

export interface LaunchPlanNodeArgs<Res, E = never, R = never> {
  readonly scope: McpInvocationContext.McpInvocationScope;
  readonly rootThreadId: string;
  readonly callerKind: "root" | "subagent" | "script_worker";
  readonly planNodeId: string;
  readonly planId?: string | undefined;
  readonly expectedRevision?: number | undefined;
  readonly task: string;
  readonly isolation?: "shared" | "worktree" | undefined;
  readonly clientRequestId?: string | undefined;
  readonly freshReview?: boolean | undefined;
  readonly reviewerThreadId?: string | undefined;
  readonly reviewer?:
    | {
        readonly roleSlug: string;
        readonly excludeModels?: ReadonlyArray<string> | undefined;
        readonly runtimeMode?: string | undefined;
        readonly interactionMode?: string | undefined;
      }
    | undefined;
  readonly hooks?:
    | {
        readonly beforeDispatch?: () => Effect.Effect<void>;
      }
    | undefined;
  readonly dispatch: (input: {
    readonly planScope: McpInvocationContext.McpInvocationScope;
    readonly task: string;
    readonly isolation?: "shared" | "worktree" | undefined;
    readonly clientRequestId: string;
    readonly planId: string;
    readonly nodeId: string;
    readonly subject: string;
    readonly reuse?: { readonly threadId: string; readonly round: number } | undefined;
    readonly note?: string | undefined;
    readonly workspace?: { readonly worktreePath: string; readonly commonDir: string } | undefined;
  }) => Effect.Effect<
    {
      readonly childThreadId?: string | null | undefined;
      readonly taskId?: string | null | undefined;
      readonly raw: Res;
    },
    E,
    R
  >;
}

const settleGatedReplay = Effect.fn("OrchPlan.settleGatedReplay")(function* (
  rootThreadId: string,
  gated: PlanReplayGated,
) {
  const store = yield* OrchStore;
  const recovered = yield* recoverPlanClaim(
    rootThreadId,
    gated.planId,
    gated.nodeId,
    gated.launchAttemptId,
  );
  switch (recovered.outcome) {
    case "released":
      return yield* failForbidden(
        `${gated.message} The unstarted launch ${gated.launchAttemptId} was released; launch the node again after approval.`,
      );
    case "live":
    case "unknown":
      return yield* failForbidden(
        `${gated.message} Launch ${gated.launchAttemptId} is still settling; retry after approval.`,
      );
    case "bound":
    case "already_bound":
      return yield* failInvalid(
        `node ${gated.nodeId} is running (attempt ${gated.launchAttemptId}, thread ${linkOf(recovered.threadId)}).`,
      );
    case "noop": {
      const node = yield* store.plans.getNode(gated.planId, gated.nodeId);
      const attempt =
        node?.launchAttemptId != null && node.launchAttemptId !== gated.launchAttemptId
          ? `, attempt ${node.launchAttemptId}`
          : "";
      return yield* failStale(
        `Node ${gated.nodeId} changed while releasing launch ${gated.launchAttemptId} (now ${node?.status ?? "removed"}${attempt}); re-read with t3_orch_plan plan_tree and retry after approval.`,
        node === null ? undefined : { currentRevision: node.revision },
      );
    }
  }
});

export const launchPlanNode = Effect.fn("OrchPlan.launchPlanNode")(function* <
  Res,
  E = never,
  R = never,
>(args: LaunchPlanNodeArgs<Res, E, R>) {
  if (args.callerKind !== "root") {
    return yield* failForbidden("Only the orchestration root can launch plan nodes.");
  }
  const store = yield* OrchStore;

  const prelim = yield* store.withPlanLock(
    args.rootThreadId,
    Effect.gen(function* () {
      const { plan } = yield* requireLiveRootAndPlan(store, args.rootThreadId, args.planId);
      const node = yield* store.plans.getNode(plan.planId, args.planNodeId);
      if (node === null) return yield* failNotFound(`Node "${args.planNodeId}" not found.`);
      if (args.expectedRevision !== undefined && node.revision !== args.expectedRevision) {
        return yield* failStale("Node changed since you read it.", {
          currentRevision: node.revision,
        });
      }
      const snap = (yield* store.plans.getSnapshot(plan.planId))!;
      return { plan, node, snap };
    }),
  );

  if (prelim.node.kind === "decision") {
    return yield* failForbidden(DECISION_ONLY_OWNER);
  }
  if (args.reviewerThreadId !== undefined && prelim.node.kind !== "review") {
    return yield* failInvalid("reviewerThreadId is only valid for review nodes.");
  }
  const isFileOwning = prelim.node.ownedFiles.length > 0;
  if (!canDelegatePlanNode(prelim.node)) {
    return yield* failInvalid(
      `Fileless ${prelim.node.kind} node "${prelim.node.nodeId}" cannot be delegated via planNodeId without ownedFiles or allowEmpty: true.`,
    );
  }
  const replayCandidate =
    prelim.node.status === "running" &&
    args.clientRequestId !== undefined &&
    prelim.node.clientRequestAlias === args.clientRequestId &&
    prelim.node.dispatchCommandId !== null;
  if (!replayCandidate) yield* requireNodeApproved(prelim.node, prelim.plan);
  const sharedPlan = prelim.plan.workspacePath !== null;
  if (sharedPlan && args.isolation === "worktree") {
    return yield* failInvalid(
      'Shared-workspace plans run every node in the plan workspace; isolation "worktree" is not available.',
    );
  }
  if (!sharedPlan && isFileOwning && args.isolation === "shared") {
    return yield* failInvalid('File-owning plan nodes require isolation: "worktree".');
  }
  const effectiveIsolation: "shared" | "worktree" | undefined = sharedPlan
    ? "shared"
    : isFileOwning
      ? "worktree"
      : args.isolation;
  const workspace = sharedPlan
    ? yield* requireSharedWorkspace(args.rootThreadId, prelim.plan)
    : null;

  const reviewing = prelim.node.kind === "review";
  const reuseIsolation = effectiveIsolation ?? "shared";
  if (prelim.node.status === "pending") {
    const incomplete = incompletePrerequisitesForNode(
      toGateNodes(prelim.snap.nodes),
      toGateEdges(prelim.snap.edges),
      prelim.node.nodeId,
    );
    if (incomplete.length === 0) {
      const held = findExclusiveHolder(prelim.snap.nodes, prelim.node);
      if (held !== null) {
        return yield* failInvalid(
          formatExclusiveHoldRefusal(prelim.node.nodeId, held.hold, held.holder),
        );
      }
      const delegateHold = yield* delegateResourceRefusal(store, args.rootThreadId, prelim.node);
      if (delegateHold !== null) return yield* failInvalid(delegateHold);
    }
  }
  let decision: PlanReuse | null = null;
  if (reviewing && prelim.node.status === "running") {
    const target = reuseTargetOf(prelim.node);
    if (
      target !== null &&
      args.clientRequestId !== undefined &&
      prelim.node.clientRequestAlias === args.clientRequestId
    ) {
      const mismatch = yield* reviewerCheckoutMismatch({
        rootThreadId: args.rootThreadId,
        threadId: target,
        isolation: reuseIsolation,
        workspace: workspace?.path,
      });
      if (mismatch !== null) {
        return yield* failInvalid(
          `reviewer ${linkOf(target)} is on a different checkout; reset the node`,
        );
      }
    }
  } else if (reviewing && prelim.node.status === "pending") {
    if (args.reviewerThreadId !== undefined) {
      const busy = planReviewBusy({
        running: yield* store.plans.listRunningNodes(),
        reviewerThreadId: args.reviewerThreadId,
      });
      if (busy !== null) return yield* failInvalid(busy);
    }
    if (args.reviewerThreadId !== undefined) {
      const adoptionError = yield* assessExplicitPlanReviewer({
        rootThreadId: args.rootThreadId,
        threadId: args.reviewerThreadId,
        isolation: reuseIsolation,
        workspace: workspace?.path,
      });
      if (adoptionError !== null) return yield* failInvalid(adoptionError);
      if (args.freshReview !== true) {
        decision = { _tag: "Reuse", threadId: args.reviewerThreadId };
      }
    } else if (args.freshReview !== true) {
      const candidate = pickReviewCandidate(prelim.snap, prelim.node, undefined);
      const candidateMember = candidate === null ? null : yield* store.getMember(candidate);
      decision = yield* decidePlanReuse({
        rootThreadId: args.rootThreadId,
        lastThreadId: candidate,
        subject: planReviewSubject(prelim.plan.planId, prelim.node),
        isolation: reuseIsolation,
        workspace: workspace?.path,
        ...args.reviewer,
        ...(candidateMember?.roleSlug === null ? { roleSlug: undefined } : {}),
      });
    }
  }
  const headOf =
    workspace === null ? resolveRootHead(args.rootThreadId) : resolveHeadAt(workspace.path);
  const claimRootHead = isFileOwning
    ? yield* headOf
    : reviewing
      ? yield* headOf.pipe(Effect.orElseSucceed(() => null))
      : null;
  const replayingClaim =
    prelim.node.status === "running" &&
    args.clientRequestId !== undefined &&
    prelim.node.clientRequestAlias === args.clientRequestId &&
    prelim.node.launchAttemptId !== null &&
    prelim.node.dispatchCommandId !== null;
  const needsBaseTree = workspace !== null && isFileOwning;
  const claimBaseTree =
    needsBaseTree && !replayingClaim ? yield* takeBaseTree(workspace.path) : null;
  const workspaceBranch = yield* readWorkspaceBranch(prelim.plan);
  const freshAttemptId = yield* newAttemptId;

  let activeClaim: {
    readonly planId: string;
    readonly nodeId: string;
    readonly launchAttemptId: string;
    readonly dispatchEpoch: number;
    readonly ownedFiles: ReadonlyArray<string>;
  } | null = null;
  let dispatchSucceeded: {
    readonly childThreadId: string;
    readonly taskId: string | null;
  } | null = null;

  const launched = Effect.uninterruptibleMask((restore) =>
    Effect.gen(function* () {
      const claim = yield* store.withPlanLock(
        args.rootThreadId,
        Effect.gen(function* () {
          const txResult = yield* store.transaction(
            Effect.gen(function* () {
              const { plan } = yield* requireLiveRootAndPlan(
                store,
                args.rootThreadId,
                prelim.plan.planId,
              );
              let snap = (yield* store.plans.getSnapshot(plan.planId))!;
              const node = snap.nodes.find((n) => n.nodeId === args.planNodeId);
              if (node === undefined) {
                return yield* failNotFound(`Node "${args.planNodeId}" not found.`);
              }
              if (args.expectedRevision !== undefined && node.revision !== args.expectedRevision) {
                return yield* failStale("Node changed since you read it.", {
                  currentRevision: node.revision,
                });
              }
              if (node.kind === "decision") return yield* failForbidden(DECISION_ONLY_OWNER);
              if (!canDelegatePlanNode(node)) {
                return yield* failInvalid(
                  `Fileless ${node.kind} node "${node.nodeId}" cannot be delegated via planNodeId without ownedFiles or allowEmpty: true.`,
                );
              }

              if (node.status === "running") {
                if (
                  args.clientRequestId !== undefined &&
                  node.clientRequestAlias === args.clientRequestId &&
                  node.launchAttemptId !== null &&
                  node.dispatchCommandId !== null
                ) {
                  if (inFlightLaunches.has(node.launchAttemptId)) {
                    return yield* failInvalid(`launch ${node.launchAttemptId} is still in flight`);
                  }
                  if (!isNodeApproved(node)) {
                    const active = yield* resolveActiveCommandId(
                      store,
                      plan.planId,
                      node.nodeId,
                      node.launchAttemptId,
                      node.dispatchCommandId,
                    );
                    const receipt = yield* probeReceipt(active.activeCommandId);
                    if (receipt === "store_error") {
                      return yield* failInvalid(
                        `Could not read the launch receipt for node ${node.nodeId}; retry t3_orch_delegate with the same clientRequestId.`,
                      );
                    }
                    if (receipt !== "accepted") {
                      return yield* new PlanReplayGated({
                        message: nodeUnreviewedText(snap.plan, node),
                        planId: plan.planId,
                        nodeId: node.nodeId,
                        launchAttemptId: node.launchAttemptId,
                      });
                    }
                  }
                  const bumped = yield* store.plans.bumpNodeDispatchEpoch(
                    plan.planId,
                    node.nodeId,
                    node.launchAttemptId,
                  );
                  if (bumped === null) {
                    return yield* failStale("Node launch attempt changed during replay.");
                  }
                  const planNamespace = planDelegateNamespace(plan.planId, node.nodeId);
                  const requestKey = `plan:${plan.planId}:${node.nodeId}:${node.launchAttemptId}`;
                  const replayTarget =
                    node.kind === "review" && node.dispatchCommandId.startsWith(PLAN_REUSE_PREFIX)
                      ? reuseTargetOf(node)
                      : null;
                  const replayReuse =
                    replayTarget === null
                      ? null
                      : { threadId: replayTarget, round: node.launchCount };
                  const brief = yield* renderBriefFromSnapshot(
                    store,
                    snap,
                    node.nodeId,
                    workspaceBranch,
                  );
                  const combinedTask =
                    replayReuse === null
                      ? `${brief}\n\n${args.task}`
                      : reuseMessage({
                          planId: plan.planId,
                          node,
                          snap,
                          brief,
                          task: args.task,
                          threadId: replayReuse.threadId,
                          round: node.launchCount,
                          head: node.claimRootHead,
                        });
                  if (combinedTask.length > MEMBER_TASK_LIMIT) {
                    return yield* failInvalid(
                      `Task plus plan brief exceeds the ${MEMBER_TASK_LIMIT}-character limit (${combinedTask.length} chars).`,
                    );
                  }
                  return {
                    kind: "replay" as const,
                    planId: plan.planId,
                    nodeId: node.nodeId,
                    launchAttemptId: node.launchAttemptId,
                    dispatchEpoch: bumped.dispatchEpoch,
                    planNamespace,
                    requestKey,
                    ownedFiles: node.ownedFiles,
                    combinedTask,
                    reuse: replayReuse,
                    subject: planReviewSubject(plan.planId, node),
                    note: undefined as string | undefined,
                  };
                }
                return yield* failInvalid(
                  `node ${node.nodeId} is running (attempt ${node.launchAttemptId}, thread ${
                    node.threadId === null ? "pending" : linkOf(node.threadId)
                  }).`,
                );
              }

              if (node.ownedFiles.length > 0 && claimRootHead === null) {
                return yield* failInvalid(
                  "Node gained ownedFiles; retry launch to resolve git HEAD.",
                );
              }
              const gNodes = toGateNodes(snap.nodes);
              const gEdges = toGateEdges(snap.edges);
              const gate = validatePlanGate1(gNodes, gEdges, toGateFindings(snap.findings), {
                ambientFiles: snap.plan.ambientFiles,
                landedProducers: snap.landedProducers,
              });
              if (!gate.valid) {
                return yield* failInvalid(
                  "Plan failed Gate-1 validation; fix errors before launching.",
                );
              }
              yield* requireNodeApproved(node, snap.plan);
              if (node.status !== "pending") {
                return yield* failInvalid(`Node "${node.nodeId}" is ${node.status}, not ready.`);
              }
              const runningAll = yield* store.plans.listRunningNodes();
              if (node.kind === "review") {
                const busy = planReviewBusy({
                  running: runningAll,
                  reviewerThreadId: args.reviewerThreadId,
                });
                if (busy !== null) return yield* failInvalid(busy);
              }
              if (node.launchCount >= PLAN_LIMITS.maxLaunchesPerNode) {
                return yield* failInvalid(
                  `Node "${node.nodeId}" reached the limit of ${PLAN_LIMITS.maxLaunchesPerNode} launches.`,
                );
              }
              const ready = readySet(gNodes, gEdges, gate);
              if (!ready.ready.includes(node.nodeId)) {
                const withheld = ready.withheld.find((w) => w.nodeId === node.nodeId);
                if (withheld !== undefined) {
                  return yield* failInvalid(formatWithheldRefusal(withheld, snap.nodes));
                }
                const nodeById = new Map(snap.nodes.map((n) => [n.nodeId, n] as const));
                const incompleteDeps = incompletePrerequisitesForNode(gNodes, gEdges, node.nodeId)
                  .map((depId) => nodeById.get(depId))
                  .filter((n): n is PlanNodeRow => n !== undefined)
                  .map((n) => `${n.nodeId} (${n.status})`);
                return yield* failInvalid(
                  incompleteDeps.length > 0
                    ? `Node "${node.nodeId}" is waiting on dependencies: ${incompleteDeps.join(", ")}.`
                    : `Node "${node.nodeId}" is not ready to launch.`,
                );
              }

              const planNamespace = planDelegateNamespace(plan.planId, node.nodeId);
              const requestKey = `plan:${plan.planId}:${node.nodeId}:${freshAttemptId}`;
              let reuseThreadId: string | null = null;
              let reuseNote: string | undefined =
                decision?._tag === "Fresh" ? (decision.note ?? undefined) : undefined;
              if (
                decision?._tag === "Reuse" &&
                node.kind === "review" &&
                pickReviewCandidate(snap, node, args.reviewerThreadId) === decision.threadId
              ) {
                const holder = runningHolderOf(runningAll, decision.threadId);
                if (holder === undefined) {
                  reuseThreadId = decision.threadId;
                } else {
                  reuseNote = `Previous reviewer ${linkOf(decision.threadId)} was not reused: it is busy on node ${holder.nodeId}; launched a new one.`;
                }
              }
              const dispatchCommandId =
                reuseThreadId === null
                  ? delegateRequestKey(planNamespace, requestKey, false)
                  : `${PLAN_REUSE_PREFIX}${plan.planId}:${node.nodeId}:${freshAttemptId}`;
              const expectedThreadIdBytes =
                reuseThreadId === null
                  ? derive.delegatedTaskThread({ commandId: CommandId.make(dispatchCommandId) })
                      .length
                  : reuseThreadId.length;
              const budget = yield* ensureThreadIdBudget(
                store,
                snap,
                node.nodeId,
                expectedThreadIdBytes,
              );
              if (budget.total > PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal) {
                return yield* failInvalid(
                  `Plan node threadId budget exceeded (${budget.total} > ${PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal} bytes).`,
                );
              }
              snap = budget.snap;
              if (needsBaseTree && claimBaseTree === null) {
                return yield* failStale("Node changed during replay; retry the launch.");
              }
              const claimed = yield* claimNodeChecked(store, plan, node, snap.nodes, {
                launchAttemptId: freshAttemptId,
                dispatchCommandId,
                clientRequestAlias: args.clientRequestId ?? null,
                claimRootHead,
                reuseThreadId,
                ...(claimBaseTree === null
                  ? {}
                  : {
                      baseCommitSha: claimRootHead,
                      baseSource: "prepared" as const,
                      baseTree: claimBaseTree,
                    }),
              });
              if (claimed === null) {
                return yield* failStale(`Node "${node.nodeId}" could not be claimed.`);
              }
              const claimedSnap = (yield* store.plans.getSnapshot(plan.planId))!;
              const brief = yield* renderBriefFromSnapshot(
                store,
                claimedSnap,
                node.nodeId,
                workspaceBranch,
              );
              const combinedTask =
                reuseThreadId === null
                  ? `${brief}\n\n${args.task}`
                  : reuseMessage({
                      planId: plan.planId,
                      node,
                      snap: claimedSnap,
                      brief,
                      task: args.task,
                      threadId: reuseThreadId,
                      round: claimed.launchCount,
                      head: claimRootHead,
                    });
              if (combinedTask.length > MEMBER_TASK_LIMIT) {
                return yield* failInvalid(
                  `Task plus plan brief exceeds the ${MEMBER_TASK_LIMIT}-character limit (${combinedTask.length} chars).`,
                );
              }
              return {
                kind: "claimed" as const,
                planId: plan.planId,
                nodeId: node.nodeId,
                launchAttemptId: freshAttemptId,
                dispatchEpoch: claimed.dispatchEpoch,
                planNamespace,
                requestKey,
                ownedFiles: node.ownedFiles,
                combinedTask,
                reuse:
                  reuseThreadId === null
                    ? null
                    : { threadId: reuseThreadId, round: claimed.launchCount },
                subject: planReviewSubject(plan.planId, node),
                note: reuseNote,
              };
            }),
          );
          inFlightLaunches.set(txResult.launchAttemptId, txResult.dispatchEpoch);
          activeClaim = txResult;
          return txResult;
        }),
      );

      publishPlan(args.rootThreadId);

      if (args.hooks?.beforeDispatch !== undefined) {
        yield* restore(args.hooks.beforeDispatch());
      }

      const planScope: McpInvocationContext.McpInvocationScope = {
        ...args.scope,
        requestNamespace: claim.planNamespace,
      };

      const dispatched = yield* restore(
        args.dispatch({
          planScope,
          task: claim.combinedTask,
          ...(effectiveIsolation === undefined ? {} : { isolation: effectiveIsolation }),
          clientRequestId: claim.requestKey,
          planId: claim.planId,
          nodeId: claim.nodeId,
          subject: claim.subject,
          ...(claim.reuse === null ? {} : { reuse: claim.reuse }),
          ...(claim.note === undefined ? {} : { note: claim.note }),
          ...(workspace === null
            ? {}
            : { workspace: { worktreePath: workspace.path, commonDir: workspace.commonDir } }),
        }),
      );
      if (dispatched.childThreadId != null) {
        dispatchSucceeded = {
          childThreadId: dispatched.childThreadId,
          taskId: dispatched.taskId ?? null,
        };
      }
      return dispatched.raw;
    }).pipe(
      Effect.onExit((exit) => {
        if (activeClaim === null) return Effect.void;
        const claim = activeClaim;
        return Effect.gen(function* () {
          if (Exit.isSuccess(exit) && dispatchSucceeded !== null) {
            const { childThreadId, taskId } = dispatchSucceeded;
            const threads = yield* ThreadManagementService.ThreadManagementService;
            const shell = yield* threads
              .getThreadShell(ThreadId.make(childThreadId))
              .pipe(Effect.orElseSucceed(() => null));
            const { worktree: isolatedWorktree, shared: sharedBind } = yield* resolveBindWorktree(
              store,
              args.rootThreadId,
              claim.planId,
              claim.nodeId,
              shell,
              claim.ownedFiles.length > 0,
            );
            const bound = yield* store.withPlanLock(
              args.rootThreadId,
              Effect.gen(function* () {
                const committed = yield* store.transaction(
                  Effect.gen(function* () {
                    const snap = yield* store.plans.getSnapshot(claim.planId);
                    const node = snap?.nodes.find((n) => n.nodeId === claim.nodeId) ?? null;
                    if (
                      snap === null ||
                      node === null ||
                      node.status !== "running" ||
                      node.launchAttemptId !== claim.launchAttemptId ||
                      node.dispatchEpoch !== claim.dispatchEpoch
                    ) {
                      return false;
                    }
                    if (
                      !isPlanThreadId(childThreadId) ||
                      planNodeThreadIdBytesExcluding(snap.nodes, claim.nodeId) +
                        childThreadId.length >
                        PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal
                    ) {
                      return false;
                    }
                    const alreadyBound =
                      node.threadId === childThreadId &&
                      node.worktreePath !== null &&
                      (node.ownedFiles.length === 0 || node.baseSource !== null);
                    if (alreadyBound) {
                      planThreads.set(childThreadId, args.rootThreadId);
                      return false;
                    }
                    const worktreeToBind =
                      !sharedBind &&
                      isolatedWorktree !== null &&
                      node.ownedFiles.length > 0 &&
                      (yield* hasConflictingRunningWorktree(
                        store,
                        claim.planId,
                        claim.nodeId,
                        isolatedWorktree,
                      ))
                        ? null
                        : isolatedWorktree;
                    const preserveBase =
                      node.baseSource === "prepared" ||
                      node.baseSource === "manual" ||
                      node.baseCommitSha !== null;
                    const shouldSetUnknownBase =
                      !preserveBase &&
                      node.baseSource === null &&
                      node.ownedFiles.length > 0 &&
                      worktreeToBind !== null;
                    const updated = yield* store.plans.bindNodeExecution(
                      claim.planId,
                      claim.nodeId,
                      {
                        launchAttemptId: claim.launchAttemptId,
                        expectedEpoch: claim.dispatchEpoch,
                        threadId: childThreadId,
                        taskId,
                        ...(worktreeToBind !== null ? { worktreePath: worktreeToBind } : {}),
                        ...(shouldSetUnknownBase
                          ? { baseCommitSha: null, baseSource: "unknown" as PlanBaseSource }
                          : {}),
                      },
                    );
                    if (updated === null) return false;
                    planThreads.set(childThreadId, args.rootThreadId);
                    return true;
                  }),
                );
                clearInFlightLaunch(claim.launchAttemptId, claim.dispatchEpoch);
                return committed;
              }),
            );
            if (bound) publishPlan(args.rootThreadId);
            return;
          }
          yield* store.withPlanLock(
            args.rootThreadId,
            Effect.sync(() => {
              clearInFlightLaunch(claim.launchAttemptId, claim.dispatchEpoch);
            }),
          );
          yield* recoverPlanClaim(
            args.rootThreadId,
            claim.planId,
            claim.nodeId,
            claim.launchAttemptId,
          ).pipe(
            Effect.catch((error) =>
              Effect.logWarning("Plan settle recovery failed.", {
                planId: claim.planId,
                nodeId: claim.nodeId,
                message: error.message,
              }),
            ),
          );
        }).pipe(
          Effect.ensuring(
            store.withPlanLock(
              args.rootThreadId,
              Effect.sync(() => {
                clearInFlightLaunch(claim.launchAttemptId, claim.dispatchEpoch);
              }),
            ),
          ),
        );
      }),
    ),
  );
  return yield* launched.pipe(
    Effect.catchIf(isReplayGated, (gated) => settleGatedReplay(args.rootThreadId, gated)),
  );
});
