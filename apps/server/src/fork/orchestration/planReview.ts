import { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { linkOf } from "./context.ts";
import {
  failInvalid,
  failStale,
  planUnreviewedText,
  probeReceipt,
  publishPlanAndDecisions,
  readActiveSnapshotChecked,
  requireLiveRootAndPlan,
  truncateCodeUnits,
  PlanForbidden,
} from "./plan.ts";
import { compareUtf8 } from "./planGate.ts";
import {
  isNodeApproved,
  isPlanApproved,
  REVIEW_EXEMPT_KINDS,
  reviewViewOf,
  type PlanRow,
  type PlanSnapshot,
} from "./planStore.ts";
import {
  PLAN_FULL_PAGE_MAX_BYTES,
  PLAN_LIMITS,
  type PlanFullView,
  type PlanNodeStatus,
  type PlanReviewView,
} from "./planWire.ts";
import { OrchStore, type MemberRow, type RoleRow } from "./store.ts";

const SPEC_REVIEWER_SLUG = "spec-reviewer";

const isLiveSpecReviewer = (member: MemberRow | null, rootThreadId: string) =>
  member !== null &&
  member.deletedAt === null &&
  member.rootThreadId === rootThreadId &&
  member.roleSlug === SPEC_REVIEWER_SLUG;

const reviewResult = (plan: PlanRow) => ({
  planId: plan.planId,
  planRevision: plan.revision,
  review: reviewViewOf(plan),
});

const requireActivePlan = Effect.fn("OrchPlanReview.requireActivePlan")(function* (
  store: OrchStore["Service"],
  rootThreadId: string,
  planId: string,
) {
  const mode = yield* store.getMode(rootThreadId);
  if (mode === null || mode.deletedAt !== null) {
    return yield* failStale("Orchestration root no longer exists.", { currentPlanId: null });
  }
  const plan = yield* store.plans.getActive(rootThreadId);
  if (plan === null || plan.planId !== planId) {
    return yield* failStale(`plan ${planId} is no longer active (now ${plan?.planId ?? "none"}).`, {
      currentPlanId: plan?.planId ?? null,
    });
  }
  return plan;
});

export const requestPlanReview = Effect.fn("OrchPlanReview.request")(function* (args: {
  readonly rootThreadId: string;
  readonly planId?: string | undefined;
  readonly reviewerThreadId: string;
}) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const updated = yield* store.withPlanLock(
    args.rootThreadId,
    store.transaction(
      Effect.gen(function* () {
        const { plan } = yield* requireLiveRootAndPlan(store, args.rootThreadId, args.planId);
        const member = yield* store.getMember(args.reviewerThreadId);
        const shell =
          args.reviewerThreadId === args.rootThreadId
            ? null
            : yield* threads
                .getThreadShell(ThreadId.make(args.reviewerThreadId))
                .pipe(Effect.orElseSucceed(() => null));
        if (
          args.reviewerThreadId === args.rootThreadId ||
          !isLiveSpecReviewer(member, args.rootThreadId) ||
          shell === null
        ) {
          return yield* failInvalid(
            `Thread ${linkOf(args.reviewerThreadId)} is not a live spec-reviewer of this tree yet. If t3_orch_delegate just returned it, retry plan_request_review once; otherwise delegate one locally with t3_orch_delegate role "spec-reviewer" (no target.environmentId; remote children cannot review plans).`,
          );
        }
        if (shell.deletedAt != null || shell.archivedAt != null) {
          return yield* failInvalid(
            `Thread ${linkOf(args.reviewerThreadId)} is ${shell.deletedAt != null ? "deleted" : "archived"} and cannot act through MCP. Delegate a new spec-reviewer with t3_orch_delegate role "spec-reviewer", then retry plan_request_review.`,
          );
        }
        if (isPlanApproved(plan)) {
          return yield* failInvalid(
            `Plan ${plan.planId} is already approved at structural revision ${plan.structuralRevision}; it needs review again only after a structural change.`,
          );
        }
        const next = yield* store.plans.transitionReview(plan.planId, {
          from: ["unreviewed", "in_review"],
          generation: plan.reviewGeneration,
          structuralRevision: plan.structuralRevision,
          to: "in_review",
          reviewerThreadId: args.reviewerThreadId,
        });
        if (next === null) {
          return yield* failStale("Plan review changed; read the plan again and retry.", {
            currentRevision: plan.structuralRevision,
          });
        }
        return next;
      }),
    ),
  );
  publishPlanAndDecisions(args.rootThreadId);
  return reviewResult(updated);
});

export const decidePlanReview = Effect.fn("OrchPlanReview.decide")(function* (args: {
  readonly rootThreadId: string;
  readonly callerId: string;
  readonly planId: string;
  readonly reviewRevision: number;
  readonly reviewGeneration: number;
  readonly verdict: "approve" | "reject";
  readonly note?: string | null | undefined;
}) {
  const store = yield* OrchStore;
  const note = args.note?.trim() ?? "";
  if (args.verdict === "reject" && (note.length < 1 || note.length > PLAN_LIMITS.maxReviewNote)) {
    return yield* failInvalid(
      "plan_reject requires a note (1-1000 characters) with the problems the coordinator must fix.",
    );
  }
  if (note.length > PLAN_LIMITS.maxReviewNote) {
    return yield* failInvalid("note exceeds 1000 characters.");
  }
  const updated = yield* store.withPlanLock(
    args.rootThreadId,
    store.transaction(
      Effect.gen(function* () {
        const plan = yield* requireActivePlan(store, args.rootThreadId, args.planId);
        if (plan.reviewState !== "in_review") {
          return yield* failInvalid(
            `Plan ${plan.planId} is not in review (state ${plan.reviewState}). Ask your parent with t3_orch_ask_parent to run plan_request_review with your thread, then wait for the assignment from t3_orch_send.`,
          );
        }
        if (args.callerId !== plan.reviewerThreadId) {
          return yield* new PlanForbidden({
            message: `Only the assigned spec-reviewer ${linkOf(plan.reviewerThreadId ?? "none")} can approve or reject plan ${plan.planId}.`,
          });
        }
        const member = yield* store.getMember(args.callerId);
        if (!isLiveSpecReviewer(member, args.rootThreadId)) {
          return yield* new PlanForbidden({
            message: `Only a live spec-reviewer of this tree can approve or reject plan ${plan.planId}.`,
          });
        }
        if (
          args.reviewGeneration !== plan.reviewGeneration ||
          args.reviewRevision !== plan.reviewRevision ||
          args.reviewRevision !== plan.structuralRevision
        ) {
          return yield* failStale(
            `you reviewed plan ${plan.planId} at structural revision ${args.reviewRevision}, generation ${args.reviewGeneration}; it is now ${plan.structuralRevision}/${plan.reviewGeneration}. Re-read with plan_full and review the current plan.`,
            { currentRevision: plan.structuralRevision },
          );
        }
        const next = yield* store.plans.transitionReview(plan.planId, {
          from: ["in_review"],
          generation: plan.reviewGeneration,
          structuralRevision: plan.structuralRevision,
          to: args.verdict === "approve" ? "approved" : "unreviewed",
          reason: args.verdict === "approve" ? null : "rejected",
          note: note === "" ? null : note,
          reviewedAt: args.verdict === "approve" ? "now" : null,
          ...(args.verdict === "approve" ? { nodeFlags: "clear" as const } : {}),
        });
        if (next === null) {
          return yield* failStale("Plan review changed; read the plan again and retry.", {
            currentRevision: plan.structuralRevision,
          });
        }
        return next;
      }),
    ),
  );
  publishPlanAndDecisions(args.rootThreadId);
  return reviewResult(updated);
});

const OWNER_STALE = "Plan review changed since you opened it.";

export const ownerSetPlanReview = Effect.fn("OrchPlanReview.ownerSet")(function* (args: {
  readonly rootThreadId: string;
  readonly planId: string;
  readonly action: "approve" | "revoke";
  readonly structuralRevision: number;
  readonly reviewGeneration: number;
}) {
  const store = yield* OrchStore;
  const updated = yield* store.withThreadLock(
    args.rootThreadId,
    store.withPlanLock(
      args.rootThreadId,
      store.transaction(
        Effect.gen(function* () {
          const plan = yield* requireActivePlan(store, args.rootThreadId, args.planId);
          const snap =
            args.action === "revoke"
              ? yield* store.plans.getActiveSnapshot(plan.rootThreadId)
              : null;
          // Delta review leaves untouched lanes approved while the plan reads unreviewed; the owner can still revoke them.
          const retainsApproval =
            isPlanApproved(plan) ||
            (snap?.nodes.some(
              (node) =>
                node.compactedInto === null &&
                node.status !== "done" &&
                !REVIEW_EXEMPT_KINDS.has(node.kind) &&
                !node.reviewPending,
            ) ??
              false);
          if (
            plan.structuralRevision !== args.structuralRevision ||
            plan.reviewGeneration !== args.reviewGeneration ||
            (args.action === "revoke" && !retainsApproval)
          ) {
            return yield* failStale(OWNER_STALE, { currentRevision: plan.structuralRevision });
          }
          const next = yield* store.plans.transitionReview(
            plan.planId,
            args.action === "approve"
              ? {
                  from: ["unreviewed", "in_review", "approved", "owner_approved"],
                  generation: plan.reviewGeneration,
                  structuralRevision: plan.structuralRevision,
                  to: "owner_approved",
                  reason: null,
                  note: null,
                  reviewedAt: "now",
                  nodeFlags: "clear",
                }
              : {
                  from: ["unreviewed", "in_review", "approved", "owner_approved"],
                  generation: plan.reviewGeneration,
                  structuralRevision: plan.structuralRevision,
                  to: "unreviewed",
                  reason: "revoked",
                  note: null,
                  reviewedAt: null,
                  nodeFlags: "markActive",
                },
          );
          if (next === null) {
            return yield* failStale(OWNER_STALE, { currentRevision: plan.structuralRevision });
          }
          return next;
        }),
      ),
    ),
  );
  publishPlanAndDecisions(args.rootThreadId);
  return reviewResult(updated);
});

const CURSOR_PATTERN =
  /^pf3:(plan_[A-Za-z0-9_-]{1,35}):([0-9]{1,9}):([0-9]{1,9}):(all|[0-9]{1,2}):(-?[0-9]{1,16}):([a-z0-9][a-z0-9-]{0,47})$/;
const WORST_CURSOR_TAIL = `-${"9".repeat(16)}:${"x".repeat(48)}`;
const DEFAULT_FULL_LIMIT = 100;
const NODE_STATUS_ORDER: ReadonlyArray<PlanNodeStatus> = [
  "pending",
  "running",
  "done",
  "failed",
  "blocked",
];

const statusMaskOf = (statuses: ReadonlyArray<PlanNodeStatus> | undefined): string =>
  statuses === undefined
    ? "all"
    : String(statuses.reduce((mask, status) => mask | (1 << NODE_STATUS_ORDER.indexOf(status)), 0));

const compareNodeKey = (
  a: { readonly sortKey: number; readonly nodeId: string },
  b: { readonly sortKey: number; readonly nodeId: string },
): number => (a.sortKey !== b.sortKey ? a.sortKey - b.sortKey : compareUtf8(a.nodeId, b.nodeId));

const fullNodesOf = (snap: PlanSnapshot, statuses: ReadonlySet<PlanNodeStatus> | null) => {
  const depsByNode = new Map<string, Array<string>>();
  for (const edge of snap.edges) {
    const list = depsByNode.get(edge.nodeId) ?? [];
    list.push(edge.dependsOn);
    depsByNode.set(edge.nodeId, list);
  }
  const nodes =
    statuses === null ? [...snap.nodes] : snap.nodes.filter((node) => statuses.has(node.status));
  return nodes.toSorted(compareNodeKey).map((node) => ({
    nodeId: node.nodeId,
    title: node.title,
    kind: node.kind,
    status: node.status,
    dependsOn: depsByNode.get(node.nodeId) ?? [],
    ownedFiles: [...node.ownedFiles],
    produces: [...node.produces],
    consumes: [...node.consumes],
    allowEmpty: node.allowEmpty,
    artifactPath: node.artifactPath,
    notes: node.notes,
    spec: node.spec,
    doneVia: node.doneVia,
    attestedSha: node.attestedSha,
    reviewSlot: node.reviewSlot,
    exclusiveResource: node.exclusiveResource,
    sortKey: node.sortKey,
    ...(node.reviewPending ? { reviewPending: true } : {}),
  }));
};

const numericSuffix = (id: string): number => Number(id.slice(1));

const jsonBytes = (value: unknown): number => Buffer.byteLength(JSON.stringify(value));

const fullMetaOf = (snap: PlanSnapshot) => ({
  meta: {
    title: snap.plan.title,
    policy: snap.plan.policy,
    workspace:
      snap.plan.workspacePath === null
        ? { mode: "worktree" as const }
        : { mode: "shared" as const, path: snap.plan.workspacePath },
    ambientFiles: [...snap.plan.ambientFiles],
  },
  decisions: snap.decisions
    .toSorted((a, b) => numericSuffix(a.decisionId) - numericSuffix(b.decisionId))
    .map((decision) => ({
      decisionId: decision.decisionId,
      nodeId: decision.nodeId,
      question: decision.question,
      options: [...decision.options],
      status: decision.status,
      answer:
        decision.answer === null
          ? null
          : truncateCodeUnits(decision.answer, PLAN_LIMITS.maxDecisionAnswerView),
      context: decision.context,
      supersedesDecisionId: decision.supersedesDecisionId,
    })),
  openFindings: snap.findings
    .filter((finding) => finding.status === "open" || finding.status === "assigned")
    .toSorted((a, b) => numericSuffix(a.findingId) - numericSuffix(b.findingId))
    .map((finding) => ({
      findingId: finding.findingId,
      severity: finding.severity,
      summary: finding.summary,
      nodeId: finding.nodeId,
      status: finding.status,
      note: finding.note,
    })),
});

type PlanFullResult = {
  readonly action: "plan_full";
  readonly planId: string | null;
  readonly planRevision?: number;
  readonly review?: PlanReviewView;
  readonly full: PlanFullView | null;
  readonly nextCursor: string | null;
};

export const getPlanFull = Effect.fn("OrchPlanReview.full")(function* (args: {
  readonly rootThreadId: string;
  readonly planId?: string | undefined;
  readonly cursor?: string | undefined;
  readonly limit?: number | undefined;
  readonly statuses?: ReadonlyArray<PlanNodeStatus> | undefined;
}) {
  if (
    args.statuses !== undefined &&
    (args.statuses.length < 1 ||
      args.statuses.length > NODE_STATUS_ORDER.length ||
      new Set(args.statuses).size !== args.statuses.length ||
      args.statuses.some((status) => !NODE_STATUS_ORDER.includes(status)))
  ) {
    return yield* failInvalid(
      `statuses must list 1-5 distinct node statuses (${NODE_STATUS_ORDER.join(", ")}).`,
    );
  }
  const statusMask = statusMaskOf(args.statuses);
  if (args.cursor?.startsWith("pf2:") === true) {
    return yield* failInvalid("Cursor format changed; call plan_full again without cursor.");
  }
  const match = args.cursor === undefined ? null : CURSOR_PATTERN.exec(args.cursor);
  if (args.cursor !== undefined && match === null) {
    return yield* failInvalid("cursor is not a plan_full cursor; omit it to start again.");
  }
  const cursor =
    match === null
      ? null
      : {
          planId: match[1]!,
          planRevision: Number(match[2]),
          nextDecision: Number(match[3]),
          statusMask: match[4]!,
          sortKey: Number(match[5]),
          nodeId: match[6]!,
        };
  if (cursor !== null && cursor.statusMask !== statusMask) {
    return yield* failInvalid(
      "cursor was issued for a different statuses filter; repeat the same statuses or call plan_full again without cursor.",
    );
  }
  const store = yield* OrchStore;
  const snap = yield* store.transaction(
    readActiveSnapshotChecked(args.rootThreadId, args.planId ?? cursor?.planId).pipe(
      Effect.provideService(OrchStore, store),
    ),
  );
  if (snap === null) {
    return { action: "plan_full", planId: null, full: null, nextCursor: null } as PlanFullResult;
  }
  const { plan } = snap;
  if (
    cursor !== null &&
    (cursor.planId !== plan.planId ||
      cursor.planRevision !== plan.revision ||
      cursor.nextDecision !== plan.nextDecision)
  ) {
    return yield* failStale(
      `plan ${plan.planId} changed (revision now ${plan.revision}, next decision ${plan.nextDecision}) since page 1; call plan_full again without cursor.`,
      { currentRevision: plan.structuralRevision },
    );
  }

  const nodes = fullNodesOf(snap, args.statuses === undefined ? null : new Set(args.statuses));
  const total = nodes.length;
  const offset = cursor === null ? 0 : nodes.findIndex((node) => compareNodeKey(node, cursor) > 0);
  const start = offset === -1 ? total : offset;
  const limit = args.limit ?? DEFAULT_FULL_LIMIT;
  const cursorPrefix = `pf3:${plan.planId}:${plan.revision}:${plan.nextDecision}:${statusMask}`;
  const head = cursor === null ? fullMetaOf(snap) : {};
  const page = { structuralRevision: plan.structuralRevision, offset: start, total };
  const result = (full: PlanFullView, nextCursor: string | null): PlanFullResult => ({
    action: "plan_full",
    planId: plan.planId,
    planRevision: plan.revision,
    review: reviewViewOf(plan),
    full,
    nextCursor,
  });
  let bytes = jsonBytes(
    result({ ...head, nodes: [], page }, `${cursorPrefix}:${WORST_CURSOR_TAIL}`),
  );
  const taken: Array<(typeof nodes)[number]> = [];
  for (let index = start; index < total && taken.length < limit; index += 1) {
    const size = jsonBytes(nodes[index]) + 1;
    if (taken.length > 0 && bytes + size > PLAN_FULL_PAGE_MAX_BYTES) break;
    taken.push(nodes[index]!);
    bytes += size;
  }
  const last = taken.at(-1);
  const nextCursor =
    start + taken.length < total && last !== undefined
      ? `${cursorPrefix}:${last.sortKey}:${last.nodeId}`
      : null;
  return result({ ...head, nodes: taken, page }, nextCursor);
});

const requireReviewedPlanText = (plan: PlanRow | null): string =>
  plan === null
    ? "This tree requires a reviewed plan before implementation work starts, and it has no active plan. Create one with t3_orch_plan plan_init, delegate a spec-reviewer, run plan_request_review, and delegate implementation after it approves; the owner can also approve the plan in the Ops dock."
    : `This tree requires a reviewed plan before implementation work starts. ${planUnreviewedText(plan)}`;

const EXEMPT_ROLE_SLUGS = new Set([
  "speccer",
  "spec-reviewer",
  "reviewer",
  "researcher",
  "lead",
  "fanout-orchestrator",
]);
const GATED_ROLE_SLUGS = new Set([
  "implementer",
  "high-reasoning-implementer",
  "tester",
  "mechanical-implementer",
]);

/** Roles that write code or run tests. Built-in slugs keep their class when their settings are edited; a custom role follows its base and upstream, and an unknown role follows its upstream name. */
const isImplementationRole = (
  slug: string | null,
  upstream: string | undefined,
  roles: ReadonlyArray<RoleRow>,
): boolean => {
  if (slug !== null && EXEMPT_ROLE_SLUGS.has(slug)) return false;
  if (slug !== null && GATED_ROLE_SLUGS.has(slug)) return true;
  const row = slug === null ? undefined : roles.find((candidate) => candidate.slug === slug);
  if (row !== undefined) {
    return (
      (row.inheritsFrom !== null && GATED_ROLE_SLUGS.has(row.inheritsFrom)) ||
      row.upstreamRole === "implementation" ||
      row.upstreamRole === "test"
    );
  }
  return (
    upstream === undefined ||
    upstream === "implementation" ||
    upstream === "test" ||
    upstream === "general"
  );
};

export type Admission =
  | { readonly _tag: "Admitted" }
  | { readonly _tag: "Refused"; readonly message: string };

const ADMITTED: Admission = { _tag: "Admitted" };

const PLAN_NODE_NAMESPACE = /^fork-plan:(plan_[A-Za-z0-9_-]{1,35}):([a-z0-9][a-z0-9-]{0,47})$/;

export const isPlanNodeNamespace = (namespace: string | undefined): boolean =>
  PLAN_NODE_NAMESPACE.test(namespace ?? "");

export const admitReviewedPlan = Effect.fn("OrchPlanReview.admit")(function* (input: {
  readonly root: string;
  readonly slug: string | null;
  readonly upstream: string | undefined;
  readonly commandId: string;
  readonly namespace?: string | undefined;
}) {
  const store = yield* OrchStore;
  const planNode = PLAN_NODE_NAMESPACE.exec(input.namespace ?? "");
  const { mode, roles, plan, gatedNode } = yield* store.withPlanLock(
    input.root,
    store.transaction(
      Effect.gen(function* () {
        const plan = yield* store.plans.getActive(input.root);
        return {
          mode: yield* store.getMode(input.root),
          roles: yield* store.listRoles(),
          plan,
          gatedNode:
            planNode === null || plan === null || plan.planId !== planNode[1]
              ? null
              : yield* store.plans.getNode(plan.planId, planNode[2]!),
        };
      }),
    ),
  );
  // A plan work node never starts unapproved, whatever the tree's requireReviewedPlan says.
  const gated =
    planNode !== null ||
    (mode !== null &&
      mode.enabled &&
      mode.deletedAt === null &&
      mode.requireReviewedPlan &&
      isImplementationRole(input.slug, input.upstream, roles));
  if (!gated) return ADMITTED;
  if (
    gatedNode !== null
      ? isNodeApproved(gatedNode)
      : planNode === null && plan !== null && isPlanApproved(plan)
  ) {
    return ADMITTED;
  }
  const receipt = yield* probeReceipt(input.commandId);
  if (receipt === "accepted") return ADMITTED;
  if (receipt === "store_error") {
    return {
      _tag: "Refused",
      message:
        "Could not check whether this delegation already started; retry the same call in a moment.",
    } as Admission;
  }
  const message =
    gatedNode !== null && plan?.reviewReason === "changed"
      ? `Node "${gatedNode.nodeId}" changed after review; request a review (other approved nodes stay launchable).`
      : gatedNode !== null
        ? `Node "${gatedNode.nodeId}" is not approved yet. ${requireReviewedPlanText(plan)}`
        : requireReviewedPlanText(plan);
  return { _tag: "Refused", message } as Admission;
});
