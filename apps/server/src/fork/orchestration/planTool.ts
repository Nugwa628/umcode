import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { liveDelegation } from "./agentPolicy.ts";
import { requireMember } from "./gate.ts";
import {
  addPlanDecision,
  addPlanFinding,
  addPlanNode,
  getPlanBrief,
  getPlanCoverage,
  getPlanDecisions,
  getPlanReady,
  getPlanTree,
  getPlanValidate,
  initPlan,
  mutatePlan,
  removePlanNode,
  updatePlanFinding,
  updatePlanNode,
  updatePlanPolicy,
  verifyPlanLane,
  type PlanError,
} from "./plan.ts";
import {
  PlanFindingStatus,
  PlanNodeStatus,
  PlanToolInput,
  PlanToolResult,
  type PlanToolAction,
} from "./planWire.ts";
import { decidePlanReview, getPlanFull, requestPlanReview } from "./planReview.ts";
import { OrchStore } from "./store.ts";
import { orchestrationMembersOnly, refusalText } from "./visibility.ts";

const READ_ACTIONS: ReadonlySet<PlanToolAction> = new Set([
  "plan_tree",
  "plan_full",
  "plan_ready",
  "plan_validate",
  "plan_brief",
  "plan_coverage",
  "plan_decisions",
]);

const REVIEWER_ACTIONS: ReadonlySet<PlanToolAction> = new Set([
  "plan_tree",
  "plan_full",
  "plan_brief",
  "plan_validate",
  "plan_ready",
  "plan_coverage",
  "plan_decisions",
  "plan_approve",
  "plan_reject",
]);

const REVIEWER_ONLY_TEXT =
  "As a spec-reviewer you can read the plan (plan_tree, plan_full, plan_brief, …) and record a verdict with plan_approve or plan_reject; put problems in the plan_reject note.";

const WORKER_ACTIONS: ReadonlySet<PlanToolAction> = new Set([...READ_ACTIONS, "finding_add"]);

export const WORKER_ONLY_TEXT =
  "You can read the plan (plan_tree, plan_full, plan_brief, …) and record findings with finding_add; ask your parent with t3_orch_ask_parent for anything else.";

const isReadAction = (input: PlanToolInput): boolean => READ_ACTIONS.has(input.action);

const PLAN_MUTATE_DISALLOWED_FIELDS = [
  "nodeId",
  "title",
  "kind",
  "status",
  "dependsOn",
  "gates",
  "ownedFiles",
  "produces",
  "consumes",
  "allowEmpty",
  "artifactPath",
  "notes",
  "spec",
  "sortKey",
  "reviewSlot",
  "exclusiveResource",
  "threadId",
  "baseRef",
  "attestedSha",
  "nodes",
] as const satisfies ReadonlyArray<keyof PlanToolInput>;

const PlanTool = Tool.make("t3_orch_plan", {
  description:
    'The orchestration plan for this tree: a DAG of nodes (seam, lane, build, review, decision) with owned files, interfaces, findings and owner decisions. Read: plan_tree (live tree, open-front counts and review state), plan_full (every node with its stored fields, paged by cursor), plan_ready, plan_validate (Gate-1), plan_brief, plan_coverage, plan_decisions. Coordinator only: plan_init, plan_add_node, plan_update_node, plan_remove_node, plan_mutate, plan_policy, plan_verify_lane (marks file-owning nodes done), finding_update. plan_mutate {expectedRevision: planRevision, ops:[{op:"add",node}|{op:"update",nodeId,…}|{op:"remove",nodeId}]} applies ordered shape edits atomically (later ops may reference nodes earlier ops add); status changes stay in plan_update_node, whose expectedRevision is the node revision. Put reviewed plan instructions in spec (notes is the runtime log). Review gate: t3_orch_delegate a "spec-reviewer", plan_request_review {threadId} assigns it, then t3_orch_send it the assignment; work-node launches need an approved plan (review nodes are never gated), and a structural edit makes the plan unreviewed again. The owner can also approve in the Plan tab. The assigned spec-reviewer reads with plan_full and records plan_approve or plan_reject {planId, reviewRevision, reviewGeneration, note} using the values from its plan_full result. Anyone: finding_add (on work or review nodes). Root and depth-1 leads: decision_add (optional context and supersedesDecisionId). Only the owner resolves decisions or defers findings, in the Ops dock. Launch a ready node with t3_orch_delegate planNodeId. Workspace: plan_init `workspace:{mode:"shared",path}` runs every lane in one existing checkout instead of a worktree each; verify then diffs content snapshots, ignores gitignored files, and reports siblings\' concurrent edits as foreign (informational, non-blocking: launch all disjoint ready lanes in parallel; only strays fail verify). `ambientFiles` (shared only) are globs such as lockfiles that any lane may touch. Direct completion: plan_init nodes may start `status:"done"`, and plan_update_node moves pending to done once prerequisites are done and no findings are open; file-owning nodes need notes and no launch history (adopted work), `attestedSha` names a commit that exists in the workspace. `reviewSlot` on a review node names one persistent reviewer that later review nodes of the slot reuse; one running node per slot. Share a slot only between related reviews; a reviewer serves at most 3 reviews (1 + 2 re-checks), then the slot starts a fresh one. `exclusiveResource` (e.g. "gpu") on any non-decision node: at most one running node of the plan holds it; plan_ready lists held nodes.',
  parameters: PlanToolInput,
  success: PlanToolResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    OrchStore,
  ],
})
  .annotate(Tool.Title, "Manage the orchestration plan DAG")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(McpSchema.EnabledWhen, orchestrationMembersOnly);

export const PlanToolkit = Toolkit.make(PlanTool);

const isFailure = Schema.is(OrchestratorMcpFailure);
const isNodeStatus = Schema.is(PlanNodeStatus);
const isFindingStatus = Schema.is(PlanFindingStatus);

const invalid = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

const needs = <A>(value: A | undefined, message: string) =>
  value === undefined ? Effect.fail(invalid(message)) : Effect.succeed(value);

const requireRoot = (kind: string, action: PlanToolAction) =>
  kind === "root"
    ? Effect.void
    : Effect.fail(invalid(`Only the orchestration root can run ${action}.`));

const toMcpFailure = (error: PlanError | OrchestratorMcpFailure): OrchestratorMcpFailure => {
  if (isFailure(error)) return error;
  switch (error._tag) {
    case "PlanStale":
      return invalid(`stale: ${error.message}`);
    case "PlanNotFound":
    case "PlanConflictError":
    case "PlanInvalid":
    case "PlanForbidden":
      return invalid(error.message);
    case "OrchStoreError":
      return new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message });
  }
};

const handle = Effect.fn("orchestration.plan")(function* (input: PlanToolInput) {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  const caller = yield* requireMember(scope, "t3_orch_plan");
  const rootThreadId = caller.membership.rootThreadId;
  const callerId = caller.thread.threadId;
  const callerKind = caller.membership.kind;

  if (callerKind !== "root") {
    const store = yield* OrchStore;
    const live = yield* liveDelegation(store, caller.membership);
    if (live === null) return yield* invalid(refusalText("t3_orch_plan"));
    const row = yield* store.getMember(callerId);
    const isReviewer =
      row !== null &&
      row.deletedAt === null &&
      row.rootThreadId === rootThreadId &&
      row.roleSlug === "spec-reviewer";
    if (isReviewer) {
      if (!REVIEWER_ACTIONS.has(input.action)) return yield* invalid(REVIEWER_ONLY_TEXT);
    } else if (!live.canDelegate && !WORKER_ACTIONS.has(input.action)) {
      return yield* invalid(WORKER_ONLY_TEXT);
    }
  }

  if (
    input.action !== "plan_init" &&
    (input.workspace !== undefined || input.ambientFiles !== undefined)
  ) {
    return yield* invalid("workspace and ambientFiles are set only by plan_init.");
  }

  switch (input.action) {
    case "plan_init": {
      yield* requireRoot(callerKind, input.action);
      const title = yield* needs(input.title, "plan_init requires title.");
      const view = yield* initPlan({
        rootThreadId,
        callerId,
        title,
        replace: input.replace,
        expectedRevision: input.expectedRevision,
        policy: input.policy,
        nodes: input.nodes,
        workspace: input.workspace,
        ambientFiles: input.ambientFiles,
      });
      return {
        action: "plan_init",
        planId: view.plan?.planId ?? null,
        ...(view.plan === null ? {} : { planRevision: view.plan.revision }),
        view,
        gate: view.gate,
        counts: view.counts,
      } satisfies PlanToolResult;
    }

    case "plan_add_node": {
      yield* requireRoot(callerKind, input.action);
      const nodeId = yield* needs(input.nodeId, "plan_add_node requires nodeId.");
      const title = yield* needs(input.title, "plan_add_node requires title.");
      const kind = yield* needs(input.kind, "plan_add_node requires kind.");
      if (input.attestedSha !== undefined) {
        return yield* invalid("plan_add_node does not take attestedSha; use plan_update_node.");
      }
      if (input.reviewSlot === null) {
        return yield* invalid("plan_add_node reviewSlot cannot be null.");
      }
      if (input.exclusiveResource === null) {
        return yield* invalid("plan_add_node exclusiveResource cannot be null.");
      }
      const added = yield* addPlanNode({
        rootThreadId,
        planId: input.planId,
        expectedRevision: input.expectedRevision,
        node: {
          nodeId,
          title,
          kind,
          ...(input.dependsOn === undefined ? {} : { dependsOn: input.dependsOn }),
          ...(input.ownedFiles === undefined ? {} : { ownedFiles: input.ownedFiles }),
          ...(input.produces === undefined ? {} : { produces: input.produces }),
          ...(input.consumes === undefined ? {} : { consumes: input.consumes }),
          ...(input.allowEmpty === undefined ? {} : { allowEmpty: input.allowEmpty }),
          ...(input.artifactPath === undefined ? {} : { artifactPath: input.artifactPath }),
          ...(input.notes === undefined ? {} : { notes: input.notes }),
          ...(input.spec === undefined ? {} : { spec: input.spec }),
          ...(input.sortKey === undefined ? {} : { sortKey: input.sortKey }),
          ...(input.reviewSlot === undefined ? {} : { reviewSlot: input.reviewSlot }),
          ...(input.exclusiveResource === undefined
            ? {}
            : { exclusiveResource: input.exclusiveResource }),
        },
      });
      return {
        action: "plan_add_node",
        planId: added.planId,
        planRevision: added.planRevision,
        node: added.node,
        gate: added.view.gate,
        counts: added.view.counts,
      } satisfies PlanToolResult;
    }

    case "plan_update_node": {
      yield* requireRoot(callerKind, input.action);
      const nodeId = yield* needs(input.nodeId, "plan_update_node requires nodeId.");
      let nodeStatus: PlanNodeStatus | undefined;
      if (input.status !== undefined) {
        if (!isNodeStatus(input.status)) {
          return yield* invalid(
            `Invalid node status "${input.status}"; expected pending, running, done, failed, or blocked.`,
          );
        }
        nodeStatus = input.status;
      }
      const updated = yield* updatePlanNode({
        rootThreadId,
        planId: input.planId,
        expectedRevision: input.expectedRevision,
        nodeId,
        title: input.title,
        status: nodeStatus,
        dependsOn: input.dependsOn,
        ownedFiles: input.ownedFiles,
        produces: input.produces,
        consumes: input.consumes,
        allowEmpty: input.allowEmpty,
        artifactPath: input.artifactPath,
        notes: input.notes,
        spec: input.spec,
        sortKey: input.sortKey,
        threadId: input.threadId,
        baseRef: input.baseRef,
        attestedSha: input.attestedSha,
        reviewSlot: input.reviewSlot,
        exclusiveResource: input.exclusiveResource,
      });
      return {
        action: "plan_update_node",
        planId: updated.planId,
        planRevision: updated.planRevision,
        node: updated.node,
        gate: updated.view.gate,
        counts: updated.view.counts,
      } satisfies PlanToolResult;
    }

    case "plan_remove_node": {
      yield* requireRoot(callerKind, input.action);
      const nodeId = yield* needs(input.nodeId, "plan_remove_node requires nodeId.");
      const removed = yield* removePlanNode({
        rootThreadId,
        planId: input.planId,
        expectedRevision: input.expectedRevision,
        nodeId,
      });
      return {
        action: "plan_remove_node",
        planId: removed.planId,
        planRevision: removed.planRevision,
        removedNodeId: removed.removedNodeId,
        gate: removed.view.gate,
        counts: removed.view.counts,
      } satisfies PlanToolResult;
    }

    case "plan_mutate": {
      yield* requireRoot(callerKind, input.action);
      const extraFields = PLAN_MUTATE_DISALLOWED_FIELDS.filter(
        (field) => input[field] !== undefined,
      );
      if (extraFields.length > 0) {
        return yield* invalid(
          `plan_mutate takes ops instead of top-level node fields (${extraFields.join(", ")}).`,
        );
      }
      const ops = yield* needs(input.ops, "plan_mutate requires ops.");
      const expectedRevision = yield* needs(
        input.expectedRevision,
        "plan_mutate requires expectedRevision (planRevision).",
      );
      const mutated = yield* mutatePlan({
        rootThreadId,
        planId: input.planId,
        expectedRevision,
        ops,
      });
      return {
        action: "plan_mutate",
        planId: mutated.planId,
        planRevision: mutated.planRevision,
        nodes: mutated.nodes,
        removedNodeIds: mutated.removedNodeIds,
        gate: mutated.view.gate,
        counts: mutated.view.counts,
      } satisfies PlanToolResult;
    }

    case "plan_policy": {
      yield* requireRoot(callerKind, input.action);
      const policy = yield* needs(input.policy, "plan_policy requires policy.");
      const updated = yield* updatePlanPolicy({
        rootThreadId,
        planId: input.planId,
        expectedRevision: input.expectedRevision,
        policy,
      });
      return {
        action: "plan_policy",
        planId: updated.planId,
        planRevision: updated.planRevision,
        policy: updated.policy,
        policyRevision: updated.policyRevision,
      } satisfies PlanToolResult;
    }

    case "plan_tree": {
      const res = yield* getPlanTree(rootThreadId, input.planId);
      return {
        action: "plan_tree",
        planId: res.planId,
        ...(res.planRevision === undefined ? {} : { planRevision: res.planRevision }),
        tree: res.tree,
        gate: res.view.gate,
        counts: res.view.counts,
        ...(res.view.plan?.review === undefined ? {} : { review: res.view.plan.review }),
      } satisfies PlanToolResult;
    }

    case "plan_full": {
      const res = yield* getPlanFull({
        rootThreadId,
        planId: input.planId,
        cursor: input.cursor,
        limit: input.limit,
      });
      return res satisfies PlanToolResult;
    }

    case "plan_request_review": {
      yield* requireRoot(callerKind, input.action);
      const threadId = yield* needs(input.threadId, "plan_request_review requires threadId.");
      return {
        action: "plan_request_review",
        ...(yield* requestPlanReview({
          rootThreadId,
          planId: input.planId,
          reviewerThreadId: threadId,
        })),
      } satisfies PlanToolResult;
    }

    case "plan_approve":
    case "plan_reject": {
      const planId = yield* needs(input.planId, `${input.action} requires planId.`);
      const reviewRevision = yield* needs(
        input.reviewRevision,
        `${input.action} requires reviewRevision.`,
      );
      const reviewGeneration = yield* needs(
        input.reviewGeneration,
        `${input.action} requires reviewGeneration.`,
      );
      return {
        action: input.action,
        ...(yield* decidePlanReview({
          rootThreadId,
          callerId,
          planId,
          reviewRevision,
          reviewGeneration,
          verdict: input.action === "plan_approve" ? "approve" : "reject",
          note: input.note,
        })),
      } satisfies PlanToolResult;
    }

    case "plan_ready": {
      const res = yield* getPlanReady(rootThreadId, input.planId);
      return {
        action: "plan_ready",
        planId: res.planId,
        ...(res.planRevision === undefined ? {} : { planRevision: res.planRevision }),
        ready: res.ready,
        held: res.held,
        gate: res.view.gate,
        counts: res.view.counts,
      } satisfies PlanToolResult;
    }

    case "plan_validate": {
      const res = yield* getPlanValidate(rootThreadId, input.planId);
      return {
        action: "plan_validate",
        planId: res.planId,
        ...(res.planRevision === undefined ? {} : { planRevision: res.planRevision }),
        gate: res.gate,
        counts: res.counts,
      } satisfies PlanToolResult;
    }

    case "plan_brief": {
      const nodeId = yield* needs(input.nodeId, "plan_brief requires nodeId.");
      const res = yield* getPlanBrief(rootThreadId, nodeId, input.planId);
      return {
        action: "plan_brief",
        planId: res.planId,
        planRevision: res.planRevision,
        brief: res.brief,
        node: res.node,
      } satisfies PlanToolResult;
    }

    case "plan_coverage": {
      const res = yield* getPlanCoverage(rootThreadId, input.planId);
      return {
        action: "plan_coverage",
        planId: res.planId,
        ...(res.planRevision === undefined ? {} : { planRevision: res.planRevision }),
        findings: res.findings,
        counts: res.counts,
      } satisfies PlanToolResult;
    }

    case "plan_decisions": {
      const res = yield* getPlanDecisions(rootThreadId, input.planId);
      return {
        action: "plan_decisions",
        planId: res.planId,
        ...(res.planRevision === undefined ? {} : { planRevision: res.planRevision }),
        decisions: res.decisions,
        counts: res.counts,
      } satisfies PlanToolResult;
    }

    case "plan_verify_lane": {
      yield* requireRoot(callerKind, input.action);
      const nodeId = yield* needs(input.nodeId, "plan_verify_lane requires nodeId.");
      const res = yield* verifyPlanLane({
        rootThreadId,
        callerId,
        nodeId,
        planId: input.planId,
        expectedRevision: input.expectedRevision,
        baseRef: input.baseRef,
        markDone: input.markDone,
      });
      return {
        action: "plan_verify_lane",
        planId: res.planId,
        planRevision: res.planRevision,
        verify: res.verify,
        node: res.node,
      } satisfies PlanToolResult;
    }

    case "finding_add": {
      const source = yield* needs(input.source, "finding_add requires source.");
      const severity = yield* needs(input.severity, "finding_add requires severity.");
      const summary = yield* needs(input.summary, "finding_add requires summary.");
      const res = yield* addPlanFinding({
        rootThreadId,
        callerId,
        planId: input.planId,
        source,
        severity,
        summary,
        nodeId: input.nodeId,
        note: input.note,
      });
      return {
        action: "finding_add",
        planId: res.planId,
        planRevision: res.planRevision,
        finding: res.finding,
        counts: res.view.counts,
      } satisfies PlanToolResult;
    }

    case "finding_update": {
      yield* requireRoot(callerKind, input.action);
      const findingId = yield* needs(input.findingId, "finding_update requires findingId.");
      let findingStatus: PlanFindingStatus | undefined;
      if (input.status !== undefined) {
        if (!isFindingStatus(input.status)) {
          return yield* invalid(
            `Invalid finding status "${input.status}"; expected open, assigned, or verified_closed.`,
          );
        }
        findingStatus = input.status;
      }
      const res = yield* updatePlanFinding({
        rootThreadId,
        callerId,
        planId: input.planId,
        expectedRevision: input.expectedRevision,
        findingId,
        nodeId: input.nodeId,
        status: findingStatus,
        note: input.note,
      });
      return {
        action: "finding_update",
        planId: res.planId,
        planRevision: res.planRevision,
        finding: res.finding,
        counts: res.view.counts,
      } satisfies PlanToolResult;
    }

    case "decision_add": {
      const live = yield* liveDelegation(yield* OrchStore, caller.membership);
      if (live === null) return yield* invalid(refusalText("t3_orch_plan"));
      if (!live.canAskUser) {
        return yield* invalid(
          "Only the orchestration root and depth-1 leads add owner decisions. Ask your parent with t3_orch_ask_parent; it escalates if the owner must decide.",
        );
      }
      const question = yield* needs(input.question, "decision_add requires question.");
      const res = yield* addPlanDecision({
        rootThreadId,
        callerId,
        canGate: callerKind === "root",
        planId: input.planId,
        expectedRevision: input.expectedRevision,
        question,
        context: input.context,
        supersedesDecisionId: input.supersedesDecisionId,
        options: input.options,
        linkedFindingIds: input.linkedFindingIds,
        nodeId: input.nodeId,
        title: input.title,
        dependsOn: input.dependsOn,
        gates: input.gates,
        sortKey: input.sortKey,
      });
      return {
        action: "decision_add",
        planId: res.planId,
        planRevision: res.planRevision,
        decision: res.decision,
        node: res.node,
        counts: res.view.counts,
        ...(res.warning === undefined ? {} : { warning: res.warning }),
      } satisfies PlanToolResult;
    }
  }
}, Effect.mapError(toMcpFailure));

export const planHandlersLayer = McpToolAccess.toLayer(PlanToolkit, {
  t3_orch_plan: McpToolAccess.either(
    isReadAction,
    McpToolAccess.readsAsCaller(handle),
    McpToolAccess.actsAsCaller(handle),
  ),
});
