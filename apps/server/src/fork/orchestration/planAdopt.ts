import { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { linkOf } from "./context.ts";
import {
  failInvalid,
  failNotFound,
  failStale,
  PlanForbidden,
  requireLiveRootAndPlan,
  updatePlanNode,
} from "./plan.ts";
import { buildPlanView } from "./planStore.ts";
import type { PlanNodeView } from "./planWire.ts";
import { OrchStore } from "./store.ts";

export interface AdoptPlanRunInput {
  readonly planId?: string;
  readonly nodeId: string;
  readonly threadId: string;
  readonly expectedRevision: number;
  readonly baseRef?: string;
  readonly notes?: string;
}

export interface AdoptPlanRunArgs extends AdoptPlanRunInput {
  readonly rootThreadId: string;
  readonly callerId: string;
}

export interface AdoptPlanRunResult {
  readonly planId: string;
  readonly planRevision: number;
  readonly node: PlanNodeView;
  readonly warning?: string;
}

// Mirrors plan.ts isChildQuiescent: no active run and no pending background task; unreadable shell is not quiet.
const adoptedThreadState = Effect.fn("OrchPlanAdopt.threadState")(function* (threadId: string) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const result = yield* threads.getThreadShell(ThreadId.make(threadId)).pipe(Effect.result);
  if (result._tag === "Failure") return "unreadable" as const;
  const shell = result.success;
  if (shell === null || shell.deletedAt !== null) return "quiescent" as const;
  return shell.activeRunId === null && (shell.pendingBackgroundTasks?.length ?? 0) === 0
    ? ("quiescent" as const)
    : ("running" as const);
});

/** Binds an existing ad-hoc child thread to a plan node as its run; a finished no-file run completes the node. */
export const adoptPlanRun = Effect.fn("OrchPlanAdopt.adopt")(function* (args: AdoptPlanRunArgs) {
  if (args.callerId !== args.rootThreadId) {
    return yield* new PlanForbidden({
      message: "Only the orchestration root can adopt a run onto a plan node.",
    });
  }
  const store = yield* OrchStore;
  const { plan } = yield* requireLiveRootAndPlan(store, args.rootThreadId, args.planId);
  const node = yield* store.plans.getNode(plan.planId, args.nodeId);
  if (node === null) return yield* failNotFound(`Node "${args.nodeId}" not found.`);
  if (node.status === "done") {
    return yield* failInvalid("Cannot adopt a run onto a done node.");
  }
  if (node.status === "running" && node.threadId !== args.threadId) {
    return yield* failInvalid(
      `Node ${args.nodeId} is already running on another thread; reset it first.`,
    );
  }

  let bound: { readonly planRevision: number; readonly node: PlanNodeView };
  if (node.status === "running") {
    if (node.revision !== args.expectedRevision) {
      return yield* failStale("Node changed since you read it.", {
        currentRevision: node.revision,
      });
    }
    const snap = (yield* store.plans.getSnapshot(plan.planId))!;
    bound = {
      planRevision: snap.plan.revision,
      node: buildPlanView(snap).nodes.find((n) => n.nodeId === args.nodeId)!,
    };
  } else {
    if (plan.workspacePath !== null && node.ownedFiles.length > 0) {
      const hasTrustedSharedBaseline =
        node.threadId === args.threadId &&
        node.worktreePath === plan.workspacePath &&
        node.baseTree !== null;
      if (!hasTrustedSharedBaseline) {
        return yield* failInvalid(
          'Cannot adopt a file-owning ad-hoc thread in a shared workspace without a pre-launch baseline snapshot. Launch file-owning lanes with planNodeId, or mark committed work directly done via plan_update_node (status: "done", notes, attestedSha).',
        );
      }
    }
    const result = yield* updatePlanNode({
      rootThreadId: args.rootThreadId,
      planId: plan.planId,
      nodeId: args.nodeId,
      status: "running",
      threadId: args.threadId,
      expectedRevision: args.expectedRevision,
      baseRef: args.baseRef,
      notes: args.notes,
    });
    bound = { planRevision: result.planRevision, node: result.node };
  }

  const withBound = (warning?: string): AdoptPlanRunResult => ({
    planId: plan.planId,
    planRevision: bound.planRevision,
    node: bound.node,
    ...(warning === undefined ? {} : { warning }),
  });

  const state = yield* adoptedThreadState(args.threadId);
  if (state === "running") return withBound();
  if (state === "unreadable") {
    return withBound(
      `Could not verify that ${linkOf(args.threadId)} has stopped; the node stays running. Retry plan_update_node status "done" once thread state is readable.`,
    );
  }
  if (bound.node.ownedFiles.length > 0) {
    return withBound(
      "Adopted thread is already quiescent; run plan_verify_lane with markDone:true to verify and complete the node.",
    );
  }

  const done = yield* updatePlanNode({
    rootThreadId: args.rootThreadId,
    planId: plan.planId,
    nodeId: args.nodeId,
    status: "done",
    expectedRevision: bound.node.revision,
  }).pipe(Effect.result);
  if (done._tag === "Failure") {
    return withBound(
      `Adopted thread is already quiescent but the node stays running: ${done.failure.message} Resolve it, then run plan_update_node status "done".`,
    );
  }
  return {
    planId: done.success.planId,
    planRevision: done.success.planRevision,
    node: done.success.node,
  } satisfies AdoptPlanRunResult;
});
