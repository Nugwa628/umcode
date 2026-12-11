import {
  OrchestratorMcpFailure,
  OrchestratorMcpThreadSendResult,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import * as OrchestratorMcpService from "../../mcp/OrchestratorMcpService.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { delegationRefusal, liveDelegation } from "./agentPolicy.ts";
import { linkOf } from "./context.ts";
import { requireMember } from "./gate.ts";
import { resolveMembership } from "./membership.ts";
import { isReviewRole, MAX_REVIEWER_USES, reviewerUses } from "./reviewContinuity.ts";
import { OrchStore } from "./store.ts";
import { isDescendantOf } from "./tree.ts";
import { canStartScripts, orchestrationMembersOnly, refusalText } from "./visibility.ts";
import { OrchSendInput } from "./wire.ts";

const SendTool = Tool.make("t3_orch_send", {
  description:
    "Send a message to an agent below you in this orchestration tree (`threadId` from a delegate result, `t3_orch_tree` or a note). `mode:'auto'` starts an idle agent, steers a running turn, or queues. `queue`: new turn. `steer`/`restart` need a running turn. Prefer your direct children: their finished work resumes as a new task that reports back to you; a deeper agent's result goes to its own parent. Reviewers: re-check through the same reviewer at most 3 reviews in all (1 review + 2 related re-checks), and only for work related to its previous review; later or unrelated reviews go to a fresh `t3_orch_delegate` reviewer (steering a running review stays allowed). `clientRequestId`: reuse only to retry the same send. Name the agent by its `link`.",
  parameters: OrchSendInput,
  success: OrchestratorMcpThreadSendResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    OrchestratorMcpService.OrchestratorMcpService,
    OrchStore,
  ],
})
  .annotate(Tool.Title, "Message an agent in your tree")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, true)
  .annotate(Tool.Idempotent, false)
  .annotate(McpSchema.EnabledWhen, orchestrationMembersOnly);

export const SendToolkit = Toolkit.make(SendTool);

const isFailure = Schema.is(OrchestratorMcpFailure);

const refuse = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

const handle = Effect.fn("orchestration.send")(
  function* (input: OrchSendInput) {
    const scope = yield* McpInvocationContext.McpInvocationContext;
    const caller = yield* requireMember(scope, "t3_orch_send");
    const store = yield* OrchStore;
    const callerId = caller.thread.threadId;
    const live = yield* liveDelegation(store, caller.membership);
    if (live === null) return yield* refuse(refusalText("t3_orch_send"));
    if (!live.canDelegate) return yield* refuse(delegationRefusal(caller.membership));
    const target = input.threadId;
    if (target === callerId) {
      return yield* refuse("That is you; t3_orch_send reaches agents below you.");
    }
    const targetMembership = yield* resolveMembership(target);
    if (
      targetMembership === null ||
      targetMembership.rootThreadId !== caller.membership.rootThreadId
    ) {
      return yield* refuse(
        caller.membership.kind === "root"
          ? "That thread is outside your tree; use t3_thread_send."
          : "That thread is outside your tree.",
      );
    }
    if (targetMembership.kind === "script_worker") {
      const row = yield* store.getMember(target);
      const ownerId = row?.parentThreadId ?? targetMembership.parentThreadId;
      const run = row?.scriptRunId ?? null;
      if (ownerId === callerId && canStartScripts(caller.membership, live.mode)) {
        return yield* refuse(
          `That agent is a worker of your workflow run${run === null ? "" : ` ${run}`}. Steer it with t3_workflow_script action steer (runId, label, text), or stop the run with action stop.`,
        );
      }
      const ownerBelow = ownerId !== null && (yield* isDescendantOf(store, callerId, ownerId));
      return yield* refuse(
        `That agent is a worker of a workflow run owned by ${ownerId === null ? "another thread" : linkOf(ownerId)}; only that thread steers or stops it.` +
          (ownerBelow ? " Message the owner with t3_orch_send." : ""),
      );
    }
    if (!(yield* isDescendantOf(store, callerId, target))) {
      return yield* refuse(
        (yield* isDescendantOf(store, target, callerId))
          ? "That agent is above you. Ask it with t3_orch_ask_parent, or answer its question with t3_orch_question answer."
          : "That agent is not below you; only its parent messages it. Tell your parent with t3_orch_ask_parent if it needs to know.",
      );
    }
    if (isReviewRole(targetMembership.roleSlug)) {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const idle =
        (yield* threads
          .getThreadShell(ThreadId.make(target))
          .pipe(Effect.orElseSucceed(() => null)))?.activeRunId == null;
      const startsReview =
        input.freshContext === true ||
        input.mode === "queue" ||
        ((input.mode === undefined || input.mode === "auto") && idle);
      if (startsReview && (yield* reviewerUses(target)) >= MAX_REVIEWER_USES) {
        return yield* refuse(
          `${linkOf(target)} has reached the ${MAX_REVIEWER_USES}-review reuse limit (1 review + 2 related re-checks). Delegate a fresh reviewer with t3_orch_delegate; steering its running review stays possible.`,
        );
      }
    }
    const service = yield* OrchestratorMcpService.OrchestratorMcpService;
    return yield* service.sendToThread(scope, {
      threadId: target,
      message: input.message,
      ...(input.mode === undefined ? {} : { mode: input.mode }),
      ...(input.freshContext === undefined ? {} : { freshContext: input.freshContext }),
      ...(input.clientRequestId === undefined ? {} : { clientRequestId: input.clientRequestId }),
    });
  },
  Effect.mapError((error) =>
    isFailure(error)
      ? error
      : new OrchestratorMcpFailure({ code: "orchestration_error", message: String(error.message) }),
  ),
);

export const sendHandlersLayer = McpToolAccess.toLayer(SendToolkit, {
  t3_orch_send: McpToolAccess.writesThreads((input: OrchSendInput) => [input.threadId], handle),
});
