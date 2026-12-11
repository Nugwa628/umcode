import {
  CommandId,
  isOrchestrationV2WorkActive,
  NodeId,
  RunId,
  ThreadId,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { memberCanDelegate } from "./agentPolicy.ts";
import { membershipOf, rootModeOf } from "./membershipCache.ts";
import { deliver } from "./outbox.ts";
import { OrchStore } from "./store.ts";

type After = Effect.Effect<
  void,
  never,
  OrchStore | ThreadManagementService.ThreadManagementService
>;

// Task ids already acted on, so progress updates of one native subagent never repeat the stop or the note.
const handled = new Set<string>();

export const resetNativeSubagentGuard = (): void => handled.clear();

const oneLineTitle = (title: string) =>
  title.replace(/\s+/g, " ").replaceAll('"', "'").trim().slice(0, 60);

type NativeStop = "subagent" | "workflow" | "none";

/** Only Claude stops one native subagent without ending its parent's turn; other providers get the warning alone. */
const nativeStopOf = (task: OrchestrationV2Subagent): NativeStop => {
  if (task.driver !== "claudeAgent" || task.runId == null) return "none";
  if (task.workflow !== undefined) return "workflow";
  return task.nativeTaskRef?.strength === "strong" && task.nativeTaskRef.nativeId !== null
    ? "subagent"
    : "none";
};

const nativeSubagentNote = (input: {
  readonly title: string;
  readonly canDelegate: boolean;
  readonly cancelling: boolean;
}): string => {
  const seen = `Native subagent "${input.title}" was detected${input.cancelling ? " and is being cancelled" : ""}: native subagents are disabled in Umcode Orchestration Mode`;
  return input.canDelegate
    ? `[Umcode] ${seen}. Delegate with t3_orch_delegate (pick a role) instead, so every agent stays visible and managed in the Agent Tree.`
    : `[Umcode] ${seen}, and your role or depth does not delegate. Do the work directly, or ask your parent with t3_orch_ask_parent.`;
};

const stopNative = Effect.fn("OrchNativeSubagents.stop")(function* (
  task: OrchestrationV2Subagent,
  how: NativeStop,
) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  if (how === "workflow") {
    yield* threads.stopWorkflow({
      threadId: ThreadId.make(task.threadId),
      subagentId: NodeId.make(task.id),
    });
    return;
  }
  yield* threads.dispatch({
    type: "subagent.stop",
    commandId: CommandId.make(`orch:forbid-native:${task.id}`),
    threadId: ThreadId.make(task.threadId),
    runId: RunId.make(task.runId!),
    subagentId: NodeId.make(task.id),
  });
});

// A failed stop lets the task's next update try again; the note is already written.
const stopFailed = (task: OrchestrationV2Subagent) => (error: unknown) =>
  Effect.sync(() => handled.delete(task.id)).pipe(
    Effect.andThen(
      Effect.logWarning("Could not cancel a forbidden native subagent.", {
        taskId: task.id,
        message:
          typeof error === "object" && error !== null && "message" in error
            ? String((error as { readonly message: unknown }).message)
            : String(error),
      }),
    ),
  );

/** A live native subagent started inside an enabled tree: cancel it where the provider can, and tell its thread once. */
export const forbidNativeSubagent = Effect.fn("OrchNativeSubagents.forbid")(function* (
  task: OrchestrationV2Subagent,
  defer: (effect: After) => void,
) {
  if (!isOrchestrationV2WorkActive(task.status)) {
    handled.delete(task.id);
    return;
  }
  if (handled.has(task.id)) return;
  const owner = membershipOf(task.threadId);
  const mode = owner === undefined ? undefined : rootModeOf(owner.rootThreadId);
  if (owner === undefined || mode === undefined) return;
  if (
    task.startedAt !== null &&
    DateTime.toEpochMillis(task.startedAt) < Date.parse(mode.enabledAt)
  ) {
    return;
  }
  const store = yield* OrchStore;
  // A promotion stops the natives that were already running, and it owns the tree's notes meanwhile.
  if ((yield* store.getPromotion(owner.rootThreadId))?.state === "stopping") return;
  const stop = nativeStopOf(task);
  const stable = encodeURIComponent(task.id);
  const row = yield* store.enqueueOutbox({
    commandId: `command:umcode-orch:native-subagent:${stable}`,
    messageId: `message:umcode-orch:native-subagent:${stable}`,
    threadId: task.threadId,
    kind: "native_subagent",
    dedupeKey: `native-subagent:${task.id}`,
    subjectId: task.id,
    text: nativeSubagentNote({
      title: oneLineTitle(task.title ?? task.id),
      canDelegate: memberCanDelegate(owner),
      cancelling: stop !== "none",
    }),
    createdBy: "agent",
  });
  // Marked after the commit, so a retried event still writes its note.
  defer(Effect.sync(() => void handled.add(task.id)));
  if (stop !== "none") defer(stopNative(task, stop).pipe(Effect.catch(stopFailed(task))));
  defer(deliver(row).pipe(Effect.ignore));
});
