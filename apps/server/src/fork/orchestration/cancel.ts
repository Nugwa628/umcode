import {
  CommandId,
  EnvironmentId,
  NodeId,
  OrchestratorMcpFailure,
  ThreadId,
  type OrchestratorMcpTaskCancelInput,
  type OrchestratorMcpTaskCancelResult,
  type ProviderInteractionMode,
  type RuntimeMode,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Semaphore from "effect/Semaphore";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import { interactionModeRank, runtimeModeRank } from "../../mcp/delegatedTaskModes.ts";
import { CommandReceiptStoreV2 } from "../../orchestration-v2/CommandReceiptStore.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { exitUnlessInterrupted } from "../workflows/scriptHooks.ts";
import { type JobRow, WorkflowsJobStore } from "../workflows/store.ts";
import { barrierOver, lowerBarrier, newId, raiseBarrier } from "./admission.ts";
import { linkOf } from "./context.ts";
import {
  acknowledgeCascadeActions,
  activatePreparedCascade,
  discardPreparedCascade,
  recordCascadeIntent,
  resolveMembership,
  runCascade,
  wakeCascades,
} from "./membership.ts";
import {
  environmentIdOf,
  MAX_WALK_HOPS,
  readRunThreadMap,
  readStopReceipt,
} from "./membershipCache.ts";
import { enqueueAncestorCancel } from "./outbox.ts";
import {
  closeQuestionIds,
  closeSubtree,
  snapshotQuestionIds,
  subtreeThreadIds,
} from "./questions.ts";
import { OrchStore, OrchStoreError } from "./store.ts";

/** Past this many threads a cancel refuses rather than stop work it did not check. */
export const cancelLimits = { maxCollected: 2_000 };
const ACTIVE = new Set(["pending", "running", "waiting"]);

interface Modes {
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode: ProviderInteractionMode;
}

interface TaskNode {
  readonly ownerThreadId: string;
  readonly childThreadId: string | null;
}

export interface Collected {
  readonly threads: Map<string, Modes & { readonly providerInstanceId: string }>;
  readonly jobs: Map<string, { readonly job: JobRow; readonly modes: Modes | null }>;
  readonly workers: Map<string, string>;
  readonly tasks: Map<string, TaskNode>;
  readonly linked: Map<string, { readonly ownerThreadId: string; readonly taskId: string }>;
  overflow: boolean;
}

export type Services = {
  readonly store: OrchStore["Service"];
  readonly threads: ThreadManagementService.ThreadManagementService["Service"];
  readonly jobs: WorkflowsJobStore["Service"] | undefined;
  readonly workflows: Workflows.Workflows["Service"] | undefined;
  readonly receipts: CommandReceiptStoreV2["Service"] | undefined;
};

const failure = (code: OrchestratorMcpFailure["code"], message: string) =>
  new OrchestratorMcpFailure({ code, message });

const unexpected = (error: unknown) =>
  failure(
    "orchestration_error",
    typeof error === "object" && error !== null && "message" in error
      ? String((error as { readonly message: unknown }).message)
      : String(error),
  );

const modesOfPayload = (payloadJson: string): Modes | null => {
  try {
    const parsed = JSON.parse(payloadJson) as Partial<Modes>;
    return parsed.runtimeMode === undefined || parsed.interactionMode === undefined
      ? null
      : { runtimeMode: parsed.runtimeMode, interactionMode: parsed.interactionMode };
  } catch {
    return null;
  }
};

const ceilingOf = (all: ReadonlyArray<Modes>): Modes => ({
  runtimeMode: all.reduce<RuntimeMode>(
    (low, next) =>
      runtimeModeRank(next.runtimeMode) < runtimeModeRank(low) ? next.runtimeMode : low,
    "full-access",
  ),
  interactionMode: all.reduce<ProviderInteractionMode>(
    (low, next) =>
      interactionModeRank(next.interactionMode) < interactionModeRank(low)
        ? next.interactionMode
        : low,
    "default",
  ),
});

const exceeds = (modes: Modes, ceiling: Modes): "runtime" | "interaction" | null =>
  runtimeModeRank(modes.runtimeMode) > runtimeModeRank(ceiling.runtimeMode)
    ? "runtime"
    : interactionModeRank(modes.interactionMode) > interactionModeRank(ceiling.interactionMode)
      ? "interaction"
      : null;

const isoOf = (value: unknown): string | undefined => {
  if (DateTime.isDateTime(value)) return DateTime.formatIso(value);
  if (typeof value === "string") {
    const parsed = DateTime.make(value);
    return Option.isSome(parsed) ? DateTime.formatIso(parsed.value) : undefined;
  }
  return undefined;
};

const afterCutoff = (timestamp: unknown, cutoffMs: number | undefined): boolean => {
  if (cutoffMs === undefined) return false;
  const ms = DateTime.isDateTime(timestamp)
    ? DateTime.toEpochMillis(timestamp)
    : typeof timestamp === "string"
      ? Date.parse(timestamp)
      : Number.NaN;
  return Number.isFinite(ms) && ms > cutoffMs;
};

/** Live reads only: every descendant of `start`, through subagents, linked records, scripts and their live workers. */
export const collect = Effect.fn("OrchCancel.collect")(function* (
  services: Services,
  start: string,
  cutoffAt?: string,
) {
  const { threads, jobs } = services;
  const parsedCutoff = cutoffAt === undefined ? Number.NaN : Date.parse(cutoffAt);
  const cutoffMs = Number.isFinite(parsedCutoff) ? parsedCutoff : undefined;
  const found: Collected = {
    threads: new Map(),
    jobs: new Map(),
    workers: new Map(),
    tasks: new Map(),
    linked: new Map(),
    overflow: false,
  };
  const runThreads = readRunThreadMap();
  const queue: Array<string> = [start];
  const seen = new Set<string>([start]);
  while (queue.length > 0) {
    const current = queue.shift()!;
    const shell = yield* threads.getThreadShell(ThreadId.make(current));
    if (shell !== null && shell.deletedAt === null) {
      found.threads.set(current, {
        runtimeMode: shell.runtimeMode,
        interactionMode: shell.interactionMode,
        providerInstanceId: shell.providerInstanceId,
      });
    }
    const children = yield* threads.listAppOwnedChildThreadIds(ThreadId.make(current));
    const records = yield* threads.getThreadRecords(ThreadId.make(current), ["subagents"]);
    for (const task of records.subagents) {
      if (task.origin !== "app_owned" || !ACTIVE.has(task.status)) continue;
      if (afterCutoff(task.startedAt, cutoffMs)) continue;
      if (task.remoteChild !== undefined) {
        found.linked.set(task.id, { ownerThreadId: current, taskId: task.id });
      } else {
        found.tasks.set(task.id, { ownerThreadId: current, childThreadId: task.childThreadId });
      }
    }
    const next: Array<string> = [...children];
    if (jobs !== undefined) {
      const open = yield* jobs.openJobsByCallerThread(current);
      for (const job of open) {
        if (job.runId === null || job.state === "ended") continue;
        if (afterCutoff(job.createdAt, cutoffMs)) continue;
        found.jobs.set(job.runId, { job, modes: modesOfPayload(job.payloadJson) });
        const live = yield* jobs.liveWorkersOfRun(job.runId);
        for (const worker of live) {
          const workerThread = runThreads.get(worker.childRunId);
          if (workerThread === undefined) continue;
          found.workers.set(workerThread, job.runId);
          next.push(workerThread);
        }
      }
    }
    for (const id of next) {
      if (seen.has(id)) continue;
      if (seen.size >= cancelLimits.maxCollected) {
        found.overflow = true;
        continue;
      }
      seen.add(id);
      queue.push(id);
    }
  }
  return found;
}, Effect.mapError(unexpected));

const ownerScopeOf = (
  scope: McpInvocationContext.McpThreadInvocationScope,
  owner: string,
  providerInstanceId: string,
): McpInvocationContext.McpThreadInvocationScope => ({
  ...scope,
  thread: {
    threadId: ThreadId.make(owner),
    providerSessionId: scope.thread.providerSessionId,
    providerInstanceId: providerInstanceId as typeof scope.thread.providerInstanceId,
    subagent: true,
  },
});

export interface CancelOptions {
  readonly requireLive?: boolean;
  /** False stops only the named task; the caller already holds every descendant it means to stop. */
  readonly stopDescendants?: boolean;
}

export type RunCancel = (
  scope: McpInvocationContext.McpInvocationScope,
  input: OrchestratorMcpTaskCancelInput,
  options?: CancelOptions,
) => Effect.Effect<OrchestratorMcpTaskCancelResult, OrchestratorMcpFailure>;

let cancelRunner: RunCancel | undefined;
let runnerWaiters: Array<() => void> = [];

/** The upstream cancel the last `task_cancel` call used; the follower cascade runs the same plan through it. */
export const rememberCancelRunner = (run: RunCancel | undefined): void => {
  cancelRunner = run;
  if (run === undefined) return;
  const wake = runnerWaiters;
  runnerWaiters = [];
  for (const resume of wake) resume();
};

export const awaitCancelRunner: Effect.Effect<void> = Effect.suspend(() =>
  cancelRunner !== undefined
    ? Effect.void
    : Effect.callback<void>((resume) => {
        const wake = () => resume(Effect.void);
        runnerWaiters.push(wake);
        return Effect.sync(() => void (runnerWaiters = runnerWaiters.filter((w) => w !== wake)));
      }),
);

export type PlanAction =
  | { readonly _tag: "Script"; readonly runId: string; readonly modes: Modes | null }
  | {
      readonly _tag: "Task";
      readonly taskId: string;
      readonly ownerThreadId: string;
      readonly childThreadId: string | null;
    }
  | { readonly _tag: "Linked"; readonly taskId: string; readonly ownerThreadId: string };

export interface CancellationPlan {
  readonly collected: Collected;
  readonly effectiveCeiling: Modes;
  readonly actions: ReadonlyArray<PlanAction>;
}

const denied = (over: "runtime" | "interaction", message: string) =>
  failure(
    over === "runtime" ? "runtime_mode_escalation_denied" : "interaction_mode_escalation_denied",
    message,
  );

/** The refusal for a subtree that holds anything above the ceiling, naming it; undefined when every part is stoppable. */
const refusalOf = (collected: Collected, ceiling: Modes) => {
  for (const [threadId, modes] of collected.threads) {
    const over = exceeds(modes, ceiling);
    if (over !== null) {
      return denied(
        over,
        `Thread ${linkOf(threadId)} runs in ${modes.runtimeMode}/${modes.interactionMode} mode, above what this cancel may stop (${ceiling.runtimeMode}/${ceiling.interactionMode}). Nothing was stopped.`,
      );
    }
  }
  for (const entry of collected.jobs.values()) {
    const over = entry.modes === null ? "runtime" : exceeds(entry.modes, ceiling);
    if (over !== null) {
      return denied(
        over,
        `A script of ${linkOf(entry.job.callerThreadId)} runs above what this cancel may stop. Nothing was stopped.`,
      );
    }
  }
  for (const [taskId, entry] of collected.linked) {
    const owner = collected.threads.get(entry.ownerThreadId);
    const over = owner === undefined ? "runtime" : exceeds(owner, ceiling);
    if (over !== null) {
      return denied(
        over,
        `The linked task ${taskId} of ${linkOf(entry.ownerThreadId)} may run above what this cancel may stop. Nothing was stopped.`,
      );
    }
  }
  return undefined;
};

/** What a cancel stops beyond upstream's cancel of the target: scripts, linked tasks, live workers' tasks, late children (or all still-active tasks during cascade recovery). */
const planCancellation = (
  collected: Collected,
  effectiveCeiling: Modes,
  known?: Collected,
  includeAllTasks = false,
): CancellationPlan => {
  const actions: Array<PlanAction> = [];
  for (const [runId, entry] of collected.jobs) {
    actions.push({ _tag: "Script", runId, modes: entry.modes });
  }
  for (const [taskId, task] of collected.tasks) {
    const late =
      known !== undefined && task.childThreadId !== null && !known.threads.has(task.childThreadId);
    if (includeAllTasks || collected.workers.has(task.ownerThreadId) || late) {
      actions.push({ _tag: "Task", taskId, ...task });
    }
  }
  for (const [taskId, entry] of collected.linked) {
    actions.push({ _tag: "Linked", taskId, ownerThreadId: entry.ownerThreadId });
  }
  return { collected, effectiveCeiling, actions };
};

/** Live reads of the whole subtree, planned; fails when the subtree is too large to check before stopping. */
const buildCancellationPlan = Effect.fn("OrchCancel.plan")(function* (
  services: Services,
  input: { readonly start: string; readonly effectiveCeiling: Modes },
) {
  const collected = yield* collect(services, input.start);
  if (collected.overflow) {
    return yield* failure(
      "orchestration_error",
      `This subtree has more than ${cancelLimits.maxCollected} threads, too many to check before stopping. Nothing was stopped.`,
    );
  }
  return planCancellation(collected, input.effectiveCeiling);
});

export interface ExecuteInput {
  readonly scope?: McpInvocationContext.McpThreadInvocationScope | undefined;
  readonly run?: RunCancel | undefined;
  readonly reason: string;
  readonly stopped: Set<string>;
  readonly scoped?: boolean | undefined;
}

/** Resolved: stopped, already terminal, or held back by the ceiling for good. Unresolved: a stop or read failed and must be retried. */
type Stop = "resolved" | "unresolved";

const failedStop = (what: string, cause: Cause.Cause<unknown>) =>
  Cause.hasInterruptsOnly(cause)
    ? Effect.failCause(cause as Cause.Cause<never>)
    : Effect.logWarning("A cancel step failed and is left for a retry.", {
        what,
        cause: Cause.pretty(cause),
      }).pipe(Effect.as<Stop>("unresolved"));

const taskActive = Effect.fn("OrchCancel.taskActive")(function* (
  services: Services,
  ownerId: string,
  taskId: string,
) {
  const records = yield* services.threads.getThreadRecords(ThreadId.make(ownerId), ["subagents"], {
    subagentIds: [NodeId.make(taskId)],
  });
  return records.subagents.some((task) => task.id === taskId && ACTIVE.has(task.status));
});

const cancelCommandId = (namespace: string, requestKey: string): string =>
  `command:mcp:${encodeURIComponent(namespace)}:cancel-task:${encodeURIComponent(requestKey)}`;

const lookupStopReceipt = Effect.fn("OrchCancel.lookupStopReceipt")(function* (
  services: Services,
  stopCommandId: string,
) {
  if (services.receipts !== undefined) {
    const receipt = yield* services.receipts.getByCommandId(CommandId.make(stopCommandId));
    return Option.isSome(receipt)
      ? {
          aggregateKind: "thread",
          threadId: receipt.value.threadId,
          commandType: receipt.value.commandType,
          status: receipt.value.status,
          acceptedAt: DateTime.formatIso(receipt.value.acceptedAt),
        }
      : null;
  }
  return yield* Effect.try({
    try: () => readStopReceipt(stopCommandId),
    catch: unexpected,
  });
});

const isAcceptedStopFor = (
  receipt: {
    readonly aggregateKind: string;
    readonly threadId: string;
    readonly commandType: string;
    readonly status: string;
  } | null,
  childThreadId: string,
): boolean =>
  receipt !== null &&
  receipt.aggregateKind === "thread" &&
  receipt.status === "accepted" &&
  receipt.commandType === "thread.stop" &&
  receipt.threadId === childThreadId;

const commandLocks = new Map<string, { readonly semaphore: Semaphore.Semaphore; users: number }>();

const withCommandLock = <A, E, R>(
  commandId: string,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  Effect.acquireUseRelease(
    Effect.sync(() => {
      const entry = commandLocks.get(commandId) ?? {
        semaphore: Semaphore.makeUnsafe(1),
        users: 0,
      };
      commandLocks.set(commandId, entry);
      entry.users++;
      return entry;
    }),
    (entry) => entry.semaphore.withPermits(1)(effect),
    (entry) =>
      Effect.sync(() => {
        if (--entry.users === 0) commandLocks.delete(commandId);
      }),
  );

const assertNoReceiptCollision = Effect.fn("OrchCancel.assertNoReceiptCollision")(function* (
  services: Services,
  stopCommandId: string,
  targetThreadId: string,
  cancelKey: string,
) {
  const prior = yield* lookupStopReceipt(services, stopCommandId).pipe(Effect.mapError(unexpected));
  if (
    prior !== null &&
    (prior.aggregateKind !== "thread" ||
      prior.commandType !== "thread.stop" ||
      prior.threadId !== targetThreadId ||
      prior.status === "rejected")
  ) {
    return yield* failure(
      "invalid_request",
      `Cancel request key ${cancelKey} collides with an existing ${prior.status} ${prior.commandType} receipt. Nothing was stopped.`,
    );
  }
});

/** Refuses a stop for a task the live projection no longer shows active, unless an accepted stop for it is being replayed. */
const assertTaskLive = Effect.fn("OrchCancel.assertTaskLive")(function* (
  services: Services,
  ownerId: string,
  childThreadId: string,
  taskId: string,
  stopCommandId: string | undefined,
) {
  if (yield* taskActive(services, ownerId, taskId).pipe(Effect.mapError(unexpected))) return;
  if (stopCommandId !== undefined) {
    const receipt = yield* lookupStopReceipt(services, stopCommandId).pipe(
      Effect.mapError(unexpected),
    );
    if (isAcceptedStopFor(receipt, childThreadId)) return;
  }
  return yield* failure(
    "task_not_cancellable",
    `Task ${taskId} already finished or was replaced by a newer turn. Nothing was stopped.`,
  );
});

const taskStopCommitted = Effect.fn("OrchCancel.taskStopCommitted")(function* (
  services: Services,
  ownerId: string,
  childThreadId: string,
  taskId: string,
  stopCommandId?: string,
) {
  if (stopCommandId !== undefined) {
    const receipt = yield* lookupStopReceipt(services, stopCommandId);
    if (isAcceptedStopFor(receipt, childThreadId)) return true;
  }
  const records = yield* services.threads.getThreadRecords(ThreadId.make(ownerId), ["subagents"], {
    subagentIds: [NodeId.make(taskId)],
  });
  return records.subagents.some(
    (task) => task.id === taskId && (task.status === "cancelled" || task.cancelledRunId != null),
  );
});

export interface PersistedCascadePlan {
  readonly effectiveCeiling: Modes;
  readonly actions: ReadonlyArray<PlanAction>;
  readonly questionIds?: ReadonlyArray<string> | undefined;
}

export const actionKey = (action: PlanAction): string =>
  action._tag === "Script"
    ? `script:${action.runId}`
    : action._tag === "Task"
      ? `task:${action.taskId}`
      : `linked:${action.taskId}`;

export const mergePlanActions = (
  existing: ReadonlyArray<PlanAction>,
  fresh: ReadonlyArray<PlanAction>,
): Array<PlanAction> => {
  const seen = new Set<string>();
  const merged: Array<PlanAction> = [];
  for (const action of [...existing, ...fresh]) {
    const key = actionKey(action);
    if (seen.has(key)) continue;
    seen.add(key);
    merged.push(action);
  }
  return merged;
};

/** Stops one task as its owner, after re-reading the owner and the child against the ceiling. */
const stopTaskAsOwner = Effect.fn("OrchCancel.stopTask")(function* (
  services: Services,
  plan: PersistedCascadePlan,
  input: ExecuteInput,
  taskId: string,
  ownerId: string,
  childThreadId: string | null,
) {
  if (input.stopped.has(taskId)) return "resolved";
  if (input.scope === undefined || input.run === undefined) return "unresolved";
  const owner = yield* services.threads.getThreadShell(ThreadId.make(ownerId));
  if (owner === null || owner.deletedAt !== null) return "resolved";
  if (exceeds(owner, plan.effectiveCeiling) !== null) return "resolved";
  if (childThreadId !== null) {
    const child = yield* services.threads.getThreadShell(ThreadId.make(childThreadId));
    if (child !== null && exceeds(child, plan.effectiveCeiling) !== null) return "resolved";
  }
  if (input.scoped === true && !(yield* taskActive(services, ownerId, taskId))) {
    input.stopped.add(taskId);
    return "resolved";
  }
  const scope = ownerScopeOf(input.scope, ownerId, owner.providerInstanceId);
  const ran = yield* exitUnlessInterrupted(
    input.scoped === true
      ? input.run(
          scope,
          { taskId: NodeId.make(taskId), reason: input.reason },
          { requireLive: true, stopDescendants: false },
        )
      : input.run(scope, { taskId: NodeId.make(taskId), reason: input.reason }),
  );
  if (Exit.isFailure(ran) && (yield* taskActive(services, ownerId, taskId))) {
    return yield* failedStop(`task ${taskId}`, ran.cause);
  }
  input.stopped.add(taskId);
  return "resolved";
});

/** Live reads right before the interrupt: a script goes down only while none of its workers runs above the ceiling. */
const stopScript = Effect.fn("OrchCancel.stopScript")(function* (
  services: Services,
  plan: PersistedCascadePlan,
  input: ExecuteInput,
  action: Extract<PlanAction, { readonly _tag: "Script" }>,
) {
  const { jobs, workflows } = services;
  if (jobs === undefined || workflows === undefined || input.stopped.has(action.runId)) {
    return "resolved";
  }
  const current = yield* jobs.jobByRun(action.runId);
  if (current === null || current.state === "ended") return "resolved";
  const modes = modesOfPayload(current.payloadJson) ?? action.modes;
  if (modes !== null && exceeds(modes, plan.effectiveCeiling) !== null) return "resolved";
  const runThreads = readRunThreadMap();
  for (const worker of yield* jobs.liveWorkersOfRun(action.runId)) {
    const threadId = runThreads.get(worker.childRunId);
    if (threadId === undefined) continue;
    const shell = yield* services.threads.getThreadShell(ThreadId.make(threadId));
    if (
      shell !== null &&
      shell.deletedAt === null &&
      exceeds(shell, plan.effectiveCeiling) !== null
    ) {
      yield* Effect.logWarning(
        "A script was left running: one of its workers runs above the ceiling.",
        {
          runId: action.runId,
          threadId,
        },
      );
      return "resolved";
    }
  }
  const cancelled = yield* exitUnlessInterrupted(workflows.cancel(action.runId, input.reason));
  if (Exit.isFailure(cancelled)) {
    const gone = Cause.findErrorOption(cancelled.cause).pipe(
      Option.exists((error) => error._tag === "WorkflowRunNotFoundError"),
    );
    const after = gone ? null : yield* jobs.jobByRun(action.runId);
    if (!gone && after !== null && after.state !== "ended") {
      return yield* failedStop(`script ${action.runId}`, cancelled.cause);
    }
  }
  input.stopped.add(action.runId);
  return "resolved";
});

/** Every planned action, scripts first, each re-validated against live state; returns exact resolved and unresolved actions. */
const executeCancellationPlan = Effect.fn("OrchCancel.execute")(function* (
  services: Services,
  plan: PersistedCascadePlan,
  input: ExecuteInput,
) {
  const resolved: Array<PlanAction> = [];
  const unresolved: Array<PlanAction> = [];
  const attempt = <E>(what: string, action: PlanAction, step: Effect.Effect<Stop, E>) =>
    step.pipe(
      Effect.catchCause((cause) => failedStop(what, cause)),
      Effect.map((stop) => void (stop === "resolved" ? resolved : unresolved).push(action)),
    );
  for (const action of plan.actions) {
    if (action._tag === "Script") {
      yield* attempt(`script ${action.runId}`, action, stopScript(services, plan, input, action));
    }
  }
  for (const action of plan.actions) {
    if (action._tag === "Task") {
      yield* attempt(
        `task ${action.taskId}`,
        action,
        stopTaskAsOwner(
          services,
          plan,
          input,
          action.taskId,
          action.ownerThreadId,
          action.childThreadId,
        ),
      );
    } else if (action._tag === "Linked") {
      yield* attempt(
        `task ${action.taskId}`,
        action,
        stopTaskAsOwner(services, plan, input, action.taskId, action.ownerThreadId, null),
      );
    }
  }
  return { resolved, unresolved };
});

const FOLLOWER_NAMESPACE = "umcode-orch-follower";

const QUESTIONS_CANCELLED = "task cancelled";

const warnQuestions = (error: unknown) =>
  Effect.logWarning("Could not close the questions of a cancelled subtree.", {
    message: String(error),
  });

/** Accepted Stop receipt timestamp for `childThreadId`, failing on transient read errors so callers retry before widening cutoffs. */
export const lookupAcceptedStopCutoff = Effect.fn("OrchCancel.lookupAcceptedStopCutoff")(function* (
  stopCommandId: string,
  childThreadId: string,
) {
  const receipts = Option.getOrUndefined(yield* Effect.serviceOption(CommandReceiptStoreV2));
  const receipt =
    receipts !== undefined
      ? yield* receipts.getByCommandId(CommandId.make(stopCommandId)).pipe(
          Effect.map((found) =>
            Option.isSome(found)
              ? {
                  aggregateKind: "thread",
                  threadId: found.value.threadId,
                  commandType: found.value.commandType,
                  status: found.value.status,
                  acceptedAt: DateTime.formatIso(found.value.acceptedAt),
                }
              : null,
          ),
          Effect.mapError(
            (cause) => new OrchStoreError({ message: "Could not read the Stop receipt.", cause }),
          ),
        )
      : yield* Effect.try({
          try: () => readStopReceipt(stopCommandId),
          catch: (cause) =>
            new OrchStoreError({ message: "Could not read the Stop receipt.", cause }),
        });
  return isAcceptedStopFor(receipt, childThreadId) ? isoOf(receipt?.acceptedAt) : undefined;
});

/** Persists concrete stop actions before execution and atomically acknowledges only resolved ones. */
export const cascadeCancelledChild = Effect.fn("OrchCancel.cascade")(function* (input: {
  readonly ownerThreadId: string;
  readonly childThreadId: string;
  readonly taskId?: string | undefined;
  readonly stopCommandId?: string | undefined;
  readonly prepared?: boolean | undefined;
  readonly persisted?: PersistedCascadePlan | undefined;
  readonly sweepPending?: boolean | undefined;
  readonly bound?: boolean | undefined;
  readonly cutoffAt?: string | undefined;
  readonly activate?: (() => Effect.Effect<boolean, OrchStoreError>) | undefined;
  readonly discard?: (() => Effect.Effect<boolean, OrchStoreError>) | undefined;
  readonly recordCutoff?:
    | ((
        cutoffAt: string | undefined,
      ) => Effect.Effect<
        | { readonly active: false }
        | { readonly active: true; readonly cutoffAt: string | undefined },
        OrchStoreError
      >)
    | undefined;
  readonly recordPlan?:
    | ((
        plan: PersistedCascadePlan,
        cutoffAt?: string,
      ) => Effect.Effect<PersistedCascadePlan | null, OrchStoreError>)
    | undefined;
  readonly acknowledge?:
    | ((
        resolvedKeys: ReadonlySet<string>,
        deleteIfEmpty: boolean,
        clearSweep?: boolean,
      ) => Effect.Effect<number, OrchStoreError>)
    | undefined;
}) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const jobs = Option.getOrUndefined(yield* Effect.serviceOption(WorkflowsJobStore));
  const workflows = Option.getOrUndefined(yield* Effect.serviceOption(Workflows.Workflows));
  const receipts = Option.getOrUndefined(yield* Effect.serviceOption(CommandReceiptStoreV2));
  const services: Services = { store, threads, jobs, workflows, receipts };
  const sweepActive = () => barrierOver(input.childThreadId) !== undefined;
  if (input.prepared === true) {
    if (sweepActive()) return false;
    const stopped =
      input.taskId !== undefined &&
      (yield* taskStopCommitted(
        services,
        input.ownerThreadId,
        input.childThreadId,
        input.taskId,
        input.stopCommandId,
      ));
    if (!stopped) {
      return input.discard === undefined ? true : yield* input.discard();
    }
    if (input.activate !== undefined && !(yield* input.activate())) return true;
  }
  let cutoffAt = input.cutoffAt;
  if (input.bound !== true && cutoffAt === undefined && input.taskId !== undefined) {
    // Prefer the immutable accepted Stop receipt over task.completedAt, which can land later.
    if (input.stopCommandId !== undefined) {
      const receiptRead = yield* lookupStopReceipt(services, input.stopCommandId).pipe(
        Effect.map((receipt) => ({ _tag: "Found" as const, receipt })),
        Effect.catch((error: unknown) => Effect.succeed({ _tag: "Transient" as const, error })),
      );
      if (receiptRead._tag === "Transient") {
        yield* Effect.logWarning(
          "Deferring unbound Stop cascade: could not read Stop receipt cutoff.",
          {
            ownerThreadId: input.ownerThreadId,
            childThreadId: input.childThreadId,
            taskId: input.taskId,
            stopCommandId: input.stopCommandId,
            error: receiptRead.error,
          },
        );
        return false;
      }
      if (isAcceptedStopFor(receiptRead.receipt, input.childThreadId)) {
        cutoffAt = isoOf(receiptRead.receipt?.acceptedAt);
      }
    }
    if (cutoffAt === undefined) {
      const ownerRead = yield* threads
        .getThreadRecords(ThreadId.make(input.ownerThreadId), ["subagents"], {
          subagentIds: [NodeId.make(input.taskId)],
        })
        .pipe(
          Effect.map((records) => ({ _tag: "Found" as const, records })),
          Effect.catch((error: unknown) => {
            const gone =
              typeof error === "object" &&
              error !== null &&
              "cause" in error &&
              typeof error.cause === "object" &&
              error.cause !== null &&
              "_tag" in error.cause &&
              error.cause._tag === "ProjectionStoreThreadNotFoundError";
            return Effect.succeed(
              gone ? ({ _tag: "Gone" } as const) : ({ _tag: "Transient", error } as const),
            );
          }),
        );
      if (ownerRead._tag === "Transient") {
        // Keep the unbound journal pending until the cutoff can be established; never rescan unbounded.
        yield* Effect.logWarning(
          "Deferring unbound Stop cascade: could not read stopped task cutoff.",
          {
            ownerThreadId: input.ownerThreadId,
            childThreadId: input.childThreadId,
            taskId: input.taskId,
            error: ownerRead.error,
          },
        );
        return false;
      }
      const stoppedTask =
        ownerRead._tag === "Found"
          ? ownerRead.records.subagents.find((candidate) => candidate.id === input.taskId)
          : undefined;
      cutoffAt = isoOf(stoppedTask?.completedAt);
      if (cutoffAt === undefined && stoppedTask?.cancelledRunId != null) {
        cutoffAt = isoOf(stoppedTask.updatedAt);
      }
    }
  }
  if (input.bound !== true && input.recordCutoff !== undefined) {
    // Persist/adopt the canonical stored cutoff and exit if another drain already settled this Stop.
    const recorded = yield* input.recordCutoff(cutoffAt);
    if (!recorded.active) return true;
    cutoffAt = recorded.cutoffAt;
  }
  if (input.bound === true) {
    // Only the questions snapshotted with the Stop; a failure keeps the journal open for a retry.
    yield* closeQuestionIds(input.persisted?.questionIds ?? [], QUESTIONS_CANCELLED).pipe(
      Effect.provideService(OrchStore, store),
    );
  } else {
    yield* closeSubtree(input.childThreadId, [], QUESTIONS_CANCELLED, cutoffAt).pipe(
      Effect.provideService(OrchStore, store),
      Effect.catch(warnQuestions),
    );
  }
  const owner = yield* threads.getThreadShell(ThreadId.make(input.ownerThreadId));
  const child = yield* threads.getThreadShell(ThreadId.make(input.childThreadId));
  let freshActions: ReadonlyArray<PlanAction> = [];
  let freshCeiling: Modes | undefined;
  if (owner !== null && child !== null) {
    freshCeiling = ceilingOf([owner, child]);
    // A bound plan was snapshotted under the cancel's barrier; work started since is not part of it.
    const collected =
      input.bound === true ? undefined : yield* collect(services, input.childThreadId, cutoffAt);
    if (collected?.overflow === true) {
      yield* Effect.logWarning("A cancelled task's subtree is too large to cascade into.", {
        childThreadId: input.childThreadId,
      });
    } else if (collected !== undefined) {
      freshActions = planCancellation(
        collected,
        input.persisted?.effectiveCeiling ?? freshCeiling,
        undefined,
        input.sweepPending === true,
      ).actions;
    }
  }
  const effectiveCeiling = input.persisted?.effectiveCeiling ?? freshCeiling;
  const merged = mergePlanActions(input.persisted?.actions ?? [], freshActions);
  if (effectiveCeiling === undefined || merged.length === 0) {
    if (input.acknowledge === undefined) return true;
    const canFinish = !sweepActive();
    return (yield* input.acknowledge(new Set(), canFinish, canFinish)) === 0;
  }
  const activePlan =
    input.recordPlan !== undefined
      ? yield* input.recordPlan({ effectiveCeiling, actions: merged }, cutoffAt)
      : { effectiveCeiling, actions: merged };
  if (activePlan === null) return true;
  const at = yield* DateTime.now;
  const run = cancelRunner;
  const scope = {
    environmentId: environmentIdOf(),
    requestNamespace: FOLLOWER_NAMESPACE,
    thread: {
      threadId: ThreadId.make(input.ownerThreadId),
      providerSessionId: FOLLOWER_NAMESPACE,
      providerInstanceId: owner?.providerInstanceId ?? "codex",
      subagent: true,
    },
    client: undefined,
    capabilities: new Set(["orchestration"]),
    issuedAt: at.epochMilliseconds,
  } as unknown as McpInvocationContext.McpThreadInvocationScope;
  if (run === undefined && activePlan.actions.some((action) => action._tag !== "Script")) {
    yield* Effect.logWarning(
      "Delegates under a cancelled task were not stopped: no cancel runner yet.",
      {
        childThreadId: input.childThreadId,
      },
    );
  }
  const { resolved, unresolved } = yield* executeCancellationPlan(services, activePlan, {
    scope,
    run,
    reason: "stopped because its owner task was cancelled",
    stopped: new Set<string>(),
    ...(input.bound === true || cutoffAt !== undefined ? { scoped: true } : {}),
  });
  if (input.acknowledge !== undefined) {
    const canFinish = unresolved.length === 0 && !sweepActive();
    const remaining = yield* input.acknowledge(
      new Set(resolved.map(actionKey)),
      canFinish,
      canFinish,
    );
    return unresolved.length === 0 && remaining === 0;
  }
  return unresolved.length === 0;
});

/** Journals the Stop before it runs: what the child's subtree runs right now, while the barrier keeps anything newer out. */
const prepareCascade = Effect.fn("OrchCancel.prepareCascade")(function* (
  services: Services,
  ownerThreadId: string,
  childThreadId: string,
  taskId: string,
  stopCommandId: string | undefined,
  bounded = false,
) {
  const plan = yield* Effect.gen(function* () {
    const owner = yield* services.threads.getThreadShell(ThreadId.make(ownerThreadId));
    const child = yield* services.threads.getThreadShell(ThreadId.make(childThreadId));
    if (owner === null || child === null) {
      return yield* failure(
        "orchestration_error",
        "This task's thread is gone, so its Stop cannot be journaled. Nothing was stopped.",
      );
    }
    const effectiveCeiling = ceilingOf([owner, child]);
    if (bounded) return { effectiveCeiling, actions: [], questionIds: [] };
    const collected = yield* collect(services, childThreadId);
    if (collected.overflow) {
      return yield* failure(
        "orchestration_error",
        `This subtree has more than ${cancelLimits.maxCollected} threads, too many to journal before stopping. Nothing was stopped.`,
      );
    }
    const questionIds = yield* snapshotQuestionIds(childThreadId, []).pipe(
      Effect.provideService(OrchStore, services.store),
    );
    return {
      effectiveCeiling,
      actions: planCancellation(collected, effectiveCeiling).actions,
      questionIds,
    };
  }).pipe(
    Effect.mapError((error) =>
      typeof error === "object" &&
      error !== null &&
      "_tag" in error &&
      error._tag === "OrchestratorMcpFailure"
        ? (error as OrchestratorMcpFailure)
        : unexpected(error),
    ),
  );
  return yield* recordCascadeIntent(services.store, {
    ownerThreadId,
    childThreadId,
    taskId,
    state: "prepared",
    plan,
    bound: true,
    ...(stopCommandId === undefined ? {} : { stopCommandId }),
  }).pipe(Effect.mapError(unexpected));
});

export const forkCancelTask = Effect.fn("OrchCancel.cancel")(function* (
  scope: McpInvocationContext.McpInvocationScope,
  input: OrchestratorMcpTaskCancelInput,
  run: RunCancel,
  options?: CancelOptions,
) {
  rememberCancelRunner(run);
  const store = yield* Effect.serviceOption(OrchStore);
  const threads = yield* Effect.serviceOption(ThreadManagementService.ThreadManagementService);
  if (scope.thread === undefined || Option.isNone(store) || Option.isNone(threads)) {
    return yield* run(scope, input, options);
  }
  const caller = scope as McpInvocationContext.McpThreadInvocationScope;
  const callerId = caller.thread.threadId;
  const jobs = Option.getOrUndefined(yield* Effect.serviceOption(WorkflowsJobStore));
  const workflows = Option.getOrUndefined(yield* Effect.serviceOption(Workflows.Workflows));
  const receipts = Option.getOrUndefined(yield* Effect.serviceOption(CommandReceiptStoreV2));
  const services: Services = {
    store: store.value,
    threads: threads.value,
    jobs,
    workflows,
    receipts,
  };
  const provided = <A, E>(
    effect: Effect.Effect<A, E, OrchStore | ThreadManagementService.ThreadManagementService>,
  ) =>
    effect.pipe(
      Effect.provideService(OrchStore, store.value),
      Effect.provideService(ThreadManagementService.ThreadManagementService, threads.value),
    );
  const membership = yield* provided(resolveMembership(callerId)).pipe(
    Effect.orElseSucceed(() => null),
  );
  if (membership === null && options?.requireLive === true) {
    return yield* failure(
      "task_not_cancellable",
      "Orchestration is no longer on for this thread. Nothing was stopped.",
    );
  }
  const bounded = options?.stopDescendants === false;
  if (membership === null && input.clientRequestId === undefined) {
    return yield* run(scope, input, options);
  }
  const own = yield* services.threads
    .getThreadRecords(callerId, ["subagents"], { subagentIds: [input.taskId] })
    .pipe(Effect.mapError(unexpected));
  const ownTask = own.subagents.find(
    (task) => task.id === input.taskId && task.origin === "app_owned",
  );
  if (ownTask !== undefined) {
    const ownChild = ownTask.childThreadId;
    if (ownChild === null) return yield* run(scope, input, options);
    const directToken = yield* newId;
    const directIds = bounded
      ? [ownChild]
      : yield* provided(subtreeThreadIds(ownChild, [])).pipe(
          Effect.orElseSucceed(() => [ownChild]),
        );
    const stopped = yield* Effect.acquireUseRelease(
      Effect.sync(() => raiseBarrier(directIds, directToken)),
      () =>
        Effect.gen(function* () {
          for (const id of directIds) {
            yield* services.store.withThreadLock(id, Effect.void);
          }
          yield* assertTaskLive(
            services,
            callerId,
            ownChild,
            input.taskId,
            input.clientRequestId === undefined
              ? undefined
              : cancelCommandId(caller.requestNamespace, input.clientRequestId),
          );
          const stopCommandId =
            input.clientRequestId === undefined
              ? undefined
              : cancelCommandId(caller.requestNamespace, input.clientRequestId);
          const journaledStop = Effect.gen(function* () {
            const journal = yield* prepareCascade(
              services,
              callerId,
              ownChild,
              input.taskId,
              stopCommandId,
              bounded,
            );
            const result = yield* run(scope, input, options).pipe(
              Effect.onExit((exit) => {
                if (Exit.isSuccess(exit)) return Effect.void;
                return exitUnlessInterrupted(
                  taskStopCommitted(services, callerId, ownChild, input.taskId, stopCommandId),
                ).pipe(
                  Effect.flatMap((checked) =>
                    Exit.isSuccess(checked) && !checked.value
                      ? discardPreparedCascade(services.store, journal.key)
                      : wakeCascades,
                  ),
                  Effect.ignore,
                );
              }),
            );
            return { result, journal };
          });
          const { result, journal } =
            stopCommandId === undefined
              ? yield* journaledStop
              : yield* withCommandLock(
                  stopCommandId,
                  assertNoReceiptCollision(
                    services,
                    stopCommandId,
                    ownChild,
                    input.clientRequestId!,
                  ).pipe(Effect.andThen(() => journaledStop)),
                );
          const settled = yield* services.threads
            .getThreadRecords(ThreadId.make(callerId), ["subagents"], {
              subagentIds: [NodeId.make(input.taskId)],
            })
            .pipe(
              Effect.map(({ subagents }) => subagents.find((task) => task.id === input.taskId)),
              Effect.orElseSucceed(() => undefined),
            );
          yield* activatePreparedCascade(services.store, journal.key, settled).pipe(
            Effect.catch((error) =>
              Effect.logWarning("Could not mark a journaled Stop as committed.", {
                taskId: input.taskId,
                message: String(error),
              }),
            ),
          );
          if (!bounded) {
            yield* provided(closeSubtree(ownChild, directIds, QUESTIONS_CANCELLED)).pipe(
              Effect.catch(warnQuestions),
            );
          }
          return { result, journal };
        }),
      () => Effect.sync(() => lowerBarrier(directIds, directToken)),
    );
    // Run once the barrier is down, so the journal settles as soon as its snapshot has run.
    yield* provided(runCascade(stopped.journal.key, stopped.journal.intent));
    return stopped.result;
  }
  if (membership === null || bounded) return yield* run(scope, input, options);
  const target = yield* services.store.memberByTask(input.taskId).pipe(Effect.mapError(unexpected));
  if (target === null || target.deletedAt !== null || target.kind !== "subagent") {
    return yield* run(scope, input, options);
  }
  const path: Array<string> = [];
  let cursor: string = target.parentThreadId;
  let reaches = false;
  for (let hops = 0; hops <= MAX_WALK_HOPS && !reaches; hops++) {
    if (cursor === callerId) {
      reaches = true;
      break;
    }
    path.push(cursor);
    const row = yield* services.store.getMember(cursor).pipe(Effect.mapError(unexpected));
    if (row === null || row.deletedAt !== null) break;
    cursor = row.parentThreadId;
  }
  if (!reaches) return yield* run(scope, input, options);
  const ownerId = target.parentThreadId;
  const record = yield* services.threads
    .getThreadRecords(ThreadId.make(ownerId), ["subagents"], { subagentIds: [input.taskId] })
    .pipe(Effect.mapError(unexpected));
  const task = record.subagents.find((candidate) => candidate.id === input.taskId);
  const bound =
    task !== undefined &&
    task.origin === "app_owned" &&
    (task.childThreadId === target.threadId || task.remoteChild !== undefined) &&
    task.completionDelivery?.state !== "disposed";
  if (!bound) return yield* run(scope, input, options);
  const shellOf = (id: string) =>
    services.threads.getThreadShell(ThreadId.make(id)).pipe(Effect.mapError(unexpected));
  const ownerShell = yield* shellOf(ownerId);
  const callerShell = yield* shellOf(callerId);
  const targetShell = yield* shellOf(target.threadId);
  if (ownerShell === null || callerShell === null || targetShell === null)
    return yield* run(scope, input, options);
  const pathModes: Array<Modes> = [callerShell, targetShell];
  for (const id of path) {
    const shell = yield* shellOf(id);
    if (shell !== null) pathModes.push(shell);
  }
  const effectiveCeiling = ceilingOf(pathModes);
  const initial = yield* buildCancellationPlan(services, {
    start: target.threadId,
    effectiveCeiling,
  });
  const refused = refusalOf(initial.collected, effectiveCeiling);
  if (refused !== undefined) return yield* refused;
  const token = yield* newId;
  const cancelKey = input.clientRequestId ?? token;
  const cancelRequest =
    input.clientRequestId === undefined ? { ...input, clientRequestId: cancelKey } : input;
  const stopCommandId = cancelCommandId(caller.requestNamespace, cancelKey);
  const barrierIds = new Set<string>(
    yield* provided(subtreeThreadIds(target.threadId, initial.collected.threads.keys())).pipe(
      Effect.orElseSucceed(() => [...initial.collected.threads.keys()]),
    ),
  );
  const reason = input.reason ?? "stopped by ancestor cancel";
  const execution: ExecuteInput = { scope: caller, run, reason, stopped: new Set([input.taskId]) };
  let handoffPending = false;
  let stopCommitted = false;
  const result = yield* withCommandLock(
    stopCommandId,
    Effect.gen(function* () {
      raiseBarrier(barrierIds, token);
      for (const id of [...barrierIds].toSorted()) {
        yield* services.store.withThreadLock(id, Effect.void);
      }
      return yield* services.store.withRootLock(
        membership.rootThreadId,
        Effect.gen(function* () {
          yield* assertNoReceiptCollision(services, stopCommandId, target.threadId, cancelKey);
          yield* assertTaskLive(services, ownerId, target.threadId, input.taskId, stopCommandId);
          const live = yield* services.store
            .liveReservations(membership.rootThreadId)
            .pipe(Effect.mapError(unexpected));
          for (const row of live) {
            if (initial.collected.threads.has(row.parentThreadId)) {
              yield* services.store
                .releaseReservation(row.id, "cancelling")
                .pipe(Effect.mapError(unexpected));
            }
          }
          const ownerScope = ownerScopeOf(caller, ownerId, ownerShell.providerInstanceId);
          let journalKey: string | undefined;
          const persistActions = (actions: ReadonlyArray<PlanAction>, alwaysCommit = false) =>
            !alwaysCommit && actions.length === 0
              ? Effect.succeed(true)
              : recordCascadeIntent(services.store, {
                  ownerThreadId: ownerId,
                  childThreadId: target.threadId,
                  taskId: input.taskId,
                  plan: { effectiveCeiling, actions },
                  sweepPending: true,
                }).pipe(
                  Effect.tap((recorded) =>
                    Effect.sync(() => {
                      journalKey = recorded.key;
                      handoffPending = true;
                    }),
                  ),
                  Effect.as(true),
                  Effect.catch((error) =>
                    Effect.logWarning("Could not journal cancel actions before stopping.", {
                      taskId: input.taskId,
                      message: String(error),
                    }).pipe(Effect.as(false)),
                  ),
                );
          const acknowledge = (
            resolved: ReadonlyArray<PlanAction>,
            deleteIfEmpty: boolean,
            clearSweep = false,
          ) =>
            journalKey === undefined
              ? Effect.succeed(0)
              : acknowledgeCascadeActions(
                  services.store,
                  journalKey,
                  new Set(resolved.map(actionKey)),
                  deleteIfEmpty,
                  clearSweep,
                ).pipe(
                  Effect.catch((error) =>
                    Effect.logWarning("Could not acknowledge resolved cancel actions.", {
                      taskId: input.taskId,
                      message: String(error),
                    }).pipe(Effect.as(1)),
                  ),
                );
          const recorded = yield* recordCascadeIntent(services.store, {
            ownerThreadId: ownerId,
            childThreadId: target.threadId,
            taskId: input.taskId,
            plan: { effectiveCeiling, actions: initial.actions },
            sweepPending: true,
            state: "prepared",
            stopCommandId,
          }).pipe(Effect.mapError(unexpected));
          journalKey = recorded.key;
          const outcome = yield* run(ownerScope, cancelRequest, options).pipe(
            Effect.onExit((exit) => {
              if (Exit.isSuccess(exit)) return Effect.void;
              return exitUnlessInterrupted(
                taskStopCommitted(services, ownerId, target.threadId, input.taskId, stopCommandId),
              ).pipe(
                Effect.flatMap((checked) => {
                  if (Exit.isFailure(checked)) {
                    handoffPending = true;
                    return Effect.void;
                  }
                  if (checked.value) {
                    handoffPending = true;
                    stopCommitted = true;
                    return activatePreparedCascade(services.store, recorded.key).pipe(
                      Effect.ignore,
                    );
                  }
                  return discardPreparedCascade(services.store, recorded.key).pipe(
                    Effect.asVoid,
                    Effect.catch(() => Effect.sync(() => void (handoffPending = true))),
                  );
                }),
              );
            }),
          );
          const afterReceipt = yield* lookupStopReceipt(services, stopCommandId).pipe(
            Effect.mapError(unexpected),
          );
          if (afterReceipt !== null && !isAcceptedStopFor(afterReceipt, target.threadId)) {
            yield* discardPreparedCascade(services.store, recorded.key).pipe(
              Effect.asVoid,
              Effect.catch(() => Effect.sync(() => void (handoffPending = true))),
            );
            return yield* failure(
              "invalid_request",
              `Cancel request key ${cancelKey} matched a ${afterReceipt.status} ${afterReceipt.commandType} receipt instead of an accepted thread.stop for the target. Nothing was stopped.`,
            );
          }
          handoffPending = true;
          stopCommitted = true;
          yield* activatePreparedCascade(services.store, recorded.key).pipe(
            Effect.asVoid,
            Effect.catch((error) =>
              Effect.logWarning("Could not activate prepared cancel anchor.", {
                taskId: input.taskId,
                message: String(error),
              }),
            ),
          );
          const unresolved: Array<PlanAction> = [];
          const first = yield* executeCancellationPlan(services, initial, execution);
          unresolved.push(...first.unresolved);
          yield* acknowledge(first.resolved, false, false);
          const sweep = yield* collect(services, target.threadId);
          for (const id of sweep.threads.keys()) {
            barrierIds.add(id);
            raiseBarrier([id], token);
          }
          const late = sweep.overflow ? undefined : refusalOf(sweep, effectiveCeiling);
          let remaining = 0;
          if (sweep.overflow || late !== undefined) {
            const clear = unresolved.length === 0;
            remaining = yield* acknowledge([], clear, clear);
            yield* Effect.logWarning("Late children of a cancelled subtree were left running.", {
              message: late?.message ?? "the subtree grew beyond the check limit",
            });
          } else {
            const sweepPlan = planCancellation(sweep, effectiveCeiling, initial.collected);
            if (yield* persistActions(sweepPlan.actions)) {
              const second = yield* executeCancellationPlan(services, sweepPlan, execution);
              unresolved.push(...second.unresolved);
              const clear = unresolved.length === 0;
              remaining = yield* acknowledge(second.resolved, clear, clear);
            } else {
              unresolved.push(...sweepPlan.actions);
              remaining = yield* acknowledge([], false, false);
            }
          }
          if (unresolved.length > 0 || remaining > 0) {
            handoffPending = true;
            yield* Effect.logWarning(
              "Parts of a cancelled subtree could not be stopped yet; the task's cascade retries them.",
              { taskId: input.taskId, unresolved: unresolved.map(actionKey), remaining },
            );
          } else {
            handoffPending = false;
          }
          return outcome;
        }),
      );
    }).pipe(
      Effect.ensuring(
        Effect.suspend(() =>
          stopCommitted
            ? provided(closeSubtree(target.threadId, barrierIds, QUESTIONS_CANCELLED))
            : Effect.void,
        ).pipe(
          Effect.catch(warnQuestions),
          Effect.andThen(Effect.sync(() => lowerBarrier(barrierIds, token))),
          Effect.andThen(Effect.suspend(() => (handoffPending ? wakeCascades : Effect.void))),
        ),
      ),
    ),
  );
  yield* provided(
    enqueueAncestorCancel({
      ownerThreadId: ownerId,
      taskId: input.taskId,
      title: task?.title ?? null,
      callerLink: linkOf(callerId),
      reason,
    }),
  ).pipe(
    Effect.catch((error) =>
      Effect.logWarning("Could not queue the ancestor-cancel note.", { message: String(error) }),
    ),
  );
  return result;
});

const OWNER_NAMESPACE = "umcode-orch-owner";

/** Stops a task as `callerThreadId` would with `task_cancel` (its owner or an ancestor), through the same plan. */
export const cancelTaskAsThread = Effect.fn("OrchCancel.cancelAsThread")(function* (
  callerThreadId: string,
  input: OrchestratorMcpTaskCancelInput,
  options?: { readonly stopDescendants?: boolean },
) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const shell = yield* threads
    .getThreadShell(ThreadId.make(callerThreadId))
    .pipe(Effect.mapError(unexpected));
  const run = cancelRunner;
  const environmentId = environmentIdOf();
  if (shell === null || run === undefined || environmentId === undefined) {
    return yield* failure("orchestration_error", "Stopping agents is not ready yet.");
  }
  const at = yield* DateTime.now;
  const scope: McpInvocationContext.McpThreadInvocationScope = {
    environmentId: EnvironmentId.make(environmentId),
    requestNamespace: OWNER_NAMESPACE,
    thread: {
      threadId: ThreadId.make(callerThreadId),
      providerSessionId: OWNER_NAMESPACE,
      providerInstanceId: shell.providerInstanceId,
    },
    client: undefined,
    capabilities: new Set(["orchestration"]),
    issuedAt: at.epochMilliseconds,
  };
  return yield* forkCancelTask(scope, input, run, {
    requireLive: true,
    ...(options?.stopDescendants === undefined ? {} : { stopDescendants: options.stopDescendants }),
  });
});
