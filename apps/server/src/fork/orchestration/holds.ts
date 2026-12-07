import { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { WorkflowsJobStore } from "../workflows/store.ts";
import { OrchStore } from "./store.ts";
import { isOpenTodo } from "./todoStore.ts";
import { recheckKey, recheckSet } from "./todos.ts";
import { TODO_OPEN_LIMIT, type HoldItem, type HoldsView } from "./wire.ts";

const RUNNING_STATUSES: ReadonlySet<string> = new Set(["running", "starting"]);
const BACKGROUND_KINDS: ReadonlySet<string> = new Set(["command", "monitor", "background_task"]);
const OPEN_JOB_STATES: ReadonlySet<string> = new Set([
  "admitted",
  "running",
  "stopping",
  "finishing",
]);
const FLAG_TITLES = {
  silent_exit: "Silent exit",
  quiet: "Quiet worker",
  needs_recheck: "Needs recheck after restart",
  worker_bloat: "Bloated worker",
} as const;

const tid = (threadId: string) => ThreadId.make(threadId);

const truncateTitle = (text: string, maxChars: number): string => {
  if (text.length <= maxChars) return text;
  let end = maxChars;
  const last = text.charCodeAt(end - 1);
  if (last >= 0xd800 && last <= 0xdbff) end -= 1;
  return text.slice(0, end);
};

/** One aggregation of what keeps a tree open: what runs, and what waits on someone. */
export const computeHolds = Effect.fn("OrchHolds.compute")(function* (rootThreadId: string) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const jobs = yield* Effect.serviceOption(WorkflowsJobStore);
  const members = yield* store.membersOfRoot(rootThreadId);
  const listIds = [
    rootThreadId,
    ...members.filter((row) => row.deletedAt === null).map((row) => row.threadId),
  ];
  const inTree = new Set(listIds);
  const running: Array<HoldItem> = [];
  const waiting: Array<HoldItem> = [];

  for (const threadId of listIds) {
    const shell = yield* threads
      .getThreadShell(tid(threadId))
      .pipe(Effect.orElseSucceed(() => null));
    if (shell === null || shell.deletedAt !== null) continue;
    if (
      threadId !== rootThreadId &&
      shell.activeRunId !== null &&
      RUNNING_STATUSES.has(shell.status)
    ) {
      running.push({
        id: `working:${threadId}`,
        section: "running",
        kind: "descendant_working",
        title: shell.title,
        detail: null,
        threadId: tid(threadId),
      });
    }
    for (const task of shell.pendingBackgroundTasks ?? []) {
      if (!BACKGROUND_KINDS.has(task.kind)) continue;
      running.push({
        id: `bg:${threadId}:${task.taskId}`,
        section: "running",
        kind: "background_task",
        title: task.description ?? task.command ?? task.kind,
        detail: task.kind,
        threadId: tid(threadId),
      });
    }
    if (shell.pendingRuntimeRequest !== null) {
      waiting.push({
        id: `request:${threadId}:${shell.pendingRuntimeRequest.id}`,
        section: "waiting",
        kind: "pending_request",
        title: shell.title,
        detail: shell.pendingRuntimeRequest.kind,
        threadId: tid(threadId),
      });
    }
    for (const pr of shell.pullRequests ?? []) {
      if (pr.watch === undefined) continue;
      waiting.push({
        id: `pr:${threadId}:${pr.url}`,
        section: "waiting",
        kind: "watched_pr",
        title: `PR #${pr.number}`,
        detail: shell.title,
        threadId: tid(threadId),
        url: pr.url,
      });
    }
  }

  if (Option.isSome(jobs)) {
    for (const job of yield* jobs.value.openJobs().pipe(Effect.orElseSucceed(() => []))) {
      if (!inTree.has(job.callerThreadId) || job.runId === null) continue;
      const runId = job.runId;
      if (OPEN_JOB_STATES.has(job.state)) {
        running.push({
          id: `script:${runId}`,
          section: "running",
          kind: "script_run",
          title: `Script ${runId}`,
          detail: job.state,
          threadId: tid(job.callerThreadId),
          scriptRunId: runId,
        });
      }
      if ((job.pausedAt ?? null) !== null) {
        waiting.push({
          id: `paused:${runId}`,
          section: "waiting",
          kind: "script_paused",
          title: `Script ${runId} is paused`,
          detail: null,
          threadId: tid(job.callerThreadId),
          scriptRunId: runId,
        });
      }
      for (const attempt of yield* jobs.value
        .heldAttempts(runId)
        .pipe(Effect.orElseSucceed(() => []))) {
        waiting.push({
          id: `held:${runId}:${attempt.attemptKey}`,
          section: "waiting",
          kind: "script_held",
          title: `${attempt.callName} is held`,
          detail: attempt.holdReason,
          threadId: tid(job.callerThreadId),
          scriptRunId: runId,
        });
      }
    }
  }

  for (const reservation of yield* store.liveReservations(rootThreadId)) {
    if (reservation.kind !== "remote_delegate") continue;
    if (reservation.state !== "bound" && reservation.state !== "reserved") continue;
    running.push({
      id: `remote:${reservation.id}`,
      section: "running",
      kind: "remote_delegate",
      title:
        reservation.environmentId === null
          ? "Linked-environment task"
          : `Task on ${reservation.environmentId}`,
      detail:
        reservation.state === "reserved"
          ? `linked launch unconfirmed until ${reservation.leaseUntil ?? "the lease ends"}`
          : null,
      threadId: tid(reservation.parentThreadId),
    });
  }

  const flags = yield* store.todos.openFlags(listIds);
  const recheck = recheckSet(flags);
  const todos = yield* store.todos.listForThreads(listIds, null, listIds.length * TODO_OPEN_LIMIT);
  for (const row of todos) {
    if (!isOpenTodo(row)) continue;
    const needsRecheck = recheck.has(recheckKey(row.threadId, row.id));
    waiting.push({
      id: `${row.frontState === null ? "todo" : "front"}:${row.threadId}:${row.id}`,
      section: "waiting",
      kind: row.frontState === null ? "todo" : "front",
      title: row.title,
      detail: row.frontState ?? row.status,
      threadId: tid(row.threadId),
      todoId: row.id,
      ...(needsRecheck ? { needsRecheck: true as const } : {}),
    });
  }
  for (const flag of flags) {
    waiting.push({
      id: `flag:${flag.threadId}:${flag.kind}:${flag.episode}`,
      section: "waiting",
      kind: "flag",
      title: FLAG_TITLES[flag.kind],
      detail: flag.detail.message ?? null,
      threadId: tid(flag.threadId),
      flagKind: flag.kind,
      flagEpisode: flag.episode,
      ...(flag.detail.todoId === undefined ? {} : { todoId: flag.detail.todoId }),
    });
  }

  for (const decision of yield* store.plans.listPendingDecisionHolds(rootThreadId)) {
    waiting.push({
      id: `decision:${decision.planId}:${decision.decisionId}`,
      section: "waiting",
      kind: "plan_decision",
      title: truncateTitle(decision.question, 200),
      detail:
        decision.prerequisitesPending > 0
          ? `${decision.decisionId} awaiting owner answer (${decision.prerequisitesPending} prerequisite${decision.prerequisitesPending === 1 ? "" : "s"} pending)`
          : `${decision.decisionId} awaiting owner answer`,
      threadId: tid(rootThreadId),
      planDecisionId: decision.decisionId,
    });
  }

  return { total: running.length + waiting.length, running, waiting } satisfies HoldsView;
});
