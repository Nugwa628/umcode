import { isProviderAvailable, NodeId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { linkOf } from "./context.ts";
import { cachedRootRoles, providerSnapshot } from "./roles/cache.ts";
import { canonicalModel, sameModel } from "./roles/modelMatch.ts";
import { excludesTarget } from "./roles/resolve.ts";
import { roleRow } from "./roles/store.ts";
import { OrchStore, type MemberRow, type ReservationRow } from "./store.ts";

export const SUBJECT_MAX = 80;
export const REASON_MAX = 200;
const SUBJECT_PATTERN = /^[A-Za-z0-9#._:/ -]+$/;
const CONTEXT_OVERFLOW = /context (length|window)|too long|token limit|maximum context/i;

/** Marks a plan launch that re-checked through its previous reviewer instead of starting a delegate. */
export const PLAN_REUSE_PREFIX = "plan-reuse:";

/** The subject a plan node's reviewer is recorded under. */
export const planSubject = (planId: string, nodeId: string): string => `plan:${planId}:${nodeId}`;

/** The subject for a plan review node: shared across a slot, per node otherwise. */
export const planReviewSubject = (
  planId: string,
  node: { readonly nodeId: string; readonly reviewSlot: string | null },
): string =>
  node.reviewSlot === null
    ? planSubject(planId, node.nodeId)
    : `plan:${planId}:@${node.reviewSlot}`;

/** Trimmed, lower-cased subject, or undefined when it is empty or outside the allowed characters. */
export const normalizeSubject = (raw: string): string | undefined => {
  if (raw.length === 0 || raw.length > SUBJECT_MAX || !SUBJECT_PATTERN.test(raw)) return undefined;
  const subject = raw.trim().toLowerCase();
  return subject.length === 0 ? undefined : subject;
};

export const normalizeReason = (raw: string): string | undefined => {
  const reason = raw.trim();
  return reason.length === 0 || reason.length > REASON_MAX ? undefined : reason;
};

/** What a reviewer delegation says about its review line; absent for every other role. */
export interface ReviewOptions {
  readonly subject: string | null;
  readonly fresh: { readonly reason: string } | null;
  readonly skipCheck?: boolean | undefined;
}

export interface ReviewLine {
  readonly rootThreadId: string;
  readonly parentThreadId: string;
  readonly roleSlug: string;
  readonly subject: string | null;
}

export const lineKeyOf = (line: ReviewLine): string =>
  [line.rootThreadId, line.parentThreadId, line.roleSlug, line.subject ?? ""].join("\u0000");

export const isReviewRole = (roleSlug: string | null): roleSlug is string =>
  roleSlug !== null && roleRow(roleSlug)?.upstreamRole === "review";

/** One initial review plus at most two related re-checks; a fourth review gets a fresh reviewer. */
export const MAX_REVIEWER_USES = 3;

/** How many reviews a reviewer thread has run; continuations of a review and rolled-back runs are not new reviews. */
export const reviewerUses = Effect.fn("OrchReview.uses")(function* (threadId: string) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  return yield* threads.getThreadRecords(ThreadId.make(threadId), ["runs"]).pipe(
    Effect.map(
      ({ runs }) =>
        runs.filter(
          (run) =>
            run.status !== "rolled_back" &&
            run.restartContinuationOfRunId === undefined &&
            run.manualContinuationOfRunId === undefined &&
            run.usageLimitContinuationOfRunId === undefined,
        ).length,
    ),
    Effect.orElseSucceed(() => 0),
  );
});

export type ReviewerState = "completed" | "running" | "waiting" | "failed" | "interrupted";

export interface ModelRef {
  readonly instanceId: string;
  readonly model: string;
}

export type Assessment =
  | {
      readonly reusable: true;
      readonly threadId: string;
      readonly member: MemberRow;
      readonly state: ReviewerState;
      readonly model: ModelRef;
      readonly runtimeMode: string;
      readonly interactionMode: string;
      readonly worktreePath: string | null;
      readonly originalSettled: boolean;
      readonly contextOverflow: boolean;
    }
  | { readonly reusable: false; readonly threadId: string; readonly why: string };

type TaskState = ReviewerState | "cancelled";

const TASK_STATE: Readonly<Record<string, TaskState>> = {
  idle: "running",
  pending: "running",
  running: "running",
  waiting: "waiting",
  completed: "completed",
  failed: "failed",
  cancelled: "cancelled",
  interrupted: "interrupted",
};

const SHELL_STATE: Readonly<Record<string, TaskState>> = {
  preparing: "running",
  queued: "running",
  starting: "running",
  running: "running",
  waiting: "waiting",
  failed: "failed",
  interrupted: "interrupted",
  cancelled: "cancelled",
  rolled_back: "cancelled",
};

const unusable = (threadId: string, why: string): Assessment => ({
  reusable: false,
  threadId,
  why,
});

const modelBlock = Effect.fn("OrchReview.modelBlock")(function* (model: ModelRef) {
  const store = yield* OrchStore;
  const provider = providerSnapshot(model.instanceId);
  if (
    provider !== undefined &&
    (!provider.enabled ||
      !provider.installed ||
      provider.auth.status === "unauthenticated" ||
      provider.status === "error" ||
      !isProviderAvailable(provider))
  ) {
    return "its provider is unavailable";
  }
  const nowIso = DateTime.formatIso(yield* DateTime.now);
  const canonical = provider === undefined ? model.model : canonicalModel(provider, model.model);
  const cooled = (yield* store.listCooldowns(nowIso)).some(
    (row) =>
      row.providerInstanceId === model.instanceId &&
      (row.model === "*" ||
        (provider === undefined
          ? row.model === model.model
          : sameModel(provider, row.model, canonical))),
  );
  return cooled ? "its model is in cooldown" : null;
});

/** Whether `threadId` is a local reviewer child of `parentThreadId` that a re-check can still be sent to. */
const assessReviewer = Effect.fn("OrchReview.assess")(function* (
  threadId: string,
  parentThreadId: string,
) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const member = yield* store.getMember(threadId);
  if (member === null || member.deletedAt !== null) {
    return unusable(threadId, "its thread was deleted");
  }
  if (member.kind !== "subagent" || member.parentThreadId !== parentThreadId) {
    return unusable(threadId, "it is not a reviewer child of this agent");
  }
  if (member.reservationId !== null) {
    const reservation = yield* store.getReservation(member.reservationId);
    if (reservation?.kind === "remote_delegate") return unusable(threadId, "it runs remotely");
  }
  const shell = yield* threads
    .getThreadShell(ThreadId.make(threadId))
    .pipe(Effect.orElseSucceed(() => null));
  if (shell === null || shell === undefined || shell.deletedAt != null) {
    return unusable(threadId, "its thread was deleted");
  }
  if (shell.archivedAt != null) return unusable(threadId, "its thread is archived");
  const taskId = member.taskId;
  const originalTaskId = shell.forkedFrom?.type === "node" ? shell.forkedFrom.nodeId : null;
  const wantedIds = [
    ...(taskId === null ? [] : [NodeId.make(taskId)]),
    ...(originalTaskId === null || originalTaskId === taskId ? [] : [NodeId.make(originalTaskId)]),
  ];
  const subagents =
    wantedIds.length === 0
      ? []
      : yield* threads
          .getThreadRecords(ThreadId.make(parentThreadId), ["subagents"], {
            subagentIds: wantedIds,
          })
          .pipe(
            Effect.map((records) => records.subagents),
            Effect.orElseSucceed(() => []),
          );
  const task = taskId === null ? undefined : subagents.find((candidate) => candidate.id === taskId);
  const originalTask =
    originalTaskId === null
      ? undefined
      : subagents.find((candidate) => candidate.id === originalTaskId);
  if (task?.remoteChild !== undefined) return unusable(threadId, "it runs remotely");
  const state: TaskState =
    task !== undefined
      ? (TASK_STATE[task.status] ?? "completed")
      : (SHELL_STATE[shell.status] ?? "completed");
  if (state === "cancelled") return unusable(threadId, "its task was cancelled");
  // An active third review stays reachable so continuity still points at it instead of a parallel duplicate.
  if (
    state !== "running" &&
    state !== "waiting" &&
    (yield* reviewerUses(threadId)) >= MAX_REVIEWER_USES
  ) {
    return unusable(threadId, `it has reached the ${MAX_REVIEWER_USES}-review limit`);
  }
  const model: ModelRef = {
    instanceId: shell.modelSelection.instanceId,
    model: shell.modelSelection.model,
  };
  if (state === "failed" || state === "interrupted") {
    const blocked = yield* modelBlock(model);
    if (blocked !== null) return unusable(threadId, blocked);
  }
  return {
    reusable: true,
    threadId,
    member,
    state,
    model,
    runtimeMode: shell.runtimeMode,
    interactionMode: shell.interactionMode,
    worktreePath: shell.worktreePath,
    originalSettled:
      originalTaskId === null ? true : originalTask !== undefined && originalTask.result !== null,
    contextOverflow:
      state === "failed" && CONTEXT_OVERFLOW.test(`${shell.lastError ?? ""} ${task?.result ?? ""}`),
  } satisfies Assessment;
});

export type Verdict =
  | { readonly _tag: "Allow"; readonly note: string | null }
  | { readonly _tag: "Refuse"; readonly message: string };

const FOOTER =
  "Different subject: t3_orch_delegate {role, subject}. Independent second opinion: t3_orch_delegate {role, freshReview:true, reason}.";

const sendCall = (threadId: string, mode: "queue" | "steer", overflow: boolean, message: string) =>
  `t3_orch_send(${JSON.stringify({
    threadId,
    mode,
    message,
    ...(overflow ? { freshContext: true } : {}),
  })})`;

const who = (line: ReviewLine, found: Extract<Assessment, { reusable: true }>) =>
  `${linkOf(found.threadId)} (thread ${found.threadId}, role ${line.roleSlug}${
    line.subject === null ? "" : `, subject "${line.subject}"`
  }, ${found.state})`;

const chainHint = (line: ReviewLine, found: Extract<Assessment, { reusable: true }>) => {
  const target = cachedRootRoles(line.rootThreadId)?.routes[line.roleSlug]?.target;
  if (
    target === undefined ||
    target === null ||
    (target.providerInstanceId === found.model.instanceId && target.model === found.model.model)
  ) {
    return "";
  }
  return ` The reviewer runs ${found.model.instanceId}/${found.model.model}; role ${line.roleSlug} now routes to ${target.providerInstanceId}/${target.model}; add freshReview to switch.`;
};

const refusal = (line: ReviewLine, found: Extract<Assessment, { reusable: true }>): string => {
  const head = `Reviewer continuity: ${who(line, found)}`;
  const tail = `${chainHint(line, found)}\n${FOOTER}`;
  if (found.state === "running") {
    return `${head} is still reviewing this. Wait for it (its completion wakes you), or steer it:\n${sendCall(found.threadId, "steer", false, "<what changed>")}${tail}`;
  }
  if (found.state === "waiting") {
    return `${head} is waiting on a question or approval. Answer its pending request first (t3_pending_request on that thread), then wait for it.${tail}`;
  }
  const message =
    "Round 2: <fixes and new head SHA>; verify each prior finding and review the new diff.";
  return `${head} already reviews this. Send the re-check there instead:\n${sendCall(found.threadId, "queue", found.contextOverflow, message)}\nIts completion wakes you like a delegate.${tail}`;
};

/** Refuses a second reviewer on a subject whose reviewer a re-check can still reach; call it under the line's lock. */
export const checkReviewLine = Effect.fn("OrchReview.check")(function* (line: ReviewLine) {
  // Without a shared subject nothing says two reviews are related, so each gets its own reviewer.
  if (line.subject === null) return { _tag: "Allow", note: null } as Verdict;
  const store = yield* OrchStore;
  const { rawMembers, reservations } = yield* store.transaction(
    Effect.gen(function* () {
      const rawMembers = yield* store.membersByParent(line.parentThreadId);
      const reservations = yield* store.liveReservations(line.rootThreadId);
      return { rawMembers, reservations };
    }),
  );
  const members = rawMembers
    .filter(
      (row) =>
        row.kind === "subagent" &&
        row.roleSlug === line.roleSlug &&
        row.rootThreadId === line.rootThreadId &&
        (row.reviewSubject ?? null) === line.subject,
    )
    .map((row, index) => ({ row, index }))
    .toSorted((a, b) => b.row.createdAt.localeCompare(a.row.createdAt) || b.index - a.index)
    .map(({ row }) => row);
  const seenMembers = new Set(members.map((member) => member.threadId));
  let skipped: Extract<Assessment, { reusable: false }> | undefined;
  for (const member of members) {
    const found = yield* assessReviewer(member.threadId, line.parentThreadId);
    if (found.reusable) return { _tag: "Refuse", message: refusal(line, found) } as Verdict;
    skipped ??= found;
  }
  let starting: ReservationRow | undefined;
  for (const row of reservations) {
    if (
      row.kind !== "local_delegate" ||
      row.parentThreadId !== line.parentThreadId ||
      row.roleSlug !== line.roleSlug ||
      (row.reviewSubject ?? null) !== line.subject
    ) {
      continue;
    }
    if (row.childThreadId === null) {
      starting = row;
      break;
    }
    if (seenMembers.has(row.childThreadId)) continue;
    seenMembers.add(row.childThreadId);
    const lateMember = yield* store.getMember(row.childThreadId);
    if (lateMember === null) {
      starting = row;
      break;
    }
    if (lateMember.deletedAt === null) {
      const found = yield* assessReviewer(lateMember.threadId, line.parentThreadId);
      if (found.reusable) return { _tag: "Refuse", message: refusal(line, found) } as Verdict;
      skipped ??= found;
    }
  }
  if (starting !== undefined) {
    return {
      _tag: "Refuse",
      message: `Reviewer continuity: a ${line.roleSlug} for subject "${line.subject}" is being started. Wait for it, then send re-checks there with t3_orch_send.\n${FOOTER}`,
    } as Verdict;
  }
  return {
    _tag: "Allow",
    note:
      skipped === undefined
        ? null
        : `Previous reviewer ${linkOf(skipped.threadId)} was not reused: ${skipped.why}; started a new one.`,
  } as Verdict;
});

export type PlanReuse =
  | { readonly _tag: "Reuse"; readonly threadId: string }
  | { readonly _tag: "Fresh"; readonly note: string | null };

/** What the relaunch asks of its reviewer; a field left out is not checked. */
export interface PlanReuseWants {
  readonly roleSlug?: string | undefined;
  readonly subject?: string | undefined;
  readonly excludeModels?: ReadonlyArray<string> | undefined;
  readonly isolation?: "shared" | "worktree" | undefined;
  readonly workspace?: string | null | undefined;
  readonly runtimeMode?: string | undefined;
  readonly interactionMode?: string | undefined;
}

const planReuseMismatch = Effect.fn("OrchReview.planReuseMismatch")(function* (
  found: Extract<Assessment, { reusable: true }>,
  rootThreadId: string,
  wants: PlanReuseWants,
) {
  const { member } = found;
  if (found.state === "running" || found.state === "waiting") return "it is still active";
  if (!found.originalSettled) return "its previous result has not reached the parent yet";
  if (wants.roleSlug !== undefined && member.roleSlug !== wants.roleSlug) {
    return `it ran as role ${member.roleSlug ?? "none"}, not ${wants.roleSlug}`;
  }
  if (
    wants.subject !== undefined &&
    member.reviewSubject !== null &&
    member.reviewSubject !== wants.subject
  ) {
    return "it reviews a different subject";
  }
  if (
    wants.excludeModels !== undefined &&
    wants.excludeModels.length > 0 &&
    excludesTarget(
      wants.excludeModels,
      { instanceId: found.model.instanceId, model: found.model.model },
      providerSnapshot(found.model.instanceId),
    )
  ) {
    return `its model ${found.model.instanceId}/${found.model.model} is excluded by excludeModels`;
  }
  if (wants.runtimeMode !== undefined && found.runtimeMode !== wants.runtimeMode) {
    return `it runs in ${found.runtimeMode} mode, not ${wants.runtimeMode}`;
  }
  if (
    wants.interactionMode !== undefined &&
    wants.interactionMode !== "inherit" &&
    found.interactionMode !== wants.interactionMode
  ) {
    return `it runs in ${found.interactionMode} interaction mode, not ${wants.interactionMode}`;
  }
  return yield* checkoutMismatch(
    found.worktreePath,
    rootThreadId,
    wants.isolation,
    wants.workspace,
  );
});

const sameCheckout = Effect.fn("OrchReview.sameCheckout")(function* (
  left: string | null,
  right: string | null,
) {
  if (left === null || right === null) return left === right;
  if (left === right) return true;
  const fs = yield* Effect.serviceOption(FileSystem.FileSystem);
  if (Option.isNone(fs)) return false;
  const real = (path: string) => fs.value.realPath(path).pipe(Effect.orElseSucceed(() => path));
  return (yield* real(left)) === (yield* real(right));
});

const checkoutMismatch = Effect.fn("OrchReview.checkoutMismatch")(function* (
  worktreePath: string | null,
  rootThreadId: string,
  isolation: "shared" | "worktree" | undefined,
  workspace?: string | null | undefined,
) {
  if (workspace != null) {
    return (yield* sameCheckout(worktreePath, workspace))
      ? null
      : "it works in a different checkout than the plan workspace";
  }
  if (isolation === undefined) return null;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const parent = yield* threads
    .getThreadShell(ThreadId.make(rootThreadId))
    .pipe(Effect.orElseSucceed(() => null));
  const same = yield* sameCheckout(worktreePath, parent?.worktreePath ?? null);
  if (isolation === "worktree") {
    return worktreePath === null || same
      ? "it works in a shared checkout, not an isolated worktree"
      : null;
  }
  return same ? null : "it works in a different checkout than the root's";
});

/** Why a reviewer thread cannot take a node that runs on `isolation`'s checkout, or null when it can. */
export const reviewerCheckoutMismatch = Effect.fn("OrchReview.reviewerCheckoutMismatch")(
  function* (input: {
    readonly rootThreadId: string;
    readonly threadId: string;
    readonly isolation: "shared" | "worktree" | undefined;
    readonly workspace?: string | null | undefined;
  }) {
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const shell = yield* threads
      .getThreadShell(ThreadId.make(input.threadId))
      .pipe(Effect.orElseSucceed(() => null));
    if (shell === null || shell === undefined || shell.deletedAt != null) {
      return "its thread was deleted";
    }
    return yield* checkoutMismatch(
      shell.worktreePath,
      input.rootThreadId,
      input.isolation,
      input.workspace,
    );
  },
);

/** Whether an explicitly supplied `reviewerThreadId` can be adopted for a plan review node. */
export const assessExplicitPlanReviewer = Effect.fn("OrchReview.explicitPlanReviewer")(
  function* (input: {
    readonly rootThreadId: string;
    readonly threadId: string;
    readonly isolation: "shared" | "worktree" | undefined;
    readonly workspace?: string | null | undefined;
  }) {
    const found = yield* assessReviewer(input.threadId, input.rootThreadId);
    if (!found.reusable) {
      return `reviewerThreadId ${input.threadId} is not a live reviewer in this tree (${found.why}).`;
    }
    const roleSlug = found.member.roleSlug;
    const adoptableRole =
      roleSlug === null ||
      roleSlug === "reviewer" ||
      roleSlug === "spec-reviewer" ||
      roleSlug === "review" ||
      isReviewRole(roleSlug);
    if (!adoptableRole) {
      return `reviewerThreadId ${input.threadId} is not a live reviewer in this tree (it ran as role ${roleSlug}).`;
    }
    if (found.state === "running" || found.state === "waiting") {
      return `reviewerThreadId ${input.threadId} is still active (${found.state}); wait for it to finish before adopting.`;
    }
    if (!found.originalSettled) {
      return `reviewerThreadId ${input.threadId} has not delivered its previous result yet; wait for it to settle before adopting.`;
    }
    const checkout = yield* checkoutMismatch(
      found.worktreePath,
      input.rootThreadId,
      input.isolation,
      input.workspace,
    );
    if (checkout !== null) {
      return `reviewerThreadId ${input.threadId} cannot be adopted because ${checkout}.`;
    }
    return null;
  },
);

/** Whether a relaunched `review` node can send its re-check to the reviewer it ran last. */
export const decidePlanReuse = Effect.fn("OrchReview.planReuse")(function* (
  input: {
    readonly rootThreadId: string;
    readonly lastThreadId: string | null;
  } & PlanReuseWants,
) {
  if (input.lastThreadId === null) return { _tag: "Fresh", note: null } as PlanReuse;
  const found = yield* assessReviewer(input.lastThreadId, input.rootThreadId);
  const why = found.reusable
    ? yield* planReuseMismatch(found, input.rootThreadId, input)
    : found.why;
  return why === null && found.reusable
    ? ({ _tag: "Reuse", threadId: found.threadId } as PlanReuse)
    : ({
        _tag: "Fresh",
        note: `Previous reviewer ${linkOf(found.threadId)} was not reused: ${why}; launched a new one.`,
      } as PlanReuse);
});

/** The first line of a cross-node reviewer message; the new node's brief follows it. */
export const planCrossNodeHeader = (input: {
  readonly planId: string;
  readonly nodeId: string;
  readonly slot: string | null;
  readonly fromNodeId: string | null;
}): string =>
  `[Plan ${input.planId} node ${input.nodeId}${
    input.slot === null ? "" : `, reviewer slot ${input.slot}`
  }${input.fromNodeId === null ? "" : `, continuing from node ${input.fromNodeId}`}]`;

/** The first line of a plan re-check message. */
export const planRecheckHeader = (input: {
  readonly planId: string;
  readonly nodeId: string;
  readonly round: number;
  readonly head: string | null;
  readonly previousHead: string | null;
}): string =>
  `[Plan ${input.planId} node ${input.nodeId}, re-check round ${input.round}]${
    input.head === null
      ? ""
      : ` Review head ${input.head}${
          input.previousHead === null ? "" : ` (previous ${input.previousHead})`
        }.`
  }`;
