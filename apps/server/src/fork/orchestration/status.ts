import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { WorkflowsJobStore } from "../workflows/store.ts";
import { requestBubble } from "./bubbleQueue.ts";
import { installStatusHook, linkOf, type ContextNote } from "./context.ts";
import { STATUS_NOTE_KEY, statusNote } from "./instructions.ts";
import { membershipOf, rootModeOf } from "./membershipCache.ts";
import { ForkOrchHub } from "./opsHub.ts";
import { renderPlanStatusLine } from "./planBrief.ts";
import { OrchStore } from "./store.ts";
import { isOpenTodo, type FlagRow, type TodoRow } from "./todoStore.ts";
import { openCountOf } from "./todos.ts";

const MAX_TITLES = 3;

const titles = (rows: ReadonlyArray<{ readonly title: string }>) => {
  const shown = rows.slice(0, MAX_TITLES).map((row) => `"${row.title.slice(0, 50)}"`);
  return rows.length > MAX_TITLES
    ? `${shown.join(", ")} +${rows.length - MAX_TITLES} more`
    : shown.join(", ");
};

const handedUpUntouched = (row: TodoRow) => {
  const last = row.journal.at(-1);
  return last !== undefined && last.by === "system" && last.text.startsWith("handed up from ");
};

const quietMinutes = (flag: FlagRow, nowMs: number) => {
  const since = Number(flag.episode);
  return Number.isFinite(since) ? Math.floor((nowMs - since) / 60_000) : (flag.detail.minutes ?? 0);
};

/** App-computed state for the root and leads: counts, holds, flags, handed-up work, paused scripts. */
export const statusNoteFor = Effect.fn("OrchStatus.note")(function* (threadId: string) {
  const membership = membershipOf(threadId);
  if (membership === undefined) return null;
  const mode = rootModeOf(membership.rootThreadId);
  if (mode === undefined) return null;
  const store = yield* OrchStore;
  const children = (yield* store.membersByParent(threadId)).filter((row) => row.deletedAt === null);
  if (membership.kind !== "root" && children.length === 0) return null;
  requestBubble(threadId);
  const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
  const rows = (yield* store.todos.list(threadId)).filter(isOpenTodo);
  const childIds = children.map((row) => row.threadId);
  const lines: Array<string> = [];
  const times: Array<string> = rows.map((row) => row.updatedAt);

  const silent = yield* store.todos.silentExitsFor(threadId);
  for (const flag of silent) {
    lines.push(
      `Silent exit: ${linkOf(flag.threadId)} ended without a summary while owning ${flag.detail.count ?? 0} open todos (handed up to you).`,
    );
    times.push(flag.raisedAt);
  }
  for (const flag of yield* store.todos.openFlags(childIds)) {
    if (flag.kind === "worker_bloat") {
      lines.push(`Bloated: ${linkOf(flag.threadId)} at ${flag.detail.message ?? "threshold"}.`);
      times.push(flag.raisedAt);
      continue;
    }
    if (flag.kind !== "quiet") continue;
    lines.push(
      `Quiet ${quietMinutes(flag, nowMs)}m: ${linkOf(flag.threadId)}${flag.detail.bgUnknown === true ? " (background unknown)" : ""}.`,
    );
    times.push(flag.raisedAt);
  }
  const recheckIds =
    membership.kind === "root"
      ? [threadId, ...(yield* store.membersOfRoot(threadId)).map((row) => row.threadId)]
      : [threadId];
  const recheck = (yield* store.todos.openFlags(recheckIds)).filter(
    (flag) => flag.kind === "needs_recheck",
  );
  if (recheck.length > 0) {
    lines.push(
      `Needs recheck after the server restart: ${recheck.length} todos (${recheck
        .slice(0, MAX_TITLES)
        .map((flag) => flag.detail.message ?? flag.detail.todoId ?? "")
        .join(" ")}). Check each and touch it with t3_todos.`,
    );
    for (const flag of recheck) times.push(flag.raisedAt);
  }
  const handed = rows.filter(handedUpUntouched);
  if (handed.length > 0)
    lines.push(`Handed up to you, not touched yet: ${handed.length} (${titles(handed)}).`);
  const stuck = (yield* store.todos.listForThreads(childIds, null, 1_000)).filter(
    (row) => isOpenTodo(row) && row.handedUpFrom === threadId,
  );
  const stuckBy = new Map<string, number>();
  for (const row of stuck) stuckBy.set(row.threadId, (stuckBy.get(row.threadId) ?? 0) + 1);
  for (const [childId, count] of stuckBy) {
    lines.push(
      `${count} open todos of ${linkOf(childId)} could not move up because your list is full.`,
    );
  }
  const jobs = yield* Effect.serviceOption(WorkflowsJobStore);
  if (Option.isSome(jobs)) {
    const paused = (yield* jobs.value
      .openJobsByCallerThread(threadId)
      .pipe(Effect.orElseSucceed(() => [])))
      .filter((job) => (job.pausedAt ?? null) !== null && job.runId !== null)
      .map((job) => job.runId);
    if (paused.length > 0) lines.push(`Paused scripts: ${paused.join(", ")}.`);
  }
  const planView = yield* store.plans
    .getPlanView(membership.rootThreadId)
    .pipe(Effect.orElseSucceed(() => null));
  if (planView !== null && planView.plan !== null) {
    lines.push(renderPlanStatusLine(planView.plan.title, planView.counts));
    times.push(planView.plan.updatedAt);
  }
  const hub = yield* ForkOrchHub;
  const holds = yield* hub.snapshot(threadId, ["holds"]).pipe(
    Effect.map((snapshot) => snapshot.sections.holds ?? null),
    Effect.orElseSucceed(() => null),
  );
  const counts = openCountOf(rows, { runningDelegates: 0, watchedPullRequests: 0 });
  const held = holds === null ? 0 : holds.running.length + holds.waiting.length;
  if (lines.length === 0 && counts.total === 0 && held === 0) return null;
  lines.unshift(
    `Open todos here: ${counts.total} (${counts.inProgress} in progress, ${counts.pending} pending, ${counts.parked} parked, ${counts.needsOwner} needs owner).${
      holds === null
        ? ""
        : ` Tree holds: ${holds.running.length} running, ${holds.waiting.length} waiting.`
    }`,
  );
  return {
    key: STATUS_NOTE_KEY,
    text: statusNote(lines),
    updatedAt: times.reduce((latest, at) => (at > latest ? at : latest), mode.enabledAt),
  } satisfies ContextNote;
});

/** Installs the status hook for `forkOrchestrationNotes`, with this layer's services captured. */
export const statusLayer = Layer.effectDiscard(
  Effect.gen(function* () {
    const context = yield* Effect.context<
      ForkOrchHub | OrchStore | ThreadManagementService.ThreadManagementService
    >();
    yield* Effect.acquireRelease(
      Effect.sync(() =>
        installStatusHook((threadId) =>
          statusNoteFor(threadId).pipe(
            Effect.provideContext(context),
            Effect.catchCause((cause) =>
              Effect.logWarning("Orchestration status note failed; sending none.", { cause }).pipe(
                Effect.as(null),
              ),
            ),
          ),
        ),
      ),
      () => Effect.sync(() => installStatusHook(undefined)),
    );
  }),
);
