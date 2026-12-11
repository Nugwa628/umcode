import { NodeId, RunId, ThreadId, type OrchestrationV2TurnItemStatus } from "@t3tools/contracts";
import { isPullRequestWatchTask } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { forkParked } from "../../serverActivation.ts";
import { evaluateBloat, isLeafWorker, sweepBloat } from "./bloat.ts";
import { linkOf } from "./context.ts";
import { deliver } from "./outbox.ts";
import { providerSnapshot } from "./roles/cache.ts";
import { OrchStore, type MemberRow, type ModeRow, type OrchStoreError } from "./store.ts";
import type { TodoRow } from "./todoStore.ts";
import { publishTodoChange } from "./todos.ts";
import { readShellFactsMany, type NodeShellFacts } from "./treeCache.ts";

const TICK = Duration.seconds(60);
const ANTIGRAVITY_FLOOR_MS = 30 * 60_000;
const DEFAULT_QUIET_MS = 9 * 60_000;
const LIVE_TASK: ReadonlySet<string> = new Set(["pending", "running", "waiting"]);
const ACTIVE_ITEM: ReadonlySet<OrchestrationV2TurnItemStatus> =
  new Set<OrchestrationV2TurnItemStatus>(["pending", "running", "waiting"]);
const TERMINAL: ReadonlySet<string> = new Set(["completed", "failed", "cancelled", "interrupted"]);
const LIVE_WORK_PREFIX = "live_work:";
const LIVE_WORK_FLUSH = Duration.seconds(5);

const lastActivity = new Map<string, number>();
const quietThreads = new Set<string>();
const clears = new Set<string>();
const liveWorkDirty = new Set<string>();
const liveWorkWritten = new Map<string, string>();
// Threads whose last live-work refresh saw an active run; keeps an ended member with a live run in the quiet pass.
const liveRuns = new Set<string>();
let wakeClears: (() => void) | undefined;

/** The follower reports every member activity event here; cheap and synchronous. */
export const noteActivity = (threadId: string, atMs: number): void => {
  if (atMs > (lastActivity.get(threadId) ?? 0)) lastActivity.set(threadId, atMs);
  liveWorkDirty.add(threadId);
  if (quietThreads.has(threadId)) {
    quietThreads.delete(threadId);
    clears.add(threadId);
    wakeClears?.();
  }
};

/** Shell-only changes (provider threads, cancelled background work, PR links) that move live work without counting as activity. */
export const noteLiveWorkDirty = (threadId: string): void => {
  liveWorkDirty.add(threadId);
};

export const resetWatchdogForTests = (): void => {
  lastActivity.clear();
  quietThreads.clear();
  clears.clear();
  liveWorkDirty.clear();
  liveWorkWritten.clear();
  liveRuns.clear();
};

export interface QuietNoteInput {
  readonly childLink: string;
  readonly minutes: number;
  readonly bgUnknown: boolean;
  readonly taskId: string | null;
  readonly worker: { readonly label: string; readonly scriptRunId: string } | null;
}

/** The §3.9 texts; a script worker has no taskId, so its note names the script stop instead. */
export const quietNoteText = (input: QuietNoteInput): string => {
  const head =
    input.worker === null
      ? `[Umcode watchdog] ${input.childLink} has shown no activity for ${input.minutes} min`
      : `[Umcode watchdog] ${input.childLink} (worker ${input.worker.label} of script ${input.worker.scriptRunId}) has shown no activity for ${input.minutes} min`;
  const middle = input.bgUnknown
    ? ". Its provider does not report background commands, so a long build may still be running."
    : " and has no running background command, open question or child.";
  if (input.worker !== null) {
    return `${head}${middle} Inspect with t3_thread_read; stop the script with t3_workflow_script action=stop runId=${input.worker.scriptRunId} if it is stuck (this stops the whole script; there is no per-worker stop).`;
  }
  const stop = `task_cancel ${input.taskId ?? ""}`.trimEnd();
  return input.bgUnknown
    ? `${head}${middle} Inspect with t3_thread_read before you stop it with ${stop}.`
    : `${head}${middle} Inspect with t3_thread_read; stop with ${stop} if it is stuck.`;
};

const isAntigravity = (instanceId: string) =>
  providerSnapshot(instanceId)?.driver === "antigravity";

const workerOf = (member: MemberRow) =>
  member.kind === "script_worker" && member.scriptRunId !== null
    ? {
        label: `${member.callName ?? "call"}${(member.attempt ?? 0) > 0 ? ` (attempt ${member.attempt})` : ""}`,
        scriptRunId: member.scriptRunId,
      }
    : null;

/** Evaluates one member from its shell facts; raises the quiet flag and queues one note per episode. */
export const evaluateQuiet = Effect.fn("OrchWatchdog.evaluate")(function* (
  member: MemberRow,
  facts: NodeShellFacts | null,
  quietAfterMs: number,
  nowMs: number,
) {
  const known = lastActivity.get(member.threadId);
  if (known !== undefined && nowMs - known < quietAfterMs) return false;
  if (facts === null || facts.deleted) return false;
  const last = known ?? facts.updatedAtMs;
  if (known === undefined) lastActivity.set(member.threadId, last);
  const runId = facts.activeRunId;
  if (runId === null) return false;
  const bgUnknown = isAntigravity(facts.providerInstanceId);
  const threshold = bgUnknown ? Math.max(quietAfterMs, ANTIGRAVITY_FLOOR_MS) : quietAfterMs;
  if (nowMs - last < threshold) return false;
  if (
    facts.backgroundTasks.some(
      (task) => !isPullRequestWatchTask(task) && (task.awaited || task.runId === runId),
    )
  )
    return false;
  if (facts.pendingRequest !== null || facts.blockedOnThreadWait) return false;
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const records = yield* threads.getThreadRecords(
    ThreadId.make(member.threadId),
    ["runtimeRequests", "turnItems", "subagents"],
    {
      runtimeRequestStatuses: ["pending"],
      turnItemRunId: RunId.make(runId),
      omitSettledSubagents: true,
    },
  );
  if (records.runtimeRequests.length > 0) return false;
  if (
    records.turnItems.some(
      (item) => item.type === "command_execution" && ACTIVE_ITEM.has(item.status),
    )
  )
    return false;
  if (records.subagents.some((task) => task.origin === "app_owned" && !TERMINAL.has(task.status)))
    return false;
  const episode = String(Math.floor(last));
  const minutes = Math.floor((nowMs - last) / 60_000);
  const note = yield* store.transaction(
    Effect.gen(function* () {
      // Activity noted while the records read was in flight starts a new episode; nothing to report.
      if ((lastActivity.get(member.threadId) ?? last) > last) return null;
      quietThreads.add(member.threadId);
      const raised = yield* store.todos.raiseFlag({
        threadId: member.threadId,
        kind: "quiet",
        episode,
        detail: { minutes, ...(bgUnknown ? { bgUnknown: true } : {}) },
      });
      if (!raised) return null;
      const row = yield* store.enqueueOutbox({
        commandId: `command:umcode-orch:quiet:${member.threadId}:${episode}`,
        messageId: `message:umcode-orch:quiet:${member.threadId}:${episode}`,
        threadId: member.parentThreadId,
        kind: "quiet",
        dedupeKey: `quiet:${member.threadId}:${episode}`,
        text: quietNoteText({
          childLink: linkOf(member.threadId),
          minutes,
          bgUnknown,
          taskId: member.taskId,
          worker: workerOf(member),
        }),
        createdBy: "agent",
      });
      yield* store.todos.markFlagNotified({ threadId: member.threadId, kind: "quiet", episode });
      return row;
    }),
  );
  if (note === null) return false;
  yield* publishTodoChange(store, member.threadId).pipe(Effect.ignore);
  yield* deliver(note).pipe(Effect.ignore);
  return true;
});

const LiveWorkSchema = Schema.Struct({
  run: Schema.Boolean,
  tasks: Schema.Array(Schema.String),
  prs: Schema.Array(Schema.String),
});
type LiveWork = typeof LiveWorkSchema.Type;
const encodeLiveWork = Schema.encodeSync(Schema.fromJsonString(LiveWorkSchema));

const liveWorkOf = (facts: NodeShellFacts | null): LiveWork | null => {
  if (facts === null || facts.deleted) return null;
  const work: LiveWork = {
    run: facts.activeRunId !== null,
    tasks: facts.backgroundTasks.map((task) => task.identity).sort(),
    prs: facts.watchedPullRequests.map((pr) => pr.url).sort(),
  };
  return work.run || work.tasks.length > 0 || work.prs.length > 0 ? work : null;
};

/** Persists each thread's live run, background tasks and PR watches so the next boot can see what vanished. */
export const refreshLiveWork = Effect.fn("OrchWatchdog.refreshLiveWork")(function* (
  threadIds: Iterable<string>,
) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const ids = [...new Set(threadIds)];
  const shells = yield* readShellFactsMany(threads, ids);
  for (const threadId of ids) {
    const work = liveWorkOf(shells.get(threadId) ?? null);
    if (work?.run === true) liveRuns.add(threadId);
    else liveRuns.delete(threadId);
    const value = work === null ? null : encodeLiveWork(work);
    if ((liveWorkWritten.get(threadId) ?? null) === value) continue;
    if (value === null) yield* store.deleteMeta(`${LIVE_WORK_PREFIX}${threadId}`);
    else yield* store.setMeta(`${LIVE_WORK_PREFIX}${threadId}`, value);
    if (value === null) liveWorkWritten.delete(threadId);
    else liveWorkWritten.set(threadId, value);
  }
});

/** Unended members of enabled roots, plus ended ones whose thread still runs; history never enters. */
const quietCandidates = Effect.fn("OrchWatchdog.candidates")(function* (
  modeOf: (rootThreadId: string) => Effect.Effect<ModeRow | null, OrchStoreError>,
) {
  const store = yield* OrchStore;
  const candidates = [...(yield* store.liveCandidateMembersOfEnabledRoots())];
  const listed = new Set(candidates.map((member) => member.threadId));
  for (const threadId of liveRuns) {
    if (listed.has(threadId)) continue;
    const member = yield* store.getMember(threadId);
    if (member === null || member.deletedAt !== null) continue;
    const mode = yield* modeOf(member.rootThreadId);
    if (mode === null || !mode.enabled || mode.deletedAt !== null) continue;
    candidates.push(member);
  }
  return candidates;
});

export const quietPass = Effect.fn("OrchWatchdog.pass")(function* () {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
  const modes = new Map<string, ModeRow | null>();
  const modeOf = (rootThreadId: string) =>
    Effect.suspend(() => {
      const cached = modes.get(rootThreadId);
      if (cached !== undefined) return Effect.succeed(cached);
      return store
        .getMode(rootThreadId)
        .pipe(Effect.tap((mode) => Effect.sync(() => modes.set(rootThreadId, mode))));
    });
  const rolesBySlug = new Map((yield* store.listRoles()).map((role) => [role.slug, role] as const));
  const keep = new Map<string, string | null>();
  const liveIds = new Set<string>();
  const candidates = yield* quietCandidates(modeOf);
  const facts = yield* readShellFactsMany(
    threads,
    candidates.map((member) => member.threadId),
  );
  for (const member of candidates) {
    const mode = yield* modeOf(member.rootThreadId);
    const after = mode?.quietAfterMs ?? DEFAULT_QUIET_MS;
    yield* evaluateQuiet(member, facts.get(member.threadId) ?? null, after, nowMs).pipe(
      Effect.catch((error: { readonly message?: string }) =>
        Effect.logWarning("Orchestration watchdog skipped a member.", {
          threadId: member.threadId,
          message: String(error.message ?? error),
        }),
      ),
    );
    if (member.endedAt !== null) continue;
    liveIds.add(member.threadId);
    if (mode === null || !isLeafWorker(member, mode, rolesBySlug)) continue;
    keep.set(member.threadId, null);
    const result = yield* evaluateBloat(member).pipe(
      Effect.catch((error: { readonly message?: string }) =>
        Effect.logWarning("Orchestration bloat check skipped a member.", {
          threadId: member.threadId,
          message: String(error.message ?? error),
        }).pipe(Effect.as(undefined)),
      ),
    );
    if (result?.deleted === true) {
      keep.delete(member.threadId);
      liveIds.delete(member.threadId);
    } else if (result !== undefined) {
      keep.set(member.threadId, result.keepContext);
    }
  }
  yield* sweepBloat(keep, liveIds).pipe(
    Effect.catch((error: { readonly message?: string }) =>
      Effect.logWarning("Orchestration bloat sweep failed.", {
        message: String(error.message ?? error),
      }),
    ),
  );
  // Other members gain live work only through events, which the 5 s dirty flush already covers.
  const roots = (yield* store.listModes()).flatMap((mode) =>
    mode.enabled && mode.deletedAt === null ? [mode.threadId] : [],
  );
  yield* refreshLiveWork([...roots, ...facts.keys(), ...liveWorkWritten.keys()]);
});

const flushDirtyLiveWork = Effect.fn("OrchWatchdog.flushDirtyLiveWork")(function* () {
  if (liveWorkDirty.size === 0) return;
  const threadIds = [...liveWorkDirty];
  liveWorkDirty.clear();
  yield* refreshLiveWork(threadIds);
});

export const clearQuietFlags = Effect.fn("OrchWatchdog.clear")(function* (
  threadIds: ReadonlyArray<string>,
) {
  const store = yield* OrchStore;
  for (const threadId of threadIds) {
    const cleared = yield* store.todos.clearFlags({ threadId, kind: "quiet" });
    if (cleared.length > 0) yield* publishTodoChange(store, threadId).pipe(Effect.ignore);
  }
});

const PR_URL = /\/pull\/\d+/;

const parseLiveWork = (value: string): LiveWork | null => {
  try {
    const parsed = JSON.parse(value) as Partial<LiveWork>;
    return {
      run: parsed.run === true,
      tasks: Array.isArray(parsed.tasks) ? parsed.tasks.map(String) : [],
      prs: Array.isArray(parsed.prs) ? parsed.prs.map(String) : [],
    };
  } catch {
    return null;
  }
};

/** The background work or PR watch a thread held before the boot and does not hold now, or null. */
const vanishedWork = (before: LiveWork, now: LiveWork | null): string | null => {
  const tasks = new Set(now?.tasks ?? []);
  const prs = new Set(now?.prs ?? []);
  if (before.tasks.some((taskId) => !tasks.has(taskId))) return "background work";
  if (before.prs.some((url) => !prs.has(url))) return "a PR watch";
  return null;
};

/** Once per boot: open todos whose owner, background work, PR watch or running turn did not survive the restart get a needs_recheck flag. */
export const recheckScan = Effect.fn("OrchWatchdog.recheckScan")(function* (bootId: string) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const before = new Map<string, LiveWork>();
  for (const { key, value } of yield* store.metaWithPrefix(LIVE_WORK_PREFIX)) {
    const threadId = key.slice(LIVE_WORK_PREFIX.length);
    liveWorkWritten.set(threadId, value);
    const work = parseLiveWork(value);
    if (work !== null) before.set(threadId, work);
  }
  let raised = 0;
  const seen = new Set<string>();
  for (const mode of yield* store.listModes()) {
    if (!mode.enabled || mode.deletedAt !== null) continue;
    const members = yield* store.membersOfRoot(mode.threadId);
    const byThread = new Map(members.map((row) => [row.threadId, row] as const));
    const listIds = [mode.threadId, ...members.map((row) => row.threadId)];
    const watched = new Set<string>();
    const running = new Map<string, boolean>();
    const lost = new Map<string, string>();
    const lostRun = new Set<string>();
    const shells = yield* readShellFactsMany(threads, listIds);
    for (const threadId of listIds) {
      seen.add(threadId);
      const facts = shells.get(threadId) ?? null;
      const prior = before.get(threadId);
      const now = liveWorkOf(facts);
      const gone = prior === undefined ? null : vanishedWork(prior, now);
      if (gone !== null) lost.set(threadId, gone);
      if (prior?.run === true && now?.run !== true) lostRun.add(threadId);
      if (facts === null || facts.deleted) continue;
      for (const pr of facts.watchedPullRequests) watched.add(pr.url);
      running.set(
        threadId,
        facts.activeRunId !== null || facts.activeBackground > 0 || facts.activeSubagents > 0,
      );
    }
    const open = new Set(
      (yield* store.todos.openFlags(listIds)).flatMap((flag) =>
        flag.kind === "needs_recheck" && flag.detail.todoId !== undefined
          ? [`${flag.threadId}\u0000${flag.detail.todoId}`]
          : [],
      ),
    );
    const taskStatus = new Map<string, string>();
    const reasonOf = Effect.fn("OrchWatchdog.recheckReason")(function* (row: TodoRow) {
      if (row.ownerThreadId !== null) {
        const owner = byThread.get(row.ownerThreadId);
        if (owner === undefined || !running.has(row.ownerThreadId)) {
          return `its owner ${linkOf(row.ownerThreadId)} is gone`;
        }
        const ownerLost = lost.get(row.ownerThreadId);
        if (ownerLost !== undefined) {
          return `${ownerLost} on its owner ${linkOf(row.ownerThreadId)} did not survive the restart`;
        }
        if (lostRun.has(row.ownerThreadId)) {
          return `its owner ${linkOf(row.ownerThreadId)} was running before the restart and is not running now`;
        }
        if (owner.taskId !== null && running.get(row.ownerThreadId) === false) {
          if (!taskStatus.has(owner.taskId)) {
            const { subagents } = yield* threads
              .getThreadRecords(ThreadId.make(owner.parentThreadId), ["subagents"], {
                subagentIds: [NodeId.make(owner.taskId)],
              })
              .pipe(Effect.orElseSucceed(() => ({ subagents: [] })));
            taskStatus.set(owner.taskId, subagents[0]?.status ?? "");
          }
          if (LIVE_TASK.has(taskStatus.get(owner.taskId) ?? "")) {
            return `its owner ${linkOf(row.ownerThreadId)} was running before the restart and is not running now`;
          }
        }
      }
      const threadLost = lost.get(row.threadId);
      if (threadLost !== undefined)
        return `${threadLost} on its thread did not survive the restart`;
      if (
        row.ref !== null &&
        PR_URL.test(row.ref) &&
        row.title.startsWith("Watch PR #") &&
        !watched.has(row.ref)
      ) {
        return "its PR watch did not survive the restart";
      }
      return null;
    });
    const rows: Array<TodoRow> = [];
    for (const threadId of listIds) rows.push(...(yield* store.todos.list(threadId)));
    for (const row of rows) {
      if (open.has(`${row.threadId}\u0000${row.id}`)) continue;
      const reason = yield* reasonOf(row);
      if (reason === null) continue;
      const created = yield* store.todos.raiseFlag({
        threadId: row.threadId,
        kind: "needs_recheck",
        episode: `boot:${bootId}:${row.id}`,
        detail: { todoId: row.id, message: `Recheck "${row.title}": ${reason}.` },
      });
      if (created) {
        raised += 1;
        yield* publishTodoChange(store, row.threadId).pipe(Effect.ignore);
      }
    }
  }
  for (const threadId of before.keys()) {
    if (seen.has(threadId)) continue;
    yield* store.deleteMeta(`${LIVE_WORK_PREFIX}${threadId}`);
    liveWorkWritten.delete(threadId);
  }
  yield* refreshLiveWork(seen);
  return raised;
});

/** The restart scan once, the quiet ticker every minute, and activity-driven clears as they come. */
export const watchdogLayer = Layer.effectDiscard(
  forkParked(
    Effect.gen(function* () {
      const bootId = String(DateTime.toEpochMillis(yield* DateTime.now));
      yield* recheckScan(bootId).pipe(
        Effect.catch((error: { readonly message?: string }) =>
          Effect.logWarning("The needs-recheck scan failed.", {
            message: String(error.message ?? error),
          }),
        ),
      );
      yield* Effect.forkScoped(
        Effect.forever(Effect.sleep(TICK).pipe(Effect.andThen(quietPass()), Effect.ignore)),
      );
      yield* Effect.forkScoped(
        Effect.forever(
          Effect.sleep(LIVE_WORK_FLUSH).pipe(Effect.andThen(flushDirtyLiveWork()), Effect.ignore),
        ),
      );
      return yield* Effect.forever(
        Effect.gen(function* () {
          if (clears.size === 0) {
            yield* Effect.callback<void>((resume) => {
              wakeClears = () => {
                wakeClears = undefined;
                resume(Effect.void);
              };
              if (clears.size > 0) wakeClears();
            });
          }
          const threadIds = [...clears];
          clears.clear();
          yield* clearQuietFlags(threadIds).pipe(Effect.ignore);
        }),
      );
    }),
  ),
);
