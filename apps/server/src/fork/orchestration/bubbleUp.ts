import { ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { forkParked } from "../../serverActivation.ts";
import { attemptKeyOf } from "../workflows/names.ts";
import { WorkflowsJobStore } from "../workflows/store.ts";
import {
  armBubbleWake,
  markPending,
  pendingParents,
  queued,
  requestBubble,
  settlePending,
} from "./bubbleQueue.ts";
import { linkOf } from "./context.ts";
import { deliver } from "./outbox.ts";
import { OrchStore, type MemberRow, type OutboxRow } from "./store.ts";
import { isOpenTodo, type MovedTodo, type TodoRow } from "./todoStore.ts";
import { publishTodoChange, slugFromTitle, withJournal } from "./todos.ts";
import { TODO_OPEN_LIMIT } from "./wire.ts";

const TERMINAL: ReadonlySet<string> = new Set(["completed", "failed", "cancelled", "interrupted"]);
const RUN_SETTLED: ReadonlySet<string> = new Set([...TERMINAL, "rolled_back"]);
const UNSETTLED_RUNS = ["preparing", "queued", "starting", "running", "waiting"] as const;
const LIVE_RUN: ReadonlySet<string> = new Set(["preparing", "starting", "running", "waiting"]);
const ATTEMPT_ENDED: ReadonlySet<string> = new Set(["settled", "refused", "stopped"]);
const WAKE_PENDING: ReadonlySet<string> = new Set(["pending", "claimed"]);
const FRONTS_LIMIT = 50;
const TICK = Duration.seconds(60);
const RESEED_EVERY_TICKS = 10;
const ID_MAX = 48;
const RELOCK_ROUNDS = 4;

export const bubbledKey = (episode: string) => `bubbled:${episode}`;

export { requestBubble };

interface Episode {
  readonly key: string;
  readonly status: string;
  readonly summary: string | null;
  readonly wakePending: boolean;
}

interface ChildEpisode {
  readonly child: MemberRow;
  readonly episode: Episode;
  readonly at: number;
}

/** Every canonical terminal episode of this parent's children: app-owned task records and terminal script attempt rows, whatever the member row says. */
const episodesOf = Effect.fn("OrchBubble.episodes")(function* (
  parentThreadId: string,
  children: ReadonlyArray<MemberRow>,
) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const jobs = yield* Effect.serviceOption(WorkflowsJobStore);
  const found: Array<ChildEpisode> = [];
  let unresolved = false;
  const subagents = new Map(
    children.filter((row) => row.kind === "subagent").map((row) => [row.threadId, row]),
  );
  if (subagents.size > 0) {
    const records = yield* threads.getThreadRecords(ThreadId.make(parentThreadId), ["subagents"], {
      subagentChildThreadIds: [...subagents.keys()].map((id) => ThreadId.make(id)),
    });
    for (const record of records.subagents) {
      const child = record.childThreadId === null ? undefined : subagents.get(record.childThreadId);
      if (child === undefined || record.origin !== "app_owned") continue;
      if (!TERMINAL.has(record.status)) {
        unresolved = true;
        continue;
      }
      found.push({
        child,
        at: record.completedAt === null ? 0 : DateTime.toEpochMillis(record.completedAt),
        episode: {
          key: `${child.threadId}:${record.id}`,
          status: record.status,
          summary: record.result,
          wakePending: WAKE_PENDING.has(record.completionDelivery?.state ?? ""),
        },
      });
    }
  }
  for (const child of children) {
    if (child.kind !== "script_worker" || child.scriptRunId === null || child.callName === null)
      continue;
    if (Option.isNone(jobs)) {
      unresolved = true;
      continue;
    }
    const attempt = child.attempt ?? 0;
    const attempts = yield* jobs.value
      .attemptsOf(child.scriptRunId, child.callName)
      .pipe(Effect.orElseSucceed(() => null));
    if (attempts === null) {
      unresolved = true;
      continue;
    }
    const row = attempts.find((entry) => entry.attemptIndex === attempt);
    if (row === undefined || !ATTEMPT_ENDED.has(row.status)) {
      unresolved = true;
      continue;
    }
    found.push({
      child,
      at: Date.parse(child.endedAt ?? "") || 0,
      episode: {
        key: `${child.scriptRunId}:${attemptKeyOf(child.callName, attempt)}`,
        status: "ended",
        summary: null,
        wakePending: false,
      },
    });
  }
  return { episodes: found.toSorted((a, b) => a.at - b.at), unresolved };
});

/** No unsettled run (held queued runs included), no live app-owned task and no open script job on the child. */
const quiescent = Effect.fn("OrchBubble.quiescent")(function* (childThreadId: string) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const jobs = yield* Effect.serviceOption(WorkflowsJobStore);
  const id = ThreadId.make(childThreadId);
  const shell = yield* threads.getThreadShell(id);
  if (shell === null) return { quiet: true, shell: null };
  const records = yield* threads.getThreadRecords(id, ["runs", "subagents"], {
    runStatuses: UNSETTLED_RUNS,
    omitSettledSubagents: true,
  });
  if (records.runs.some((run) => !RUN_SETTLED.has(run.status))) return { quiet: false, shell };
  if (records.subagents.some((task) => task.origin === "app_owned" && !TERMINAL.has(task.status)))
    return { quiet: false, shell };
  if (Option.isSome(jobs)) {
    const open = yield* jobs.value
      .openJobsByCallerThread(childThreadId)
      .pipe(Effect.orElseSucceed(() => []));
    if (open.length > 0) return { quiet: false, shell };
  }
  return { quiet: true, shell };
});

/** Whether the child's final run left a non-empty assistant message. */
const finalRunSpoke = Effect.fn("OrchBubble.finalRunSpoke")(function* (childThreadId: string) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const id = ThreadId.make(childThreadId);
  const { runs } = yield* threads.getThreadRecords(id, ["runs"], { latestRunLimit: 1 });
  const last = runs.toSorted((a, b) => b.ordinal - a.ordinal)[0];
  if (last === undefined) return false;
  const { messages } = yield* threads.getThreadRecords(id, ["messages"], {
    messageRunIds: [last.id],
    messageRoles: ["assistant"],
  });
  return messages.some(
    (message) =>
      message.runId === last.id && message.role === "assistant" && message.text.trim() !== "",
  );
});

const fitId = (base: string, suffix = "") => {
  const head = base.slice(0, ID_MAX - suffix.length).replace(/-+$/g, "");
  return `${head === "" ? "todo" : head}${suffix}`;
};

/** Hands out parent ids against everything on the list plus every id this pass already took. */
const idAllocator = (taken: Set<string>, childSlug: string) => (id: string) => {
  const pick = (candidate: string) => {
    taken.add(candidate);
    return candidate;
  };
  if (!taken.has(id)) return pick(id);
  const base = fitId(`${childSlug}-${id}`);
  if (!taken.has(base)) return pick(base);
  for (let n = 2; ; n++) {
    const candidate = fitId(base, `-${n}`);
    if (!taken.has(candidate)) return pick(candidate);
  }
};

const newTodo = (
  threadId: string,
  id: string,
  title: string,
  ref: string | null,
  at: string,
  sortKey: number,
  origin: string,
  journal: string,
): TodoRow => ({
  threadId,
  id,
  title,
  status: "pending",
  frontState: null,
  why: null,
  unparkCondition: null,
  doneCondition: null,
  ref,
  ownerThreadId: null,
  originThreadId: origin,
  checklist: [],
  journal: withJournal([], at, "system", journal),
  sortKey,
  revision: 1,
  createdAt: at,
  updatedAt: at,
  closedAt: null,
  closedBy: null,
  closeReason: null,
  lastFrontState: null,
  handedUpFrom: null,
});

export interface BubbleResult {
  readonly episode: string;
  readonly moved: number;
  readonly stayed: number;
  readonly silentExit: boolean;
  readonly note: OutboxRow | null;
}

/** Moves one ended child's open work to its parent in one transaction under the parent lock. */
const processChild = Effect.fn("OrchBubble.child")(function* (
  parentThreadId: string,
  child: MemberRow,
  episode: Episode,
) {
  const store = yield* OrchStore;
  if ((yield* store.getMeta(bubbledKey(episode.key))) !== null) return null;
  const { quiet, shell } = yield* quiescent(child.threadId);
  if (!quiet) return null;
  // The child's own blocking question covers it; its todos wait with it until the question closes.
  if (yield* store.questions.hasOpenBlocking(child.threadId)) return null;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const parentShell = yield* threads.getThreadShell(ThreadId.make(parentThreadId));
  const parentIdle =
    parentShell !== null &&
    parentShell.activeRunId === null &&
    !LIVE_RUN.has(parentShell.activityRunStatus ?? "");
  const childLink = linkOf(child.threadId);
  const childSlug = slugFromTitle(shell?.title ?? "", "child")
    .slice(0, 20)
    .replace(/-+$/g, "");
  const reported =
    (episode.summary ?? "").trim() !== "" ||
    (yield* store.todos.openCounts(child.threadId)).open === 0 ||
    (shell !== null && (yield* finalRunSpoke(child.threadId)));
  const watched = (shell?.pullRequests ?? []).filter((pr) => pr.watch !== undefined);

  const childRows = Effect.gen(function* () {
    const open = (yield* store.todos.list(child.threadId)).filter(isOpenTodo);
    const unparks = yield* store.todos.pendingUnparks(child.threadId);
    const ids = [
      ...open.map((row) => row.id),
      ...unparks.flatMap((row) => (row.subjectId === null ? [] : [row.subjectId])),
    ];
    return { open, ids };
  });

  const handOff = (locked: ReadonlySet<string>) =>
    store.withThreadLock(
      parentThreadId,
      store.transaction(
        Effect.gen(function* () {
          if ((yield* store.getMeta(bubbledKey(episode.key))) !== null) return null;
          const { open, ids } = yield* childRows;
          const unlocked = ids.filter((id) => !locked.has(id));
          if (unlocked.length > 0) return { _tag: "Relock" as const, ids: unlocked };
          const at = DateTime.formatIso(yield* DateTime.now);
          const n = open.length;
          const parentRows = yield* store.todos.list(parentThreadId, false);
          const parentOpen = parentRows.filter(isOpenTodo);
          const overflow =
            parentRows
              .filter(
                (row) =>
                  row.originThreadId === child.threadId && row.handedUpFrom === child.threadId,
              )
              .toSorted(
                (a, b) =>
                  Number(isOpenTodo(b)) - Number(isOpenTodo(a)) ||
                  b.updatedAt.localeCompare(a.updatedAt),
              )[0] ?? null;
          const overflowOpen = overflow !== null && isOpenTodo(overflow);
          const slots = TODO_OPEN_LIMIT - parentOpen.length;
          let frontSlots =
            FRONTS_LIMIT - parentOpen.filter((row) => row.frontState !== null).length;
          const fits = open.filter((row) => row.frontState === null || frontSlots-- > 0);
          const capacity =
            fits.length === n && n <= slots ? n : Math.max(0, slots - (overflowOpen ? 0 : 1));
          const movedRows = new Set(fits.slice(0, capacity));
          const stayed = open.filter((row) => !movedRows.has(row));
          const writeOverflow =
            stayed.length > 0 && (overflowOpen || parentOpen.length < TODO_OPEN_LIMIT - 1);
          const alloc = idAllocator(new Set(parentRows.map((row) => row.id)), childSlug);
          const overflowId =
            overflow?.id ?? (writeOverflow ? alloc(fitId(`handed-up-${childSlug}`)) : null);
          let openNow =
            parentOpen.length + movedRows.size + (writeOverflow && !overflowOpen ? 1 : 0);
          const line = `handed up from ${childLink}: child ended ${episode.status}`;
          const moved: Array<MovedTodo> = [];
          for (const row of movedRows) {
            yield* store.todos.abandonUnpark(child.threadId, row.id, "handed up to the parent");
            const id = alloc(row.id);
            const parentLink = linkOf(parentThreadId);
            // The tombstone keeps the source id's revision monotonic, so a later todo reusing the id never meets old owner revisions or unpark receipts.
            yield* store.todos.write({
              ...row,
              status: "dropped",
              frontState: null,
              lastFrontState: row.frontState ?? row.lastFrontState,
              ownerThreadId: null,
              closedAt: at,
              closedBy: "system",
              closeReason: "handed_up",
              handedUpFrom: null,
              revision: row.revision + 1,
              updatedAt: at,
              journal: withJournal(row.journal, at, "system", `handed up to ${parentLink}`),
            });
            const next: TodoRow = {
              ...row,
              threadId: parentThreadId,
              id,
              ownerThreadId: null,
              sortKey: yield* store.todos.nextSortKey(parentThreadId),
              revision: row.revision + 1,
              updatedAt: at,
              journal: withJournal(row.journal, at, "system", line),
              handedUpFrom: null,
            };
            yield* store.todos.write(next);
            moved.push({ threadId: parentThreadId, id, revision: next.revision });
          }
          for (const row of stayed) {
            yield* store.todos.write({
              ...row,
              handedUpFrom: parentThreadId,
              revision: row.revision + 1,
              updatedAt: at,
            });
          }
          if (writeOverflow && overflowId !== null) {
            const title = `${stayed.length} more open todos from ${childLink}`;
            yield* store.todos.write(
              overflow === null
                ? {
                    ...newTodo(
                      parentThreadId,
                      overflowId,
                      title,
                      childLink,
                      at,
                      yield* store.todos.nextSortKey(parentThreadId),
                      child.threadId,
                      line,
                    ),
                    handedUpFrom: child.threadId,
                  }
                : {
                    ...overflow,
                    title,
                    status: "pending",
                    closedAt: null,
                    closedBy: null,
                    closeReason: null,
                    revision: overflow.revision + 1,
                    updatedAt: at,
                    journal: withJournal(overflow.journal, at, "system", line),
                  },
            );
          }
          for (const row of yield* store.todos.openOwnedBy([child.threadId])) {
            if (row.threadId !== parentThreadId) continue;
            yield* store.todos.write({
              ...row,
              ownerThreadId: null,
              revision: row.revision + 1,
              updatedAt: at,
              journal: withJournal(
                row.journal,
                at,
                "system",
                `owner ${childLink} ended ${episode.status}`,
              ),
            });
          }
          const prTitles: Array<string> = [];
          for (const pr of watched) {
            const dedupe = `bubble:pr:${parentThreadId}:${pr.url}`;
            if ((yield* store.getMeta(dedupe)) !== null) continue;
            if (openNow >= TODO_OPEN_LIMIT) break;
            const id = alloc(`watch-pr-${pr.number}`);
            const title = `Watch PR #${pr.number} (was watched by ${childLink})`;
            yield* store.todos.write(
              newTodo(
                parentThreadId,
                id,
                title,
                pr.url,
                at,
                yield* store.todos.nextSortKey(parentThreadId),
                child.threadId,
                line,
              ),
            );
            yield* store.setMeta(dedupe, at);
            openNow += 1;
            prTitles.push(`PR #${pr.number}`);
          }
          const silentExit = !reported && n > 0;
          if (silentExit) {
            yield* store.todos.raiseFlag({
              threadId: child.threadId,
              kind: "silent_exit",
              episode: episode.key,
              detail: { count: n, parentThreadId, moved },
            });
          }
          let note: OutboxRow | null = null;
          if (parentIdle && !episode.wakePending && (n > 0 || prTitles.length > 0 || silentExit)) {
            note = yield* store.enqueueOutbox({
              commandId: `command:umcode-orch:bubble:${encodeURIComponent(episode.key)}`,
              messageId: `message:umcode-orch:bubble:${encodeURIComponent(episode.key)}`,
              threadId: parentThreadId,
              kind: "bubble_up",
              dedupeKey: `bubble:${episode.key}`,
              text: bubbleText({
                childLink,
                status: episode.status,
                moved: moved.length,
                stayed: stayed.length,
                total: n,
                prs: prTitles,
                silentExit,
              }),
              createdBy: "agent",
            });
            if (silentExit)
              yield* store.todos.markFlagNotified({
                threadId: child.threadId,
                kind: "silent_exit",
                episode: episode.key,
              });
          }
          yield* store.setMeta(bubbledKey(episode.key), at);
          if (moved.length > 0 || prTitles.length > 0 || writeOverflow)
            yield* store.todos.bump(parentThreadId);
          if (n > 0) yield* store.todos.bump(child.threadId);
          return {
            episode: episode.key,
            moved: moved.length,
            stayed: stayed.length,
            silentExit,
            note,
          } satisfies BubbleResult;
        }).pipe(Effect.provideService(OrchStore, store)),
      ),
    );

  let locked = new Set((yield* childRows).ids);
  let result: BubbleResult | null = null;
  for (let round = 0; result === null; round++) {
    if (round === RELOCK_ROUNDS) {
      yield* Effect.logWarning("Orchestration bubble-up deferred: child todos kept changing.", {
        childThreadId: child.threadId,
      });
      return null;
    }
    const outcome = yield* [...locked]
      .toSorted()
      .reduceRight(
        (acc, id) => store.withTodoLock(child.threadId, id, acc),
        handOff(new Set(locked)),
      );
    if (outcome === null) return null;
    if ("_tag" in outcome && outcome._tag === "Relock")
      locked = new Set([...locked, ...outcome.ids]);
    else result = outcome;
  }
  yield* publishTodoChange(store, parentThreadId).pipe(Effect.ignore);
  if (result.note !== null) yield* deliver(result.note).pipe(Effect.ignore);
  return result;
});

const bubbleText = (input: {
  readonly childLink: string;
  readonly status: string;
  readonly moved: number;
  readonly stayed: number;
  readonly total: number;
  readonly prs: ReadonlyArray<string>;
  readonly silentExit: boolean;
}): string =>
  [
    `[Umcode] ${input.childLink} ended ${input.status}.`,
    input.moved > 0 ? `${input.moved} open todos were handed up to your list (t3_todos list).` : "",
    input.stayed > 0
      ? `${input.stayed} more stay on its list because your list or fronts are full; close some and read them with t3_todos list threadId.`
      : "",
    input.prs.length > 0 ? `Watched PRs became todos: ${input.prs.join(", ")}.` : "",
    input.silentExit
      ? `Silent exit: ${input.childLink} ended without a summary while owning ${input.total} open todos (handed up to you).`
      : "",
  ]
    .filter((part) => part !== "")
    .join(" ");

const deferred = (childThreadId: string) => (error: { readonly message?: string }) =>
  Effect.logWarning("Orchestration bubble-up deferred.", {
    childThreadId,
    message: String(error.message ?? error),
  }).pipe(Effect.as(null));

interface TreePass {
  readonly results: Array<BubbleResult>;
  readonly pending: boolean;
}

/** Bottom-up: a child's own children hand up to it before its episode hands up here; `pending` means something below stayed back. */
const reconcileTree: (
  parentThreadId: string,
  visiting: ReadonlySet<string>,
) => Effect.Effect<TreePass, never, OrchStore | ThreadManagementService.ThreadManagementService> =
  Effect.fn("OrchBubble.reconcileTree")(function* (
    parentThreadId: string,
    visiting: ReadonlySet<string>,
  ) {
    const store = yield* OrchStore;
    const results: Array<BubbleResult> = [];
    const children = yield* store
      .membersByParent(parentThreadId)
      .pipe(Effect.catch(deferred(parentThreadId)));
    if (children === null) return { results, pending: true };
    const live = children.filter((row) => row.deletedAt === null);
    if (live.length === 0) return { results, pending: false };
    // Never pre-filter children by their member row: its task_id can lag a later task on a reused child.
    const discovered = yield* episodesOf(parentThreadId, live).pipe(
      Effect.catch(deferred(parentThreadId)),
    );
    const markers = yield* store
      .metaMany((discovered?.episodes ?? []).map(({ episode }) => bubbledKey(episode.key)))
      .pipe(Effect.catch(deferred(parentThreadId)));
    if (markers === null) return { results, pending: true };
    const below = new Set([...visiting, parentThreadId]);
    const descended = new Map<string, boolean>();
    const blocked = new Set<string>();
    for (const { child, episode } of discovered?.episodes ?? []) {
      if (blocked.has(child.threadId)) continue;
      if (markers.has(bubbledKey(episode.key))) continue;
      if (!descended.has(child.threadId)) {
        const pass = below.has(child.threadId)
          ? { pending: false }
          : yield* reconcileTree(child.threadId, below);
        descended.set(child.threadId, pass.pending);
      }
      const result = descended.get(child.threadId)
        ? null
        : yield* processChild(parentThreadId, child, episode).pipe(
            Effect.catch(deferred(child.threadId)),
          );
      if (result === null) blocked.add(child.threadId);
      else results.push(result);
    }
    return {
      results,
      pending: discovered === null || discovered.unresolved || blocked.size > 0,
    };
  });

/** Processes every canonical terminal episode of this parent's children that has not bubbled yet, oldest first, descendants first. A parent stays in the pending set only while its pass left work back. */
export const reconcile = Effect.fn("OrchBubble.reconcile")(function* (parentThreadId: string) {
  const mark = pendingParents.get(parentThreadId);
  const pass = yield* reconcileTree(parentThreadId, new Set());
  if (pass.pending) markPending(parentThreadId);
  else settlePending(parentThreadId, mark);
  return pass.results;
});

const drainQueued = Effect.gen(function* () {
  const parents = [...queued];
  queued.clear();
  for (const parent of parents) yield* reconcile(parent);
});

/** Reconciles queued parents as they arrive; a 60-second ticker re-queues only the pending ones, seeded from the store at boot and every 10 minutes. */
export const bubbleLayer = Layer.effectDiscard(
  forkParked(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      let ticks = 0;
      let seeded = false;
      const tick = Effect.gen(function* () {
        // The periodic re-seed backstops a missed requestBubble wake; settled parents drop out on their next pass.
        if (!seeded || ticks % RESEED_EVERY_TICKS === 0) {
          for (const parent of yield* store.bubbleCandidateParents()) markPending(parent);
          seeded = true;
        }
        for (const parent of pendingParents.keys()) requestBubble(parent);
      });
      yield* Effect.forkScoped(
        Effect.forever(
          Effect.sleep(TICK).pipe(
            Effect.andThen(Effect.sync(() => ticks++)),
            Effect.andThen(tick),
            Effect.ignore,
          ),
        ),
      );
      yield* tick.pipe(Effect.ignore);
      return yield* Effect.forever(
        Effect.gen(function* () {
          if (queued.size === 0) {
            yield* Effect.callback<void>((resume) => armBubbleWake(() => resume(Effect.void)));
          }
          yield* drainQueued;
        }),
      );
    }),
  ),
);
