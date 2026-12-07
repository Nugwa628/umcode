import { ThreadId, type OrchestrationV2ThreadShell } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { linkOf } from "./context.ts";
import { deliver } from "./outbox.ts";
import { OrchStore, type MemberRow, type ModeRow, type RoleRow } from "./store.ts";
import { publishTodoChange } from "./todos.ts";
import { workerOf } from "./watchdog.ts";

export const BLOAT_TOKENS = 250_000;
export const BLOAT_ITEMS = 150;
const CTX_PREFIX = "bloat_ctx:";

export const num = (value: unknown): number | undefined =>
  typeof value === "number" && Number.isFinite(value) ? value : undefined;

export const isLeafWorker = (
  member: MemberRow,
  mode: ModeRow,
  rolesBySlug: ReadonlyMap<string, RoleRow>,
): boolean => {
  if (member.kind === "script_worker") return true;
  if (member.depth >= mode.maxDepth) return true;
  const role = member.roleSlug === null ? undefined : rolesBySlug.get(member.roleSlug);
  return role === undefined ? !mode.unassignedCanDelegate : !role.canDelegate;
};

export const parseBloatSeq = (episode: string): number =>
  /^b\d+$/.test(episode) ? Number(episode.slice(1)) : 0;

export const bloatMetricText = (input: {
  readonly tokens: number | null;
  readonly items: number;
}): string =>
  [
    input.tokens === null ? null : `${Math.round(input.tokens / 1000)}k tokens`,
    `${input.items} items`,
  ]
    .filter((part) => part !== null)
    .join(" · ");

export const bloatNoteText = (input: {
  readonly link: string;
  readonly metric: string;
  readonly taskId: string | null;
  readonly worker: { readonly label: string; readonly scriptRunId: string } | null;
}): string => {
  if (input.worker !== null) {
    return `[Umcode watchdog] ${input.link} (worker ${input.worker.label} of script ${input.worker.scriptRunId}) is running heavy (${input.metric}). Inspect with t3_thread_read; stop the script with t3_workflow_script action=stop runId=${input.worker.scriptRunId} if it should not continue (this stops the whole script). No action is needed if this is expected.`;
  }
  const stop = input.taskId === null ? "" : ` with task_cancel ${input.taskId}`;
  return `[Umcode watchdog] ${input.link} is running heavy (${input.metric}) and is still working. Consider steering it to wrap up, splitting the remaining work into a new task, or stopping it${stop}. No action is needed if this is expected.`;
};

const BaselineSchema = Schema.Struct({
  context: Schema.String,
  runId: Schema.NullOr(Schema.String),
  baseItemCount: Schema.Number,
  baseTokens: Schema.NullOr(Schema.Number),
});
type Baseline = typeof BaselineSchema.Type;
const encodeBaseline = Schema.encodeSync(Schema.fromJsonString(BaselineSchema));

interface ParsedBaseline extends Baseline {
  readonly legacy?: boolean;
}

const parseCtx = (value: string | null): ParsedBaseline | null => {
  if (value === null) return null;
  try {
    const parsed: unknown = JSON.parse(value);
    if (typeof parsed !== "object" || parsed === null) return null;
    const { context, runId, baseItemCount, baseTokens } = parsed as Record<string, unknown>;
    const items = num(baseItemCount);
    const legacy = runId === undefined;
    const run = legacy || runId === null ? null : typeof runId === "string" ? runId : undefined;
    const tokens =
      baseTokens === undefined || baseTokens === null ? null : (num(baseTokens) ?? Number.NaN);
    return typeof context === "string" &&
      run !== undefined &&
      items !== undefined &&
      items >= 0 &&
      (tokens === null || (Number.isFinite(tokens) && tokens >= 0))
      ? {
          context,
          runId: run,
          baseItemCount: items,
          baseTokens: tokens,
          ...(legacy ? { legacy: true } : {}),
        }
      : null;
  } catch {
    return null;
  }
};

const sameBaseline = (a: ParsedBaseline, b: Baseline): boolean =>
  a.legacy !== true &&
  a.context === b.context &&
  a.runId === b.runId &&
  a.baseItemCount === b.baseItemCount &&
  a.baseTokens === b.baseTokens;

const latestTokenUsage = (
  turns: ReadonlyArray<{
    readonly tokenUsage?:
      | { readonly usedTokens: number; readonly updatedAt?: string | undefined }
      | null
      | undefined;
  }>,
): number | null => {
  let latest: number | null = null;
  let latestAt: string | null = null;
  for (const turn of turns) {
    const used = num(turn.tokenUsage?.usedTokens);
    if (used === undefined) continue;
    const updatedAt = turn.tokenUsage?.updatedAt;
    if (typeof updatedAt === "string") {
      if (latestAt === null || updatedAt >= latestAt) {
        latestAt = updatedAt;
        latest = used;
      }
    } else if (latestAt === null) {
      latest = used;
    }
  }
  return latest;
};

interface RunObservation {
  readonly context: string;
  readonly runId: string | null;
  readonly itemCount: number;
  readonly currentTokens: number | null;
  readonly hasPriorRuns: boolean;
  readonly exactBaseItemCount: number | null;
  readonly priorRunTokens: number | null;
}

const resolveBaseTokens = (
  prevTokens: number | null,
  obs: Pick<RunObservation, "currentTokens" | "hasPriorRuns" | "priorRunTokens">,
): number | null => {
  if (obs.priorRunTokens !== null) {
    return obs.currentTokens === null
      ? obs.priorRunTokens
      : Math.min(obs.priorRunTokens, obs.currentTokens);
  }
  if (prevTokens !== null) {
    return obs.currentTokens === null ? prevTokens : Math.min(prevTokens, obs.currentTokens);
  }
  if (obs.currentTokens === null) return null;
  return obs.hasPriorRuns ? obs.currentTokens : 0;
};

const nextBaseline = (
  prev: ParsedBaseline | null,
  obs: RunObservation,
): { readonly next: Baseline; readonly runChanged: boolean } => {
  const { context, runId, itemCount, currentTokens, hasPriorRuns, exactBaseItemCount } = obs;
  if (runId === null) {
    return {
      next: { context, runId: null, baseItemCount: itemCount, baseTokens: currentTokens },
      runChanged: false,
    };
  }
  if (prev === null) {
    // Fresh first run starts at 0 so a runaway is caught; resumed multi-round threads anchor to prior history.
    return {
      next: {
        context,
        runId,
        baseItemCount: exactBaseItemCount ?? (hasPriorRuns ? itemCount : 0),
        baseTokens: resolveBaseTokens(null, obs),
      },
      runChanged: false,
    };
  }
  const providerAttachedMidRun =
    prev.context === "none" && context !== "none" && prev.runId !== null && prev.runId === runId;
  if (prev.context !== context && !providerAttachedMidRun) {
    return {
      next: {
        context,
        runId,
        baseItemCount: exactBaseItemCount ?? itemCount,
        baseTokens: obs.priorRunTokens ?? currentTokens,
      },
      runChanged: true,
    };
  }
  if (prev.legacy === true) {
    return {
      next: {
        context,
        runId,
        baseItemCount: hasPriorRuns
          ? (exactBaseItemCount ?? itemCount)
          : Math.min(prev.baseItemCount, exactBaseItemCount ?? itemCount),
        baseTokens: resolveBaseTokens(null, obs),
      },
      runChanged: false,
    };
  }
  if (prev.runId === null) {
    return {
      next: {
        context,
        runId,
        baseItemCount: exactBaseItemCount ?? Math.min(prev.baseItemCount, itemCount),
        baseTokens: resolveBaseTokens(prev.baseTokens, obs),
      },
      runChanged: true,
    };
  }
  if (prev.runId !== runId) {
    return {
      next: {
        context,
        runId,
        baseItemCount: exactBaseItemCount ?? itemCount,
        baseTokens: obs.priorRunTokens ?? currentTokens,
      },
      runChanged: true,
    };
  }
  return {
    next: {
      context,
      runId,
      baseItemCount: Math.min(prev.baseItemCount, exactBaseItemCount ?? itemCount),
      // Once baseTokens is initialized for this run, only clamp downward (e.g. after compaction);
      // never let priorRunTokens pull it back up later in the same run.
      baseTokens:
        prev.baseTokens === null
          ? resolveBaseTokens(null, obs)
          : currentTokens === null
            ? prev.baseTokens
            : Math.min(prev.baseTokens, currentTokens),
    },
    runChanged: false,
  };
};

const inspectActiveRun = (
  shell: OrchestrationV2ThreadShell,
  records: {
    readonly runs?: ReadonlyArray<{
      readonly id: string;
      readonly ordinal: number;
      readonly activeAttemptId?: string | null | undefined;
    }>;
    readonly attempts?: ReadonlyArray<{
      readonly id: string;
      readonly runId: string;
    }>;
    readonly providerTurns?: ReadonlyArray<{
      readonly runAttemptId?: string | null | undefined;
      readonly tokenUsage?:
        | { readonly usedTokens: number; readonly updatedAt?: string | undefined }
        | null
        | undefined;
    }>;
    readonly turnItems?: ReadonlyArray<unknown>;
  },
) => {
  const runId = shell.activeRunId!;
  const runs = records.runs ?? [];
  const attempts = records.attempts ?? [];
  const providerTurns = shell.activeProviderThreadId === null ? [] : (records.providerTurns ?? []);
  const turnItems = records.turnItems ?? [];
  const activeRun = runs.find((run) => run.id === runId);
  const hasPriorRuns =
    runs.some((run) => run.id !== runId) ||
    (activeRun !== undefined && activeRun.ordinal > 1) ||
    attempts.some((attempt) => attempt.runId !== runId);

  const currentAttemptIds = new Set<string>();
  const priorAttemptIds = new Set<string>();
  for (const attempt of attempts) {
    if (attempt.runId === runId) currentAttemptIds.add(attempt.id);
    else priorAttemptIds.add(attempt.id);
  }
  if (typeof activeRun?.activeAttemptId === "string") {
    currentAttemptIds.add(activeRun.activeAttemptId);
  }

  const priorTurns = providerTurns.filter(
    (turn) =>
      typeof turn.runAttemptId === "string" &&
      (priorAttemptIds.has(turn.runAttemptId) ||
        (currentAttemptIds.size > 0 && !currentAttemptIds.has(turn.runAttemptId))),
  );
  const priorRunTokens = latestTokenUsage(priorTurns);
  const currentTokens = latestTokenUsage(providerTurns);
  const exactBaseItemCount =
    turnItems.length > 0 ? Math.max(0, shell.itemCount - turnItems.length) : null;

  return { currentTokens, hasPriorRuns, exactBaseItemCount, priorRunTokens };
};

export interface BloatResult {
  readonly raised: boolean;
  readonly keepContext: string | null;
  readonly deleted: boolean;
}

export const evaluateBloat = Effect.fn("OrchBloat.evaluate")(function* (member: MemberRow) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const id = member.threadId;
  const shell = yield* threads.getThreadShell(ThreadId.make(id));
  if (shell === null || shell.deletedAt !== null) {
    return { raised: false, keepContext: null, deleted: true } satisfies BloatResult;
  }
  const context = shell.activeProviderThreadId ?? "none";
  const key = `${CTX_PREFIX}${id}`;
  const itemCount = Math.max(0, shell.itemCount);

  if (shell.activeRunId === null) {
    const currentTokens =
      shell.activeProviderThreadId === null
        ? null
        : ((yield* threads.getThreadRecords(ThreadId.make(id), ["providerTurns"], {
            providerTurnThreadIds: [shell.activeProviderThreadId],
            latestProviderTurnUsageOnly: true,
          })).providerTurns[0]?.tokenUsage?.usedTokens ?? null);
    const changed = yield* store.transaction(
      Effect.gen(function* () {
        const prev = parseCtx(yield* store.getMeta(key));
        const { next } = nextBaseline(prev, {
          context,
          runId: null,
          itemCount,
          currentTokens,
          hasPriorRuns: false,
          exactBaseItemCount: null,
          priorRunTokens: null,
        });
        if (prev === null || !sameBaseline(prev, next)) {
          yield* store.setMeta(key, encodeBaseline(next));
        }
        const found = yield* store.todos.latestFlag(id, "worker_bloat");
        if (found === null || (found.clearedAt !== null && found.detail.recovered === true)) {
          return false;
        }
        if (found.detail.recovered !== true) {
          yield* store.todos.setFlagDetail(found, { ...found.detail, recovered: true });
        }
        const cleared =
          found.clearedAt === null
            ? yield* store.todos.clearFlags({
                threadId: id,
                kind: "worker_bloat",
                episode: found.episode,
              })
            : [];
        return cleared.length > 0;
      }),
    );
    if (changed) yield* publishTodoChange(store, id).pipe(Effect.ignore);
    return { raised: false, keepContext: context, deleted: false } satisfies BloatResult;
  }

  const saved = parseCtx(yield* store.getMeta(key));
  const runBoundaryChanged =
    saved === null ||
    saved.legacy === true ||
    saved.runId !== shell.activeRunId ||
    saved.context !== context;

  let inspected: {
    readonly currentTokens: number | null;
    readonly hasPriorRuns: boolean;
    readonly exactBaseItemCount: number | null;
    readonly priorRunTokens: number | null;
  };
  if (runBoundaryChanged) {
    const records = yield* threads.getThreadRecords(
      ThreadId.make(id),
      shell.activeProviderThreadId === null
        ? ["runs", "attempts", "turnItems"]
        : ["runs", "attempts", "providerTurns", "turnItems"],
      {
        latestRunLimit: 2,
        turnItemRunId: shell.activeRunId,
        ...(shell.activeProviderThreadId === null
          ? {}
          : { providerTurnThreadIds: [shell.activeProviderThreadId] }),
      },
    );
    inspected = inspectActiveRun(shell, records);
  } else {
    const currentTokens =
      shell.activeProviderThreadId === null
        ? null
        : ((yield* threads.getThreadRecords(ThreadId.make(id), ["providerTurns"], {
            providerTurnThreadIds: [shell.activeProviderThreadId],
            latestProviderTurnUsageOnly: true,
          })).providerTurns[0]?.tokenUsage?.usedTokens ?? null);
    if (
      saved.baseTokens === null &&
      currentTokens !== null &&
      shell.activeProviderThreadId !== null
    ) {
      // First token sample arrived after run start: inspect the run boundary once to anchor baseTokens.
      const records = yield* threads.getThreadRecords(
        ThreadId.make(id),
        ["runs", "attempts", "providerTurns", "turnItems"],
        {
          latestRunLimit: 2,
          turnItemRunId: shell.activeRunId,
          providerTurnThreadIds: [shell.activeProviderThreadId],
        },
      );
      inspected = inspectActiveRun(shell, records);
    } else {
      inspected = {
        currentTokens,
        hasPriorRuns: false,
        exactBaseItemCount: null,
        priorRunTokens: null,
      };
    }
  }
  const outcome = yield* store.transaction(
    Effect.gen(function* () {
      const prev = parseCtx(yield* store.getMeta(key));
      const { next, runChanged } = nextBaseline(prev, {
        context,
        runId: shell.activeRunId,
        itemCount,
        ...inspected,
      });
      if (prev === null || !sameBaseline(prev, next)) {
        yield* store.setMeta(key, encodeBaseline(next));
      }
      const tokens =
        inspected.currentTokens === null || next.baseTokens === null
          ? null
          : Math.max(0, inspected.currentTokens - next.baseTokens);
      const items = Math.max(0, itemCount - next.baseItemCount);
      const over = (tokens !== null && tokens >= BLOAT_TOKENS) || items >= BLOAT_ITEMS;
      const metric = bloatMetricText({ tokens, items });
      const found = yield* store.todos.latestFlag(id, "worker_bloat");
      const same = found !== null && found.detail.context === context ? found : null;
      const armed = same === null || same.detail.recovered === true || runChanged;
      if (over) {
        if (!armed) return { row: null, changed: false };
        const episode = `b${(found === null ? 0 : parseBloatSeq(found.episode)) + 1}`;
        const cleared = yield* store.todos.clearFlags({ threadId: id, kind: "worker_bloat" });
        const raised = yield* store.todos.raiseFlag({
          threadId: id,
          kind: "worker_bloat",
          episode,
          detail: {
            ...(tokens === null ? {} : { tokens: Math.round(tokens) }),
            items,
            context,
            message: metric,
          },
        });
        if (!raised) return { row: null, changed: cleared.length > 0 };
        const row = yield* store.enqueueOutbox({
          commandId: `command:umcode-orch:worker_bloat:${id}:${episode}`,
          messageId: `message:umcode-orch:worker_bloat:${id}:${episode}`,
          threadId: member.parentThreadId,
          kind: "worker_bloat",
          dedupeKey: `worker_bloat:${id}:${episode}`,
          text: bloatNoteText({
            link: linkOf(id),
            metric,
            taskId: member.taskId,
            worker: workerOf(member),
          }),
          createdBy: "agent",
        });
        yield* store.todos.markFlagNotified({ threadId: id, kind: "worker_bloat", episode });
        return { row, changed: true };
      }
      if (same === null || same.detail.recovered === true) return { row: null, changed: false };
      yield* store.todos.setFlagDetail(same, { ...same.detail, recovered: true });
      const cleared =
        same.clearedAt === null
          ? yield* store.todos.clearFlags({
              threadId: id,
              kind: "worker_bloat",
              episode: same.episode,
            })
          : [];
      return { row: null, changed: cleared.length > 0 };
    }),
  );
  if (outcome.changed) yield* publishTodoChange(store, id).pipe(Effect.ignore);
  if (outcome.row !== null) yield* deliver(outcome.row).pipe(Effect.ignore);
  return {
    raised: outcome.row !== null,
    keepContext: context,
    deleted: false,
  } satisfies BloatResult;
});

export const sweepBloat = Effect.fn("OrchBloat.sweep")(function* (
  keep: ReadonlyMap<string, string | null>,
  liveIds: ReadonlySet<string>,
) {
  const store = yield* OrchStore;
  for (const flag of yield* store.todos.openFlags(null)) {
    if (flag.kind !== "worker_bloat") continue;
    const kept = keep.get(flag.threadId);
    const stale =
      !keep.has(flag.threadId) || (typeof kept === "string" && kept !== flag.detail.context);
    if (!stale) continue;
    yield* store.transaction(
      Effect.gen(function* () {
        yield* store.todos.setFlagDetail(flag, { ...flag.detail, recovered: true });
        yield* store.todos.clearFlags({
          threadId: flag.threadId,
          kind: "worker_bloat",
          episode: flag.episode,
        });
      }),
    );
    yield* publishTodoChange(store, flag.threadId).pipe(Effect.ignore);
  }
  for (const { key } of yield* store.metaWithPrefix(CTX_PREFIX)) {
    if (!liveIds.has(key.slice(CTX_PREFIX.length))) yield* store.deleteMeta(key);
  }
});
