import {
  ThreadId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderTurn,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schedule from "effect/Schedule";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import { turnUsage } from "../../workflows/driver.ts";
import * as Bus from "../bus.ts";
import { canonicalModel } from "../roles/modelMatch.ts";
import { providerSnapshot } from "../roles/cache.ts";
import { OrchStore, type MemberRow } from "../store.ts";
import { makeThreadCache, readShellFacts, type ThreadCache } from "../treeCache.ts";
import type { TreeBurn } from "../wire.ts";

const PUBLISH_EVERY = Duration.seconds(5);

interface ModelShare {
  readonly providerInstanceId: string | null;
  readonly model: string | null;
  tokens: number;
  unknown: boolean;
}

export interface ThreadBurn {
  readonly tokens: number;
  readonly unknown: boolean;
  readonly byModel: ReadonlyArray<ModelShare>;
}

type BurnTurn = Pick<
  OrchestrationV2ProviderTurn,
  "id" | "runAttemptId" | "model" | "status" | "promptDropped" | "tokenUsage" | "turnTokenUsage"
>;

type Selection = { readonly instanceId: string; readonly model: string | null };

interface BurnRecords {
  readonly providerTurns: ReadonlyArray<BurnTurn>;
  readonly attempts: ReadonlyArray<{ readonly id: string; readonly runId: string }>;
  readonly runs: ReadonlyArray<{ readonly id: string; readonly modelSelection: Selection }>;
}

/** A thread's records keyed for in-place event updates, plus the burn they add up to. */
interface BurnEntry {
  readonly turns: Map<string, BurnTurn>;
  readonly attemptToRun: Map<string, string>;
  readonly runSelection: Map<string, Selection>;
  readonly fallback: Selection | null;
  summary: ThreadBurn;
}

const shareKey = (instance: string | null, model: string | null) =>
  `${instance ?? ""}\u0000${model ?? ""}`;

const canonical = (instance: string | null, model: string | null): string | null => {
  if (instance === null || model === null) return model;
  const provider = providerSnapshot(instance);
  return provider === undefined ? model : canonicalModel(provider, model);
};

const summarize = (entry: Omit<BurnEntry, "summary">): ThreadBurn => {
  const shares = new Map<string, ModelShare>();
  const add = (instance: string | null, model: string | null, tokens: number, unknown: boolean) => {
    const resolved = canonical(instance, model);
    const key = shareKey(instance, resolved);
    const share = shares.get(key) ?? {
      providerInstanceId: instance,
      model: resolved,
      tokens: 0,
      unknown: false,
    };
    share.tokens += tokens;
    share.unknown ||= unknown;
    shares.set(key, share);
  };
  let tokens = 0;
  let unknown = entry.turns.size === 0;
  for (const turn of entry.turns.values()) {
    const usage = turnUsage(turn);
    tokens += usage.tokens;
    unknown ||= usage.unknown;
    const runId =
      turn.runAttemptId === null ? undefined : entry.attemptToRun.get(turn.runAttemptId);
    const selection =
      (runId === undefined ? undefined : entry.runSelection.get(runId)) ?? entry.fallback;
    add(
      selection?.instanceId ?? null,
      turn.model ?? selection?.model ?? null,
      usage.tokens,
      usage.unknown,
    );
  }
  if (entry.turns.size === 0) {
    add(entry.fallback?.instanceId ?? null, entry.fallback?.model ?? null, 0, true);
  }
  for (const share of shares.values()) share.unknown ||= unknown;
  return { tokens, unknown, byModel: [...shares.values()] };
};

const entryOf = (records: BurnRecords, fallback: Selection | null): BurnEntry => {
  const turns = new Map<string, BurnTurn>();
  for (const turn of records.providerTurns) if (!turns.has(turn.id)) turns.set(turn.id, turn);
  const parts = {
    turns,
    attemptToRun: new Map(records.attempts.map((attempt) => [attempt.id, attempt.runId] as const)),
    runSelection: new Map(records.runs.map((run) => [run.id, run.modelSelection] as const)),
    fallback,
  };
  return { ...parts, summary: summarize(parts) };
};

/** One thread's turns attributed turn → attempt → run, falling back to the thread's own selection. */
export const threadBurnOf = (records: BurnRecords, fallback: Selection | null): ThreadBurn =>
  entryOf(records, fallback).summary;

// Per-thread entries, updated in place by the follower's events; the tree reads the same entries.
const cache: ThreadCache<BurnEntry | null> = makeThreadCache(32_768);
const keepEntry = (entry: BurnEntry | null) => entry !== null;
const dirtyRoots = new Set<string>();
const tokenMovedRoots = new Set<string>();

const markMoved = (rootThreadId: string | undefined) => {
  if (rootThreadId === undefined) return;
  dirtyRoots.add(rootThreadId);
  tokenMovedRoots.add(rootThreadId);
};

/** Drops a thread's entry (and stales its read in flight); its root's burn and tree republish within 5 s. */
export const invalidateThreadBurn = (threadId: string, rootThreadId: string | undefined): void => {
  cache.invalidate(threadId);
  markMoved(rootThreadId);
};

const sameSelection = (a: Selection | undefined, b: Selection) =>
  a !== undefined && a.instanceId === b.instanceId && a.model === b.model;

/** The follower's hook for every event: keeps cached entries current without a re-read when it can. */
export const noteBurnEvent = (
  event: OrchestrationV2DomainEvent,
  rootThreadId: string | undefined,
): void => {
  switch (event.type) {
    case "run.created":
    case "run.updated": {
      const entry = cache.peek(event.threadId)?.value;
      if (entry == null) return cache.invalidate(event.threadId);
      const selection = event.payload.modelSelection;
      if (sameSelection(entry.runSelection.get(event.payload.id), selection)) return;
      entry.runSelection.set(event.payload.id, {
        instanceId: selection.instanceId,
        model: selection.model,
      });
      entry.summary = summarize(entry);
      return;
    }
    case "run-attempt.created":
    case "run-attempt.updated": {
      const entry = cache.peek(event.threadId)?.value;
      if (entry == null) return cache.invalidate(event.threadId);
      if (entry.attemptToRun.get(event.payload.id) === event.payload.runId) return;
      entry.attemptToRun.set(event.payload.id, event.payload.runId);
      entry.summary = summarize(entry);
      return;
    }
    case "provider-turn.updated": {
      if (rootThreadId !== undefined) dirtyRoots.add(rootThreadId);
      const entry = cache.peek(event.threadId)?.value;
      const turn = event.payload;
      if (entry == null) {
        markMoved(rootThreadId);
        return cache.invalidate(event.threadId);
      }
      if (turn.runAttemptId !== null) {
        const runId = entry.attemptToRun.get(turn.runAttemptId);
        if (runId === undefined || !entry.runSelection.has(runId)) {
          markMoved(rootThreadId);
          return cache.invalidate(event.threadId);
        }
      }
      const before = entry.summary;
      entry.turns.set(turn.id, turn);
      entry.summary = summarize(entry);
      if (entry.summary.tokens !== before.tokens || entry.summary.unknown !== before.unknown) {
        markMoved(rootThreadId);
      }
      return;
    }
    case "thread.model-selection-updated":
    case "thread.provider-switched":
    case "thread.deleted":
      return cache.invalidate(event.threadId);
  }
};

/** Forgets every entry; the follower calls it when its stream restarts. */
export const resetBurnCache = (): void => {
  cache.clear();
};

export const resetBurnForTests = (): void => {
  cache.clear();
  dirtyRoots.clear();
  tokenMovedRoots.clear();
};

export const burnRetainedForTests = () => {
  const { entries, inFlight } = cache.retained();
  return { cache: entries, inFlight };
};

const UNREADABLE: ThreadBurn = { tokens: 0, unknown: true, byModel: [] };

const readThreadBurn = Effect.fn("OrchBurn.read")(function* (threadId: string) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const facts = yield* readShellFacts(threads, threadId);
  const records = yield* threads
    .getThreadRecords(ThreadId.make(threadId), ["providerTurns", "attempts", "runs"])
    .pipe(Effect.orElseSucceed(() => undefined));
  if (records === undefined) return null;
  return entryOf(
    {
      providerTurns: records.providerTurns ?? [],
      attempts: records.attempts ?? [],
      runs: records.runs ?? [],
    },
    facts === null ? null : { instanceId: facts.modelInstanceId, model: facts.model },
  );
});

const readMissedBurn = Effect.fn("OrchBurn.thread")(function* (threadId: string) {
  const entry = yield* cache.get(threadId, readThreadBurn(threadId), keepEntry);
  return entry === null ? UNREADABLE : entry.summary;
});

/** A hit returns without a span; only a miss or a joined read pays for `OrchBurn.thread`. */
export const threadBurn = (threadId: string) =>
  Effect.suspend(() => {
    const hit = cache.peek(threadId);
    return hit === undefined
      ? readMissedBurn(threadId)
      : Effect.succeed(hit.value === null ? UNREADABLE : hit.value.summary);
  });

interface RoleShare {
  readonly roleSlug: string | null;
  readonly isRoot: boolean;
  tokens: number;
  threads: number;
  unknown: boolean;
}

/** Every member of the root, ended and deleted ones too, counted once per thread. */
export const treeBurn = Effect.fn("OrchBurn.tree")(function* (rootThreadId: string) {
  const store = yield* OrchStore;
  const members = yield* store.membersOfRoot(rootThreadId, { includeDeleted: true });
  const byThread = new Map<string, MemberRow | null>([[rootThreadId, null]]);
  for (const row of members) if (!byThread.has(row.threadId)) byThread.set(row.threadId, row);
  const burns = yield* Effect.forEach(
    [...byThread.keys()],
    (threadId) => Effect.map(threadBurn(threadId), (burn) => [threadId, burn] as const),
    { concurrency: 8 },
  );
  const models = new Map<string, ModelShare & { threads: Set<string> }>();
  const roles = new Map<string, RoleShare>();
  const scripts = { tokens: 0, unknown: false, threads: 0 };
  let tokens = 0;
  let unknownThreads = 0;
  for (const [threadId, burn] of burns) {
    const row = byThread.get(threadId) ?? null;
    tokens += burn.tokens;
    if (burn.unknown) unknownThreads += 1;
    for (const share of burn.byModel) {
      const key = shareKey(share.providerInstanceId, share.model);
      const entry = models.get(key) ?? { ...share, tokens: 0, unknown: false, threads: new Set() };
      entry.tokens += share.tokens;
      entry.unknown ||= share.unknown;
      entry.threads.add(threadId);
      models.set(key, entry);
    }
    const isRoot = row === null;
    const roleSlug = row?.roleSlug ?? null;
    const roleKey = `${isRoot ? "root" : "member"}\u0000${roleSlug ?? ""}`;
    const role = roles.get(roleKey) ?? { roleSlug, isRoot, tokens: 0, threads: 0, unknown: false };
    role.tokens += burn.tokens;
    role.threads += 1;
    role.unknown ||= burn.unknown;
    roles.set(roleKey, role);
    if (row?.kind === "script_worker") {
      scripts.tokens += burn.tokens;
      scripts.threads += 1;
      scripts.unknown ||= burn.unknown;
    }
  }
  return {
    version: 1,
    computedAt: DateTime.formatIso(yield* DateTime.now),
    total: { tokens, unknownThreads, threads: burns.length },
    byModel: [...models.values()]
      .map((entry) => ({
        providerInstanceId: entry.providerInstanceId,
        driver:
          entry.providerInstanceId === null
            ? null
            : (providerSnapshot(entry.providerInstanceId)?.driver ?? null),
        model: entry.model,
        tokens: entry.tokens,
        threads: entry.threads.size,
        unknown: entry.unknown,
      }))
      .toSorted((a, b) => b.tokens - a.tokens),
    byRole: [...roles.values()].toSorted((a, b) => b.tokens - a.tokens),
    scripts,
  } satisfies TreeBurn;
});

/** Publishes `burn` for roots whose threads moved, and `tree` too where token totals moved. */
export const publishBurn = Effect.sync(() => {
  for (const rootThreadId of dirtyRoots) {
    Bus.publish({
      type: "ops",
      rootThreadId,
      sections: tokenMovedRoots.has(rootThreadId) ? ["burn", "tree"] : ["burn"],
    });
  }
  dirtyRoots.clear();
  tokenMovedRoots.clear();
});

/** Runs `publishBurn` at most every five seconds. */
export const burnLayer = Layer.effectDiscard(
  Effect.forkScoped(publishBurn.pipe(Effect.repeat(Schedule.spaced(PUBLISH_EVERY)))),
);
