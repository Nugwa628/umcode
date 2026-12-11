import {
  ThreadId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import { backgroundWorkIdentity } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";

import type * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";

export interface UnitCount {
  readonly done: number;
  readonly total: number;
}

export interface NativeProgressEntry extends UnitCount {
  readonly runOwned?: boolean;
  readonly owningRunStatus?: OrchestrationV2Run["status"] | null;
  readonly owningRunCompletedAtMs?: number | null;
}

export interface TodoUnits {
  readonly threadId: string;
  readonly done: number;
  readonly total: number;
  readonly hasDelegated?: boolean;
  readonly latestUpdatedAt?: string | null;
}

/** One cold read per key; `null` tells joiners the leader failed and they must read themselves. */
export interface Flight<V> {
  invalidated: boolean;
  readonly done: Deferred.Deferred<{ readonly value: V } | null>;
}

export interface ThreadCache<V> {
  readonly get: <E, R>(
    key: string,
    read: Effect.Effect<V, E, R>,
    keep: (value: V) => boolean,
  ) => Effect.Effect<V, E, R>;
  readonly peek: (key: string) => { readonly value: V } | undefined;
  readonly flight: (key: string) => Flight<V> | undefined;
  readonly lead: (key: string) => Flight<V>;
  readonly settle: (
    key: string,
    flight: Flight<V>,
    result: { readonly value: V } | null,
    keep: (value: V) => boolean,
  ) => void;
  readonly invalidate: (key: string) => void;
  /** Rewrites a cached entry in place; a read in flight may predate the change, so it is not cached. */
  readonly patch: (key: string, update: (value: V) => V) => void;
  readonly clear: () => void;
  readonly retained: () => { readonly entries: number; readonly inFlight: number };
}

export const makeThreadCache = <V>(maxEntries = 4096): ThreadCache<V> => {
  const entries = new Map<string, V>();
  const inFlight = new Map<string, Flight<V>>();

  const setLru = (key: string, value: V): void => {
    if (maxEntries <= 0) return;
    if (entries.has(key)) {
      entries.delete(key);
    } else if (entries.size >= maxEntries) {
      const oldest = entries.keys().next().value;
      if (oldest !== undefined) entries.delete(oldest);
    }
    entries.set(key, value);
  };

  const peek = (key: string) => {
    if (!entries.has(key)) return undefined;
    const value = entries.get(key) as V;
    entries.delete(key);
    entries.set(key, value);
    return { value };
  };

  const lead = (key: string): Flight<V> => {
    const flight: Flight<V> = { invalidated: false, done: Deferred.makeUnsafe() };
    inFlight.set(key, flight);
    return flight;
  };

  const settle: ThreadCache<V>["settle"] = (key, flight, result, keep) => {
    if (Deferred.isDoneUnsafe(flight.done)) return;
    if (result !== null && !flight.invalidated && keep(result.value)) setLru(key, result.value);
    Deferred.doneUnsafe(flight.done, Exit.succeed(result));
    if (inFlight.get(key) === flight) inFlight.delete(key);
  };

  const get: ThreadCache<V>["get"] = (key, read, keep) =>
    Effect.suspend(() => {
      const hit = peek(key);
      if (hit !== undefined) return Effect.succeed(hit.value);
      const joined = inFlight.get(key);
      if (joined !== undefined) {
        return Deferred.await(joined.done).pipe(
          Effect.flatMap((result) =>
            result === null ? get(key, read, keep) : Effect.succeed(result.value),
          ),
        );
      }
      const flight = lead(key);
      return read.pipe(
        Effect.tap((value) => Effect.sync(() => settle(key, flight, { value }, keep))),
        Effect.onExit(() => Effect.sync(() => settle(key, flight, null, keep))),
      );
    });

  const dropFlight = (key: string): void => {
    const flight = inFlight.get(key);
    if (flight !== undefined) {
      flight.invalidated = true;
      inFlight.delete(key);
    }
  };

  return {
    get,
    peek,
    flight: (key) => inFlight.get(key),
    lead,
    settle,
    invalidate: (key) => {
      dropFlight(key);
      entries.delete(key);
    },
    patch: (key, update) => {
      dropFlight(key);
      if (entries.has(key)) entries.set(key, update(entries.get(key) as V));
    },
    clear: () => {
      for (const flight of inFlight.values()) flight.invalidated = true;
      entries.clear();
      inFlight.clear();
    },
    retained: () => ({ entries: entries.size, inFlight: inFlight.size }),
  };
};

/** Cached hits, joined flights and one `fetch` for the rest; keys `fetch` omits come back `undefined` and are not cached. A joiner whose leader failed reads through `retry`. */
export const readManyCached = Effect.fn("OrchTreeCache.readMany")(function* <V, E, R, E2, R2>(
  cache: ThreadCache<V>,
  keys: Iterable<string>,
  fetch: (misses: ReadonlyArray<string>) => Effect.Effect<ReadonlyMap<string, V>, E, R>,
  keep: (value: V) => boolean,
  retry: (key: string) => Effect.Effect<V | undefined, E2, R2>,
) {
  const result = new Map<string, V | undefined>();
  const joins = new Map<string, Flight<V>>();
  const led = new Map<string, Flight<V>>();
  for (const key of keys) {
    if (result.has(key) || joins.has(key) || led.has(key)) continue;
    const hit = cache.peek(key);
    if (hit !== undefined) {
      result.set(key, hit.value);
      continue;
    }
    const joined = cache.flight(key);
    if (joined !== undefined) joins.set(key, joined);
    else led.set(key, cache.lead(key));
  }
  if (led.size > 0) {
    const fetched = yield* fetch([...led.keys()]).pipe(
      Effect.tap((values) =>
        Effect.sync(() => {
          for (const [key, flight] of led) {
            cache.settle(key, flight, values.has(key) ? { value: values.get(key)! } : null, keep);
          }
        }),
      ),
      Effect.onExit(() =>
        Effect.sync(() => {
          for (const [key, flight] of led) cache.settle(key, flight, null, keep);
        }),
      ),
    );
    for (const key of led.keys()) result.set(key, fetched.get(key));
  }
  for (const [key, flight] of joins) {
    const joined = yield* Deferred.await(flight.done);
    result.set(key, joined === null ? yield* retry(key) : joined.value);
  }
  return result;
});

export interface BackgroundTaskFact {
  readonly taskId: string;
  readonly kind: string;
  readonly title: string;
  readonly identity: string;
  readonly awaited: boolean;
  readonly runId: string | null;
}

export interface WatchedPullRequestFact {
  readonly url: string;
  readonly number: number;
}

export interface NodeShellFacts {
  readonly title: string;
  readonly providerInstanceId: string;
  readonly modelInstanceId: string;
  readonly model: string | null;
  readonly status: string;
  readonly activityRunStatus: string | null;
  readonly activityRunStartedAtMs: number | null;
  readonly activeRunId: string | null;
  readonly updatedAtMs: number;
  readonly blockedOnThreadWait: boolean;
  readonly deleted: boolean;
  readonly pendingRequestKind: "user_input" | "approval" | null;
  readonly pendingRequest: { readonly id: string; readonly kind: string } | null;
  /** Commands, monitors and background tasks only; agents are never background work. */
  readonly activeBackground: number;
  /** Running child agents, native or delegated; liveness only, never a `bg` count. */
  readonly activeSubagents: number;
  readonly backgroundTasks: ReadonlyArray<BackgroundTaskFact>;
  readonly watchedPullRequests: ReadonlyArray<WatchedPullRequestFact>;
}

const BACKGROUND_KINDS: ReadonlySet<string> = new Set(["command", "monitor", "background_task"]);
const NO_TASKS: ReadonlyArray<BackgroundTaskFact> = Object.freeze([]);
const NO_PRS: ReadonlyArray<WatchedPullRequestFact> = Object.freeze([]);

const backgroundTasksOf = (shell: OrchestrationV2ThreadShell) => {
  const tasks = (shell.pendingBackgroundTasks ?? []).filter((task) =>
    BACKGROUND_KINDS.has(task.kind),
  );
  return tasks.length === 0
    ? NO_TASKS
    : tasks.map((task): BackgroundTaskFact => ({
        taskId: task.taskId,
        kind: task.kind,
        title: task.description ?? task.command ?? task.kind,
        identity: backgroundWorkIdentity(task),
        awaited: task.awaited === true,
        runId: task.runId ?? null,
      }));
};

const watchedPullRequestsOf = (shell: OrchestrationV2ThreadShell) => {
  const prs = (shell.pullRequests ?? []).filter((pr) => pr.watch !== undefined);
  return prs.length === 0
    ? NO_PRS
    : prs.map((pr): WatchedPullRequestFact => ({ url: pr.url, number: pr.number }));
};

export const shellFactsOf = (shell: OrchestrationV2ThreadShell): NodeShellFacts => {
  const backgroundTasks = backgroundTasksOf(shell);
  return {
    title: shell.title,
    providerInstanceId: shell.providerInstanceId,
    modelInstanceId: shell.modelSelection.instanceId,
    model: shell.modelSelection.model ?? null,
    status: shell.status,
    activityRunStatus: shell.activityRunStatus ?? null,
    activityRunStartedAtMs:
      shell.activityRunStartedAt != null
        ? DateTime.toEpochMillis(shell.activityRunStartedAt)
        : null,
    activeRunId: shell.activeRunId,
    updatedAtMs: DateTime.toEpochMillis(shell.updatedAt),
    blockedOnThreadWait: shell.blockedOnThreadWait === true,
    deleted: shell.deletedAt !== null,
    pendingRequestKind:
      shell.pendingRuntimeRequest === null
        ? null
        : shell.pendingRuntimeRequest.kind === "user_input"
          ? "user_input"
          : "approval",
    pendingRequest:
      shell.pendingRuntimeRequest === null
        ? null
        : { id: shell.pendingRuntimeRequest.id, kind: shell.pendingRuntimeRequest.kind },
    activeBackground: backgroundTasks.length,
    activeSubagents: (shell.pendingBackgroundTasks ?? []).filter((task) => task.kind === "subagent")
      .length,
    backgroundTasks,
    watchedPullRequests: watchedPullRequestsOf(shell),
  };
};

export const shellFactsCache: ThreadCache<NodeShellFacts | null> = makeThreadCache(32_768);
export const nativeProgressCache: ThreadCache<NativeProgressEntry | null> = makeThreadCache();
export const subagentStatusCache: ThreadCache<string> = makeThreadCache(32_768);

export const subagentKey = (ownerThreadId: string, taskId: string) =>
  `${ownerThreadId}\u0000${taskId}`;

type Threads = ThreadManagementService.ThreadManagementService["Service"];

const keepFacts = (value: NodeShellFacts | null) => value !== null;
const SNAPSHOT_CHUNK = 250;

const readShellUncached = (threads: Threads, threadId: string) =>
  Effect.suspend(() => threads.getThreadShell(ThreadId.make(threadId))).pipe(
    Effect.map((shell) => (shell === null ? null : shellFactsOf(shell))),
    Effect.orElseSucceed(() => null),
  );

/** One thread's card facts; `null` when the thread is gone or unreadable (never cached). */
export const readShellFacts = (threads: Threads, threadId: string) =>
  shellFactsCache.get(threadId, readShellUncached(threads, threadId), keepFacts);

const readShellChunk = (threads: Threads, chunk: ReadonlyArray<string>) =>
  threads.getShellSnapshot({ threadIds: chunk.map((id) => ThreadId.make(id)) }).pipe(
    Effect.map((snapshot) => {
      const facts = new Map<string, NodeShellFacts | null>();
      for (const shell of [...snapshot.threads, ...snapshot.archivedThreads]) {
        facts.set(shell.id, shellFactsOf(shell));
      }
      return facts as ReadonlyMap<string, NodeShellFacts | null>;
    }),
    Effect.catchCauseIf(
      (cause) => !Cause.hasInterruptsOnly(cause),
      () =>
        Effect.forEach(
          chunk,
          (id) => Effect.map(readShellUncached(threads, id), (facts) => [id, facts] as const),
          { concurrency: 8 },
        ).pipe(Effect.map((pairs) => new Map(pairs) as ReadonlyMap<string, NodeShellFacts | null>)),
    ),
  );

/** Many threads' card facts: hits from the cache, the misses in batched snapshot reads. */
export const readShellFactsMany = Effect.fn("OrchTreeCache.readShellFactsMany")(function* (
  threads: Threads,
  threadIds: Iterable<string>,
) {
  if (typeof threads.getShellSnapshot !== "function") {
    const ids = [...new Set(threadIds)];
    const facts = yield* Effect.forEach(ids, (id) => readShellFacts(threads, id), {
      concurrency: 8,
    });
    return new Map(ids.map((id, index) => [id, facts[index] ?? null] as const));
  }
  const read = yield* readManyCached(
    shellFactsCache,
    threadIds,
    (misses) => {
      const chunks: Array<ReadonlyArray<string>> = [];
      for (let start = 0; start < misses.length; start += SNAPSHOT_CHUNK) {
        chunks.push(misses.slice(start, start + SNAPSHOT_CHUNK));
      }
      return Effect.forEach(chunks, (chunk) => readShellChunk(threads, chunk), {
        concurrency: 2,
      }).pipe(Effect.map((maps) => new Map(maps.flatMap((map) => [...map]))));
    },
    keepFacts,
    (id) => readShellFacts(threads, id),
  );
  const facts = new Map<string, NodeShellFacts | null>();
  for (const [id, value] of read) facts.set(id, value ?? null);
  return facts as ReadonlyMap<string, NodeShellFacts | null>;
});

const FACT_EVENTS: ReadonlySet<string> = new Set([
  "run.created",
  "run.updated",
  "run.background-work-cancelled",
  "run.output-submitted",
  "runtime-request.updated",
  "provider-thread.updated",
  // Completion delivery state feeds pending background work.
  "subagent.updated",
  // The session error feeds the usage-limit status override.
  "provider-session.attached",
  "provider-session.updated",
  "provider-session.detached",
]);
// Items that feed pending background work, the thread-wait block, the pending request or the status override.
const FACT_ITEMS: ReadonlySet<string> = new Set([
  "command_execution",
  "dynamic_tool",
  "subagent",
  "file_change",
  "file_search",
  "web_search",
  "compaction",
  "user_input_request",
  "approval_request",
  "secret_request",
  "link_request",
  "error",
]);

/** Whether an event can change a fact other than `updatedAtMs`; every `thread.*` event replaces the thread row. */
const changesFacts = (event: OrchestrationV2DomainEvent): boolean =>
  event.type.startsWith("thread.") ||
  FACT_EVENTS.has(event.type) ||
  (event.type === "turn-item.updated" && FACT_ITEMS.has(event.payload.type)) ||
  // A user reply retires a waiting link card.
  (event.type === "message.updated" &&
    event.payload.role === "user" &&
    event.payload.createdBy === "user");

/** Drops a thread's card facts on an event that changes them and otherwise only advances `updatedAtMs`, as the projection does; an input of the native-list choice also drops its native progress. */
export const noteTreeEvent = (event: OrchestrationV2DomainEvent): void => {
  if (changesFacts(event)) {
    shellFactsCache.invalidate(event.threadId);
  } else {
    const atMs = DateTime.toEpochMillis(event.occurredAt);
    shellFactsCache.patch(event.threadId, (facts) =>
      facts === null || facts.updatedAtMs >= atMs ? facts : { ...facts, updatedAtMs: atMs },
    );
  }
  if (event.type === "subagent.updated") {
    subagentStatusCache.invalidate(subagentKey(event.threadId, event.payload.id));
  }
  if (
    event.type === "plan.updated" ||
    event.type === "run.created" ||
    event.type === "run.updated" ||
    event.type === "thread.deleted" ||
    (event.type === "turn-item.updated" && event.payload.type === "todo_list")
  ) {
    nativeProgressCache.invalidate(event.threadId);
  }
};

export const resetTreeCache = (): void => {
  shellFactsCache.clear();
  nativeProgressCache.clear();
  subagentStatusCache.clear();
};

export const resetTreeCacheForTests = (): void => {
  resetTreeCache();
};

export const treeCacheRetainedForTests = () => ({
  shell: shellFactsCache.retained(),
  native: nativeProgressCache.retained(),
});
