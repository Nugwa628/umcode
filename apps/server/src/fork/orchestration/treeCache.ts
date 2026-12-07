import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";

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

export interface ThreadCache<V> {
  readonly get: <E, R>(
    key: string,
    read: Effect.Effect<V, E, R>,
    keep: (value: V) => boolean,
  ) => Effect.Effect<V, E, R>;
  readonly invalidate: (key: string) => void;
  readonly clear: () => void;
  readonly retained: () => { readonly entries: number; readonly inFlight: number };
}

export const makeThreadCache = <V>(maxEntries = 4096): ThreadCache<V> => {
  const entries = new Map<string, V>();
  const inFlight = new Map<string, Set<{ invalidated: boolean }>>();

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

  const beginRead = (key: string) =>
    Effect.sync(() => {
      const token = { invalidated: false };
      const tokens = inFlight.get(key) ?? new Set();
      tokens.add(token);
      inFlight.set(key, tokens);
      return token;
    });

  const endRead = (key: string, token: { invalidated: boolean }) =>
    Effect.sync(() => {
      const tokens = inFlight.get(key);
      if (tokens === undefined) return;
      tokens.delete(token);
      if (tokens.size === 0) inFlight.delete(key);
    });

  return {
    get: (key, read, keep) =>
      Effect.suspend(() => {
        if (entries.has(key)) {
          const value = entries.get(key) as V;
          entries.delete(key);
          entries.set(key, value);
          return Effect.succeed(value);
        }
        return Effect.acquireUseRelease(
          beginRead(key),
          (token) =>
            read.pipe(
              Effect.tap((value) =>
                Effect.sync(() => {
                  if (!token.invalidated && keep(value)) setLru(key, value);
                }),
              ),
            ),
          (token) => endRead(key, token),
        );
      }),
    invalidate: (key) => {
      for (const token of inFlight.get(key) ?? []) token.invalidated = true;
      entries.delete(key);
    },
    clear: () => {
      for (const tokens of inFlight.values()) {
        for (const token of tokens) token.invalidated = true;
      }
      entries.clear();
      inFlight.clear();
    },
    retained: () => {
      let count = 0;
      for (const tokens of inFlight.values()) count += tokens.size;
      return { entries: entries.size, inFlight: count };
    },
  };
};

export interface NodeShellFacts {
  readonly title: string;
  readonly providerInstanceId: string;
  readonly model: string | null;
  readonly status: string;
  readonly activityRunStatus: string | null;
  readonly pendingRequestKind: "user_input" | "approval" | null;
  readonly activeBackground: number;
}

export const shellFactsOf = (shell: OrchestrationV2ThreadShell): NodeShellFacts => ({
  title: shell.title,
  providerInstanceId: shell.providerInstanceId,
  model: shell.modelSelection.model ?? null,
  status: shell.status,
  activityRunStatus: shell.activityRunStatus ?? null,
  pendingRequestKind:
    shell.pendingRuntimeRequest === null
      ? null
      : shell.pendingRuntimeRequest.kind === "user_input"
        ? "user_input"
        : "approval",
  activeBackground: shell.pendingBackgroundTasks?.length ?? 0,
});

export const shellFactsCache: ThreadCache<NodeShellFacts | null> = makeThreadCache();
export const nativeProgressCache: ThreadCache<NativeProgressEntry | null> = makeThreadCache();

/** Every event drops its thread's card facts; an input of the native-list choice also drops its native progress. */
export const noteTreeEvent = (event: OrchestrationV2DomainEvent): void => {
  shellFactsCache.invalidate(event.threadId);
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
};

export const resetTreeCacheForTests = (): void => {
  resetTreeCache();
};

export const treeCacheRetainedForTests = () => ({
  shell: shellFactsCache.retained(),
  native: nativeProgressCache.retained(),
});
