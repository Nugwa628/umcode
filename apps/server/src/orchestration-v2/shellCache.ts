import type { ThreadId } from "@t3tools/contracts";

export interface CachedShell<Shell> {
  readonly shell: Shell;
  /** The thread and every fork source the read walked; a change to any of them invalidates it. */
  readonly threadIds: ReadonlyArray<ThreadId>;
}

/** Taken before a read's first statement. */
export interface ShellRead {
  readonly epoch: number;
}

/** LRU shells with a reverse index; a read inserts only if no dependency changed after it began or beyond its snapshot. */
export const makeShellCache = <Shell>(limit: number) => {
  const entries = new Map<ThreadId, CachedShell<Shell>>();
  const dependents = new Map<ThreadId, Set<ThreadId>>();
  const invalidations = new Map<ThreadId, { readonly epoch: number; readonly sequence: number }>();
  let epoch = 0;
  let clearedEpoch = 0;
  let readsInFlight = 0;
  let sequenceSeen = 0;

  const evict = (threadId: ThreadId) => {
    const cached = entries.get(threadId);
    if (cached === undefined) return;
    entries.delete(threadId);
    for (const dependency of cached.threadIds) {
      const readers = dependents.get(dependency);
      readers?.delete(threadId);
      if (readers?.size === 0) dependents.delete(dependency);
    }
  };

  return {
    get: (threadId: ThreadId): CachedShell<Shell> | undefined => {
      const cached = entries.get(threadId);
      if (cached === undefined) return undefined;
      entries.delete(threadId);
      entries.set(threadId, cached);
      return cached;
    },
    beginRead: (): ShellRead => {
      readsInFlight += 1;
      return { epoch };
    },
    /** `sequence` is the projected event sequence the read's snapshot included, when it has one. */
    endRead: (sequence: number | undefined) => {
      readsInFlight -= 1;
      if (sequence !== undefined) sequenceSeen = Math.max(sequenceSeen, sequence);
      if (readsInFlight > 0) return;
      // No read holds an older epoch, and every later snapshot includes what one already saw.
      for (const [threadId, invalidated] of invalidations) {
        if (invalidated.sequence <= sequenceSeen) invalidations.delete(threadId);
      }
    },
    insert: (
      read: ShellRead,
      sequence: number,
      threadId: ThreadId,
      cached: CachedShell<Shell>,
    ): boolean => {
      if (read.epoch < clearedEpoch) return false;
      for (const dependency of cached.threadIds) {
        const invalidated = invalidations.get(dependency);
        if (
          invalidated !== undefined &&
          (invalidated.epoch > read.epoch || invalidated.sequence > sequence)
        ) {
          return false;
        }
      }
      evict(threadId);
      entries.set(threadId, cached);
      for (const dependency of cached.threadIds) {
        const readers = dependents.get(dependency) ?? new Set<ThreadId>();
        readers.add(threadId);
        dependents.set(dependency, readers);
      }
      const oldest = entries.keys().next();
      if (entries.size > limit && oldest.done !== true) evict(oldest.value);
      return true;
    },
    /** Drops every shell and refuses every read already in flight. */
    clear: () => {
      epoch += 1;
      clearedEpoch = epoch;
      entries.clear();
      dependents.clear();
    },
    /** `sequence` is the event the change commits with; omit it for a write that already committed. */
    invalidate: (threadIds: Iterable<ThreadId>, sequence = 0) => {
      epoch += 1;
      for (const threadId of threadIds) {
        const previous = invalidations.get(threadId)?.sequence ?? 0;
        invalidations.set(threadId, { epoch, sequence: Math.max(previous, sequence) });
        evict(threadId);
        for (const dependent of dependents.get(threadId) ?? []) evict(dependent);
      }
    },
  };
};
