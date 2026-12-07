import type { TodoUnits, UnitCount } from "./treeCache.ts";
import type { TreeProgress } from "./wire.ts";

export const PROGRESS_RECENT_MS = 60_000;
export const PROGRESS_FUTURE_SKEW_MS = 5_000;

/** Computes each node's own progress (no child rollup); omits threads whose total is 0. */
export const computeNodeProgress = (input: {
  readonly threadIds: ReadonlyArray<string>;
  readonly todoUnits: ReadonlyArray<TodoUnits>;
  readonly native: ReadonlyMap<string, UnitCount | null>;
}): ReadonlyMap<string, TreeProgress> => {
  const todosByThread = new Map<string, TodoUnits>();
  for (const row of input.todoUnits) {
    if (row.total <= 0) continue;
    todosByThread.set(row.threadId, row);
  }

  const result = new Map<string, TreeProgress>();
  for (const id of input.threadIds) {
    const todo = todosByThread.get(id);
    const native = input.native.get(id) ?? null;
    // Prefer an active/newer native list with progress over an untouched 0/N self-checklist.
    const counts =
      todo !== undefined
        ? todo.done === 0 &&
          todo.hasDelegated !== true &&
          native !== null &&
          native.done > 0 &&
          native.total > 0
          ? native
          : todo
        : native;
    if (counts === null || counts.total <= 0) continue;
    result.set(id, {
      done: counts.done,
      total: counts.total,
      ownDone: counts.done,
      ownTotal: counts.total,
      childrenDone: 0,
      childrenTotal: 0,
    });
  }
  return result;
};
