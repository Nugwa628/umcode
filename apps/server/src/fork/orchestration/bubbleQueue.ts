export const queued = new Set<string>();
/** Parents that may still hold bubble work, each with the mark of its latest request or pending pass. */
export const pendingParents = new Map<string, number>();
let lastMark = 0;
let wake: (() => void) | undefined;

/** Keeps the parent pending and returns its new mark. */
export const markPending = (parentThreadId: string): number => {
  pendingParents.set(parentThreadId, ++lastMark);
  return lastMark;
};

/** Drops the parent only if nothing marked it since `mark` was read, so a stale pass never evicts newer work. */
export const settlePending = (parentThreadId: string, mark: number | undefined): void => {
  if (pendingParents.get(parentThreadId) === mark) pendingParents.delete(parentThreadId);
};

/** Asks the bubble daemon to reconcile this parent soon; safe to call from anywhere, never blocks. */
export const requestBubble = (parentThreadId: string): void => {
  markPending(parentThreadId);
  queued.add(parentThreadId);
  wake?.();
};

export const armBubbleWake = (resume: () => void): void => {
  wake = () => {
    wake = undefined;
    resume();
  };
  if (queued.size > 0) wake();
};
