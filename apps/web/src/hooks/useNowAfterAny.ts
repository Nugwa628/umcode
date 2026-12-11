import { useState } from "react";

import { useDeadlinePassed } from "./useDeadline";

const readNow = () => Date.now();

/**
 * `Date.now()` captured at mount and re-read each time the earliest deadline
 * still ahead of it passes, so comparisons against any of `deadlinesMs` flip
 * exactly once and the component re-renders only then.
 */
export function useNowAfterAny(deadlinesMs: readonly number[]): number {
  const [nowMs, setNowMs] = useState(readNow);
  let next: number | null = null;
  for (const deadlineMs of deadlinesMs) {
    if (deadlineMs > nowMs && (next === null || deadlineMs < next)) next = deadlineMs;
  }
  // The clock is read inside the updater, as in useNowAfter, so the compiler cannot cache it.
  if (useDeadlinePassed(next)) setNowMs(readNow);
  return nowMs;
}
