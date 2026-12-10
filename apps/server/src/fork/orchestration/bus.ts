import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

export type BusEvent =
  | { readonly type: "mode"; readonly threadId: string; readonly enabled: boolean }
  | {
      readonly type: "members";
      readonly rootThreadId: string;
      readonly threadIds: ReadonlyArray<string>;
    }
  | {
      readonly type: "ops";
      readonly rootThreadId: string;
      readonly sections: ReadonlyArray<string>;
    }
  | { readonly type: "summary"; readonly rootThreadId: string }
  | { readonly type: "roles"; readonly rootThreadId?: string }
  | {
      readonly type: "achat_revoked";
      readonly rootThreadId: string;
      readonly revision: number;
      readonly reason: string;
    };

export type BusListener = (event: BusEvent) => void;

// Process-wide, so the follower, the handlers and every route share one feed whichever layer built them.
const subscribers = new Set<Queue.Queue<BusEvent>>();
const summarySubscribers = new Set<Queue.Queue<void>>();
const listeners = new Set<BusListener>();

/** Synchronous lossless hook for process-local consumers that cannot tolerate sliding drops. */
export const addListener = (listener: BusListener): (() => void) => {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
};

export const publish = (event: BusEvent): void => {
  for (const listener of listeners) listener(event);
  for (const queue of subscribers) Queue.offerUnsafe(queue, event);
  if (event.type === "summary")
    for (const queue of summarySubscribers) Queue.offerUnsafe(queue, undefined);
};

export const subscribe: Effect.Effect<Stream.Stream<BusEvent>, never, Scope.Scope> = Effect.gen(
  function* () {
    const queue = yield* Effect.acquireRelease(
      Effect.map(Queue.sliding<BusEvent>(256), (created) => {
        subscribers.add(created);
        return created;
      }),
      (created) => Effect.sync(() => void subscribers.delete(created)),
    );
    return Stream.fromQueue(queue);
  },
);

// A one-slot wake per subscriber, so no burst of other events can evict the last capacity wake.
export const subscribeSummary: Effect.Effect<Stream.Stream<void>, never, Scope.Scope> = Effect.gen(
  function* () {
    const queue = yield* Effect.acquireRelease(
      Effect.map(Queue.sliding<void>(1), (created) => {
        summarySubscribers.add(created);
        return created;
      }),
      (created) => Effect.sync(() => void summarySubscribers.delete(created)),
    );
    return Stream.fromQueue(queue);
  },
);
