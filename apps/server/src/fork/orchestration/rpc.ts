import type { ThreadId } from "@t3tools/contracts";
import {
  ForkOrchStreamError,
  type ForkOrchFronts,
  type ForkOrchStreamItem,
  type ForkOrchSubscribeInput,
} from "@t3tools/contracts/fork/orchestrationStream";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";

import type * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import type { FrontsStore } from "../fronts/store.ts";
import type { ForkOrchHub } from "./opsHub.ts";

export interface ForkOrchRpcDeps {
  readonly hub: ForkOrchHub["Service"];
  readonly fronts: FrontsStore["Service"];
  readonly threads: ThreadManagementService.ThreadManagementService["Service"];
}

const FRONTS_RETRY_SCHEDULE = Schedule.min([
  Schedule.exponential("1 second"),
  Schedule.spaced("30 seconds"),
]);

const streamError = (error: { readonly message: string }) =>
  new ForkOrchStreamError({ message: error.message });

// Unknown or deleted threads are skipped; other read failures retry only that thread's fronts feed.
const frontsThreadStream = (
  deps: Pick<ForkOrchRpcDeps, "fronts" | "threads">,
  threadId: ThreadId,
): Stream.Stream<ForkOrchFronts, ForkOrchStreamError> =>
  Stream.suspend(() => {
    let loggedFailure = false;
    return Stream.unwrap(
      deps.threads.getThreadShell(threadId).pipe(
        Effect.map((shell) =>
          shell === null || shell.deletedAt !== null
            ? Stream.empty
            : deps.fronts.changes(threadId).pipe(
                Stream.tap(() =>
                  Effect.sync(() => {
                    loggedFailure = false;
                  }),
                ),
                Stream.map((revision): ForkOrchFronts => ({
                  _tag: "fronts",
                  threadId,
                  revision,
                })),
                Stream.mapError(streamError),
              ),
        ),
        Effect.mapError(streamError),
      ),
    ).pipe(
      Stream.tapError((error) =>
        loggedFailure
          ? Effect.void
          : Effect.sync(() => {
              loggedFailure = true;
            }).pipe(
              Effect.andThen(
                Effect.logWarning("Fork fronts sub-stream failed; retrying.", {
                  threadId,
                  message: error.message,
                }),
              ),
            ),
      ),
      Stream.retry(FRONTS_RETRY_SCHEDULE),
    );
  });

export const subscribeForkOrchestration = (
  input: ForkOrchSubscribeInput,
  deps: ForkOrchRpcDeps,
): Stream.Stream<ForkOrchStreamItem, ForkOrchStreamError> => {
  const ops = deps.hub.subscribe(input);
  const frontsIds =
    input.frontsThreadIds === undefined || input.frontsThreadIds.length === 0
      ? []
      : [...new Set(input.frontsThreadIds)];
  if (frontsIds.length === 0) return ops;
  const frontsStream =
    frontsIds.length === 1
      ? frontsThreadStream(deps, frontsIds[0]!)
      : Stream.mergeAll(
          frontsIds.map((threadId) => frontsThreadStream(deps, threadId)),
          { concurrency: "unbounded", bufferSize: 1 },
        );
  // Keep ops alive when every fronts sub-stream finishes (e.g. skipped threads).
  return Stream.merge(ops, frontsStream, { haltStrategy: "left" });
};
