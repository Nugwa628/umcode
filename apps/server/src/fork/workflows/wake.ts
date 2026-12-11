import { CommandId, MessageId, ProjectId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import type { WakeOutcome, WakeRow, WorkflowsJobStore } from "./store.ts";
import { WAKE_GIVE_UP_MS } from "./wire.ts";

const GONE = "thread is gone";
const ARCHIVED = "thread archived";
const UNDELIVERABLE = "undeliverable";
const FIRST_BACKOFF_MS = 5000;
const MAX_BACKOFF_MS = 10 * 60 * 1000;

const inflight = new Map<
  string,
  { readonly threadId: string; readonly pending: Deferred.Deferred<Exit.Exit<WakeRow | null>> }
>();

/** Waits for every wake delivery now in flight to one of these threads to land. */
export const awaitWakeInflight = (threadIds: ReadonlySet<string>): Effect.Effect<void> =>
  Effect.suspend(() =>
    Effect.forEach(
      [...inflight.values()].filter((entry) => threadIds.has(entry.threadId)),
      (entry) => Deferred.await(entry.pending).pipe(Effect.ignore),
      { discard: true },
    ),
  );

export interface WakeNotifier {
  readonly deliver: (row: WakeRow) => Effect.Effect<WakeRow | null>;
  readonly scan: Effect.Effect<void>;
}

const messageOf = (error: unknown) =>
  typeof error === "object" && error !== null && "message" in error
    ? String((error as { readonly message: unknown }).message)
    : String(error);

export const makeWakeNotifier = (
  jobs: WorkflowsJobStore["Service"],
  threads: ThreadManagementService.ThreadManagementService["Service"],
): WakeNotifier => {
  const record = (row: WakeRow, outcome: WakeOutcome) =>
    jobs.markWake(row.commandId, outcome).pipe(
      Effect.catch((error) =>
        Effect.logWarning("Workflow wake outbox update failed; the wake stays pending.", {
          commandId: row.commandId,
          message: error.message,
        }).pipe(Effect.as(null)),
      ),
    );

  const read = (row: WakeRow) =>
    jobs.wake(row.commandId).pipe(
      Effect.catch((error) =>
        Effect.logWarning("Workflow wake outbox read failed; the wake stays pending.", {
          commandId: row.commandId,
          message: error.message,
        }).pipe(Effect.as(null)),
      ),
    );

  const delivered = (row: WakeRow) =>
    threads.hasReceipt(CommandId.make(row.commandId)).pipe(
      Effect.flatMap((receipt) =>
        receipt
          ? threads
              .getThreadRecords(ThreadId.make(row.threadId), ["messages"], {
                messageIds: [MessageId.make(row.messageId)],
              })
              .pipe(Effect.map((records) => records.messages.some((m) => m.id === row.messageId)))
          : Effect.succeed(false),
      ),
    );

  const abandonUnlessDelivered = (row: WakeRow, reason: string) =>
    delivered(row).pipe(
      Effect.flatMap((accepted) =>
        accepted
          ? record(row, { _tag: "Sent", delivery: "receipt" })
          : record(row, { _tag: "Abandoned", reason }),
      ),
      Effect.catch((error) => retry(row, error)),
    );

  const retry = Effect.fn("forkWorkflows.wake.retry")(function* (row: WakeRow, error: unknown) {
    const now = yield* DateTime.now;
    const delay = Math.min(FIRST_BACKOFF_MS * 2 ** row.attempts, MAX_BACKOFF_MS);
    const nextAt = DateTime.formatIso(DateTime.add(now, { milliseconds: delay }));
    return yield* record(row, { _tag: "Failed", error: messageOf(error), nextAt });
  });

  const failed = Effect.fn("forkWorkflows.wake.failed")(function* (row: WakeRow, error: unknown) {
    yield* Effect.logWarning("Workflow wake was not delivered.", {
      commandId: row.commandId,
      message: messageOf(error),
    });
    const now = yield* DateTime.now;
    const age = DateTime.toEpochMillis(now) - Date.parse(row.createdAt);
    if (age >= WAKE_GIVE_UP_MS) return yield* abandonUnlessDelivered(row, UNDELIVERABLE);
    return yield* retry(row, error);
  });

  const send = Effect.fn("forkWorkflows.wake.send")(function* (queued: WakeRow) {
    const row = yield* read(queued);
    if (row === null || row.state !== "pending") return row;
    const now = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(now);
    if (Date.parse(row.nextAt) > nowMs) return row;
    if (nowMs - Date.parse(row.createdAt) >= WAKE_GIVE_UP_MS) {
      return yield* abandonUnlessDelivered(row, UNDELIVERABLE);
    }
    const threadId = ThreadId.make(row.threadId);
    const shell = yield* threads
      .getThreadShell(threadId)
      .pipe(Effect.catch((error) => Effect.succeed({ failure: error } as const)));
    if (shell !== null && "failure" in shell) return yield* failed(row, shell.failure);
    if (shell === null || shell.deletedAt !== null) return yield* abandonUnlessDelivered(row, GONE);
    const current = yield* read(row);
    if (current === null || current.state !== "pending") return current;
    return yield* threads
      .sendToThread({
        projectId: ProjectId.make(row.projectId),
        threadId,
        commandId: CommandId.make(row.commandId),
        messageId: MessageId.make(row.messageId),
        text: row.text,
        attachments: [],
        mode: "queue",
        createdBy: "agent",
        creationSource: "server",
        continuesDelegatedWork: true,
      })
      .pipe(
        Effect.flatMap((sent) => record(row, { _tag: "Sent", delivery: sent.delivery })),
        Effect.catch((error) =>
          "_tag" in error && error._tag === "ThreadManagementThreadArchivedError"
            ? abandonUnlessDelivered(row, ARCHIVED)
            : "_tag" in error && error._tag === "ThreadManagementThreadNotFoundError"
              ? abandonUnlessDelivered(row, GONE)
              : failed(row, error),
        ),
      );
  });

  const deliver = (row: WakeRow): Effect.Effect<WakeRow | null> =>
    Effect.uninterruptibleMask((restore) =>
      Effect.suspend(() => {
        const existing = inflight.get(row.commandId);
        if (existing !== undefined) {
          return restore(
            Deferred.await(existing.pending).pipe(
              Effect.flatMap((exit) => (Exit.hasInterrupts(exit) ? deliver(row) : exit)),
            ),
          );
        }
        const pending = Deferred.makeUnsafe<Exit.Exit<WakeRow | null>>();
        inflight.set(row.commandId, { threadId: row.threadId, pending });
        return restore(send(row)).pipe(
          Effect.onExit((exit) =>
            Effect.sync(() => inflight.delete(row.commandId)).pipe(
              Effect.andThen(Deferred.succeed(pending, exit)),
            ),
          ),
        );
      }),
    );

  const scan = Effect.gen(function* () {
    const now = DateTime.formatIso(yield* DateTime.now);
    const due = yield* jobs.pendingWakes(now);
    yield* Effect.forEach(due, deliver, { discard: true });
  }).pipe(
    Effect.catch((error) =>
      Effect.logWarning("Workflow wake scan failed.", { message: error.message }),
    ),
  );

  return { deliver, scan };
};
