import { CommandId, MessageId, type OrchestrationV2Command } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts";
import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import { routineSpan } from "@t3tools/shared/observability";

export const MAX_OVERDUE_ARM_MS = 24 * 60 * 60 * 1000;

export function limitRecoveryCommand(
  thread: ProjectionStore.ProjectionLimitRecoveryCandidate,
  autoResume: boolean,
  nowMs: number,
  snooze = false,
): OrchestrationV2Command | null {
  if (
    thread.status !== "failed" ||
    thread.lastErrorClass !== "usage_limit" ||
    !thread.latestRunId ||
    !thread.usageLimitResetAt ||
    thread.archivedAt !== null ||
    thread.settledOverride === "settled" ||
    thread.pendingRuntimeRequest !== null
  )
    return null;
  const resetMs = Date.parse(thread.usageLimitResetAt);
  // An already-expired window reported with a fresh failure cannot start a retry loop.
  if (
    !Number.isFinite(resetMs) ||
    resetMs <= DateTime.toEpochMillis(thread.latestRunCompletedAt ?? thread.updatedAt)
  )
    return null;
  const identity = `${thread.id}:${thread.latestRunId}:${resetMs}`;
  const recovery = thread.limitRecovery;
  if (recovery?.runId !== thread.latestRunId || recovery.resetAt !== thread.usageLimitResetAt) {
    if (nowMs - resetMs > MAX_OVERDUE_ARM_MS) return null;
    if (!autoResume && (!snooze || resetMs <= nowMs)) return null;
    return {
      type: "thread.metadata.update",
      commandId: CommandId.make(`limit-arm:${identity}`),
      threadId: thread.id,
      limitRecovery: {
        runId: thread.latestRunId,
        resetAt: thread.usageLimitResetAt,
        autoResume,
        snooze: snooze && resetMs > nowMs,
      },
    };
  }
  if (
    !recovery.autoResume ||
    resetMs > nowMs ||
    (thread.snoozedUntil != null && DateTime.toEpochMillis(thread.snoozedUntil) > nowMs)
  )
    return null;
  const deliveryIdentity = `${identity}:${recovery.requestId ?? "legacy"}`;
  return {
    type: "message.dispatch",
    commandId: CommandId.make(`limit-resume:${deliveryIdentity}`),
    messageId: MessageId.make(`limit-resume:${deliveryIdentity}`),
    threadId: thread.id,
    usageLimitContinuationOfRunId: thread.latestRunId,
    ...(recovery.requestId === undefined
      ? {}
      : { usageLimitRecoveryRequestId: recovery.requestId }),
    text: "Continue where you left off.",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "agent",
    creationSource: "server",
  };
}

type EventOf<Type extends OrchestrationV2DomainEvent["type"]> =
  OrchestrationV2DomainEvent extends infer Event
    ? Event extends { readonly type: infer EventType }
      ? Type extends EventType
        ? Event
        : never
      : never
    : never;

type LimitRecoveryTrigger<Type extends OrchestrationV2DomainEvent["type"]> =
  | boolean
  | ((event: EventOf<Type>) => boolean);

// Exhaustive on purpose: a new event type fails typecheck until it is classified here.
// Candidacy needs a failed latest run with a usage-limit error item, no settle/archive/delete,
// no pending runtime request; the wake time needs an armed `limitRecovery` or `snoozedUntil`.
export const limitRecoveryTriggers = {
  "thread.created": false,
  "thread.archived": true,
  "thread.unarchived": true,
  "thread.deleted": true,
  "thread.settled": true,
  "thread.unsettled": true,
  "thread.snoozed": true,
  "thread.unsnoozed": true,
  // Pinning a settled thread unsettles it and clears its snooze.
  "thread.pinned": true,
  "thread.auto-settle-set": false,
  "thread.unpinned": false,
  "thread.pin-reordered": false,
  "thread.active-reordered": false,
  "thread.tags-updated": false,
  "thread.tool-overrides-updated": false,
  "thread.visited": false,
  "thread.marked-unread": false,
  // Clearing `limitRecovery` to null can make a thread a candidate again, so any metadata change counts.
  "thread.metadata-updated": true,
  "thread.pull-request-synced": false,
  "thread.issue-synced": false,
  "thread.runtime-mode-updated": false,
  "thread.interaction-mode-updated": false,
  "thread.model-selection-updated": false,
  // The candidate query reads the session error of the thread's provider instance.
  "thread.provider-switched": true,
  "thread.guest-share-updated": false,
  "thread.pull-request-link-updated": false,
  "thread.visit-recorded": false,
  "run.created": false,
  // A run cancelled before it started drops out of the latest executed run, uncovering an earlier failure.
  "run.updated": (event) =>
    event.payload.status === "failed" ||
    (event.payload.status === "cancelled" && event.payload.startedAt === null),
  "run.background-work-cancelled": false,
  "run.output-submitted": false,
  "run-attempt.created": false,
  "run-attempt.updated": false,
  "node.updated": false,
  "subagent.updated": false,
  // The candidate query reads the session error, which can mask or reveal the usage-limit class.
  "provider-session.attached": true,
  "provider-session.updated": true,
  "provider-session.detached": true,
  "provider-thread.updated": false,
  "provider-turn.updated": false,
  "runtime-request.updated": true,
  "message.updated": false,
  "turn-item.updated": (event) => event.payload.type === "error",
  "plan.updated": false,
  "checkpoint-scope.created": false,
  "checkpoint.captured": false,
  "checkpoint.rollback-requested": false,
  "context-handoff.updated": false,
  "context-transfer.created": false,
  "context-transfer.updated": false,
} satisfies {
  readonly [Type in OrchestrationV2DomainEvent["type"]]: LimitRecoveryTrigger<Type>;
};

export const affectsLimitRecovery = (event: OrchestrationV2DomainEvent): boolean => {
  // The table is keyed by event type, so each predicate only ever sees its own event.
  const trigger = limitRecoveryTriggers[event.type] as
    | boolean
    | ((event: OrchestrationV2DomainEvent) => boolean);
  return typeof trigger === "boolean" ? trigger : trigger(event);
};

// Backstop for a missed trigger: invalidation is event-driven, so force a sweep at least this often.
const FORCED_SWEEP_MS = 60_000;

const makeSweep = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const due = DueHint.make();
  let lastScanMs = -Infinity;
  yield* forkParked(
    Stream.runForEach(orchestrator.streamDomainEvents, (event) =>
      affectsLimitRecovery(event) ? due.invalidate : Effect.void,
    ),
  );
  yield* forkParked(Stream.runForEach(settings.streamChanges, () => due.invalidate));
  return Effect.fn("UsageLimitRecoveryWorker.sweep", { attributes: routineSpan })(function* () {
    const now = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(now);
    if (nowMs - lastScanMs < FORCED_SWEEP_MS && (yield* due.isIdle(nowMs))) return;
    lastScanMs = nowMs;
    const readVersion = yield* due.version;
    const preferences = yield* settings.getSettings;
    const candidates = yield* projections.getLimitRecoveryCandidates({
      now,
      autoResume: preferences.autoResumeLimitedThreads,
      snooze: preferences.snoozeLimitedThreads,
    });
    let acted = false;
    for (const thread of candidates) {
      const command = limitRecoveryCommand(
        thread,
        preferences.autoResumeLimitedThreads,
        nowMs,
        preferences.snoozeLimitedThreads,
      );
      if (command === null) continue;
      acted = true;
      yield* Effect.gen(function* () {
        if (command.type === "thread.metadata.update" && command.limitRecovery != null) {
          yield* orchestrator.autoArmLimitRecovery({
            commandId: command.commandId,
            threadId: command.threadId,
            limitRecovery: command.limitRecovery,
          });
        } else {
          yield* threads.dispatch(command);
        }
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("orchestration-v2.limit-recovery.dispatch-failed", {
            threadId: thread.id,
            cause,
          }),
        ),
      );
    }
    // A sweep that acted, or failed to, re-checks on the next tick.
    if (acted) return;
    const wakeAt = yield* projections.getLimitRecoveryWakeAt(now);
    yield* due.record(readVersion, wakeAt ?? Infinity, nowMs);
  });
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const sweep = yield* makeSweep;
    const scheduler = yield* Scheduler.Scheduler;
    yield* scheduler.register("usage-limit-recovery", sweep());
  }),
);
