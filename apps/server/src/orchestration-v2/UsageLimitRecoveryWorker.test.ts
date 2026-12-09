import { assert, describe, it } from "@effect/vitest";
import { OrchestrationV2DomainEvent, RunId, ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";
import { affectsLimitRecovery, limitRecoveryCommand } from "./UsageLimitRecoveryWorker.ts";

it.effect("idle sweeps skip SQL until the next wake time or a relevant event", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2026-07-01T09:00:00.000Z"));
    const startMs = Date.parse("2026-07-01T09:00:00.000Z");
    const queries = yield* Queue.unbounded<number>();
    const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
    const layer = UsageLimitRecoveryWorker.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Scheduler.layer,
          Layer.mock(ProjectionStore.ProjectionStoreV2)({
            getLimitRecoveryCandidates: () =>
              Clock.currentTimeMillis.pipe(
                Effect.flatMap((nowMs) => Queue.offer(queries, nowMs - startMs)),
                Effect.as([]),
              ),
            // One armed thread resets at 60s.
            getLimitRecoveryWakeAt: (now) =>
              Effect.succeed(
                DateTime.toEpochMillis(now) < startMs + 60_000 ? startMs + 60_000 : null,
              ),
          }),
          Layer.mock(ThreadManagement.ThreadManagementService)({}),
          Layer.mock(Orchestrator.OrchestratorV2)({
            streamDomainEvents: Stream.fromQueue(events),
          }),
          Layer.mock(ServerSettings.ServerSettingsService)({
            getSettings: Effect.succeed({
              autoResumeLimitedThreads: true,
              snoozeLimitedThreads: false,
            } as never),
            streamChanges: Stream.never,
          }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      assert.equal(yield* Queue.take(queries), 0);
      // Eleven idle ticks before the recorded wake time, then the wake tick itself.
      yield* TestClock.adjust("60 seconds");
      assert.equal(yield* Queue.take(queries), 60_000);
      yield* Queue.offer(events, {
        type: "turn-item.updated",
        payload: { type: "assistant_message" },
      } as never);
      yield* TestClock.adjust("30 seconds");
      yield* Queue.offer(events, { type: "run.updated", payload: { status: "failed" } } as never);
      yield* TestClock.adjust("5 seconds");
      // A streaming item at 90s does not wake it; the failed run does on the 95s tick.
      assert.equal(yield* Queue.take(queries), 95_000);
    }).pipe(Effect.provide(layer));
  }),
);

it.effect("forces a sweep after 60 seconds with no relevant events", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2026-07-01T09:00:00.000Z"));
    const startMs = Date.parse("2026-07-01T09:00:00.000Z");
    const queries = yield* Queue.unbounded<number>();
    const layer = UsageLimitRecoveryWorker.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Scheduler.layer,
          Layer.mock(ProjectionStore.ProjectionStoreV2)({
            getLimitRecoveryCandidates: () =>
              Clock.currentTimeMillis.pipe(
                Effect.flatMap((nowMs) => Queue.offer(queries, nowMs - startMs)),
                Effect.as([]),
              ),
            // Nothing is armed, so only the forced sweep can scan again.
            getLimitRecoveryWakeAt: () => Effect.succeed(null),
          }),
          Layer.mock(ThreadManagement.ThreadManagementService)({}),
          Layer.mock(Orchestrator.OrchestratorV2)({ streamDomainEvents: Stream.never }),
          Layer.mock(ServerSettings.ServerSettingsService)({
            getSettings: Effect.succeed({
              autoResumeLimitedThreads: true,
              snoozeLimitedThreads: false,
            } as never),
            streamChanges: Stream.never,
          }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      assert.equal(yield* Queue.take(queries), 0);
      yield* TestClock.adjust("55 seconds");
      assert.equal(yield* Queue.size(queries), 0);
      yield* TestClock.adjust("5 seconds");
      assert.equal(yield* Queue.take(queries), 60_000);
      yield* TestClock.adjust("55 seconds");
      assert.equal(yield* Queue.size(queries), 0);
      yield* TestClock.adjust("5 seconds");
      assert.equal(yield* Queue.take(queries), 120_000);
    }).pipe(Effect.provide(layer));
  }),
);

const domainEventTypes = OrchestrationV2DomainEvent.members.flatMap((member) => {
  const type = member.fields.type;
  return "literals" in type ? type.literals : [type.literal];
});

describe("affectsLimitRecovery", () => {
  it("classifies every domain event type", () => {
    assert.deepEqual(
      Object.keys(UsageLimitRecoveryWorker.limitRecoveryTriggers).toSorted(),
      domainEventTypes.toSorted(),
    );
  });

  it("invalidates for the events that can change recovery", () => {
    for (const type of [
      "thread.archived",
      "thread.unarchived",
      "thread.deleted",
      "thread.settled",
      "thread.unsettled",
      "thread.snoozed",
      "thread.unsnoozed",
      "thread.pinned",
      "thread.provider-switched",
      "thread.metadata-updated",
      "runtime-request.updated",
      "provider-session.attached",
      "provider-session.updated",
      "provider-session.detached",
    ]) {
      assert.isTrue(affectsLimitRecovery({ type, payload: {} } as never), type);
    }
  });

  it("ignores high-volume events that cannot change recovery", () => {
    for (const type of [
      "thread.visited",
      "thread.marked-unread",
      "run.created",
      "run-attempt.updated",
      "node.updated",
      "provider-turn.updated",
      "message.updated",
      "checkpoint.captured",
    ]) {
      assert.isFalse(affectsLimitRecovery({ type, payload: {} } as never), type);
    }
  });

  it("checks the run status", () => {
    assert.isTrue(
      affectsLimitRecovery({ type: "run.updated", payload: { status: "failed" } } as never),
    );
    assert.isTrue(
      affectsLimitRecovery({
        type: "run.updated",
        payload: { status: "cancelled", startedAt: null },
      } as never),
    );
    assert.isFalse(
      affectsLimitRecovery({
        type: "run.updated",
        payload: { status: "cancelled", startedAt: "2026-07-01T10:00:00.000Z" },
      } as never),
    );
    for (const status of ["running", "completed", "interrupted", "waiting"]) {
      assert.isFalse(
        affectsLimitRecovery({
          type: "run.updated",
          payload: { status, startedAt: null },
        } as never),
        status,
      );
    }
  });

  it("checks the turn item type", () => {
    assert.isTrue(
      affectsLimitRecovery({ type: "turn-item.updated", payload: { type: "error" } } as never),
    );
    assert.isFalse(
      affectsLimitRecovery({
        type: "turn-item.updated",
        payload: { type: "assistant_message" },
      } as never),
    );
  });
});

const HOUR_MS = 60 * 60 * 1000;
const nowMs = Date.parse("2026-10-19T12:00:00.000Z");

const failedThread = (failedAgoMs: number, resetAgoMs: number) => {
  const failedAt = DateTime.makeUnsafe(nowMs - failedAgoMs);
  const candidate: ProjectionStore.ProjectionLimitRecoveryCandidate = {
    id: ThreadId.make("thread:limited"),
    status: "failed",
    lastErrorClass: "usage_limit",
    usageLimitResetAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs - resetAgoMs)),
    latestRunId: RunId.make("run:limited"),
    latestRunCompletedAt: failedAt,
    updatedAt: failedAt,
    archivedAt: null,
    settledOverride: null,
    pendingRuntimeRequest: null,
    limitRecovery: null,
    snoozedUntil: null,
  };
  return candidate;
};

describe("limitRecoveryCommand arming", () => {
  it("does not freshly arm a failure whose reset passed days ago", () => {
    const thread = failedThread(5 * 24 * HOUR_MS, 4 * 24 * HOUR_MS);
    assert.isNull(limitRecoveryCommand(thread, true, nowMs));
    assert.isNull(limitRecoveryCommand(thread, true, nowMs, true));
  });

  it("still arms a failure whose reset only just passed", () => {
    const thread = failedThread(6 * HOUR_MS, HOUR_MS);
    const arm = limitRecoveryCommand(thread, true, nowMs);
    assert.equal(arm?.type, "thread.metadata.update");
  });

  it("arms a reset that is exactly 24 hours overdue", () => {
    const thread = failedThread(30 * HOUR_MS, 24 * HOUR_MS);
    const arm = limitRecoveryCommand(thread, true, nowMs);
    assert.equal(arm?.type, "thread.metadata.update");
  });

  it("does not arm a reset that is 24 hours and 1ms overdue", () => {
    const thread = failedThread(30 * HOUR_MS, 24 * HOUR_MS + 1);
    assert.isNull(limitRecoveryCommand(thread, true, nowMs));
  });
});
