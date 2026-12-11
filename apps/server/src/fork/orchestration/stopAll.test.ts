import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";

import * as McpToolAccessTestkit from "../../mcp/McpToolAccess.testkit.ts";
import { CommandReceiptStoreV2 } from "../../orchestration-v2/CommandReceiptStore.ts";
import { OrchestratorV2 } from "../../orchestration-v2/Orchestrator.ts";
import { ProviderSessionManagerV2 } from "../../orchestration-v2/ProviderSessionManager.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { Workflows } from "../../workflows/Workflows.ts";
import { whileAdmitting } from "../workflows/driver.ts";
import {
  layerMemory as workflowsLayer,
  WorkflowsJobStore,
  type WakeRow,
} from "../workflows/store.ts";
import { makeWakeNotifier } from "../workflows/wake.ts";
import { raiseBarrier, whileDispatching } from "./admission.ts";
import { barrierOver } from "./barrier.ts";
import { cancelLimits } from "./cancel.ts";
import { drainPendingCascades } from "./membership.ts";
import { putMember } from "./membershipCache.ts";
import { OrchStore } from "./store.ts";
import { stopAllUnderRoot } from "./stopAll.ts";
import { FakeWorld, layerWithRoots, withProjection } from "./testkit.ts";

const member = (
  store: OrchStore["Service"],
  threadId: string,
  parentThreadId: string,
  depth: number,
) =>
  Effect.gen(function* () {
    yield* store.upsertMember({
      threadId,
      rootThreadId: "root",
      parentThreadId,
      depth,
      kind: "subagent",
      taskId: `task-${threadId}`,
      source: "delegate",
    });
    putMember(threadId, {
      rootThreadId: "root",
      depth,
      kind: "subagent",
      parentThreadId,
      roleSlug: null,
    });
  });

const tree = () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "lead", "task-lead");
  fake.child("lead", "leaf", "task-leaf");
  return fake;
};

const seed = Effect.gen(function* () {
  const store = yield* OrchStore;
  yield* member(store, "lead", "root", 1);
  yield* member(store, "leaf", "lead", 2);
});

const wakeOf = (runId: string, threadId: string) => ({
  commandId: `fork-wf:${runId}:end`,
  messageId: `message:${runId}`,
  threadId,
  projectId: "project",
  text: `done ${runId}`,
});

const script = (callerThreadId: string, runId: string | null) =>
  Effect.gen(function* () {
    const jobs = yield* WorkflowsJobStore;
    yield* jobs.admit({
      startKey: `key-${callerThreadId}`,
      hostVersion: 1,
      callerThreadId,
      projectId: "project",
      payloadJson: JSON.stringify({ runtimeMode: "full-access", interactionMode: "default" }),
    });
    if (runId !== null) yield* jobs.started(`key-${callerThreadId}`, runId);
  });

const env = (fake: FakeWorld, stopped: Array<string>) =>
  Layer.mergeAll(
    layerWithRoots(["root"]),
    fake.layer,
    workflowsLayer,
    Layer.mock(Workflows)({
      cancel: (runId: string) => Effect.sync(() => void stopped.push(runId)),
    }),
  );

it.effect("stops the root under a raised barrier and lowers it after", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  const during: Array<unknown> = [];
  fake.onDispatch = () => void during.push(barrierOver("leaf"));
  return Effect.gen(function* () {
    yield* seed;
    const result = yield* stopAllUnderRoot("root", "r1");
    expect(result).toMatchObject({ replay: false, overflow: false, scriptsCancelled: 0 });
    expect(during).toHaveLength(1);
    expect(during[0]).toBeDefined();
    expect(barrierOver("leaf")).toBeUndefined();
    expect(fake.dispatched).toEqual([
      expect.objectContaining({ type: "thread.stop", threadId: "root", stopDelegatedTasks: false }),
    ]);
    expect(fake.stoppedTasks).toEqual(["root"]);
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect("cancels every script in the tree and keeps the ended wake from waking anyone", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    yield* seed;
    yield* script("root", "run-root");
    yield* script("leaf", "run-leaf");
    const jobs = yield* WorkflowsJobStore;
    const result = yield* stopAllUnderRoot("root", "r1");
    expect(result).toMatchObject({ scriptsCancelled: 2, scriptsLeft: 0 });
    expect(stopped.toSorted()).toEqual(["run-leaf", "run-root"]);
    yield* jobs.ended("run-leaf", "cancelled", null, wakeOf("run-leaf", "leaf"));
    expect(yield* jobs.wake("fork-wf:run-leaf:end")).toMatchObject({ state: "abandoned" });
    expect(yield* jobs.pendingWakes("9999-01-01T00:00:00.000Z")).toHaveLength(0);
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect("abandons a wake that was already pending for a thread of the tree", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    yield* seed;
    yield* script("lead", "run-lead");
    const jobs = yield* WorkflowsJobStore;
    yield* jobs.ended("run-lead", "completed", null, wakeOf("run-lead", "lead"));
    expect(yield* jobs.pendingWakes("9999-01-01T00:00:00.000Z")).toHaveLength(1);
    yield* stopAllUnderRoot("root", "r1");
    expect(yield* jobs.wake("fork-wf:run-lead:end")).toMatchObject({ state: "abandoned" });
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect("withdraws a script that was admitted but never started", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    yield* seed;
    yield* script("lead", null);
    const jobs = yield* WorkflowsJobStore;
    const result = yield* stopAllUnderRoot("root", "r1");
    expect(result.scriptsCancelled).toBe(1);
    expect(yield* jobs.job("key-lead")).toBeNull();
    expect(stopped).toEqual([]);
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect("leaves another root's scripts alone", () => {
  const fake = tree();
  fake.add("other-root");
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    yield* seed;
    yield* script("other-root", "run-other");
    const result = yield* stopAllUnderRoot("root", "r1");
    expect(result.scriptsCancelled).toBe(0);
    expect(stopped).toEqual([]);
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect(
  "keeps the barrier down and the record open when a stop fails, so a retry runs again",
  () => {
    const fake = tree();
    fake.dispatchFailures = 1;
    const stopped: Array<string> = [];
    return Effect.gen(function* () {
      yield* seed;
      const failed = yield* stopAllUnderRoot("root", "r1").pipe(Effect.flip);
      expect(failed._tag).toBe("StopAllFailed");
      expect(barrierOver("leaf")).toBeUndefined();
      const retried = yield* stopAllUnderRoot("root", "r1");
      expect(retried.replay).toBe(false);
      const replayed = yield* stopAllUnderRoot("root", "r1");
      expect(replayed.replay).toBe(true);
    }).pipe(Effect.provide(env(fake, stopped)));
  },
);

it.effect("never replays one root's completed record for a different root with colons", () => {
  const fake = new FakeWorld();
  fake.add("thread:a");
  fake.add("thread:a:b");
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    const first = yield* stopAllUnderRoot("thread:a", "b:c");
    expect(first.replay).toBe(false);
    const second = yield* stopAllUnderRoot("thread:a:b", "c");
    expect(second.replay).toBe(false);
    expect(fake.dispatched.map((command) => (command as { threadId?: string }).threadId)).toEqual([
      "thread:a",
      "thread:a:b",
    ]);
    const commandIds = fake.dispatched.map(
      (command) => (command as { commandId?: string }).commandId,
    );
    expect(new Set(commandIds).size).toBe(2);
    expect((yield* stopAllUnderRoot("thread:a", "b:c")).replay).toBe(true);
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect("stops script workers in the tree and the tasks they own", () => {
  const fake = tree();
  fake.add("sw", { parent: "leaf", relationship: null, workflowRunId: "child-run" });
  fake.child("sw", "nested", "task-nested");
  const stopped: Array<string> = [];
  return withProjection([{ id: "sw", payload: { workflowRun: { runId: "child-run" } } }], () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* seed;
      yield* script("leaf", "run-leaf");
      const jobs = yield* WorkflowsJobStore;
      yield* jobs.appendCall("run-leaf", "a", { callHash: "h", call: {} });
      yield* jobs.setChild("run-leaf", "a", "child-run");
      yield* store.upsertMember({
        threadId: "sw",
        rootThreadId: "root",
        parentThreadId: "leaf",
        depth: 4,
        kind: "script_worker",
        scriptRunId: "run-leaf",
        callName: "a",
        attempt: 0,
        childRunId: "child-run",
        source: "delegate",
      });
      putMember("sw", {
        rootThreadId: "root",
        depth: 4,
        kind: "script_worker",
        roleSlug: null,
        parentThreadId: "leaf",
      });
      yield* stopAllUnderRoot("root", "r1");
      expect(fake.stoppedTasks.toSorted()).toEqual(["root", "sw"]);
      expect(fake.dispatched.map((command) => command.threadId).toSorted()).toEqual(["root", "sw"]);
      expect(stopped).toEqual(["run-leaf"]);
    }).pipe(Effect.provide(env(fake, stopped))),
  );
});

const yieldMany = Effect.forEach(
  Array.from({ length: 200 }, () => 0),
  () => Effect.yieldNow,
  { discard: true },
);

const watching = <S extends object>(service: S, over: Record<string, unknown>): S =>
  new Proxy(service, {
    get: (target, key, receiver) =>
      typeof key === "string" && key in over ? over[key] : Reflect.get(target, key, receiver),
  });

const afterAbandon = (jobs: WorkflowsJobStore["Service"], abandoned: Deferred.Deferred<void>) =>
  watching(jobs, {
    abandonPendingWakesForCallers: (callers: ReadonlyArray<string>, reason: string) =>
      jobs
        .abandonPendingWakesForCallers(callers, reason)
        .pipe(Effect.tap(() => Deferred.succeed(abandoned, undefined))),
  });

const overriding = <A, E, R>(over: Record<string, unknown>, body: Effect.Effect<A, E, R>) =>
  Effect.updateService(body, ThreadManagementService.ThreadManagementService, (base) =>
    watching(base, over),
  );

const threadsOf = Effect.service(ThreadManagementService.ThreadManagementService);

const pendingWake = (runId: string, threadId: string) =>
  Effect.gen(function* () {
    const jobs = yield* WorkflowsJobStore;
    yield* script(threadId, runId);
    yield* jobs.ended(runId, "completed", null, wakeOf(runId, threadId));
    return (yield* jobs.wake(`fork-wf:${runId}:end`)) as WakeRow;
  });

it.effect("stops a script worker whose script already ended, and the delegate it owns", () => {
  const fake = tree();
  fake.add("sw", { parent: "leaf", relationship: null, workflowRunId: "old-run" });
  fake.child("sw", "nested", "task-nested");
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* seed;
    yield* store.upsertMember({
      threadId: "sw",
      rootThreadId: "root",
      parentThreadId: "leaf",
      depth: 4,
      kind: "script_worker",
      scriptRunId: "old-run",
      callName: "a",
      attempt: 0,
      childRunId: "old-child",
      source: "delegate",
    });
    const result = yield* stopAllUnderRoot("root", "r1");
    expect(result.scriptsCancelled).toBe(0);
    expect(stopped).toEqual([]);
    expect(fake.stoppedTasks.toSorted()).toEqual(["root", "sw"]);
    expect(fake.dispatched.map((command) => [command.type, command.threadId]).toSorted()).toEqual([
      ["thread.stop", "root"],
      ["thread.stop", "sw"],
    ]);
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect(
  "abandons the wake of an ended script owned by an ended child, which never restarts",
  () => {
    const fake = tree();
    const stopped: Array<string> = [];
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const jobs = yield* WorkflowsJobStore;
      yield* seed;
      yield* store.markEnded("lead", "2026-12-01T00:00:00.000Z");
      const row = yield* pendingWake("run-lead", "lead");
      const notifier = makeWakeNotifier(jobs, yield* threadsOf);
      yield* stopAllUnderRoot("root", "r1");
      expect(yield* jobs.wake(row.commandId)).toMatchObject({ state: "abandoned" });
      yield* notifier.scan;
      expect(fake.sent).toEqual([]);
    }).pipe(Effect.provide(env(fake, stopped)));
  },
);

it.effect("aborts a wake send that re-reads its row after Stop all abandoned it", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    const jobs = yield* WorkflowsJobStore;
    yield* seed;
    const row = yield* pendingWake("run-lead", "lead");
    const shellReached = yield* Deferred.make<void>();
    const gate = yield* Deferred.make<void>();
    const gated = {
      getThreadShell: (id: ThreadId) =>
        Deferred.succeed(shellReached, undefined).pipe(
          Effect.andThen(Deferred.await(gate)),
          Effect.andThen(
            Effect.flatMap(ThreadManagementService.ThreadManagementService, (base) =>
              base.getThreadShell(id),
            ),
          ),
        ),
    };
    const gatedNotifier = yield* overriding(
      gated,
      Effect.map(threadsOf, (threads) => makeWakeNotifier(jobs, threads)),
    );
    const delivery = yield* Effect.forkChild(gatedNotifier.deliver(row));
    yield* Deferred.await(shellReached);
    const abandoned = yield* Deferred.make<void>();
    const stop = yield* Effect.forkChild(
      stopAllUnderRoot("root", "r1").pipe(
        Effect.provideService(WorkflowsJobStore, afterAbandon(jobs, abandoned)),
      ),
    );
    yield* Deferred.await(abandoned);
    yield* yieldMany;
    expect(fake.dispatched).toEqual([]);
    yield* Deferred.succeed(gate, undefined);
    expect(yield* Fiber.join(delivery)).toMatchObject({ state: "abandoned" });
    yield* Fiber.join(stop);
    expect(fake.sent).toEqual([]);
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect("waits for a wake already past its final read to land before stopping the thread", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  const order: Array<string> = [];
  fake.onDispatch = (command) => void order.push(command.type);
  return Effect.gen(function* () {
    const jobs = yield* WorkflowsJobStore;
    yield* seed;
    const row = yield* pendingWake("run-lead", "lead");
    const sendReached = yield* Deferred.make<void>();
    const gate = yield* Deferred.make<void>();
    const gated = {
      sendToThread: (input: { readonly threadId: string }) =>
        Deferred.succeed(sendReached, undefined).pipe(
          Effect.andThen(Deferred.await(gate)),
          Effect.andThen(
            Effect.flatMap(ThreadManagementService.ThreadManagementService, (base) =>
              base.sendToThread(input as never),
            ),
          ),
          Effect.tap(() => Effect.sync(() => void order.push("wake"))),
        ),
    };
    const gatedNotifier = yield* overriding(
      gated,
      Effect.map(threadsOf, (threads) => makeWakeNotifier(jobs, threads)),
    );
    const delivery = yield* Effect.forkChild(gatedNotifier.deliver(row));
    yield* Deferred.await(sendReached);
    const abandoned = yield* Deferred.make<void>();
    const stop = yield* Effect.forkChild(
      stopAllUnderRoot("root", "r1").pipe(
        Effect.provideService(WorkflowsJobStore, afterAbandon(jobs, abandoned)),
      ),
    );
    yield* Deferred.await(abandoned);
    yield* yieldMany;
    expect(order).toEqual([]);
    yield* Deferred.succeed(gate, undefined);
    yield* Fiber.join(delivery);
    yield* Fiber.join(stop);
    expect(order).toEqual(["wake", "thread.stop"]);
    expect(fake.sent).toHaveLength(1);
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect("leaves a wake already sent before Stop all untouched", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    const jobs = yield* WorkflowsJobStore;
    yield* seed;
    const row = yield* pendingWake("run-lead", "lead");
    yield* jobs.markWake(row.commandId, { _tag: "Sent", delivery: "queued" });
    yield* stopAllUnderRoot("root", "r1");
    expect(yield* jobs.wake(row.commandId)).toMatchObject({ state: "sent" });
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect(
  "omits stopDelegatedTasks:false on the root stop and reports scriptsLeft null on overflow",
  () => {
    const fake = tree();
    const stopped: Array<string> = [];
    cancelLimits.maxCollected = 1;
    return Effect.gen(function* () {
      yield* seed;
      const result = yield* stopAllUnderRoot("root", "r1");
      expect(result).toMatchObject({ overflow: true, scriptsLeft: null });
      const rootStop = fake.dispatched.find((command) => command.threadId === "root") as object;
      expect(rootStop).toMatchObject({ type: "thread.stop" });
      expect("stopDelegatedTasks" in rootStop).toBe(false);
      expect(fake.stoppedTasks).toContain("root");
    }).pipe(
      Effect.provide(env(fake, stopped)),
      Effect.ensuring(Effect.sync(() => void (cancelLimits.maxCollected = 2_000))),
    );
  },
);

it.effect("serializes a concurrent call with the same request id and replays the outcome", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    yield* seed;
    yield* script("lead", "run-lead");
    const results = yield* Effect.all(
      [stopAllUnderRoot("root", "r1"), stopAllUnderRoot("root", "r1")],
      { concurrency: "unbounded" },
    );
    expect(results.map((result) => result.replay).toSorted()).toEqual([false, true]);
    expect(results[1]).toMatchObject({ scriptsCancelled: results[0].scriptsCancelled });
    expect(fake.dispatched).toHaveLength(1);
    expect(fake.stoppedTasks).toEqual(["root"]);
    expect(stopped).toEqual(["run-lead"]);
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect("keeps the record open when a child stop fails, and a retry completes it", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  let failuresLeft = 1;
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* seed;
    const flaky = {
      stopDelegatedTasks: (input: { readonly threadId: string }) =>
        failuresLeft-- > 0
          ? Effect.fail({ _tag: "ChildStopFailed", message: "no" } as never)
          : Effect.sync(() => void fake.stoppedTasks.push(input.threadId)),
    };
    const failed = yield* overriding(flaky, stopAllUnderRoot("root", "r1")).pipe(Effect.flip);
    expect(failed._tag).toBe("StopAllFailed");
    expect(JSON.parse((yield* store.getMeta("stop-all:root:r1"))!)).toMatchObject({
      status: "in_progress",
    });
    expect(barrierOver("leaf")).toBeUndefined();
    const retried = yield* overriding(flaky, stopAllUnderRoot("root", "r1"));
    expect(retried.replay).toBe(false);
    expect(JSON.parse((yield* store.getMeta("stop-all:root:r1"))!)).toMatchObject({
      status: "completed",
    });
    expect(fake.dispatched).toHaveLength(2);
    expect(fake.stoppedTasks).toEqual(["root"]);
  }).pipe(Effect.provide(env(fake, stopped)));
});

it.effect("keeps the barrier raised until the completed record is written", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* seed;
    const seen: Array<{ readonly status: string; readonly fenced: boolean }> = [];
    const watched = watching(store, {
      setMeta: (metaKey: string, value: string) =>
        Effect.sync(() => {
          if (metaKey.startsWith("stop-all:")) {
            seen.push({
              status: JSON.parse(value).status,
              fenced: barrierOver("leaf") !== undefined,
            });
          }
        }).pipe(Effect.andThen(store.setMeta(metaKey, value))),
    });
    yield* stopAllUnderRoot("root", "r1").pipe(Effect.provideService(OrchStore, watched));
    expect(seen).toEqual([
      { status: "in_progress", fenced: false },
      { status: "completed", fenced: true },
    ]);
    expect(barrierOver("leaf")).toBeUndefined();
  }).pipe(Effect.provide(env(fake, stopped)));
});

const reservation = (id: string, parent: string) => ({
  id,
  rootThreadId: "root",
  parentThreadId: parent,
  kind: "local_delegate" as const,
  requestKey: `command:mcp:ns:delegate-task:${id}`,
  requestNamespace: "ns",
  clientRequestId: id,
});

it.effect(
  "waits for a delegation mid-dispatch under a nested subtree barrier, then stops its child",
  () => {
    const fake = tree();
    const stopped: Array<string> = [];
    const order: Array<string> = [];
    fake.onDispatch = (command) => void order.push(command.type);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* seed;
      raiseBarrier(["lead"], "subtree-stop");
      const created = yield* store.reserve(reservation("res-1", "leaf"), 5);
      if (typeof created === "string" || !("row" in created)) {
        return yield* Effect.die("reservation refused");
      }
      const row = created.row;
      const entered = yield* Deferred.make<void>();
      const gate = yield* Deferred.make<void>();
      const delegation = yield* Effect.forkChild(
        whileDispatching(
          row,
          Deferred.succeed(entered, undefined).pipe(
            Effect.andThen(Deferred.await(gate)),
            Effect.andThen(
              Effect.sync(() => {
                order.push("landed");
                fake.child("leaf", "late", "task-late");
              }),
            ),
          ),
        ),
      );
      yield* Deferred.await(entered);
      const released = yield* Deferred.make<void>();
      const releasing = watching(store, {
        releaseReservation: (id: string, reason: never) =>
          store
            .releaseReservation(id, reason)
            .pipe(Effect.tap(() => Deferred.succeed(released, undefined))),
      });
      const stop = yield* Effect.forkChild(
        stopAllUnderRoot("root", "r1").pipe(Effect.provideService(OrchStore, releasing)),
      );
      yield* Deferred.await(released);
      yield* yieldMany;
      expect(order).toEqual([]);
      expect(fake.calls.filter((call) => call.startsWith("getThreadRecords"))).toEqual([]);
      expect(yield* drainPendingCascades()).toBe(0);
      expect(JSON.parse((yield* store.getMeta("stop-all:root:r1"))!)).toMatchObject({
        status: "in_progress",
      });
      yield* Deferred.succeed(gate, undefined);
      yield* Fiber.join(delegation);
      yield* Fiber.join(stop);
      expect(order).toEqual(["landed", "thread.stop"]);
      expect(fake.calls).toContain("getThreadRecords:leaf:subagents");
      expect(fake.stoppedTasks).toEqual(["root"]);
    }).pipe(Effect.provide(env(fake, stopped)));
  },
);

it.effect(
  "waits for a script start in flight under a nested subtree barrier, then cancels it",
  () => {
    const fake = tree();
    const stopped: Array<string> = [];
    return Effect.gen(function* () {
      const jobs = yield* WorkflowsJobStore;
      yield* seed;
      raiseBarrier(["lead"], "subtree-stop");
      const entered = yield* Deferred.make<void>();
      const gate = yield* Deferred.make<void>();
      const admission = yield* Effect.forkChild(
        whileAdmitting(
          "key-leaf",
          "leaf",
          Deferred.succeed(entered, undefined).pipe(
            Effect.andThen(Deferred.await(gate)),
            Effect.andThen(script("leaf", "run-late")),
          ),
        ),
      );
      yield* Deferred.await(entered);
      const stop = yield* Effect.forkChild(stopAllUnderRoot("root", "r1"));
      yield* yieldMany;
      expect(fake.calls.filter((call) => call.startsWith("getThreadRecords"))).toEqual([]);
      yield* Deferred.succeed(gate, undefined);
      yield* Fiber.join(admission);
      const result = yield* Fiber.join(stop);
      expect(result.scriptsCancelled).toBe(1);
      expect(stopped).toEqual(["run-late"]);
      expect(yield* jobs.wake("fork-wf:run-late:end")).toBeNull();
    }).pipe(Effect.provide(env(fake, stopped)));
  },
);

it.effect("never touches a stop-all record while the cascade pump drains", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.setMeta("stop-all:root:r1", JSON.stringify({ status: "in_progress" }));
    yield* store.setMeta("stop-all:root:r2", "not json");
    expect(yield* drainPendingCascades()).toBe(0);
    expect(yield* store.getMeta("stop-all:root:r1")).toBe(
      JSON.stringify({ status: "in_progress" }),
    );
    expect(yield* store.getMeta("stop-all:root:r2")).toBe("not json");
    expect(fake.dispatched).toEqual([]);
  }).pipe(Effect.provide(env(fake, stopped)));
});

const walkTask = (id: string, over: object = {}) => ({
  id,
  origin: "app_owned",
  status: "running",
  childThreadId: null,
  result: null,
  ...over,
});

it.effect(
  "walks nested grandchildren and a linked remote agent through the real thread service",
  () => {
    const dispatched: Array<Record<string, unknown>> = [];
    const subagents: Record<string, ReadonlyArray<object>> = {
      root: [
        walkTask("t-lead", { childThreadId: "lead" }),
        walkTask("t-remote", { remoteChild: { environmentId: "environment:peer", threadId: "p" } }),
      ],
      lead: [walkTask("t-leaf", { childThreadId: "leaf" })],
      leaf: [],
    };
    const orchestrator = Layer.mock(OrchestratorV2)({
      getThreadShell: (id) => Effect.succeed(McpToolAccessTestkit.liveThreadShell(id)),
      listAppOwnedChildThreadIds: (id) =>
        Effect.succeed(
          (subagents[id] ?? []).flatMap((task) =>
            (task as { childThreadId: string | null }).childThreadId === null
              ? []
              : [ThreadId.make((task as { childThreadId: string }).childThreadId)],
          ),
        ),
      getThreadRecords: (id) =>
        Effect.succeed({
          thread: {},
          subagents: subagents[id] ?? [],
          runs: [],
          providerThreads: [],
          turnItems: [],
        } as never),
      dispatch: (command) =>
        Effect.sync(() => {
          dispatched.push(command as never);
          return { sequence: 1 } as never;
        }),
    });
    const real = ThreadManagementService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          orchestrator,
          Layer.mock(ProviderSessionManagerV2)({}),
          ServerSettings.layerTest(),
          Layer.mock(CommandReceiptStoreV2)({
            getByCommandId: () => Effect.succeedNone,
          }),
        ),
      ),
    );
    return Effect.gen(function* () {
      yield* seed;
      const result = yield* stopAllUnderRoot("root", "r1");
      expect(result).toMatchObject({ overflow: false, linkedStopping: 1, scriptsLeft: 0 });
      const summary = dispatched.map((command) => [
        command.type,
        command.threadId ?? command.parentThreadId,
        command.taskId ?? null,
      ]);
      expect(summary).toEqual([
        ["thread.stop", "root", null],
        ["thread.stop", "lead", null],
        ["thread.stop", "leaf", null],
        ["delegated_task.remote.complete", "root", "t-remote"],
      ]);
      expect(dispatched.slice(0, 3).every((command) => command.stopDelegatedTasks === false)).toBe(
        true,
      );
    }).pipe(
      Effect.provide(
        Layer.mergeAll(layerWithRoots(["root"]), workflowsLayer, Layer.mock(Workflows)({})).pipe(
          Layer.provideMerge(real),
        ),
      ),
    );
  },
);
