import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  NonNegativeInt,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import type * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import { delegateRequestKey, reserveSlot, whileDispatching } from "./admission.ts";
import { delegateRouted } from "./delegate.ts";
import { MEMBER_TASK_LIMIT } from "./instructions.ts";
import {
  bootPlanRecover,
  handlePlanMetadataUpdate,
  initPlan,
  launchPlanNode,
  planDelegateNamespace,
  planReuseSendIds,
  probeReceipt,
  recoverPlanClaim,
  resetPlanRuntimeForTests,
  updatePlanNode,
  verifyPlanLane,
} from "./plan.ts";
import { buildPlanView } from "./planStore.ts";
import { approvePlanForTest } from "./planV9.testkit.ts";
import { applyMode } from "./membership.ts";
import { ownerSetPlanReview, requestPlanReview } from "./planReview.ts";
import { runRawGit } from "./planVerify.ts";
import { PLAN_LIMITS, PlanView } from "./planWire.ts";
import { Phase3World, member } from "./phase3.testkit.ts";
import { OrchStore } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";

const ROOT = "thread:rec-root";
const CHILD1 = "thread:rec-child-1";
const CHILD2 = "thread:rec-child-2";
const CHILD3 = "thread:rec-child-3";
const decodePlanView = Schema.decodeEffect(PlanView);

class FakeReceiptStore {
  readonly receipts = new Map<string, CommandReceiptStore.CommandReceiptV2>();
  failReads = false;
  onRead: ((commandId: string) => Effect.Effect<void>) | null = null;

  put(commandId: string, status: "accepted" | "rejected", threadId = ROOT) {
    this.receipts.set(commandId, {
      commandId: CommandId.make(commandId),
      threadId: ThreadId.make(threadId),
      commandType: "delegated_task.create",
      acceptedAt: DateTime.makeUnsafe("2026-12-04T00:00:00.000Z"),
      resultSequence: NonNegativeInt.make(1),
      status,
      error: status === "rejected" ? "rejected" : null,
    });
  }

  get layer() {
    const self = this;
    return Layer.mock(CommandReceiptStore.CommandReceiptStoreV2)({
      getByCommandId: (commandId) =>
        Effect.gen(function* () {
          if (self.onRead !== null) yield* self.onRead(commandId);
          if (self.failReads) {
            return yield* new CommandReceiptStore.CommandReceiptStoreReadError({ commandId });
          }
          return Option.fromNullishOr(self.receipts.get(commandId));
        }),
      getProjectByCommandId: () => Effect.succeedNone,
      insertIfAbsent: () => Effect.succeed(true),
      upsert: () => Effect.void,
    });
  }
}

const makeScope = (namespace: string): McpInvocationContext.McpInvocationScope => ({
  environmentId: EnvironmentId.make("environment:test"),
  requestNamespace: namespace,
  thread: {
    threadId: ThreadId.make(ROOT),
    providerSessionId: namespace,
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
});

const vcsLayer = VcsProcess.layer.pipe(Layer.provide(NodeServices.layer));

const git = (cwd: string, args: ReadonlyArray<string>) =>
  runRawGit({ operation: "planRecover.test.git", cwd, args, maxOutputBytes: 1024 * 1024 }).pipe(
    Effect.tap((res) =>
      res.exitCode === 0 ? Effect.void : Effect.die(`git ${args.join(" ")} failed: ${res.stderr}`),
    ),
  );

const makeTempGitWorktree = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const rootDir = yield* fs.makeTempDirectoryScoped({ prefix: "fork-plan-rec-git-" });
  const repoDir = path.join(rootDir, "main");
  const wt1Dir = path.join(rootDir, "lane-wt-1");
  const wt2Dir = path.join(rootDir, "lane-wt-2");
  yield* fs.makeDirectory(repoDir, { recursive: true });
  yield* git(repoDir, ["init", "-b", "main"]);
  yield* git(repoDir, ["config", "user.email", "test@example.com"]);
  yield* git(repoDir, ["config", "user.name", "Test User"]);
  yield* fs.writeFileString(path.join(repoDir, "README.md"), "hello\n");
  yield* git(repoDir, ["add", "README.md"]);
  yield* git(repoDir, ["commit", "-m", "initial"]);
  const baseSha = (yield* git(repoDir, ["rev-parse", "HEAD"])).stdout.toString("ascii").trim();
  yield* git(repoDir, ["worktree", "add", "-b", "lane-1", wt1Dir, "HEAD"]);
  yield* git(repoDir, ["worktree", "add", "-b", "lane-2", wt2Dir, "HEAD"]);
  return {
    repoDir: yield* fs.realPath(repoDir),
    wt1Dir: yield* fs.realPath(wt1Dir),
    wt2Dir: yield* fs.realPath(wt2Dir),
    baseSha,
  };
});

const env = (world: Phase3World, receipts?: FakeReceiptStore) =>
  Layer.mergeAll(
    layerWithRoots([ROOT]),
    world.layer,
    NodeServices.layer,
    vcsLayer,
    ...(receipts === undefined ? [] : [receipts.layer]),
  );

describe("plan claim recovery and server-owned dispatch", () => {
  it.effect("classifies (a) live while reserved or dispatching and keeps claim", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    const receipts = new FakeReceiptStore();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Live Plan",
        nodes: [{ nodeId: "n1", title: "Node 1", kind: "review" }],
      });
      const planId = view.plan!.planId;
      const cmdId = delegateRequestKey(planDelegateNamespace(planId, "n1"), "req-1", false);
      yield* store.plans.claimNode(planId, "n1", {
        launchAttemptId: "la_live1",
        dispatchCommandId: cmdId,
        clientRequestAlias: "caller-1",
        claimRootHead: null,
      });
      const slot = yield* reserveSlot({
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        kind: "local_delegate",
        requestKey: cmdId,
        requestNamespace: planDelegateNamespace(planId, "n1"),
        clientRequestId: "req-1",
      });
      expect(slot._tag).toBe("Reserved");

      // Reserved after restart -> (a) live.
      const res1 = yield* recoverPlanClaim(ROOT, planId, "n1", "la_live1");
      expect(res1.outcome).toBe("live");
      expect((yield* store.plans.getNode(planId, "n1"))?.status).toBe("running");

      // In-process whileDispatching -> (a) live.
      if (slot._tag === "Reserved") {
        const res2 = yield* whileDispatching(
          slot.row,
          recoverPlanClaim(ROOT, planId, "n1", "la_live1"),
        );
        expect(Option.isSome(res2) && res2.value.outcome).toBe("live");
      }
    }).pipe(Effect.provide(env(world, receipts)));
  });

  it.effect(
    "classifies (b) committed on accepted receipt, including failover activeCommandId and null worktree pin",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD2, { worktreePath: null } as never);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Failover Plan",
          nodes: [{ nodeId: "n1", title: "Lane 1", kind: "lane", ownedFiles: ["src/a.ts"] }],
        });
        const planId = view.plan!.planId;
        const originCmd = delegateRequestKey(
          planDelegateNamespace(planId, "n1"),
          "req-origin",
          false,
        );
        const failoverCmd = delegateRequestKey(
          planDelegateNamespace(planId, "n1"),
          "req-attempt2",
          false,
        );
        const task2 = derive.delegatedTaskNode({ commandId: CommandId.make(failoverCmd) });

        yield* store.plans.claimNode(planId, "n1", {
          launchAttemptId: "la_failover",
          dispatchCommandId: originCmd,
          clientRequestAlias: "caller-f",
          claimRootHead: null,
        });
        // Route points activeCommandId to attempt 2 (failover).
        yield* store.claimRoute(
          {
            originCommandId: originCmd,
            rootThreadId: ROOT,
            activeAttempt: 1,
            activeClientRequestId: "req-attempt2",
            activeCommandId: failoverCmd,
            activeReservationId: "res-2",
            targetJson: "{}",
            routeJson: "{}",
          },
          null,
        );
        receipts.put(failoverCmd, "accepted");
        yield* member(CHILD2, ROOT, ROOT, { taskId: task2 });

        const recovered = yield* recoverPlanClaim(ROOT, planId, "n1", "la_failover");
        expect(recovered).toEqual({ outcome: "bound", threadId: CHILD2, taskId: task2 });

        // Child worktreePath was null -> node stays running with worktreePath=null and baseSource=null.
        const boundNode = (yield* store.plans.getNode(planId, "n1"))!;
        expect(boundNode.status).toBe("running");
        expect(boundNode.threadId).toBe(CHILD2);
        expect(boundNode.worktreePath).toBeNull();
        expect(boundNode.baseSource).toBeNull();

        // Deferred thread.metadata-updated pins worktreePath and records honest base_source='unknown'.
        yield* handlePlanMetadataUpdate({
          rootThreadId: ROOT,
          planId,
          nodeId: "n1",
          threadId: CHILD2,
          worktreePath: "/tmp/wt-lane-1",
        });
        const pinned = (yield* store.plans.getNode(planId, "n1"))!;
        expect(pinned.worktreePath).toBe("/tmp/wt-lane-1");
        expect(pinned.baseSource).toBe("unknown");
        expect(pinned.baseCommitSha).toBeNull();
      }).pipe(Effect.provide(env(world, receipts)));
    },
  );

  it.effect(
    "classifies (c) confirmed pre-dispatch failures including stranded dispatching route with released reservation",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Release Plan",
          nodes: [
            { nodeId: "rejected", title: "Rejected", kind: "review" },
            { nodeId: "refused", title: "Refused", kind: "review" },
            { nodeId: "empty", title: "Empty", kind: "review" },
            { nodeId: "stranded", title: "Stranded", kind: "review" },
          ],
        });
        const planId = view.plan!.planId;

        // 1. Rejected receipt.
        const cmdRej = delegateRequestKey(planDelegateNamespace(planId, "rejected"), "r1", false);
        yield* store.plans.claimNode(planId, "rejected", {
          launchAttemptId: "la_rej",
          dispatchCommandId: cmdRej,
          clientRequestAlias: null,
          claimRootHead: null,
        });
        receipts.put(cmdRej, "rejected");
        expect((yield* recoverPlanClaim(ROOT, planId, "rejected", "la_rej")).outcome).toBe(
          "released",
        );

        // 2. Refused route.
        const cmdRef = delegateRequestKey(planDelegateNamespace(planId, "refused"), "r2", false);
        yield* store.plans.claimNode(planId, "refused", {
          launchAttemptId: "la_ref",
          dispatchCommandId: cmdRef,
          clientRequestAlias: null,
          claimRootHead: null,
        });
        yield* store.claimRoute(
          {
            originCommandId: cmdRef,
            rootThreadId: ROOT,
            activeAttempt: 0,
            activeClientRequestId: "r2",
            activeCommandId: cmdRef,
            activeReservationId: "res-ref",
            targetJson: "{}",
            routeJson: "{}",
          },
          null,
        );
        yield* store.refuseRoute(cmdRef, 0, "[]");
        expect((yield* recoverPlanClaim(ROOT, planId, "refused", "la_ref")).outcome).toBe(
          "released",
        );

        // 3. Crash before reserveSlot (no route, no reservation).
        const cmdEmpty = delegateRequestKey(planDelegateNamespace(planId, "empty"), "r3", false);
        yield* store.plans.claimNode(planId, "empty", {
          launchAttemptId: "la_empty",
          dispatchCommandId: cmdEmpty,
          clientRequestAlias: null,
          claimRootHead: null,
        });
        expect((yield* recoverPlanClaim(ROOT, planId, "empty", "la_empty")).outcome).toBe(
          "released",
        );

        // 4. Stranded dispatching route + abandoned/released reservation + absent receipt -> (c) released!
        const cmdStranded = delegateRequestKey(
          planDelegateNamespace(planId, "stranded"),
          "r4",
          false,
        );
        yield* store.plans.claimNode(planId, "stranded", {
          launchAttemptId: "la_stranded",
          dispatchCommandId: cmdStranded,
          clientRequestAlias: "alias-s",
          claimRootHead: null,
        });
        const slot = yield* reserveSlot({
          rootThreadId: ROOT,
          parentThreadId: ROOT,
          kind: "local_delegate",
          requestKey: cmdStranded,
          requestNamespace: planDelegateNamespace(planId, "stranded"),
          clientRequestId: "r4",
        });
        if (slot._tag !== "Reserved") throw new Error("expected reservation");
        yield* store.claimRoute(
          {
            originCommandId: cmdStranded,
            rootThreadId: ROOT,
            activeAttempt: 0,
            activeClientRequestId: "r4",
            activeCommandId: cmdStranded,
            activeReservationId: slot.row.id,
            targetJson: "{}",
            routeJson: "{}",
          },
          null,
        );
        yield* store.abandonReservation(slot.row.id, slot.row.createdAt);
        expect((yield* store.getRoute(cmdStranded))?.state).toBe("dispatching");
        expect((yield* store.getReservation(slot.row.id))?.state).toBe("released");

        const resStranded = yield* recoverPlanClaim(ROOT, planId, "stranded", "la_stranded");
        expect(resStranded.outcome).toBe("released");
        const afterStranded = (yield* store.plans.getNode(planId, "stranded"))!;
        expect(afterStranded.status).toBe("pending");
        expect(afterStranded.launchAttemptId).toBeNull();
        expect(afterStranded.dispatchCommandId).toBeNull();
        expect(afterStranded.clientRequestAlias).toBeNull();
      }).pipe(Effect.provide(env(world, receipts)));
    },
  );

  it.effect(
    "never releases a claim on store_error or missing receipt store, then releases once readable",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Store Error Plan",
          nodes: [{ nodeId: "n1", title: "Node 1", kind: "review" }],
        });
        const planId = view.plan!.planId;
        const cmdId = delegateRequestKey(planDelegateNamespace(planId, "n1"), "r-err", false);
        yield* store.plans.claimNode(planId, "n1", {
          launchAttemptId: "la_err",
          dispatchCommandId: cmdId,
          clientRequestAlias: null,
          claimRootHead: null,
        });

        // Missing receipt store fails closed to store_error.
        expect(yield* probeReceipt(cmdId)).toBe("store_error");

        // Explicit failing receipt store keeps claim.
        receipts.failReads = true;
        const unknown = yield* recoverPlanClaim(ROOT, planId, "n1", "la_err").pipe(
          Effect.provide(receipts.layer),
        );
        expect(unknown).toEqual({ outcome: "unknown", reason: "store_error" });
        expect((yield* store.plans.getNode(planId, "n1"))?.status).toBe("running");

        // Once reads recover and return absent, bootPlanRecover releases cleanly.
        receipts.failReads = false;
        yield* bootPlanRecover().pipe(Effect.provide(receipts.layer));
        expect((yield* store.plans.getNode(planId, "n1"))?.status).toBe("pending");
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect(
    "isolates caller keys across nodes and keeps stable planNamespace across provider session reconnect",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1).idle(CHILD2);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Namespace Plan",
          nodes: [
            { nodeId: "a", title: "Review A", kind: "review" },
            { nodeId: "b", title: "Review B", kind: "review" },
          ],
        });
        const planId = view.plan!.planId;
        const calls: Array<{ readonly ns: string; readonly key: string; readonly task: string }> =
          [];

        // Same caller clientRequestId on two different nodes produces distinct server-owned namespaces & commandIds.
        yield* launchPlanNode({
          scope: makeScope("session-1"),
          rootThreadId: ROOT,
          callerKind: "root",
          planNodeId: "a",
          task: "Do A",
          clientRequestId: "shared-caller-key",
          dispatch: ({ planScope, clientRequestId, task }) =>
            Effect.sync(() => {
              calls.push({ ns: planScope.requestNamespace, key: clientRequestId, task });
              return { childThreadId: CHILD1, taskId: "task-a", raw: { ok: "a" } };
            }),
        });
        yield* launchPlanNode({
          scope: makeScope("session-1"),
          rootThreadId: ROOT,
          callerKind: "root",
          planNodeId: "b",
          task: "Do B",
          clientRequestId: "shared-caller-key",
          dispatch: ({ planScope, clientRequestId, task }) =>
            Effect.sync(() => {
              calls.push({ ns: planScope.requestNamespace, key: clientRequestId, task });
              return { childThreadId: CHILD2, taskId: "task-b", raw: { ok: "b" } };
            }),
        });

        expect(calls).toHaveLength(2);
        expect(calls[0]!.ns).toBe(`fork-plan:${planId}:a`);
        expect(calls[1]!.ns).toBe(`fork-plan:${planId}:b`);
        expect(calls[0]!.key).not.toBe(calls[1]!.key);
        expect(calls[0]!.task).toContain("## Plan Scope: a (Review A)");
        expect(calls[0]!.task).toContain("Do A");

        // Replaying node A after a provider-session reconnect (new scope.requestNamespace) reuses the exact same namespace and key!
        const replayCalls: Array<{ readonly ns: string; readonly key: string }> = [];
        yield* launchPlanNode({
          scope: makeScope("session-reconnected-999"),
          rootThreadId: ROOT,
          callerKind: "root",
          planNodeId: "a",
          task: "Do A",
          clientRequestId: "shared-caller-key",
          dispatch: ({ planScope, clientRequestId }) =>
            Effect.sync(() => {
              replayCalls.push({ ns: planScope.requestNamespace, key: clientRequestId });
              return { childThreadId: CHILD1, taskId: "task-a", raw: { ok: "a-replay" } };
            }),
        });
        expect(replayCalls).toEqual([{ ns: calls[0]!.ns, key: calls[0]!.key }]);
        expect((yield* store.plans.getNode(planId, "a"))?.clientRequestAlias).toBe(
          "shared-caller-key",
        );
      }).pipe(Effect.provide(env(world, receipts)));
    },
  );

  it.effect(
    "serializes replay against stale Recover probes via dispatch_epoch and inFlightLaunches",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Race Plan",
          nodes: [{ nodeId: "a", title: "Review A", kind: "review" }],
        });
        const planId = view.plan!.planId;
        const cmdId = delegateRequestKey(planDelegateNamespace(planId, "a"), "plan:race", false);
        yield* store.plans.claimNode(planId, "a", {
          launchAttemptId: "la_race",
          dispatchCommandId: cmdId,
          clientRequestAlias: "caller-race",
          claimRootHead: null,
        });

        const probeStarted = yield* Deferred.make<void>();
        const allowProbeFinish = yield* Deferred.make<void>();
        const racingReceiptLayer = Layer.mock(CommandReceiptStore.CommandReceiptStoreV2)({
          getByCommandId: () =>
            Deferred.succeed(probeStarted, undefined).pipe(
              Effect.andThen(Deferred.await(allowProbeFinish)),
              Effect.as(Option.none()),
            ),
          getProjectByCommandId: () => Effect.succeedNone,
          insertIfAbsent: () => Effect.succeed(true),
          upsert: () => Effect.void,
        });

        // Recover takes snapshot at epoch 1 and pauses inside probeReceipt.
        const recoverFiber = yield* recoverPlanClaim(ROOT, planId, "a", "la_race").pipe(
          Effect.provide(racingReceiptLayer),
          Effect.forkChild({ startImmediately: true }),
        );
        yield* Deferred.await(probeStarted);

        // Replay starts (bumping epoch to 2) and binds CHILD1.
        yield* launchPlanNode({
          scope: makeScope("session-2"),
          rootThreadId: ROOT,
          callerKind: "root",
          planNodeId: "a",
          task: "Do A",
          clientRequestId: "caller-race",
          dispatch: () => Effect.succeed({ childThreadId: CHILD1, taskId: "task-a", raw: "ok" }),
        });

        // Let stale Recover resume and see absent -> its commit MUST be a no-op!
        yield* Deferred.succeed(allowProbeFinish, undefined);
        const recoverOutcome = yield* Fiber.join(recoverFiber);
        expect(recoverOutcome.outcome).toBe("noop");
        const node = (yield* store.plans.getNode(planId, "a"))!;
        expect(node.status).toBe("running");
        expect(node.threadId).toBe(CHILD1);
        expect(node.dispatchEpoch).toBe(2);
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect(
    "clears inFlightLaunches on pre-dispatch interruption and claim-transaction failure so recover is never stranded",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const realStore = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Interrupt Plan",
          nodes: [
            { nodeId: "a", title: "Review A", kind: "review" },
            { nodeId: "b", title: "Review B", kind: "review" },
            { nodeId: "c", title: "Review C", kind: "review" },
          ],
        });
        const planId = view.plan!.planId;

        // 1. Interrupt fiber AFTER claim commits and BEFORE dispatch starts while receipts are temporarily unreadable.
        receipts.failReads = true;
        const enteredPreDispatch = yield* Deferred.make<void>();
        const holdPreDispatch = yield* Deferred.make<void>();
        let dispatchCalled = false;

        const fiber = yield* launchPlanNode({
          scope: makeScope("session-int"),
          rootThreadId: ROOT,
          callerKind: "root",
          planNodeId: "a",
          task: "Do A",
          clientRequestId: "req-int-a",
          hooks: {
            beforeDispatch: () =>
              Deferred.succeed(enteredPreDispatch, undefined).pipe(
                Effect.andThen(Deferred.await(holdPreDispatch)),
              ),
          },
          dispatch: () =>
            Effect.sync(() => {
              dispatchCalled = true;
              return { childThreadId: CHILD1, taskId: "task-a", raw: "ok" };
            }),
        }).pipe(Effect.forkChild({ startImmediately: true }));

        yield* Deferred.await(enteredPreDispatch);
        const claimedBeforeInterrupt = (yield* realStore.plans.getNode(planId, "a"))!;
        expect(claimedBeforeInterrupt.status).toBe("running");
        expect(claimedBeforeInterrupt.launchAttemptId).not.toBeNull();

        yield* Fiber.interrupt(fiber);
        expect(dispatchCalled).toBe(false);

        // Once receipt store is readable, recoverPlanClaim MUST NOT return "live" — it releases cleanly!
        receipts.failReads = false;
        const recovered = yield* recoverPlanClaim(
          ROOT,
          planId,
          "a",
          claimedBeforeInterrupt.launchAttemptId!,
        );
        expect(recovered.outcome).toBe("released");
        expect((yield* realStore.plans.getNode(planId, "a"))?.status).toBe("pending");

        // 2. Failure inside claim transaction (MEMBER_TASK_LIMIT rejection on replay) never strands inFlightLaunches.
        const cmdB = delegateRequestKey(planDelegateNamespace(planId, "b"), "req-b", false);
        yield* realStore.plans.claimNode(planId, "b", {
          launchAttemptId: "la_replay_oversize",
          dispatchCommandId: cmdB,
          clientRequestAlias: "alias-b",
          claimRootHead: null,
        });
        const oversizeReplay = yield* Effect.exit(
          launchPlanNode({
            scope: makeScope("session-oversize"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "b",
            task: "x".repeat(MEMBER_TASK_LIMIT - 10),
            clientRequestId: "alias-b",
            dispatch: () => Effect.succeed({ childThreadId: CHILD1, taskId: "task-b", raw: "ok" }),
          }),
        );
        expect(Exit.isFailure(oversizeReplay)).toBe(true);
        const recoverB = yield* recoverPlanClaim(ROOT, planId, "b", "la_replay_oversize");
        expect(recoverB.outcome).toBe("released");

        // 3. Injected failure after claimNode inside claim transaction rolls back cleanly without stranding inFlightLaunches.
        let snapshotCalls = 0;
        const failingStore: OrchStore["Service"] = {
          ...realStore,
          plans: {
            ...realStore.plans,
            getSnapshot: (id) => {
              snapshotCalls += 1;
              if (snapshotCalls === 2) {
                return Effect.fail({
                  _tag: "OrchStoreError",
                  message: "injected post-claim snapshot failure",
                } as never);
              }
              return realStore.plans.getSnapshot(id);
            },
          },
        };
        const failedClaim = yield* Effect.exit(
          launchPlanNode({
            scope: makeScope("session-fail"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "c",
            task: "Do C",
            clientRequestId: "alias-c",
            dispatch: () => Effect.succeed({ childThreadId: CHILD1, taskId: "task-c", raw: "ok" }),
          }).pipe(Effect.provideService(OrchStore, failingStore)),
        );
        expect(Exit.isFailure(failedClaim)).toBe(true);
        expect((yield* realStore.plans.getNode(planId, "c"))?.status).toBe("pending");
        const retryOk = yield* launchPlanNode({
          scope: makeScope("session-fail"),
          rootThreadId: ROOT,
          callerKind: "root",
          planNodeId: "c",
          task: "Do C",
          clientRequestId: "alias-c",
          dispatch: () => Effect.succeed({ childThreadId: CHILD1, taskId: "task-c", raw: "ok" }),
        });
        expect(retryOk).toBe("ok");
      }).pipe(Effect.provide(env(world, receipts)));
    },
  );

  it.effect(
    "preserves an explicitly pinned manual base across replay settlement so verification does not return base_unknown",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { repoDir, wt1Dir, baseSha } = yield* makeTempGitWorktree;
        world.idle(ROOT, { worktreePath: repoDir } as never);
        world.idle(CHILD1, { worktreePath: wt1Dir } as never);

        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Replay Base Preservation",
            nodes: [{ nodeId: "lane-a", title: "Lane A", kind: "lane", ownedFiles: ["src/**"] }],
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);

          // 1. Initial launch settles with baseSource: "unknown".
          yield* launchPlanNode({
            scope: makeScope("session-1"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "lane-a",
            task: "Build A",
            clientRequestId: "req-lane-a",
            dispatch: () => Effect.succeed({ childThreadId: CHILD1, taskId: "task-a", raw: "ok" }),
          });
          const settled = (yield* store.plans.getNode(planId, "lane-a"))!;
          expect(settled.worktreePath).toBe(wt1Dir);
          expect(settled.baseSource).toBe("unknown");

          // 2. Pin manual base via updatePlanNode.
          const pinned = yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane-a",
            baseRef: baseSha,
          });
          expect(pinned.node.baseSource).toBe("manual");
          expect(pinned.node.baseCommitSha).toBe(baseSha);

          // 3. Replay launchPlanNode with the same clientRequestId returning the same child & worktree.
          yield* launchPlanNode({
            scope: makeScope("session-2"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "lane-a",
            task: "Build A",
            clientRequestId: "req-lane-a",
            dispatch: () =>
              Effect.succeed({ childThreadId: CHILD1, taskId: "task-a", raw: "ok-replay" }),
          });

          const afterReplay = (yield* store.plans.getNode(planId, "lane-a"))!;
          expect(afterReplay.baseSource).toBe("manual");
          expect(afterReplay.baseCommitSha).toBe(baseSha);
          expect(afterReplay.worktreePath).toBe(wt1Dir);

          // 4. Commit a change and verify lane — MUST succeed without returning base_unknown!
          yield* fs.makeDirectory(path.join(wt1Dir, "src"), { recursive: true });
          yield* fs.writeFileString(path.join(wt1Dir, "src/a.ts"), "export const a = 1;\n");
          yield* git(wt1Dir, ["add", "src/a.ts"]);
          yield* git(wt1Dir, ["commit", "-m", "add a"]);

          const verified = yield* verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "lane-a",
            markDone: true,
          });
          expect(verified.verify.ok).toBe(true);
          expect(verified.verify.done).toBe(true);
        }).pipe(Effect.provide(env(world, receipts)));
      }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, vcsLayer)));
    },
  );

  it.effect(
    "refuses to record non-isolated worktrees (root, project, or another running lane) on settlement, recover, and metadata pin",
    () => {
      resetPlanRuntimeForTests();
      const PROJECT_ID = ProjectId.make("project:iso-check");
      const world = new Phase3World().idle(ROOT).idle(CHILD1).idle(CHILD2).idle(CHILD3);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const { repoDir, wt1Dir } = yield* makeTempGitWorktree;
        world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repoDir } as never);
        const projectLayer = Layer.mock(ProjectService.ProjectService)({
          getById: () => Effect.succeedSome({ id: PROJECT_ID, workspaceRoot: repoDir } as never),
        });

        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Isolation Bind Plan",
            nodes: [
              { nodeId: "lane-settle", title: "Settle", kind: "lane", ownedFiles: ["a.ts"] },
              { nodeId: "lane-recover", title: "Recover", kind: "lane", ownedFiles: ["b.ts"] },
              { nodeId: "lane-meta", title: "Meta", kind: "lane", ownedFiles: ["c.ts"] },
              { nodeId: "lane-other", title: "Other", kind: "lane", ownedFiles: ["d.ts"] },
            ],
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);

          // Occupy wt1Dir with another running lane.
          yield* store.plans.claimNode(planId, "lane-other", {
            launchAttemptId: "la_other",
            dispatchCommandId: "cmd-other",
            clientRequestAlias: null,
            claimRootHead: null,
            threadId: "thread:other-runner",
            taskId: "task-other",
            worktreePath: wt1Dir,
            baseCommitSha: null,
            baseSource: "unknown",
          });

          // 1. Settlement bind with child on root/project checkout -> thread bound, worktreePath stays null.
          world.idle(CHILD1, { projectId: PROJECT_ID, worktreePath: repoDir } as never);
          world.idle(CHILD3, { projectId: PROJECT_ID, worktreePath: repoDir } as never);
          yield* launchPlanNode({
            scope: makeScope("session-iso"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "lane-settle",
            task: "Do settle",
            dispatch: () => Effect.succeed({ childThreadId: CHILD1, taskId: "task-s", raw: "ok" }),
          });
          const settledNode = (yield* store.plans.getNode(planId, "lane-settle"))!;
          expect(settledNode.threadId).toBe(CHILD1);
          expect(settledNode.worktreePath).toBeNull();
          expect(settledNode.baseSource).toBeNull();

          // 2. Recover bind with child sharing another running lane's worktree -> thread bound, worktreePath stays null.
          world.idle(CHILD2, { projectId: PROJECT_ID, worktreePath: wt1Dir } as never);
          const recCmd = delegateRequestKey(
            planDelegateNamespace(planId, "lane-recover"),
            "req-rec",
            false,
          );
          const recTask = derive.delegatedTaskNode({ commandId: CommandId.make(recCmd) });
          yield* store.plans.claimNode(planId, "lane-recover", {
            launchAttemptId: "la_rec_iso",
            dispatchCommandId: recCmd,
            clientRequestAlias: null,
            claimRootHead: null,
          });
          receipts.put(recCmd, "accepted");
          yield* member(CHILD2, ROOT, ROOT, { taskId: recTask });
          const recOut = yield* recoverPlanClaim(ROOT, planId, "lane-recover", "la_rec_iso");
          expect(recOut.outcome).toBe("bound");
          const recoveredNode = (yield* store.plans.getNode(planId, "lane-recover"))!;
          expect(recoveredNode.threadId).toBe(CHILD2);
          expect(recoveredNode.worktreePath).toBeNull();

          // 3. Metadata pin with root checkout or another running lane's worktree MUST NOT record worktreePath.
          yield* store.plans.claimNode(planId, "lane-meta", {
            launchAttemptId: "la_meta_iso",
            dispatchCommandId: "cmd-meta-iso",
            clientRequestAlias: null,
            claimRootHead: null,
            threadId: CHILD3,
            taskId: "task-meta",
          });
          yield* handlePlanMetadataUpdate({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane-meta",
            threadId: CHILD3,
            worktreePath: repoDir,
          });
          expect((yield* store.plans.getNode(planId, "lane-meta"))?.worktreePath).toBeNull();
          yield* handlePlanMetadataUpdate({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane-meta",
            threadId: CHILD3,
            worktreePath: wt1Dir,
          });
          expect((yield* store.plans.getNode(planId, "lane-meta"))?.worktreePath).toBeNull();
        }).pipe(Effect.provide(Layer.mergeAll(env(world, receipts), projectLayer)));
      }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, vcsLayer)));
    },
  );

  it.effect(
    "checks expectedRevision before state checks, refuses fileless lane without allowEmpty, and delegates fileless build/seam/allowEmpty lane",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Eligibility and Revision Plan",
          nodes: [
            { nodeId: "rev-ready", title: "Ready Review", kind: "review" },
            {
              nodeId: "rev-blocked",
              title: "Blocked Review",
              kind: "review",
              dependsOn: ["rev-ready"],
            },
            { nodeId: "seam-empty", title: "Fileless Seam", kind: "seam" },
            { nodeId: "lane-empty", title: "Fileless Lane", kind: "lane" },
            {
              nodeId: "lane-allow-empty",
              title: "Allow Empty Lane",
              kind: "lane",
              allowEmpty: true,
            },
            { nodeId: "build-empty", title: "Fileless Build", kind: "build" },
          ],
        });
        const planId = view.plan!.planId;

        // Fileless lane without allowEmpty is refused even before plan approval.
        const refusedLane = yield* Effect.exit(
          launchPlanNode({
            scope: makeScope("session-elig"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "lane-empty",
            task: "Do work",
            dispatch: () => Effect.succeed({ childThreadId: CHILD1, taskId: "t", raw: "ok" }),
          }),
        );
        expect(Exit.isFailure(refusedLane)).toBe(true);
        if (Exit.isFailure(refusedLane)) {
          expect(String(refusedLane.cause)).toContain("PlanInvalid");
        }

        // Fileless seam, build, and allowEmpty lane are eligible work nodes and launch once approved.
        yield* approvePlanForTest(ROOT, planId);
        for (const id of ["seam-empty", "build-empty", "lane-allow-empty"] as const) {
          const ok = yield* launchPlanNode({
            scope: makeScope("session-elig"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: id,
            task: `Work on ${id}`,
            dispatch: () => Effect.succeed({ childThreadId: CHILD1, taskId: `t-${id}`, raw: id }),
          });
          expect(ok).toBe(id);
          const done = yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: id,
            status: "done",
            notes: "reported done",
          });
          expect(done.node.doneVia).toBe("report");
        }

        // Stale expectedRevision beats not-ready state check.
        const staleNotReady = yield* Effect.exit(
          launchPlanNode({
            scope: makeScope("session-elig"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "rev-blocked",
            expectedRevision: 999,
            task: "Blocked",
            dispatch: () => Effect.succeed({ childThreadId: CHILD1, taskId: "t", raw: "ok" }),
          }),
        );
        expect(Exit.isFailure(staleNotReady)).toBe(true);
        if (Exit.isFailure(staleNotReady)) {
          expect(String(staleNotReady.cause)).toContain("PlanStale");
        }

        // Matching expectedRevision succeeds on ready fileless review node.
        const revNode = (yield* store.plans.getNode(planId, "rev-ready"))!;
        const launched = yield* launchPlanNode({
          scope: makeScope("session-elig"),
          rootThreadId: ROOT,
          callerKind: "root",
          planNodeId: "rev-ready",
          expectedRevision: revNode.revision,
          task: "Review it",
          dispatch: () => Effect.succeed({ childThreadId: CHILD1, taskId: "t1", raw: "ok-rev" }),
        });
        expect(launched).toBe("ok-rev");

        // Stale expectedRevision beats already-running state check too.
        const staleRunning = yield* Effect.exit(
          launchPlanNode({
            scope: makeScope("session-elig"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "rev-ready",
            expectedRevision: revNode.revision,
            task: "Review again",
            dispatch: () => Effect.succeed({ childThreadId: CHILD1, taskId: "t1", raw: "ok" }),
          }),
        );
        expect(Exit.isFailure(staleRunning)).toBe(true);
        if (Exit.isFailure(staleRunning)) {
          expect(String(staleRunning.cause)).toContain("PlanStale");
        }
      }).pipe(Effect.provide(env(world, receipts)));
    },
  );

  it.effect(
    "pins preflight planId across launchPlanNode when planId is omitted and active plan is replaced before claim",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const { repoDir, wt1Dir } = yield* makeTempGitWorktree;
        world.idle(ROOT, { worktreePath: repoDir } as never);
        world.idle(CHILD1, { worktreePath: wt1Dir } as never);

        yield* Effect.gen(function* () {
          const realStore = yield* OrchStore;
          const initial = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Original Launch Plan",
            nodes: [{ nodeId: "lane-a", title: "Lane A", kind: "lane", ownedFiles: ["src/a.ts"] }],
          });
          const firstPlanId = initial.plan!.planId;
          const firstRevision = initial.nodes[0]!.revision;
          yield* approvePlanForTest(ROOT, firstPlanId);

          const pausedBeforeClaim = yield* Deferred.make<void>();
          const allowClaim = yield* Deferred.make<void>();
          let lockCount = 0;
          const pausingStore: OrchStore["Service"] = {
            ...realStore,
            withPlanLock: (rootThreadId, eff) => {
              lockCount += 1;
              const call = lockCount;
              if (call === 2) {
                return Deferred.succeed(pausedBeforeClaim, undefined).pipe(
                  Effect.andThen(Deferred.await(allowClaim)),
                  Effect.andThen(realStore.withPlanLock(rootThreadId, eff)),
                );
              }
              return realStore.withPlanLock(rootThreadId, eff);
            },
          };

          let dispatchCalls = 0;
          const launchFiber = yield* launchPlanNode({
            scope: makeScope("session-pin"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "lane-a",
            expectedRevision: firstRevision,
            task: "Build A",
            dispatch: () =>
              Effect.sync(() => {
                dispatchCalls += 1;
                return { childThreadId: CHILD1, taskId: "task-a", raw: "ok" };
              }),
          }).pipe(
            Effect.provideService(OrchStore, pausingStore),
            Effect.exit,
            Effect.forkChild({ startImmediately: true }),
          );

          yield* Deferred.await(pausedBeforeClaim);
          const replacement = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Replacement Launch Plan",
            replace: true,
            nodes: [
              {
                nodeId: "lane-a",
                title: "Lane A Replacement",
                kind: "lane",
                ownedFiles: ["src/a.ts"],
              },
            ],
          });
          expect(replacement.plan!.planId).not.toBe(firstPlanId);
          expect(replacement.nodes[0]!.revision).toBe(firstRevision);

          yield* Deferred.succeed(allowClaim, undefined);
          const launchExit = yield* Fiber.join(launchFiber);
          expect(Exit.isFailure(launchExit)).toBe(true);
          if (Exit.isFailure(launchExit)) {
            expect(String(launchExit.cause)).toContain("PlanStale");
          }
          expect(dispatchCalls).toBe(0);
          expect((yield* realStore.plans.getNode(replacement.plan!.planId, "lane-a"))?.status).toBe(
            "pending",
          );
        }).pipe(Effect.provide(env(world, receipts)));
      }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, vcsLayer)));
    },
  );

  it.effect(
    "keeps inFlightLaunches held across successful settlement shell read until binding commits",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const pausedInSettle = yield* Deferred.make<void>();
        const releaseSettle = yield* Deferred.make<void>();
        let pauseChildShell = true;
        const pausingThreads = Layer.mock(ThreadManagementService.ThreadManagementService)({
          getThreadShell: (id) => {
            if (pauseChildShell && id === CHILD1) {
              pauseChildShell = false;
              return Deferred.succeed(pausedInSettle, undefined).pipe(
                Effect.andThen(Deferred.await(releaseSettle)),
                Effect.as(world.shellOf(id)),
              );
            }
            return Effect.succeed(world.shellOf(id));
          },
          getThreadRecords: () =>
            Effect.succeed({ subagents: [], runs: [], messages: [] } as never),
        });

        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Settle InFlight Plan",
            nodes: [{ nodeId: "rev-a", title: "Review A", kind: "review" }],
          });
          const planId = view.plan!.planId;

          let dispatchCalls = 0;
          const firstFiber = yield* launchPlanNode({
            scope: makeScope("session-settle-1"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "rev-a",
            task: "Review A",
            clientRequestId: "same-key-settle",
            dispatch: () =>
              Effect.sync(() => {
                dispatchCalls += 1;
                return { childThreadId: CHILD1, taskId: "task-a", raw: "ok-1" };
              }),
          }).pipe(Effect.forkChild({ startImmediately: true }));

          yield* Deferred.await(pausedInSettle);
          const attemptId = (yield* store.plans.getNode(planId, "rev-a"))!.launchAttemptId!;

          // Same-key replay while settlement is paused MUST fail with in-flight error without re-dispatching.
          const replayExit = yield* Effect.exit(
            launchPlanNode({
              scope: makeScope("session-settle-2"),
              rootThreadId: ROOT,
              callerKind: "root",
              planNodeId: "rev-a",
              task: "Review A",
              clientRequestId: "same-key-settle",
              dispatch: () =>
                Effect.sync(() => {
                  dispatchCalls += 1;
                  return { childThreadId: CHILD1, taskId: "task-a", raw: "ok-2" };
                }),
            }),
          );
          expect(Exit.isFailure(replayExit)).toBe(true);
          if (Exit.isFailure(replayExit)) {
            expect(String(replayExit.cause)).toContain(`launch ${attemptId} is still in flight`);
          }
          expect(dispatchCalls).toBe(1);
          expect((yield* store.plans.getNode(planId, "rev-a"))?.dispatchEpoch).toBe(1);

          yield* Deferred.succeed(releaseSettle, undefined);
          expect(yield* Fiber.join(firstFiber)).toBe("ok-1");

          const bound = (yield* store.plans.getNode(planId, "rev-a"))!;
          expect(bound.threadId).toBe(CHILD1);
          expect(bound.dispatchEpoch).toBe(1);
          // inFlightLaunches is empty afterwards so recoverPlanClaim sees already_bound (not live).
          const rec = yield* recoverPlanClaim(ROOT, planId, "rev-a", attemptId);
          expect(rec).toEqual({ outcome: "already_bound", threadId: CHILD1 });
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              layerWithRoots([ROOT]),
              pausingThreads,
              receipts.layer,
              NodeServices.layer,
              vcsLayer,
            ),
          ),
        );
      });
    },
  );

  it.effect(
    "does not record worktree_path on settlement, recover, or metadata pin when root shell read fails",
    () => {
      resetPlanRuntimeForTests();
      const PROJECT_ID = ProjectId.make("project:fail-root-rec");
      const world = new Phase3World().idle(ROOT).idle(CHILD1).idle(CHILD2).idle(CHILD3);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const { repoDir, wt1Dir } = yield* makeTempGitWorktree;
        world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repoDir } as never);
        world.idle(CHILD1, { projectId: PROJECT_ID, worktreePath: wt1Dir } as never);
        world.idle(CHILD2, { projectId: PROJECT_ID, worktreePath: wt1Dir } as never);
        world.idle(CHILD3, { projectId: PROJECT_ID, worktreePath: wt1Dir } as never);

        let failRootShell = false;
        const flakeyThreads = Layer.mock(ThreadManagementService.ThreadManagementService)({
          getThreadShell: (id) =>
            failRootShell && id === ROOT
              ? Effect.fail(new Error("root shell unreadable") as never)
              : Effect.succeed(world.shellOf(id)),
          getThreadRecords: () =>
            Effect.succeed({ subagents: [], runs: [], messages: [] } as never),
        });
        const projectLayer = Layer.mock(ProjectService.ProjectService)({
          getById: () => Effect.succeedSome({ id: PROJECT_ID, workspaceRoot: repoDir } as never),
        });

        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Root Failure Plan",
            nodes: [
              { nodeId: "lane-settle", title: "Settle", kind: "lane", ownedFiles: ["a.ts"] },
              { nodeId: "lane-recover", title: "Recover", kind: "lane", ownedFiles: ["b.ts"] },
              { nodeId: "lane-meta", title: "Meta", kind: "lane", ownedFiles: ["c.ts"] },
            ],
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);

          // 1. Settlement bind: fail root shell right after resolveRootHead succeeds (during dispatch).
          yield* launchPlanNode({
            scope: makeScope("session-rf"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "lane-settle",
            task: "Do settle",
            dispatch: () =>
              Effect.sync(() => {
                failRootShell = true;
                return { childThreadId: CHILD1, taskId: "task-s", raw: "ok" };
              }),
          });
          const settled = (yield* store.plans.getNode(planId, "lane-settle"))!;
          expect(settled.threadId).toBe(CHILD1);
          expect(settled.worktreePath).toBeNull();
          expect(settled.baseSource).toBeNull();

          // 2. Recover bind while root shell fails -> binds threadId, leaves worktreePath null.
          const recCmd = delegateRequestKey(
            planDelegateNamespace(planId, "lane-recover"),
            "req-rf",
            false,
          );
          const recTask = derive.delegatedTaskNode({ commandId: CommandId.make(recCmd) });
          yield* store.plans.claimNode(planId, "lane-recover", {
            launchAttemptId: "la_rf_rec",
            dispatchCommandId: recCmd,
            clientRequestAlias: null,
            claimRootHead: null,
          });
          receipts.put(recCmd, "accepted");
          yield* member(CHILD2, ROOT, ROOT, { taskId: recTask });
          const recOut = yield* recoverPlanClaim(ROOT, planId, "lane-recover", "la_rf_rec");
          expect(recOut.outcome).toBe("bound");
          const recovered = (yield* store.plans.getNode(planId, "lane-recover"))!;
          expect(recovered.threadId).toBe(CHILD2);
          expect(recovered.worktreePath).toBeNull();

          // 3. handlePlanMetadataUpdate while root shell fails -> does NOT record worktreePath.
          yield* store.plans.claimNode(planId, "lane-meta", {
            launchAttemptId: "la_rf_meta",
            dispatchCommandId: "cmd-rf-meta",
            clientRequestAlias: null,
            claimRootHead: null,
            threadId: CHILD3,
            taskId: "task-meta",
          });
          yield* handlePlanMetadataUpdate({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane-meta",
            threadId: CHILD3,
            worktreePath: wt1Dir,
          });
          expect((yield* store.plans.getNode(planId, "lane-meta"))?.worktreePath).toBeNull();
          failRootShell = false;
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              layerWithRoots([ROOT]),
              flakeyThreads,
              projectLayer,
              receipts.layer,
              NodeServices.layer,
              vcsLayer,
            ),
          ),
        );
      }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, vcsLayer)));
    },
  );

  it.effect(
    "preserves newer replay dispatchEpoch in inFlightLaunches when older failed launch finalizes",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1);
      return Effect.gen(function* () {
        const probeEntered = yield* Deferred.make<void>();
        const releaseProbe = yield* Deferred.make<void>();
        let probeCalls = 0;
        const pausingReceipts = Layer.mock(CommandReceiptStore.CommandReceiptStoreV2)({
          getByCommandId: () => {
            probeCalls += 1;
            if (probeCalls === 1) {
              return Deferred.succeed(probeEntered, undefined).pipe(
                Effect.andThen(Deferred.await(releaseProbe)),
                Effect.as(Option.none()),
              );
            }
            return Effect.succeedNone;
          },
          getProjectByCommandId: () => Effect.succeedNone,
          insertIfAbsent: () => Effect.succeed(true),
          upsert: () => Effect.void,
        });

        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Epoch Cleanup Plan",
            nodes: [{ nodeId: "n1", title: "Review 1", kind: "review" }],
          });
          const planId = view.plan!.planId;

          const launch1Fiber = yield* launchPlanNode({
            scope: makeScope("session-epoch-1"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "n1",
            task: "Review 1",
            clientRequestId: "epoch-race-key",
            dispatch: () => Effect.fail("transient dispatch failure"),
          }).pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));

          yield* Deferred.await(probeEntered);
          const afterFailClaim = (yield* store.plans.getNode(planId, "n1"))!;
          const attemptId = afterFailClaim.launchAttemptId!;
          expect(afterFailClaim.dispatchEpoch).toBe(1);

          const replay2InDispatch = yield* Deferred.make<void>();
          const releaseReplay2 = yield* Deferred.make<void>();
          const replay2Fiber = yield* launchPlanNode({
            scope: makeScope("session-epoch-2"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "n1",
            task: "Review 1",
            clientRequestId: "epoch-race-key",
            dispatch: () =>
              Deferred.succeed(replay2InDispatch, undefined).pipe(
                Effect.andThen(Deferred.await(releaseReplay2)),
                Effect.as({ childThreadId: CHILD1, taskId: "task-2", raw: "ok-2" }),
              ),
          }).pipe(Effect.forkChild({ startImmediately: true }));

          yield* Deferred.await(replay2InDispatch);
          expect((yield* store.plans.getNode(planId, "n1"))?.dispatchEpoch).toBe(2);

          yield* Deferred.succeed(releaseProbe, undefined);
          const launch1Exit = yield* Fiber.join(launch1Fiber);
          expect(Exit.isFailure(launch1Exit)).toBe(true);

          let thirdDispatchCalls = 0;
          const replay3Exit = yield* Effect.exit(
            launchPlanNode({
              scope: makeScope("session-epoch-3"),
              rootThreadId: ROOT,
              callerKind: "root",
              planNodeId: "n1",
              task: "Review 1",
              clientRequestId: "epoch-race-key",
              dispatch: () =>
                Effect.sync(() => {
                  thirdDispatchCalls += 1;
                  return { childThreadId: CHILD1, taskId: "task-3", raw: "ok-3" };
                }),
            }),
          );
          expect(Exit.isFailure(replay3Exit)).toBe(true);
          if (Exit.isFailure(replay3Exit)) {
            expect(String(replay3Exit.cause)).toContain("still in flight");
          }
          expect(thirdDispatchCalls).toBe(0);

          const liveCheck = yield* recoverPlanClaim(ROOT, planId, "n1", attemptId);
          expect(liveCheck).toEqual({ outcome: "live" });

          yield* Deferred.succeed(releaseReplay2, undefined);
          expect(yield* Fiber.join(replay2Fiber)).toBe("ok-2");

          const finalNode = (yield* store.plans.getNode(planId, "n1"))!;
          expect(finalNode.threadId).toBe(CHILD1);
          expect(finalNode.dispatchEpoch).toBe(2);
          expect(yield* recoverPlanClaim(ROOT, planId, "n1", attemptId)).toEqual({
            outcome: "already_bound",
            threadId: CHILD1,
          });
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              layerWithRoots([ROOT]),
              world.layer,
              pausingReceipts,
              NodeServices.layer,
              vcsLayer,
            ),
          ),
        );
      });
    },
  );

  it.effect(
    "enforces maxPlanNodeThreadIdBytesTotal on launch claim, settlement binding, and recoverPlanClaim",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      const receipts = new FakeReceiptStore();
      const fullIds = Array.from({ length: 13 }, (_, i) => {
        const id = `thread:${"a".repeat(3989)}-${String(i).padStart(3, "0")}`;
        world.idle(id);
        return id;
      });
      const fillExact = `thread:${"b".repeat(1993)}`;
      const fillNear = `thread:${"c".repeat(1693)}`;
      const oversizedChild = `thread:${"z".repeat(493)}`;
      expect(fullIds[0]!.length).toBe(4000);
      expect(fillExact.length).toBe(2000);
      expect(fillNear.length).toBe(1700);
      expect(oversizedChild.length).toBe(500);
      world.idle(fillExact).idle(fillNear).idle(oversizedChild);

      return Effect.gen(function* () {
        const store = yield* OrchStore;
        for (let i = 0; i < fullIds.length; i++) {
          yield* member(fullIds[i]!, ROOT, ROOT, { taskId: `task-full-${i}` });
        }
        yield* member(fillExact, ROOT, ROOT, { taskId: "task-fill-exact" });
        yield* member(fillNear, ROOT, ROOT, { taskId: "task-fill-near" });

        const nodes = [
          ...fullIds.map((_, i) => ({
            nodeId: `n-full-${i}`,
            title: `Full ${i}`,
            kind: "review" as const,
          })),
          { nodeId: "n-fill", title: "Fill", kind: "review" as const },
          { nodeId: "n-launch", title: "Launch", kind: "review" as const },
          { nodeId: "n-settle", title: "Settle", kind: "review" as const },
          { nodeId: "n-recover", title: "Recover", kind: "review" as const },
        ];
        const initView = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Budget Guard Plan",
          nodes,
        });
        const planId = initView.plan!.planId;

        for (let i = 0; i < fullIds.length; i++) {
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: `n-full-${i}`,
            status: "running",
            threadId: fullIds[i]!,
          });
        }
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "n-fill",
          status: "running",
          threadId: fillExact,
        });
        const exactSnap = (yield* store.plans.getSnapshot(planId))!;
        expect(exactSnap.nodes.reduce((sum, n) => sum + (n.threadId?.length ?? 0), 0)).toBe(
          PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal,
        );

        let dispatchCalls = 0;
        const launchOver = yield* Effect.exit(
          launchPlanNode({
            scope: makeScope("session-budget-1"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "n-launch",
            task: "Over budget",
            dispatch: () =>
              Effect.sync(() => {
                dispatchCalls += 1;
                return { childThreadId: CHILD1, taskId: "t-over", raw: "ok" };
              }),
          }),
        );
        expect(Exit.isFailure(launchOver)).toBe(true);
        if (Exit.isFailure(launchOver)) {
          expect(String(launchOver.cause)).toContain("PlanInvalid");
        }
        expect(dispatchCalls).toBe(0);
        expect((yield* store.plans.getNode(planId, "n-launch"))?.status).toBe("pending");
        yield* decodePlanView(buildPlanView((yield* store.plans.getSnapshot(planId))!));

        yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "n-fill", status: "pending" });
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "n-fill",
          status: "running",
          threadId: fillNear,
        });

        const settledRaw = yield* launchPlanNode({
          scope: makeScope("session-budget-2"),
          rootThreadId: ROOT,
          callerKind: "root",
          planNodeId: "n-settle",
          task: "Custom oversized settle",
          dispatch: () =>
            Effect.succeed({ childThreadId: oversizedChild, taskId: "t-big", raw: "dispatched" }),
        });
        expect(settledRaw).toBe("dispatched");
        expect((yield* store.plans.getNode(planId, "n-settle"))?.threadId).toBeNull();
        yield* decodePlanView(buildPlanView((yield* store.plans.getSnapshot(planId))!));

        const recCmd = delegateRequestKey(
          planDelegateNamespace(planId, "n-recover"),
          "req-rec-big",
          false,
        );
        const recTask = derive.delegatedTaskNode({ commandId: CommandId.make(recCmd) });
        yield* store.plans.claimNode(planId, "n-recover", {
          launchAttemptId: "la_rec_big",
          dispatchCommandId: recCmd,
          clientRequestAlias: null,
          claimRootHead: null,
        });
        receipts.put(recCmd, "accepted");
        yield* member(oversizedChild, ROOT, ROOT, { taskId: recTask });

        const recOut = yield* recoverPlanClaim(ROOT, planId, "n-recover", "la_rec_big");
        expect(recOut).toEqual({ outcome: "unknown", reason: "thread_id_budget_exceeded" });
        expect((yield* store.plans.getNode(planId, "n-recover"))?.threadId).toBeNull();
        yield* decodePlanView(buildPlanView((yield* store.plans.getSnapshot(planId))!));
      }).pipe(Effect.provide(env(world, receipts)));
    },
  );
});

describe("plan re-check claim recovery", () => {
  const REV = "thread:rec-reviewer";
  const asked: Array<string> = [];
  const threadsWith = (taskId: string | null, projected = true) =>
    Layer.mock(ThreadManagementService.ThreadManagementService)({
      getThreadShell: () => Effect.succeed(null),
      getThreadRecords: (_id, _fields, filter) => {
        const ids = (filter?.messageIds ?? []) as ReadonlyArray<string>;
        asked.push(...ids);
        return Effect.succeed({
          thread: {},
          subagents: [],
          messages: projected ? ids.map((id) => ({ id, runId: "run:recheck" })) : [],
          runs: projected
            ? [
                taskId === null
                  ? { id: "run:recheck" }
                  : { id: "run:recheck", delegatedTaskId: taskId },
              ]
            : [],
        } as never);
      },
    });

  const claimReuse = Effect.gen(function* () {
    const store = yield* OrchStore;
    const view = yield* initPlan({
      rootThreadId: ROOT,
      callerId: ROOT,
      title: "Re-check Plan",
      nodes: [{ nodeId: "rv", title: "Review", kind: "review" }],
    });
    const planId = view.plan!.planId;
    yield* store.plans.claimNode(planId, "rv", {
      launchAttemptId: "la_1",
      dispatchCommandId: "cmd-1",
      clientRequestAlias: null,
      claimRootHead: null,
    });
    yield* store.plans.bindNodeExecution(planId, "rv", {
      launchAttemptId: "la_1",
      threadId: REV,
      taskId: "task-1",
    });
    yield* store.plans.transitionNodeToPending(planId, "rv");
    yield* store.plans.claimNode(planId, "rv", {
      launchAttemptId: "la_2",
      dispatchCommandId: `plan-reuse:${planId}:rv:la_2`,
      clientRequestAlias: null,
      claimRootHead: null,
    });
    return { store, planId, ids: planReuseSendIds(planId, "rv", "la_2") };
  });

  const layer = (receipts: FakeReceiptStore, taskId: string | null, projected = true) =>
    Layer.mergeAll(
      layerWithRoots([ROOT]),
      threadsWith(taskId, projected),
      NodeServices.layer,
      vcsLayer,
      receipts.layer,
    );

  it.effect("names the thread-send ids a plan re-check is recorded under", () =>
    Effect.sync(() => {
      expect(planReuseSendIds("plan_1", "rv", "la_2")).toEqual({
        commandId: "command:mcp:fork-plan%3Aplan_1%3Arv:thread-send:plan%3Aplan_1%3Arv%3Ala_2",
        messageId: "message:mcp:fork-plan%3Aplan_1%3Arv:thread-send:plan%3Aplan_1%3Arv%3Ala_2",
      });
    }),
  );

  it.effect("binds the reviewer and follow-up task from the committed send", () => {
    resetPlanRuntimeForTests();
    asked.length = 0;
    const receipts = new FakeReceiptStore();
    return Effect.gen(function* () {
      const { store, planId, ids } = yield* claimReuse;
      receipts.put(ids.commandId, "accepted", REV);
      const out = yield* recoverPlanClaim(ROOT, planId, "rv", "la_2");
      expect(out).toEqual({ outcome: "bound", threadId: REV, taskId: "task-recheck" });
      expect(asked).toEqual([ids.messageId]);
      expect(yield* store.plans.getNode(planId, "rv")).toMatchObject({
        status: "running",
        threadId: REV,
        taskId: "task-recheck",
        launchCount: 2,
      });
    }).pipe(Effect.provide(layer(receipts, "task-recheck")));
  });

  it.effect("keeps the claim when the send committed but its run is not projected yet", () => {
    resetPlanRuntimeForTests();
    const receipts = new FakeReceiptStore();
    return Effect.gen(function* () {
      const { store, planId, ids } = yield* claimReuse;
      receipts.put(ids.commandId, "accepted", REV);
      const out = yield* recoverPlanClaim(ROOT, planId, "rv", "la_2");
      expect(out).toEqual({ outcome: "unknown", reason: "child_not_projected" });
      expect((yield* store.plans.getNode(planId, "rv"))?.status).toBe("running");
    }).pipe(Effect.provide(layer(receipts, null, false)));
  });

  it.effect(
    "binds the reviewer with null taskId when an accepted send created no follow-up task",
    () => {
      resetPlanRuntimeForTests();
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const { store, planId, ids } = yield* claimReuse;
        receipts.put(ids.commandId, "accepted", REV);
        const out = yield* recoverPlanClaim(ROOT, planId, "rv", "la_2");
        expect(out).toEqual({ outcome: "bound", threadId: REV, taskId: null });
        expect(yield* store.plans.getNode(planId, "rv")).toMatchObject({
          status: "running",
          threadId: REV,
          taskId: null,
        });
      }).pipe(Effect.provide(layer(receipts, null, true)));
    },
  );

  it.effect("resets the claim when the send was rejected", () => {
    resetPlanRuntimeForTests();
    const receipts = new FakeReceiptStore();
    return Effect.gen(function* () {
      const { store, planId, ids } = yield* claimReuse;
      receipts.put(ids.commandId, "rejected", REV);
      expect(yield* recoverPlanClaim(ROOT, planId, "rv", "la_2")).toEqual({
        outcome: "released",
      });
      expect(yield* store.plans.getNode(planId, "rv")).toMatchObject({
        status: "pending",
        lastThreadId: REV,
      });
    }).pipe(Effect.provide(layer(receipts, null)));
  });

  it.effect("resets the claim when the send left no receipt", () => {
    resetPlanRuntimeForTests();
    const receipts = new FakeReceiptStore();
    return Effect.gen(function* () {
      const { store, planId } = yield* claimReuse;
      expect(yield* recoverPlanClaim(ROOT, planId, "rv", "la_2")).toEqual({ outcome: "released" });
      expect((yield* store.plans.getNode(planId, "rv"))?.status).toBe("pending");
    }).pipe(Effect.provide(layer(receipts, null)));
  });

  const claimCrossNodeReuse = (lastThreadId: string | null) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Slot Plan",
        nodes: [
          { nodeId: "rv-a", title: "Review A", kind: "review", reviewSlot: "rev-a" },
          { nodeId: "rv-b", title: "Review B", kind: "review", reviewSlot: "rev-a" },
        ],
      });
      const planId = view.plan!.planId;
      yield* store.plans.claimNode(planId, "rv-a", {
        launchAttemptId: "la_a",
        dispatchCommandId: "cmd-a",
        clientRequestAlias: null,
        claimRootHead: null,
      });
      yield* store.plans.bindNodeExecution(planId, "rv-a", {
        launchAttemptId: "la_a",
        threadId: REV,
        taskId: "task-a",
      });
      yield* store.plans.transitionNodeStatus(planId, "rv-a", {
        status: "done",
        doneVia: "report",
      });
      if (lastThreadId !== null) {
        yield* store.plans.claimNode(planId, "rv-b", {
          launchAttemptId: "la_b0",
          dispatchCommandId: "cmd-b0",
          clientRequestAlias: null,
          claimRootHead: null,
        });
        yield* store.plans.bindNodeExecution(planId, "rv-b", {
          launchAttemptId: "la_b0",
          threadId: lastThreadId,
          taskId: "task-b0",
        });
        yield* store.plans.transitionNodeToPending(planId, "rv-b");
      }
      yield* store.plans.claimNode(planId, "rv-b", {
        launchAttemptId: "la_b",
        dispatchCommandId: `plan-reuse:${planId}:rv-b:la_b`,
        clientRequestAlias: null,
        claimRootHead: null,
        reuseThreadId: REV,
      });
      return { store, planId, ids: planReuseSendIds(planId, "rv-b", "la_b") };
    });

  it.effect("recovers a cross-node reviewer send through reuseThreadId", () => {
    resetPlanRuntimeForTests();
    asked.length = 0;
    const receipts = new FakeReceiptStore();
    return Effect.gen(function* () {
      const { store, planId, ids } = yield* claimCrossNodeReuse(null);
      expect((yield* store.plans.getNode(planId, "rv-b"))?.lastThreadId).toBeNull();
      receipts.put(ids.commandId, "accepted", REV);
      const out = yield* recoverPlanClaim(ROOT, planId, "rv-b", "la_b");
      expect(out).toEqual({ outcome: "bound", threadId: REV, taskId: "task-recheck" });
      expect(asked).toEqual([ids.messageId]);
      expect(yield* store.plans.getNode(planId, "rv-b")).toMatchObject({
        status: "running",
        threadId: REV,
        reuseThreadId: REV,
      });
    }).pipe(Effect.provide(layer(receipts, "task-recheck")));
  });

  it.effect("prefers reuseThreadId over a different lastThreadId", () => {
    resetPlanRuntimeForTests();
    asked.length = 0;
    const receipts = new FakeReceiptStore();
    return Effect.gen(function* () {
      const { store, planId, ids } = yield* claimCrossNodeReuse("thread:rec-older");
      expect((yield* store.plans.getNode(planId, "rv-b"))?.lastThreadId).toBe("thread:rec-older");
      receipts.put(ids.commandId, "accepted", REV);
      const out = yield* recoverPlanClaim(ROOT, planId, "rv-b", "la_b");
      expect(out).toEqual({ outcome: "bound", threadId: REV, taskId: "task-recheck" });
    }).pipe(Effect.provide(layer(receipts, "task-recheck")));
  });

  it.effect("keeps the legacy lastThreadId fallback for a v9 reuse claim", () => {
    resetPlanRuntimeForTests();
    asked.length = 0;
    const receipts = new FakeReceiptStore();
    return Effect.gen(function* () {
      const { store, planId, ids } = yield* claimReuse;
      expect((yield* store.plans.getNode(planId, "rv"))?.reuseThreadId).toBeNull();
      receipts.put(ids.commandId, "accepted", REV);
      const out = yield* recoverPlanClaim(ROOT, planId, "rv", "la_2");
      expect(out).toEqual({ outcome: "bound", threadId: REV, taskId: "task-recheck" });
    }).pipe(Effect.provide(layer(receipts, "task-recheck")));
  });
});

describe("plan review gate on launch", () => {
  const flipMessage = <A, R>(effect: Effect.Effect<A, { readonly message: string }, R>) =>
    Effect.matchEffect(effect, {
      onFailure: (error) => Effect.succeed(error.message),
      onSuccess: () => Effect.die("expected launchPlanNode to fail"),
    });

  it.effect(
    "refuses a file-owning launch until the plan is approved but still runs review nodes",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1).idle(CHILD2);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* member(CHILD2, ROOT, ROOT, {
          roleSlug: "spec-reviewer",
          roleSource: "orch_delegate",
        });
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Gated Launch",
          nodes: [
            { nodeId: "rv", title: "Review", kind: "review" },
            { nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/**"] },
          ],
        });
        const planId = view.plan!.planId;
        let dispatched = 0;
        const launch = (planNodeId: string, childThreadId: string) =>
          launchPlanNode({
            scope: makeScope("session-gate"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId,
            task: `Do ${planNodeId}`,
            dispatch: () =>
              Effect.sync(() => {
                dispatched += 1;
                return { childThreadId, taskId: `task-${planNodeId}`, raw: "ok" };
              }),
          });

        const unreviewed = yield* flipMessage(launch("lane", CHILD1));
        expect(unreviewed).toContain(`Plan ${planId} is not approved.`);
        expect(unreviewed).toContain("t3_orch_plan plan_request_review");
        expect(dispatched).toBe(0);
        expect((yield* store.plans.getNode(planId, "lane"))?.status).toBe("pending");

        yield* requestPlanReview({ rootThreadId: ROOT, planId, reviewerThreadId: CHILD2 });
        expect(yield* flipMessage(launch("lane", CHILD1))).toContain("it is in review by");
        expect(dispatched).toBe(0);

        yield* launch("rv", CHILD1);
        expect(dispatched).toBe(1);
        expect((yield* store.plans.getNode(planId, "rv"))?.status).toBe("running");
      }).pipe(Effect.provide(env(world, receipts)));
    },
  );

  it.effect(
    "releases an unstarted replay on an unapproved plan but replays an accepted one",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const { repoDir, wt1Dir } = yield* makeTempGitWorktree;
        world.idle(ROOT, { worktreePath: repoDir } as never);
        world.idle(CHILD1, { worktreePath: wt1Dir } as never);
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Gated Replay",
            nodes: [{ nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/**"] }],
          });
          const planId = view.plan!.planId;
          const commandId = delegateRequestKey(
            planDelegateNamespace(planId, "lane"),
            "req-g",
            false,
          );
          const claim = (attempt: string) =>
            store.plans.claimNode(planId, "lane", {
              launchAttemptId: attempt,
              dispatchCommandId: commandId,
              clientRequestAlias: "req-g",
              claimRootHead: null,
            });
          let dispatched = 0;
          const replay = launchPlanNode({
            scope: makeScope("session-replay"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "lane",
            task: "Build lane",
            clientRequestId: "req-g",
            dispatch: () =>
              Effect.sync(() => {
                dispatched += 1;
                return { childThreadId: CHILD1, taskId: "task-lane", raw: "ok" };
              }),
          });

          yield* claim("la_unstarted");
          const released = yield* flipMessage(replay);
          expect(released).toContain(`Plan ${planId} is not approved.`);
          expect(released).toContain("The unstarted launch la_unstarted was released");
          expect(dispatched).toBe(0);
          expect((yield* store.plans.getNode(planId, "lane"))?.status).toBe("pending");

          yield* claim("la_started");
          receipts.put(commandId, "accepted");
          expect(yield* replay).toBe("ok");
          expect(dispatched).toBe(1);
          expect((yield* store.plans.getNode(planId, "lane"))?.threadId).toBe(CHILD1);
        }).pipe(Effect.provide(env(world, receipts)));
      }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, vcsLayer)));
    },
  );

  it.effect("fails closed when the receipt store cannot be read during a gated replay", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT).idle(CHILD1);
    const receipts = new FakeReceiptStore();
    return Effect.gen(function* () {
      const { repoDir, wt1Dir } = yield* makeTempGitWorktree;
      world.idle(ROOT, { worktreePath: repoDir } as never);
      world.idle(CHILD1, { worktreePath: wt1Dir } as never);
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Gated Replay Store Error",
          nodes: [{ nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/**"] }],
        });
        const planId = view.plan!.planId;
        yield* store.plans.claimNode(planId, "lane", {
          launchAttemptId: "la_err",
          dispatchCommandId: delegateRequestKey(
            planDelegateNamespace(planId, "lane"),
            "req-e",
            false,
          ),
          clientRequestAlias: "req-e",
          claimRootHead: null,
        });
        receipts.failReads = true;
        const message = yield* flipMessage(
          launchPlanNode({
            scope: makeScope("session-err"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "lane",
            task: "Build lane",
            clientRequestId: "req-e",
            dispatch: () => Effect.die("must not dispatch"),
          }),
        );
        expect(message).toContain("Could not read the launch receipt");
        expect((yield* store.plans.getNode(planId, "lane"))?.status).toBe("running");
      }).pipe(Effect.provide(env(world, receipts)));
    }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, vcsLayer)));
  });

  it.effect(
    "releases the claim of a work node whose approval was revoked before the provider attempt, even when the tree does not require a reviewed plan",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1);
      return Effect.gen(function* () {
        const { repoDir, wt1Dir } = yield* makeTempGitWorktree;
        world.idle(ROOT, { worktreePath: repoDir } as never);
        world.idle(CHILD1, { worktreePath: wt1Dir } as never);
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          const threads = yield* ThreadManagementService.ThreadManagementService;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Revoked Before Dispatch",
            nodes: [{ nodeId: "lane-a", title: "Lane A", kind: "lane", ownedFiles: ["src/**"] }],
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);
          const providerCalls: Array<string> = [];
          const message = yield* flipMessage(
            launchPlanNode({
              scope: makeScope("session-revoke"),
              rootThreadId: ROOT,
              callerKind: "root",
              planNodeId: "lane-a",
              task: "Build A",
              hooks: {
                beforeDispatch: () =>
                  Effect.gen(function* () {
                    const plan = (yield* store.plans.get(planId))!;
                    yield* ownerSetPlanReview({
                      rootThreadId: ROOT,
                      planId,
                      action: "revoke",
                      structuralRevision: plan.structuralRevision,
                      reviewGeneration: plan.reviewGeneration,
                    });
                  }).pipe(Effect.provideService(OrchStore, store), Effect.orDie),
              },
              dispatch: ({ planScope, clientRequestId, task }) =>
                delegateRouted(
                  planScope,
                  { task, role: "implementation", clientRequestId } as never,
                  (next) => {
                    providerCalls.push(next.clientRequestId ?? "");
                    return Effect.die("the provider must not start");
                  },
                ).pipe(
                  Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
                  Effect.map((delegated) => ({
                    childThreadId: delegated.result.childThreadId,
                    taskId: delegated.result.taskId,
                    raw: "ok",
                  })),
                ),
            }),
          );
          expect(message).toContain("This tree requires a reviewed plan");
          expect(providerCalls).toEqual([]);
          const node = (yield* store.plans.getNode(planId, "lane-a"))!;
          expect(node.status).toBe("pending");
          expect(node.threadId).toBeNull();
        }).pipe(Effect.provide(env(world, new FakeReceiptStore())));
      }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, vcsLayer)));
    },
  );

  it.effect(
    "releases the claim when approval is revoked and Orchestration Mode is disabled in beforeDispatch",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1);
      return Effect.gen(function* () {
        const { repoDir, wt1Dir } = yield* makeTempGitWorktree;
        world.idle(ROOT, { worktreePath: repoDir } as never);
        world.idle(CHILD1, { worktreePath: wt1Dir } as never);
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          const threads = yield* ThreadManagementService.ThreadManagementService;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Revoked And Mode Disabled",
            nodes: [{ nodeId: "lane-a", title: "Lane A", kind: "lane", ownedFiles: ["src/**"] }],
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);
          const providerCalls: Array<string> = [];
          const message = yield* flipMessage(
            launchPlanNode({
              scope: makeScope("session-revoke-disable"),
              rootThreadId: ROOT,
              callerKind: "root",
              planNodeId: "lane-a",
              task: "Build A",
              hooks: {
                beforeDispatch: () =>
                  Effect.gen(function* () {
                    const plan = (yield* store.plans.get(planId))!;
                    yield* ownerSetPlanReview({
                      rootThreadId: ROOT,
                      planId,
                      action: "revoke",
                      structuralRevision: plan.structuralRevision,
                      reviewGeneration: plan.reviewGeneration,
                    });
                    const disabled = yield* store.putMode(
                      ROOT,
                      { enabled: false, source: "owner" },
                      null,
                    );
                    applyMode(disabled);
                  }).pipe(Effect.provideService(OrchStore, store), Effect.orDie),
              },
              dispatch: ({ planScope, clientRequestId, task }) =>
                delegateRouted(
                  planScope,
                  { task, role: "implementation", clientRequestId } as never,
                  (next) => {
                    providerCalls.push(next.clientRequestId ?? "");
                    return Effect.die("the provider must not start");
                  },
                ).pipe(
                  Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
                  Effect.map((delegated) => ({
                    childThreadId: delegated.result.childThreadId,
                    taskId: delegated.result.taskId,
                    raw: "ok",
                  })),
                ),
            }),
          );
          expect(message).toContain("This tree requires a reviewed plan");
          expect(providerCalls).toEqual([]);
          const node = (yield* store.plans.getNode(planId, "lane-a"))!;
          expect(node.status).toBe("pending");
          expect(node.threadId).toBeNull();
        }).pipe(Effect.provide(env(world, new FakeReceiptStore())));
      }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, vcsLayer)));
    },
  );

  it.effect(
    "admits an exact-attempt accepted receipt on a plan launch even after revoke and mode disable",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD1);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const { repoDir, wt1Dir } = yield* makeTempGitWorktree;
        world.idle(ROOT, { worktreePath: repoDir } as never);
        world.idle(CHILD1, { worktreePath: wt1Dir } as never);
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          const threads = yield* ThreadManagementService.ThreadManagementService;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Accepted Receipt After Mode Disable",
            nodes: [{ nodeId: "lane-a", title: "Lane A", kind: "lane", ownedFiles: ["src/**"] }],
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);
          const plan = (yield* store.plans.get(planId))!;
          yield* ownerSetPlanReview({
            rootThreadId: ROOT,
            planId,
            action: "revoke",
            structuralRevision: plan.structuralRevision,
            reviewGeneration: plan.reviewGeneration,
          });
          const disabled = yield* store.putMode(ROOT, { enabled: false, source: "owner" }, null);
          applyMode(disabled);
          const namespace = planDelegateNamespace(planId, "lane-a");
          const clientRequestId = "req-accepted-disabled";
          receipts.put(delegateRequestKey(namespace, clientRequestId, false), "accepted");
          let providerCalls = 0;
          const delegated = yield* delegateRouted(
            { ...makeScope("session-accepted-disabled"), requestNamespace: namespace },
            { task: "Build A", role: "implementation", clientRequestId } as never,
            () => {
              providerCalls += 1;
              return Effect.succeed({
                taskId: "task-replayed",
                childThreadId: CHILD1,
                status: "running",
                workState: "working",
              } as never);
            },
          ).pipe(Effect.provideService(ThreadManagementService.ThreadManagementService, threads));
          expect(providerCalls).toBe(1);
          expect(delegated.result.childThreadId).toBe(CHILD1);
        }).pipe(Effect.provide(env(world, receipts)));
      }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, vcsLayer)));
    },
  );

  it.effect(
    "preserves expectedRevision when running -> blocked recovers and releases a dead unbound claim",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      const receipts = new FakeReceiptStore();
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Dead Claim Block",
          nodes: [
            { nodeId: "dead-claim-rev", title: "Dead Claim Review", kind: "review" },
            { nodeId: "raced-claim-rev", title: "Raced Claim Review", kind: "review" },
          ],
        });
        const planId = view.plan!.planId;
        const cmdId = delegateRequestKey(
          planDelegateNamespace(planId, "dead-claim-rev"),
          "r-blk",
          false,
        );
        const claimed = yield* store.plans.claimNode(planId, "dead-claim-rev", {
          launchAttemptId: "la_dead_block",
          dispatchCommandId: cmdId,
          clientRequestAlias: null,
          claimRootHead: null,
        });
        expect(claimed?.status).toBe("running");

        const blocked = yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "dead-claim-rev",
          status: "blocked",
          notes: "Blocked after dead claim recovery",
          expectedRevision: claimed!.revision,
        });
        expect(blocked.node.status).toBe("blocked");
        expect(blocked.node.notes).toBe("Blocked after dead claim recovery");

        // Concurrent edit during receipt lookup with the same starting revision must reject
        // the recovery-assisted block as stale and preserve the concurrent edit's notes.
        const racedCmd = delegateRequestKey(
          planDelegateNamespace(planId, "raced-claim-rev"),
          "r-race",
          false,
        );
        const racedClaim = yield* store.plans.claimNode(planId, "raced-claim-rev", {
          launchAttemptId: "la_raced_block",
          dispatchCommandId: racedCmd,
          clientRequestAlias: null,
          claimRootHead: null,
        });
        expect(racedClaim?.status).toBe("running");
        const startRev = racedClaim!.revision;
        let injected = false;
        receipts.onRead = () => {
          if (injected) return Effect.void;
          injected = true;
          return store.plans
            .updateNode(planId, "raced-claim-rev", { notes: "concurrent newer notes" })
            .pipe(Effect.asVoid, Effect.orDie);
        };
        const staleErr = yield* Effect.flip(
          updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "raced-claim-rev",
            status: "blocked",
            notes: "stale block notes",
            expectedRevision: startRev,
          }),
        );
        receipts.onRead = null;
        expect(staleErr._tag).toBe("PlanStale");
        const afterRace = (yield* store.plans.getNode(planId, "raced-claim-rev"))!;
        expect(afterRace.status).toBe("running");
        expect(afterRace.notes).toBe("concurrent newer notes");
      }).pipe(Effect.provide(env(world, receipts)));
    },
  );
});
