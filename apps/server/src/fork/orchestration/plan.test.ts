import { NodeHttpServer } from "@effect/platform-node";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { describe, expect, it } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  CommandId,
  EnvironmentId,
  ProjectId,
  ProviderInstanceId,
  RunId,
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
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { HttpBody, HttpClient, HttpRouter } from "effect/http";
import * as SqlClient from "effect/sql/SqlClient";
import { isSqlError } from "effect/sql/SqlError";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import { delegateRequestKey } from "./admission.ts";
import * as Bus from "./bus.ts";
import { linkOf } from "./context.ts";
import {
  addPlanDecision,
  addPlanFinding,
  addPlanNode,
  getPlanBrief,
  getPlanReady,
  getPlanTree,
  initPlan,
  launchPlanNode,
  mutatePlan,
  planDelegateNamespace,
  removePlanNode,
  resetPlanRuntimeForTests,
  updatePlanFinding,
  updatePlanNode,
  updatePlanPolicy,
  verifyPlanLane,
} from "./plan.ts";
import { planRoutes } from "./planHttp.ts";
import { buildPlanView } from "./planStore.ts";
import { runRawGit } from "./planVerify.ts";
import { PLAN_LIMITS, PLAN_VIEW_MAX_BYTES, PlanView, type Policy } from "./planWire.ts";
import { Phase3World, member } from "./phase3.testkit.ts";
import { approvePlanForTest } from "./planV9.testkit.ts";
import { layerFromSql, OrchStore, OrchStoreError } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";

const ROOT = "thread:plan-root";
const LEAD = "thread:plan-lead";
const CHILD = "thread:plan-child";
const CHILD2 = "thread:plan-child-2";
const decodePlanView = Schema.decodeEffect(PlanView);

const ownerAuthLayer = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
  authenticateHttpRequest: () =>
    Effect.succeed({
      scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
      sessionId: "session:owner-1",
      proofKeyThumbprint: undefined,
    } as never),
});

const postJson = (client: HttpClient.HttpClient, url: string, body: unknown) =>
  client.post(url, { body: HttpBody.text(JSON.stringify(body), "application/json") }).pipe(
    Effect.flatMap((response) =>
      Effect.map(response.json, (payload) => ({
        status: response.status,
        body: payload as any,
      })),
    ),
  );

const runWithOwnerHttp = <A, E>(
  world: Phase3World,
  body: (
    client: HttpClient.HttpClient,
  ) => Effect.Effect<
    A,
    E,
    OrchStore | ThreadManagementService.ThreadManagementService | Scope.Scope
  >,
) =>
  Effect.scoped(
    Effect.gen(function* () {
      resetPlanRuntimeForTests();
      const storeContext = yield* Layer.build(layerWithRoots([ROOT]));
      const threads = world.layer;
      yield* HttpRouter.serve(planRoutes({ deliverMode: "skip" }), {
        disableListenLog: true,
        disableLogger: true,
      }).pipe(
        Layer.provide(Layer.mergeAll(threads, ownerAuthLayer, Layer.succeedContext(storeContext))),
        Layer.build,
      );
      return yield* body(yield* HttpClient.HttpClient).pipe(
        Effect.provideContext(storeContext),
        Effect.provide(threads),
      );
    }).pipe(Effect.provide(NodeHttpServer.layerTest)),
  );

const env = (world: Phase3World) =>
  Layer.mergeAll(
    layerWithRoots([ROOT]),
    world.layer,
    NodeServices.layer,
    VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
  );

const git = (cwd: string, args: ReadonlyArray<string>) =>
  runRawGit({ operation: "plan.test.git", cwd, args, maxOutputBytes: 1024 * 1024 }).pipe(
    Effect.tap((res) =>
      res.exitCode === 0 ? Effect.void : Effect.die(`git ${args.join(" ")} failed: ${res.stderr}`),
    ),
  );

const makeTempGitWorktree = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const rootDir = yield* fs.makeTempDirectoryScoped({ prefix: "fork-plan-repo-" });
  const repoDir = path.join(rootDir, "main");
  const wtDir = path.join(rootDir, "lane-wt");
  yield* fs.makeDirectory(repoDir, { recursive: true });
  yield* git(repoDir, ["init", "-b", "main"]);
  yield* git(repoDir, ["config", "user.email", "test@example.com"]);
  yield* git(repoDir, ["config", "user.name", "Test User"]);
  yield* fs.writeFileString(path.join(repoDir, "README.md"), "hello\n");
  yield* git(repoDir, ["add", "README.md"]);
  yield* git(repoDir, ["commit", "-m", "initial"]);
  const baseSha = (yield* git(repoDir, ["rev-parse", "HEAD"])).stdout.toString("ascii").trim();
  yield* git(repoDir, ["worktree", "add", "-b", "lane-1", wtDir, "HEAD"]);
  const realRepo = yield* fs.realPath(repoDir);
  const realWt = yield* fs.realPath(wtDir);
  return { repoDir: realRepo, wtDir: realWt, baseSha };
});

describe("plan engine", () => {
  it.effect("enforces node state transitions, exact messages, and full pending resets", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT).working(CHILD);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Transition Plan",
        nodes: [
          { nodeId: "a", title: "Review A", kind: "review" },
          {
            nodeId: "b",
            title: "Lane B",
            kind: "lane",
            dependsOn: ["a"],
            ownedFiles: ["src/b.ts"],
          },
        ],
      });
      const planId = view.plan!.planId;

      // Manual bind non-file node a -> running.
      const bound = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "running",
        threadId: CHILD,
      });
      expect(bound.node.status).toBe("running");

      // running -> blocked is always refused with T-N9 message.
      const toBlocked = yield* Effect.exit(
        updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "a",
          status: "blocked",
          notes: "stuck",
        }),
      );
      expect(Exit.isFailure(toBlocked)).toBe(true);
      if (Exit.isFailure(toBlocked)) {
        expect(String(toBlocked.cause)).toContain(
          "A running node cannot be blocked. Cancel its thread and mark it failed, then block it.",
        );
      }

      // running -> failed refused while child is active.
      const activeFail = yield* Effect.exit(
        updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "a",
          status: "failed",
          notes: "boom",
        }),
      );
      expect(Exit.isFailure(activeFail)).toBe(true);
      if (Exit.isFailure(activeFail)) {
        expect(String(activeFail.cause)).toContain(
          "is still running; cancel it with task_cancel first.",
        );
      }

      // Make child quiescent, then running -> failed -> blocked -> pending (full pending reset).
      world.idle(CHILD);
      const failed = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "failed",
        notes: "failed cleanly",
      });
      expect(failed.node.status).toBe("failed");
      expect(failed.node.launchAttemptId).not.toBeNull();

      const blocked = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "blocked",
        notes: "waiting on fix",
      });
      expect(blocked.node.status).toBe("blocked");

      const reset = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "pending",
      });
      expect(reset.node.status).toBe("pending");
      expect(reset.node.launchAttemptId).toBeNull();
      expect(reset.node.threadId).toBeNull();
      expect(reset.node.baseSource).toBeNull();

      // Re-run a -> done (non-file-owning), then blocked by open finding until closed.
      yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "running",
        threadId: CHILD,
      });
      const finding = yield* addPlanFinding({
        rootThreadId: ROOT,
        callerId: ROOT,
        planId,
        source: "review",
        severity: "P1",
        summary: "fix typo",
        nodeId: "a",
      });
      const doneWithFinding = yield* Effect.exit(
        updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "a", status: "done" }),
      );
      expect(Exit.isFailure(doneWithFinding)).toBe(true);

      // Cannot set finding to owner_deferred via MCP.
      const badDefer = yield* Effect.exit(
        updatePlanFinding({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          findingId: finding.finding.findingId,
          status: "owner_deferred",
        }),
      );
      expect(Exit.isFailure(badDefer)).toBe(true);

      yield* updatePlanFinding({
        rootThreadId: ROOT,
        callerId: ROOT,
        planId,
        findingId: finding.finding.findingId,
        status: "verified_closed",
        note: "fixed",
      });
      const done = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "done",
      });
      expect(done.node.status).toBe("done");

      // Reopen done -> pending succeeds when downstream b is pending.
      const reopened = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "pending",
      });
      expect(reopened.node.status).toBe("pending");
      const rawNode = yield* store.plans.getNode(planId, "a");
      expect(rawNode?.launchAttemptId).toBeNull();
      expect(rawNode?.dispatchCommandId).toBeNull();
    }).pipe(Effect.provide(env(world)));
  });

  it.live(
    "enforces owner resolve/reopen/archive precedence, pending cap exemption, outbox ids, and publishes",
    () => {
      const world = new Phase3World().idle(ROOT).idle(LEAD);
      return runWithOwnerHttp(world, (client) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* member(LEAD, ROOT, ROOT, { taskId: "task-lead" });
          const events: Array<Bus.BusEvent> = [];
          const stream = yield* Bus.subscribe;
          const collector = yield* Stream.runForEach(stream, (event) =>
            Effect.sync(() => void events.push(event)),
          ).pipe(Effect.forkScoped);

          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Decision Plan",
            nodes: [
              { nodeId: "prep", title: "Prep", kind: "review" },
              { nodeId: "after", title: "After", kind: "review", dependsOn: ["prep"] },
            ],
          });
          const planId = view.plan!.planId;
          const f1 = yield* addPlanFinding({
            rootThreadId: ROOT,
            callerId: LEAD,
            planId,
            source: "audit",
            severity: "P0",
            summary: "needs decision",
            nodeId: "after",
          });

          const dec = yield* addPlanDecision({
            rootThreadId: ROOT,
            callerId: LEAD,
            canGate: true,
            planId,
            question: "Ship option A or B?",
            options: [
              { id: "opt-a", label: "Option A" },
              { id: "opt-b", label: "Option B" },
            ],
            linkedFindingIds: [f1.finding.findingId],
            dependsOn: ["prep"],
            gates: ["after"],
          });

          // Findings cannot be attached to decision nodes.
          const findingOnDec = yield* Effect.exit(
            addPlanFinding({
              rootThreadId: ROOT,
              callerId: ROOT,
              planId,
              source: "audit",
              severity: "P2",
              summary: "illegal",
              nodeId: dec.node.nodeId,
            }),
          );
          expect(Exit.isFailure(findingOnDec)).toBe(true);
          if (Exit.isFailure(findingOnDec)) {
            expect(String(findingOnDec.cause)).toContain("Findings belong to work nodes.");
          }

          // Cannot remove gate into unresolved decision.
          const dropGate = yield* Effect.exit(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "after",
              dependsOn: ["prep"],
            }),
          );
          expect(Exit.isFailure(dropGate)).toBe(true);

          // Precedence: stale planId beats conflict and not_found.
          const stalePlan = yield* postJson(
            client,
            `/api/fork/orchestration/threads/${ROOT}/plans/plan_wrong/decisions/D99/resolve`,
            {
              expectedRevision: 99,
              answer: { kind: "custom", text: "yes" },
              deferLinkedFindings: false,
            },
          );
          expect(stalePlan.status).toBe(409);
          expect(stalePlan.body.error).toBe("stale");

          // Complete prep before resolving so resolving unlocks `after`.
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "prep",
            status: "running",
            threadId: LEAD,
          });
          yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "prep", status: "done" });

          // Resolve decision -> defers F1, marks decision node done, unlocks `after`, creates root+creator outbox rows.
          events.length = 0;
          const resolvedRes = yield* postJson(
            client,
            `/api/fork/orchestration/threads/${ROOT}/plans/${planId}/decisions/${dec.decision.decisionId}/resolve`,
            {
              expectedRevision: dec.decision.revision,
              answer: { kind: "option", optionId: "opt-a", note: "go with A" },
              deferLinkedFindings: true,
            },
          );
          expect(resolvedRes.status).toBe(200);
          const resolved = resolvedRes.body;
          expect(resolved.decision.status).toBe("resolved");
          expect(resolved.decision.optionId).toBe("opt-a");
          expect(resolved.newlyReady).toEqual(["after"]);
          expect(resolved.notified).toEqual([ROOT, LEAD]);
          const outboxRows = yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 10);
          expect(outboxRows).toHaveLength(2);
          const rootOutbox = outboxRows.find((r) => r.threadId === ROOT)!;
          const creatorOutbox = outboxRows.find((r) => r.threadId === LEAD)!;
          expect(rootOutbox.commandId).toContain(":root");
          expect(creatorOutbox.commandId).toContain(":creator");
          expect(rootOutbox.commandId).not.toBe(creatorOutbox.commandId);
          expect(rootOutbox.dedupeKey).not.toBe(creatorOutbox.dedupeKey);

          yield* Effect.yieldNow;
          expect(events.some((e) => e.type === "ops" && e.sections.includes("plan"))).toBe(true);
          expect(events.some((e) => e.type === "ops" && e.sections.includes("holds"))).toBe(true);
          expect(events.some((e) => e.type === "summary")).toBe(true);

          // Stale expectedRevision beats already_resolved conflict!
          const staleBeatsConflict = yield* postJson(
            client,
            `/api/fork/orchestration/threads/${ROOT}/plans/${planId}/decisions/${dec.decision.decisionId}/resolve`,
            {
              expectedRevision: dec.decision.revision,
              answer: { kind: "custom", text: "again" },
              deferLinkedFindings: false,
            },
          );
          expect(staleBeatsConflict.status).toBe(409);
          expect(staleBeatsConflict.body.error).toBe("stale");

          // Pending cap: add 20 pending decisions (agent limit), verify 21st refused, then owner reopen makes 21!
          for (let i = 0; i < PLAN_LIMITS.maxPendingDecisionsAgent; i++) {
            yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: ROOT,
              canGate: true,
              planId,
              question: `Question ${i + 1}?`,
            });
          }
          const capHit = yield* Effect.exit(
            addPlanDecision({
              rootThreadId: ROOT,
              callerId: ROOT,
              canGate: true,
              planId,
              question: "21st decision?",
            }),
          );
          expect(Exit.isFailure(capHit)).toBe(true);
          if (Exit.isFailure(capHit)) {
            expect(String(capHit.cause)).toContain("20 owner decisions are already pending.");
          }

          // Owner reopen succeeds even at 20 pending (bringing total pending to 21) and abandons outbox rows!
          const reopenedRes = yield* postJson(
            client,
            `/api/fork/orchestration/threads/${ROOT}/plans/${planId}/decisions/${dec.decision.decisionId}/reopen`,
            { expectedRevision: resolved.decision.revision },
          );
          expect(reopenedRes.status).toBe(200);
          const reopened = reopenedRes.body;
          expect(reopened.decision.status).toBe("pending");
          expect(reopened.reopenedFindings).toEqual([f1.finding.findingId]);
          for (const row of outboxRows) {
            expect((yield* store.getOutbox(row.commandId))?.state).toBe("abandoned");
          }

          // Agent replace is refused while pending decisions exist; owner archive succeeds.
          const agentReplace = yield* Effect.exit(
            initPlan({
              rootThreadId: ROOT,
              callerId: ROOT,
              title: "Replace",
              replace: true,
            }),
          );
          expect(Exit.isFailure(agentReplace)).toBe(true);

          const archivedRes = yield* postJson(
            client,
            `/api/fork/orchestration/threads/${ROOT}/plans/${planId}/archive`,
            { expectedRevision: reopened.planRevision },
          );
          expect(archivedRes.status).toBe(200);
          expect(archivedRes.body.planId).toBe(planId);
          expect(yield* store.plans.getActive(ROOT)).toBeNull();
          yield* Fiber.interrupt(collector);
        }),
      );
    },
  );

  it.effect(
    "verifies isolated worktree lane, handles base_unknown, findings block, and policy drift",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { repoDir, wtDir, baseSha } = yield* makeTempGitWorktree;
        world.idle(ROOT, { worktreePath: repoDir } as never);
        world.idle(CHILD, { worktreePath: wtDir } as never);
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });

        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Verify Plan",
          nodes: [{ nodeId: "lane-1", title: "Lane 1", kind: "lane", ownedFiles: ["src/**"] }],
        });
        const planId = view.plan!.planId;

        // Claim lane with unknown base (simulating delegated bind).
        yield* store.plans.claimNode(planId, "lane-1", {
          launchAttemptId: "la_verify1",
          dispatchCommandId: "cmd-verify1",
          clientRequestAlias: null,
          claimRootHead: baseSha,
          threadId: CHILD,
          taskId: "task-child",
          worktreePath: wtDir,
          baseCommitSha: null,
          baseSource: "unknown",
        });

        // Without baseRef, returns base_unknown.
        const unknownRes = yield* verifyPlanLane({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          nodeId: "lane-1",
        });
        expect(unknownRes.verify.ok).toBe(false);
        expect(unknownRes.verify.policyErrors[0]?.code).toBe("base_unknown");

        // Commit an owned file in the isolated worktree.
        yield* fs.makeDirectory(path.join(wtDir, "src"), { recursive: true });
        yield* fs.writeFileString(path.join(wtDir, "src/index.ts"), "export const x = 1;\n");
        yield* git(wtDir, ["add", "src/index.ts"]);
        yield* git(wtDir, ["commit", "-m", "add index"]);

        // Attach an open finding -> verify with baseRef pins manual base, appends stamp, but keeps node running.
        const finding = yield* addPlanFinding({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          source: "review",
          severity: "P1",
          summary: "needs check",
          nodeId: "lane-1",
        });

        const stampedOnly = yield* verifyPlanLane({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          nodeId: "lane-1",
          baseRef: baseSha,
          markDone: true,
        });
        expect(stampedOnly.verify.ok).toBe(true);
        expect(stampedOnly.verify.stamped).toBe(true);
        expect(stampedOnly.verify.done).toBe(false);
        expect(stampedOnly.verify.blockedBy?.findings).toEqual([finding.finding.findingId]);
        expect(stampedOnly.node.baseSource).toBe("manual");
        expect(stampedOnly.node.stamp?.stampId).toBe(1);

        // Supplying baseRef again once pinned is refused.
        const repin = yield* Effect.exit(
          verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "lane-1",
            baseRef: baseSha,
          }),
        );
        expect(Exit.isFailure(repin)).toBe(true);

        // Policy change mid-verify causes commit to fail with PlanStale without writing.
        const drift = yield* Effect.exit(
          verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "lane-1",
            markDone: true,
            hooks: {
              duringPolicyScan: () =>
                updatePlanPolicy({
                  rootThreadId: ROOT,
                  planId,
                  policy: { rules: [], builtins: ["no_multiline_comments"] },
                }).pipe(Effect.provideService(OrchStore, store), Effect.asVoid, Effect.orDie),
            },
          }),
        );
        expect(Exit.isFailure(drift)).toBe(true);
        if (Exit.isFailure(drift)) {
          expect(String(drift.cause)).toContain("PlanStale");
        }

        // Close finding and verify with markDone: true -> node becomes done!
        yield* updatePlanFinding({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          findingId: finding.finding.findingId,
          status: "verified_closed",
          note: "verified",
        });
        const completed = yield* verifyPlanLane({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          nodeId: "lane-1",
          markDone: true,
        });
        expect(completed.verify.ok).toBe(true);
        expect(completed.verify.stamped).toBe(true);
        expect(completed.verify.done).toBe(true);
        expect(completed.node.status).toBe("done");
      }).pipe(Effect.scoped, Effect.provide(env(world)));
    },
  );

  it.live(
    "races deleteRoot (thread -> plan) against plan writes and owner resolve without deadlock",
    () => {
      const world = new Phase3World().idle(ROOT);
      return runWithOwnerHttp(world, (client) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Lock Order",
            nodes: [{ nodeId: "n1", title: "Node 1", kind: "review" }],
          });
          const planId = view.plan!.planId;
          const dec = yield* addPlanDecision({
            rootThreadId: ROOT,
            callerId: ROOT,
            canGate: true,
            planId,
            question: "Proceed?",
          });
          const at = DateTime.formatIso(yield* DateTime.now);
          const [delExit, writeExit, resolveRes] = yield* Effect.all(
            [
              Effect.exit(
                store.withThreadLock(
                  ROOT,
                  store.withPlanLock(ROOT, store.transaction(store.deleteRoot(ROOT, at))),
                ),
              ),
              Effect.exit(
                addPlanNode({
                  rootThreadId: ROOT,
                  planId,
                  node: { nodeId: "n2", title: "Node 2", kind: "review" },
                }),
              ),
              postJson(
                client,
                `/api/fork/orchestration/threads/${ROOT}/plans/${planId}/decisions/${dec.decision.decisionId}/resolve`,
                {
                  expectedRevision: dec.decision.revision,
                  answer: { kind: "custom", text: "yes" },
                  deferLinkedFindings: false,
                },
              ),
            ],
            { concurrency: 3 },
          );
          expect(Exit.isSuccess(delExit)).toBe(true);
          if (Exit.isFailure(writeExit)) expect(String(writeExit.cause)).toContain("PlanStale");
          if (resolveRes.status !== 200) {
            expect(["stale", "member_not_found"]).toContain(resolveRes.body.error);
          }
          expect((yield* store.plans.get(planId))?.state).toBe("archived");
        }),
      );
    },
  );

  it.effect("keeps worst-case multibyte and JSON-escaped PlanView under 4 MiB", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const worstCtrl = (len: number) => "\u0001".repeat(len);
      const worstBmp = (len: number) => "\u0800".repeat(len);
      const maxId = (prefix: string, idx: number) =>
        `${prefix}${String(idx).padStart(48 - prefix.length, "0")}`;

      const workCount = PLAN_LIMITS.maxNodes - PLAN_LIMITS.maxDecisions;
      const nodes: Array<{
        readonly nodeId: string;
        readonly title: string;
        readonly kind: "lane";
        readonly ownedFiles: ReadonlyArray<string>;
        readonly produces: ReadonlyArray<string>;
        readonly consumes: ReadonlyArray<string>;
        readonly artifactPath: string;
        readonly notes: string;
        readonly sortKey: number;
      }> = [];
      let remainingPatterns = PLAN_LIMITS.maxOwnedFilesPerPlan;
      let remainingIfaces = PLAN_LIMITS.maxInterfaceRefsPerPlan;
      for (let i = 0; i < workCount; i++) {
        const pats: Array<string> = [];
        for (let p = 0; p < 5 && remainingPatterns > 0; p++) {
          const prefix = `p${i}_${p}_`;
          pats.push(`${prefix}${"\u0800".repeat(PLAN_LIMITS.maxPatternLength - prefix.length)}`);
          remainingPatterns -= 1;
        }
        const prod: Array<string> = [];
        if (remainingIfaces > 0) {
          prod.push(`I${String(i).padStart(PLAN_LIMITS.maxInterfaceName - 1, "a")}`);
          remainingIfaces -= 1;
        }
        nodes.push({
          nodeId: maxId("n", i),
          title: worstCtrl(PLAN_LIMITS.maxNodeTitle),
          kind: "lane",
          ownedFiles: pats,
          produces: prod,
          consumes: [],
          artifactPath: worstBmp(PLAN_LIMITS.maxArtifactPath),
          notes: worstCtrl(PLAN_LIMITS.maxNodeNotesStored),
          sortKey: i,
        });
      }

      const policy: Policy = {
        builtins: ["no_multiline_comments"],
        rules: Array.from({ length: PLAN_LIMITS.maxPolicyRules }, (_, idx) => ({
          id: `r${String(idx).padStart(PLAN_LIMITS.maxPolicyRuleId - 1, "a")}`,
          description: worstBmp(PLAN_LIMITS.maxPolicyRuleDescription),
          pattern: "a".repeat(PLAN_LIMITS.maxPolicyRulePattern),
          pathGlob: `g${idx}_${"x".repeat(PLAN_LIMITS.maxPolicyRulePathGlob - 4)}`,
          scope: "added_lines" as const,
        })),
      };

      const planId = `plan_${"a".repeat(35)}`;
      const edges: Array<{ readonly nodeId: string; readonly dependsOn: string }> = [];
      for (let i = 1; i < workCount; i++) {
        edges.push({ nodeId: nodes[i]!.nodeId, dependsOn: nodes[i - 1]!.nodeId });
      }
      yield* store.plans.init({
        planId,
        rootThreadId: ROOT,
        title: worstCtrl(PLAN_LIMITS.maxPlanTitle),
        createdBy: ROOT,
        policy,
        nodes,
        edges,
      });

      for (let f = 0; f < PLAN_LIMITS.maxFindings; f++) {
        yield* store.plans.addFinding(planId, {
          source: "s".repeat(PLAN_LIMITS.maxFindingSource),
          severity: "P0",
          summary: worstCtrl(PLAN_LIMITS.maxFindingSummary),
          nodeId: nodes[0]!.nodeId,
          status: "assigned",
          note: worstCtrl(PLAN_LIMITS.maxFindingNoteStored),
          createdBy: ROOT,
        });
      }

      const linked20 = Array.from(
        { length: PLAN_LIMITS.maxDecisionLinkedFindings },
        (_, i) => `F${i + 1}`,
      );
      for (let d = 0; d < PLAN_LIMITS.maxDecisions; d++) {
        const decNodeId = maxId("d", d);
        const created = yield* store.plans.addDecision(planId, {
          nodeId: decNodeId,
          title: worstCtrl(PLAN_LIMITS.maxNodeTitle),
          question: worstCtrl(PLAN_LIMITS.maxDecisionQuestion),
          context: worstCtrl(PLAN_LIMITS.maxDecisionContext),
          supersedesDecisionId: d > 0 ? `D${d}` : null,
          options: Array.from({ length: PLAN_LIMITS.maxDecisionOptions }, (_, o) => ({
            id: `o${o}${"x".repeat(PLAN_LIMITS.maxDecisionOptionId - 2)}`,
            label: worstBmp(PLAN_LIMITS.maxDecisionOptionLabel),
          })),
          linkedFindingIds: linked20,
          createdBy: ROOT,
        });
        yield* store.plans.resolveDecision(planId, created.decision.decisionId, {
          answer: worstCtrl(PLAN_LIMITS.maxDecisionAnswerStored),
          optionId: `o0${"x".repeat(PLAN_LIMITS.maxDecisionOptionId - 2)}`,
          deferredFindingIds: [],
          resolvedBy: "session:owner",
        });
      }

      const snap = (yield* store.plans.getSnapshot(planId))!;
      const view = buildPlanView(snap);
      const json = JSON.stringify(view);
      expect(Buffer.byteLength(json, "utf8")).toBeLessThan(PLAN_VIEW_MAX_BYTES);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect(
    "refuses removePlanNode on running, done, dependent-bearing, or finding-bearing nodes",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Remove Plan",
          nodes: [
            { nodeId: "a", title: "A", kind: "review" },
            { nodeId: "b", title: "B", kind: "review", dependsOn: ["a"] },
          ],
        });
        const planId = view.plan!.planId;
        const hasDep = yield* Effect.exit(
          removePlanNode({ rootThreadId: ROOT, planId, nodeId: "a" }),
        );
        expect(Exit.isFailure(hasDep)).toBe(true);

        yield* addPlanFinding({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          source: "lint",
          severity: "P2",
          summary: "issue",
          nodeId: "b",
        });
        const hasFinding = yield* Effect.exit(
          removePlanNode({ rootThreadId: ROOT, planId, nodeId: "b" }),
        );
        expect(Exit.isFailure(hasFinding)).toBe(true);

        // Remove a clean leaf node succeeds.
        yield* addPlanNode({
          rootThreadId: ROOT,
          planId,
          node: { nodeId: "c", title: "C", kind: "review" },
        });
        const removed = yield* removePlanNode({ rootThreadId: ROOT, planId, nodeId: "c" });
        expect(removed.removedNodeId).toBe("c");
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect(
    "fails closed when getThreadShell errors and rejects updatePlanNode races against concurrent claims/epochs",
    () => {
      resetPlanRuntimeForTests();
      const childB = `${CHILD}-b`;
      const childC = `${CHILD}-c`;
      const world = new Phase3World().idle(ROOT).idle(CHILD).idle(childB).idle(childC);
      let failShellRead = false;
      const flakeyThreads = Layer.mock(ThreadManagementService.ThreadManagementService)({
        getThreadShell: (id) =>
          failShellRead && id === CHILD
            ? Effect.fail(new Error("db read error") as never)
            : Effect.succeed(world.shellOf(id)),
      });
      return Effect.gen(function* () {
        const realStore = yield* OrchStore;
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Quiescence and Race Plan",
          nodes: [
            { nodeId: "a", title: "Review A", kind: "review" },
            { nodeId: "b", title: "Review B", kind: "review" },
            { nodeId: "c", title: "Review C", kind: "review" },
          ],
        });
        const planId = view.plan!.planId;

        // 1. Shell read error on running node MUST fail closed and keep node running.
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "a",
          status: "running",
          threadId: CHILD,
        });
        failShellRead = true;
        const unreadable = yield* Effect.exit(
          updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "a",
            status: "failed",
            notes: "trying while unreadable",
          }),
        );
        failShellRead = false;
        expect(Exit.isFailure(unreadable)).toBe(true);
        expect((yield* realStore.plans.getNode(planId, "a"))?.status).toBe("running");

        // 2. Race with expectedRevision omitted: pending -> failed races a concurrent claim to running -> PlanStale.
        let lockCount = 0;
        const claimRacingStore: OrchStore["Service"] = {
          ...realStore,
          withPlanLock: (rootThreadId, eff) =>
            realStore.withPlanLock(
              rootThreadId,
              Effect.gen(function* () {
                lockCount += 1;
                if (lockCount === 2) {
                  yield* realStore.plans
                    .claimNode(planId, "b", {
                      launchAttemptId: "la_concurrent_1",
                      dispatchCommandId: "cmd-concurrent-1",
                      clientRequestAlias: null,
                      claimRootHead: null,
                      threadId: childB,
                      taskId: "task-child",
                    })
                    .pipe(Effect.orDie);
                }
                return yield* eff;
              }),
            ),
        };
        const racedPending = yield* Effect.exit(
          updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "b",
            status: "failed",
            notes: "stale fail on pending",
          }).pipe(Effect.provideService(OrchStore, claimRacingStore)),
        );
        expect(Exit.isFailure(racedPending)).toBe(true);
        if (Exit.isFailure(racedPending)) {
          expect(String(racedPending.cause)).toContain("PlanStale");
        }
        expect((yield* realStore.plans.getNode(planId, "b"))?.status).toBe("running");

        // 3. Race on running node when dispatchEpoch advances between preflight and commit -> PlanStale.
        let epochLockCount = 0;
        const epochRacingStore: OrchStore["Service"] = {
          ...realStore,
          withPlanLock: (rootThreadId, eff) =>
            realStore.withPlanLock(
              rootThreadId,
              Effect.gen(function* () {
                epochLockCount += 1;
                if (epochLockCount === 2) {
                  yield* realStore.plans
                    .bumpNodeDispatchEpoch(planId, "b", "la_concurrent_1")
                    .pipe(Effect.orDie);
                }
                return yield* eff;
              }),
            ),
        };
        const racedEpoch = yield* Effect.exit(
          updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "b",
            status: "failed",
            notes: "stale epoch",
          }).pipe(Effect.provideService(OrchStore, epochRacingStore)),
        );
        expect(Exit.isFailure(racedEpoch)).toBe(true);
        if (Exit.isFailure(racedEpoch)) {
          expect(String(racedEpoch.cause)).toContain("PlanStale");
        }
        expect((yield* realStore.plans.getNode(planId, "b"))?.status).toBe("running");

        // 4. Race on running node when launchAttemptId changes between preflight and commit -> PlanStale.
        yield* realStore.plans.claimNode(planId, "c", {
          launchAttemptId: "la_old_c",
          dispatchCommandId: "cmd-old-c",
          clientRequestAlias: null,
          claimRootHead: null,
          threadId: childC,
          taskId: "task-child",
        });
        let attemptLockCount = 0;
        const attemptRacingStore: OrchStore["Service"] = {
          ...realStore,
          withPlanLock: (rootThreadId, eff) =>
            realStore.withPlanLock(
              rootThreadId,
              Effect.gen(function* () {
                attemptLockCount += 1;
                if (attemptLockCount === 2) {
                  yield* realStore.plans.transitionNodeToPending(planId, "c").pipe(Effect.orDie);
                  yield* realStore.plans
                    .claimNode(planId, "c", {
                      launchAttemptId: "la_new_c",
                      dispatchCommandId: "cmd-new-c",
                      clientRequestAlias: null,
                      claimRootHead: null,
                      threadId: childC,
                      taskId: "task-child",
                    })
                    .pipe(Effect.orDie);
                }
                return yield* eff;
              }),
            ),
        };
        const racedAttempt = yield* Effect.exit(
          updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "c",
            status: "failed",
            notes: "stale attempt",
          }).pipe(Effect.provideService(OrchStore, attemptRacingStore)),
        );
        expect(Exit.isFailure(racedAttempt)).toBe(true);
        if (Exit.isFailure(racedAttempt)) {
          expect(String(racedAttempt.cause)).toContain("PlanStale");
        }
        expect((yield* realStore.plans.getNode(planId, "c"))?.launchAttemptId).toBe("la_new_c");
      }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots([ROOT]), flakeyThreads)));
    },
  );

  it.effect(
    "enforces checkout isolation and baseRef against post-update ownedFiles during manual bind",
    () => {
      resetPlanRuntimeForTests();
      const PROJECT_ID = ProjectId.make("project:manual-bind");
      const world = new Phase3World().idle(ROOT).idle(CHILD).idle(CHILD2);
      return Effect.gen(function* () {
        const { repoDir, wtDir, baseSha } = yield* makeTempGitWorktree;
        world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repoDir } as never);
        world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: wtDir } as never);
        world.idle(CHILD2, { projectId: PROJECT_ID, worktreePath: repoDir } as never);
        const projectLayer = Layer.mock(ProjectService.ProjectService)({
          getById: () => Effect.succeedSome({ id: PROJECT_ID, workspaceRoot: repoDir } as never),
        });

        yield* Effect.gen(function* () {
          yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
          yield* member(CHILD2, ROOT, ROOT, { taskId: "task-child-2" });
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Manual Bind Isolation Plan",
            nodes: [
              { nodeId: "lane-a", title: "Lane A", kind: "lane" },
              { nodeId: "lane-b", title: "Lane B", kind: "lane" },
            ],
          });
          const planId = view.plan!.planId;

          // Adding ownedFiles while manually binding without baseRef MUST be rejected.
          const missingBase = yield* Effect.exit(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "lane-a",
              ownedFiles: ["src/a.ts"],
              status: "running",
              threadId: CHILD,
            }),
          );
          expect(Exit.isFailure(missingBase)).toBe(true);
          if (Exit.isFailure(missingBase)) {
            expect(String(missingBase.cause)).toContain("explicit baseRef");
          }

          // Adding ownedFiles while manually binding to root checkout MUST be rejected even with baseRef.
          const sharedRoot = yield* Effect.exit(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "lane-a",
              ownedFiles: ["src/a.ts"],
              status: "running",
              threadId: CHILD2,
              baseRef: baseSha,
            }),
          );
          expect(Exit.isFailure(sharedRoot)).toBe(true);
          if (Exit.isFailure(sharedRoot)) {
            expect(String(sharedRoot.cause)).toContain("isolated worktree");
          }

          // A structural edit plus a manual bind of an approved plan is refused and rolls back together.
          yield* approvePlanForTest(ROOT, planId);
          const combined = yield* Effect.exit(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "lane-a",
              ownedFiles: ["src/a.ts"],
              status: "running",
              threadId: CHILD,
              baseRef: baseSha,
            }),
          );
          expect(Exit.isFailure(combined)).toBe(true);
          if (Exit.isFailure(combined)) {
            expect(String(combined.cause)).toContain(
              "Apply plan edits in a separate plan_update_node call.",
            );
          }
          const store = yield* OrchStore;
          expect((yield* store.plans.getNode(planId, "lane-a"))?.ownedFiles).toEqual([]);
          expect((yield* store.plans.get(planId))?.reviewState).toBe("owner_approved");

          // Isolated worktree + explicit baseRef succeeds and commits both ownedFiles and manual base.
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane-a",
            ownedFiles: ["src/a.ts"],
          });
          yield* approvePlanForTest(ROOT, planId);
          const okBind = yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane-a",
            status: "running",
            threadId: CHILD,
            baseRef: baseSha,
          });
          expect(okBind.node.status).toBe("running");
          expect(okBind.node.ownedFiles).toEqual(["src/a.ts"]);
          expect(okBind.node.baseSource).toBe("manual");
          expect(okBind.node.baseCommitSha).toBe(baseSha);

          // Another lane attempting manual bind against the same running worktree MUST be rejected.
          world.idle(CHILD2, { projectId: PROJECT_ID, worktreePath: wtDir } as never);
          const duplicateWt = yield* Effect.exit(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "lane-b",
              ownedFiles: ["src/b.ts"],
              status: "running",
              threadId: CHILD2,
              baseRef: baseSha,
            }),
          );
          expect(Exit.isFailure(duplicateWt)).toBe(true);
          if (Exit.isFailure(duplicateWt)) {
            expect(String(duplicateWt.cause)).toContain("isolated worktree");
          }
        }).pipe(Effect.provide(Layer.mergeAll(env(world), projectLayer)));
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
          ),
        ),
      );
    },
  );

  it.effect(
    "refuses addPlanDecision gates that would push a target node past the prerequisite cap",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const prereqs = Array.from({ length: PLAN_LIMITS.maxDependsOnPerNode - 1 }, (_, idx) => ({
          nodeId: `p${idx + 1}`,
          title: `Prereq ${idx + 1}`,
          kind: "review" as const,
        }));
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Gate Limit Plan",
          nodes: [
            ...prereqs,
            {
              nodeId: "target",
              title: "Target",
              kind: "review",
              dependsOn: prereqs.map((p) => p.nodeId),
            },
          ],
        });
        const planId = view.plan!.planId;

        // cap-1 -> cap prerequisites succeeds.
        const atCap = yield* addPlanDecision({
          rootThreadId: ROOT,
          callerId: ROOT,
          canGate: true,
          planId,
          question: "Gate at the cap?",
          gates: ["target"],
        });
        expect(atCap.decision.decisionId).toBe("D1");
        const edgesAtCap = (yield* store.plans.listEdges(planId)).filter(
          (e) => e.nodeId === "target",
        );
        expect(edgesAtCap).toHaveLength(PLAN_LIMITS.maxDependsOnPerNode);

        // cap -> cap+1 prerequisites MUST fail with PlanInvalid and leave edges unchanged.
        const overCap = yield* Effect.exit(
          addPlanDecision({
            rootThreadId: ROOT,
            callerId: ROOT,
            canGate: true,
            planId,
            question: "Gate over the cap?",
            gates: ["target"],
          }),
        );
        expect(Exit.isFailure(overCap)).toBe(true);
        if (Exit.isFailure(overCap)) {
          expect(String(overCap.cause)).toContain("PlanInvalid");
        }
        const edgesAfter = (yield* store.plans.listEdges(planId)).filter(
          (e) => e.nodeId === "target",
        );
        expect(edgesAfter).toHaveLength(PLAN_LIMITS.maxDependsOnPerNode);
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect(
    "pins preflight planId across manual bind when planId is omitted and active plan is replaced",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD);
      return Effect.gen(function* () {
        const realStore = yield* OrchStore;
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
        const initial = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Plan One",
          nodes: [{ nodeId: "a", title: "Review A", kind: "review" }],
        });
        const firstPlanId = initial.plan!.planId;
        const firstRevision = initial.nodes[0]!.revision;

        const preflightPaused = yield* Deferred.make<void>();
        const allowCommit = yield* Deferred.make<void>();
        let lockCount = 0;
        const pausingStore: OrchStore["Service"] = {
          ...realStore,
          withThreadLock: (threadId, eff) => {
            lockCount += 1;
            if (lockCount === 1) {
              return Deferred.succeed(preflightPaused, undefined).pipe(
                Effect.andThen(Deferred.await(allowCommit)),
                Effect.andThen(realStore.withThreadLock(threadId, eff)),
              );
            }
            return realStore.withThreadLock(threadId, eff);
          },
        };

        const bindFiber = yield* updatePlanNode({
          rootThreadId: ROOT,
          expectedRevision: firstRevision,
          nodeId: "a",
          status: "running",
          threadId: CHILD,
        }).pipe(
          Effect.provideService(OrchStore, pausingStore),
          Effect.exit,
          Effect.forkChild({ startImmediately: true }),
        );

        yield* Deferred.await(preflightPaused);
        const replacement = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Plan Two",
          replace: true,
          nodes: [{ nodeId: "a", title: "Review A Replacement", kind: "review" }],
        });
        expect(replacement.plan!.planId).not.toBe(firstPlanId);
        expect(replacement.nodes[0]!.revision).toBe(firstRevision);

        yield* Deferred.succeed(allowCommit, undefined);
        const bindExit = yield* Fiber.join(bindFiber);
        expect(Exit.isFailure(bindExit)).toBe(true);
        if (Exit.isFailure(bindExit)) {
          expect(String(bindExit.cause)).toContain("PlanStale");
        }
        expect((yield* realStore.plans.getNode(replacement.plan!.planId, "a"))?.status).toBe(
          "pending",
        );
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect(
    "re-checks quiescence under shared child thread lock before leaving running in updatePlanNode and verifyPlanLane",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD);
      return Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { repoDir, wtDir, baseSha } = yield* makeTempGitWorktree;
        world.idle(ROOT, { worktreePath: repoDir } as never);
        world.idle(CHILD, { worktreePath: wtDir } as never);

        yield* Effect.gen(function* () {
          const realStore = yield* OrchStore;
          yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Fence Plan",
            nodes: [
              { nodeId: "rev", title: "Review", kind: "review" },
              { nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/**"] },
            ],
          });
          const planId = view.plan!.planId;

          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "rev",
            status: "running",
            threadId: CHILD,
          });

          // 1. Child resumes between preflight idle check and commit lock -> updatePlanNode refuses done.
          let updateLockCalls = 0;
          const resumeOnUpdateStore: OrchStore["Service"] = {
            ...realStore,
            withThreadLock: (threadId, eff) => {
              updateLockCalls += 1;
              if (updateLockCalls === 1) {
                world.working(CHILD, { worktreePath: wtDir } as never);
              }
              return realStore.withThreadLock(threadId, eff);
            },
          };
          const doneWhileResumed = yield* Effect.exit(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "rev",
              status: "done",
            }).pipe(Effect.provideService(OrchStore, resumeOnUpdateStore)),
          );
          expect(Exit.isFailure(doneWhileResumed)).toBe(true);
          if (Exit.isFailure(doneWhileResumed)) {
            expect(String(doneWhileResumed.cause)).toContain("is still running");
          }
          expect((yield* realStore.plans.getNode(planId, "rev"))?.status).toBe("running");

          // 2. Serialization with outbox-style withThreadLock(CHILD): updatePlanNode waits for child lock and sees activation.
          world.idle(CHILD, { worktreePath: wtDir } as never);
          const childLockHeld = yield* Deferred.make<void>();
          const releaseChildLock = yield* Deferred.make<void>();
          let commitEntered = false;
          const observeCommitStore: OrchStore["Service"] = {
            ...realStore,
            withPlanLock: (rootThreadId, eff) =>
              realStore.withPlanLock(
                rootThreadId,
                Effect.gen(function* () {
                  commitEntered = true;
                  return yield* eff;
                }),
              ),
          };
          const outboxHolder = yield* realStore
            .withThreadLock(
              CHILD,
              Deferred.succeed(childLockHeld, undefined).pipe(
                Effect.andThen(Deferred.await(releaseChildLock)),
                Effect.andThen(
                  Effect.sync(() => {
                    world.working(CHILD, { worktreePath: wtDir } as never);
                  }),
                ),
              ),
            )
            .pipe(Effect.forkChild({ startImmediately: true }));
          yield* Deferred.await(childLockHeld);

          const serializedFiber = yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "rev",
            status: "done",
          }).pipe(
            Effect.provideService(OrchStore, observeCommitStore),
            Effect.exit,
            Effect.forkChild({ startImmediately: true }),
          );
          // Preflight acquires plan lock once; reset flag after preflight so we verify commit waits on child lock.
          yield* Effect.yieldNow;
          commitEntered = false;
          yield* Effect.yieldNow;
          expect(commitEntered).toBe(false);

          yield* Deferred.succeed(releaseChildLock, undefined);
          yield* Fiber.join(outboxHolder);
          const serializedExit = yield* Fiber.join(serializedFiber);
          expect(Exit.isFailure(serializedExit)).toBe(true);
          if (Exit.isFailure(serializedExit)) {
            expect(String(serializedExit.cause)).toContain("is still running");
          }
          expect((yield* realStore.plans.getNode(planId, "rev"))?.status).toBe("running");

          // 3. verifyPlanLane({ markDone: true }) when child resumes after verifyCheckoutDiff and before commit lock.
          world.idle(CHILD, { worktreePath: wtDir } as never);
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "rev",
            status: "done",
          });
          yield* fs.makeDirectory(path.join(wtDir, "src"), { recursive: true });
          yield* fs.writeFileString(path.join(wtDir, "src/f.ts"), "export const f = 1;\n");
          yield* git(wtDir, ["add", "src/f.ts"]);
          yield* git(wtDir, ["commit", "-m", "add f"]);
          yield* realStore.plans.claimNode(planId, "lane", {
            launchAttemptId: "la_fence_v",
            dispatchCommandId: "cmd-fence-v",
            clientRequestAlias: null,
            claimRootHead: baseSha,
            threadId: CHILD,
            taskId: "task-child",
            worktreePath: wtDir,
            baseCommitSha: baseSha,
            baseSource: "manual",
          });
          let verifyLockCalls = 0;
          const resumeOnVerifyStore: OrchStore["Service"] = {
            ...realStore,
            withThreadLock: (threadId, eff) => {
              verifyLockCalls += 1;
              if (verifyLockCalls === 1) {
                world.working(CHILD, { worktreePath: wtDir } as never);
              }
              return realStore.withThreadLock(threadId, eff);
            },
          };
          const verifyRes = yield* verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "lane",
            markDone: true,
          }).pipe(Effect.provideService(OrchStore, resumeOnVerifyStore));
          expect(verifyRes.verify.ok).toBe(false);
          expect(verifyRes.verify.stamped).toBe(false);
          expect(verifyRes.verify.done).toBe(false);
          expect(verifyRes.verify.policyErrors.some((e) => e.code === "lane_active")).toBe(true);
          expect((yield* realStore.plans.getNode(planId, "lane"))?.status).toBe("running");
          expect(yield* realStore.plans.countStamps(planId, "lane")).toBe(0);
        }).pipe(Effect.provide(env(world)));
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
          ),
        ),
      );
    },
  );

  it.effect(
    "fails closed in collectExcludedCheckouts when root shell or project lookup fails on manual bind and verifyPlanLane",
    () => {
      resetPlanRuntimeForTests();
      const PROJECT_ID = ProjectId.make("project:fail-closed");
      const world = new Phase3World().idle(ROOT).idle(CHILD);
      return Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { repoDir, wtDir, baseSha } = yield* makeTempGitWorktree;
        world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repoDir } as never);
        world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: repoDir } as never);

        let failRootShell = false;
        let failProjectLookup = false;
        const flakeyThreads = Layer.mock(ThreadManagementService.ThreadManagementService)({
          getThreadShell: (id) =>
            failRootShell && id === ROOT
              ? Effect.fail(new Error("root shell read failed") as never)
              : Effect.succeed(world.shellOf(id)),
        });
        const flakeyProjects = Layer.mock(ProjectService.ProjectService)({
          getById: () =>
            failProjectLookup
              ? Effect.fail(new Error("project lookup failed") as never)
              : Effect.succeedSome({ id: PROJECT_ID, workspaceRoot: repoDir } as never),
        });

        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Fail Closed Checkout Plan",
            nodes: [
              { nodeId: "lane-bind", title: "Bind Lane", kind: "lane", ownedFiles: ["src/a.ts"] },
              {
                nodeId: "lane-verify",
                title: "Verify Lane",
                kind: "lane",
                ownedFiles: ["src/b.ts"],
              },
            ],
          });
          const planId = view.plan!.planId;

          // 1. Failed root shell read refuses manual bind of a file-owning node to the root checkout.
          failRootShell = true;
          const badBind = yield* Effect.exit(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "lane-bind",
              status: "running",
              threadId: CHILD,
              baseRef: baseSha,
            }),
          );
          failRootShell = false;
          expect(Exit.isFailure(badBind)).toBe(true);
          if (Exit.isFailure(badBind)) {
            expect(String(badBind.cause)).toContain("checkout identity is unavailable");
          }
          expect((yield* store.plans.getNode(planId, "lane-bind"))?.status).toBe("pending");

          // 2. Prepare a valid isolated worktree change for lane-verify.
          world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: wtDir } as never);
          yield* fs.makeDirectory(path.join(wtDir, "src"), { recursive: true });
          yield* fs.writeFileString(path.join(wtDir, "src/b.ts"), "export const b = 1;\n");
          yield* git(wtDir, ["add", "src/b.ts"]);
          yield* git(wtDir, ["commit", "-m", "add b"]);
          yield* store.plans.claimNode(planId, "lane-verify", {
            launchAttemptId: "la_fc_verify",
            dispatchCommandId: "cmd-fc-verify",
            clientRequestAlias: null,
            claimRootHead: baseSha,
            threadId: CHILD,
            taskId: "task-child",
            worktreePath: wtDir,
            baseCommitSha: baseSha,
            baseSource: "manual",
          });

          // Failed root shell read refuses verifyPlanLane({ markDone: true }) without stamping or marking done.
          failRootShell = true;
          const verifyRootFail = yield* Effect.exit(
            verifyPlanLane({
              rootThreadId: ROOT,
              callerId: ROOT,
              planId,
              nodeId: "lane-verify",
              markDone: true,
            }),
          );
          failRootShell = false;
          expect(Exit.isFailure(verifyRootFail)).toBe(true);
          expect((yield* store.plans.getNode(planId, "lane-verify"))?.status).toBe("running");
          expect(yield* store.plans.countStamps(planId, "lane-verify")).toBe(0);

          // Failed ProjectService.getById also refuses verifyPlanLane({ markDone: true }).
          failProjectLookup = true;
          const verifyProjFail = yield* Effect.exit(
            verifyPlanLane({
              rootThreadId: ROOT,
              callerId: ROOT,
              planId,
              nodeId: "lane-verify",
              markDone: true,
            }),
          );
          failProjectLookup = false;
          expect(Exit.isFailure(verifyProjFail)).toBe(true);
          expect((yield* store.plans.getNode(planId, "lane-verify"))?.status).toBe("running");
          expect(yield* store.plans.countStamps(planId, "lane-verify")).toBe(0);
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              layerWithRoots([ROOT]),
              flakeyThreads,
              flakeyProjects,
              NodeServices.layer,
              VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
            ),
          ),
        );
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
          ),
        ),
      );
    },
  );

  it.effect(
    "accepts 705-byte PlanThreadId values through PlanView decode and enforces total node threadId budget on manual bind",
    () => {
      resetPlanRuntimeForTests();
      const longRoot = `thread:${"r".repeat(698)}`;
      const longChild = `thread:${"c".repeat(698)}`;
      expect(longRoot.length).toBe(705);
      expect(longChild.length).toBe(705);
      const hugeChildPrefix = `thread:${"x".repeat(3993)}`;
      expect(hugeChildPrefix.length).toBe(4000);
      const world = new Phase3World().idle(longRoot).idle(longChild);
      const hugeIds = Array.from({ length: 14 }, (_, i) => {
        const id = `${hugeChildPrefix.slice(0, 3996)}-${String(i).padStart(3, "0")}`;
        world.idle(id);
        return id;
      });
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        // Invalid rootThreadId (contains quote) is refused.
        const badRoot = yield* Effect.exit(
          initPlan({
            rootThreadId: 'thread:bad"quote',
            callerId: longRoot,
            title: "Bad Root",
          }),
        );
        expect(Exit.isFailure(badRoot)).toBe(true);

        yield* member(longChild, longRoot, longRoot, { taskId: "task-long-child" });
        for (let i = 0; i < hugeIds.length; i++) {
          yield* member(hugeIds[i]!, longRoot, longRoot, { taskId: `task-huge-${i}` });
        }

        const nodes = [
          { nodeId: "n-long", title: "Long Bind", kind: "review" as const },
          ...hugeIds.map((_, i) => ({
            nodeId: `n-huge-${i}`,
            title: `Huge ${i}`,
            kind: "review" as const,
          })),
        ];
        const initView = yield* initPlan({
          rootThreadId: longRoot,
          callerId: longRoot,
          title: "Long ThreadId Plan",
          nodes,
        });
        const planId = initView.plan!.planId;
        const bound = yield* updatePlanNode({
          rootThreadId: longRoot,
          planId,
          nodeId: "n-long",
          status: "running",
          threadId: longChild,
        });
        expect(bound.node.threadId).toBe(longChild);
        const snap = (yield* store.plans.getSnapshot(planId))!;
        const decoded = yield* decodePlanView(buildPlanView(snap));
        expect(decoded.plan?.rootThreadId).toBe(longRoot);
        expect(decoded.nodes.find((n) => n.nodeId === "n-long")?.threadId).toBe(longChild);

        // Bind 13 × 4000 B (705 + 52000 = 52705 <= 54000) succeeds; 14th (56705 > 54000) is rejected.
        for (let i = 0; i < 13; i++) {
          yield* updatePlanNode({
            rootThreadId: longRoot,
            planId,
            nodeId: `n-huge-${i}`,
            status: "running",
            threadId: hugeIds[i]!,
          });
        }
        const overBudget = yield* Effect.exit(
          updatePlanNode({
            rootThreadId: longRoot,
            planId,
            nodeId: "n-huge-13",
            status: "running",
            threadId: hugeIds[13]!,
          }),
        );
        expect(Exit.isFailure(overBudget)).toBe(true);
        if (Exit.isFailure(overBudget)) {
          expect(String(overBudget.cause)).toContain("PlanInvalid");
        }
        expect((yield* store.plans.getNode(planId, "n-huge-13"))?.status).toBe("pending");
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            layerWithRoots([longRoot]),
            world.layer,
            NodeServices.layer,
            VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
          ),
        ),
      );
    },
  );

  it.effect(
    "accepts a 20-rule JSON-escaped policy over 20,775 serialized characters through init, update, and PlanView decode",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const escapedDesc = "\u0001".repeat(PLAN_LIMITS.maxPolicyRuleDescription);
        const escapedPattern = "a".repeat(PLAN_LIMITS.maxPolicyRulePattern);
        const policy: Policy = {
          builtins: ["no_multiline_comments"],
          rules: Array.from({ length: PLAN_LIMITS.maxPolicyRules }, (_, idx) => ({
            id: `rule-${String(idx).padStart(PLAN_LIMITS.maxPolicyRuleId - 5, "0")}`,
            description: escapedDesc,
            pattern: escapedPattern,
            flags: "i" as const,
            pathGlob: `src/pkg-${String(idx).padStart(2, "0")}/${"x".repeat(PLAN_LIMITS.maxPolicyRulePathGlob - 18)}/*.ts`,
            scope: "added_lines" as const,
          })),
        };
        const serializedLen = JSON.stringify(policy).length;
        expect(serializedLen).toBeGreaterThan(20_775);

        const initView = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Large Escaped Policy Plan",
          policy,
          nodes: [{ nodeId: "a", title: "Review A", kind: "review" }],
        });
        const planId = initView.plan!.planId;
        const decodedInit = yield* decodePlanView(initView);
        expect(decodedInit.plan?.policy.rules).toHaveLength(PLAN_LIMITS.maxPolicyRules);

        const updated = yield* updatePlanPolicy({
          rootThreadId: ROOT,
          planId,
          policy,
        });
        expect(updated.policy.rules).toHaveLength(PLAN_LIMITS.maxPolicyRules);

        const snap = (yield* store.plans.getSnapshot(planId))!;
        const decoded = yield* decodePlanView(buildPlanView(snap));
        expect(decoded.plan?.policy.rules[0]?.description).toBe(escapedDesc);
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect(
    "serializes updatePlanNode and verifyPlanLane with ThreadCommandExecutor.withLock and detects checkout_changed at verify commit",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD);
      return Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { repoDir, wtDir, baseSha } = yield* makeTempGitWorktree;
        const wtDir2Raw = path.join(path.dirname(wtDir), "lane-wt-2");
        yield* git(repoDir, ["worktree", "add", "-b", "lane-2", wtDir2Raw, "HEAD"]);
        const wtDir2 = yield* fs.realPath(wtDir2Raw);
        world.idle(ROOT, { worktreePath: repoDir } as never);
        world.idle(CHILD, { worktreePath: wtDir } as never);

        yield* Effect.gen(function* () {
          const realStore = yield* OrchStore;
          const executor = yield* ThreadCommandExecutor.ThreadCommandExecutor;
          yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Executor Lock Plan",
            nodes: [
              { nodeId: "rev", title: "Review", kind: "review" },
              { nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/**"] },
            ],
          });
          const planId = view.plan!.planId;

          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "rev",
            status: "running",
            threadId: CHILD,
          });

          const checkUpdateSerialized = (nextStatus: "done" | "failed") =>
            Effect.gen(function* () {
              world.idle(CHILD, { worktreePath: wtDir } as never);
              const lockHeld = yield* Deferred.make<void>();
              const releaseLock = yield* Deferred.make<void>();
              const enteredThreadLocks = yield* Deferred.make<void>();
              let threadLockCalls = 0;
              let planLockEntered = 0;
              let txEntered = false;
              const observedStore: OrchStore["Service"] = {
                ...realStore,
                withThreadLock: (threadId, eff) => {
                  threadLockCalls += 1;
                  const call = threadLockCalls;
                  if (call === 2) {
                    return realStore.withThreadLock(
                      threadId,
                      Deferred.succeed(enteredThreadLocks, undefined).pipe(Effect.andThen(eff)),
                    );
                  }
                  return realStore.withThreadLock(threadId, eff);
                },
                withPlanLock: (rootId, eff) =>
                  realStore.withPlanLock(
                    rootId,
                    Effect.sync(() => {
                      planLockEntered += 1;
                    }).pipe(Effect.andThen(eff)),
                  ),
                transaction: (eff) =>
                  realStore.transaction(
                    Effect.sync(() => {
                      txEntered = true;
                    }).pipe(Effect.andThen(eff)),
                  ),
              };

              const wsFiber = yield* executor
                .withLock(
                  ThreadId.make(CHILD),
                  Deferred.succeed(lockHeld, undefined).pipe(
                    Effect.andThen(Deferred.await(releaseLock)),
                    Effect.andThen(
                      Effect.sync(() => {
                        world.working(CHILD, {
                          activeRunId: RunId.make("run-ws"),
                          worktreePath: wtDir,
                        } as never);
                      }),
                    ),
                  ),
                )
                .pipe(Effect.forkChild({ startImmediately: true }));

              yield* Deferred.await(lockHeld);
              const updateFiber = yield* updatePlanNode({
                rootThreadId: ROOT,
                planId,
                nodeId: "rev",
                status: nextStatus,
                ...(nextStatus === "failed" ? { notes: "ws race" } : {}),
              }).pipe(
                Effect.provideService(OrchStore, observedStore),
                Effect.exit,
                Effect.forkChild({ startImmediately: true }),
              );

              yield* Deferred.await(enteredThreadLocks);
              yield* Effect.yieldNow;
              expect(planLockEntered).toBe(1);
              expect(txEntered).toBe(false);

              yield* Deferred.succeed(releaseLock, undefined);
              yield* Fiber.join(wsFiber);
              const updateExit = yield* Fiber.join(updateFiber);
              expect(Exit.isFailure(updateExit)).toBe(true);
              if (Exit.isFailure(updateExit)) {
                expect(String(updateExit.cause)).toContain("is still running");
              }
              expect(planLockEntered).toBe(1);
              expect(txEntered).toBe(false);
              expect((yield* realStore.plans.getNode(planId, "rev"))?.status).toBe("running");
            });

          yield* checkUpdateSerialized("done");
          yield* checkUpdateSerialized("failed");

          world.idle(CHILD, { worktreePath: wtDir } as never);
          yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "rev", status: "done" });

          yield* fs.makeDirectory(path.join(wtDir, "src"), { recursive: true });
          yield* fs.writeFileString(path.join(wtDir, "src/x.ts"), "export const x = 1;\n");
          yield* git(wtDir, ["add", "src/x.ts"]);
          yield* git(wtDir, ["commit", "-m", "add x"]);
          yield* realStore.plans.claimNode(planId, "lane", {
            launchAttemptId: "la_exec_v",
            dispatchCommandId: "cmd-exec-v",
            clientRequestAlias: null,
            claimRootHead: baseSha,
            threadId: CHILD,
            taskId: "task-child",
            worktreePath: wtDir,
            baseCommitSha: baseSha,
            baseSource: "manual",
          });

          const runVerifyUnderWsLock = <E>(mutateBeforeRelease: () => Effect.Effect<void, E>) =>
            Effect.gen(function* () {
              world.idle(CHILD, { worktreePath: wtDir } as never);
              const beforePlanRev = (yield* realStore.plans.get(planId))!.revision;
              const beforeNodeRev = (yield* realStore.plans.getNode(planId, "lane"))!.revision;
              const lockHeld = yield* Deferred.make<void>();
              const releaseLock = yield* Deferred.make<void>();
              const enteredThreadLocks = yield* Deferred.make<void>();
              let threadLockCalls = 0;
              let planLockEntered = 0;
              let txEntered = false;
              const observedStore: OrchStore["Service"] = {
                ...realStore,
                withThreadLock: (threadId, eff) => {
                  threadLockCalls += 1;
                  const call = threadLockCalls;
                  if (call === 2) {
                    return realStore.withThreadLock(
                      threadId,
                      Deferred.succeed(enteredThreadLocks, undefined).pipe(Effect.andThen(eff)),
                    );
                  }
                  return realStore.withThreadLock(threadId, eff);
                },
                withPlanLock: (rootId, eff) =>
                  realStore.withPlanLock(
                    rootId,
                    Effect.sync(() => {
                      planLockEntered += 1;
                    }).pipe(Effect.andThen(eff)),
                  ),
                transaction: (eff) =>
                  realStore.transaction(
                    Effect.sync(() => {
                      txEntered = true;
                    }).pipe(Effect.andThen(eff)),
                  ),
              };

              let wsFiber: Fiber.Fiber<void, E> | undefined;
              const verifyFiber = yield* verifyPlanLane({
                rootThreadId: ROOT,
                callerId: ROOT,
                planId,
                nodeId: "lane",
                markDone: true,
                hooks: {
                  afterFinalGitCheck: () =>
                    Effect.gen(function* () {
                      wsFiber = yield* executor
                        .withLock(
                          ThreadId.make(CHILD),
                          Deferred.succeed(lockHeld, undefined).pipe(
                            Effect.andThen(Deferred.await(releaseLock)),
                            Effect.andThen(mutateBeforeRelease()),
                          ),
                        )
                        .pipe(Effect.forkChild({ startImmediately: true }));
                      yield* Deferred.await(lockHeld);
                    }),
                },
              }).pipe(
                Effect.provideService(OrchStore, observedStore),
                Effect.forkChild({ startImmediately: true }),
              );

              yield* Deferred.await(enteredThreadLocks);
              yield* Effect.yieldNow;
              expect(planLockEntered).toBe(1);
              expect(txEntered).toBe(false);

              yield* Deferred.succeed(releaseLock, undefined);
              if (wsFiber !== undefined) yield* Fiber.join(wsFiber);
              const verifyRes = yield* Fiber.join(verifyFiber);
              expect(planLockEntered).toBe(2);
              expect(yield* realStore.plans.listStamps(planId, "lane")).toEqual([]);
              expect((yield* realStore.plans.get(planId))?.revision).toBe(beforePlanRev);
              expect((yield* realStore.plans.getNode(planId, "lane"))?.revision).toBe(
                beforeNodeRev,
              );
              return verifyRes;
            });

          const activeRes = yield* runVerifyUnderWsLock(() =>
            Effect.sync(() => {
              world.working(CHILD, {
                activeRunId: RunId.make("run-ws"),
                worktreePath: wtDir,
              } as never);
            }),
          );
          expect(activeRes.verify.ok).toBe(false);
          expect(activeRes.verify.stamped).toBe(false);
          expect(activeRes.verify.done).toBe(false);
          expect(activeRes.verify.policyErrors.some((e) => e.code === "lane_active")).toBe(true);
          expect((yield* realStore.plans.getNode(planId, "lane"))?.status).toBe("running");
          expect(yield* realStore.plans.countStamps(planId, "lane")).toBe(0);

          const movedRes = yield* runVerifyUnderWsLock(() =>
            Effect.sync(() => {
              world.idle(CHILD, { worktreePath: wtDir2 } as never);
            }),
          );
          expect(movedRes.verify.ok).toBe(false);
          expect(movedRes.verify.stamped).toBe(false);
          expect(movedRes.verify.done).toBe(false);
          expect(movedRes.verify.policyErrors.some((e) => e.code === "checkout_changed")).toBe(
            true,
          );
          expect((yield* realStore.plans.getNode(planId, "lane"))?.status).toBe("running");
          expect(yield* realStore.plans.countStamps(planId, "lane")).toBe(0);

          const clearedRes = yield* runVerifyUnderWsLock(() =>
            Effect.sync(() => {
              world.idle(CHILD, { worktreePath: null } as never);
            }),
          );
          expect(clearedRes.verify.ok).toBe(false);
          expect(clearedRes.verify.stamped).toBe(false);
          expect(clearedRes.verify.done).toBe(false);
          expect(clearedRes.verify.policyErrors.some((e) => e.code === "checkout_changed")).toBe(
            true,
          );
          expect((yield* realStore.plans.getNode(planId, "lane"))?.status).toBe("running");
          expect(yield* realStore.plans.countStamps(planId, "lane")).toBe(0);

          const untrackedPath = path.join(wtDir, "untracked.txt");
          const dirtyRes = yield* runVerifyUnderWsLock(() =>
            fs.writeFileString(untrackedPath, "dirty after final git check\n"),
          );
          expect(dirtyRes.verify.ok).toBe(false);
          expect(dirtyRes.verify.stamped).toBe(false);
          expect(dirtyRes.verify.done).toBe(false);
          expect(dirtyRes.verify.dirty).toContain("untracked.txt");
          expect(dirtyRes.verify.dirtyCount).toBe(1);
          expect(dirtyRes.verify.policyErrors.some((e) => e.code === "checkout_changed")).toBe(
            true,
          );
          expect((yield* realStore.plans.getNode(planId, "lane"))?.status).toBe("running");
          expect(yield* realStore.plans.countStamps(planId, "lane")).toBe(0);
          yield* fs.remove(untrackedPath);

          const vcs = yield* VcsProcess.VcsProcess;
          const commitRes = yield* runVerifyUnderWsLock(() =>
            Effect.gen(function* () {
              yield* fs.writeFileString(path.join(wtDir, "src/y.ts"), "export const y = 2;\n");
              yield* git(wtDir, ["add", "src/y.ts"]);
              yield* git(wtDir, ["commit", "-m", "late commit"]);
            }).pipe(Effect.provideService(VcsProcess.VcsProcess, vcs)),
          );
          expect(commitRes.verify.ok).toBe(false);
          expect(commitRes.verify.stamped).toBe(false);
          expect(commitRes.verify.done).toBe(false);
          expect(commitRes.verify.policyErrors.some((e) => e.code === "checkout_changed")).toBe(
            true,
          );
          expect((yield* realStore.plans.getNode(planId, "lane"))?.status).toBe("running");
          expect(yield* realStore.plans.countStamps(planId, "lane")).toBe(0);
        }).pipe(Effect.provide(Layer.mergeAll(env(world), ThreadCommandExecutor.layer)));
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
          ),
        ),
      );
    },
  );

  it.effect(
    "reserves expected child threadId bytes for claimed unclaimed nodes against concurrent manual binds",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      const fullIds = Array.from({ length: 13 }, (_, i) => {
        const id = `thread:${"p".repeat(3989)}-${String(i).padStart(3, "0")}`;
        world.idle(id);
        return id;
      });
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        for (let i = 0; i < fullIds.length; i++) {
          yield* member(fullIds[i]!, ROOT, ROOT, { taskId: `task-p-${i}` });
        }
        const nodes = [
          ...fullIds.map((_, i) => ({
            nodeId: `n-p-${i}`,
            title: `P ${i}`,
            kind: "review" as const,
          })),
          { nodeId: "n-claimed", title: "Claimed", kind: "review" as const },
          { nodeId: "n-tail", title: "Tail", kind: "review" as const },
        ];
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Reserved Headroom Plan",
          nodes,
        });
        const planId = view.plan!.planId;

        for (let i = 0; i < fullIds.length; i++) {
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: `n-p-${i}`,
            status: "running",
            threadId: fullIds[i]!,
          });
        }

        const cmdId = delegateRequestKey(
          planDelegateNamespace(planId, "n-claimed"),
          "req-r",
          false,
        );
        yield* store.plans.claimNode(planId, "n-claimed", {
          launchAttemptId: "la_reserved",
          dispatchCommandId: cmdId,
          clientRequestAlias: null,
          claimRootHead: null,
        });
        const reservedLen = derive.delegatedTaskThread({ commandId: CommandId.make(cmdId) }).length;
        const remaining = PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal - 13 * 4000;
        const tooBigId = `thread:${"q".repeat(remaining - reservedLen + 1 - 7)}`;
        const exactFitId = `thread:${"r".repeat(remaining - reservedLen - 7)}`;
        expect(tooBigId.length).toBe(remaining - reservedLen + 1);
        expect(exactFitId.length).toBe(remaining - reservedLen);
        world.idle(tooBigId).idle(exactFitId);
        yield* member(tooBigId, ROOT, ROOT, { taskId: "task-toobig" });
        yield* member(exactFitId, ROOT, ROOT, { taskId: "task-fit" });

        const rejected = yield* Effect.exit(
          updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "n-tail",
            status: "running",
            threadId: tooBigId,
          }),
        );
        expect(Exit.isFailure(rejected)).toBe(true);
        if (Exit.isFailure(rejected)) {
          expect(String(rejected.cause)).toContain("PlanInvalid");
        }
        expect((yield* store.plans.getNode(planId, "n-tail"))?.status).toBe("pending");

        const accepted = yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "n-tail",
          status: "running",
          threadId: exactFitId,
        });
        expect(accepted.node.status).toBe("running");
        expect(accepted.node.threadId).toBe(exactFitId);
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect(
    "rechecks child member liveness, shell liveness, and worktree at commit during manual bind",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD).idle(CHILD2);
      return Effect.gen(function* () {
        const path = yield* Path.Path;
        const fs = yield* FileSystem.FileSystem;
        const { repoDir, wtDir, baseSha } = yield* makeTempGitWorktree;
        const wtDir2Raw = path.join(path.dirname(wtDir), "lane-wt-bind2");
        yield* git(repoDir, ["worktree", "add", "-b", "lane-bind2", wtDir2Raw, "HEAD"]);
        const wtDir2 = yield* fs.realPath(wtDir2Raw);
        world.idle(ROOT, { worktreePath: repoDir } as never);
        world.idle(CHILD, { worktreePath: wtDir } as never);
        world.idle(CHILD2, { worktreePath: wtDir } as never);

        yield* Effect.gen(function* () {
          const realStore = yield* OrchStore;
          yield* member(CHILD, ROOT, ROOT, { taskId: "task-child-1" });
          yield* member(CHILD2, ROOT, ROOT, { taskId: "task-child-2" });
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Manual Bind Commit Recheck",
            nodes: [
              { nodeId: "rev-member", title: "Rev Member", kind: "review" },
              { nodeId: "rev-shell", title: "Rev Shell", kind: "review" },
              { nodeId: "lane-wt", title: "Lane WT", kind: "lane", ownedFiles: ["src/a.ts"] },
            ],
          });
          const planId = view.plan!.planId;

          const pauseBindAndMutate = <E>(
            args: Parameters<typeof updatePlanNode>[0],
            mutate: () => Effect.Effect<void, E>,
          ) =>
            Effect.gen(function* () {
              const paused = yield* Deferred.make<void>();
              const resume = yield* Deferred.make<void>();
              let lockCalls = 0;
              const pausingStore: OrchStore["Service"] = {
                ...realStore,
                withThreadLock: (threadId, eff) => {
                  lockCalls += 1;
                  if (lockCalls === 1) {
                    return Deferred.succeed(paused, undefined).pipe(
                      Effect.andThen(Deferred.await(resume)),
                      Effect.andThen(realStore.withThreadLock(threadId, eff)),
                    );
                  }
                  return realStore.withThreadLock(threadId, eff);
                },
              };
              const fiber = yield* updatePlanNode(args).pipe(
                Effect.provideService(OrchStore, pausingStore),
                Effect.exit,
                Effect.forkChild({ startImmediately: true }),
              );
              yield* Deferred.await(paused);
              yield* mutate();
              yield* Deferred.succeed(resume, undefined);
              return yield* Fiber.join(fiber);
            });

          const memberDeletedExit = yield* pauseBindAndMutate(
            {
              rootThreadId: ROOT,
              planId,
              nodeId: "rev-member",
              status: "running",
              threadId: CHILD,
            },
            () => realStore.softDeleteMember(CHILD, "2026-12-05T00:00:00.000Z").pipe(Effect.asVoid),
          );
          expect(Exit.isFailure(memberDeletedExit)).toBe(true);
          if (Exit.isFailure(memberDeletedExit)) {
            expect(String(memberDeletedExit.cause)).toContain("PlanInvalid");
          }
          expect(yield* realStore.plans.getNode(planId, "rev-member")).toMatchObject({
            status: "pending",
            threadId: null,
          });

          const shellDeletedExit = yield* pauseBindAndMutate(
            {
              rootThreadId: ROOT,
              planId,
              nodeId: "rev-shell",
              status: "running",
              threadId: CHILD2,
            },
            () =>
              Effect.sync(() => {
                world.thread(CHILD2, {
                  deletedAt: DateTime.makeUnsafe("2026-12-05T00:00:00.000Z"),
                });
              }),
          );
          expect(Exit.isFailure(shellDeletedExit)).toBe(true);
          if (Exit.isFailure(shellDeletedExit)) {
            expect(String(shellDeletedExit.cause)).toContain("PlanInvalid");
          }
          expect(yield* realStore.plans.getNode(planId, "rev-shell")).toMatchObject({
            status: "pending",
            threadId: null,
          });

          world.idle(CHILD2, { deletedAt: null, worktreePath: wtDir } as never);
          const wtChangedExit = yield* pauseBindAndMutate(
            {
              rootThreadId: ROOT,
              planId,
              nodeId: "lane-wt",
              status: "running",
              threadId: CHILD2,
              baseRef: baseSha,
            },
            () =>
              Effect.sync(() => {
                world.idle(CHILD2, { deletedAt: null, worktreePath: wtDir2 } as never);
              }),
          );
          expect(Exit.isFailure(wtChangedExit)).toBe(true);
          if (Exit.isFailure(wtChangedExit)) {
            expect(String(wtChangedExit.cause)).toContain("PlanStale");
          }
          expect(yield* realStore.plans.getNode(planId, "lane-wt")).toMatchObject({
            status: "pending",
            threadId: null,
          });

          world.idle(CHILD2, { deletedAt: null, worktreePath: wtDir } as never);
          const reviewWtMovedExit = yield* pauseBindAndMutate(
            {
              rootThreadId: ROOT,
              planId,
              nodeId: "rev-shell",
              status: "running",
              threadId: CHILD2,
            },
            () =>
              Effect.sync(() => {
                world.idle(CHILD2, { deletedAt: null, worktreePath: wtDir2 } as never);
              }),
          );
          expect(Exit.isFailure(reviewWtMovedExit)).toBe(true);
          if (Exit.isFailure(reviewWtMovedExit)) {
            expect(String(reviewWtMovedExit.cause)).toContain("PlanStale");
          }
          expect(yield* realStore.plans.getNode(planId, "rev-shell")).toMatchObject({
            status: "pending",
            threadId: null,
            worktreePath: null,
          });

          world.idle(CHILD2, { deletedAt: null, worktreePath: null } as never);
          const reviewWtGainedExit = yield* pauseBindAndMutate(
            {
              rootThreadId: ROOT,
              planId,
              nodeId: "rev-shell",
              status: "running",
              threadId: CHILD2,
            },
            () =>
              Effect.sync(() => {
                world.idle(CHILD2, { deletedAt: null, worktreePath: wtDir } as never);
              }),
          );
          expect(Exit.isFailure(reviewWtGainedExit)).toBe(true);
          if (Exit.isFailure(reviewWtGainedExit)) {
            expect(String(reviewWtGainedExit.cause)).toContain("PlanStale");
          }
          expect(yield* realStore.plans.getNode(planId, "rev-shell")).toMatchObject({
            status: "pending",
            threadId: null,
            worktreePath: null,
          });
        }).pipe(Effect.provide(Layer.mergeAll(env(world), ThreadCommandExecutor.layer)));
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
          ),
        ),
      );
    },
  );

  it.effect(
    "rejects verifyPlanLane with shared_checkout when a review node binds the same worktree during policy scan",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD).idle(CHILD2);
      return Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { repoDir, wtDir, baseSha } = yield* makeTempGitWorktree;
        world.idle(ROOT, { worktreePath: repoDir } as never);
        world.idle(CHILD, { worktreePath: wtDir } as never);
        world.idle(CHILD2, { worktreePath: wtDir } as never);

        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* member(CHILD, ROOT, ROOT, { taskId: "task-lane-share" });
          yield* member(CHILD2, ROOT, ROOT, { taskId: "task-rev-share" });
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Shared Checkout Race Plan",
            nodes: [
              { nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/**"] },
              { nodeId: "rev-share", title: "Review Share", kind: "review" },
            ],
          });
          const planId = view.plan!.planId;

          yield* fs.makeDirectory(path.join(wtDir, "src"), { recursive: true });
          yield* fs.writeFileString(path.join(wtDir, "src/s.ts"), "export const s = 1;\n");
          yield* git(wtDir, ["add", "src/s.ts"]);
          yield* git(wtDir, ["commit", "-m", "add s"]);
          yield* store.plans.claimNode(planId, "lane", {
            launchAttemptId: "la_share_race",
            dispatchCommandId: "cmd-share-race",
            clientRequestAlias: null,
            claimRootHead: baseSha,
            threadId: CHILD,
            taskId: "task-lane-share",
            worktreePath: wtDir,
            baseCommitSha: baseSha,
            baseSource: "manual",
          });

          const scanPaused = yield* Deferred.make<void>();
          const resumeScan = yield* Deferred.make<void>();
          const verifyFiber = yield* verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "lane",
            markDone: true,
            hooks: {
              duringPolicyScan: () =>
                Deferred.succeed(scanPaused, undefined).pipe(
                  Effect.andThen(Deferred.await(resumeScan)),
                ),
            },
          }).pipe(Effect.forkChild({ startImmediately: true }));

          yield* Deferred.await(scanPaused);
          const boundReview = yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "rev-share",
            status: "running",
            threadId: CHILD2,
          });
          expect(boundReview.node.status).toBe("running");
          expect((yield* store.plans.getNode(planId, "rev-share"))?.worktreePath).toBe(wtDir);

          const beforePlanRev = (yield* store.plans.get(planId))!.revision;
          const beforeLaneRev = (yield* store.plans.getNode(planId, "lane"))!.revision;
          yield* Deferred.succeed(resumeScan, undefined);
          const res = yield* Fiber.join(verifyFiber);

          expect(res.verify.ok).toBe(false);
          expect(res.verify.stamped).toBe(false);
          expect(res.verify.done).toBe(false);
          expect(res.verify.policyErrors.some((e) => e.code === "shared_checkout")).toBe(true);
          expect(res.planRevision).toBe(beforePlanRev);
          expect(yield* store.plans.listStamps(planId, "lane")).toEqual([]);
          expect((yield* store.plans.getNode(planId, "lane"))?.status).toBe("running");
          expect((yield* store.plans.getNode(planId, "lane"))?.revision).toBe(beforeLaneRev);
        }).pipe(Effect.provide(Layer.mergeAll(env(world), ThreadCommandExecutor.layer)));
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
          ),
        ),
      );
    },
  );

  it.effect(
    "returns PlanStale with zero writes when a late verification failure coincides with node mutation or plan replacement",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD);
      return Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { repoDir, wtDir, baseSha } = yield* makeTempGitWorktree;
        world.idle(ROOT, { worktreePath: repoDir } as never);
        world.idle(CHILD, { worktreePath: wtDir } as never);

        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* member(CHILD, ROOT, ROOT, { taskId: "task-stale-late" });
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Late Failure Stale Plan",
            nodes: [{ nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/**"] }],
          });
          const planId = view.plan!.planId;

          yield* fs.makeDirectory(path.join(wtDir, "src"), { recursive: true });
          yield* fs.writeFileString(path.join(wtDir, "src/m.ts"), "export const m = 1;\n");
          yield* git(wtDir, ["add", "src/m.ts"]);
          yield* git(wtDir, ["commit", "-m", "add m"]);
          yield* store.plans.claimNode(planId, "lane", {
            launchAttemptId: "la_late_stale",
            dispatchCommandId: "cmd-late-stale",
            clientRequestAlias: null,
            claimRootHead: baseSha,
            threadId: CHILD,
            taskId: "task-stale-late",
            worktreePath: wtDir,
            baseCommitSha: baseSha,
            baseSource: "manual",
          });

          const dirtyFile = path.join(wtDir, "late-dirty.txt");
          const pausedNodeMut = yield* Deferred.make<void>();
          const resumeNodeMut = yield* Deferred.make<void>();
          const nodeMutFiber = yield* verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "lane",
            markDone: true,
            hooks: {
              afterFinalGitCheck: () =>
                Deferred.succeed(pausedNodeMut, undefined).pipe(
                  Effect.andThen(Deferred.await(resumeNodeMut)),
                ),
            },
          }).pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));

          yield* Deferred.await(pausedNodeMut);
          yield* fs.writeFileString(dirtyFile, "dirty while node mutated\n");
          const bumpedNode = yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane",
            notes: "mutated during verify",
          });
          const revAfterMut = bumpedNode.planRevision;
          yield* Deferred.succeed(resumeNodeMut, undefined);
          const nodeMutExit = yield* Fiber.join(nodeMutFiber);
          expect(Exit.isFailure(nodeMutExit)).toBe(true);
          if (Exit.isFailure(nodeMutExit)) {
            expect(String(nodeMutExit.cause)).toContain("PlanStale");
          }
          expect(yield* store.plans.listStamps(planId, "lane")).toEqual([]);
          expect((yield* store.plans.get(planId))?.revision).toBe(revAfterMut);
          yield* fs.remove(dirtyFile);

          const pausedReplace = yield* Deferred.make<void>();
          const resumeReplace = yield* Deferred.make<void>();
          const replaceFiber = yield* verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "lane",
            markDone: true,
            hooks: {
              afterFinalGitCheck: () =>
                Deferred.succeed(pausedReplace, undefined).pipe(
                  Effect.andThen(Deferred.await(resumeReplace)),
                ),
            },
          }).pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));

          yield* Deferred.await(pausedReplace);
          yield* fs.writeFileString(dirtyFile, "dirty while plan replaced\n");
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane",
            status: "pending",
          });
          const replaced = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Replacement Plan",
            replace: true,
            nodes: [{ nodeId: "lane", title: "Lane V2", kind: "lane", ownedFiles: ["src/**"] }],
          });
          const replacementRev = replaced.plan!.revision;
          yield* Deferred.succeed(resumeReplace, undefined);
          const replaceExit = yield* Fiber.join(replaceFiber);
          expect(Exit.isFailure(replaceExit)).toBe(true);
          if (Exit.isFailure(replaceExit)) {
            expect(String(replaceExit.cause)).toContain("PlanStale");
          }
          expect(yield* store.plans.listStamps(planId, "lane")).toEqual([]);
          expect((yield* store.plans.get(replaced.plan!.planId))?.revision).toBe(replacementRev);
          expect((yield* store.plans.getNode(replaced.plan!.planId, "lane"))?.status).toBe(
            "pending",
          );
          yield* fs.remove(dirtyFile);
        }).pipe(Effect.provide(Layer.mergeAll(env(world), ThreadCommandExecutor.layer)));
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
          ),
        ),
      );
    },
  );
});

describe("plan caps and ownership globs", () => {
  const nodeId = (i: number) => `n${String(i).padStart(3, "0")}`;
  const files = (owner: number, count: number) =>
    Array.from({ length: count }, (_, j) => `src/m${owner}/f${j}.ts`);

  const capPlanNodes = (
    shape: {
      readonly nodes?: number;
      readonly fanNodes?: number;
      readonly fanDeps?: number;
      readonly ownerNodes?: number;
      readonly ownedPerOwner?: number;
    } = {},
  ) => {
    const total = shape.nodes ?? PLAN_LIMITS.maxNodes;
    const fanNodes = shape.fanNodes ?? PLAN_LIMITS.maxEdges / PLAN_LIMITS.maxDependsOnPerNode;
    const fanDeps = shape.fanDeps ?? PLAN_LIMITS.maxDependsOnPerNode;
    const ownerNodes =
      shape.ownerNodes ?? PLAN_LIMITS.maxOwnedFilesPerPlan / PLAN_LIMITS.maxOwnedFilesPerNode;
    const ownedPerOwner = shape.ownedPerOwner ?? PLAN_LIMITS.maxOwnedFilesPerNode;
    return Array.from({ length: total }, (_, i) => ({
      nodeId: nodeId(i),
      title: `Node ${i}`,
      kind: "lane" as const,
      ...(i >= 100 && i < 100 + fanNodes
        ? { dependsOn: Array.from({ length: fanDeps }, (__, d) => nodeId(d)) }
        : {}),
      ...(i >= 120 && i < 120 + ownerNodes ? { ownedFiles: files(i, ownedPerOwner) } : {}),
    }));
  };

  const expectInvalid = <A, E, R>(effect: Effect.Effect<A, E, R>, message: string) =>
    Effect.gen(function* () {
      const exit = yield* Effect.exit(effect);
      expect(Exit.isFailure(exit)).toBe(true);
      if (Exit.isFailure(exit)) {
        expect(String(exit.cause)).toContain("PlanInvalid");
        expect(String(exit.cause)).toContain(message);
      }
    });

  it.effect("accepts a plan at every raised cap and rejects one over each", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const init = (
        nodes: ReadonlyArray<ReturnType<typeof capPlanNodes>[number]>,
        replace = false,
      ) => initPlan({ rootThreadId: ROOT, callerId: ROOT, title: "Caps", replace, nodes });

      yield* expectInvalid(init(capPlanNodes({ nodes: PLAN_LIMITS.maxNodes + 1 })), "250 nodes");
      yield* expectInvalid(
        init(capPlanNodes({ fanNodes: 1, fanDeps: 65 })),
        "dependsOn exceeds 64 items",
      );
      yield* expectInvalid(init(capPlanNodes({ ownedPerOwner: 129 })), "128 patterns per node");
      yield* expectInvalid(
        init(
          capPlanNodes({
            fanNodes: PLAN_LIMITS.maxEdges / PLAN_LIMITS.maxDependsOnPerNode + 1,
            fanDeps: PLAN_LIMITS.maxDependsOnPerNode,
          }).map((node, i) => (i === 116 ? { ...node, dependsOn: [nodeId(0)] } : node)),
        ),
        "1024 edges",
      );
      yield* expectInvalid(
        init(
          capPlanNodes({
            ownerNodes: PLAN_LIMITS.maxOwnedFilesPerPlan / PLAN_LIMITS.maxOwnedFilesPerNode + 1,
            ownedPerOwner: PLAN_LIMITS.maxOwnedFilesPerNode,
          }),
        ),
        "1024 owned file patterns total",
      );

      const view = yield* init(capPlanNodes());
      expect(view.nodes).toHaveLength(PLAN_LIMITS.maxNodes);
      expect(view.edges).toHaveLength(PLAN_LIMITS.maxEdges);
      expect(view.gate.valid).toBe(true);
      expect(view.nodes.reduce((sum, node) => sum + node.ownedFiles.length, 0)).toBe(
        PLAN_LIMITS.maxOwnedFilesPerPlan,
      );
      yield* decodePlanView(view);
      expect(Buffer.byteLength(JSON.stringify(view), "utf8")).toBeLessThan(PLAN_VIEW_MAX_BYTES);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("returns PlanInvalid for quote-heavy ownedFiles that overflow owned_json", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const quoteHeavy = (count: number, quotes: number) =>
        Array.from(
          { length: count },
          (_, i) => `p${String(i).padStart(3, "0")}/${'"'.repeat(quotes)}`,
        );
      const tooBig = quoteHeavy(PLAN_LIMITS.maxOwnedFilesPerNode, 114);
      expect(JSON.stringify(tooBig).length).toBeGreaterThan(24_000);
      const fits = quoteHeavy(PLAN_LIMITS.maxOwnedFilesPerNode, 60);
      expect(JSON.stringify(fits).length).toBeLessThanOrEqual(24_000);

      yield* expectInvalid(
        initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Quotes",
          nodes: [{ nodeId: "big", title: "Big", kind: "lane", ownedFiles: tooBig }],
        }),
        "more than 24000 characters",
      );

      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Quotes",
        nodes: [{ nodeId: "ok", title: "Ok", kind: "lane", ownedFiles: fits }],
      });
      expect(view.nodes[0]!.ownedFiles).toHaveLength(PLAN_LIMITS.maxOwnedFilesPerNode);

      yield* expectInvalid(
        addPlanNode({
          rootThreadId: ROOT,
          node: { nodeId: "added", title: "Added", kind: "lane", ownedFiles: tooBig },
        }),
        "more than 24000 characters",
      );
      yield* expectInvalid(
        updatePlanNode({ rootThreadId: ROOT, nodeId: "ok", ownedFiles: tooBig }),
        "more than 24000 characters",
      );
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("rejects whole-repo ownedFiles on new writes only", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      for (const pattern of ["**", "*/**", "**/*"]) {
        yield* expectInvalid(
          initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Broad",
            nodes: [{ nodeId: "broad", title: "Broad", kind: "lane", ownedFiles: [pattern] }],
          }),
          "whole repository",
        );
      }

      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Anchored",
        nodes: [
          {
            nodeId: "cargo",
            title: "Cargo",
            kind: "lane",
            ownedFiles: ["**/Cargo.toml", "crates/*/src/a.rs"],
          },
        ],
      });
      expect(view.nodes[0]!.ownedFiles).toEqual(["**/Cargo.toml", "crates/*/src/a.rs"]);

      yield* expectInvalid(
        addPlanNode({
          rootThreadId: ROOT,
          node: { nodeId: "added", title: "Added", kind: "lane", ownedFiles: ["**"] },
        }),
        "whole repository",
      );
      yield* expectInvalid(
        updatePlanNode({ rootThreadId: ROOT, nodeId: "cargo", ownedFiles: ["*/**"] }),
        "whole repository",
      );
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("keeps stored whole-repo patterns and broad policy pathGlobs usable", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const planId = `plan_${"b".repeat(20)}`;
      yield* store.plans.init({
        planId,
        rootThreadId: ROOT,
        title: "Legacy",
        createdBy: ROOT,
        policy: { rules: [], builtins: [] },
        nodes: [{ nodeId: "legacy", title: "Legacy", kind: "lane", ownedFiles: ["**"] }],
        edges: [],
      });

      const snap = (yield* store.plans.getSnapshot(planId))!;
      const decoded = yield* decodePlanView(buildPlanView(snap));
      expect(decoded.nodes[0]!.ownedFiles).toEqual(["**"]);

      const edited = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "legacy",
        notes: "still editable",
      });
      expect(edited.node.ownedFiles).toEqual(["**"]);

      const updated = yield* updatePlanPolicy({
        rootThreadId: ROOT,
        planId,
        policy: {
          rules: [
            {
              id: "broad-glob",
              description: "Applies everywhere",
              pattern: "TODO",
              pathGlob: "**",
              scope: "added_lines",
            },
          ],
          builtins: [],
        },
      });
      expect(updated.policy.rules[0]!.pathGlob).toBe("**");
    }).pipe(Effect.provide(env(world)));
  });
});

describe("direct completion, adoption and review slots", () => {
  const flipMessage = <A, R>(effect: Effect.Effect<A, { readonly message: string }, R>) =>
    Effect.map(Effect.flip(effect), (error) => error.message);

  const setup = (nodes: Parameters<typeof initPlan>[0]["nodes"]) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Direct Plan",
        nodes,
      });
      return { store, planId: view.plan!.planId, view };
    });

  const mark = (planId: string, nodeId: string, over: Record<string, unknown> = {}) =>
    updatePlanNode({ rootThreadId: ROOT, planId, nodeId, status: "done", ...over });

  it.effect("completes a fileless node directly once its prerequisites are done", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const { store, planId } = yield* setup([
        { nodeId: "a", title: "Seam", kind: "build" },
        { nodeId: "b", title: "Build", kind: "build", dependsOn: ["a"] },
      ]);
      expect(yield* flipMessage(mark(planId, "b"))).toContain(
        'Node "b" is waiting on prerequisites: a.',
      );
      const done = yield* mark(planId, "a", { notes: "done by the coordinator" });
      expect(done.node).toMatchObject({
        status: "done",
        doneVia: "direct",
        attestedSha: null,
        notes: "done by the coordinator",
      });
      expect(done.node.finishedAt).not.toBeNull();
      expect((yield* mark(planId, "b")).node.doneVia).toBe("direct");
      expect((yield* store.plans.getNode(planId, "b"))?.status).toBe("done");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("completes a fileless node directly after a failed launch was reset", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT).idle(CHILD);
    return Effect.gen(function* () {
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
      const { store, planId } = yield* setup([{ nodeId: "a", title: "Seam", kind: "seam" }]);
      const refused = yield* flipMessage(
        updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "a",
          status: "running",
          threadId: CHILD,
        }),
      );
      expect(refused).toContain("is not approved");
      yield* approvePlanForTest(ROOT, planId);
      yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "running",
        threadId: CHILD,
      });
      yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "failed",
        notes: "child crashed",
      });
      yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "a", status: "pending" });
      expect((yield* store.plans.getNode(planId, "a"))?.launchCount).toBe(1);
      const done = yield* mark(planId, "a");
      expect(done.node.doneVia).toBe("direct");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("adopts a never-launched file-owning node only with notes", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const { planId } = yield* setup([
        { nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/lane.ts"] },
      ]);
      for (const notes of [undefined, null, "   "]) {
        const message = yield* flipMessage(
          mark(planId, "lane", notes === undefined ? {} : { notes }),
        );
        expect(message).toContain("requires notes describing the evidence");
      }
      const adopted = yield* mark(planId, "lane", { notes: "landed in commit abc, tests green" });
      expect(adopted.node).toMatchObject({ status: "done", doneVia: "direct" });
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("refuses to adopt a file-owning node that has launch history", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const { store, planId } = yield* setup([
        { nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/lane.ts"] },
      ]);
      yield* store.plans.claimNode(planId, "lane", {
        launchAttemptId: "la_hist",
        dispatchCommandId: "cmd-hist",
        clientRequestAlias: null,
        claimRootHead: null,
      });
      yield* store.plans.transitionNodeToPending(planId, "lane");
      const message = yield* flipMessage(mark(planId, "lane", { notes: "it is fine" }));
      expect(message).toContain("can only be marked done through plan_verify_lane");
      expect((yield* store.plans.getNode(planId, "lane"))?.status).toBe("pending");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect(
    "keeps decision nodes owner-only and refuses direct completion with open findings",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const { planId } = yield* setup([{ nodeId: "a", title: "Seam", kind: "build" }]);
        const decision = yield* addPlanDecision({
          rootThreadId: ROOT,
          callerId: ROOT,
          canGate: true,
          planId,
          question: "Which way?",
        });
        expect(yield* flipMessage(mark(planId, decision.node.nodeId))).toContain(
          "Decision nodes are resolved or reopened by the owner",
        );
        yield* addPlanFinding({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          source: "review",
          severity: "P1",
          summary: "still wrong",
          nodeId: "a",
        });
        expect(yield* flipMessage(mark(planId, "a"))).toContain("while findings are open: F1");
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect("starts a plan from a down-closed done set and offers the next wave", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const { view, planId } = yield* setup([
        { nodeId: "c", title: "Next", kind: "build", dependsOn: ["b"] },
        { nodeId: "b", title: "Second", kind: "build", dependsOn: ["a"], status: "done" },
        { nodeId: "a", title: "First", kind: "build", status: "done" },
      ]);
      const byId = new Map(view.nodes.map((node) => [node.nodeId, node]));
      expect(byId.get("a")).toMatchObject({ status: "done", doneVia: "direct" });
      expect(byId.get("b")).toMatchObject({ status: "done", doneVia: "direct" });
      expect(byId.get("c")?.status).toBe("pending");
      expect(view.counts).toMatchObject({ done: 2, pending: 1, ready: 0 });
      const unreviewed = yield* getPlanReady(ROOT, planId);
      expect(unreviewed.ready).toEqual([]);
      yield* approvePlanForTest(ROOT, planId);
      const ready = yield* getPlanReady(ROOT, planId);
      expect(ready.view.counts).toMatchObject({ done: 2, pending: 1, ready: 1 });
      expect(ready.ready.map((node) => node.nodeId)).toEqual(["c"]);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("rejects a non-down-closed done set before writing anything", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const message = yield* flipMessage(
        initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Bad Plan",
          nodes: [
            { nodeId: "a", title: "First", kind: "build" },
            { nodeId: "b", title: "Second", kind: "build", dependsOn: ["a"], status: "done" },
          ],
        }),
      );
      expect(message).toBe("Node b is done but prerequisite a is not");
      expect(yield* store.plans.getActive(ROOT)).toBeNull();
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("requires notes to start a plan with a file-owning node already done", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const nodes = (notes?: string) =>
        [
          {
            nodeId: "lane",
            title: "Lane",
            kind: "lane" as const,
            ownedFiles: ["src/lane.ts"],
            status: "done" as const,
            ...(notes === undefined ? {} : { notes }),
          },
        ] as const;
      const message = yield* flipMessage(
        initPlan({ rootThreadId: ROOT, callerId: ROOT, title: "P", nodes: nodes() }),
      );
      expect(message).toContain("requires notes describing the evidence");
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "P",
        nodes: nodes("landed in main"),
      });
      expect(view.nodes[0]).toMatchObject({ status: "done", doneVia: "direct" });
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("verifies attestedSha as a commit in the root checkout", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const { repoDir, baseSha } = yield* makeTempGitWorktree;
      world.idle(ROOT, { worktreePath: repoDir } as never);
      const store = yield* OrchStore;
      const missing = "b".repeat(40);
      const bad = yield* flipMessage(
        initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Attested",
          nodes: [{ nodeId: "a", title: "A", kind: "build", status: "done", attestedSha: missing }],
        }),
      );
      expect(bad).toBe(
        `attestedSha "${missing}" is ambiguous or not a commit; pass more characters.`,
      );
      expect(yield* store.plans.getActive(ROOT)).toBeNull();

      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Attested",
        nodes: [
          {
            nodeId: "a",
            title: "A",
            kind: "build",
            status: "done",
            attestedSha: baseSha.slice(0, 7),
            produces: ["Wire"],
          },
          { nodeId: "b", title: "B", kind: "build", dependsOn: ["a"], consumes: ["Wire"] },
        ],
      });
      const planId = view.plan!.planId;
      expect(view.nodes.find((n) => n.nodeId === "a")?.attestedSha).toBe(baseSha);
      expect((yield* store.plans.getNode(planId, "a"))?.attestedSha).toBe(baseSha);
      const brief = yield* getPlanBrief(ROOT, "b", planId);
      expect(brief.brief).toContain(`commit: ${baseSha.slice(0, 12)}`);

      expect(yield* flipMessage(mark(planId, "b", { attestedSha: missing }))).toContain(
        "is ambiguous or not a commit",
      );
      const blobSha = (yield* git(repoDir, ["rev-parse", "HEAD:README.md"])).stdout
        .toString("ascii")
        .trim();
      expect(yield* flipMessage(mark(planId, "b", { attestedSha: blobSha.slice(0, 7) }))).toBe(
        `attestedSha "${blobSha.slice(0, 7)}" is ambiguous or not a commit; pass more characters.`,
      );
      expect((yield* store.plans.getNode(planId, "b"))?.status).toBe("pending");
      const done = yield* mark(planId, "b", { attestedSha: baseSha.slice(0, 9) });
      expect(done.node).toMatchObject({ doneVia: "direct", attestedSha: baseSha });
      expect((yield* store.plans.getNode(planId, "b"))?.attestedSha).toBe(baseSha);
      expect(yield* flipMessage(mark(planId, "b", { attestedSha: baseSha }))).toContain(
        'only accepted together with status "done"',
      );
    }).pipe(Effect.scoped, Effect.provide(env(world)));
  });

  it.effect("rejects attestedSha without a git checkout or without status done", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const { planId } = yield* setup([{ nodeId: "a", title: "A", kind: "build" }]);
      const sha = "a".repeat(40);
      expect(yield* flipMessage(mark(planId, "a", { attestedSha: sha }))).toContain(
        "workspace_invalid",
      );
      expect(
        yield* flipMessage(
          updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "a", attestedSha: sha }),
        ),
      ).toContain('only accepted together with status "done"');
      expect(
        yield* flipMessage(
          initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "P",
            replace: true,
            nodes: [{ nodeId: "a", title: "A", kind: "build", attestedSha: sha }],
          }),
        ),
      ).toContain('attestedSha requires status "done"');
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("reopens a directly completed node only while nothing downstream progressed", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const { store, planId } = yield* setup([
        { nodeId: "a", title: "A", kind: "build" },
        { nodeId: "b", title: "B", kind: "build", dependsOn: ["a"] },
        { nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/x.ts"] },
      ]);
      yield* mark(planId, "a");
      yield* mark(planId, "b");
      const refused = yield* flipMessage(
        updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "a", status: "pending" }),
      );
      expect(refused).toContain("downstream nodes are running or done: b");
      yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "b", status: "pending" });
      const reopened = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "a",
        status: "pending",
      });
      expect(reopened.node).toMatchObject({ status: "pending", doneVia: null, attestedSha: null });

      yield* mark(planId, "lane", { notes: "adopted from main" });
      yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "lane", status: "pending" });
      const again = yield* mark(planId, "lane", { notes: "adopted again" });
      expect(again.node.doneVia).toBe("direct");
      expect((yield* store.plans.getNode(planId, "lane"))?.launchCount).toBe(0);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("accepts reviewSlot only on review nodes and only while pending", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT).idle(CHILD);
    return Effect.gen(function* () {
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
      const bad = yield* flipMessage(
        initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "P",
          nodes: [{ nodeId: "a", title: "A", kind: "build", reviewSlot: "rev-a" }],
        }),
      );
      expect(bad).toContain("reviewSlot is only valid on review nodes");

      const { store, planId, view } = yield* setup([
        { nodeId: "rv", title: "Review", kind: "review", reviewSlot: "rev-a" },
        { nodeId: "b", title: "B", kind: "build" },
      ]);
      expect(view.nodes.find((n) => n.nodeId === "rv")?.reviewSlot).toBe("rev-a");
      expect(view.nodes.find((n) => n.nodeId === "b")?.reviewSlot).toBeNull();

      const added = yield* addPlanNode({
        rootThreadId: ROOT,
        planId,
        node: { nodeId: "rv2", title: "Review 2", kind: "review", reviewSlot: "rev-a" },
      });
      expect(added.node.reviewSlot).toBe("rev-a");
      expect(
        yield* flipMessage(
          addPlanNode({
            rootThreadId: ROOT,
            planId,
            node: { nodeId: "c", title: "C", kind: "lane", reviewSlot: "rev-a" },
          }),
        ),
      ).toContain("reviewSlot is only valid on review nodes");

      const moved = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "rv",
        reviewSlot: "rev-b",
      });
      expect(moved.node.reviewSlot).toBe("rev-b");
      const cleared = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "rv",
        reviewSlot: null,
      });
      expect(cleared.node.reviewSlot).toBeNull();
      expect(
        yield* flipMessage(
          updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "b", reviewSlot: "rev-a" }),
        ),
      ).toContain("reviewSlot is only valid on review nodes");

      yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "rv",
        status: "running",
        threadId: CHILD,
      });
      expect(
        yield* flipMessage(
          updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "rv", reviewSlot: "rev-a" }),
        ),
      ).toContain("can only change while");
      expect((yield* store.plans.getNode(planId, "rv"))?.reviewSlot).toBeNull();
    }).pipe(Effect.provide(env(world)));
  });
});

describe("plan review gate on manual bind", () => {
  const flipMessage = <A, R>(effect: Effect.Effect<A, { readonly message: string }, R>) =>
    Effect.map(Effect.flip(effect), (error) => error.message);

  it.effect("binds only review nodes until the plan is approved", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT).working(CHILD).working(CHILD2);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
      yield* member(CHILD2, ROOT, ROOT, { taskId: "task-child-2" });
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Gated Bind",
        nodes: [
          { nodeId: "rv", title: "Review", kind: "review" },
          { nodeId: "b", title: "Build", kind: "build" },
        ],
      });
      const planId = view.plan!.planId;
      const refusal = yield* flipMessage(
        updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "b",
          status: "running",
          threadId: CHILD2,
        }),
      );
      expect(refusal).toContain(`Plan ${planId} is not approved.`);
      expect(refusal).toContain('Delegate a spec-reviewer (t3_orch_delegate role "spec-reviewer")');
      expect((yield* store.plans.getNode(planId, "b"))?.status).toBe("pending");

      const review = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "rv",
        status: "running",
        threadId: CHILD,
      });
      expect(review.node.status).toBe("running");

      yield* approvePlanForTest(ROOT, planId);
      const bound = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "b",
        status: "running",
        threadId: CHILD2,
      });
      expect(bound.node.status).toBe("running");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect(
    "guards decision_add against self-running dependsOn, warns on incomplete prereqs, and gates downstream nodes behind early-resolved decisions",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).working(LEAD).idle(CHILD);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* member(LEAD, ROOT, ROOT, { taskId: "task-lead" });
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
        const init = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Early Decision Plan",
          nodes: [
            { nodeId: "sl-perf", title: "Perf", kind: "review" },
            { nodeId: "done-node", title: "Done", kind: "review", status: "done" },
            { nodeId: "release", title: "Release", kind: "review" },
          ],
        });
        const planId = init.plan!.planId;
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "sl-perf",
          status: "running",
          threadId: LEAD,
        });

        const selfDepMsg = yield* flipMessage(
          addPlanDecision({
            rootThreadId: ROOT,
            callerId: LEAD,
            canGate: false,
            planId,
            question: "Should we tag?",
            dependsOn: ["sl-perf"],
          }),
        );
        expect(selfDepMsg).toContain('Cannot list your own running node "sl-perf" in dependsOn');

        const warned = yield* addPlanDecision({
          rootThreadId: ROOT,
          callerId: ROOT,
          canGate: true,
          planId,
          question: "Tag v0.1.3?",
          dependsOn: ["sl-perf"],
          gates: ["release"],
        });
        expect(warned.warning).toContain("sl-perf (running)");
        expect(warned.warning).toContain("resolve this decision immediately");
        expect(warned.warning).toContain("downstream nodes gated by this decision will still wait");

        const noWarning = yield* addPlanDecision({
          rootThreadId: ROOT,
          callerId: LEAD,
          canGate: false,
          planId,
          question: "After done node?",
          dependsOn: ["done-node"],
        });
        expect(noWarning.warning).toBeUndefined();

        yield* store.plans.resolveDecision(planId, warned.decision.decisionId, {
          answer: "Tag v0.1.3",
          optionId: null,
          deferredFindingIds: [],
          resolvedBy: "owner",
        });
        expect((yield* getPlanReady(ROOT, planId)).ready.map((n) => n.nodeId)).toEqual([]);

        // Chained decision D2 depending on resolved D1 still warns about unfinished sl-perf.
        const chainedWarned = yield* addPlanDecision({
          rootThreadId: ROOT,
          callerId: ROOT,
          canGate: false,
          planId,
          question: "Post release notes?",
          dependsOn: [warned.decision.nodeId],
        });
        expect(chainedWarned.warning).toContain("sl-perf (running)");

        const directBlocked = yield* flipMessage(
          updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "release", status: "done" }),
        );
        expect(directBlocked).toContain('Node "release" is waiting on prerequisites: sl-perf.');

        // A single plan_update_node call that removes the resolved decision gate and marks the
        // node done evaluates prerequisites against the post-edit graph and succeeds.
        yield* addPlanNode({
          rootThreadId: ROOT,
          planId,
          node: {
            nodeId: "ungated-done",
            title: "Ungated Done",
            kind: "review",
            dependsOn: [warned.decision.nodeId],
          },
        });
        const unblockedAfterEdit = yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "ungated-done",
          dependsOn: [],
          status: "done",
        });
        expect(unblockedAfterEdit.node.status).toBe("done");

        const launchBlocked = yield* flipMessage(
          launchPlanNode({
            scope: {
              environmentId: EnvironmentId.make("environment:test"),
              requestNamespace: "ns-test",
              thread: {
                threadId: ThreadId.make(ROOT),
                providerSessionId: "ns-test",
                providerInstanceId: ProviderInstanceId.make("codex"),
              },
              client: undefined,
              capabilities: new Set(["orchestration"]),
              issuedAt: 1,
            },
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "release",
            planId,
            task: "Ship release",
            dispatch: () => Effect.succeed({ childThreadId: CHILD, taskId: "task-child", raw: {} }),
          }),
        );
        expect(launchBlocked).toContain(
          'Node "release" is waiting on dependencies: sl-perf (running).',
        );

        world.idle(LEAD);
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "sl-perf",
          status: "done",
        });
        expect((yield* getPlanReady(ROOT, planId)).ready.map((n) => n.nodeId)).toEqual(["release"]);
        expect(
          (yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "release", status: "done" }))
            .node.status,
        ).toBe("done");
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect(
    "covers friction batch: runtime decision guard, done-node file collisions, 64-interface cap, review findings, and ended-thread running -> blocked",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).working(CHILD);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });

        // Runtime guard still rejects kind: "decision" on initPlan and addPlanNode.
        const initDecision = yield* flipMessage(
          initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Bad",
            nodes: [{ nodeId: "d1", title: "D1", kind: "decision" }],
          }),
        );
        expect(initDecision).toContain("Use decision_add to create decision nodes.");

        // plan_init allows unordered file overlap when one node starts done, and accepts 64 produces/consumes.
        const ifaces64 = Array.from({ length: 64 }, (_, i) => `Iface_${i}`);
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Friction Plan",
          nodes: [
            {
              nodeId: "done-lane",
              title: "Done Lane",
              kind: "lane",
              status: "done",
              notes: "adopted commit",
              ownedFiles: ["src/shared.ts"],
              produces: ifaces64,
            },
            {
              nodeId: "next-lane",
              title: "Next Lane",
              kind: "lane",
              ownedFiles: ["src/shared.ts"],
              dependsOn: [],
            },
            {
              nodeId: "consumer",
              title: "Consumer",
              kind: "build",
              dependsOn: ["done-lane"],
              consumes: ifaces64,
            },
            {
              nodeId: "rev",
              title: "Review",
              kind: "review",
              dependsOn: ["done-lane"],
            },
          ],
        });
        const planId = view.plan!.planId;
        expect(view.gate.valid).toBe(true);

        const addDecision = yield* flipMessage(
          addPlanNode({
            rootThreadId: ROOT,
            planId,
            node: { nodeId: "d2", title: "D2", kind: "decision" },
          }),
        );
        expect(addDecision).toContain("Use decision_add to create decision nodes.");

        const over64 = yield* flipMessage(
          addPlanNode({
            rootThreadId: ROOT,
            planId,
            node: {
              nodeId: "too-many-ifaces",
              title: "Too Many",
              kind: "seam",
              produces: Array.from({ length: 65 }, (_, i) => `Extra_${i}`),
            },
          }),
        );
        expect(over64).toContain("exceeds 64 interfaces");

        // Adding a new pending node overlapping an already-done node passes Gate-1.
        const added = yield* addPlanNode({
          rootThreadId: ROOT,
          planId,
          node: {
            nodeId: "followup-lane",
            title: "Followup",
            kind: "lane",
            dependsOn: ["next-lane"],
            ownedFiles: ["src/shared.ts"],
          },
        });
        expect(added.view.gate.valid).toBe(true);

        // Attaching finding to done node suggests reopening OR attaching to the review node.
        const doneFindingErr = yield* flipMessage(
          addPlanFinding({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            source: "review",
            severity: "P1",
            summary: "Regression found",
            nodeId: "done-lane",
          }),
        );
        expect(doneFindingErr).toContain(
          "reopen the node first or attach the finding to the review node",
        );

        // Attaching finding to a non-done review node succeeds and blocks marking the review done until closed.
        const revFinding = yield* addPlanFinding({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          source: "review",
          severity: "P0",
          summary: "BLOCK: missing test",
          nodeId: "rev",
          note: "Long review note ".repeat(20),
        });
        expect(revFinding.finding.nodeId).toBe("rev");

        // Bind review node to actively running CHILD: running -> blocked is refused with RUNNING_TO_BLOCKED_MSG.
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "rev",
          status: "running",
          threadId: CHILD,
        });
        const activeBlockErr = yield* flipMessage(
          updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "rev",
            status: "blocked",
            notes: "BLOCK finding F1",
          }),
        );
        expect(activeBlockErr).toContain(
          "A running node cannot be blocked. Cancel its thread and mark it failed, then block it.",
        );

        // Once bound thread has finished, running -> blocked succeeds, closes attempts, and clears planThreads.
        world.idle(CHILD);
        const blankNoteErr = yield* flipMessage(
          updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "rev",
            status: "blocked",
            notes: "   ",
          }),
        );
        expect(blankNoteErr).toContain('Transitioning a node to "blocked" requires notes.');

        const blocked = yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "rev",
          status: "blocked",
          notes: "Blocked on F1",
        });
        expect(blocked.node.status).toBe("blocked");
        expect(blocked.node.finishedAt).not.toBeNull();
        expect(yield* store.plans.findRunningNodeByThread(CHILD)).toBeNull();
        const attempts = yield* store.plans.listAttempts(planId, "rev");
        expect(attempts).toHaveLength(1);
        expect(attempts[0]?.endedAt).not.toBeNull();
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect(
    "allows failed -> running direct rebind on the same live resumed thread without dropping plan approval",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).working(CHILD).working(CHILD2);
      return Effect.gen(function* () {
        yield* member(CHILD, ROOT, ROOT);
        yield* member(CHILD2, ROOT, ROOT);
        const store = yield* OrchStore;
        const init = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Failed direct rebind",
          nodes: [
            { nodeId: "work", title: "Work", kind: "build" },
            { nodeId: "rev", title: "Review", kind: "review", reviewSlot: "code" },
          ],
        });
        const planId = init.plan!.planId;
        yield* approvePlanForTest(ROOT, planId);
        const before = (yield* store.plans.get(planId))!;

        // Bind both nodes, idle them, mark failed, then resume the same threads (running) and rebind directly.
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "work",
          status: "running",
          threadId: CHILD,
        });
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "rev",
          status: "running",
          threadId: CHILD2,
        });
        world.idle(CHILD).idle(CHILD2);
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "work",
          status: "failed",
          notes: "round 1 failed",
        });
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "rev",
          status: "failed",
          notes: "review round 1 failed",
        });

        // Threads are actively running again (e.g. after t3_orch_send) and rebind directly without quiescence.
        world.working(CHILD).working(CHILD2);
        const reboundWork = yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "work",
          status: "running",
          threadId: CHILD,
          notes: "round 2 resumed",
        });
        expect(reboundWork.node.status).toBe("running");
        expect(reboundWork.node.threadId).toBe(CHILD);
        expect(reboundWork.node.notes).toBe("round 2 resumed");
        expect(reboundWork.node.launchCount).toBe(2);

        const reboundRev = yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "rev",
          status: "running",
          threadId: CHILD2,
          notes: "review round 2 resumed",
        });
        expect(reboundRev.node.status).toBe("running");
        expect(reboundRev.node.threadId).toBe(CHILD2);
        expect(reboundRev.node.notes).toBe("review round 2 resumed");

        const after = (yield* store.plans.get(planId))!;
        expect(after.reviewState).toBe("owner_approved");
        expect(after.structuralRevision).toBe(before.structuralRevision);
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect(
    "requires prior thread quiescence when failed -> running rebinds to a different thread",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD).working(CHILD2);
      return Effect.gen(function* () {
        yield* member(CHILD, ROOT, ROOT);
        yield* member(CHILD2, ROOT, ROOT);
        const init = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Failed cross-thread rebind",
          nodes: [{ nodeId: "rev", title: "Review", kind: "review" }],
        });
        const planId = init.plan!.planId;

        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "rev",
          status: "running",
          threadId: CHILD,
        });
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "rev",
          status: "failed",
          notes: "stale reviewer",
        });

        // Prior thread CHILD is still live -> rebinding to CHILD2 is rejected.
        world.working(CHILD);
        const busyErr = yield* flipMessage(
          updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "rev",
            status: "running",
            threadId: CHILD2,
            notes: "handoff",
          }),
        );
        expect(busyErr).toContain("is still running; cancel it with task_cancel first.");

        // Once prior thread CHILD is quiescent, rebinding to live CHILD2 succeeds.
        world.idle(CHILD);
        const rebound = yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "rev",
          status: "running",
          threadId: CHILD2,
          notes: "handoff to child2",
        });
        expect(rebound.node.status).toBe("running");
        expect(rebound.node.threadId).toBe(CHILD2);
        expect(rebound.node.notes).toBe("handoff to child2");
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect(
    "failed -> running enforces prereqs, file overlap, plan approval, thread-in-use, and reviewSlot conflicts",
    () => {
      resetPlanRuntimeForTests();
      const PROJECT_ID = ProjectId.make("project:failed-rebind");
      const world = new Phase3World().idle(ROOT).idle(CHILD).idle(CHILD2);
      return Effect.gen(function* () {
        const path = yield* Path.Path;
        const { repoDir, wtDir, baseSha } = yield* makeTempGitWorktree;
        const wtDir2 = path.join(path.dirname(wtDir), "lane-wt-2");
        yield* git(repoDir, ["worktree", "add", "-b", "lane-2-branch", wtDir2, "main"]);

        world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repoDir } as never);
        world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: wtDir } as never);
        world.idle(CHILD2, { projectId: PROJECT_ID, worktreePath: wtDir2 } as never);
        const projectLayer = Layer.mock(ProjectService.ProjectService)({
          getById: () => Effect.succeedSome({ id: PROJECT_ID, workspaceRoot: repoDir } as never),
        });

        yield* Effect.gen(function* () {
          yield* member(CHILD, ROOT, ROOT);
          yield* member(CHILD2, ROOT, ROOT);

          const init = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Failed rebind guards",
            nodes: [
              { nodeId: "prereq", title: "Prereq", kind: "build" },
              { nodeId: "dep", title: "Dependent", kind: "build", dependsOn: ["prereq"] },
              { nodeId: "lane1", title: "Lane 1", kind: "lane", ownedFiles: ["src/a.ts"] },
              { nodeId: "lane2", title: "Lane 2", kind: "lane", ownedFiles: ["src/b.ts"] },
              { nodeId: "r1", title: "Rev 1", kind: "review", reviewSlot: "slot-a" },
              { nodeId: "r2", title: "Rev 2", kind: "review", reviewSlot: "slot-a" },
            ],
          });
          const planId = init.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);

          // 1. Move dep to failed, then reopen prereq -> failed -> running on dep rejected for prereq.
          yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "prereq", status: "done" });
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "dep",
            status: "running",
            threadId: CHILD,
          });
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "dep",
            status: "failed",
            notes: "err",
          });
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "prereq",
            status: "pending",
          });
          const prereqErr = yield* flipMessage(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "dep",
              status: "running",
              threadId: CHILD,
            }),
          );
          expect(prereqErr).toContain('Node "dep" is not ready to start.');

          // 2. Prereq done again; reopening it did not change dep, so dep keeps its node approval.
          yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "prereq", status: "done" });
          const store = yield* OrchStore;
          expect((yield* store.plans.getNode(planId, "dep"))?.reviewPending).toBe(false);

          yield* approvePlanForTest(ROOT, planId);

          // 3. Thread-in-use conflict: CHILD is bound to running r1 -> dep cannot bind CHILD.
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "r1",
            status: "running",
            threadId: CHILD,
          });
          const threadInUseErr = yield* flipMessage(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "dep",
              status: "running",
              threadId: CHILD,
            }),
          );
          expect(threadInUseErr).toContain("is already bound to running node");

          // 4. Duplicate reviewSlot conflict: r2 failed -> running while r1 holds slot-a.
          yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "r1", status: "done" });
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "r2",
            status: "running",
            threadId: CHILD2,
          });
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "r2",
            status: "failed",
            notes: "r2 fail",
          });
          yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "r1", status: "pending" });
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "r1",
            status: "running",
            threadId: CHILD,
          });
          const slotErr = yield* flipMessage(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "r2",
              status: "running",
              threadId: CHILD2,
            }),
          );
          expect(slotErr).toContain(
            'Node "r2" waits on review slot "slot-a" held by running node "r1"',
          );

          // 4b. Clearing reviewSlot: null together with pending -> running must NOT trip the stale slot conflict.
          yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "r2", status: "pending" });
          const clearedSlot = yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "r2",
            reviewSlot: null,
            status: "running",
            threadId: CHILD2,
          });
          expect(clearedSlot.node.status).toBe("running");
          expect(clearedSlot.node.reviewSlot).toBeNull();
          yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "r2", status: "done" });

          // 5. expectedRevision staleness and MAX_LAUNCH_COUNT on failed -> running.
          yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "r1", status: "done" });
          yield* approvePlanForTest(ROOT, planId);
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane1",
            status: "running",
            threadId: CHILD,
            baseRef: baseSha,
          });
          const failedLane1 = yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane1",
            status: "failed",
            notes: "lane1 failed",
          });
          const staleErr = yield* flipMessage(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "lane1",
              expectedRevision: failedLane1.node.revision - 1,
              status: "running",
              threadId: CHILD,
              baseRef: baseSha,
            }),
          );
          expect(staleErr).toContain("Node changed since you read it.");

          // Hit MAX_LAUNCH_COUNT (20) on lane1 -> failed -> running must refuse.
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane1",
            status: "running",
            threadId: CHILD,
            baseRef: baseSha,
          });
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane1",
            status: "failed",
            notes: "fail 2",
          });
          for (let attempt = 3; attempt <= 20; attempt += 1) {
            yield* updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "lane1",
              status: "running",
              threadId: CHILD,
              baseRef: baseSha,
            });
            yield* updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "lane1",
              status: "failed",
              notes: `fail ${attempt}`,
            });
          }
          const maxLaunchErr = yield* flipMessage(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "lane1",
              status: "running",
              threadId: CHILD,
              baseRef: baseSha,
            }),
          );
          expect(maxLaunchErr).toContain('Node "lane1" is not ready to start.');
        }).pipe(Effect.provide(Layer.mergeAll(env(world), projectLayer)));
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
          ),
        ),
      );
    },
  );

  it.effect(
    "validates addPlanDecision context and supersedesDecisionId, and enforces spec lifecycle rules",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD);
      return Effect.gen(function* () {
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child-spec" });
        const store = yield* OrchStore;

        // initPlan rejects oversize spec.
        const initOverflow = yield* flipMessage(
          initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Spec Overflow",
            nodes: [
              {
                nodeId: "n1",
                title: "N1",
                kind: "build",
                spec: "s".repeat(PLAN_LIMITS.maxNodeSpecStored + 1),
              },
            ],
          }),
        );
        expect(initOverflow).toContain(String(PLAN_LIMITS.maxNodeSpecStored));

        const init = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Spec And Decisions",
          nodes: [
            { nodeId: "a", title: "Node A", kind: "build", spec: "  Build A carefully  " },
            { nodeId: "b", title: "Node B", kind: "build", spec: "   " },
          ],
        });
        const planId = init.plan!.planId;
        expect((yield* store.plans.getNode(planId, "a"))?.spec).toBe("Build A carefully");
        expect((yield* store.plans.getNode(planId, "b"))?.spec).toBeNull();

        // addPlanNode trims spec, treats blank as null, and rejects overflow.
        expect(
          yield* flipMessage(
            addPlanNode({
              rootThreadId: ROOT,
              planId,
              node: {
                nodeId: "bad-spec",
                title: "Bad",
                kind: "build",
                spec: "x".repeat(PLAN_LIMITS.maxNodeSpecStored + 1),
              },
            }),
          ),
        ).toContain(String(PLAN_LIMITS.maxNodeSpecStored));

        yield* addPlanNode({
          rootThreadId: ROOT,
          planId,
          node: { nodeId: "c", title: "Node C", kind: "build", spec: "  Do C  " },
        });
        expect((yield* store.plans.getNode(planId, "c"))?.spec).toBe("Do C");

        // Decision context trim/blank/overflow and supersedesDecisionId validation.
        const ctxOverflow = yield* flipMessage(
          addPlanDecision({
            rootThreadId: ROOT,
            callerId: ROOT,
            canGate: true,
            planId,
            question: "Q1?",
            context: "c".repeat(PLAN_LIMITS.maxDecisionContext + 1),
          }),
        );
        expect(ctxOverflow).toContain(String(PLAN_LIMITS.maxDecisionContext));

        const missingSup = yield* flipMessage(
          addPlanDecision({
            rootThreadId: ROOT,
            callerId: ROOT,
            canGate: true,
            planId,
            question: "Q1?",
            supersedesDecisionId: "D99",
          }),
        );
        expect(missingSup).toContain("D99");

        const d1 = yield* addPlanDecision({
          rootThreadId: ROOT,
          callerId: ROOT,
          canGate: true,
          planId,
          question: "  " + "q".repeat(PLAN_LIMITS.maxDecisionQuestion) + "  ",
          context: "   ",
        });
        expect(d1.decision.question).toBe("q".repeat(PLAN_LIMITS.maxDecisionQuestion));
        expect(d1.decision.context).toBeNull();
        expect(d1.decision.supersedesDecisionId).toBeNull();

        const d2 = yield* addPlanDecision({
          rootThreadId: ROOT,
          callerId: ROOT,
          canGate: true,
          planId,
          question: "Follow-up?",
          context: "  Refines D1 with extra detail  ",
          supersedesDecisionId: d1.decision.decisionId,
        });
        expect(d2.decision.context).toBe("Refines D1 with extra detail");
        expect(d2.decision.supersedesDecisionId).toBe(d1.decision.decisionId);

        // Spec is disallowed on decision nodes.
        expect(
          yield* flipMessage(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: d1.node.nodeId,
              spec: "not allowed",
            }),
          ),
        ).toContain("Decision node topology fields cannot be modified");

        // updatePlanNode trims spec, clears on blank/null, rejects overflow.
        expect(
          yield* flipMessage(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "b",
              spec: "z".repeat(PLAN_LIMITS.maxNodeSpecStored + 1),
            }),
          ),
        ).toContain(String(PLAN_LIMITS.maxNodeSpecStored));

        yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "b", spec: "  Spec B  " });
        expect((yield* store.plans.getNode(planId, "b"))?.spec).toBe("Spec B");
        yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "b", spec: "   " });
        expect((yield* store.plans.getNode(planId, "b"))?.spec).toBeNull();

        // Approve, bind to running: editing spec while running is disallowed.
        yield* approvePlanForTest(ROOT, planId);
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "a",
          status: "running",
          threadId: CHILD,
        });
        expect(
          yield* flipMessage(
            updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "a", spec: "cannot edit" }),
          ),
        ).toContain('while node "a" is running');

        // Fail and retry preserves spec alongside runtime notes; brief renders both sections.
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "a",
          status: "failed",
          notes: "unit test failed in foo.test.ts",
        });
        expect(yield* store.plans.getNode(planId, "a")).toMatchObject({
          status: "failed",
          spec: "Build A carefully",
          notes: "unit test failed in foo.test.ts",
        });
        yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "a", status: "pending" });
        expect(yield* store.plans.getNode(planId, "a")).toMatchObject({
          status: "pending",
          spec: "Build A carefully",
          notes: "unit test failed in foo.test.ts",
          launchCount: 1,
        });
        const retryBrief = yield* getPlanBrief(ROOT, "a", planId);
        expect(retryBrief.brief).toContain("### spec\nBuild A carefully");
        expect(retryBrief.brief).toContain(
          "### notes (last outcome)\nunit test failed in foo.test.ts",
        );

        // Spec is disallowed while done.
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "c",
          status: "done",
          notes: "completed directly",
        });
        expect(
          yield* flipMessage(
            updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "c", spec: "too late" }),
          ),
        ).toContain('while node "c" is done');
      }).pipe(Effect.provide(env(world)));
    },
  );
});

describe("running ownedFiles amendment, inactive re-bind and recovery hints", () => {
  const PROJECT_ID = ProjectId.make("project:amend");
  const flipMessage = <A, R>(effect: Effect.Effect<A, { readonly message: string }, R>) =>
    Effect.map(Effect.flip(effect), (error) => error.message);

  const withRepo = <A, E, R>(
    world: Phase3World,
    body: (repo: {
      readonly repoDir: string;
      readonly wtDir: string;
      readonly baseSha: string;
    }) => Effect.Effect<A, E, R>,
  ) =>
    Effect.gen(function* () {
      const repo = yield* makeTempGitWorktree;
      world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repo.repoDir } as never);
      world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: repo.wtDir } as never);
      const projectLayer = Layer.mock(ProjectService.ProjectService)({
        getById: () => Effect.succeedSome({ id: PROJECT_ID, workspaceRoot: repo.repoDir } as never),
      });
      return yield* Effect.gen(function* () {
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
        return yield* body(repo);
      }).pipe(Effect.provide(Layer.mergeAll(env(world), projectLayer)));
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          NodeServices.layer,
          VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
        ),
      ),
    );

  const claimLane = (
    planId: string,
    nodeId: string,
    bind?: {
      readonly wtDir: string;
      readonly baseSha: string;
      readonly source: "prepared" | "manual";
    },
  ) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      return yield* store.plans.claimNode(planId, nodeId, {
        launchAttemptId: `la_${nodeId}_1`,
        dispatchCommandId: `cmd-${nodeId}-1`,
        clientRequestAlias: null,
        claimRootHead: bind?.baseSha ?? null,
        ...(bind === undefined
          ? {}
          : {
              threadId: CHILD,
              taskId: "task-child",
              worktreePath: bind.wtDir,
              baseCommitSha: bind.baseSha,
              baseSource: bind.source,
            }),
      });
    });

  const commitFile = (wtDir: string, relPath: string) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      yield* fs.makeDirectory(path.dirname(path.join(wtDir, relPath)), { recursive: true });
      yield* fs.writeFileString(path.join(wtDir, relPath), `export const v = "${relPath}";\n`);
      yield* git(wtDir, ["add", relPath]);
      yield* git(wtDir, ["commit", "-m", `add ${relPath}`]);
    });

  it.effect("amends ownedFiles on a running worktree lane and verifies the added file", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT).idle(CHILD);
    return withRepo(world, ({ wtDir, baseSha }) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Amend Plan",
          nodes: [
            { nodeId: "lane-1", title: "Lane 1", kind: "lane", ownedFiles: ["src/a.ts"] },
            { nodeId: "lane-2", title: "Lane 2", kind: "lane", ownedFiles: ["lib/**"] },
            { nodeId: "free", title: "Free", kind: "build" },
          ],
        });
        const planId = view.plan!.planId;
        yield* claimLane(planId, "lane-1", { wtDir, baseSha, source: "prepared" });
        yield* claimLane(planId, "lane-2");
        yield* claimLane(planId, "free");
        const update = (nodeId: string, over: Record<string, unknown>) =>
          updatePlanNode({ rootThreadId: ROOT, planId, nodeId, ...over });

        for (const over of [{ spec: "new spec" }, { title: "Renamed" }, { dependsOn: ["free"] }]) {
          expect(yield* flipMessage(update("lane-1", over))).toContain(
            'Topology fields cannot be edited while node "lane-1" is running',
          );
        }
        expect(
          yield* flipMessage(
            update("lane-1", { ownedFiles: ["src/a.ts", "src/b.ts"], title: "X" }),
          ),
        ).toContain("can only be edited on their own");
        expect(
          yield* flipMessage(
            update("lane-1", { ownedFiles: ["src/a.ts", "src/b.ts"], status: "running" }),
          ),
        ).toContain("can only be edited on their own");
        expect(yield* flipMessage(update("lane-1", { ownedFiles: [] }))).toContain(
          "cannot switch between file-owning and fileless",
        );
        expect(yield* flipMessage(update("free", { ownedFiles: ["src/z.ts"] }))).toContain(
          "cannot switch between file-owning and fileless",
        );
        expect(
          yield* flipMessage(update("lane-1", { ownedFiles: ["src/a.ts", "lib/x.ts"] })),
        ).toContain('running node "lane-2"');
        expect((yield* store.plans.getNode(planId, "lane-1"))?.ownedFiles).toEqual(["src/a.ts"]);
        expect(yield* store.plans.listAttempts(planId, "lane-1")).toHaveLength(1);

        yield* commitFile(wtDir, "src/a.ts");
        yield* commitFile(wtDir, "src/extra.ts");
        const refused = yield* verifyPlanLane({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          nodeId: "lane-1",
          markDone: true,
        });
        expect(refused.verify.ok).toBe(false);
        expect((yield* store.plans.getNode(planId, "lane-1"))?.status).toBe("running");

        const amended = yield* update("lane-1", { ownedFiles: ["src/a.ts", "src/extra.ts"] });
        expect(amended.node.ownedFiles).toEqual(["src/a.ts", "src/extra.ts"]);
        const row = (yield* store.plans.getNode(planId, "lane-1"))!;
        expect(row.launchAttemptId).toBe("la_lane-1_1");
        const attempts = yield* store.plans.listAttempts(planId, "lane-1");
        expect(attempts).toHaveLength(2);
        const closed = attempts.find((a) => a.launchAttemptId === "la_lane-1_1")!;
        const open = attempts.find((a) => a.launchAttemptId !== "la_lane-1_1")!;
        expect(closed).toMatchObject({ ownedFiles: ["src/a.ts"] });
        expect(closed.endedAt).not.toBeNull();
        expect(open).toMatchObject({
          ownedFiles: ["src/a.ts", "src/extra.ts"],
          endedAt: null,
        });

        const done = yield* verifyPlanLane({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          nodeId: "lane-1",
          markDone: true,
        });
        expect(done.verify.ok).toBe(true);
        expect(done.verify.done).toBe(true);
        expect((yield* store.plans.getNode(planId, "lane-1"))?.status).toBe("done");
        expect(
          (yield* store.plans.listAttempts(planId, "lane-1")).every((a) => a.endedAt !== null),
        ).toBe(true);
      }),
    );
  });

  it.effect.each([
    { inactive: "blocked", source: "prepared" },
    { inactive: "blocked", source: "manual" },
    { inactive: "failed", source: "prepared" },
    { inactive: "failed", source: "manual" },
  ] as const)(
    "re-binds a $inactive worktree lane to the same thread keeping its $source base",
    ({ inactive, source }) => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD);
      return withRepo(world, ({ wtDir, baseSha }) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Rebind Plan",
            nodes: [{ nodeId: "lane-1", title: "Lane 1", kind: "lane", ownedFiles: ["src/**"] }],
          });
          const planId = view.plan!.planId;
          yield* claimLane(planId, "lane-1", { wtDir, baseSha, source });
          yield* commitFile(wtDir, "src/index.ts");
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane-1",
            status: inactive,
            notes: "paused",
          });
          yield* approvePlanForTest(ROOT, planId);

          const message = yield* flipMessage(
            verifyPlanLane({ rootThreadId: ROOT, callerId: ROOT, planId, nodeId: "lane-1" }),
          );
          expect(message).toContain(`current status: ${inactive}`);
          expect(message).toContain(
            'Re-bind its child thread with plan_update_node { nodeId: "lane-1", status: "running", threadId, baseRef } first, then re-run plan_verify_lane.',
          );

          const rebound = yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane-1",
            status: "running",
            threadId: CHILD,
          });
          expect(rebound.node).toMatchObject({
            status: "running",
            baseSource: source,
            baseCommitSha: baseSha,
          });
          expect((yield* store.plans.getNode(planId, "lane-1"))?.launchCount).toBe(2);

          const done = yield* verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "lane-1",
            markDone: true,
          });
          expect(done.verify.ok).toBe(true);
          expect(done.verify.done).toBe(true);
        }),
      );
    },
  );

  it.effect(
    "re-binds a blocked lane to another thread only once the old thread is quiescent",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD);
      return withRepo(world, ({ wtDir, baseSha }) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          world.idle(CHILD2, { projectId: PROJECT_ID, worktreePath: wtDir } as never);
          yield* member(CHILD2, ROOT, ROOT, { taskId: "task-child-2" });
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Cross Thread Plan",
            nodes: [{ nodeId: "lane-1", title: "Lane 1", kind: "lane", ownedFiles: ["src/**"] }],
          });
          const planId = view.plan!.planId;
          yield* claimLane(planId, "lane-1", { wtDir, baseSha, source: "prepared" });
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane-1",
            status: "blocked",
            notes: "paused",
          });
          yield* approvePlanForTest(ROOT, planId);
          const rebind = (over: Record<string, unknown>) =>
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "lane-1",
              status: "running",
              threadId: CHILD2,
              ...over,
            });

          expect(yield* flipMessage(rebind({}))).toContain("explicit baseRef");
          world.working(CHILD, { projectId: PROJECT_ID, worktreePath: wtDir } as never);
          expect(yield* flipMessage(rebind({ baseRef: baseSha }))).toContain(
            "is still running; cancel it with task_cancel first.",
          );
          expect((yield* store.plans.getNode(planId, "lane-1"))?.status).toBe("blocked");

          world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: wtDir } as never);
          const rebound = yield* rebind({ baseRef: baseSha, notes: "resumed" });
          expect(rebound.node).toMatchObject({ status: "running", baseSource: "manual" });
          expect(yield* store.plans.getNode(planId, "lane-1")).toMatchObject({
            threadId: CHILD2,
            notes: "resumed",
          });
          expect(yield* store.plans.findRunningNodeByThread(CHILD)).toBeNull();
          expect((yield* store.plans.findRunningNodeByThread(CHILD2))?.nodeId).toBe("lane-1");
        }),
      );
    },
  );

  it.effect(
    "requires the old thread to be quiescent before a blocked node resets to pending",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD);
      return withRepo(world, ({ wtDir, baseSha, repoDir }) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Quiesce Plan",
            nodes: [{ nodeId: "lane-1", title: "Lane 1", kind: "lane", ownedFiles: ["src/**"] }],
          });
          const planId = view.plan!.planId;
          yield* claimLane(planId, "lane-1", { wtDir, baseSha, source: "prepared" });
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane-1",
            status: "blocked",
            notes: "paused",
          });
          world.working(CHILD, { projectId: PROJECT_ID, worktreePath: wtDir } as never);
          const toPending = {
            rootThreadId: ROOT,
            planId,
            nodeId: "lane-1",
            status: "pending",
          } as const;
          expect(yield* flipMessage(updatePlanNode(toPending))).toContain(
            "is still running; cancel it with task_cancel first.",
          );
          expect((yield* store.plans.getNode(planId, "lane-1"))?.status).toBe("blocked");

          world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: wtDir } as never);
          yield* updatePlanNode(toPending);
          expect(yield* store.plans.getNode(planId, "lane-1")).toMatchObject({
            status: "pending",
            threadId: null,
            baseCommitSha: null,
          });
          expect(repoDir).not.toBe(wtDir);
        }),
      );
    },
  );

  it.effect(
    "tells the caller how to re-bind when a launched file-owning node cannot be verified or adopted",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Hint Plan",
          nodes: [{ nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/lane.ts"] }],
        });
        const planId = view.plan!.planId;
        const verify = () =>
          flipMessage(
            verifyPlanLane({ rootThreadId: ROOT, callerId: ROOT, planId, nodeId: "lane" }),
          );
        const hint =
          'Re-bind its child thread with plan_update_node { nodeId: "lane", status: "running", threadId, baseRef }';

        expect(yield* verify()).toContain(`${hint} first, then re-run plan_verify_lane.`);

        yield* claimLane(planId, "lane");
        yield* store.plans.transitionNodeToPending(planId, "lane");
        const adopt = yield* flipMessage(
          updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane",
            status: "done",
            notes: "ok",
          }),
        );
        expect(adopt).toContain(
          "can only be marked done through plan_verify_lane with markDone: true.",
        );
        expect(adopt).toContain(`${hint} and then run plan_verify_lane.`);

        for (const status of ["blocked", "failed"] as const) {
          yield* store.plans.claimNode(planId, "lane", {
            launchAttemptId: `la_${status}`,
            dispatchCommandId: `cmd-${status}`,
            clientRequestAlias: null,
            claimRootHead: null,
            allowFromFailed: true,
            allowFromBlocked: true,
          });
          yield* store.plans.transitionNodeStatus(planId, "lane", { status, notes: "stopped" });
          const message = yield* verify();
          expect(message).toContain(`current status: ${status}`);
          expect(message).toContain(`${hint} first, then re-run plan_verify_lane.`);
        }
      }).pipe(Effect.provide(env(world)));
    },
  );
});

describe("plan_mutate atomic batching", () => {
  const testEnv = (world: Phase3World) => Layer.mergeAll(world.layer, layerWithRoots([ROOT]));

  it.effect(
    "Test 8: 6-op structural batch bumps planRevision and structuralRevision by 1 and invalidates approval once",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const init = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Batch Plan",
          nodes: [
            { nodeId: "base", title: "Base", kind: "seam" },
            { nodeId: "keep", title: "Keep", kind: "lane", notes: "v0" },
            { nodeId: "drop", title: "Drop", kind: "lane", dependsOn: ["base"] },
            { nodeId: "gate", title: "Gate", kind: "build", dependsOn: ["drop"] },
          ],
        });
        const planId = init.plan!.planId;
        yield* approvePlanForTest(ROOT, planId);

        const beforeNonStruct = (yield* store.plans.get(planId))!;
        const nonStruct = yield* mutatePlan({
          rootThreadId: ROOT,
          planId,
          expectedRevision: beforeNonStruct.revision,
          ops: [
            { op: "update", nodeId: "keep", notes: "note-1" },
            { op: "update", nodeId: "gate", notes: "note-2" },
          ],
        });
        const afterNonStruct = (yield* store.plans.get(planId))!;
        expect(nonStruct.planRevision).toBe(beforeNonStruct.revision + 1);
        expect(afterNonStruct.structuralRevision).toBe(beforeNonStruct.structuralRevision);
        expect(afterNonStruct.reviewState).toBe("owner_approved");
        expect(afterNonStruct.reviewGeneration).toBe(beforeNonStruct.reviewGeneration);
        expect(nonStruct.nodes.map((n) => n.nodeId)).toEqual(["keep", "gate"]);
        expect(nonStruct.removedNodeIds).toEqual([]);

        const beforeStruct = afterNonStruct;
        const mutated = yield* mutatePlan({
          rootThreadId: ROOT,
          planId,
          expectedRevision: beforeStruct.revision,
          ops: [
            {
              op: "add",
              node: {
                nodeId: "p1",
                title: "P1",
                kind: "lane",
                dependsOn: ["base"],
                exclusiveResource: "gpu",
              },
            },
            { op: "add", node: { nodeId: "p2", title: "P2", kind: "lane", dependsOn: ["p1"] } },
            {
              op: "add",
              node: {
                nodeId: "p3",
                title: "P3",
                kind: "review",
                dependsOn: ["p2"],
                reviewSlot: "rev-main",
              },
            },
            {
              op: "update",
              nodeId: "gate",
              title: "Gate v2",
              dependsOn: ["p1", "p2", "p3"],
              exclusiveResource: "gpu",
            },
            { op: "remove", nodeId: "drop" },
            { op: "update", nodeId: "keep", title: "Keep v2", notes: "v1" },
          ],
        });
        const afterStruct = (yield* store.plans.get(planId))!;
        expect(mutated.planRevision).toBe(beforeStruct.revision + 1);
        expect(afterStruct.revision).toBe(beforeStruct.revision + 1);
        expect(afterStruct.structuralRevision).toBe(beforeStruct.structuralRevision + 1);
        expect(afterStruct.reviewState).toBe("unreviewed");
        expect(afterStruct.reviewReason).toBe("changed");
        expect(afterStruct.reviewGeneration).toBe(beforeStruct.reviewGeneration + 1);
        expect(mutated.nodes.map((n) => n.nodeId)).toEqual(["p1", "p2", "p3", "gate", "keep"]);
        expect(mutated.removedNodeIds).toEqual(["drop"]);
        expect(mutated.nodes.find((n) => n.nodeId === "p1")?.exclusiveResource).toBe("gpu");
        expect(mutated.nodes.find((n) => n.nodeId === "p3")?.reviewSlot).toBe("rev-main");
        expect(mutated.nodes.find((n) => n.nodeId === "gate")?.exclusiveResource).toBe("gpu");
        const snap = (yield* store.plans.getSnapshot(planId))!;
        expect(snap.nodes.some((n) => n.nodeId === "drop")).toBe(false);
        expect(
          snap.edges
            .filter((e) => e.nodeId === "gate")
            .map((e) => e.dependsOn)
            .toSorted(),
        ).toEqual(["p1", "p2", "p3"]);
      }).pipe(Effect.provide(testEnv(world)));
    },
  );

  it.effect(
    "Test 9 & 10: op 5 of 6 failure, batch cycle failure, and stale expectedRevision roll back completely",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const init = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Rollback Plan",
          nodes: [
            { nodeId: "a", title: "A", kind: "seam" },
            { nodeId: "b", title: "B", kind: "lane", dependsOn: ["a"] },
            { nodeId: "gate", title: "Gate", kind: "build", dependsOn: ["b"] },
          ],
        });
        const planId = init.plan!.planId;
        const beforeSnap = (yield* store.plans.getSnapshot(planId))!;

        const opFail = yield* Effect.flip(
          mutatePlan({
            rootThreadId: ROOT,
            planId,
            expectedRevision: beforeSnap.plan.revision,
            ops: [
              { op: "add", node: { nodeId: "n1", title: "N1", kind: "lane", dependsOn: ["a"] } },
              { op: "add", node: { nodeId: "n2", title: "N2", kind: "lane", dependsOn: ["n1"] } },
              { op: "update", nodeId: "gate", title: "Gate temp" },
              { op: "add", node: { nodeId: "n3", title: "N3", kind: "build" } },
              { op: "remove", nodeId: "b" },
              { op: "update", nodeId: "a", notes: "never reached" },
            ],
          }),
        );
        expect(opFail._tag).toBe("PlanInvalid");
        expect(opFail.message).toMatch(/^ops\[4\] remove "b": /);
        expect(yield* store.plans.getSnapshot(planId)).toEqual(beforeSnap);

        const batchFail = yield* Effect.flip(
          mutatePlan({
            rootThreadId: ROOT,
            planId,
            expectedRevision: beforeSnap.plan.revision,
            ops: [
              { op: "add", node: { nodeId: "n1", title: "N1", kind: "lane", dependsOn: ["gate"] } },
              { op: "update", nodeId: "a", dependsOn: ["n1"] },
            ],
          }),
        );
        expect(batchFail._tag).toBe("PlanInvalid");
        expect(batchFail.message).toMatch(/^batch: /);
        expect(yield* store.plans.getSnapshot(planId)).toEqual(beforeSnap);

        const stale = yield* Effect.flip(
          mutatePlan({
            rootThreadId: ROOT,
            planId,
            expectedRevision: beforeSnap.plan.revision + 99,
            ops: [{ op: "update", nodeId: "a", notes: "stale" }],
          }),
        );
        expect(stale._tag).toBe("PlanStale");
        expect(yield* store.plans.getSnapshot(planId)).toEqual(beforeSnap);
      }).pipe(Effect.provide(testEnv(world)));
    },
  );

  it.effect(
    "Test 11: SQL trigger abort (T-N14 via raw store poke) at op 2 rolls back with ops[2] prefix",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      const sqliteLayer = NodeSqliteClient.layer({ filename: ":memory:" });
      const sqlEnv = Layer.mergeAll(
        world.layer,
        layerWithRoots([ROOT], layerFromSql().pipe(Layer.provide(sqliteLayer))),
        sqliteLayer,
      );
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const sql = yield* SqlClient.SqlClient;
        const init = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Trigger Plan",
          nodes: [
            { nodeId: "a", title: "A", kind: "lane" },
            { nodeId: "b", title: "B", kind: "lane" },
            { nodeId: "c", title: "C", kind: "lane" },
          ],
        });
        const planId = init.plan!.planId;

        // Poke an invalid review_slot onto a lane row so T-N14 aborts op 2 inside SQLite.
        yield* sql.unsafe("DROP TRIGGER fork_orch_plan_nodes_tn14_upd");
        yield* sql`UPDATE fork_orch_plan_nodes SET review_slot = 'ghost' WHERE plan_id = ${planId} AND node_id = 'c'`;
        yield* sql.unsafe(`CREATE TRIGGER fork_orch_plan_nodes_tn14_upd BEFORE UPDATE OF review_slot ON fork_orch_plan_nodes
          WHEN NEW.review_slot IS NOT NULL AND NEW.kind <> 'review'
          BEGIN
            SELECT RAISE(ABORT, 'plan invariant: T-N14 review_slot is only valid on review nodes');
          END`);

        const beforeSnap = (yield* store.plans.getSnapshot(planId))!;
        const aborted = yield* Effect.flip(
          mutatePlan({
            rootThreadId: ROOT,
            planId,
            expectedRevision: beforeSnap.plan.revision,
            ops: [
              { op: "add", node: { nodeId: "ephemeral", title: "Ephemeral", kind: "lane" } },
              { op: "update", nodeId: "a", title: "Should Roll Back" },
              { op: "update", nodeId: "c", notes: "trips T-N14" },
            ],
          }),
        );
        expect(aborted).toBeInstanceOf(OrchStoreError);
        expect(aborted.message).toMatch(/^ops\[2\] update "c": /);
        if (aborted._tag !== "OrchStoreError" || !isSqlError(aborted.cause)) {
          throw new Error(`Expected OrchStoreError(SqlError), got ${aborted._tag}`);
        }
        expect(String(aborted.cause.reason.cause)).toContain("T-N14");
        expect(yield* store.plans.getSnapshot(planId)).toEqual(beforeSnap);
      }).pipe(Effect.provide(sqlEnv));
    },
  );
});

describe("exclusiveResource and unified exclusivity", () => {
  const testEnv = (world: Phase3World) => Layer.mergeAll(world.layer, layerWithRoots([ROOT]));
  const flipMessage = <A, R>(effect: Effect.Effect<A, { readonly message: string }, R>) =>
    Effect.map(Effect.flip(effect), (error) => error.message);

  const launchScope = {
    environmentId: EnvironmentId.make("environment:test"),
    requestNamespace: "ns-exclusive",
    thread: {
      threadId: ThreadId.make(ROOT),
      providerSessionId: "ns-exclusive",
      providerInstanceId: ProviderInstanceId.make("codex"),
    },
    client: undefined,
    capabilities: new Set(["orchestration"] as const),
    issuedAt: 1,
  };

  it.effect(
    "withholds delegate launch, manual bind, plan_ready, counts.ready, plan_tree and renders plan_brief for exclusiveResource and reviewSlot",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD).idle(CHILD2);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
        yield* member(CHILD2, ROOT, ROOT, { taskId: "task-child-2" });

        const badDecision = yield* flipMessage(
          initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Bad Decision Resource",
            nodes: [
              {
                nodeId: "d1",
                title: "D1",
                kind: "decision",
                exclusiveResource: "gpu",
              },
            ],
          }),
        );
        expect(badDecision).toContain('exclusiveResource is not valid on decision nodes ("d1")');

        const init = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "GPU Plan",
          nodes: [
            { nodeId: "p4", title: "Capture 4", kind: "build", exclusiveResource: "gpu" },
            { nodeId: "p5", title: "Capture 5", kind: "build", exclusiveResource: "gpu" },
            { nodeId: "p6", title: "CPU Job", kind: "build", exclusiveResource: "cpu" },
            { nodeId: "r1", title: "Review 1", kind: "review", reviewSlot: "code" },
            { nodeId: "r2", title: "Review 2", kind: "review", reviewSlot: "code" },
          ],
        });
        const planId = init.plan!.planId;
        yield* approvePlanForTest(ROOT, planId);

        const briefP5 = yield* getPlanBrief(ROOT, "p5", planId);
        expect(briefP5.brief).toContain(
          "Exclusive resource: gpu. No other node of this plan runs while you hold it; release it by finishing.",
        );

        let dispatched = 0;
        const launch = (nodeId: string, childThreadId: string) =>
          launchPlanNode({
            scope: launchScope,
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: nodeId,
            planId,
            task: `Run ${nodeId}`,
            dispatch: () => {
              dispatched += 1;
              return Effect.succeed({
                childThreadId,
                taskId: `task-${nodeId}`,
                raw: { childThreadId },
              });
            },
          });

        yield* launch("p4", CHILD);
        expect(dispatched).toBe(1);

        const launchRefused = yield* flipMessage(launch("p5", CHILD2));
        expect(launchRefused).toContain(
          'Node "p5" waits on resource "gpu" held by running node "p4"',
        );
        expect(launchRefused).toContain(CHILD);
        expect(launchRefused).toContain("finish or reset it first.");
        expect(dispatched).toBe(1);
        expect(yield* store.plans.getNode(planId, "p5")).toMatchObject({
          status: "pending",
          launchCount: 0,
        });

        const bindRefused = yield* flipMessage(
          updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "p5",
            status: "running",
            threadId: CHILD2,
          }),
        );
        expect(bindRefused).toContain(
          'Node "p5" waits on resource "gpu" held by running node "p4"',
        );
        expect(bindRefused).toContain(CHILD);

        yield* launch("r1", CHILD2);

        const readyMid = yield* getPlanReady(ROOT, planId);
        expect(readyMid.ready.map((n) => n.nodeId)).toEqual(["p6"]);
        expect(readyMid.held).toEqual([
          { nodeId: "p5", heldBy: "p4", reason: "resource", key: "gpu" },
          { nodeId: "r2", heldBy: "r1", reason: "slot", key: "code" },
        ]);
        expect(readyMid.view.counts.ready).toBe(1);

        const treeMid = yield* getPlanTree(ROOT, planId);
        expect(treeMid.tree).toContain("[gpu]");
        expect(treeMid.tree).toContain("waits on resource gpu (held by p4)");
        expect(treeMid.tree).toContain("waits on slot code (held by r1)");

        const runningEditErr = yield* flipMessage(
          updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "p4", exclusiveResource: null }),
        );
        expect(runningEditErr).toContain("exclusiveResource can only change while");

        yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "p4", status: "done" });
        const doneEditErr = yield* flipMessage(
          updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "p4", exclusiveResource: "other" }),
        );
        expect(doneEditErr).toContain("exclusiveResource can only change while");

        const readyAfter = yield* getPlanReady(ROOT, planId);
        expect(readyAfter.ready.map((n) => n.nodeId)).toEqual(["p5", "p6"]);
        expect(readyAfter.held).toEqual([
          { nodeId: "r2", heldBy: "r1", reason: "slot", key: "code" },
        ]);

        yield* launch("p5", CHILD);
        expect((yield* store.plans.getNode(planId, "p5"))?.status).toBe("running");

        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "p5",
          status: "failed",
          notes: "retry later",
        });
        const movedRes = yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "p5",
          exclusiveResource: "gpu-2",
        });
        expect(movedRes.node.exclusiveResource).toBe("gpu-2");
        const clearedRes = yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId: "p5",
          exclusiveResource: null,
        });
        expect(clearedRes.node.exclusiveResource).toBeNull();
      }).pipe(Effect.provide(testEnv(world)));
    },
  );

  it.effect(
    "maps a SQLite running-resource UniqueViolation at claimNode to PlanInvalid with holder text",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD).idle(CHILD2);
      const sqliteLayer = NodeSqliteClient.layer({ filename: ":memory:" });
      const baseLayer = Layer.mergeAll(
        world.layer,
        layerWithRoots([ROOT], layerFromSql().pipe(Layer.provide(sqliteLayer))),
        sqliteLayer,
      );

      return Effect.gen(function* () {
        const realStore = yield* OrchStore;
        const sql = yield* SqlClient.SqlClient;
        const init = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Race Plan",
          nodes: [
            { nodeId: "p4", title: "P4", kind: "build", exclusiveResource: "gpu" },
            { nodeId: "p5", title: "P5", kind: "build", exclusiveResource: "gpu" },
          ],
        });
        const planId = init.plan!.planId;
        yield* approvePlanForTest(ROOT, planId);

        let raced = false;
        const racingStore: OrchStore["Service"] = {
          ...realStore,
          plans: {
            ...realStore.plans,
            claimNode: (targetPlanId, nodeId, input) =>
              Effect.gen(function* () {
                if (!raced && nodeId === "p5") {
                  raced = true;
                  yield* sql`UPDATE fork_orch_plan_nodes
                    SET status = 'running', launch_attempt_id = 'la_race', launch_count = 1,
                        claimed_at = '2026-12-08T00:00:00.000Z',
                        dispatch_command_id = 'cmd-race', thread_id = ${CHILD}
                    WHERE plan_id = ${targetPlanId} AND node_id = 'p4'`.pipe(Effect.orDie);
                }
                return yield* realStore.plans.claimNode(targetPlanId, nodeId, input);
              }),
          },
        };

        const err = yield* Effect.flip(
          launchPlanNode({
            scope: launchScope,
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "p5",
            planId,
            task: "Run p5",
            dispatch: () => Effect.succeed({ childThreadId: CHILD2, taskId: "task-p5", raw: {} }),
          }).pipe(Effect.provideService(OrchStore, racingStore)),
        );
        expect(err._tag).toBe("PlanInvalid");
        expect(err.message).toContain(
          'Node "p5" waits on resource "gpu" held by running node "p4"',
        );
        expect(err.message).toContain(CHILD);
        expect((yield* realStore.plans.getNode(planId, "p5"))?.status).toBe("pending");
      }).pipe(Effect.provide(baseLayer));
    },
  );

  it.effect(
    "refuses launch and manual bind of a node whose resource an ad-hoc delegation holds, and blocks delegation while the node runs",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD).idle(CHILD2);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
        yield* member(CHILD2, ROOT, ROOT, { taskId: "task-child-2" });
        const adhoc = (key: string, rootThreadId: string, exclusiveResource: string) =>
          store.reserve(
            {
              id: `res-${key}`,
              rootThreadId,
              parentThreadId: rootThreadId,
              kind: "local_delegate",
              requestKey: key,
              requestNamespace: "ns-adhoc",
              clientRequestId: key,
              exclusiveResource,
            },
            null,
          );
        const init = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Cargo Plan",
          nodes: [
            { nodeId: "cargo", title: "Cargo", kind: "build", exclusiveResource: "cargo-build" },
            { nodeId: "gpu", title: "GPU", kind: "build", exclusiveResource: "gpu-0" },
          ],
        });
        const planId = init.plan!.planId;
        yield* approvePlanForTest(ROOT, planId);

        let dispatched = 0;
        const launch = (nodeId: string, childThreadId: string) =>
          launchPlanNode({
            scope: launchScope,
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: nodeId,
            planId,
            task: `Run ${nodeId}`,
            dispatch: () => {
              dispatched += 1;
              return Effect.succeed({ childThreadId, taskId: `task-${nodeId}`, raw: {} });
            },
          });

        yield* adhoc("cargo", ROOT, "cargo-build");
        yield* adhoc("other-tree", "thread:other-root", "gpu-0");
        const startingRefused = yield* flipMessage(launch("cargo", CHILD));
        expect(startingRefused).toBe(
          'Node "cargo" waits on resource "cargo-build" held by another delegation that is still starting; wait for it to finish first.',
        );
        expect(dispatched).toBe(0);

        yield* store.bindReservation("res-cargo", { childThreadId: CHILD2 });
        const bindRefused = yield* flipMessage(
          updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "cargo",
            status: "running",
            threadId: CHILD,
          }),
        );
        expect(bindRefused).toBe(
          `Node "cargo" waits on resource "cargo-build" held by delegation ${linkOf(CHILD2)}; wait for it to finish first.`,
        );
        expect(yield* store.plans.getNode(planId, "cargo")).toMatchObject({
          status: "pending",
          launchCount: 0,
        });

        yield* launch("gpu", CHILD2);
        expect(dispatched).toBe(1);

        yield* store.releaseReservation("res-cargo", "terminal");
        yield* launch("cargo", CHILD);
        expect(dispatched).toBe(2);
        expect(yield* adhoc("again", ROOT, "cargo-build")).toEqual({
          resourceHeld: { kind: "node", nodeId: "cargo", threadId: CHILD },
        });
      }).pipe(Effect.provide(testEnv(world)));
    },
  );
});

describe("delta review, carry-over and unbounded plans", () => {
  const CHILD3 = "thread:plan-child-3";
  const flipMessage = <A, R>(effect: Effect.Effect<A, { readonly message: string }, R>) =>
    Effect.map(Effect.flip(effect), (error) => error.message);
  const launchScope = {
    environmentId: EnvironmentId.make("environment:test"),
    requestNamespace: "ns-delta",
    thread: {
      threadId: ThreadId.make(ROOT),
      providerSessionId: "ns-delta",
      providerInstanceId: ProviderInstanceId.make("codex"),
    },
    client: undefined,
    capabilities: new Set(["orchestration"] as const),
    issuedAt: 1,
  };
  const launch = (planId: string, nodeId: string, childThreadId: string) =>
    launchPlanNode({
      scope: launchScope,
      rootThreadId: ROOT,
      callerKind: "root",
      planNodeId: nodeId,
      planId,
      task: `Run ${nodeId}`,
      dispatch: () =>
        Effect.succeed({ childThreadId, taskId: `task-${nodeId}`, raw: { childThreadId } }),
    });
  const doneNodes = (count: number, files: number) =>
    Array.from({ length: count }, (_, i) => ({
      nodeId: `d${i}`,
      title: `Done ${i}`,
      kind: "lane" as const,
      status: "done" as const,
      notes: "landed on main",
      ownedFiles: Array.from({ length: files }, (_, j) => `src/d${i}/f${j}.ts`),
    }));

  it.effect(
    "launches approved and exempt nodes immediately while only edited nodes wait for review",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD).idle(CHILD2).idle(CHILD3).idle(LEAD);
      return Effect.gen(function* () {
        const { repoDir, wtDir } = yield* makeTempGitWorktree;
        world.idle(ROOT, { worktreePath: repoDir } as never);
        world.idle(LEAD, { worktreePath: wtDir } as never);
        const store = yield* OrchStore;
        const init = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Delta",
          nodes: [
            { nodeId: "a", title: "A", kind: "lane", allowEmpty: true },
            { nodeId: "b", title: "B", kind: "lane", allowEmpty: true },
          ],
        });
        const planId = init.plan!.planId;
        expect(yield* flipMessage(launch(planId, "a", CHILD))).toContain(
          `Node "a" is not approved yet. Plan ${planId} is not approved.`,
        );
        yield* approvePlanForTest(ROOT, planId);

        const hotfix = yield* addPlanNode({
          rootThreadId: ROOT,
          planId,
          node: { nodeId: "fix", title: "Fix", kind: "hotfix", ownedFiles: ["src/fix.ts"] },
        });
        expect(hotfix.node.reviewPending).toBeUndefined();
        expect((yield* store.plans.get(planId))?.reviewState).toBe("owner_approved");
        yield* launch(planId, "fix", LEAD);
        expect((yield* store.plans.getNode(planId, "fix"))?.status).toBe("running");

        yield* addPlanNode({
          rootThreadId: ROOT,
          planId,
          node: { nodeId: "c", title: "C", kind: "lane", allowEmpty: true },
        });
        const tree = yield* getPlanTree(ROOT, planId);
        expect(tree.tree).toContain("pendingReview=1");
        yield* launch(planId, "a", CHILD);
        yield* launch(planId, "b", CHILD2);
        expect(yield* flipMessage(launch(planId, "c", CHILD3))).toBe(
          'Node "c" changed after review; request a review (other approved nodes stay launchable).',
        );
        expect((yield* store.plans.getNode(planId, "c"))?.status).toBe("pending");

        yield* approvePlanForTest(ROOT, planId);
        expect((yield* store.plans.getNode(planId, "c"))?.reviewPending).toBe(false);
        yield* launch(planId, "c", CHILD3);
        expect((yield* store.plans.getNode(planId, "c"))?.status).toBe("running");
      }).pipe(Effect.scoped, Effect.provide(env(world)));
    },
  );

  it.effect("ignores landed ownedFiles in plan budgets and auto-compacts past maxNodes", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const heavy = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Heavy history",
        nodes: [
          ...doneNodes(150, 8),
          { nodeId: "live", title: "Live", kind: "lane", ownedFiles: ["src/live.ts"] },
        ],
      });
      const heavyId = heavy.plan!.planId;
      expect(heavy.counts.done).toBe(150);
      yield* addPlanNode({
        rootThreadId: ROOT,
        planId: heavyId,
        node: { nodeId: "next", title: "Next", kind: "lane", ownedFiles: ["src/next.ts"] },
      });
      const renamed = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId: heavyId,
        nodeId: "live",
        title: "Live renamed",
      });
      expect(renamed.node.title).toBe("Live renamed");

      const full = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Full",
        replace: true,
        nodes: [
          ...doneNodes(240, 1),
          ...Array.from({ length: 10 }, (_, i) => ({
            nodeId: `p${i}`,
            title: `Pending ${i}`,
            kind: "build" as const,
          })),
        ],
      });
      const planId = full.plan!.planId;
      const mutated = yield* mutatePlan({
        rootThreadId: ROOT,
        planId,
        expectedRevision: (yield* store.plans.get(planId))!.revision,
        ops: Array.from({ length: 10 }, (_, i) => ({
          op: "add" as const,
          node: { nodeId: `q${i}`, title: `Queued ${i}`, kind: "build" as const },
        })),
      });
      expect(mutated.warning).toBe(
        "Compacted 240 done nodes into compacted to stay within the live-node budget.",
      );
      expect(mutated.view.nodes.map((n) => n.nodeId)).toContain("q9");
      const snap = (yield* store.plans.getSnapshot(planId))!;
      expect(snap.compactedCount).toBe(240);
      expect(snap.nodes).toHaveLength(21);

      yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "p0", status: "done" });
      const tree = yield* getPlanTree(ROOT, planId);
      expect(Buffer.byteLength(tree.tree)).toBeLessThan(8 * 1024);
      expect(tree.tree).not.toContain("Pending 0");
      expect(tree.tree).toContain("done nodes hidden; 240 compacted into compacted");
      const withDone = yield* getPlanTree(ROOT, planId, { includeDone: true });
      expect(withDone.tree).toContain("Pending 0");
      expect(Buffer.byteLength(withDone.tree)).toBeLessThan(8 * 1024);

      const added = yield* addPlanNode({
        rootThreadId: ROOT,
        planId,
        node: { nodeId: "after", title: "After", kind: "build", dependsOn: ["d7"] },
      });
      expect(added.warning).toBeUndefined();
      expect((yield* store.plans.getSnapshot(planId))!.edges).toContainEqual(
        expect.objectContaining({ nodeId: "after", dependsOn: "compacted" }),
      );
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("counts only open and assigned findings against maxFindings", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const init = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Findings",
        nodes: [{ nodeId: "a", title: "A", kind: "build" }],
      });
      const planId = init.plan!.planId;
      const seed = (status: "open" | "closed") =>
        Effect.gen(function* () {
          const row = yield* store.plans.addFinding(planId, {
            source: "review",
            severity: "P2",
            summary: "old",
            nodeId: null,
            createdBy: ROOT,
          });
          if (status === "closed") {
            yield* store.plans.updateFinding(planId, row.findingId, {
              status: "verified_closed",
              note: "fixed",
              closedBy: ROOT,
            });
          }
          return row.findingId;
        });
      const closedIds: Array<string> = [];
      for (let i = 0; i < PLAN_LIMITS.maxFindings + 5; i++) closedIds.push(yield* seed("closed"));
      const added = yield* addPlanFinding({
        rootThreadId: ROOT,
        callerId: ROOT,
        planId,
        source: "review",
        severity: "P1",
        summary: "fresh",
      });
      expect(added.finding.status).toBe("open");
      const reopened = yield* updatePlanFinding({
        rootThreadId: ROOT,
        callerId: ROOT,
        planId,
        findingId: closedIds[0]!,
        status: "open",
      });
      expect(reopened.finding).toMatchObject({ findingId: closedIds[0], status: "open" });

      for (let i = 2; i < PLAN_LIMITS.maxFindings; i++) yield* seed("open");
      expect(
        yield* flipMessage(
          addPlanFinding({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            source: "review",
            severity: "P1",
            summary: "one too many",
          }),
        ),
      ).toBe(
        `Plan already has ${PLAN_LIMITS.maxFindings} open or assigned findings; close some first.`,
      );
      const before = (yield* store.plans.get(planId))!.revision;
      const refused = yield* Effect.flip(
        updatePlanFinding({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          findingId: closedIds[1]!,
          status: "open",
        }),
      );
      expect(refused._tag).toBe("PlanInvalid");
      expect(refused.message).toBe(
        `Cannot reopen finding: active findings would exceed the limit of ${PLAN_LIMITS.maxFindings}.`,
      );
      expect((yield* store.plans.getFinding(planId, closedIds[1]!))?.status).toBe(
        "verified_closed",
      );
      expect((yield* store.plans.get(planId))!.revision).toBe(before);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("replans in place with carryOverActive and keeps active work", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT).working(CHILD);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
      const init = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Before",
        nodes: [
          { nodeId: "d1", title: "D1", kind: "build", status: "done", produces: ["Wire"] },
          { nodeId: "d2", title: "D2", kind: "build", status: "done" },
          { nodeId: "run", title: "Run", kind: "build", dependsOn: ["d1"] },
          { nodeId: "p1", title: "P1", kind: "build", dependsOn: ["d2"] },
          { nodeId: "p2", title: "P2", kind: "build" },
        ],
      });
      const planId = init.plan!.planId;
      yield* approvePlanForTest(ROOT, planId);
      yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "run",
        status: "running",
        threadId: CHILD,
      });
      yield* addPlanFinding({
        rootThreadId: ROOT,
        callerId: ROOT,
        planId,
        source: "review",
        severity: "P1",
        summary: "keep me",
        nodeId: "p2",
      });

      const replace = (over: Partial<Parameters<typeof initPlan>[0]>) =>
        initPlan({ rootThreadId: ROOT, callerId: ROOT, title: "After", replace: true, ...over });
      expect(yield* flipMessage(replace({ nodes: [] }))).toBe(
        "Cannot replace plan while nodes are running; to keep active work, use carryOverActive: true.",
      );
      expect(
        yield* flipMessage(
          replace({
            carryOverActive: true,
            nodes: [{ nodeId: "d1", title: "D1", kind: "build", status: "done" }],
          }),
        ),
      ).toContain('Node "d1" is marked done or attested');
      expect(
        yield* flipMessage(
          replace({
            carryOverActive: true,
            nodes: [{ nodeId: "d1", title: "D1 again", kind: "build" }],
          }),
        ),
      ).toBe('Node "d1" is already done; omit it when using carryOverActive: true.');
      expect((yield* store.plans.getSnapshot(planId))!.compactedCount).toBe(0);

      const carried = yield* replace({
        carryOverActive: true,
        nodes: [
          { nodeId: "p1", title: "P1 sharper", kind: "build", spec: "Tighter spec" },
          {
            nodeId: "n1",
            title: "N1",
            kind: "build",
            dependsOn: ["d1"],
            consumes: ["Wire"],
          },
          { nodeId: "hot", title: "Hot", kind: "hotfix", ownedFiles: ["src/hot.ts"] },
        ],
      });
      expect(carried.plan?.planId).toBe(planId);
      expect(carried.plan?.title).toBe("After");
      expect(carried.warning).toBe(
        "Compacted 2 done nodes into compacted; active work was carried over in place.",
      );
      const byId = new Map(carried.nodes.map((n) => [n.nodeId, n] as const));
      expect(byId.get("run")?.status).toBe("running");
      expect(byId.get("p2")).toMatchObject({ status: "pending", title: "P2" });
      expect(byId.get("p2")?.reviewPending).toBeUndefined();
      expect(byId.get("p1")).toMatchObject({ title: "P1 sharper", reviewPending: true });
      expect(byId.get("n1")?.reviewPending).toBe(true);
      expect(byId.get("hot")?.kind).toBe("hotfix");
      expect(byId.has("d1")).toBe(false);
      expect(carried.findings.map((f) => [f.summary, f.status])).toContainEqual([
        "keep me",
        "assigned",
      ]);
      const snap = (yield* store.plans.getSnapshot(planId))!;
      expect(snap.edges).toContainEqual(
        expect.objectContaining({ nodeId: "n1", dependsOn: "compacted" }),
      );
      expect(
        yield* flipMessage(
          replace({
            carryOverActive: true,
            nodes: [{ nodeId: "d2", title: "D2", kind: "build" }],
          }),
        ),
      ).toBe('Node "d2" is already done; omit it when using carryOverActive: true.');
      const brief = yield* getPlanBrief(ROOT, "n1", planId);
      expect(brief.brief).toContain("producer: d1 (D1, landed, compacted)");

      const milestoneRevision = (yield* store.plans.getNode(planId, "compacted"))!.revision;
      for (const edit of [{ status: "pending" as const }, { title: "Renamed" }, { notes: "x" }]) {
        const refused = yield* Effect.flip(
          updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "compacted", ...edit }),
        );
        expect(refused._tag).toBe("PlanInvalid");
        expect(refused.message).toBe("Compacted milestone node cannot be edited or removed.");
      }
      expect((yield* store.plans.getNode(planId, "compacted"))!.revision).toBe(milestoneRevision);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("rejects hotfixes in plan_init and a mismatched workspace on carry-over", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const hotfix = [{ nodeId: "h", title: "H", kind: "hotfix" as const }];
      const message =
        "Hotfix nodes cannot be created in plan_init; add hotfixes to an existing plan.";
      expect(
        yield* flipMessage(
          initPlan({ rootThreadId: ROOT, callerId: ROOT, title: "P", nodes: hotfix }),
        ),
      ).toBe(message);
      expect(
        yield* flipMessage(
          initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "P",
            replace: true,
            carryOverActive: true,
            nodes: hotfix,
          }),
        ),
      ).toBe(message);
      const fresh = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Fresh",
        replace: true,
        carryOverActive: true,
        nodes: [{ nodeId: "a", title: "A", kind: "build" }],
      });
      expect(fresh.plan?.title).toBe("Fresh");

      yield* store.plans.replace({
        planId: "plan_shared",
        rootThreadId: ROOT,
        title: "Shared",
        createdBy: ROOT,
        workspacePath: "/tmp/plan-shared-workspace",
        workspaceCommonDir: "/tmp/plan-shared-workspace/.git",
        nodes: [{ nodeId: "a", title: "A", kind: "build" }],
        edges: [],
      });
      expect(
        yield* flipMessage(
          initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Shared",
            replace: true,
            carryOverActive: true,
            workspace: { mode: "worktree" },
          }),
        ),
      ).toContain("workspace differs from the active plan");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("orders forward dependencies among carried-over new nodes and rejects cycles", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const init = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Forward",
        nodes: [{ nodeId: "keep", title: "Keep", kind: "build" }],
      });
      const planId = init.plan!.planId;
      const replace = (nodes: NonNullable<Parameters<typeof initPlan>[0]["nodes"]>) =>
        initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Forward",
          replace: true,
          carryOverActive: true,
          nodes,
        });
      const carried = yield* replace([
        { nodeId: "b", title: "B", kind: "build", dependsOn: ["a"] },
        { nodeId: "a", title: "A", kind: "build", dependsOn: ["keep"] },
      ]);
      expect(carried.nodes.map((n) => n.nodeId).toSorted()).toEqual(["a", "b", "keep"]);
      expect(carried.edges).toEqual(
        expect.arrayContaining([
          { nodeId: "a", dependsOn: "keep" },
          { nodeId: "b", dependsOn: "a" },
        ]),
      );
      const revision = (yield* store.plans.get(planId))!.revision;
      expect(
        yield* flipMessage(
          replace([
            { nodeId: "x", title: "X", kind: "build", dependsOn: ["y"] },
            { nodeId: "y", title: "Y", kind: "build", dependsOn: ["x"] },
          ]),
        ),
      ).toBe("Cycle detected among new nodes: x, y.");
      expect((yield* store.plans.get(planId))!.revision).toBe(revision);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("checks new producers and consumers against compacted producers", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const init = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Landed",
        nodes: [
          { nodeId: "d1", title: "D1", kind: "build", status: "done", produces: ["Api"] },
          { nodeId: "p", title: "P", kind: "build" },
        ],
      });
      const planId = init.plan!.planId;
      yield* store.plans.compactDone(planId);
      expect((yield* store.plans.getSnapshot(planId))!.landedProducers.has("Api")).toBe(false);

      const consumer = yield* addPlanNode({
        rootThreadId: ROOT,
        planId,
        node: { nodeId: "c", title: "C", kind: "build", consumes: ["Api"] },
      });
      expect(consumer.view.gate.valid).toBe(true);
      expect(
        yield* flipMessage(
          addPlanNode({
            rootThreadId: ROOT,
            planId,
            node: { nodeId: "p2", title: "P2", kind: "build", produces: ["Api"] },
          }),
        ),
      ).toContain("interface_multiple_producers|Api|d1|p2");
      expect(
        yield* flipMessage(
          mutatePlan({
            rootThreadId: ROOT,
            planId,
            expectedRevision: (yield* store.plans.get(planId))!.revision,
            ops: [{ op: "update", nodeId: "p", produces: ["Api"] }],
          }),
        ),
      ).toContain("interface_multiple_producers|Api|d1|p");
      expect(
        yield* flipMessage(
          updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "p", produces: ["Api"] }),
        ),
      ).toContain("interface_multiple_producers|Api|d1|p");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("supersedes a resolved decision that was compacted away", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const init = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Supersede",
        nodes: [
          { nodeId: "g", title: "Gated", kind: "build" },
          { nodeId: "next", title: "Next", kind: "build" },
        ],
      });
      const planId = init.plan!.planId;
      const first = yield* addPlanDecision({
        rootThreadId: ROOT,
        callerId: ROOT,
        canGate: true,
        planId,
        question: "Which way?",
        gates: ["g"],
      });
      yield* store.plans.resolveDecision(planId, first.decision.decisionId, {
        answer: "Left",
        optionId: null,
        deferredFindingIds: [],
        resolvedBy: "owner",
      });
      yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "g", status: "done" });
      const compacted = yield* store.plans.compactDone(planId);
      expect(compacted.compactedIds).toContain(first.node.nodeId);
      const snap = (yield* store.plans.getSnapshot(planId))!;
      expect(snap.decisions.some((d) => d.decisionId === first.decision.decisionId)).toBe(false);

      const second = yield* addPlanDecision({
        rootThreadId: ROOT,
        callerId: ROOT,
        canGate: true,
        planId,
        question: "Still left?",
        supersedesDecisionId: first.decision.decisionId,
      });
      expect(second.decision.supersedesDecisionId).toBe(first.decision.decisionId);
      expect(
        yield* flipMessage(
          addPlanDecision({
            rootThreadId: ROOT,
            callerId: ROOT,
            canGate: true,
            planId,
            question: "Ghost?",
            supersedesDecisionId: "D99",
          }),
        ),
      ).toBe('Superseded decision "D99" does not exist in this plan.');
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("keeps pending-review nodes out of plan_ready and the tree's ready front", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const init = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Ready",
        nodes: [{ nodeId: "a", title: "A", kind: "build" }],
      });
      const planId = init.plan!.planId;
      yield* approvePlanForTest(ROOT, planId);
      yield* addPlanNode({
        rootThreadId: ROOT,
        planId,
        node: { nodeId: "fix", title: "Fix", kind: "hotfix", ownedFiles: ["src/fix.ts"] },
      });
      yield* addPlanNode({
        rootThreadId: ROOT,
        planId,
        node: { nodeId: "c", title: "C", kind: "build" },
      });
      const ready = yield* getPlanReady(ROOT, planId);
      expect(ready.ready.map((n) => n.nodeId).toSorted()).toEqual(["a", "fix"]);
      expect(ready.view.counts.ready).toBe(2);
      const tree = yield* getPlanTree(ROOT, planId);
      expect(tree.tree).toContain("a (build) [ready] A");
      expect(tree.tree).toContain("fix (hotfix) [ready] Fix");
      expect(tree.tree).toContain("c (build) [pending] C {review}");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("compacts at the edge cap on plan_update_node only for net edge growth", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const deps = Array.from({ length: PLAN_LIMITS.maxDependsOnPerNode }, (_, i) => `d${i}`);
      const fanCount = PLAN_LIMITS.maxEdges / PLAN_LIMITS.maxDependsOnPerNode;
      const init = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Edges",
        nodes: [
          ...deps.map((nodeId) => ({
            nodeId,
            title: nodeId,
            kind: "build" as const,
            status: "done" as const,
          })),
          ...Array.from({ length: fanCount }, (_, i) => ({
            nodeId: `f${i}`,
            title: `Fan ${i}`,
            kind: "build" as const,
            dependsOn: deps,
          })),
          { nodeId: "x", title: "X", kind: "build" },
          { nodeId: "y", title: "Y", kind: "build" },
        ],
      });
      const planId = init.plan!.planId;
      expect(init.edges).toHaveLength(PLAN_LIMITS.maxEdges);

      const restated = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "f0",
        dependsOn: [...deps].toReversed(),
      });
      expect(restated.warning).toBeUndefined();
      const mutated = yield* mutatePlan({
        rootThreadId: ROOT,
        planId,
        expectedRevision: (yield* store.plans.get(planId))!.revision,
        ops: [{ op: "update", nodeId: "f1", dependsOn: deps }],
      });
      expect(mutated.warning).toBeUndefined();
      expect((yield* store.plans.getSnapshot(planId))!.compactedCount).toBe(0);

      const grown = yield* updatePlanNode({
        rootThreadId: ROOT,
        planId,
        nodeId: "x",
        dependsOn: ["y"],
      });
      expect(grown.warning).toBe(
        `Compacted ${deps.length} done nodes into compacted to stay within the live-node budget.`,
      );
      const snap = (yield* store.plans.getSnapshot(planId))!;
      expect(snap.compactedCount).toBe(deps.length);
      expect(snap.edges).toContainEqual(expect.objectContaining({ nodeId: "x", dependsOn: "y" }));
      expect(snap.edges).toHaveLength(fanCount + 1);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect(
    "auto-compacts plan_init into the 4 MiB view budget and refuses what cannot fit",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        const bulkyFiles = (prefix: string, count: number) =>
          Array.from({ length: count }, (_, j) => {
            const head = `${prefix}_${j}_`;
            return `${head}${"ࠀ".repeat(PLAN_LIMITS.maxPatternLength - head.length)}`;
          });
        const doneCount = PLAN_LIMITS.maxNodes - 10;
        const init = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Bulky history",
          nodes: [
            ...Array.from({ length: doneCount }, (_, i) => ({
              nodeId: `d${i}`,
              title: `Done ${i}`,
              kind: "lane" as const,
              status: "done" as const,
              notes: "landed on main",
              ownedFiles: bulkyFiles(`d${i}`, 64),
            })),
            { nodeId: "next", title: "Next", kind: "build", dependsOn: ["d0"] },
          ],
        });
        expect(init.warning).toBe(
          `Compacted ${doneCount} done nodes into compacted to stay within the 4 MiB plan view budget.`,
        );
        const { warning: _warning, ...view } = init;
        yield* decodePlanView(view);
        expect(Buffer.byteLength(JSON.stringify(view), "utf8")).toBeLessThanOrEqual(
          PLAN_VIEW_MAX_BYTES,
        );
        expect(init.counts).toMatchObject({ done: doneCount, compacted: doneCount });
        expect(init.edges).toEqual([{ nodeId: "next", dependsOn: "compacted" }]);

        const planId = "plan_toobig";
        const liveCount = 100;
        yield* store.plans.replace({
          planId,
          rootThreadId: ROOT,
          title: "Too big",
          createdBy: ROOT,
          nodes: Array.from({ length: liveCount }, (_, i) => ({
            nodeId: `l${i}`,
            title: `Live ${i}`,
            kind: "lane" as const,
            ownedFiles: bulkyFiles(`l${i}`, PLAN_LIMITS.maxOwnedFilesPerNode),
          })),
          edges: Array.from({ length: liveCount - 1 }, (_, i) => ({
            nodeId: `l${i + 1}`,
            dependsOn: `l${i}`,
          })),
          abandonReason: "test",
        });
        const revision = (yield* store.plans.get(planId))!.revision;
        const refused = yield* Effect.flip(
          mutatePlan({
            rootThreadId: ROOT,
            planId,
            expectedRevision: revision,
            ops: [{ op: "update", nodeId: "l0", title: "Renamed" }],
          }),
        );
        expect(refused._tag).toBe("PlanInvalid");
        expect(refused.message).toBe(
          "Plan view exceeds the 4 MiB wire budget; shorten specs/notes or compact completed nodes.",
        );
        expect((yield* store.plans.get(planId))!.revision).toBe(revision);
        expect((yield* store.plans.getNode(planId, "l0"))!.title).toBe("Live 0");
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect("keeps finding_add within the 4 MiB view budget, compacting before refusing", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const wide = "ࠀ";
      const bulkyFiles = (prefix: string, count: number) =>
        Array.from({ length: count }, (_, j) => {
          const head = `${prefix}_${j}_`;
          return `${head}${wide.repeat(PLAN_LIMITS.maxPatternLength - head.length)}`;
        });
      const bytesOf = (view: unknown) => Buffer.byteLength(JSON.stringify(view), "utf8");
      const liveBytes = (planId: string) =>
        store.plans.getSnapshot(planId).pipe(Effect.map((snap) => bytesOf(buildPlanView(snap))));
      const seed = Effect.fn("seed")(function* (
        planId: string,
        fullNodes: number,
        padFiles: number,
      ) {
        const chain = [
          ...Array.from({ length: fullNodes }, (_, i) => ({
            nodeId: `l${i}`,
            title: `Live ${i}`,
            kind: "lane" as const,
            ownedFiles: bulkyFiles(`l${i}`, PLAN_LIMITS.maxOwnedFilesPerNode),
          })),
          {
            nodeId: "pad",
            title: "Pad",
            kind: "lane" as const,
            ownedFiles: bulkyFiles("pad", padFiles),
          },
        ];
        yield* store.plans.replace({
          planId,
          rootThreadId: ROOT,
          title: "Near budget",
          createdBy: ROOT,
          nodes: [
            ...chain,
            {
              nodeId: "old",
              title: "Old",
              kind: "lane",
              done: true,
              ownedFiles: bulkyFiles("old", 10),
            },
          ],
          edges: chain.slice(1).map((node, i) => ({
            nodeId: node.nodeId,
            dependsOn: chain[i]!.nodeId,
          })),
          abandonReason: "test",
        });
        yield* store.plans.transitionNodeStatus(planId, "old", {
          status: "done",
          doneVia: "direct",
        });
        return yield* liveBytes(planId);
      });

      const baseNodes = 80;
      const empty = yield* seed("plan_cal0", baseNodes, 0);
      const perNode = (yield* seed("plan_cal1", baseNodes + 1, 0)) - empty;
      const perFile =
        ((yield* seed("plan_cal2", baseNodes, PLAN_LIMITS.maxOwnedFilesPerNode)) - empty) /
        PLAN_LIMITS.maxOwnedFilesPerNode;
      const target = PLAN_VIEW_MAX_BYTES - 3_000;
      const extraNodes = Math.floor((target - empty) / perNode);
      const padFiles = Math.floor((target - empty - extraNodes * perNode) / perFile);
      const planId = "plan_near";
      const start = yield* seed(planId, baseNodes + extraNodes, padFiles);
      expect(start).toBeLessThanOrEqual(PLAN_VIEW_MAX_BYTES - 1_000);
      expect(start).toBeGreaterThan(PLAN_VIEW_MAX_BYTES - 6_000);

      const addFinding = addPlanFinding({
        rootThreadId: ROOT,
        callerId: ROOT,
        planId,
        source: "review",
        severity: "P1",
        summary: wide.repeat(PLAN_LIMITS.maxFindingSummary),
      });
      const warnings: Array<string> = [];
      let refused: { readonly _tag: string; readonly message: string } | undefined;
      for (let i = 0; i < 30 && refused === undefined; i++) {
        const before = (yield* store.plans.getSnapshot(planId))!;
        const outcome = yield* Effect.result(addFinding);
        if (outcome._tag === "Success") {
          expect(bytesOf(outcome.success.view)).toBeLessThanOrEqual(PLAN_VIEW_MAX_BYTES);
          if (outcome.success.warning !== undefined) warnings.push(outcome.success.warning);
        } else {
          refused = outcome.failure;
          const after = (yield* store.plans.getSnapshot(planId))!;
          expect(after.plan.revision).toBe(before.plan.revision);
          expect(after.findings).toHaveLength(before.findings.length);
        }
      }
      expect(warnings).toEqual([
        "Compacted 1 done nodes into compacted to stay within the 4 MiB plan view budget.",
      ]);
      expect(refused).toMatchObject({
        _tag: "PlanInvalid",
        message:
          "Plan view exceeds the 4 MiB wire budget; shorten specs/notes or compact completed nodes.",
      });
      const settled = (yield* store.plans.getSnapshot(planId))!;
      expect(settled.compactedCount).toBe(1);
      expect(settled.nodes.some((n) => n.nodeId === "old")).toBe(false);
      expect(yield* liveBytes(planId)).toBeLessThanOrEqual(PLAN_VIEW_MAX_BYTES);

      // A policy update that would push the already-full live plan over 4 MiB must also be refused.
      const beforePolicy = (yield* store.plans.getSnapshot(planId))!;
      const bigPolicy = {
        builtins: [],
        rules: Array.from({ length: 20 }, (_, i) => ({
          id: `rule-${i}`,
          description: `Policy rule ${i} forbids this pattern ${"y".repeat(120)}`,
          pattern: `forbidden_pattern_${i}_${"x".repeat(120)}`,
          scope: "added_lines" as const,
        })),
      };
      const policyRefused = yield* Effect.flip(
        updatePlanPolicy({
          rootThreadId: ROOT,
          planId,
          policy: bigPolicy,
        }),
      );
      expect(policyRefused).toMatchObject({
        _tag: "PlanInvalid",
        message:
          "Plan view exceeds the 4 MiB wire budget; shorten specs/notes or compact completed nodes.",
      });
      expect((yield* store.plans.getSnapshot(planId))!.plan.revision).toBe(
        beforePolicy.plan.revision,
      );
      expect(yield* liveBytes(planId)).toBeLessThanOrEqual(PLAN_VIEW_MAX_BYTES);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("auto-compacts 24 standalone resolved decisions to admit a 25th", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const init = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Decisions",
        nodes: [{ nodeId: "work", title: "Work", kind: "build" }],
      });
      const planId = init.plan!.planId;
      for (let i = 0; i < PLAN_LIMITS.maxDecisions; i++) {
        const added = yield* addPlanDecision({
          rootThreadId: ROOT,
          callerId: ROOT,
          canGate: true,
          planId,
          question: `Standalone ${i}?`,
        });
        yield* store.plans.resolveDecision(planId, added.decision.decisionId, {
          answer: "Yes",
          optionId: null,
          deferredFindingIds: [],
          resolvedBy: "owner",
        });
      }
      expect((yield* store.plans.getSnapshot(planId))!.decisions).toHaveLength(
        PLAN_LIMITS.maxDecisions,
      );

      const next = yield* addPlanDecision({
        rootThreadId: ROOT,
        callerId: ROOT,
        canGate: true,
        planId,
        question: "One more?",
      });
      expect(next.warning).toBe(
        `Compacted ${PLAN_LIMITS.maxDecisions} done nodes into compacted to stay within the live-node budget.`,
      );
      const snap = (yield* store.plans.getSnapshot(planId))!;
      expect(snap.compactedCount).toBe(PLAN_LIMITS.maxDecisions);
      expect(snap.decisions.map((d) => d.decisionId)).toEqual([next.decision.decisionId]);
      expect(next.view.nodes.map((n) => n.nodeId).toSorted()).toEqual(
        ["compacted", next.node.nodeId, "work"].toSorted(),
      );
    }).pipe(Effect.provide(env(world)));
  });
});
