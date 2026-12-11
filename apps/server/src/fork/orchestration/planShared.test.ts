import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";

import * as ServerConfig from "../../config.ts";
import type * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import {
  initPlan,
  launchPlanNode,
  recoverPlanClaim,
  resetPlanRuntimeForTests,
  updatePlanNode,
  verifyPlanLane,
} from "./plan.ts";
import { Phase3World, member } from "./phase3.testkit.ts";
import { getPlanFull } from "./planReview.ts";
import { approvePlanForTest } from "./planV9.testkit.ts";
import { runRawGit } from "./planVerify.ts";
import { OrchStore } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";
import * as Option from "effect/Option";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
import { NonNegativeInt } from "@t3tools/contracts";

const ROOT = "thread:shared-root";
const CHILD = "thread:shared-child";
const CHILD2 = "thread:shared-child-2";
const PROJECT_ID = ProjectId.make("project:shared");

const git = (cwd: string, args: ReadonlyArray<string>) =>
  runRawGit({ operation: "planShared.test.git", cwd, args, maxOutputBytes: 1024 * 1024 }).pipe(
    Effect.tap((res) =>
      res.exitCode === 0 ? Effect.void : Effect.die(`git ${args.join(" ")} failed: ${res.stderr}`),
    ),
    Effect.map((res) => res.stdout.toString("utf8").trim()),
  );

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

class Receipts {
  readonly accepted = new Set<string>();
  failReads = false;
  get layer() {
    const self = this;
    return Layer.mock(CommandReceiptStore.CommandReceiptStoreV2)({
      getByCommandId: (commandId) =>
        self.failReads
          ? Effect.fail(new CommandReceiptStore.CommandReceiptStoreReadError({ commandId }))
          : Effect.succeed(
              self.accepted.has(commandId)
                ? Option.some({
                    commandId: CommandId.make(commandId),
                    threadId: ThreadId.make(ROOT),
                    commandType: "delegated_task.create",
                    acceptedAt: DateTime.makeUnsafe("2026-12-04T00:00:00.000Z"),
                    resultSequence: NonNegativeInt.make(1),
                    status: "accepted",
                    error: null,
                  } as never)
                : Option.none(),
            ),
      getProjectByCommandId: () => Effect.succeedNone,
      insertIfAbsent: () => Effect.succeed(true),
      upsert: () => Effect.void,
    });
  }
}

const gitLayer = GitVcsDriver.layer.pipe(
  Layer.provideMerge(VcsProcess.layer),
  Layer.provideMerge(
    ServerConfig.layerTest(process.cwd(), { prefix: "t3-plan-shared-" }).pipe(
      Layer.provide(NodeServices.layer),
    ),
  ),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

const makeRepo = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped({ prefix: "plan-shared-" }));
  const repo = `${root}/project`;
  const lane = `${root}/lane`;
  yield* fs.makeDirectory(repo);
  yield* git(repo, ["init", "-b", "main"]);
  yield* git(repo, ["config", "user.email", "test@example.com"]);
  yield* git(repo, ["config", "user.name", "Test"]);
  yield* fs.writeFileString(`${repo}/README.md`, "hello\n");
  yield* git(repo, ["add", "README.md"]);
  yield* git(repo, ["commit", "-m", "initial"]);
  yield* git(repo, ["worktree", "add", "-b", "lane-1", lane, "HEAD"]);
  return { root, repo, lane, commonDir: `${repo}/.git` };
});

const layerFor = (world: Phase3World, workspaceRoot: string, receipts?: Receipts) =>
  Layer.mergeAll(
    layerWithRoots([ROOT]),
    world.layer,
    gitLayer,
    Layer.mock(ProjectService.ProjectService)({
      getById: () => Effect.succeedSome({ id: PROJECT_ID, workspaceRoot } as never),
    }),
    ...(receipts === undefined ? [] : [receipts.layer]),
  );

const failureText = <A, E>(exit: Exit.Exit<A, E>) =>
  Exit.isFailure(exit) ? String(exit.cause) : "";

describe("shared workspace plans", () => {
  it.effect("accepts plan_init with a shared workspace and rejects the invalid forms", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT, { projectId: PROJECT_ID } as never);
    return Effect.gen(function* () {
      const { root, repo, lane } = yield* makeRepo;
      world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repo } as never);
      yield* Effect.gen(function* () {
        const nodes = [
          { nodeId: "a", title: "A", kind: "lane" as const, ownedFiles: ["src/a/**"] },
        ];
        const noWorkspace = yield* Effect.exit(
          initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Plan",
            nodes,
            ambientFiles: ["docs/**"],
          }),
        );
        expect(failureText(noWorkspace)).toContain("ambientFiles requires");

        const outside = yield* Effect.exit(
          initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Plan",
            nodes,
            workspace: { mode: "shared", path: root },
          }),
        );
        expect(failureText(outside)).toContain("workspace_invalid");

        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Plan",
          nodes,
          workspace: { mode: "shared", path: lane },
          ambientFiles: ["docs/**"],
        });
        expect(view.plan?.workspace).toEqual({ mode: "shared", path: lane });
        expect(view.plan?.ambientFiles).toEqual(["docs/**"]);
        const row = (yield* (yield* OrchStore).plans.getActive(ROOT))!;
        expect(row.workspaceCommonDir).toBe(`${repo}/.git`);
      }).pipe(Effect.provide(layerFor(world, repo)));
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          NodeServices.layer,
          VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
        ),
      ),
    );
  });

  it.effect("rejects a workspace that is a non-git parent folder of the project", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const { root, repo } = yield* makeRepo;
      world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: root } as never);
      yield* Effect.gen(function* () {
        const exit = yield* Effect.exit(
          initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Plan",
            nodes: [{ nodeId: "a", title: "A", kind: "lane", ownedFiles: ["src/a/**"] }],
            workspace: { mode: "shared", path: root },
          }),
        );
        expect(failureText(exit)).toContain("workspace_invalid");
        const inside = yield* Effect.exit(
          initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Plan",
            nodes: [{ nodeId: "a", title: "A", kind: "lane", ownedFiles: ["src/a/**"] }],
            workspace: { mode: "shared", path: repo },
          }),
        );
        expect(failureText(inside)).toContain("workspace_invalid");
      }).pipe(Effect.provide(layerFor(world, root)));
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          NodeServices.layer,
          VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
        ),
      ),
    );
  });

  it.effect(
    "launches in the workspace without a worktree, claims prepared base, then verifies by tree",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const { repo, lane, commonDir } = yield* makeRepo;
        world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repo } as never);
        world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: lane } as never);
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Shared",
            nodes: [{ nodeId: "a", title: "A", kind: "lane", ownedFiles: ["src/a/**"] }],
            workspace: { mode: "shared", path: lane },
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);
          const dispatched: Array<unknown> = [];
          const launch = (isolation?: "shared" | "worktree") =>
            launchPlanNode({
              scope: makeScope("session-1"),
              rootThreadId: ROOT,
              callerKind: "root",
              planNodeId: "a",
              task: "Do A",
              clientRequestId: "req-a",
              isolation,
              dispatch: (input) =>
                Effect.sync(() => {
                  dispatched.push(input);
                  return { childThreadId: CHILD, taskId: "task-child", raw: "ok" };
                }),
            });

          const refused = yield* Effect.exit(launch("worktree"));
          expect(failureText(refused)).toContain("isolation");
          expect(dispatched).toHaveLength(0);
          expect((yield* store.plans.getNode(planId, "a"))?.status).toBe("pending");

          const headBefore = yield* git(lane, ["rev-parse", "HEAD"]);
          yield* launch();
          expect(dispatched).toHaveLength(1);
          expect(dispatched[0]).toMatchObject({
            isolation: "shared",
            workspace: { worktreePath: lane, commonDir },
          });
          const node = (yield* store.plans.getNode(planId, "a"))!;
          expect(node).toMatchObject({
            status: "running",
            threadId: CHILD,
            worktreePath: lane,
            baseSource: "prepared",
            baseCommitSha: headBefore,
            baseTree: yield* git(lane, ["rev-parse", "HEAD^{tree}"]),
          });
          expect(yield* git(repo, ["worktree", "list", "--porcelain"])).not.toContain(
            "branch refs/heads/shared",
          );
          expect(yield* git(lane, ["rev-parse", "--abbrev-ref", "HEAD"])).toBe("lane-1");

          yield* fs.makeDirectory(`${lane}/other`, { recursive: true });
          yield* fs.writeFileString(`${lane}/other/stray.ts`, "stray\n");
          yield* fs.makeDirectory(`${lane}/src/a`, { recursive: true });
          yield* fs.writeFileString(`${lane}/src/a/x.ts`, "export const x = 1;\n");
          const stray = yield* verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "a",
            markDone: true,
          });
          expect(stray.verify.ok).toBe(false);
          expect(stray.verify.stamped).toBe(false);
          expect(stray.verify.strays).toEqual(["other/stray.ts"]);
          expect(yield* store.plans.countStamps(planId, "a")).toBe(0);

          yield* fs.remove(`${lane}/other`, { recursive: true });
          const first = yield* verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "a",
          });
          expect(first.verify.ok).toBe(true);
          expect(first.verify.mode).toBe("shared");
          expect(first.verify.stamped).toBe(true);
          expect(first.verify.done).toBe(false);
          const stamps1 = yield* store.plans.listStamps(planId, "a");
          expect(stamps1).toHaveLength(1);
          expect(stamps1[0]).toMatchObject({
            evidenceKind: "tree",
            baseTree: node.baseTree,
            verifiedCommitSha: headBefore,
          });

          yield* verifyPlanLane({ rootThreadId: ROOT, callerId: ROOT, planId, nodeId: "a" });
          expect(yield* store.plans.countStamps(planId, "a")).toBe(1);

          yield* fs.writeFileString(`${lane}/src/a/x.ts`, "export const x = 2;\n");
          const done = yield* verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "a",
            markDone: true,
          });
          expect(done.verify.done).toBe(true);
          expect(yield* store.plans.countStamps(planId, "a")).toBe(2);
          expect((yield* store.plans.getNode(planId, "a"))?.status).toBe("done");
        }).pipe(Effect.provide(layerFor(world, repo)));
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
    "fails a verify with lane_active when the child resumes before the locked section",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const { repo, lane } = yield* makeRepo;
        world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repo } as never);
        world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: lane } as never);
        yield* Effect.gen(function* () {
          const realStore = yield* OrchStore;
          yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Shared",
            nodes: [{ nodeId: "a", title: "A", kind: "lane", ownedFiles: ["src/a/**"] }],
            workspace: { mode: "shared", path: lane },
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);
          yield* launchPlanNode({
            scope: makeScope("session-1"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "a",
            task: "Do A",
            clientRequestId: "req-a",
            dispatch: () =>
              Effect.succeed({ childThreadId: CHILD, taskId: "task-child", raw: "ok" }),
          });
          yield* fs.makeDirectory(`${lane}/src/a`, { recursive: true });
          yield* fs.writeFileString(`${lane}/src/a/x.ts`, "export const x = 1;\n");
          let calls = 0;
          const resuming: OrchStore["Service"] = {
            ...realStore,
            withThreadLock: (threadId, eff) => {
              calls += 1;
              if (calls === 1)
                world.working(CHILD, { projectId: PROJECT_ID, worktreePath: lane } as never);
              return realStore.withThreadLock(threadId, eff);
            },
          };
          const res = yield* verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "a",
            markDone: true,
          }).pipe(Effect.provideService(OrchStore, resuming));
          expect(res.verify.ok).toBe(false);
          expect(res.verify.stamped).toBe(false);
          expect(res.verify.policyErrors.some((e) => e.code === "lane_active")).toBe(true);
          expect(yield* realStore.plans.countStamps(planId, "a")).toBe(0);
        }).pipe(Effect.provide(layerFor(world, repo)));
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
    "returns workspace_invalid when the workspace is re-pointed after the plan was created",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const { root, repo, lane } = yield* makeRepo;
        world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repo } as never);
        world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: lane } as never);
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Shared",
            nodes: [{ nodeId: "a", title: "A", kind: "lane", ownedFiles: ["src/a/**"] }],
            workspace: { mode: "shared", path: lane },
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);
          yield* launchPlanNode({
            scope: makeScope("session-1"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "a",
            task: "Do A",
            clientRequestId: "req-a",
            dispatch: () =>
              Effect.succeed({ childThreadId: CHILD, taskId: "task-child", raw: "ok" }),
          });
          yield* fs.rename(lane, `${root}/lane-moved`);
          const moved = yield* verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "a",
            markDone: true,
          });
          expect(moved.verify.ok).toBe(false);
          expect(moved.verify.policyErrors.some((e) => e.code === "workspace_invalid")).toBe(true);
          expect(yield* store.plans.countStamps(planId, "a")).toBe(0);

          yield* fs.rename(`${root}/lane-moved`, lane);
          yield* fs.remove(lane, { recursive: true });
          yield* fs.symlink(repo, lane);
          const swapped = yield* verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "a",
          });
          expect(swapped.verify.policyErrors.some((e) => e.code === "workspace_invalid")).toBe(
            true,
          );

          const relaunch = yield* Effect.exit(
            launchPlanNode({
              scope: makeScope("session-1"),
              rootThreadId: ROOT,
              callerKind: "root",
              planNodeId: "a",
              task: "Do A",
              clientRequestId: "req-b",
              dispatch: () =>
                Effect.succeed({ childThreadId: CHILD, taskId: "task-child", raw: "ok" }),
            }),
          );
          expect(failureText(relaunch)).toContain("workspace_invalid");
        }).pipe(Effect.provide(layerFor(world, repo)));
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
    "manual bind captures base_tree, rejects baseRef, and a root self-bind verifies while active",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const { repo, lane } = yield* makeRepo;
        world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repo } as never);
        world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: lane } as never);
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
          const sharedView = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Shared",
            nodes: [
              { nodeId: "a", title: "A", kind: "lane", ownedFiles: ["src/a/**"] },
              { nodeId: "b", title: "B", kind: "lane", ownedFiles: ["src/b/**"] },
            ],
            workspace: { mode: "shared", path: repo },
          });
          const planId = sharedView.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);

          const withBaseRef = yield* Effect.exit(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "a",
              status: "running",
              threadId: CHILD,
              baseRef: "HEAD",
            }),
          );
          expect(Exit.isFailure(withBaseRef)).toBe(true);

          const wrongCheckout = yield* Effect.exit(
            updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId: "a",
              status: "running",
              threadId: CHILD,
            }),
          );
          expect(failureText(wrongCheckout)).toContain("workspace_invalid");
          expect((yield* store.plans.getNode(planId, "a"))?.status).toBe("pending");

          world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: repo } as never);
          const head = yield* git(repo, ["rev-parse", "HEAD"]);
          const bound = yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "a",
            status: "running",
            threadId: CHILD,
          });
          expect(bound.node).toMatchObject({
            status: "running",
            baseSource: "prepared",
            baseCommitSha: head,
          });
          const row = (yield* store.plans.getNode(planId, "a"))!;
          expect(row.worktreePath).toBe(repo);
          expect(row.baseTree).toBe(yield* git(repo, ["rev-parse", "HEAD^{tree}"]));

          yield* fs.makeDirectory(`${repo}/src/a`, { recursive: true });
          yield* fs.writeFileString(`${repo}/src/a/x.ts`, "export const x = 1;\n");
          world.working(CHILD, { projectId: PROJECT_ID, worktreePath: repo } as never);
          const active = yield* verifyPlanLane({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            nodeId: "a",
          });
          expect(active.verify.policyErrors.some((e) => e.code === "lane_active")).toBe(true);
        }).pipe(Effect.provide(layerFor(world, repo)));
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
    "recovers a crash after claim by binding the workspace and keeping the prepared base",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      const receipts = new Receipts();
      return Effect.gen(function* () {
        const { repo, lane } = yield* makeRepo;
        world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repo } as never);
        world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: lane } as never);
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Shared",
            nodes: [
              { nodeId: "a", title: "A", kind: "lane", ownedFiles: ["src/a/**"] },
              { nodeId: "b", title: "B", kind: "lane", ownedFiles: ["src/b/**"] },
            ],
            workspace: { mode: "shared", path: lane },
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);

          receipts.failReads = true;
          const entered = yield* Deferred.make<void>();
          const hold = yield* Deferred.make<void>();
          const fiber = yield* launchPlanNode({
            scope: makeScope("session-1"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "a",
            task: "Do A",
            clientRequestId: "req-a",
            hooks: {
              beforeDispatch: () =>
                Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(hold))),
            },
            dispatch: () =>
              Effect.succeed({ childThreadId: CHILD, taskId: "task-child", raw: "ok" }),
          }).pipe(Effect.forkChild({ startImmediately: true }));
          yield* Deferred.await(entered);
          const claimed = (yield* store.plans.getNode(planId, "a"))!;
          expect(claimed).toMatchObject({
            status: "running",
            threadId: null,
            baseSource: "prepared",
          });
          expect(claimed.baseTree).toMatch(/^[0-9a-f]{40}$/);
          yield* Fiber.interrupt(fiber);

          receipts.accepted.add(claimed.dispatchCommandId!);
          yield* member(CHILD, ROOT, ROOT, {
            taskId: derive.delegatedTaskNode({
              commandId: CommandId.make(claimed.dispatchCommandId!),
            }),
          });
          receipts.failReads = false;
          const recovered = yield* recoverPlanClaim(ROOT, planId, "a", claimed.launchAttemptId!);
          expect(recovered.outcome).toBe("bound");
          const bound = (yield* store.plans.getNode(planId, "a"))!;
          expect(bound).toMatchObject({
            threadId: CHILD,
            worktreePath: lane,
            baseSource: "prepared",
            baseTree: claimed.baseTree,
            baseCommitSha: claimed.baseCommitSha,
          });
          const open = (yield* store.plans.listAttempts(planId, "a")).filter(
            (a) => a.endedAt === null,
          );
          expect(open).toHaveLength(1);

          receipts.failReads = true;
          const entered2 = yield* Deferred.make<void>();
          const fiberB = yield* launchPlanNode({
            scope: makeScope("session-1"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: "b",
            task: "Do B",
            clientRequestId: "req-b",
            hooks: {
              beforeDispatch: () =>
                Deferred.succeed(entered2, undefined).pipe(Effect.andThen(Deferred.await(hold))),
            },
            dispatch: () =>
              Effect.succeed({ childThreadId: CHILD, taskId: "task-child", raw: "ok" }),
          }).pipe(Effect.forkChild({ startImmediately: true }));
          yield* Deferred.await(entered2);
          const claimedB = (yield* store.plans.getNode(planId, "b"))!;
          yield* Fiber.interrupt(fiberB);
          receipts.failReads = false;
          const released = yield* recoverPlanClaim(ROOT, planId, "b", claimedB.launchAttemptId!);
          expect(released.outcome).toBe("released");
          expect((yield* store.plans.getNode(planId, "b"))?.status).toBe("pending");
          const attemptsB = yield* store.plans.listAttempts(planId, "b");
          expect(attemptsB.length).toBeGreaterThan(0);
          expect(attemptsB.every((a) => a.endedAt !== null)).toBe(true);
        }).pipe(Effect.provide(layerFor(world, repo, receipts)));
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
    "lets independent lanes share an ambient path through init and concurrent launch",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const { repo, lane } = yield* makeRepo;
        world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repo } as never);
        world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: lane } as never);
        world.idle(CHILD2, { projectId: PROJECT_ID, worktreePath: lane } as never);
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
          yield* member(CHILD2, ROOT, ROOT, { taskId: "task-child-2" });
          const nodes = [
            {
              nodeId: "a",
              title: "A",
              kind: "lane" as const,
              ownedFiles: ["src/a/**", "Cargo.lock"],
            },
            {
              nodeId: "b",
              title: "B",
              kind: "lane" as const,
              ownedFiles: ["src/b/**", "Cargo.lock"],
            },
          ];
          const rejected = yield* Effect.exit(
            initPlan({
              rootThreadId: ROOT,
              callerId: ROOT,
              title: "Shared",
              nodes,
              workspace: { mode: "shared", path: lane },
            }),
          );
          expect(failureText(rejected)).toContain("Gate-1");

          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Shared",
            nodes,
            workspace: { mode: "shared", path: lane },
            ambientFiles: ["Cargo.lock"],
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);
          for (const [nodeId, childThreadId] of [
            ["a", CHILD],
            ["b", CHILD2],
          ] as const) {
            yield* launchPlanNode({
              scope: makeScope("session-1"),
              rootThreadId: ROOT,
              callerKind: "root",
              planNodeId: nodeId,
              task: `Do ${nodeId}`,
              clientRequestId: `req-${nodeId}`,
              dispatch: () =>
                Effect.succeed({ childThreadId, taskId: `task-${nodeId}`, raw: "ok" }),
            });
            expect((yield* store.plans.getNode(planId, nodeId))?.status).toBe("running");
          }
        }).pipe(Effect.provide(layerFor(world, repo)));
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

  it.effect("replays a claimed launch without re-snapshotting an oversized untracked file", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const { repo, lane } = yield* makeRepo;
      world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repo } as never);
      world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: lane } as never);
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Shared",
          nodes: [
            { nodeId: "a", title: "A", kind: "lane", ownedFiles: ["src/a/**"] },
            { nodeId: "b", title: "B", kind: "lane", ownedFiles: ["src/b/**"] },
          ],
          workspace: { mode: "shared", path: lane },
        });
        const planId = view.plan!.planId;
        yield* approvePlanForTest(ROOT, planId);
        const entered = yield* Deferred.make<void>();
        const hold = yield* Deferred.make<void>();
        const launch = (nodeId: string, gated = false) =>
          launchPlanNode({
            scope: makeScope("session-1"),
            rootThreadId: ROOT,
            callerKind: "root",
            planNodeId: nodeId,
            task: `Do ${nodeId}`,
            clientRequestId: `req-${nodeId}`,
            ...(gated
              ? {
                  hooks: {
                    beforeDispatch: () =>
                      Deferred.succeed(entered, undefined).pipe(
                        Effect.andThen(Deferred.await(hold)),
                      ),
                  },
                }
              : {}),
            dispatch: () =>
              Effect.succeed({ childThreadId: CHILD, taskId: "task-child", raw: "ok" }),
          });

        const fiber = yield* launch("a", true).pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(entered);
        const claimed = (yield* store.plans.getNode(planId, "a"))!;
        expect(claimed.status).toBe("running");
        yield* Fiber.interrupt(fiber);

        yield* fs.writeFile(`${lane}/big.bin`, new Uint8Array(10 * 1024 * 1024 + 1));
        const fresh = yield* Effect.exit(launch("b"));
        expect(failureText(fresh)).toContain("scan_incomplete");

        yield* launch("a");
        const replayed = (yield* store.plans.getNode(planId, "a"))!;
        expect(replayed.launchAttemptId).toBe(claimed.launchAttemptId);
        expect(replayed.baseTree).toBe(claimed.baseTree);
      }).pipe(Effect.provide(layerFor(world, repo)));
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          NodeServices.layer,
          VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
        ),
      ),
    );
  });

  it.effect(
    "exposes shared workspace and ambientFiles in plan_full and delegates fileless build/seam/allowEmpty lane in shared mode",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return Effect.gen(function* () {
        const { repo, lane } = yield* makeRepo;
        world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repo } as never);
        world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: lane } as never);
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Shared Fileless",
            workspace: { mode: "shared", path: lane },
            ambientFiles: ["pnpm-lock.yaml"],
            nodes: [
              { nodeId: "seam-0", title: "Seam", kind: "seam" },
              { nodeId: "build-0", title: "Build", kind: "build" },
              { nodeId: "lane-ok", title: "Allow Empty Lane", kind: "lane", allowEmpty: true },
              { nodeId: "lane-no", title: "Strict Fileless Lane", kind: "lane" },
            ],
          });
          const planId = view.plan!.planId;
          const full = yield* getPlanFull({ rootThreadId: ROOT, planId });
          expect(full.full?.meta?.workspace).toEqual({ mode: "shared", path: lane });
          expect(full.full?.meta?.ambientFiles).toEqual(["pnpm-lock.yaml"]);

          yield* approvePlanForTest(ROOT, planId);
          for (const nodeId of ["seam-0", "build-0", "lane-ok"] as const) {
            let dispatchedWorkspace: string | undefined;
            yield* launchPlanNode({
              scope: makeScope(`session-${nodeId}`),
              rootThreadId: ROOT,
              callerKind: "root",
              planNodeId: nodeId,
              task: `Run ${nodeId}`,
              dispatch: (launch) => {
                dispatchedWorkspace = launch.workspace?.worktreePath;
                expect(launch.isolation).toBe("shared");
                return Effect.succeed({ childThreadId: CHILD, taskId: "task-child", raw: "ok" });
              },
            });
            expect(dispatchedWorkspace).toBe(lane);
            expect((yield* store.plans.getNode(planId, nodeId))?.worktreePath).toBe(lane);
            const done = yield* updatePlanNode({
              rootThreadId: ROOT,
              planId,
              nodeId,
              status: "done",
              notes: "verified in shared workspace",
            });
            expect(done.node.doneVia).toBe("report");
          }

          const refused = yield* Effect.exit(
            launchPlanNode({
              scope: makeScope("session-no"),
              rootThreadId: ROOT,
              callerKind: "root",
              planNodeId: "lane-no",
              task: "Should fail",
              dispatch: () =>
                Effect.succeed({ childThreadId: CHILD, taskId: "task-child", raw: "ok" }),
            }),
          );
          expect(failureText(refused)).toContain("cannot be delegated via planNodeId");
        }).pipe(Effect.provide(layerFor(world, repo)));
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

describe("shared workspace amendment, inactive re-bind and recovery hints", () => {
  const withShared = <A, E, R>(
    world: Phase3World,
    body: (dirs: { readonly repo: string; readonly lane: string }) => Effect.Effect<A, E, R>,
  ) =>
    Effect.gen(function* () {
      const { repo, lane } = yield* makeRepo;
      world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repo } as never);
      world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: lane } as never);
      world.idle(CHILD2, { projectId: PROJECT_ID, worktreePath: lane } as never);
      return yield* Effect.gen(function* () {
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
        yield* member(CHILD2, ROOT, ROOT, { taskId: "task-child-2" });
        return yield* body({ repo, lane });
      }).pipe(Effect.provide(layerFor(world, repo)));
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          NodeServices.layer,
          VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
        ),
      ),
    );

  const launchLane = (nodeId: string, childThreadId: string) =>
    launchPlanNode({
      scope: makeScope("session-1"),
      rootThreadId: ROOT,
      callerKind: "root",
      planNodeId: nodeId,
      task: `Do ${nodeId}`,
      clientRequestId: `req-${nodeId}`,
      dispatch: () => Effect.succeed({ childThreadId, taskId: `task-${nodeId}`, raw: "ok" }),
    });

  const write = (lane: string, relPath: string, content = "export const v = 1;\n") =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      yield* fs.makeDirectory(`${lane}/${relPath.split("/").slice(0, -1).join("/")}`, {
        recursive: true,
      });
      yield* fs.writeFileString(`${lane}/${relPath}`, content);
    });

  const verify = (planId: string, nodeId: string, markDone = false) =>
    verifyPlanLane({ rootThreadId: ROOT, callerId: ROOT, planId, nodeId, markDone });

  it.effect(
    "amends ownedFiles of a running lane so a sibling sees the added file as foreign, not stray",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return withShared(world, ({ lane }) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Shared Amend",
            nodes: [
              { nodeId: "a", title: "A", kind: "lane", ownedFiles: ["src/a/**"] },
              { nodeId: "b", title: "B", kind: "lane", ownedFiles: ["src/b/**", "Cargo.lock"] },
            ],
            workspace: { mode: "shared", path: lane },
            ambientFiles: ["Cargo.lock"],
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);
          yield* launchLane("a", CHILD);
          yield* launchLane("b", CHILD2);
          const update = (nodeId: string, over: Record<string, unknown>) =>
            updatePlanNode({ rootThreadId: ROOT, planId, nodeId, ...over });

          yield* write(lane, "src/a/x.ts");
          yield* write(lane, "src/extra/y.ts");
          yield* write(lane, "src/b/z.ts");

          const before = yield* verify(planId, "b");
          expect(before.verify.ok).toBe(false);
          expect(before.verify.strays).toEqual(["src/extra/y.ts"]);

          const overlap = yield* Effect.exit(update("a", { ownedFiles: ["src/a/**", "src/b/**"] }));
          expect(failureText(overlap)).toContain('running node "b"');
          expect((yield* store.plans.getNode(planId, "a"))?.ownedFiles).toEqual(["src/a/**"]);

          yield* update("a", { ownedFiles: ["src/a/**", "src/extra/**", "Cargo.lock"] });
          const attempts = yield* store.plans.listAttempts(planId, "a");
          expect(attempts).toHaveLength(2);
          expect(attempts.filter((a) => a.endedAt === null).map((a) => a.ownedFiles)).toEqual([
            ["Cargo.lock", "src/a/**", "src/extra/**"],
          ]);

          const after = yield* verify(planId, "b");
          expect(after.verify.ok).toBe(true);
          expect(after.verify.strays ?? []).toEqual([]);
          expect(after.verify.foreign).toEqual(["src/a/x.ts", "src/extra/y.ts"]);

          const done = yield* verify(planId, "a", true);
          expect(done.verify.ok).toBe(true);
          expect(done.verify.done).toBe(true);
          expect((yield* store.plans.getNode(planId, "a"))?.status).toBe("done");
        }),
      );
    },
  );

  it.effect.each(["blocked", "failed"] as const)(
    "keeps the original base tree when a %s lane is re-bound to the same thread",
    (inactive) => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return withShared(world, ({ lane }) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Shared Rebind",
            nodes: [{ nodeId: "a", title: "A", kind: "lane", ownedFiles: ["src/a/**"] }],
            workspace: { mode: "shared", path: lane },
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);
          yield* launchLane("a", CHILD);
          const original = (yield* store.plans.getNode(planId, "a"))!;
          yield* write(lane, "src/a/x.ts");
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "a",
            status: inactive,
            notes: "paused",
          });
          yield* approvePlanForTest(ROOT, planId);

          const hint = yield* Effect.flip(verify(planId, "a"));
          expect(hint.message).toContain(
            'Re-bind its child thread with plan_update_node { nodeId: "a", status: "running", threadId } first, then re-run plan_verify_lane.',
          );

          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "a",
            status: "running",
            threadId: CHILD,
          });
          const rebound = (yield* store.plans.getNode(planId, "a"))!;
          expect(rebound).toMatchObject({
            status: "running",
            threadId: CHILD,
            baseTree: original.baseTree,
            baseCommitSha: original.baseCommitSha,
            baseSource: "prepared",
          });

          const done = yield* verify(planId, "a", true);
          expect(done.verify.ok).toBe(true);
          expect(done.verify.done).toBe(true);
        }),
      );
    },
  );

  it.effect(
    "takes a fresh base tree and needs a quiescent old thread on a cross-thread re-bind",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return withShared(world, ({ lane }) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Shared Cross Thread",
            nodes: [{ nodeId: "a", title: "A", kind: "lane", ownedFiles: ["src/a/**"] }],
            workspace: { mode: "shared", path: lane },
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);
          yield* launchLane("a", CHILD);
          const original = (yield* store.plans.getNode(planId, "a"))!;
          yield* write(lane, "src/a/x.ts");
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "a",
            status: "blocked",
            notes: "paused",
          });
          yield* approvePlanForTest(ROOT, planId);
          const rebind = updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "a",
            status: "running",
            threadId: CHILD2,
          });

          world.working(CHILD, { projectId: PROJECT_ID, worktreePath: lane } as never);
          expect(failureText(yield* Effect.exit(rebind))).toContain("is still running");
          expect((yield* store.plans.getNode(planId, "a"))?.status).toBe("blocked");

          world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: lane } as never);
          yield* rebind;
          const rebound = (yield* store.plans.getNode(planId, "a"))!;
          expect(rebound.threadId).toBe(CHILD2);
          expect(rebound.baseTree).not.toBeNull();
          expect(rebound.baseTree).not.toBe(original.baseTree);
          expect(yield* store.plans.findRunningNodeByThread(CHILD)).toBeNull();
        }),
      );
    },
  );

  it.effect(
    "allows re-binding a blocked shared-workspace lane while a sibling lane is running",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return withShared(world, ({ lane }) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Shared Parallel Rebind",
            nodes: [
              { nodeId: "a", title: "A", kind: "lane", ownedFiles: ["src/a/**"] },
              { nodeId: "b", title: "B", kind: "lane", ownedFiles: ["src/b/**"] },
            ],
            workspace: { mode: "shared", path: lane },
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);
          yield* launchLane("a", CHILD);
          yield* launchLane("b", CHILD2);
          const original = (yield* store.plans.getNode(planId, "a"))!;
          yield* write(lane, "src/a/x.ts");
          yield* write(lane, "src/b/y.ts");
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "a",
            status: "blocked",
            notes: "paused while b runs",
          });
          yield* approvePlanForTest(ROOT, planId);

          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "a",
            status: "running",
            threadId: CHILD,
          });
          expect((yield* store.plans.getNode(planId, "a"))?.baseTree).toBe(original.baseTree);
          const done = yield* verify(planId, "a", true);
          expect(done.verify.ok).toBe(true);
          expect(done.verify.done).toBe(true);
          expect(done.verify.foreign).toEqual(["src/b/y.ts"]);
        }),
      );
    },
  );

  it.effect("omits baseRef from the adoption hint in shared-workspace plans", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return withShared(world, ({ lane }) =>
      Effect.gen(function* () {
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Shared Hint",
          nodes: [{ nodeId: "a", title: "A", kind: "lane", ownedFiles: ["src/a/**"] }],
          workspace: { mode: "shared", path: lane },
        });
        const planId = view.plan!.planId;
        yield* approvePlanForTest(ROOT, planId);
        yield* launchLane("a", CHILD);
        yield* updatePlanNode({ rootThreadId: ROOT, planId, nodeId: "a", status: "pending" });
        const refused = yield* Effect.flip(
          updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "a",
            status: "done",
            notes: "adopted",
          }),
        );
        expect(refused.message).toContain(
          'Re-bind its child thread with plan_update_node { nodeId: "a", status: "running", threadId } and then run plan_verify_lane.',
        );
      }),
    );
  });
});
