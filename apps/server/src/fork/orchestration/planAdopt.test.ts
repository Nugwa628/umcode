import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import { ProjectId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as ServerConfig from "../../config.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import { member, Phase3World } from "./phase3.testkit.ts";
import { addPlanFinding, initPlan, resetPlanRuntimeForTests, updatePlanNode } from "./plan.ts";
import { adoptPlanRun } from "./planAdopt.ts";
import { runRawGit } from "./planVerify.ts";
import { approvePlanForTest } from "./planV9.testkit.ts";
import { OrchStore } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";

const ROOT = "thread:adopt-root";
const CHILD = "thread:adopt-child";
const CHILD2 = "thread:adopt-child-2";
const CHILD3 = "thread:adopt-child-3";
const QUIET_WARNING =
  "Adopted thread is already quiescent; run plan_verify_lane with markDone:true to verify and complete the node.";

const env = (world: Phase3World) =>
  Layer.mergeAll(
    layerWithRoots([ROOT]),
    world.layer,
    NodeServices.layer,
    VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
  );

const flipMessage = <A, R>(effect: Effect.Effect<A, { readonly message: string }, R>) =>
  Effect.map(Effect.flip(effect), (error) => error.message);

const adopt = (
  planId: string,
  over: Partial<Parameters<typeof adoptPlanRun>[0]> & { readonly nodeId: string },
) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const node = (yield* store.plans.getNode(planId, over.nodeId))!;
    return yield* adoptPlanRun({
      rootThreadId: ROOT,
      callerId: ROOT,
      planId,
      threadId: CHILD,
      expectedRevision: node.revision,
      ...over,
    });
  });

const reviewPlan = (nodes: ReadonlyArray<string> = ["rv"]) =>
  initPlan({
    rootThreadId: ROOT,
    callerId: ROOT,
    title: "Adopt",
    nodes: nodes.map((nodeId) => ({ nodeId, title: nodeId, kind: "review" as const })),
  });

const git = (cwd: string, args: ReadonlyArray<string>) =>
  runRawGit({ operation: "planAdopt.test.git", cwd, args, maxOutputBytes: 1024 * 1024 });

const makeTempGitWorktree = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const rootDir = yield* fs.makeTempDirectoryScoped({ prefix: "fork-adopt-repo-" });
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
  return { repoDir: yield* fs.realPath(repoDir), wtDir: yield* fs.realPath(wtDir), baseSha };
});

describe("adoptPlanRun", () => {
  it.effect("binds a still-running ad-hoc thread onto a pending node and keeps it running", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT).working(CHILD);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
      const planId = (yield* reviewPlan()).plan!.planId;
      const result = yield* adopt(planId, { nodeId: "rv", notes: "adopted ad-hoc run" });
      expect(result.warning).toBeUndefined();
      expect(result.planId).toBe(planId);
      expect(result.node).toMatchObject({ nodeId: "rv", status: "running", threadId: CHILD });
      expect(result.node.launchCount).toBe(1);
      expect((yield* store.plans.findRunningNodeByThread(CHILD))?.nodeId).toBe("rv");
      const attempts = yield* store.plans.listAttempts(planId, "rv");
      expect(attempts).toHaveLength(1);
      expect(attempts[0]?.endedAt).toBeNull();
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("completes a quiescent thread on a no-file node as done via report", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT).idle(CHILD);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
      const planId = (yield* reviewPlan()).plan!.planId;
      const result = yield* adopt(planId, { nodeId: "rv" });
      expect(result.warning).toBeUndefined();
      expect(result.node).toMatchObject({ status: "done", threadId: CHILD });
      const stored = (yield* store.plans.getNode(planId, "rv"))!;
      expect(stored.status).toBe("done");
      expect(stored.doneVia).toBe("report");
      expect(yield* store.plans.findRunningNodeByThread(CHILD)).toBeNull();
      expect(result.planRevision).toBe((yield* store.plans.get(planId))!.revision);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect(
    "keeps a quiescent no-file adoption running with a warning when done is refused",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).idle(CHILD);
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
        const planId = (yield* reviewPlan()).plan!.planId;
        const finding = yield* addPlanFinding({
          rootThreadId: ROOT,
          callerId: ROOT,
          planId,
          source: "review",
          severity: "P1",
          summary: "fix typo",
          nodeId: "rv",
        });
        const result = yield* adopt(planId, { nodeId: "rv" });
        expect(result.node).toMatchObject({ status: "running", threadId: CHILD });
        expect(result.warning).toContain("node stays running");
        expect(result.warning).toContain("findings are open");
        expect(result.warning).toContain(finding.finding.findingId);
        expect((yield* store.plans.findRunningNodeByThread(CHILD))?.nodeId).toBe("rv");
      }).pipe(Effect.provide(env(world)));
    },
  );

  it.effect(
    "keeps a quiescent thread running with the verify warning on a file-owning node",
    () => {
      resetPlanRuntimeForTests();
      const PROJECT_ID = ProjectId.make("project:adopt");
      const world = new Phase3World().idle(ROOT).idle(CHILD);
      return Effect.gen(function* () {
        const { repoDir, wtDir, baseSha } = yield* makeTempGitWorktree;
        world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repoDir } as never);
        world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: wtDir } as never);
        const projectLayer = Layer.mock(ProjectService.ProjectService)({
          getById: () => Effect.succeedSome({ id: PROJECT_ID, workspaceRoot: repoDir } as never),
        });
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Adopt files",
            nodes: [{ nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/a.ts"] }],
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);
          expect(yield* flipMessage(adopt(planId, { nodeId: "lane" }))).toContain(
            "explicit baseRef",
          );
          const result = yield* adopt(planId, { nodeId: "lane", baseRef: baseSha });
          expect(result.node).toMatchObject({
            status: "running",
            threadId: CHILD,
            baseCommitSha: baseSha,
            baseSource: "manual",
          });
          expect(result.warning).toBe(QUIET_WARNING);
          expect((yield* store.plans.findRunningNodeByThread(CHILD))?.nodeId).toBe("lane");
        }).pipe(Effect.provide(projectLayer));
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
            env(world),
          ),
        ),
      );
    },
  );

  it.effect("rebinds a failed node and a blocked node", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT).idle(CHILD).working(CHILD2).idle(CHILD3);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
      yield* member(CHILD2, ROOT, ROOT, { taskId: "task-child-2" });
      yield* member(CHILD3, ROOT, ROOT, { taskId: "task-child-3" });
      const planId = (yield* reviewPlan(["failed-node", "blocked-node"])).plan!.planId;
      for (const nodeId of ["failed-node", "blocked-node"]) {
        world.working(CHILD);
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId,
          status: "running",
          threadId: CHILD,
        });
        world.idle(CHILD);
        yield* updatePlanNode({
          rootThreadId: ROOT,
          planId,
          nodeId,
          status: nodeId === "failed-node" ? "failed" : "blocked",
          notes: "stopped",
        });
      }
      const failed = yield* adopt(planId, { nodeId: "failed-node", threadId: CHILD2 });
      expect(failed.node).toMatchObject({ status: "running", threadId: CHILD2 });
      expect(failed.warning).toBeUndefined();
      const blocked = yield* adopt(planId, { nodeId: "blocked-node", threadId: CHILD3 });
      expect(blocked.node).toMatchObject({ status: "done", threadId: CHILD3 });
      expect((yield* store.plans.getNode(planId, "failed-node"))?.status).toBe("running");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("refuses done nodes and nodes running on another thread", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT).working(CHILD).working(CHILD2);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
      yield* member(CHILD2, ROOT, ROOT, { taskId: "task-child-2" });
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Refusals",
        nodes: [
          { nodeId: "finished", title: "Finished", kind: "review", status: "done" },
          { nodeId: "busy", title: "Busy", kind: "review" },
        ],
      });
      const planId = view.plan!.planId;
      expect(yield* flipMessage(adopt(planId, { nodeId: "finished" }))).toBe(
        "Cannot adopt a run onto a done node.",
      );
      yield* adopt(planId, { nodeId: "busy", threadId: CHILD });
      expect(yield* flipMessage(adopt(planId, { nodeId: "busy", threadId: CHILD2 }))).toBe(
        "Node busy is already running on another thread; reset it first.",
      );
      expect((yield* store.plans.getNode(planId, "busy"))?.threadId).toBe(CHILD);
      const again = yield* adopt(planId, { nodeId: "busy", threadId: CHILD });
      expect(again.node).toMatchObject({ status: "running", threadId: CHILD });
      expect(yield* store.plans.listAttempts(planId, "busy")).toHaveLength(1);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect(
    "refuses a stale revision, a thread outside the tree and a non-coordinator caller",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT).working(CHILD).working("thread:adopt-stranger");
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
        const planId = (yield* reviewPlan()).plan!.planId;
        expect(yield* flipMessage(adopt(planId, { nodeId: "rv", callerId: CHILD }))).toContain(
          "Only the orchestration root can adopt",
        );
        expect(
          yield* flipMessage(adopt(planId, { nodeId: "rv", expectedRevision: 999 })),
        ).toContain("Node changed since you read it.");
        expect(
          yield* flipMessage(adopt(planId, { nodeId: "rv", threadId: "thread:adopt-stranger" })),
        ).toContain("is not a live member of this tree");
        expect((yield* store.plans.getNode(planId, "rv"))?.status).toBe("pending");
      }).pipe(Effect.provide(env(world)));
    },
  );
});

describe("adoptPlanRun in a shared workspace", () => {
  const PROJECT_ID = ProjectId.make("project:adopt-shared");
  const TRUSTED_TREE = "a".repeat(40);

  const gitLayer = GitVcsDriver.layer.pipe(
    Layer.provideMerge(VcsProcess.layer),
    Layer.provideMerge(
      ServerConfig.layerTest(process.cwd(), { prefix: "t3-plan-adopt-" }).pipe(
        Layer.provide(NodeServices.layer),
      ),
    ),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );

  const withShared = <A, E, R>(
    world: Phase3World,
    body: (dirs: { readonly repoDir: string; readonly wtDir: string }) => Effect.Effect<A, E, R>,
  ) =>
    Effect.gen(function* () {
      const { repoDir, wtDir } = yield* makeTempGitWorktree;
      world.idle(ROOT, { projectId: PROJECT_ID, worktreePath: repoDir } as never);
      world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: wtDir } as never);
      return yield* Effect.gen(function* () {
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
        return yield* body({ repoDir, wtDir });
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            layerWithRoots([ROOT]),
            world.layer,
            gitLayer,
            Layer.mock(ProjectService.ProjectService)({
              getById: () =>
                Effect.succeedSome({ id: PROJECT_ID, workspaceRoot: repoDir } as never),
            }),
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

  it.effect("refuses a file-owning ad-hoc adoption without a pre-launch baseline", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return withShared(world, ({ wtDir }) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Shared adopt",
          nodes: [{ nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/a.ts"] }],
          workspace: { mode: "shared", path: wtDir },
        });
        const planId = view.plan!.planId;
        yield* approvePlanForTest(ROOT, planId);
        yield* fs.makeDirectory(path.join(wtDir, "src"), { recursive: true });
        yield* fs.writeFileString(path.join(wtDir, "src/a.ts"), "export const a = 1;\n");
        yield* git(wtDir, ["add", "src/a.ts"]);
        expect(yield* flipMessage(adopt(planId, { nodeId: "lane" }))).toContain(
          "pre-launch baseline snapshot",
        );
        const stored = (yield* store.plans.getNode(planId, "lane"))!;
        expect(stored).toMatchObject({ status: "pending", threadId: null, baseTree: null });
      }),
    );
  });

  it.effect("adopts a no-file node in a shared workspace", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().idle(ROOT);
    return withShared(world, ({ wtDir }) =>
      Effect.gen(function* () {
        world.working(CHILD, { projectId: PROJECT_ID, worktreePath: wtDir } as never);
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Shared review adopt",
          nodes: [{ nodeId: "rv", title: "Review", kind: "review" }],
          workspace: { mode: "shared", path: wtDir },
        });
        const planId = view.plan!.planId;
        const result = yield* adopt(planId, { nodeId: "rv" });
        expect(result.warning).toBeUndefined();
        expect(result.node).toMatchObject({ nodeId: "rv", status: "running", threadId: CHILD });
      }),
    );
  });

  it.effect(
    "re-adopts the same thread onto a file-owning node keeping its trusted baseTree",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().idle(ROOT);
      return withShared(world, ({ wtDir }) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          world.working(CHILD, { projectId: PROJECT_ID, worktreePath: wtDir } as never);
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Shared re-adopt",
            nodes: [{ nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/a.ts"] }],
            workspace: { mode: "shared", path: wtDir },
          });
          const planId = view.plan!.planId;
          yield* approvePlanForTest(ROOT, planId);
          yield* store.plans.claimNode(planId, "lane", {
            launchAttemptId: "la_trusted",
            dispatchCommandId: "cmd-la_trusted",
            clientRequestAlias: null,
            claimRootHead: null,
            baseTree: TRUSTED_TREE,
          });
          yield* store.plans.bindNodeExecution(planId, "lane", {
            launchAttemptId: "la_trusted",
            threadId: CHILD,
            taskId: "task-child",
            worktreePath: wtDir,
            baseCommitSha: "b".repeat(40),
            baseSource: "prepared",
          });
          world.idle(CHILD, { projectId: PROJECT_ID, worktreePath: wtDir } as never);
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "lane",
            status: "failed",
            notes: "interrupted",
          });
          yield* approvePlanForTest(ROOT, planId);
          const result = yield* adopt(planId, { nodeId: "lane" });
          expect(result.node).toMatchObject({ status: "running", threadId: CHILD });
          expect((yield* store.plans.getNode(planId, "lane"))?.baseTree).toBe(TRUSTED_TREE);
        }),
      );
    },
  );
});
