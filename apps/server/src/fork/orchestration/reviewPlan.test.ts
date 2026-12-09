import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  NodeId,
  OrchestratorMcpFailure,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import type * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as OrchestratorMcpService from "../../mcp/OrchestratorMcpService.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import { applyMode } from "./membership.ts";
import { initPlan, launchPlanNode, resetPlanRuntimeForTests } from "./plan.ts";
import { runRawGit } from "./planVerify.ts";
import { Phase3World, member, scopeFor } from "./phase3.testkit.ts";
import { resetLiveRolesForTests } from "./roles/cache.ts";
import { OrchRolesToolkit, rolesHandlersLayer } from "./roles/mcp.ts";
import { resetRolesSnapshotForTests, saveRole } from "./roles/store.ts";
import { OrchStore, type OrchStoreError } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";

const ROOT = "thread:rp-root";
const REV = "thread:rp-reviewer";
const FRESH = "thread:rp-fresh";
const PROJECT_ID = ProjectId.make("project:rp");

const makeScope = (namespace: string): McpInvocationContext.McpInvocationScope => ({
  environmentId: EnvironmentId.make("environment:rp"),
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

type Dispatch = Parameters<typeof launchPlanNode<string>>[0]["dispatch"];
type Launch = Parameters<Dispatch>[0];

const recorder =
  (seen: Array<Launch>, child = REV, task = "task-rev"): Dispatch =>
  (launch) =>
    Effect.sync(() => {
      seen.push(launch);
      return { childThreadId: launch.reuse?.threadId ?? child, taskId: task, raw: "ok" };
    });

const reviewerWorld = () =>
  new Phase3World().idle(ROOT).idle(REV).idle(FRESH).task(ROOT, {
    id: "task-rev",
    childThreadId: REV,
    status: "completed",
  });

const env = (world: Phase3World) =>
  Layer.mergeAll(layerWithRoots([ROOT]), world.layer, NodeServices.layer, vcsLayer);

const reviewPlan = Effect.gen(function* () {
  const store = yield* OrchStore;
  yield* member(REV, ROOT, ROOT, {
    roleSlug: "reviewer",
    roleSource: "orch_delegate",
    taskId: "task-rev",
  });
  const view = yield* initPlan({
    rootThreadId: ROOT,
    callerId: ROOT,
    title: "Review Plan",
    nodes: [{ nodeId: "rv", title: "Review", kind: "review" }],
  });
  return { store, planId: view.plan!.planId };
});

const launch = (
  dispatch: Dispatch,
  over: {
    clientRequestId?: string;
    freshReview?: boolean;
    isolation?: "shared" | "worktree";
    reviewer?: {
      roleSlug: string;
      excludeModels?: ReadonlyArray<string>;
      runtimeMode?: string;
      interactionMode?: string;
    };
  } = {},
) =>
  launchPlanNode({
    scope: makeScope("session-1"),
    rootThreadId: ROOT,
    callerKind: "root",
    planNodeId: "rv",
    task: "Re-check the fixes.",
    dispatch,
    ...over,
  });

describe("a review plan node's relaunch", () => {
  it.effect("sends the re-check to its previous reviewer and replays idempotently", () => {
    resetPlanRuntimeForTests();
    const world = reviewerWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* reviewPlan;
      const seen: Array<Launch> = [];
      yield* launch(recorder(seen));
      expect(seen[0]!.reuse).toBeUndefined();
      expect(seen[0]!.note).toBeUndefined();
      expect(seen[0]!.task).toContain("## Plan Scope: rv");
      yield* store.plans.transitionNodeToPending(planId, "rv");
      expect((yield* store.plans.getNode(planId, "rv"))?.lastThreadId).toBe(REV);

      yield* launch(recorder(seen), { clientRequestId: "alias-1" });
      const reused = seen[1]!;
      expect(reused.reuse).toEqual({ threadId: REV, round: 2 });
      expect(reused.task.startsWith(`[Plan ${planId} node rv, re-check round 2]`)).toBe(true);
      expect(reused.task).toContain("Re-check the fixes.");
      expect(reused.task).not.toContain("## Plan Scope");
      expect(reused.clientRequestId).toMatch(new RegExp(`^plan:${planId}:rv:la_`));
      const running = (yield* store.plans.getNode(planId, "rv"))!;
      expect(running).toMatchObject({
        status: "running",
        launchCount: 2,
        threadId: REV,
        taskId: "task-rev",
        clientRequestAlias: "alias-1",
      });
      expect(running.dispatchCommandId).toMatch(/^plan-reuse:/);

      yield* launch(recorder(seen), { clientRequestId: "alias-1" });
      expect(seen[2]).toMatchObject({
        reuse: { threadId: REV, round: 2 },
        task: reused.task,
        clientRequestId: reused.clientRequestId,
      });
      expect((yield* store.plans.getNode(planId, "rv"))?.launchCount).toBe(2);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("launches a new reviewer and says why when the old one was cancelled", () => {
    resetPlanRuntimeForTests();
    const world = reviewerWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* reviewPlan;
      const seen: Array<Launch> = [];
      yield* launch(recorder(seen));
      yield* store.plans.transitionNodeToPending(planId, "rv");
      world.task(ROOT, { id: "task-rev", childThreadId: REV, status: "cancelled" });
      yield* launch(recorder(seen, FRESH, "task-fresh"));
      expect(seen[1]!.reuse).toBeUndefined();
      expect(seen[1]!.task).toContain("## Plan Scope: rv");
      expect(seen[1]!.note).toContain("was not reused: its task was cancelled");
      const node = (yield* store.plans.getNode(planId, "rv"))!;
      expect(node).toMatchObject({ launchCount: 2, threadId: FRESH, lastThreadId: REV });
      expect(node.dispatchCommandId).not.toMatch(/^plan-reuse:/);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("launches a new reviewer when the old thread is gone or its member was deleted", () => {
    resetPlanRuntimeForTests();
    const world = reviewerWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* reviewPlan;
      const seen: Array<Launch> = [];
      yield* launch(recorder(seen));
      yield* store.plans.transitionNodeToPending(planId, "rv");
      yield* store.softDeleteMember(REV, "2026-01-01T00:00:00.000Z");
      yield* launch(recorder(seen, FRESH, "task-fresh"));
      expect(seen[1]!.reuse).toBeUndefined();
      expect(seen[1]!.note).toContain("its thread was deleted");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("starts a new reviewer on freshReview even when the old one is reusable", () => {
    resetPlanRuntimeForTests();
    const world = reviewerWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* reviewPlan;
      const seen: Array<Launch> = [];
      yield* launch(recorder(seen));
      yield* store.plans.transitionNodeToPending(planId, "rv");
      yield* launch(recorder(seen, FRESH, "task-fresh"), { freshReview: true });
      expect(seen[1]!.reuse).toBeUndefined();
      expect(seen[1]!.note).toBeUndefined();
      expect(seen[1]!.task).toContain("## Plan Scope: rv");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("names the new head and the previous one in the re-check", () => {
    resetPlanRuntimeForTests();
    const world = reviewerWorld();
    return Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped({ prefix: "fork-rp-git-" });
      const git = (args: ReadonlyArray<string>) =>
        runRawGit({ operation: "rp", cwd: dir, args, maxOutputBytes: 65536 });
      const head = Effect.map(git(["rev-parse", "HEAD"]), (res) =>
        res.stdout.toString("ascii").trim(),
      );
      yield* git(["init", "-b", "main"]);
      yield* git(["config", "user.email", "t@e.com"]);
      yield* git(["config", "user.name", "T"]);
      yield* fs.writeFileString(path.join(dir, "a.ts"), "export const a = 1;\n");
      yield* git(["add", "a.ts"]);
      yield* git(["commit", "-m", "one"]);
      const first = yield* head;
      world.thread(ROOT, { projectId: PROJECT_ID, worktreePath: dir } as never);
      world.idle(REV, { worktreePath: dir } as never);
      const { store, planId } = yield* reviewPlan;
      const seen: Array<Launch> = [];
      yield* launch(recorder(seen));
      expect((yield* store.plans.getNode(planId, "rv"))?.claimRootHead).toBe(first);
      yield* fs.writeFileString(path.join(dir, "a.ts"), "export const a = 2;\n");
      yield* git(["commit", "-am", "two"]);
      const second = yield* head;
      yield* store.plans.transitionNodeToPending(planId, "rv");
      yield* launch(recorder(seen));
      expect(seen[1]!.task.split("\n")[0]).toBe(
        `[Plan ${planId} node rv, re-check round 2] Review head ${second} (previous ${first}).`,
      );
    }).pipe(Effect.scoped, Effect.provide(env(world)));
  });
});

describe("a review plan node's reuse constraints", () => {
  const relaunch = (
    world: Phase3World,
    over: Parameters<typeof launch>[1],
    setup: Effect.Effect<unknown, OrchStoreError, OrchStore> = Effect.void,
  ) => {
    resetPlanRuntimeForTests();
    return Effect.gen(function* () {
      const { store, planId } = yield* reviewPlan;
      yield* setup;
      const seen: Array<Launch> = [];
      yield* launch(recorder(seen));
      yield* store.plans.transitionNodeToPending(planId, "rv");
      yield* launch(recorder(seen, FRESH, "task-fresh"), over);
      return seen[1]!;
    }).pipe(Effect.provide(env(world)));
  };

  it.effect("reuses the reviewer when every requirement holds", () => {
    const world = reviewerWorld().idle(REV, { worktreePath: "/wt/rev" } as never);
    return relaunch(world, {
      isolation: "worktree",
      reviewer: {
        roleSlug: "reviewer",
        excludeModels: ["other-model"],
        runtimeMode: "full-access",
      },
    }).pipe(
      Effect.map((second) => {
        expect(second.reuse).toEqual({ threadId: REV, round: 2 });
      }),
    );
  });

  it.effect("starts a new reviewer when the role differs", () =>
    relaunch(reviewerWorld(), { reviewer: { roleSlug: "spec-reviewer" } }).pipe(
      Effect.map((second) => {
        expect(second.reuse).toBeUndefined();
        expect(second.note).toContain("was not reused: it ran as role reviewer, not spec-reviewer");
      }),
    ),
  );

  it.effect("starts a new reviewer when its recorded subject is another plan node", () =>
    relaunch(reviewerWorld(), {}, member(REV, ROOT, ROOT, { reviewSubject: "plan:other:rv" })).pipe(
      Effect.map((second) => {
        expect(second.reuse).toBeUndefined();
        expect(second.note).toContain("it reviews a different subject");
      }),
    ),
  );

  it.effect("starts a new reviewer when its model is excluded", () =>
    Effect.gen(function* () {
      for (const excluded of ["gpt-5", "codex/gpt-5"]) {
        const second = yield* relaunch(reviewerWorld(), {
          reviewer: { roleSlug: "reviewer", excludeModels: [excluded] },
        });
        expect(second.reuse).toBeUndefined();
        expect(second.note).toContain("is excluded by excludeModels");
      }
    }),
  );

  it.effect("starts a new reviewer when its runtime mode differs from the request", () =>
    relaunch(reviewerWorld(), {
      reviewer: { roleSlug: "reviewer", runtimeMode: "approval-required" },
    }).pipe(
      Effect.map((second) => {
        expect(second.reuse).toBeUndefined();
        expect(second.note).toContain("it runs in full-access mode, not approval-required");
      }),
    ),
  );

  it.effect(
    "starts a new reviewer when worktree isolation is asked and its checkout is shared",
    () =>
      Effect.gen(function* () {
        const shared = yield* relaunch(reviewerWorld(), { isolation: "worktree" });
        expect(shared.reuse).toBeUndefined();
        expect(shared.note).toContain("shared checkout");
        const sameAsRoot = yield* relaunch(
          reviewerWorld()
            .idle(ROOT, { worktreePath: "/wt/root" } as never)
            .idle(REV, { worktreePath: "/wt/root" } as never),
          { isolation: "worktree" },
        );
        expect(sameAsRoot.reuse).toBeUndefined();
      }),
  );

  it.effect("starts a new reviewer when the old one's thread was archived", () =>
    relaunch(
      reviewerWorld().idle(REV, { archivedAt: "2026-01-01T00:00:00.000Z" } as never),
      {},
    ).pipe(
      Effect.map((second) => {
        expect(second.reuse).toBeUndefined();
        expect(second.note).toContain("was not reused: its thread is archived");
      }),
    ),
  );
});

const handlerEnv = (world: Phase3World) => {
  const delegated: Array<string> = [];
  const sent: Array<Record<string, unknown>> = [];
  const detail = (taskId: string, childThreadId: string) =>
    ({
      taskId: NodeId.make(taskId),
      childThreadId: ThreadId.make(childThreadId),
      childRunId: null,
      childNodeId: NodeId.make("node:child-root"),
      status: "running",
      workState: "working",
      hasPendingChildRuns: false,
      latestTerminalRunId: null,
      latestTerminalStatus: null,
      latestTerminalSummary: null,
      latestTerminalResultContextTransferId: null,
      providerInstanceId: ProviderInstanceId.make("codex"),
      model: "gpt-5",
      summary: null,
      resultContextTransferId: null,
      hasPendingQuestion: false,
      pendingApproval: null,
      waitTimedOut: false,
    }) as never;
  const children = [REV, FRESH, "thread:rp-third", "thread:rp-fourth"];
  const fakeMcp = Layer.mock(OrchestratorMcpService.OrchestratorMcpService)({
    delegateTask: () =>
      Effect.sync(() => {
        const index = delegated.length;
        const child = children[index]!;
        delegated.push(child);
        world.idle(child).task(ROOT, {
          id: `node:task-${index}`,
          childThreadId: child,
          status: "completed",
        });
        return detail(`node:task-${index}`, child);
      }),
    sendToThread: (_scope, input) =>
      Effect.sync(() => {
        sent.push(input as never);
        return {
          threadId: input.threadId,
          messageId: "message:rp",
          runId: "run:rp",
          taskId: NodeId.make("node:task-recheck"),
          status: "running",
          delivery: "queued",
        } as never;
      }),
    taskStatus: (_scope, taskId) =>
      Effect.succeed(detail(taskId, String(sent.at(-1)?.threadId ?? REV))),
  });
  const threads = Layer.mock(ThreadManagementService.ThreadManagementService)({
    hasReceipt: () => Effect.succeed(false),
    getThreadShell: (id) =>
      Effect.sync(() => {
        const base = world.shells.get(id);
        return base === undefined
          ? null
          : ({
              ...liveThreadShell(id),
              projectId: PROJECT_ID,
              modelSelection: { instanceId: "codex", model: "gpt-5" },
              runtimeMode: "full-access",
              ...base,
            } as never);
      }),
    getThreadRecords: (id, _fields, filter) =>
      Effect.succeed({
        thread: {},
        runs: [],
        subagents: (world.tasks.get(id) ?? [])
          .filter(
            (task) =>
              filter?.subagentIds === undefined || filter.subagentIds.includes(task.id as never),
          )
          .map((task) => ({
            id: task.id,
            origin: "app_owned",
            status: task.status,
            result: null,
            childThreadId: task.childThreadId,
          })),
      } as never),
    listAppOwnedChildThreadIds: () => Effect.succeed([]),
  });
  const layer = McpToolAccess.HandlersLayer.layer(rolesHandlersLayer).pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        threads,
        layerWithRoots([ROOT]),
        NodeServices.layer,
        vcsLayer,
        fakeMcp,
        ServerSettings.layerTest({ providerInstances: {} } as never),
        Layer.mock(ProviderRegistry.ProviderRegistry)({
          getProviders: Effect.succeed([]),
          refreshInstance: () => Effect.succeed([]),
          refreshWorkspaceSnapshot: () => Effect.succeed([]),
        }),
        Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({
          list: () => Effect.succeed([]),
        } as never),
        Layer.mock(ProjectService.ProjectService)({
          getById: () => Effect.succeedSome({ id: PROJECT_ID, workspaceRoot: "/work" } as never),
        }),
      ),
    ),
  );
  return { delegated, sent, layer };
};

const enableMode = Effect.gen(function* () {
  const store = yield* OrchStore;
  applyMode(yield* store.putMode(ROOT, { enabled: true, maxDepth: 2, source: "owner" }, 1));
  yield* saveRole("reviewer", { chain: [], expectedRevision: 1 });
});

const callDelegate = (params: Record<string, unknown>) =>
  Effect.gen(function* () {
    const toolkit = yield* OrchRolesToolkit;
    const parts = yield* toolkit
      .handle("t3_orch_delegate", params as never)
      .pipe(Stream.unwrap, Stream.runCollect);
    return parts.at(-1)!;
  }).pipe(Effect.provide(scopeFor(ROOT)));

const failureOf = (part: { readonly result: unknown }) =>
  (part.result as OrchestratorMcpFailure).message;

describe("t3_orch_delegate reviewer continuity", () => {
  it.effect("keeps a reviewer per subject and lets freshReview with a reason start another", () => {
    resetPlanRuntimeForTests();
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    const world = new Phase3World().working(ROOT, { projectId: PROJECT_ID } as never);
    const { delegated, layer } = handlerEnv(world);
    return Effect.gen(function* () {
      yield* enableMode;
      const store = yield* OrchStore;
      const first = yield* callDelegate({ role: "reviewer", task: "Review", subject: " PR-12 " });
      expect(first.isFailure).toBe(false);
      expect(yield* store.getMember(REV)).toMatchObject({
        reviewSubject: "pr-12",
        roleSlug: "reviewer",
      });

      const again = yield* callDelegate({ role: "reviewer", task: "Re-check", subject: "pr-12" });
      expect(again.isFailure).toBe(true);
      expect(failureOf(again)).toContain(`"threadId":"${REV}"`);
      expect(failureOf(again)).toContain('subject "pr-12"');
      expect(delegated).toEqual([REV]);

      const other = yield* callDelegate({ role: "reviewer", task: "Review", subject: "pr-13" });
      expect(other.isFailure).toBe(false);

      const noReason = yield* callDelegate({
        role: "reviewer",
        task: "Second",
        subject: "pr-12",
        freshReview: true,
      });
      expect(noReason.isFailure).toBe(true);
      expect(failureOf(noReason)).toContain("freshReview needs a reason");
      const blankReason = yield* callDelegate({
        role: "reviewer",
        task: "Second",
        subject: "pr-12",
        freshReview: true,
        reason: "   ",
      });
      expect(failureOf(blankReason)).toContain("freshReview needs a reason");
      expect(delegated).toHaveLength(2);

      const fresh = yield* callDelegate({
        role: "reviewer",
        task: "Second",
        subject: "pr-12",
        freshReview: true,
        reason: " independent opinion ",
      });
      expect(fresh.isFailure).toBe(false);
      expect((fresh.result as { route: { freshReview?: unknown } }).route.freshReview).toEqual({
        reason: "independent opinion",
      });
      expect(delegated).toHaveLength(3);
    }).pipe(Effect.provide(layer));
  });

  it.effect("refuses an empty subject and ignores review fields for other roles", () => {
    resetPlanRuntimeForTests();
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    const world = new Phase3World().working(ROOT, { projectId: PROJECT_ID } as never);
    const { delegated, layer } = handlerEnv(world);
    return Effect.gen(function* () {
      yield* enableMode;
      const blank = yield* callDelegate({ role: "reviewer", task: "Review", subject: "   " });
      expect(blank.isFailure).toBe(true);
      expect(failureOf(blank)).toContain("subject must be");
      for (const index of [0, 1]) {
        const plain = yield* callDelegate({
          role: "implementer",
          task: `Build ${index}`,
          subject: "pr-1",
        });
        expect(plain.isFailure).toBe(false);
      }
      expect(delegated).toHaveLength(2);
    }).pipe(Effect.provide(layer));
  });

  it.effect("re-checks a plan review node through its reviewer and reports it as reused", () => {
    resetPlanRuntimeForTests();
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    const world = new Phase3World().working(ROOT, { projectId: PROJECT_ID } as never);
    const { delegated, sent, layer } = handlerEnv(world);
    return Effect.gen(function* () {
      yield* enableMode;
      const store = yield* OrchStore;
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Plan",
        nodes: [{ nodeId: "rv", title: "Review", kind: "review" }],
      });
      const planId = view.plan!.planId;
      const first = yield* callDelegate({ role: "reviewer", planNodeId: "rv", task: "Review" });
      expect(first.isFailure).toBe(false);
      expect(yield* store.getMember(REV)).toMatchObject({
        reviewSubject: `plan:${planId}:rv`,
        roleSlug: "reviewer",
      });
      yield* store.plans.transitionNodeToPending(planId, "rv");

      const second = yield* callDelegate({
        role: "reviewer",
        planNodeId: "rv",
        task: "Re-check the fixes.",
      });
      expect(second.isFailure).toBe(false);
      expect(delegated).toEqual([REV]);
      expect(sent).toHaveLength(1);
      expect(sent[0]).toMatchObject({ threadId: REV, mode: "queue" });
      expect(String(sent[0]!.message)).toContain(`[Plan ${planId} node rv, re-check round 2]`);
      expect(String(sent[0]!.message)).toContain("Re-check the fixes.");
      expect(second.result).toMatchObject({
        childThreadId: REV,
        reused: { previousThreadId: REV, round: 2 },
        route: { via: "reused" },
        guidelines: null,
      });
      expect((yield* store.plans.getNode(planId, "rv"))?.taskId).toBe("node:task-recheck");

      yield* store.plans.transitionNodeToPending(planId, "rv");
      const fresh = yield* callDelegate({
        role: "reviewer",
        planNodeId: "rv",
        task: "Another view",
        freshReview: true,
        reason: "second opinion",
      });
      expect(fresh.isFailure).toBe(false);
      expect(delegated).toEqual([REV, FRESH]);
      expect(sent).toHaveLength(1);
    }).pipe(Effect.provide(layer));
  });
  it.effect("never re-checks through a reviewer whose model excludeModels rules out", () => {
    resetPlanRuntimeForTests();
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    const world = new Phase3World().working(ROOT, { projectId: PROJECT_ID } as never);
    const { delegated, sent, layer } = handlerEnv(world);
    return Effect.gen(function* () {
      yield* enableMode;
      const store = yield* OrchStore;
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Plan",
        nodes: [{ nodeId: "rv", title: "Review", kind: "review" }],
      });
      const planId = view.plan!.planId;
      yield* callDelegate({ role: "reviewer", planNodeId: "rv", task: "Review" });
      yield* store.plans.transitionNodeToPending(planId, "rv");
      const second = yield* callDelegate({
        role: "reviewer",
        planNodeId: "rv",
        task: "Re-check",
        excludeModels: ["gpt-5"],
      });
      expect(sent).toHaveLength(0);
      expect(delegated).toEqual([REV]);
      expect(second.isFailure).toBe(true);
      expect(failureOf(second)).toContain("excludeModels");
    }).pipe(Effect.provide(layer));
  });

  it.effect(
    "falls back to fresh when interactionMode differs or the prior review result is unsettled",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World()
        .idle(ROOT)
        .idle(REV, {
          interactionMode: "default",
          forkedFrom: { type: "node", nodeId: NodeId.make("task-rev") },
        } as never)
        .idle(FRESH)
        .task(ROOT, {
          id: "task-rev",
          childThreadId: REV,
          status: "completed",
          result: "approved",
        });
      return Effect.gen(function* () {
        const { store, planId } = yield* reviewPlan;
        const seen: Array<Launch> = [];
        yield* launch(recorder(seen), { reviewer: { roleSlug: "reviewer" } });
        yield* store.plans.transitionNodeToPending(planId, "rv");
        yield* launch(recorder(seen, FRESH, "task-plan-mode"), {
          reviewer: { roleSlug: "reviewer", interactionMode: "plan" },
        });
        expect(seen[1]!.reuse).toBeUndefined();
        expect(seen[1]!.note).toContain("interaction mode");

        world.task(ROOT, {
          id: "task-rev",
          childThreadId: REV,
          status: "completed",
          result: null,
        });
        yield* store.plans.transitionNodeToPending(planId, "rv");
        yield* store.plans.claimNode(planId, "rv", {
          launchAttemptId: "la_set_last",
          dispatchCommandId: "cmd-last",
          clientRequestAlias: null,
          claimRootHead: null,
        });
        yield* store.plans.bindNodeExecution(planId, "rv", {
          launchAttemptId: "la_set_last",
          threadId: REV,
          taskId: "task-rev",
        });
        yield* store.plans.transitionNodeToPending(planId, "rv");
        yield* launch(recorder(seen, FRESH, "task-unsettled"), {
          reviewer: { roleSlug: "reviewer" },
        });
        expect(seen[2]!.reuse).toBeUndefined();
        expect(seen[2]!.note).toContain("previous result has not reached the parent");
      }).pipe(Effect.provide(env(world)));
    },
  );
});

describe("review slots and cross-node reviewer reuse", () => {
  const slotNodes = [
    { nodeId: "rv-a", title: "Review A", kind: "review" as const, reviewSlot: "rev-a" },
    { nodeId: "rv-b", title: "Review B", kind: "review" as const, reviewSlot: "rev-a" },
  ];

  const slotWorld = () =>
    reviewerWorld().idle(FRESH).task(ROOT, {
      id: "task-fresh",
      childThreadId: FRESH,
      status: "completed",
    });

  const slotPlan = (
    nodes: ReadonlyArray<(typeof slotNodes)[number] | Record<string, unknown>>,
    slotted = true,
  ) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Slot Plan",
        nodes: nodes as never,
      });
      const planId = view.plan!.planId;
      const reviewSubject = `plan:${planId}:@rev-a`;
      const memberSubject = slotted ? reviewSubject : undefined;
      yield* member(REV, ROOT, ROOT, {
        roleSlug: "reviewer",
        roleSource: "orch_delegate",
        taskId: "task-rev",
        reviewSubject: memberSubject,
      });
      yield* member(FRESH, ROOT, ROOT, {
        roleSlug: "reviewer",
        roleSource: "orch_delegate",
        taskId: "task-fresh",
        reviewSubject: memberSubject,
      });
      return { store, planId, reviewSubject };
    });

  const finish = (store: OrchStore["Service"], planId: string, nodeId: string) =>
    store.plans.transitionNodeStatus(planId, nodeId, { status: "done", doneVia: "report" });

  const launchNode = (
    nodeId: string,
    dispatch: Dispatch,
    over: {
      clientRequestId?: string;
      freshReview?: boolean;
      reviewerThreadId?: string;
      reviewer?: { roleSlug: string };
    } = {},
  ) =>
    launchPlanNode({
      scope: makeScope("session-1"),
      rootThreadId: ROOT,
      callerKind: "root",
      planNodeId: nodeId,
      task: `Review ${nodeId}.`,
      dispatch,
      ...over,
    });

  it.effect("reuses the slot reviewer on the next node with that node's full brief", () => {
    resetPlanRuntimeForTests();
    const world = slotWorld();
    return Effect.gen(function* () {
      const { store, planId, reviewSubject } = yield* slotPlan(slotNodes);
      const seen: Array<Launch> = [];
      yield* launchNode("rv-a", recorder(seen));
      expect(seen[0]!.subject).toBe(reviewSubject);
      yield* finish(store, planId, "rv-a");

      yield* launchNode("rv-b", recorder(seen, FRESH, "task-fresh"));
      const second = seen[1]!;
      expect(second.subject).toBe(reviewSubject);
      expect(second.reuse).toEqual({ threadId: REV, round: 1 });
      expect(second.task.split("\n")[0]).toBe(
        `[Plan ${planId} node rv-b, reviewer slot rev-a, continuing from node rv-a]`,
      );
      expect(second.task).toContain("## Plan Scope: rv-b");
      expect(second.task).toContain("Review rv-b.");
      expect(second.task).not.toContain("re-check round");
      const node = (yield* store.plans.getNode(planId, "rv-b"))!;
      expect(node).toMatchObject({
        status: "running",
        threadId: REV,
        reuseThreadId: REV,
        launchCount: 1,
      });
      expect(node.dispatchCommandId).toMatch(/^plan-reuse:/);
    }).pipe(Effect.provide(env(world)));
  });

  const usedUp = (world: ReturnType<typeof slotWorld>, uses: number) => {
    for (let ordinal = 1; ordinal <= uses; ordinal++) {
      world.run(REV, { id: `run-${ordinal}`, ordinal, status: "completed" });
    }
    return world;
  };

  it.effect("keeps reusing the slot reviewer through its third review", () => {
    resetPlanRuntimeForTests();
    const world = usedUp(slotWorld(), 2);
    return Effect.gen(function* () {
      const { store, planId } = yield* slotPlan(slotNodes);
      const seen: Array<Launch> = [];
      yield* launchNode("rv-a", recorder(seen));
      yield* finish(store, planId, "rv-a");
      yield* launchNode("rv-b", recorder(seen, FRESH, "task-fresh"));
      expect(seen[1]!.reuse).toEqual({ threadId: REV, round: 1 });
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("starts a fresh slot reviewer once the previous one ran three reviews", () => {
    resetPlanRuntimeForTests();
    const world = usedUp(slotWorld(), 3);
    return Effect.gen(function* () {
      const { store, planId } = yield* slotPlan(slotNodes);
      const seen: Array<Launch> = [];
      yield* launchNode("rv-a", recorder(seen));
      yield* finish(store, planId, "rv-a");
      yield* launchNode("rv-b", recorder(seen, FRESH, "task-fresh"));
      expect(seen[1]!.reuse).toBeUndefined();
      expect(seen[1]!.note).toContain("it has reached the 3-review limit");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("rejects adopting an explicit reviewerThreadId that ran three reviews", () => {
    resetPlanRuntimeForTests();
    const world = usedUp(slotWorld(), 3);
    return Effect.gen(function* () {
      yield* slotPlan(
        [
          { nodeId: "rv-a", title: "Review A", kind: "review" },
          { nodeId: "rv-b", title: "Review B", kind: "review" },
        ],
        false,
      );
      const seen: Array<Launch> = [];
      const failure = yield* Effect.flip(
        launchNode("rv-b", recorder(seen, FRESH, "task-fresh"), {
          reviewerThreadId: REV,
          reviewer: { roleSlug: "reviewer" },
        }),
      );
      expect(failure.message).toContain("it has reached the 3-review limit");
      expect(seen).toHaveLength(0);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("picks the most recently finished other node of the slot", () => {
    resetPlanRuntimeForTests();
    const world = slotWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* slotPlan([
        ...slotNodes,
        { nodeId: "rv-c", title: "Review C", kind: "review", reviewSlot: "rev-a" },
      ]);
      const seen: Array<Launch> = [];
      yield* launchNode("rv-a", recorder(seen));
      yield* finish(store, planId, "rv-a");
      yield* TestClock.adjust("1 second");
      yield* launchNode("rv-c", recorder(seen, FRESH, "task-fresh"), {
        freshReview: true,
      });
      expect(seen[1]!.reuse).toBeUndefined();
      yield* finish(store, planId, "rv-c");
      yield* TestClock.adjust("1 second");
      yield* launchNode("rv-b", recorder(seen));
      expect(seen[2]!.reuse).toEqual({ threadId: FRESH, round: 1 });
      expect(seen[2]!.task.split("\n")[0]).toContain("continuing from node rv-c");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("rejects a busy slot before any reviewer is chosen, even with freshReview", () => {
    resetPlanRuntimeForTests();
    const world = slotWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* slotPlan(slotNodes);
      const seen: Array<Launch> = [];
      yield* launchNode("rv-a", recorder(seen));
      for (const over of [{}, { freshReview: true }]) {
        const failure = yield* Effect.flip(
          launchNode("rv-b", recorder(seen, FRESH, "task-fresh"), over),
        );
        expect(failure.message).toContain(
          'Node "rv-b" waits on review slot "rev-a" held by running node "rv-a"',
        );
        expect(failure.message).toContain(REV);
      }
      expect(seen).toHaveLength(1);
      expect(yield* store.plans.getNode(planId, "rv-b")).toMatchObject({
        status: "pending",
        launchCount: 0,
        reuseThreadId: null,
      });
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("rejects an explicit reviewerThreadId that a running node holds", () => {
    resetPlanRuntimeForTests();
    const world = slotWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* slotPlan([
        { nodeId: "rv-a", title: "Review A", kind: "review" },
        { nodeId: "rv-b", title: "Review B", kind: "review" },
      ]);
      const seen: Array<Launch> = [];
      yield* launchNode("rv-a", recorder(seen));
      const failure = yield* Effect.flip(
        launchNode("rv-b", recorder(seen, FRESH, "task-fresh"), {
          reviewerThreadId: REV,
          reviewer: { roleSlug: "reviewer" },
        }),
      );
      expect(failure.message).toContain(`is busy on node rv-a of plan ${planId}`);
      expect(seen).toHaveLength(1);
      expect((yield* store.plans.getNode(planId, "rv-b"))?.status).toBe("pending");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("rejects a reviewerThreadId reserved by an unbound reuse claim", () => {
    resetPlanRuntimeForTests();
    const world = slotWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* slotPlan([
        { nodeId: "rv-a", title: "Review A", kind: "review" },
        { nodeId: "rv-b", title: "Review B", kind: "review" },
      ]);
      yield* store.plans.claimNode(planId, "rv-a", {
        launchAttemptId: "la_res",
        dispatchCommandId: `plan-reuse:${planId}:rv-a:la_res`,
        clientRequestAlias: null,
        claimRootHead: null,
        reuseThreadId: REV,
      });
      const seen: Array<Launch> = [];
      const failure = yield* Effect.flip(
        launchNode("rv-b", recorder(seen, FRESH, "task-fresh"), { reviewerThreadId: REV }),
      );
      expect(failure.message).toContain("is busy on node rv-a");
      expect(seen).toHaveLength(0);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("starts a fresh reviewer with a note when the implicit candidate is busy", () => {
    resetPlanRuntimeForTests();
    const world = slotWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* slotPlan(
        [
          { nodeId: "rv-a", title: "Review A", kind: "review" },
          { nodeId: "rv-b", title: "Review B", kind: "review" },
        ],
        false,
      );
      const seen: Array<Launch> = [];
      yield* launchNode("rv-b", recorder(seen));
      yield* store.plans.transitionNodeToPending(planId, "rv-b");
      yield* launchNode("rv-a", recorder(seen));
      yield* launchNode("rv-b", recorder(seen, FRESH, "task-fresh"));
      expect(seen[2]!.reuse).toBeUndefined();
      expect(seen[2]!.note).toContain("it is busy on node rv-a");
      expect(yield* store.plans.getNode(planId, "rv-b")).toMatchObject({
        threadId: FRESH,
        reuseThreadId: null,
      });
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("replays a cross-node reuse from the persisted reuseThreadId", () => {
    resetPlanRuntimeForTests();
    const world = slotWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* slotPlan(slotNodes);
      const seen: Array<Launch> = [];
      yield* launchNode("rv-a", recorder(seen));
      yield* finish(store, planId, "rv-a");
      yield* launchNode("rv-b", recorder(seen, FRESH, "task-fresh"), {
        clientRequestId: "alias-b",
      });
      yield* launchNode("rv-b", recorder(seen, FRESH, "task-fresh"), {
        clientRequestId: "alias-b",
      });
      expect(seen[2]).toMatchObject({
        reuse: { threadId: REV, round: 1 },
        task: seen[1]!.task,
        clientRequestId: seen[1]!.clientRequestId,
        subject: seen[1]!.subject,
      });
      expect((yield* store.plans.getNode(planId, "rv-b"))?.launchCount).toBe(1);
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("starts fresh when the candidate sits on another checkout and fails a replay", () => {
    resetPlanRuntimeForTests();
    const world = slotWorld();
    return Effect.gen(function* () {
      const { store, planId } = yield* slotPlan(slotNodes);
      const seen: Array<Launch> = [];
      yield* launchNode("rv-a", recorder(seen));
      yield* finish(store, planId, "rv-a");
      world.idle(REV, { worktreePath: "/wt/elsewhere" } as never);
      yield* launchNode("rv-b", recorder(seen, FRESH, "task-fresh"), {
        clientRequestId: "alias-b",
      });
      expect(seen[1]!.reuse).toBeUndefined();
      expect(seen[1]!.note).toContain("different checkout");
      expect(yield* store.plans.getNode(planId, "rv-b")).toMatchObject({
        threadId: FRESH,
        reuseThreadId: null,
      });

      yield* store.plans.transitionNodeToPending(planId, "rv-b");
      yield* launchNode("rv-b", recorder(seen), { clientRequestId: "alias-c" });
      expect(seen[2]!.reuse).toEqual({ threadId: FRESH, round: 2 });
      world.idle(FRESH, { worktreePath: "/wt/elsewhere" } as never);
      const failure = yield* Effect.flip(
        launchNode("rv-b", recorder(seen), { clientRequestId: "alias-c" }),
      );
      expect(failure.message).toContain("is on a different checkout; reset the node");
      expect(seen).toHaveLength(3);
      expect((yield* store.plans.getNode(planId, "rv-b"))?.status).toBe("running");
    }).pipe(Effect.provide(env(world)));
  });

  it.effect("rejects reviewerThreadId on a node that is not a review node", () => {
    resetPlanRuntimeForTests();
    const world = slotWorld();
    return Effect.gen(function* () {
      yield* slotPlan([{ nodeId: "ln", title: "Lane", kind: "lane", ownedFiles: ["src/a.ts"] }]);
      const failure = yield* Effect.flip(launchNode("ln", recorder([]), { reviewerThreadId: REV }));
      expect(failure.message).toContain("reviewerThreadId is only valid for review nodes");
    }).pipe(Effect.provide(env(world)));
  });
});

describe("t3_orch_delegate reviewerThreadId", () => {
  const twoReviews = Effect.gen(function* () {
    yield* enableMode;
    const store = yield* OrchStore;
    const view = yield* initPlan({
      rootThreadId: ROOT,
      callerId: ROOT,
      title: "Plan",
      nodes: [
        { nodeId: "rv-a", title: "Review A", kind: "review" },
        { nodeId: "rv-b", title: "Review B", kind: "review" },
        { nodeId: "ln", title: "Lane", kind: "lane", ownedFiles: ["src/a.ts"] },
      ],
    });
    return { store, planId: view.plan!.planId };
  });

  it.effect("sends the node to the named reviewer with the node's brief", () => {
    resetPlanRuntimeForTests();
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    const world = new Phase3World().working(ROOT, { projectId: PROJECT_ID } as never);
    const { delegated, sent, layer } = handlerEnv(world);
    return Effect.gen(function* () {
      const { store, planId } = yield* twoReviews;
      const first = yield* callDelegate({ role: "reviewer", planNodeId: "rv-a", task: "A" });
      expect(first.isFailure).toBe(false);
      yield* store.plans.transitionNodeStatus(planId, "rv-a", {
        status: "done",
        doneVia: "report",
      });

      const second = yield* callDelegate({
        role: "reviewer",
        planNodeId: "rv-b",
        task: "Review B please.",
        reviewerThreadId: REV,
      });
      expect(second.isFailure).toBe(false);
      expect(delegated).toEqual([REV]);
      expect(sent).toHaveLength(1);
      const message = String(sent[0]!.message);
      expect(message.split("\n")[0]).toBe(`[Plan ${planId} node rv-b, continuing from node rv-a]`);
      expect(message).toContain("## Plan Scope: rv-b");
      expect(message).toContain("Review B please.");
      expect(second.result).toMatchObject({
        childThreadId: REV,
        reused: { previousThreadId: REV, round: 1 },
      });
      expect(yield* store.plans.getNode(planId, "rv-b")).toMatchObject({
        threadId: REV,
        reuseThreadId: REV,
      });
    }).pipe(Effect.provide(layer));
  });

  it.effect("rejects reviewerThreadId without a review plan node or with freshReview", () => {
    resetPlanRuntimeForTests();
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    const world = new Phase3World().working(ROOT, { projectId: PROJECT_ID } as never);
    const { delegated, layer } = handlerEnv(world);
    return Effect.gen(function* () {
      yield* twoReviews;
      const bare = yield* callDelegate({ role: "reviewer", task: "x", reviewerThreadId: REV });
      expect(failureOf(bare)).toContain("reviewerThreadId requires planNodeId");
      const fresh = yield* callDelegate({
        role: "reviewer",
        planNodeId: "rv-b",
        task: "x",
        reviewerThreadId: REV,
        freshReview: true,
        reason: "second opinion",
      });
      expect(failureOf(fresh)).toContain("cannot be combined with freshReview");
      const lane = yield* callDelegate({
        role: "reviewer",
        planNodeId: "ln",
        task: "x",
        reviewerThreadId: REV,
      });
      expect(failureOf(lane)).toContain("only valid for review nodes");
      const stranger = yield* callDelegate({
        role: "reviewer",
        planNodeId: "rv-b",
        task: "x",
        reviewerThreadId: "thread:not-in-tree",
      });
      expect(failureOf(stranger)).toContain("is not a live reviewer in this tree");
      expect(delegated).toHaveLength(0);
    }).pipe(Effect.provide(layer));
  });

  it.effect(
    "adopts a completed role:null descendant thread into a reviewSlot and keeps reusing it across the slot",
    () => {
      resetPlanRuntimeForTests();
      resetRolesSnapshotForTests();
      resetLiveRolesForTests();
      const preUmcode = "thread:rp-pre-umcode";
      const waitingRev = "thread:rp-waiting";
      const depth2Rev = "thread:rp-depth2";
      const leadThread = "thread:rp-lead";
      const world = new Phase3World()
        .working(ROOT, { projectId: PROJECT_ID } as never)
        .idle(preUmcode, { projectId: PROJECT_ID } as never)
        .thread(waitingRev, { projectId: PROJECT_ID, status: "waiting" } as never)
        .idle(leadThread, { projectId: PROJECT_ID } as never)
        .idle(depth2Rev, { projectId: PROJECT_ID } as never)
        .task(ROOT, { id: "task-pre", childThreadId: preUmcode, status: "completed" })
        .task(ROOT, { id: "task-wait", childThreadId: waitingRev, status: "waiting" })
        .task(leadThread, { id: "task-d2", childThreadId: depth2Rev, status: "completed" });
      const { delegated, sent, layer } = handlerEnv(world);
      return Effect.gen(function* () {
        yield* enableMode;
        const store = yield* OrchStore;
        yield* member(preUmcode, ROOT, ROOT, {
          roleSlug: null,
          roleSource: null,
          taskId: "task-pre",
        });
        yield* store.markEnded(preUmcode, "2026-01-01T00:00:00.000Z");
        yield* member(waitingRev, ROOT, ROOT, {
          roleSlug: "spec-reviewer",
          roleSource: "orch_delegate",
          taskId: "task-wait",
        });
        yield* member(leadThread, ROOT, ROOT, {
          roleSlug: "lead",
          roleSource: "orch_delegate",
          taskId: "task-lead",
        });
        yield* member(depth2Rev, leadThread, ROOT, {
          depth: 2,
          roleSlug: null,
          roleSource: null,
          taskId: "task-d2",
        });
        const view = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Adopt Plan",
          nodes: [
            { nodeId: "rv-1", title: "Review 1", kind: "review", reviewSlot: "slot-a" },
            { nodeId: "rv-2", title: "Review 2", kind: "review", reviewSlot: "slot-a" },
            { nodeId: "rv-wait", title: "Review Wait", kind: "review" },
            { nodeId: "rv-d2", title: "Review Depth 2", kind: "review" },
          ],
        });
        const planId = view.plan!.planId;

        const adopted = yield* callDelegate({
          role: "reviewer",
          planNodeId: "rv-1",
          task: "Adopt and review 1.",
          reviewerThreadId: preUmcode,
        });
        expect(adopted.isFailure).toBe(false);
        expect(delegated).toEqual([]);
        expect(sent).toHaveLength(1);
        expect(sent[0]?.threadId).toBe(preUmcode);
        expect(adopted.result).toMatchObject({
          childThreadId: preUmcode,
          reused: { previousThreadId: preUmcode, round: 1 },
        });
        expect(yield* store.plans.getNode(planId, "rv-1")).toMatchObject({
          status: "running",
          threadId: preUmcode,
          reuseThreadId: preUmcode,
        });

        // Slot continuity automatically reuses the adopted role:null thread on rv-2.
        yield* store.plans.transitionNodeStatus(planId, "rv-1", {
          status: "done",
          doneVia: "report",
        });
        const continued = yield* callDelegate({
          role: "reviewer",
          planNodeId: "rv-2",
          task: "Continue on slot-a.",
        });
        expect(continued.isFailure).toBe(false);
        expect(delegated).toEqual([]);
        expect(sent).toHaveLength(2);
        expect(continued.result).toMatchObject({
          childThreadId: preUmcode,
          reused: { previousThreadId: preUmcode, round: 1 },
        });

        // Waiting reviewer thread, depth-2 descendant, and different-checkout reviewer are rejected before sending.
        const adoptedWait = yield* callDelegate({
          role: "reviewer",
          planNodeId: "rv-wait",
          task: "Review waiting.",
          reviewerThreadId: waitingRev,
        });
        expect(failureOf(adoptedWait)).toContain("still active (waiting)");

        const adoptedDepth2 = yield* callDelegate({
          role: "reviewer",
          planNodeId: "rv-d2",
          task: "Review depth-2.",
          reviewerThreadId: depth2Rev,
        });
        expect(failureOf(adoptedDepth2)).toContain("is not a live reviewer in this tree");

        const wrongCheckoutRev = "thread:rp-wrong-checkout";
        world
          .idle(wrongCheckoutRev, { projectId: PROJECT_ID, worktreePath: "/wt/other" } as never)
          .task(ROOT, {
            id: "task-wrong-co",
            childThreadId: wrongCheckoutRev,
            status: "completed",
          });
        yield* member(wrongCheckoutRev, ROOT, ROOT, {
          roleSlug: null,
          roleSource: null,
          taskId: "task-wrong-co",
        });
        const adoptedWrongCheckout = yield* callDelegate({
          role: "reviewer",
          planNodeId: "rv-d2",
          task: "Review wrong checkout.",
          reviewerThreadId: wrongCheckoutRev,
        });
        expect(failureOf(adoptedWrongCheckout)).toContain("different checkout");
        // No extra messages were sent for the three rejected adoptions.
        expect(sent).toHaveLength(2);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "still rejects root, non-reviewer roles, deleted threads, and cancelled threads for reviewerThreadId",
    () => {
      resetPlanRuntimeForTests();
      resetRolesSnapshotForTests();
      resetLiveRolesForTests();
      const implThread = "thread:rp-impl";
      const leadThread = "thread:rp-lead-reject";
      const deletedThread = "thread:rp-deleted";
      const cancelledThread = "thread:rp-cancelled";
      const otherRootThread = "thread:rp-other-root-child";
      const world = new Phase3World()
        .working(ROOT, { projectId: PROJECT_ID } as never)
        .idle(implThread, { projectId: PROJECT_ID } as never)
        .idle(leadThread, { projectId: PROJECT_ID } as never)
        .thread(deletedThread, {
          projectId: PROJECT_ID,
          deletedAt: "2026-01-01T00:00:00.000Z",
        } as never)
        .idle(cancelledThread, { projectId: PROJECT_ID } as never)
        .idle(otherRootThread, { projectId: PROJECT_ID } as never)
        .task(ROOT, { id: "task-cancelled", childThreadId: cancelledThread, status: "cancelled" });
      const { delegated, sent, layer } = handlerEnv(world);
      return Effect.gen(function* () {
        yield* enableMode;
        const store = yield* OrchStore;
        yield* store.putMode("thread:other-root", { enabled: true, source: "owner" }, null);
        yield* member(implThread, ROOT, ROOT, {
          roleSlug: "implementer",
          roleSource: "orch_delegate",
          taskId: "task-impl",
        });
        yield* member(leadThread, ROOT, ROOT, {
          roleSlug: "lead",
          roleSource: "orch_delegate",
          taskId: "task-lead",
        });
        yield* member(deletedThread, ROOT, ROOT, {
          roleSlug: null,
          roleSource: null,
          taskId: "task-del",
        });
        yield* member(cancelledThread, ROOT, ROOT, {
          roleSlug: null,
          roleSource: null,
          taskId: "task-cancelled",
        });
        yield* member(otherRootThread, "thread:other-root", "thread:other-root", {
          roleSlug: "reviewer",
          roleSource: "orch_delegate",
          taskId: "task-other",
        });
        yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Reject Plan",
          nodes: [{ nodeId: "rv", title: "Review", kind: "review" }],
        });

        for (const badId of [ROOT, implThread, leadThread, deletedThread, otherRootThread]) {
          const res = yield* callDelegate({
            role: "reviewer",
            planNodeId: "rv",
            task: "x",
            reviewerThreadId: badId,
          });
          expect(failureOf(res), badId).toContain("is not a live reviewer in this tree");
        }
        const cancelled = yield* callDelegate({
          role: "reviewer",
          planNodeId: "rv",
          task: "x",
          reviewerThreadId: cancelledThread,
        });
        expect(failureOf(cancelled)).toContain("was cancelled");
        expect(delegated).toHaveLength(0);
        expect(sent).toHaveLength(0);
      }).pipe(Effect.provide(layer));
    },
  );
});
