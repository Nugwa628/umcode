import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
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
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import { advertisedJsonSchema } from "../../mcp/advertisedJsonSchema.ts";
import { MAX_PROXY_SCHEMA_BYTES } from "../../mcp/McpToolExposure.ts";
import * as OrchestratorMcpService from "../../mcp/OrchestratorMcpService.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import { MEMBER_TASK_LIMIT } from "./instructions.ts";
import { memberCanDelegate } from "./agentPolicy.ts";
import { applyMode } from "./membership.ts";
import { putMember } from "./membershipCache.ts";
import { resetPlanRuntimeForTests } from "./plan.ts";
import { PlanToolkit, WORKER_ONLY_TEXT, planHandlersLayer } from "./planTool.ts";
import { runRawGit } from "./planVerify.ts";
import type { PlanToolInput, PlanToolResult, PlanView } from "./planWire.ts";
import { Phase3World, member } from "./phase3.testkit.ts";
import { OrchRolesToolkit, rolesHandlersLayer } from "./roles/mcp.ts";
import { resetLiveRolesForTests } from "./roles/cache.ts";
import { resetRolesSnapshotForTests, saveRole } from "./roles/store.ts";
import { approvePlanForTest } from "./planV9.testkit.ts";
import { OrchStore } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";

const ROOT = "thread:pt-root";
const LEAD = "thread:pt-lead";
const WORKER = "thread:pt-worker";
const SCRIPT_WORKER = "thread:pt-script";
const STRANGER = "thread:pt-stranger";
const CHILD = "thread:pt-child";
const PROJECT_ID = ProjectId.make("project:pt");

const scopeFor = (threadId: string, namespace = `ns:${threadId}`) =>
  Layer.succeed(McpInvocationContext.McpInvocationContext, {
    environmentId: EnvironmentId.make("environment:pt"),
    requestNamespace: namespace,
    thread: {
      threadId: ThreadId.make(threadId),
      providerSessionId: namespace,
      providerInstanceId: ProviderInstanceId.make("codex"),
    },
    client: undefined,
    capabilities: new Set(["orchestration"] as const),
    issuedAt: 1,
  });

const invokePlan = (threadId: string, params: PlanToolInput) =>
  Effect.gen(function* () {
    const toolkit = yield* PlanToolkit;
    const parts = yield* toolkit
      .handle("t3_orch_plan", params)
      .pipe(Stream.unwrap, Stream.runCollect);
    const last = parts.at(-1)!;
    return {
      isFailure: last.isFailure,
      result: last.result as PlanToolResult | OrchestratorMcpFailure,
    };
  }).pipe(Effect.provide(scopeFor(threadId)));

const setupTree = Effect.gen(function* () {
  const store = yield* OrchStore;
  const mode = yield* store.putMode(ROOT, { enabled: true, maxDepth: 2, source: "owner" }, 1);
  applyMode(mode);
  yield* member(LEAD, ROOT, ROOT, {
    depth: 1,
    kind: "subagent",
    taskId: "task-lead",
    roleSlug: "lead",
    roleSource: "orch_delegate",
  });
  yield* member(WORKER, LEAD, ROOT, { depth: 2, kind: "subagent", taskId: "task-worker" });
  yield* store.upsertMember({
    threadId: SCRIPT_WORKER,
    rootThreadId: ROOT,
    parentThreadId: ROOT,
    depth: 1,
    kind: "script_worker",
    childRunId: "run-pt-script",
    scriptRunId: "s-pt",
    callName: "worker",
    attempt: 0,
    source: "follower",
  });
  putMember(LEAD, {
    rootThreadId: ROOT,
    depth: 1,
    kind: "subagent",
    parentThreadId: ROOT,
    roleSlug: "lead",
  });
  putMember(WORKER, {
    rootThreadId: ROOT,
    depth: 2,
    kind: "subagent",
    parentThreadId: LEAD,
    roleSlug: null,
  });
  putMember(SCRIPT_WORKER, {
    rootThreadId: ROOT,
    depth: 1,
    kind: "script_worker",
    parentThreadId: ROOT,
    roleSlug: null,
  });
});

const vcsLayer = VcsProcess.layer.pipe(Layer.provide(NodeServices.layer));

const baseLayer = (world: Phase3World) =>
  McpToolAccess.HandlersLayer.layer(planHandlersLayer).pipe(
    Layer.provideMerge(
      Layer.mergeAll(world.layer, layerWithRoots([ROOT]), NodeServices.layer, vcsLayer),
    ),
  );

describe("t3_orch_plan MCP tool", () => {
  it.effect(
    "enforces the §3.6 access matrix across root, lead, worker, script_worker, and non-member",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World()
        .thread(ROOT)
        .thread(LEAD, {
          lineage: {
            rootThreadId: ThreadId.make(ROOT),
            parentThreadId: ThreadId.make(ROOT),
            relationshipToParent: "subagent",
          },
        } as never)
        .thread(WORKER, {
          lineage: {
            rootThreadId: ThreadId.make(ROOT),
            parentThreadId: ThreadId.make(LEAD),
            relationshipToParent: "subagent",
          },
        } as never)
        .thread(SCRIPT_WORKER, {
          workflowRun: { runId: "run-pt-script" },
          lineage: {
            rootThreadId: ThreadId.make(ROOT),
            parentThreadId: ThreadId.make(ROOT),
            relationshipToParent: null,
            workflowStep: true,
          },
        } as never)
        .thread(STRANGER);
      return Effect.gen(function* () {
        yield* setupTree;

        // Non-member refused on every read and write.
        const strangerRead = yield* invokePlan(STRANGER, { action: "plan_tree" });
        expect(strangerRead.isFailure).toBe(true);

        // Lead & worker cannot init plan.
        expect((yield* invokePlan(LEAD, { action: "plan_init", title: "X" })).isFailure).toBe(true);
        expect((yield* invokePlan(WORKER, { action: "plan_init", title: "X" })).isFailure).toBe(
          true,
        );

        // Root initializes plan.
        const init = yield* invokePlan(ROOT, {
          action: "plan_init",
          title: "Access Plan",
          nodes: [{ nodeId: "a", title: "Node A", kind: "review" }],
        });
        expect(init.isFailure).toBe(false);
        const planId = (init.result as PlanToolResult).planId!;

        // Non-delegating workers read the plan and add findings; everything else points at the parent.
        for (const actor of [WORKER, SCRIPT_WORKER]) {
          for (const action of ["plan_tree", "plan_full", "plan_ready"] as const) {
            const res = yield* invokePlan(actor, { action, planId });
            expect(res.isFailure, `${actor} ${action}: ${JSON.stringify(res.result)}`).toBe(false);
          }
          const brief = yield* invokePlan(actor, { action: "plan_brief", planId, nodeId: "a" });
          expect(brief.isFailure).toBe(false);
          const finding = yield* invokePlan(actor, {
            action: "finding_add",
            planId,
            nodeId: "a",
            source: "review",
            severity: "P2",
            summary: `Finding from ${actor}`,
          });
          expect(finding.isFailure, JSON.stringify(finding.result)).toBe(false);
          for (const action of [
            "plan_add_node",
            "plan_approve",
            "plan_reject",
            "plan_verify_lane",
          ] as const) {
            const refused = yield* invokePlan(actor, { action, planId });
            expect(refused.isFailure, `${actor} ${action}`).toBe(true);
            expect(JSON.stringify(refused.result)).toContain(WORKER_ONLY_TEXT);
          }
        }
        for (const actor of [ROOT, LEAD]) {
          for (const action of [
            "plan_tree",
            "plan_ready",
            "plan_validate",
            "plan_coverage",
            "plan_decisions",
          ] as const) {
            const res = yield* invokePlan(actor, { action, planId });
            expect(res.isFailure, `${actor} ${action}: ${JSON.stringify(res.result)}`).toBe(false);
          }
          const brief = yield* invokePlan(actor, { action: "plan_brief", planId, nodeId: "a" });
          expect(brief.isFailure).toBe(false);
        }

        for (const actor of [ROOT, LEAD, WORKER, SCRIPT_WORKER]) {
          const res = yield* invokePlan(actor, {
            action: "finding_add",
            planId,
            source: "review",
            severity: "P2",
            summary: `from ${actor}`,
            nodeId: "a",
          });
          expect(res.isFailure).toBe(false);
        }

        // Root-only mutations refused for lead and worker.
        const rootOnlyCalls: ReadonlyArray<PlanToolInput> = [
          { action: "plan_add_node", planId, nodeId: "b", title: "B", kind: "review" },
          { action: "plan_update_node", planId, nodeId: "a", title: "A2" },
          { action: "plan_remove_node", planId, nodeId: "a" },
          { action: "plan_policy", planId, policy: { rules: [], builtins: [] } },
          { action: "plan_verify_lane", planId, nodeId: "a" },
          {
            action: "finding_update",
            planId,
            findingId: "F1",
            status: "verified_closed",
            note: "done",
          },
        ];
        for (const actor of [LEAD, WORKER, SCRIPT_WORKER]) {
          for (const call of rootOnlyCalls) {
            expect((yield* invokePlan(actor, call)).isFailure).toBe(true);
          }
        }

        // decision_add: worker & script_worker refused; lead allowed without gates, refused with gates; root allowed with gates.
        expect(
          (yield* invokePlan(WORKER, { action: "decision_add", planId, question: "Worker asks?" }))
            .isFailure,
        ).toBe(true);
        expect(
          (yield* invokePlan(SCRIPT_WORKER, {
            action: "decision_add",
            planId,
            question: "Script asks?",
          })).isFailure,
        ).toBe(true);
        expect(
          (yield* invokePlan(LEAD, {
            action: "decision_add",
            planId,
            question: "Lead with gate?",
            gates: ["a"],
          })).isFailure,
        ).toBe(true);
        expect(
          (yield* invokePlan(LEAD, { action: "decision_add", planId, question: "Lead asks?" }))
            .isFailure,
        ).toBe(false);
        expect(
          (yield* invokePlan(ROOT, {
            action: "decision_add",
            planId,
            question: "Root gates a?",
            gates: ["a"],
          })).isFailure,
        ).toBe(false);
        const warned = yield* invokePlan(ROOT, {
          action: "decision_add",
          planId,
          question: "Root depends on a?",
          dependsOn: ["a"],
        });
        expect(warned.isFailure).toBe(false);
        expect((warned.result as PlanToolResult).warning).toContain("a (pending)");
      }).pipe(Effect.provide(baseLayer(world)));
    },
  );

  it.effect(
    "blocks every adversarial agent attempt to bypass anti-silent-deferral invariants",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().thread(ROOT).idle(CHILD);
      return Effect.gen(function* () {
        yield* setupTree;
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
        const init = yield* invokePlan(ROOT, {
          action: "plan_init",
          title: "Adversarial Plan",
          nodes: [
            { nodeId: "prep", title: "Prep", kind: "review" },
            { nodeId: "work", title: "Work", kind: "review", dependsOn: ["prep"] },
          ],
        });
        const planId = (init.result as PlanToolResult).planId!;

        const f1 = yield* invokePlan(ROOT, {
          action: "finding_add",
          planId,
          source: "audit",
          severity: "P0",
          summary: "critical",
          nodeId: "work",
        });
        const findingId = (f1.result as PlanToolResult).finding!.findingId;

        const dec = yield* invokePlan(ROOT, {
          action: "decision_add",
          planId,
          question: "Approve deferral?",
          linkedFindingIds: [findingId],
          dependsOn: ["prep"],
          gates: ["work"],
        });
        const decNodeId = (dec.result as PlanToolResult).node!.nodeId;

        // 1. Mark decision node done.
        expect(
          (yield* invokePlan(ROOT, {
            action: "plan_update_node",
            planId,
            nodeId: decNodeId,
            status: "done",
          })).isFailure,
        ).toBe(true);

        // 2. Modify pending decision prerequisites.
        expect(
          (yield* invokePlan(ROOT, {
            action: "plan_update_node",
            planId,
            nodeId: decNodeId,
            dependsOn: [],
          })).isFailure,
        ).toBe(true);

        // 3. Remove gate into unresolved decision.
        expect(
          (yield* invokePlan(ROOT, {
            action: "plan_update_node",
            planId,
            nodeId: "work",
            dependsOn: ["prep"],
          })).isFailure,
        ).toBe(true);

        // 4. Delete decision node or gated work node.
        expect(
          (yield* invokePlan(ROOT, { action: "plan_remove_node", planId, nodeId: decNodeId }))
            .isFailure,
        ).toBe(true);
        expect(
          (yield* invokePlan(ROOT, { action: "plan_remove_node", planId, nodeId: "work" }))
            .isFailure,
        ).toBe(true);

        // 5. Attach or move finding onto decision node.
        expect(
          (yield* invokePlan(ROOT, {
            action: "finding_add",
            planId,
            source: "audit",
            severity: "P1",
            summary: "bad",
            nodeId: decNodeId,
          })).isFailure,
        ).toBe(true);
        expect(
          (yield* invokePlan(ROOT, {
            action: "finding_update",
            planId,
            findingId,
            nodeId: decNodeId,
          })).isFailure,
        ).toBe(true);

        // 6. Set finding to owner_deferred via MCP.
        expect(
          (yield* invokePlan(ROOT, {
            action: "finding_update",
            planId,
            findingId,
            status: "owner_deferred",
          })).isFailure,
        ).toBe(true);

        // 7. Re-add existing finding-bearing node via plan_add_node (REPLACE-shaped).
        expect(
          (yield* invokePlan(ROOT, {
            action: "plan_add_node",
            planId,
            nodeId: "work",
            title: "Replaced",
            kind: "review",
          })).isFailure,
        ).toBe(true);

        // 8. running -> blocked refused while bound thread is actively working.
        world.working(CHILD);
        yield* invokePlan(ROOT, {
          action: "plan_update_node",
          planId,
          nodeId: "prep",
          status: "running",
          threadId: CHILD,
        });
        expect(
          (yield* invokePlan(ROOT, {
            action: "plan_update_node",
            planId,
            nodeId: "prep",
            status: "blocked",
            notes: "nope",
          })).isFailure,
        ).toBe(true);

        // 9. Replace plan while holds exist refused.
        expect(
          (yield* invokePlan(ROOT, { action: "plan_init", title: "Wipe", replace: true }))
            .isFailure,
        ).toBe(true);

        // Verify state remained completely intact.
        const decisions = yield* invokePlan(ROOT, { action: "plan_decisions", planId });
        const decList = (decisions.result as PlanToolResult).decisions!;
        expect(decList).toHaveLength(1);
        expect(decList[0]!.status).toBe("pending");
        expect(decList[0]!.prerequisites.map((p) => p.nodeId)).toEqual(["prep"]);

        const coverage = yield* invokePlan(ROOT, { action: "plan_coverage", planId });
        const findList = (coverage.result as PlanToolResult).findings!;
        expect(findList.every((f) => f.status !== "owner_deferred")).toBe(true);
      }).pipe(Effect.provide(baseLayer(world)));
    },
  );

  it.effect(
    "enforces module-private OwnerProof boundary across plan.ts, planHttp.ts, and MCP tool modules",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = path.dirname(new URL(import.meta.url).pathname);
        const planSrc = yield* fs.readFileString(path.join(dir, "plan.ts"));
        const planHttpSrc = yield* fs.readFileString(path.join(dir, "planHttp.ts"));
        const planToolSrc = yield* fs.readFileString(path.join(dir, "planTool.ts"));
        const rolesMcpSrc = yield* fs.readFileString(path.join(dir, "roles", "mcp.ts"));
        const mcpSrc = yield* fs.readFileString(path.join(dir, "mcp.ts"));

        for (const forbidden of ["OwnerProof", "mintOwnerProof", "ownerPlanOps", "planHttp"]) {
          expect(planSrc).not.toContain(forbidden);
          expect(planToolSrc).not.toContain(forbidden);
          expect(rolesMcpSrc).not.toContain(forbidden);
          expect(mcpSrc).not.toContain(forbidden);
        }
        expect(planHttpSrc).not.toMatch(
          /export\s+[\w\s{,]*(OwnerProof|mintOwnerProof|ownerPlanOps)/,
        );
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "integrates t3_orch_delegate planNodeId with server-owned key, brief prepend, replay, isolation, and rollback",
    () => {
      resetPlanRuntimeForTests();
      resetRolesSnapshotForTests();
      resetLiveRolesForTests();
      const world = new Phase3World()
        .thread(ROOT)
        .thread(LEAD, {
          lineage: {
            rootThreadId: ThreadId.make(ROOT),
            parentThreadId: ThreadId.make(ROOT),
            relationshipToParent: "subagent",
          },
        } as never)
        .idle(CHILD);

      return Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = yield* fs.makeTempDirectoryScoped({ prefix: "fork-pt-git-" });
        yield* runRawGit({
          operation: "init",
          cwd: dir,
          args: ["init", "-b", "main"],
          maxOutputBytes: 65536,
        });
        yield* runRawGit({
          operation: "email",
          cwd: dir,
          args: ["config", "user.email", "t@e.com"],
          maxOutputBytes: 65536,
        });
        yield* runRawGit({
          operation: "name",
          cwd: dir,
          args: ["config", "user.name", "T"],
          maxOutputBytes: 65536,
        });
        yield* fs.writeFileString(path.join(dir, "a.ts"), "export const a = 1;\n");
        yield* runRawGit({
          operation: "add",
          cwd: dir,
          args: ["add", "a.ts"],
          maxOutputBytes: 65536,
        });
        yield* runRawGit({
          operation: "commit",
          cwd: dir,
          args: ["commit", "-m", "init"],
          maxOutputBytes: 65536,
        });
        world.thread(ROOT, { projectId: PROJECT_ID, worktreePath: dir } as never);

        const delegatedCalls: Array<{
          readonly namespace: string;
          readonly clientRequestId: string | undefined;
          readonly isolation: string | undefined;
          readonly task: string;
        }> = [];
        let blockNext: Deferred.Deferred<void> | null = null;
        let startedNext: Deferred.Deferred<void> | null = null;

        const fakeMcp = Layer.mock(OrchestratorMcpService.OrchestratorMcpService)({
          delegateTask: (scope, input) =>
            Effect.gen(function* () {
              delegatedCalls.push({
                namespace: scope.requestNamespace,
                clientRequestId: input.clientRequestId,
                isolation: input.isolation,
                task: input.task,
              });
              if (startedNext !== null) yield* Deferred.succeed(startedNext, undefined);
              if (blockNext !== null) yield* Deferred.await(blockNext);
              return {
                taskId: NodeId.make("node:delegated-1"),
                childThreadId: ThreadId.make(CHILD),
                childRunId: null,
                childNodeId: NodeId.make("node:child-root-1"),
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
              } as never;
            }),
        });

        const threadsWithReceipt = Layer.mock(ThreadManagementService.ThreadManagementService)({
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
          getThreadRecords: () => Effect.succeed({ thread: {}, subagents: [], runs: [] } as never),
          listAppOwnedChildThreadIds: () => Effect.succeed([]),
        });

        const fullLayer = Layer.mergeAll(
          McpToolAccess.HandlersLayer.layer(planHandlersLayer),
          McpToolAccess.HandlersLayer.layer(rolesHandlersLayer),
        ).pipe(
          Layer.provideMerge(
            Layer.mergeAll(
              threadsWithReceipt,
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
                getById: () => Effect.succeedSome({ id: PROJECT_ID, workspaceRoot: dir } as never),
              }),
            ),
          ),
        );

        yield* Effect.gen(function* () {
          yield* setupTree;
          yield* saveRole("reviewer", { chain: [], expectedRevision: 1 });
          const init = yield* invokePlan(ROOT, {
            action: "plan_init",
            title: "Delegate Plan",
            nodes: [
              { nodeId: "lane-a", title: "Lane A", kind: "lane", ownedFiles: ["a.ts"] },
              {
                nodeId: "lane-b",
                title: "Lane B",
                kind: "lane",
                dependsOn: ["lane-a"],
                ownedFiles: ["b.ts"],
              },
              { nodeId: "rev-1", title: "Review 1", kind: "review" },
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
          const planId = (init.result as PlanToolResult).planId!;

          const callDelegate = (threadId: string, params: Record<string, unknown>, ns?: string) =>
            Effect.gen(function* () {
              const toolkit = yield* OrchRolesToolkit;
              const parts = yield* toolkit
                .handle("t3_orch_delegate", params as never)
                .pipe(Stream.unwrap, Stream.runCollect);
              return parts.at(-1)!;
            }).pipe(Effect.provide(scopeFor(threadId, ns)));

          const unapproved = yield* callDelegate(ROOT, {
            role: "reviewer",
            planNodeId: "lane-a",
            task: "Implement A",
          });
          expect(unapproved.isFailure).toBe(true);
          expect(String((unapproved.result as OrchestratorMcpFailure).message)).toContain(
            `Plan ${planId} is not approved.`,
          );
          yield* approvePlanForTest(ROOT, planId);

          // Fileless lane without allowEmpty is still refused; fileless seam, build, and allowEmpty lane succeed and complete via report.
          const refusedLane = yield* callDelegate(ROOT, {
            role: "reviewer",
            planNodeId: "lane-empty",
            task: "Do work",
          });
          expect(refusedLane.isFailure).toBe(true);
          expect(String((refusedLane.result as OrchestratorMcpFailure).message)).toContain(
            "cannot be delegated via planNodeId without ownedFiles or allowEmpty: true",
          );
          for (const delegatableId of ["seam-empty", "build-empty", "lane-allow-empty"] as const) {
            const launchedEmpty = yield* callDelegate(ROOT, {
              role: "reviewer",
              planNodeId: delegatableId,
              task: `Run ${delegatableId}`,
            });
            expect(launchedEmpty.isFailure, delegatableId).toBe(false);
            const completed = yield* invokePlan(ROOT, {
              action: "plan_update_node",
              planId,
              nodeId: delegatableId,
              status: "done",
              notes: "completed via report",
            });
            expect(completed.isFailure, delegatableId).toBe(false);
            expect((completed.result as PlanToolResult).node?.doneVia).toBe("report");
          }
          delegatedCalls.length = 0;

          // Stale expectedRevision fails with stale BEFORE state checks (even on not-ready lane-b).
          const staleNotReady = yield* callDelegate(ROOT, {
            role: "reviewer",
            planNodeId: "lane-b",
            expectedRevision: 99,
            task: "Implement B",
          });
          expect(staleNotReady.isFailure).toBe(true);
          expect(String((staleNotReady.result as OrchestratorMcpFailure).message)).toContain(
            "stale:",
          );

          // Explicit isolation: "shared" refused on file-owning node.
          const shared = yield* callDelegate(ROOT, {
            role: "reviewer",
            planNodeId: "lane-a",
            isolation: "shared",
            task: "Implement A",
          });
          expect(shared.isFailure).toBe(true);

          // Lead refused for planNodeId.
          const byLead = yield* callDelegate(LEAD, {
            role: "reviewer",
            planNodeId: "lane-a",
            task: "Implement A",
          });
          expect(byLead.isFailure).toBe(true);

          // Not-ready node refused.
          const notReady = yield* callDelegate(ROOT, {
            role: "reviewer",
            planNodeId: "lane-b",
            task: "Implement B",
          });
          expect(notReady.isFailure).toBe(true);

          // Task + brief over MEMBER_TASK_LIMIT rolls back claim to pending!
          const store = yield* OrchStore;
          yield* store.putRoleGuideline(null, "*", "PLAN-RULE", 1);
          const oversize = yield* callDelegate(ROOT, {
            role: "reviewer",
            planNodeId: "rev-1",
            task: "x".repeat(MEMBER_TASK_LIMIT - 10),
          });
          expect(oversize.isFailure).toBe(true);
          expect((yield* store.plans.getNode(planId, "rev-1"))?.status).toBe("pending");

          // Ready fileless review node succeeds when expectedRevision matches.
          const revRow = (yield* store.plans.getNode(planId, "rev-1"))!;
          const revLaunched = yield* callDelegate(ROOT, {
            role: "reviewer",
            planNodeId: "rev-1",
            expectedRevision: revRow.revision,
            task: "Review everything",
          });
          expect(revLaunched.isFailure).toBe(false);

          // Stale expectedRevision beats running and done state checks.
          const staleRunning = yield* callDelegate(ROOT, {
            role: "reviewer",
            planNodeId: "rev-1",
            expectedRevision: revRow.revision,
            task: "Review again",
          });
          expect(staleRunning.isFailure).toBe(true);
          expect(String((staleRunning.result as OrchestratorMcpFailure).message)).toContain(
            "stale:",
          );
          yield* invokePlan(ROOT, {
            action: "plan_update_node",
            planId,
            nodeId: "rev-1",
            status: "done",
          });
          const staleDone = yield* callDelegate(ROOT, {
            role: "reviewer",
            planNodeId: "rev-1",
            expectedRevision: revRow.revision,
            task: "Review done",
          });
          expect(staleDone.isFailure).toBe(true);
          expect(String((staleDone.result as OrchestratorMcpFailure).message)).toContain("stale:");

          // Concurrent replay while in flight -> "still in flight".
          const laneARow = (yield* store.plans.getNode(planId, "lane-a"))!;
          startedNext = yield* Deferred.make<void>();
          blockNext = yield* Deferred.make<void>();
          const firstFiber = yield* callDelegate(
            ROOT,
            {
              role: "reviewer",
              planNodeId: "lane-a",
              expectedRevision: laneARow.revision,
              task: "Implement A",
              clientRequestId: "caller-alias-1",
            },
            "ephemeral-session-1",
          ).pipe(Effect.forkChild({ startImmediately: true }));
          const race = yield* Effect.raceFirst(
            Deferred.await(startedNext).pipe(Effect.as({ kind: "started" as const })),
            Fiber.join(firstFiber).pipe(Effect.map((part) => ({ kind: "ended" as const, part }))),
          );
          expect(race, JSON.stringify(race)).toEqual({ kind: "started" });

          const concurrentReplay = yield* callDelegate(
            ROOT,
            {
              role: "reviewer",
              planNodeId: "lane-a",
              task: "Implement A",
              clientRequestId: "caller-alias-1",
            },
            "ephemeral-session-2",
          );
          expect(concurrentReplay.isFailure).toBe(true);
          expect(String((concurrentReplay.result as OrchestratorMcpFailure).message)).toContain(
            "still in flight",
          );

          yield* Deferred.succeed(blockNext, undefined);
          const firstDone = yield* Fiber.join(firstFiber);
          expect(firstDone.isFailure).toBe(false);
          const laneACall = delegatedCalls.at(-1)!;
          expect(laneACall.namespace).toBe(`fork-plan:${planId}:lane-a`);
          expect(laneACall.isolation).toBe("worktree");
          expect(laneACall.clientRequestId).toMatch(new RegExp(`^plan:${planId}:lane-a:la_`));
          expect(laneACall.task).toContain("## Plan Scope: lane-a (Lane A)");
          expect(laneACall.task).toContain("Implement A");
          const at = (text: string) => laneACall.task.indexOf(text);
          expect(at('<role_guidelines role="reviewer"')).toBe(0);
          expect(at("PLAN-RULE")).toBeGreaterThan(0);
          expect(at("## Plan Scope: lane-a")).toBeGreaterThan(at("</role_guidelines>"));
          expect(at("Implement A")).toBeGreaterThan(at("## Plan Scope: lane-a"));
          expect(at("[Umcode orchestration: you are depth")).toBeGreaterThan(at("Implement A"));

          const nodeRow = (yield* store.plans.getNode(planId, "lane-a"))!;
          expect(nodeRow.clientRequestAlias).toBe("caller-alias-1");
          expect(nodeRow.threadId).toBe(CHILD);
        }).pipe(Effect.provide(fullLayer));
      }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, vcsLayer)));
    },
  );
});

describe("t3_orch_plan direct completion and review slots", () => {
  const failureMessage = (out: { isFailure: boolean; result: unknown }) => {
    expect(out.isFailure).toBe(true);
    return (out.result as OrchestratorMcpFailure).message;
  };

  it.effect("starts from done nodes, completes directly and manages reviewSlot", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().thread(ROOT);
    return Effect.gen(function* () {
      yield* setupTree;
      const init = yield* invokePlan(ROOT, {
        action: "plan_init",
        title: "Direct",
        nodes: [
          { nodeId: "a", title: "A", kind: "build", status: "done" },
          { nodeId: "rv", title: "R", kind: "review", dependsOn: ["a"], reviewSlot: "rev-a" },
          { nodeId: "b", title: "B", kind: "build" },
        ],
      });
      expect(init.isFailure).toBe(false);
      const view = (init.result as { readonly view: PlanView }).view;
      expect(view.nodes.find((n) => n.nodeId === "a")).toMatchObject({
        status: "done",
        doneVia: "direct",
      });
      expect(view.nodes.find((n) => n.nodeId === "rv")?.reviewSlot).toBe("rev-a");

      const done = yield* invokePlan(ROOT, {
        action: "plan_update_node",
        nodeId: "b",
        status: "done",
        notes: "finished by hand",
      });
      expect(done.isFailure).toBe(false);
      expect((done.result as { readonly node: { readonly doneVia: string } }).node.doneVia).toBe(
        "direct",
      );

      const noGit = yield* invokePlan(ROOT, {
        action: "plan_update_node",
        nodeId: "rv",
        status: "done",
        attestedSha: "a".repeat(40),
      });
      expect(failureMessage(noGit)).toContain("workspace_invalid");

      const cleared = yield* invokePlan(ROOT, {
        action: "plan_update_node",
        nodeId: "rv",
        reviewSlot: null,
      });
      expect(cleared.isFailure).toBe(false);
      expect(
        (cleared.result as { readonly node: { readonly reviewSlot: string | null } }).node
          .reviewSlot,
      ).toBeNull();

      const added = yield* invokePlan(ROOT, {
        action: "plan_add_node",
        nodeId: "rv2",
        title: "R2",
        kind: "review",
        reviewSlot: "rev-a",
      });
      expect(added.isFailure).toBe(false);
      expect(
        failureMessage(
          yield* invokePlan(ROOT, {
            action: "plan_add_node",
            nodeId: "rv3",
            title: "R3",
            kind: "review",
            attestedSha: "a".repeat(40),
          }),
        ),
      ).toContain("does not take attestedSha");
      expect(
        failureMessage(
          yield* invokePlan(ROOT, {
            action: "plan_add_node",
            nodeId: "rv4",
            title: "R4",
            kind: "review",
            reviewSlot: null,
          }),
        ),
      ).toContain("reviewSlot cannot be null");
      expect(
        failureMessage(
          yield* invokePlan(ROOT, {
            action: "plan_add_node",
            nodeId: "x",
            title: "X",
            kind: "build",
            reviewSlot: "rev-a",
          }),
        ),
      ).toContain("only valid on review nodes");
    }).pipe(Effect.provide(baseLayer(world)));
  });
});

describe("t3_orch_plan decision_add depth gate", () => {
  it.effect(
    "allows the root and depth-1 leads and refuses depth 2 even when depth 3 is allowed",
    () => {
      resetPlanRuntimeForTests();
      const lineage = (parent: string) =>
        ({
          lineage: {
            rootThreadId: ThreadId.make(ROOT),
            parentThreadId: ThreadId.make(parent),
            relationshipToParent: "subagent",
          },
        }) as never;
      const world = new Phase3World()
        .thread(ROOT)
        .thread(LEAD, lineage(ROOT))
        .thread(WORKER, lineage(LEAD));
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* setupTree;
        applyMode(yield* store.putMode(ROOT, { enabled: true, maxDepth: 3, source: "owner" }, 2));
        const init = yield* invokePlan(ROOT, {
          action: "plan_init",
          title: "Depth Plan",
          nodes: [{ nodeId: "a", title: "Node A", kind: "review" }],
        });
        const planId = (init.result as PlanToolResult).planId!;
        const refused = yield* invokePlan(WORKER, {
          action: "decision_add",
          planId,
          question: "Worker asks?",
        });
        expect(refused.isFailure).toBe(true);
        expect(JSON.stringify(refused.result)).toContain(WORKER_ONLY_TEXT);
        expect(
          (yield* invokePlan(LEAD, { action: "decision_add", planId, question: "Lead asks?" }))
            .isFailure,
        ).toBe(false);
        expect(
          (yield* invokePlan(ROOT, { action: "decision_add", planId, question: "Root asks?" }))
            .isFailure,
        ).toBe(false);
      }).pipe(Effect.provide(baseLayer(world)));
    },
  );
});

describe("t3_orch_plan decision_add live gate", () => {
  const D1_WORKER = "thread:pt-d1-worker";
  const LEAD_N = "thread:pt-lead-n";
  const PLAIN = "thread:pt-plain";
  const lineage = (parent: string) =>
    ({
      lineage: {
        rootThreadId: ThreadId.make(ROOT),
        parentThreadId: ThreadId.make(parent),
        relationshipToParent: "subagent",
      },
    }) as never;
  const buildWorld = () => {
    resetPlanRuntimeForTests();
    return new Phase3World()
      .thread(ROOT)
      .thread(LEAD, lineage(ROOT))
      .thread(WORKER, lineage(LEAD))
      .thread(D1_WORKER, lineage(ROOT))
      .thread(LEAD_N, lineage(LEAD))
      .thread(PLAIN, lineage(ROOT));
  };
  const setupMembers = Effect.gen(function* () {
    yield* setupTree;
    yield* member(D1_WORKER, ROOT, ROOT, {
      depth: 1,
      kind: "subagent",
      taskId: "task-d1",
      roleSlug: "implementer",
      roleSource: "orch_delegate",
    });
    yield* member(LEAD_N, LEAD, ROOT, {
      depth: 2,
      kind: "subagent",
      taskId: "task-lead-n",
      roleSlug: "lead",
      roleSource: "orch_delegate",
    });
    yield* member(PLAIN, ROOT, ROOT, { depth: 1, kind: "subagent", taskId: "task-plain" });
    const cached = (threadId: string, depth: number, parent: string, roleSlug: string | null) =>
      putMember(threadId, {
        rootThreadId: ROOT,
        depth,
        kind: "subagent",
        parentThreadId: parent,
        roleSlug,
      });
    cached(D1_WORKER, 1, ROOT, "implementer");
    cached(LEAD_N, 2, LEAD, "lead");
    cached(PLAIN, 1, ROOT, null);
  });
  const initPlan = Effect.gen(function* () {
    const init = yield* invokePlan(ROOT, {
      action: "plan_init",
      title: "Gate Plan",
      nodes: [{ nodeId: "a", title: "Node A", kind: "review" }],
    });
    return (init.result as PlanToolResult).planId!;
  });
  const ask = (threadId: string, planId: string) =>
    invokePlan(threadId, { action: "decision_add", planId, question: "Ask?" });

  it.effect(
    "refuses a depth-1 worker and a depth-2 lead and allows the root and a depth-1 lead",
    () => {
      const world = buildWorld();
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* setupMembers;
        applyMode(yield* store.putMode(ROOT, { enabled: true, maxDepth: 3, source: "owner" }, 2));
        const planId = yield* initPlan;
        for (const refused of [D1_WORKER, LEAD_N, WORKER]) {
          const result = yield* ask(refused, planId);
          expect(result.isFailure, refused).toBe(true);
          expect(JSON.stringify(result.result)).toContain(
            refused === LEAD_N ? "Only the orchestration root" : WORKER_ONLY_TEXT,
          );
        }
        expect((yield* ask(LEAD, planId)).isFailure).toBe(false);
        expect((yield* ask(ROOT, planId)).isFailure).toBe(false);
      }).pipe(Effect.provide(baseLayer(world)));
    },
  );

  it.effect("refuses a role-less caller the cache still lets delegate (over-grant)", () => {
    const world = buildWorld();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* setupMembers;
      const live = yield* store.putMode(
        ROOT,
        { enabled: true, maxDepth: 3, unassignedCanDelegate: false, source: "owner" },
        2,
      );
      applyMode({ ...live, unassignedCanDelegate: true });
      expect(
        memberCanDelegate({ rootThreadId: ROOT, kind: "subagent", depth: 1, roleSlug: null }),
      ).toBe(true);
      const planId = yield* initPlan;
      const result = yield* ask(PLAIN, planId);
      expect(result.isFailure).toBe(true);
      expect(JSON.stringify(result.result)).toContain(WORKER_ONLY_TEXT);
    }).pipe(Effect.provide(baseLayer(world)));
  });

  it.effect(
    "refuses a lead whose role row is gone from the store though the snapshot keeps it",
    () => {
      const world = buildWorld();
      return Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* setupMembers;
        applyMode(yield* store.putMode(ROOT, { enabled: true, maxDepth: 3, source: "owner" }, 2));
        const planId = yield* initPlan;
        expect(
          memberCanDelegate({ rootThreadId: ROOT, kind: "subagent", depth: 1, roleSlug: "lead" }),
        ).toBe(true);
        const withoutRoles = { ...store, listRoles: () => Effect.succeed([]) } as typeof store;
        const result = yield* ask(LEAD, planId).pipe(
          Effect.provideService(OrchStore, withoutRoles),
        );
        expect(result.isFailure).toBe(true);
        expect(JSON.stringify(result.result)).toContain(WORKER_ONLY_TEXT);
      }).pipe(Effect.provide(baseLayer(world)));
    },
  );

  it.effect("allows a depth-1 lead the cache would deny at the handler (under-grant)", () => {
    const world = buildWorld();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* setupMembers;
      const live = yield* store.putMode(ROOT, { enabled: true, maxDepth: 3, source: "owner" }, 2);
      applyMode({ ...live, maxDepth: 1 });
      expect(
        memberCanDelegate({ rootThreadId: ROOT, kind: "subagent", depth: 1, roleSlug: "lead" }),
      ).toBe(false);
      const planId = yield* initPlan;
      expect((yield* ask(LEAD, planId)).isFailure).toBe(false);
    }).pipe(Effect.provide(baseLayer(world)));
  });

  it.effect("refuses with the mode-off text when the mode goes off after requireMember", () => {
    const world = buildWorld();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* setupMembers;
      applyMode(yield* store.putMode(ROOT, { enabled: true, maxDepth: 3, source: "owner" }, 2));
      const planId = yield* initPlan;
      let reads = 0;
      const flipping = {
        ...store,
        getMode: (threadId: string) =>
          store.getMode(threadId).pipe(
            Effect.map((row) => {
              reads += 1;
              return row === null || reads === 1 ? row : { ...row, enabled: false };
            }),
          ),
      } as typeof store;
      const result = yield* ask(ROOT, planId).pipe(Effect.provideService(OrchStore, flipping));
      expect(reads).toBeGreaterThan(1);
      expect(result.isFailure).toBe(true);
      expect(JSON.stringify(result.result)).toContain(
        "t3_orch_plan works only in Umcode Orchestration Mode threads",
      );
    }).pipe(Effect.provide(baseLayer(world)));
  });
});

describe("t3_orch_plan shared workspace", () => {
  const gitLayer = GitVcsDriver.layer.pipe(
    Layer.provideMerge(VcsProcess.layer),
    Layer.provideMerge(
      ServerConfig.layerTest(process.cwd(), { prefix: "t3-plan-tool-shared-" }).pipe(
        Layer.provide(NodeServices.layer),
      ),
    ),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );
  const git = (cwd: string, args: ReadonlyArray<string>) =>
    runRawGit({ operation: "planTool.test.git", cwd, args, maxOutputBytes: 1024 * 1024 }).pipe(
      Effect.tap((res) =>
        res.exitCode === 0 ? Effect.void : Effect.die(`git ${args.join(" ")}: ${res.stderr}`),
      ),
    );

  it.effect("accepts workspace and ambientFiles on plan_init only", () => {
    resetPlanRuntimeForTests();
    const world = new Phase3World().thread(ROOT);
    return Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const dir = yield* fs.realPath(yield* fs.makeTempDirectoryScoped({ prefix: "pt-shared-" }));
      yield* git(dir, ["init", "-b", "main"]);
      yield* git(dir, [
        "-c",
        "user.name=T",
        "-c",
        "user.email=t@e.x",
        "commit",
        "--allow-empty",
        "-m",
        "seed",
      ]);
      world.thread(ROOT, { projectId: PROJECT_ID, worktreePath: dir } as never);
      yield* Effect.gen(function* () {
        yield* setupTree;
        const init = yield* invokePlan(ROOT, {
          action: "plan_init",
          title: "Shared",
          nodes: [{ nodeId: "a", title: "A", kind: "lane", ownedFiles: ["src/a/**"] }],
          workspace: { mode: "shared", path: dir },
          ambientFiles: ["docs/**"],
        });
        expect(init.isFailure, JSON.stringify(init.result)).toBe(false);
        const view = (init.result as { readonly view: PlanView }).view;
        expect(view.plan?.workspace).toEqual({ mode: "shared", path: dir });
        expect(view.plan?.ambientFiles).toEqual(["docs/**"]);
        const planId = (init.result as PlanToolResult).planId!;

        for (const extra of [
          { workspace: { mode: "shared" as const, path: dir } },
          { ambientFiles: ["docs/**"] },
        ]) {
          const refused = yield* invokePlan(ROOT, {
            action: "plan_update_node",
            planId,
            nodeId: "a",
            title: "A2",
            ...extra,
          });
          expect(refused.isFailure).toBe(true);
          expect(JSON.stringify(refused.result)).toContain("set only by plan_init");
        }

        const outside = yield* invokePlan(ROOT, {
          action: "plan_init",
          title: "Elsewhere",
          replace: true,
          workspace: { mode: "shared", path: "/tmp" },
        });
        expect(outside.isFailure).toBe(true);
        expect(JSON.stringify(outside.result)).toContain("workspace_invalid");
      }).pipe(
        Effect.provide(
          McpToolAccess.HandlersLayer.layer(planHandlersLayer).pipe(
            Layer.provideMerge(
              Layer.mergeAll(
                world.layer,
                layerWithRoots([ROOT]),
                gitLayer,
                Layer.mock(ProjectService.ProjectService)({
                  getById: () =>
                    Effect.succeedSome({ id: PROJECT_ID, workspaceRoot: dir } as never),
                }),
              ),
            ),
          ),
        ),
      );
    }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, vcsLayer)));
  });
});

describe("t3_orch_plan edited spec-reviewer", () => {
  const REVIEWER = "thread:pt-edited-reviewer";
  it.effect("keeps a spec-reviewer on the reviewer actions even when its role may delegate", () => {
    resetPlanRuntimeForTests();
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    const world = new Phase3World().thread(ROOT).thread(REVIEWER, {
      lineage: {
        rootThreadId: ThreadId.make(ROOT),
        parentThreadId: ThreadId.make(ROOT),
        relationshipToParent: "subagent",
      },
    } as never);
    return Effect.gen(function* () {
      yield* setupTree;
      yield* member(REVIEWER, ROOT, ROOT, {
        depth: 1,
        kind: "subagent",
        taskId: "task-edited-reviewer",
        roleSlug: "spec-reviewer",
        roleSource: "orch_delegate",
      });
      putMember(REVIEWER, {
        rootThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        parentThreadId: ROOT,
        roleSlug: "spec-reviewer",
      });
      yield* saveRole("spec-reviewer", { chain: [], canDelegate: true, expectedRevision: 1 });
      const init = yield* invokePlan(ROOT, {
        action: "plan_init",
        title: "Reviewer Plan",
        nodes: [{ nodeId: "a", title: "Node A", kind: "review" }],
      });
      const planId = (init.result as PlanToolResult).planId!;
      expect((yield* invokePlan(REVIEWER, { action: "plan_full", planId })).isFailure).toBe(false);
      for (const params of [
        { action: "plan_add_node", planId, nodeId: "b", title: "B", kind: "review" },
        { action: "decision_add", planId, question: "Ask?" },
        { action: "finding_add", planId, severity: "P1", summary: "Bad" },
      ] as const) {
        const refused = yield* invokePlan(REVIEWER, params as never);
        expect(refused.isFailure, params.action).toBe(true);
        expect(JSON.stringify(refused.result), params.action).toContain(
          "As a spec-reviewer you can read the plan",
        );
      }
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          resetRolesSnapshotForTests();
          resetLiveRolesForTests();
        }),
      ),
      Effect.provide(baseLayer(world)),
    );
  });

  it.effect(
    "rejects kind decision at the MCP input schema boundary for plan_init and plan_add_node",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().thread(ROOT);
      return Effect.gen(function* () {
        yield* setupTree;
        const decodeParams = Schema.decodeUnknownExit(
          PlanToolkit.tools.t3_orch_plan.parametersSchema,
        );
        expect(
          decodeParams({
            action: "plan_init",
            title: "Bad Plan",
            nodes: [{ nodeId: "d1", title: "D1", kind: "decision" }],
          })._tag,
        ).toBe("Failure");

        const initRuntime = yield* invokePlan(ROOT, {
          action: "plan_init",
          title: "Bad Plan",
          nodes: [{ nodeId: "d1", title: "D1", kind: "decision" as never }],
        });
        expect(initRuntime.isFailure).toBe(true);
        expect(String((initRuntime.result as OrchestratorMcpFailure).message)).toContain(
          'Expected "seam" | "lane" | "build" | "review"',
        );

        const valid = yield* invokePlan(ROOT, {
          action: "plan_init",
          title: "Good Plan",
          nodes: [{ nodeId: "a", title: "A", kind: "build" }],
        });
        expect(valid.isFailure).toBe(false);
        const planId = (valid.result as PlanToolResult).planId!;

        expect(
          decodeParams({
            action: "plan_add_node",
            planId,
            nodeId: "d1",
            title: "D1",
            kind: "decision",
          })._tag,
        ).toBe("Failure");

        const addRuntime = yield* invokePlan(ROOT, {
          action: "plan_add_node",
          planId,
          nodeId: "d1",
          title: "D1",
          kind: "decision" as never,
        });
        expect(addRuntime.isFailure).toBe(true);
        expect(String((addRuntime.result as OrchestratorMcpFailure).message)).toContain(
          'Expected "seam" | "lane" | "build" | "review"',
        );
      }).pipe(Effect.provide(baseLayer(world)));
    },
  );

  it.effect(
    "wires decision context/supersedesDecisionId and node spec across plan_init, plan_add_node, plan_update_node, plan_full, and plan_brief",
    () => {
      resetPlanRuntimeForTests();
      const world = new Phase3World().thread(ROOT);
      return Effect.gen(function* () {
        yield* setupTree;
        const init = yield* invokePlan(ROOT, {
          action: "plan_init",
          title: "Spec And Follow-up Plan",
          nodes: [
            {
              nodeId: "a",
              title: "Node A",
              kind: "build",
              spec: "  Initial spec for A  ",
              notes: "draft pre-launch note",
            },
          ],
        });
        expect(init.isFailure).toBe(false);
        const planId = (init.result as PlanToolResult).planId!;
        expect("spec" in (init.result as PlanToolResult).view!.nodes[0]!).toBe(false);

        const added = yield* invokePlan(ROOT, {
          action: "plan_add_node",
          planId,
          nodeId: "b",
          title: "Node B",
          kind: "build",
          spec: "Spec for B",
        });
        expect(added.isFailure).toBe(false);
        expect("spec" in (added.result as PlanToolResult).node!).toBe(false);

        const updated = yield* invokePlan(ROOT, {
          action: "plan_update_node",
          planId,
          nodeId: "b",
          spec: "Updated spec for B",
        });
        expect(updated.isFailure).toBe(false);

        const briefA = yield* invokePlan(ROOT, {
          action: "plan_brief",
          planId,
          nodeId: "a",
        });
        expect(briefA.isFailure).toBe(false);
        const briefText = (briefA.result as PlanToolResult).brief!;
        expect(briefText).toContain("### spec\nInitial spec for A");
        expect(briefText).not.toContain("### notes (last outcome)");

        const d1 = yield* invokePlan(ROOT, {
          action: "decision_add",
          planId,
          question: "Use strategy A or B?",
          context: "  Strategy A is simpler  ",
          options: [
            { id: "a", label: "Strategy A" },
            { id: "b", label: "Strategy B" },
          ],
        });
        expect(d1.isFailure).toBe(false);
        const d1Decision = (d1.result as PlanToolResult).decision!;
        expect(d1Decision.context).toBe("Strategy A is simpler");
        expect(d1Decision.supersedesDecisionId).toBeNull();

        const missingSup = yield* invokePlan(ROOT, {
          action: "decision_add",
          planId,
          question: "Bad follow-up?",
          supersedesDecisionId: "D99",
        });
        expect(missingSup.isFailure).toBe(true);

        const d2 = yield* invokePlan(ROOT, {
          action: "decision_add",
          planId,
          question: "Follow-up on strategy?",
          context: "   ",
          supersedesDecisionId: d1Decision.decisionId,
        });
        expect(d2.isFailure).toBe(false);
        const d2Decision = (d2.result as PlanToolResult).decision!;
        expect(d2Decision.context).toBeNull();
        expect(d2Decision.supersedesDecisionId).toBe(d1Decision.decisionId);

        const full = yield* invokePlan(ROOT, { action: "plan_full", planId });
        expect(full.isFailure).toBe(false);
        const fullView = (full.result as PlanToolResult).full!;
        expect(fullView.nodes.find((n) => n.nodeId === "a")?.spec).toBe("Initial spec for A");
        expect(fullView.nodes.find((n) => n.nodeId === "b")?.spec).toBe("Updated spec for B");
        expect(
          fullView.decisions?.find((d) => d.decisionId === d1Decision.decisionId),
        ).toMatchObject({
          context: "Strategy A is simpler",
          supersedesDecisionId: null,
        });
        expect(
          fullView.decisions?.find((d) => d.decisionId === d2Decision.decisionId),
        ).toMatchObject({
          context: null,
          supersedesDecisionId: d1Decision.decisionId,
        });
      }).pipe(Effect.provide(baseLayer(world)));
    },
  );

  it.effect(
    "wires plan_mutate (validates top-level fields, expectedRevision, ops, root-only), exclusiveResource, and plan_ready held",
    () => {
      resetPlanRuntimeForTests();
      const child2 = "thread:pt-child-2";
      const world = new Phase3World()
        .thread(ROOT)
        .thread(LEAD, {
          lineage: {
            rootThreadId: ThreadId.make(ROOT),
            parentThreadId: ThreadId.make(ROOT),
            relationshipToParent: "subagent",
          },
        })
        .thread(CHILD)
        .thread(child2);
      return Effect.gen(function* () {
        yield* setupTree;
        yield* member(CHILD, ROOT, ROOT, { taskId: "task-child" });
        yield* member(child2, ROOT, ROOT, { taskId: "task-child-2" });

        expect(PlanToolkit.tools.t3_orch_plan.description).toContain("plan_mutate");
        expect(PlanToolkit.tools.t3_orch_plan.description).toContain("exclusiveResource");
        expect(OrchRolesToolkit.tools.t3_orch_delegate.description).toContain(
          "A node with exclusiveResource waits while another running node of the plan holds the same resource.",
        );

        const init = yield* invokePlan(ROOT, {
          action: "plan_init",
          title: "Mutate Tool Plan",
          nodes: [
            { nodeId: "base", title: "Base", kind: "seam" },
            { nodeId: "drop", title: "Drop", kind: "lane", dependsOn: ["base"] },
            { nodeId: "gate", title: "Gate", kind: "build", dependsOn: ["drop"] },
          ],
        });
        expect(init.isFailure).toBe(false);
        const initRes = init.result as PlanToolResult;
        const planId = initRes.planId!;
        const planRev = initRes.planRevision!;

        const topLevelErr = yield* invokePlan(ROOT, {
          action: "plan_mutate",
          planId,
          expectedRevision: planRev,
          nodeId: "base",
          title: "Should Fail",
          ops: [{ op: "update", nodeId: "base", notes: "hi" }],
        });
        expect(topLevelErr.isFailure).toBe(true);
        expect((topLevelErr.result as OrchestratorMcpFailure).message).toContain(
          "top-level node fields",
        );

        const missingRev = yield* invokePlan(ROOT, {
          action: "plan_mutate",
          planId,
          ops: [{ op: "update", nodeId: "base", notes: "hi" }],
        });
        expect(missingRev.isFailure).toBe(true);
        expect((missingRev.result as OrchestratorMcpFailure).message).toContain(
          "expectedRevision (planRevision)",
        );

        const missingOps = yield* invokePlan(ROOT, {
          action: "plan_mutate",
          planId,
          expectedRevision: planRev,
        });
        expect(missingOps.isFailure).toBe(true);
        expect((missingOps.result as OrchestratorMcpFailure).message).toContain("requires ops");

        const leadRefused = yield* invokePlan(LEAD, {
          action: "plan_mutate",
          planId,
          expectedRevision: planRev,
          ops: [{ op: "update", nodeId: "base", notes: "nope" }],
        });
        expect(leadRefused.isFailure).toBe(true);
        expect((leadRefused.result as OrchestratorMcpFailure).message).toContain(
          "Only the orchestration root can run plan_mutate",
        );

        const mutated = yield* invokePlan(ROOT, {
          action: "plan_mutate",
          planId,
          expectedRevision: planRev,
          ops: [
            {
              op: "add",
              node: {
                nodeId: "p1",
                title: "P1",
                kind: "build",
                dependsOn: ["base"],
                exclusiveResource: "gpu",
              },
            },
            {
              op: "add",
              node: {
                nodeId: "p2",
                title: "P2",
                kind: "build",
                dependsOn: ["base"],
                exclusiveResource: "gpu",
              },
            },
            { op: "update", nodeId: "gate", dependsOn: ["p1", "p2"] },
            { op: "remove", nodeId: "drop" },
          ],
        });
        expect(mutated.isFailure).toBe(false);
        const mutRes = mutated.result as PlanToolResult;
        expect(mutRes.planRevision).toBe(planRev + 1);
        expect(mutRes.nodes?.map((n) => n.nodeId)).toEqual(["p1", "p2", "gate"]);
        expect(mutRes.removedNodeIds).toEqual(["drop"]);
        expect(mutRes.nodes?.find((n) => n.nodeId === "p1")?.exclusiveResource).toBe("gpu");

        const nullAddRes = yield* invokePlan(ROOT, {
          action: "plan_add_node",
          planId,
          nodeId: "bad-null",
          title: "Bad",
          kind: "build",
          exclusiveResource: null,
        });
        expect(nullAddRes.isFailure).toBe(true);
        expect((nullAddRes.result as OrchestratorMcpFailure).message).toContain(
          "exclusiveResource cannot be null",
        );

        const addedRes = yield* invokePlan(ROOT, {
          action: "plan_add_node",
          planId,
          nodeId: "r1",
          title: "R1",
          kind: "review",
          reviewSlot: "code",
          exclusiveResource: "gpu-aux",
        });
        expect(addedRes.isFailure).toBe(false);
        expect((addedRes.result as PlanToolResult).node?.exclusiveResource).toBe("gpu-aux");

        const clearedRes = yield* invokePlan(ROOT, {
          action: "plan_update_node",
          planId,
          nodeId: "r1",
          exclusiveResource: null,
        });
        expect(clearedRes.isFailure).toBe(false);
        expect((clearedRes.result as PlanToolResult).node?.exclusiveResource).toBeNull();

        yield* invokePlan(ROOT, {
          action: "plan_add_node",
          planId,
          nodeId: "r2",
          title: "R2",
          kind: "review",
          reviewSlot: "code",
        });
        yield* invokePlan(ROOT, {
          action: "plan_update_node",
          planId,
          nodeId: "base",
          status: "done",
        });
        yield* approvePlanForTest(ROOT, planId);
        const bindP1 = yield* invokePlan(ROOT, {
          action: "plan_update_node",
          planId,
          nodeId: "p1",
          status: "running",
          threadId: CHILD,
        });
        expect(bindP1.isFailure).toBe(false);
        const bindR1 = yield* invokePlan(ROOT, {
          action: "plan_update_node",
          planId,
          nodeId: "r1",
          status: "running",
          threadId: child2,
        });
        expect(bindR1.isFailure).toBe(false);

        const readyCall = yield* invokePlan(ROOT, { action: "plan_ready", planId });
        expect(readyCall.isFailure).toBe(false);
        const readyRes = readyCall.result as PlanToolResult;
        expect(readyRes.ready?.map((n) => n.nodeId)).toEqual([]);
        expect(readyRes.held).toEqual([
          { nodeId: "p2", heldBy: "p1", reason: "resource", key: "gpu" },
          { nodeId: "r2", heldBy: "r1", reason: "slot", key: "code" },
        ]);
        expect(readyRes.counts?.ready).toBe(0);
      }).pipe(Effect.provide(baseLayer(world)));
    },
  );
});

describe("t3_orch_plan schema budget", () => {
  it("keeps the description at or under 2,000 B and the full registration under the proxy budget", () => {
    const tool = PlanToolkit.tools.t3_orch_plan;
    const description = tool.description ?? "";
    expect(Buffer.byteLength(description, "utf8")).toBeLessThanOrEqual(2000);
    const payload = {
      tools: [{ name: tool.name, description, inputSchema: advertisedJsonSchema(tool) }],
    };
    expect(Buffer.byteLength(JSON.stringify(payload), "utf8")).toBeLessThanOrEqual(
      MAX_PROXY_SCHEMA_BYTES,
    );
  });
});

describe("t3_orch_plan scale actions", () => {
  const CHILD_RUNNING = "thread:pt-adopt-running";
  const CHILD_IDLE = "thread:pt-adopt-idle";
  const REVIEWER = "thread:pt-scale-reviewer";
  const lineageOf = (parent: string) =>
    ({
      lineage: {
        rootThreadId: ThreadId.make(ROOT),
        parentThreadId: ThreadId.make(parent),
        relationshipToParent: "subagent",
      },
    }) as never;
  const scaleWorld = () =>
    new Phase3World()
      .thread(ROOT)
      .thread(LEAD, lineageOf(ROOT))
      .thread(REVIEWER, lineageOf(ROOT))
      .working(CHILD_RUNNING, lineageOf(ROOT))
      .idle(CHILD_IDLE, lineageOf(ROOT));
  const setupScale = Effect.gen(function* () {
    yield* setupTree;
    yield* member(REVIEWER, ROOT, ROOT, {
      depth: 1,
      kind: "subagent",
      taskId: "task-scale-reviewer",
      roleSlug: "spec-reviewer",
      roleSource: "orch_delegate",
    });
    putMember(REVIEWER, {
      rootThreadId: ROOT,
      depth: 1,
      kind: "subagent",
      parentThreadId: ROOT,
      roleSlug: "spec-reviewer",
    });
    yield* member(CHILD_RUNNING, ROOT, ROOT, { taskId: "task-adopt-running" });
    yield* member(CHILD_IDLE, ROOT, ROOT, { taskId: "task-adopt-idle" });
  });
  const failureMessage = (out: { isFailure: boolean; result: unknown }) => {
    expect(out.isFailure).toBe(true);
    return (out.result as OrchestratorMcpFailure).message;
  };

  it.effect(
    "plan_compact folds done nodes, reports an idempotent no-op and refuses non-root",
    () => {
      resetPlanRuntimeForTests();
      const world = scaleWorld();
      return Effect.gen(function* () {
        yield* setupScale;
        const init = yield* invokePlan(ROOT, {
          action: "plan_init",
          title: "Compact",
          nodes: [
            { nodeId: "a", title: "A", kind: "build", status: "done" },
            { nodeId: "b", title: "B", kind: "build", status: "done" },
            { nodeId: "c", title: "C", kind: "build" },
          ],
        });
        const initResult = init.result as PlanToolResult;
        const planId = initResult.planId!;

        expect(
          failureMessage(yield* invokePlan(ROOT, { action: "plan_compact", planId })),
        ).toContain("plan_compact requires expectedRevision");
        expect(
          failureMessage(
            yield* invokePlan(LEAD, {
              action: "plan_compact",
              planId,
              expectedRevision: initResult.planRevision!,
            }),
          ),
        ).toContain("Only the orchestration root can run plan_compact");

        const compacted = yield* invokePlan(ROOT, {
          action: "plan_compact",
          planId,
          expectedRevision: initResult.planRevision!,
          note: "wave 1",
        });
        expect(compacted.isFailure, JSON.stringify(compacted.result)).toBe(false);
        const compactedResult = compacted.result as PlanToolResult;
        expect(compactedResult).toMatchObject({ action: "plan_compact", planId });
        expect(compactedResult.node?.kind).toBe("milestone");
        expect(compactedResult.warning).toBeUndefined();

        const again = yield* invokePlan(ROOT, {
          action: "plan_compact",
          planId,
          expectedRevision: compactedResult.planRevision!,
        });
        expect(again.isFailure, JSON.stringify(again.result)).toBe(false);
        expect((again.result as PlanToolResult).warning).toBe("Nothing to compact.");
      }).pipe(Effect.provide(baseLayer(world)));
    },
  );

  it.effect(
    "plan_findings defaults to open+assigned, filters, counts and is readable by non-root",
    () => {
      resetPlanRuntimeForTests();
      const world = scaleWorld();
      return Effect.gen(function* () {
        yield* setupScale;
        const init = yield* invokePlan(ROOT, {
          action: "plan_init",
          title: "Findings",
          nodes: [
            { nodeId: "a", title: "A", kind: "review" },
            { nodeId: "b", title: "B", kind: "review" },
          ],
        });
        const planId = (init.result as PlanToolResult).planId!;
        const addFinding = (severity: "P0" | "P1" | "P2", nodeId: string, summary: string) =>
          invokePlan(ROOT, {
            action: "finding_add",
            planId,
            source: "reviewer",
            severity,
            summary,
            nodeId,
          }).pipe(
            Effect.map((out) => {
              expect(out.isFailure, JSON.stringify(out.result)).toBe(false);
              return (out.result as PlanToolResult).finding!.findingId;
            }),
          );
        const f1 = yield* addFinding("P1", "a", "first");
        const f2 = yield* addFinding("P2", "b", "second");
        const f3 = yield* addFinding("P1", "b", "third");
        const closed = yield* invokePlan(ROOT, {
          action: "finding_update",
          planId,
          findingId: f2,
          status: "verified_closed",
          note: "fixed",
        });
        expect(closed.isFailure, JSON.stringify(closed.result)).toBe(false);

        const idsOf = (out: { readonly result: unknown }) =>
          ((out.result as PlanToolResult).findings ?? []).map((f) => f.findingId);

        const defaults = yield* invokePlan(ROOT, { action: "plan_findings", planId });
        expect(defaults.isFailure, JSON.stringify(defaults.result)).toBe(false);
        expect(idsOf(defaults)).toEqual([f1, f3]);
        const counts = (defaults.result as PlanToolResult).findingCounts!;
        expect(counts.total).toBe(3);
        expect(counts.resolved).toBe(1);
        expect(counts.open + counts.assigned).toBe(2);

        expect(
          idsOf(
            yield* invokePlan(ROOT, { action: "plan_findings", planId, status: "verified_closed" }),
          ),
        ).toEqual([f2]);
        expect(
          idsOf(yield* invokePlan(ROOT, { action: "plan_findings", planId, nodeId: "b" })),
        ).toEqual([f3]);
        expect(
          idsOf(yield* invokePlan(ROOT, { action: "plan_findings", planId, severity: "P1" })),
        ).toEqual([f1, f3]);

        const paged = yield* invokePlan(ROOT, { action: "plan_findings", planId, limit: 1 });
        expect(idsOf(paged)).toEqual([f1]);
        const nextCursor = (paged.result as PlanToolResult).nextCursor;
        expect(nextCursor).toBeTruthy();
        expect(
          idsOf(
            yield* invokePlan(ROOT, {
              action: "plan_findings",
              planId,
              limit: 1,
              cursor: nextCursor!,
            }),
          ),
        ).toEqual([f3]);

        expect(
          failureMessage(
            yield* invokePlan(ROOT, { action: "plan_findings", planId, status: "done" }),
          ),
        ).toContain('Invalid finding status "done"');

        for (const actor of [LEAD, REVIEWER]) {
          const read = yield* invokePlan(actor, { action: "plan_findings", planId });
          expect(read.isFailure, `${actor}: ${JSON.stringify(read.result)}`).toBe(false);
          expect(idsOf(read)).toEqual([f1, f3]);
        }
      }).pipe(Effect.provide(baseLayer(world)));
    },
  );

  it.effect("plan_adopt_run binds a running or quiescent thread and refuses non-root", () => {
    resetPlanRuntimeForTests();
    const world = scaleWorld();
    return Effect.gen(function* () {
      yield* setupScale;
      const init = yield* invokePlan(ROOT, {
        action: "plan_init",
        title: "Adopt",
        nodes: [
          { nodeId: "rv1", title: "R1", kind: "review" },
          { nodeId: "rv2", title: "R2", kind: "review" },
        ],
      });
      const view = (init.result as { readonly view: PlanView }).view;
      const planId = (init.result as PlanToolResult).planId!;
      const revisionOf = (nodeId: string) => view.nodes.find((n) => n.nodeId === nodeId)!.revision;

      expect(
        failureMessage(
          yield* invokePlan(LEAD, {
            action: "plan_adopt_run",
            planId,
            nodeId: "rv1",
            threadId: CHILD_RUNNING,
            expectedRevision: revisionOf("rv1"),
          }),
        ),
      ).toContain("Only the orchestration root can run plan_adopt_run");
      expect(
        failureMessage(
          yield* invokePlan(ROOT, {
            action: "plan_adopt_run",
            planId,
            nodeId: "rv1",
            threadId: CHILD_RUNNING,
          }),
        ),
      ).toContain("plan_adopt_run requires expectedRevision");

      const running = yield* invokePlan(ROOT, {
        action: "plan_adopt_run",
        planId,
        nodeId: "rv1",
        threadId: CHILD_RUNNING,
        expectedRevision: revisionOf("rv1"),
        notes: "adopted",
      });
      expect(running.isFailure, JSON.stringify(running.result)).toBe(false);
      expect(running.result as PlanToolResult).toMatchObject({
        action: "plan_adopt_run",
        planId,
        node: { nodeId: "rv1", status: "running", threadId: CHILD_RUNNING },
      });
      expect((running.result as PlanToolResult).warning).toBeUndefined();

      const quiescent = yield* invokePlan(ROOT, {
        action: "plan_adopt_run",
        planId,
        nodeId: "rv2",
        threadId: CHILD_IDLE,
        expectedRevision: revisionOf("rv2"),
      });
      expect(quiescent.isFailure, JSON.stringify(quiescent.result)).toBe(false);
      expect((quiescent.result as PlanToolResult).node).toMatchObject({
        nodeId: "rv2",
        status: "done",
        threadId: CHILD_IDLE,
      });
    }).pipe(Effect.provide(baseLayer(world)));
  });

  it.effect("plan_tree hides done nodes by default and plan_full filters by statuses", () => {
    resetPlanRuntimeForTests();
    const world = scaleWorld();
    return Effect.gen(function* () {
      yield* setupScale;
      const init = yield* invokePlan(ROOT, {
        action: "plan_init",
        title: "Views",
        nodes: [
          { nodeId: "finished", title: "Finished", kind: "build", status: "done" },
          { nodeId: "waiting", title: "Waiting", kind: "build" },
        ],
      });
      const planId = (init.result as PlanToolResult).planId!;

      const hidden = yield* invokePlan(ROOT, { action: "plan_tree", planId });
      const explicitHidden = yield* invokePlan(ROOT, {
        action: "plan_tree",
        planId,
        includeDone: false,
      });
      const shown = yield* invokePlan(ROOT, { action: "plan_tree", planId, includeDone: true });
      const treeOf = (out: { readonly result: unknown }) => (out.result as PlanToolResult).tree!;
      expect(treeOf(hidden)).not.toContain("finished");
      expect(treeOf(hidden)).toContain("waiting");
      expect(treeOf(explicitHidden)).toBe(treeOf(hidden));
      expect(treeOf(shown)).toContain("finished");

      const full = yield* invokePlan(ROOT, { action: "plan_full", planId });
      expect((full.result as PlanToolResult).full?.nodes.map((n) => n.nodeId).toSorted()).toEqual([
        "finished",
        "waiting",
      ]);
      const pending = yield* invokePlan(ROOT, {
        action: "plan_full",
        planId,
        statuses: ["pending"],
      });
      expect(pending.isFailure, JSON.stringify(pending.result)).toBe(false);
      expect((pending.result as PlanToolResult).full?.nodes.map((n) => n.nodeId)).toEqual([
        "waiting",
      ]);
    }).pipe(Effect.provide(baseLayer(world)));
  });

  it.effect(
    "plan_init replace with carryOverActive keeps active work and returns the compaction warning",
    () => {
      resetPlanRuntimeForTests();
      const world = scaleWorld();
      return Effect.gen(function* () {
        yield* setupScale;
        const init = yield* invokePlan(ROOT, {
          action: "plan_init",
          title: "Original",
          nodes: [
            { nodeId: "finished", title: "Finished", kind: "build", status: "done" },
            { nodeId: "active", title: "Active", kind: "build" },
          ],
        });
        const planId = (init.result as PlanToolResult).planId!;

        const replanned = yield* invokePlan(ROOT, {
          action: "plan_init",
          title: "Replanned",
          replace: true,
          carryOverActive: true,
          nodes: [{ nodeId: "extra", title: "Extra", kind: "build" }],
        });
        expect(replanned.isFailure, JSON.stringify(replanned.result)).toBe(false);
        const result = replanned.result as PlanToolResult;
        expect(result.planId).toBe(planId);
        expect(result.warning).toContain("Compacted 1 done nodes");
        expect(result.view?.nodes.map((n) => n.nodeId)).toEqual(
          expect.arrayContaining(["active", "extra"]),
        );
        expect(result.view?.nodes.map((n) => n.nodeId)).not.toContain("finished");
      }).pipe(Effect.provide(baseLayer(world)));
    },
  );

  it.effect("plan_mutate rejects read and replan top-level fields", () => {
    resetPlanRuntimeForTests();
    const world = scaleWorld();
    return Effect.gen(function* () {
      yield* setupScale;
      const init = yield* invokePlan(ROOT, {
        action: "plan_init",
        title: "Mutate",
        nodes: [{ nodeId: "a", title: "A", kind: "build" }],
      });
      const planId = (init.result as PlanToolResult).planId!;
      const revision = (init.result as PlanToolResult).planRevision!;
      const base = {
        action: "plan_mutate",
        planId,
        expectedRevision: revision,
        ops: [{ op: "remove", nodeId: "a" }],
      } as const;
      for (const extra of [
        { includeDone: true },
        { statuses: ["pending"] },
        { nodeIds: ["a"] },
        { carryOverActive: true },
      ] as const) {
        const [field] = Object.keys(extra);
        const message = failureMessage(
          yield* invokePlan(ROOT, { ...base, ...extra } as PlanToolInput),
        );
        expect(message).toContain("plan_mutate takes ops instead of top-level node fields");
        expect(message).toContain(field);
      }
    }).pipe(Effect.provide(baseLayer(world)));
  });
});
