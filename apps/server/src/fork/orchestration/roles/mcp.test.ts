// @effect-diagnostics nodeBuiltinImport:off -- temp checkout fixture for the repo layer.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  NodeId,
  OrchestratorMcpFailure,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ThreadId,
  type OrchestratorMcpDelegateTaskInput,
  type ServerProvider,
} from "@t3tools/contracts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { Tool } from "effect/ai";

import * as McpInvocationContext from "../../../mcp/McpInvocationContext.ts";
import type { McpInvocationScope } from "../../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../../mcp/McpToolAccess.ts";
import { liveThreadShell } from "../../../mcp/McpToolAccess.testkit.ts";
import * as OrchestratorMcpService from "../../../mcp/OrchestratorMcpService.ts";
import * as ProviderAdapterRegistry from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadLaunchService from "../../../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as RemoteDelegation from "../../../peer/RemoteDelegation.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import * as ScheduledTaskService from "../../../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../../../secrets/SecretRequests.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as GitVcsDriver from "../../../vcs/GitVcsDriver.ts";
import { resourceHeldText } from "../admission.ts";
import { delegateRouted, failoverClientRequestId } from "../delegate.ts";
import { applyMode } from "../membership.ts";
import { initPlan, resetPlanRuntimeForTests } from "../plan.ts";
import { member, Phase3World } from "../phase3.testkit.ts";
import { approvePlanForTest } from "../planV9.testkit.ts";
import { OrchStore } from "../store.ts";
import { layerMemoryBare, layerWithRoots } from "../testkit.ts";
import type { RoleChainEntry } from "../wire.ts";
import { resetLiveRolesForTests } from "./cache.ts";
import { OrchRolesToolkit, rolesHandlersLayer } from "./mcp.ts";
import { resetRolesSnapshotForTests, saveRole } from "./store.ts";

const parentThreadId = ThreadId.make("thread:roles-parent");
const childThreadId = ThreadId.make("thread:roles-child");
const taskId = NodeId.make("node:roles-task");
const projectId = ProjectId.make("project:roles");

const scope: McpInvocationScope = {
  environmentId: EnvironmentId.make("environment:roles"),
  requestNamespace: "provider-session:roles",
  thread: {
    threadId: parentThreadId,
    providerSessionId: "provider-session:roles",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
};

const select = (id: string, choices: ReadonlyArray<string>, extra: object = {}) => ({
  id,
  label: id,
  type: "select",
  options: choices.map((choice) => ({ id: choice, label: choice })),
  ...extra,
});

const provider = (
  instanceId: string,
  driver: string,
  models: ReadonlyArray<{
    readonly slug: string;
    readonly aliases?: ReadonlyArray<string>;
    readonly optionDescriptors?: ReadonlyArray<object>;
  }>,
): ServerProvider =>
  ({
    instanceId: ProviderInstanceId.make(instanceId),
    driver,
    enabled: true,
    installed: true,
    version: "test",
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: "2026-12-01T00:00:00.000Z",
    models: models.map((model) => ({
      slug: model.slug,
      name: model.slug,
      isCustom: false,
      ...(model.aliases === undefined ? {} : { aliases: model.aliases }),
      capabilities:
        model.optionDescriptors === undefined
          ? null
          : { optionDescriptors: model.optionDescriptors },
    })),
    slashCommands: [],
    skills: [],
  }) as never;

const providers: ReadonlyArray<ServerProvider> = [
  provider("claudeAgent", "claudeAgent", [
    {
      slug: "claude-opus-4",
      aliases: ["opus"],
      optionDescriptors: [select("effort", ["low", "high"], { role: "reasoning" })],
    },
  ]),
  provider("antigravity", "antigravity", [
    {
      slug: "gemini-3-pro",
      optionDescriptors: [select("thinking", ["low", "high"], { role: "reasoning" })],
    },
  ]),
  provider("acpRegistry", "acpRegistry", [
    {
      slug: "agent-default",
      optionDescriptors: [
        select("model", ["agent-default", "agent-fast"], { currentValue: "agent-default" }),
      ],
    },
  ]),
  provider("codex", "codex", []),
];

const settings = {
  providerInstances: {
    antigravity: { driver: "antigravity", enabled: true },
    acpRegistry: { driver: "acpRegistry", enabled: true },
  },
} as never;

const harness = () => {
  const commands: Array<{ readonly modelSelection?: unknown; readonly type?: string }> = [];
  const task = () => ({
    id: taskId,
    threadId: parentThreadId,
    origin: "app_owned",
    childThreadId,
    providerInstanceId: (commands.at(-1)?.modelSelection as { instanceId?: string })?.instanceId,
    model: (commands.at(-1)?.modelSelection as { model?: string })?.model ?? null,
    status: "running",
    result: null,
  });
  const parent = () => ({
    thread: {
      id: parentThreadId,
      projectId,
      title: "Parent",
      createdBy: "user",
      creationSource: "web",
      modelSelection: { instanceId: "codex", model: "gpt-5" },
      runtimeMode: "full-access",
      interactionMode: "default",
    },
    runs: [
      {
        id: RunId.make("run:roles-parent"),
        ordinal: 1,
        status: "running",
        rootNodeId: NodeId.make("node:roles-root"),
        providerInstanceId: "codex",
        modelSelection: { instanceId: "codex", model: "gpt-5" },
      },
    ],
    contextTransfers: [],
    subagents: commands.length > 0 ? [task()] : [],
  });
  const child = {
    thread: { id: childThreadId, title: "Child" },
    runs: [],
    contextTransfers: [],
    messages: [],
    subagents: [],
    providerThreads: [],
    providerTurns: [],
    runtimeRequests: [],
    turnItems: [],
  };
  const dependencies = Layer.mergeAll(
    NodeServices.layer,
    NodeCrypto.layer,
    layerWithRoots([parentThreadId], layerMemoryBare),
    Layer.mock(ThreadManagementService.ThreadManagementService)({
      hasReceipt: () => Effect.succeed(false),
      getThreadShell: (id) =>
        Effect.succeed({
          ...liveThreadShell(id),
          projectId,
          modelSelection: { instanceId: "codex", model: "gpt-5" },
          runtimeMode: "full-access",
        } as never),
      getThreadRecords: (threadId) =>
        Effect.sync(() => (threadId === parentThreadId ? parent() : child) as never),
      dispatch: (command) =>
        Effect.sync(() => {
          commands.push(command as never);
          return {
            sequence: commands.length,
            storedEvents: [{ event: { type: "subagent.updated", payload: task() } }],
          } as never;
        }),
    }),
    ServerSettings.layerTest(settings),
    Layer.mock(ProviderRegistry.ProviderRegistry)({
      getProviders: Effect.succeed(providers),
      refreshInstance: () => Effect.succeed(providers),
      refreshWorkspaceSnapshot: () => Effect.succeed(providers),
    }),
    Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({
      list: () => Effect.succeed(providers.map((entry) => entry.instanceId)),
      get: (instanceId) => Effect.succeed({ instanceId } as never),
    }),
    Layer.mock(ProjectService.ProjectService)({
      getById: () => Effect.succeedSome({ id: projectId, workspaceRoot: "/work" } as never),
      workspaceScanDirectory: (cwd) => Effect.succeed(cwd),
    }),
    Layer.mock(SecretRequests.SecretRequests)({}),
    Layer.mock(RemoteDelegation.RemoteDelegation)({}),
    Layer.mock(ScheduledTaskService.ScheduledTaskService)({}),
  );
  const service = OrchestratorMcpService.layer.pipe(
    Layer.provide(Layer.mock(ThreadLaunchService.ThreadLaunchService)({})),
    Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
  );
  return { commands, layer: Layer.provideMerge(service, dependencies) };
};

describe("t3_orch_delegate through the real OrchestratorMcpService", () => {
  it.effect.each([
    ["an exact slug", { providerInstanceId: "claudeAgent", model: "claude-opus-4" }, true],
    ["an alias in another case", { providerInstanceId: "claudeAgent", model: "OPUS" }, true],
    [
      "an alias in another case with an effort",
      {
        providerInstanceId: "claudeAgent",
        model: "Opus",
        options: [{ id: "effort", value: "high" }],
      },
      true,
    ],
    [
      "an Antigravity suffixed id",
      { providerInstanceId: "antigravity", model: "gemini-3-pro-high" },
      true,
    ],
    [
      "an ACP option-switched catalog",
      {
        providerInstanceId: "acpRegistry",
        model: "agent-fast",
        options: [{ id: "model", value: "agent-fast" }],
      },
      true,
    ],
    ["an instance with an empty catalog", { providerInstanceId: "codex", model: "gpt-9" }, true],
    ["an unadvertised model", { providerInstanceId: "claudeAgent", model: "claude-nope" }, false],
  ] as const)("launches what upstream launches for the same target: %s", ([, entry, accepted]) => {
    const { commands, layer } = harness();
    return Effect.gen(function* () {
      resetRolesSnapshotForTests();
      resetLiveRolesForTests();
      yield* saveRole("reviewer", { chain: [entry as RoleChainEntry], expectedRevision: 1 });
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      const direct = yield* Effect.exit(
        service.delegateTask(scope, {
          task: "Review the change.",
          clientRequestId: "direct",
          target: entry,
        } as never),
      );
      const launched = (from: number) =>
        commands.slice(from).find((command) => command.modelSelection !== undefined);
      const upstream = launched(0);
      const before = commands.length;
      const routed = yield* Effect.exit(
        delegateRouted(
          scope,
          { task: "Review the change.", clientRequestId: "routed" } as never,
          (next) => service.delegateTask(scope, next),
          { roleSlug: "reviewer" },
        ),
      );
      const fork = launched(before);
      expect(Exit.isSuccess(direct)).toBe(accepted);
      expect(Exit.isSuccess(routed)).toBe(accepted);
      expect(fork?.modelSelection).toEqual(upstream?.modelSelection);
      if (!accepted || Exit.isFailure(routed)) return;
      const status = yield* service.taskStatus(scope, routed.value.result.taskId);
      expect(status.childThreadId).toBe(childThreadId);
    }).pipe(Effect.provide(layer));
  });
});

const replayHarness = (workspaceRoot = "/work") => {
  const commands: Array<Record<string, unknown>> = [];
  const receipts = new Set<string>();
  const tasks = new Map<string, Record<string, unknown>>();
  const state: {
    parentActive: boolean;
    providers: ReadonlyArray<ServerProvider>;
    prepareRun?: () => Effect.Effect<void>;
  } = { parentActive: true, providers };
  const launchService = Layer.mock(ThreadLaunchService.ThreadLaunchService)({
    prepareRun: () => (state.prepareRun === undefined ? Effect.void : state.prepareRun()),
  });
  const watching = Deferred.makeUnsafe<void>();
  const finished = Deferred.makeUnsafe<unknown>();
  const parent = () => ({
    thread: {
      id: parentThreadId,
      projectId,
      title: "Parent",
      createdBy: "user",
      creationSource: "web",
      modelSelection: { instanceId: "codex", model: "gpt-5" },
      runtimeMode: "full-access",
      interactionMode: "default",
    },
    runs: state.parentActive
      ? [
          {
            id: RunId.make("run:roles-parent"),
            ordinal: 1,
            status: "running",
            rootNodeId: NodeId.make("node:roles-root"),
            providerInstanceId: "codex",
            modelSelection: { instanceId: "codex", model: "gpt-5" },
          },
        ]
      : [],
    contextTransfers: [],
    subagents: [...tasks.values()],
  });
  const child = {
    thread: { id: childThreadId, title: "Child" },
    runs: [],
    contextTransfers: [],
    messages: [],
    subagents: [],
    providerThreads: [],
    providerTurns: [],
    runtimeRequests: [],
    turnItems: [],
  };
  const dependencies = Layer.mergeAll(
    NodeServices.layer,
    NodeCrypto.layer,
    layerWithRoots([parentThreadId], layerMemoryBare),
    Layer.mock(ThreadManagementService.ThreadManagementService)({
      hasReceipt: (commandId) => Effect.sync(() => receipts.has(commandId)),
      getThreadShell: (id) =>
        Effect.sync(
          () =>
            ({
              ...liveThreadShell(id, state.parentActive ? {} : { activeRunId: null }),
              projectId,
              modelSelection: { instanceId: "codex", model: "gpt-5" },
              runtimeMode: "full-access",
            }) as never,
        ),
      getThreadRecords: (threadId) =>
        Effect.sync(() => (threadId === parentThreadId ? parent() : child) as never),
      getThreadEventSequence: () => Deferred.succeed(watching, undefined).pipe(Effect.as(0)),
      streamStoredEventsFrom: (input) =>
        (input?.threadId === parentThreadId && input.eventType === "subagent.updated"
          ? Stream.fromEffect(Deferred.await(finished))
          : Stream.never) as never,
      dispatch: (command) =>
        Effect.sync(() => {
          commands.push(command as never);
          if (command.type !== "delegated_task.request") {
            return { sequence: commands.length, storedEvents: [] } as never;
          }
          receipts.add(command.commandId);
          const task = {
            id: derive.delegatedTaskNode({ commandId: command.commandId }),
            threadId: parentThreadId,
            origin: "app_owned",
            childThreadId,
            providerInstanceId: command.modelSelection.instanceId,
            model: command.modelSelection.model,
            status: "running",
            result: null,
          };
          tasks.set(task.id, task);
          return {
            sequence: commands.length,
            storedEvents: [{ event: { type: "subagent.updated", payload: task } }],
          } as never;
        }),
    }),
    ServerSettings.layerTest(settings),
    Layer.mock(ProviderRegistry.ProviderRegistry)({
      getProviders: Effect.sync(() => state.providers),
      refreshInstance: () => Effect.sync(() => state.providers),
      refreshWorkspaceSnapshot: () => Effect.sync(() => state.providers),
    }),
    Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({
      list: () => Effect.sync(() => state.providers.map((entry) => entry.instanceId)),
      get: (instanceId) => Effect.succeed({ instanceId } as never),
    }),
    Layer.mock(ProjectService.ProjectService)({
      getById: () => Effect.succeedSome({ id: projectId, workspaceRoot } as never),
      workspaceScanDirectory: (cwd) => Effect.succeed(cwd),
    }),
    Layer.mock(SecretRequests.SecretRequests)({}),
    Layer.mock(RemoteDelegation.RemoteDelegation)({}),
    Layer.mock(ScheduledTaskService.ScheduledTaskService)({}),
  );
  const service = OrchestratorMcpService.layer.pipe(
    Layer.provide(launchService),
    Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
  );
  return {
    commands,
    tasks,
    state,
    watching,
    finished,
    layer: Layer.mergeAll(Layer.provideMerge(service, dependencies), launchService),
  };
};

const request = { task: "Review the change.", clientRequestId: "probe" };
const fallbackRequestId = failoverClientRequestId(
  "command:mcp:provider-session%3Aroles:delegate-task:probe",
  1,
);

/** Codex's probe: commit a fallback delegation, remove its provider, prune its reservation and fill the tree. */
const commitFallbackThenStrand = (h: ReturnType<typeof replayHarness>) =>
  Effect.gen(function* () {
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    yield* saveRole("reviewer", {
      chain: [
        { providerInstanceId: "claudeAgent", model: "claude-opus-4" },
        { providerInstanceId: "antigravity", model: "gemini-3-pro" },
      ] as never,
      expectedRevision: 1,
    });
    const service = yield* OrchestratorMcpService.OrchestratorMcpService;
    const run = (next: OrchestratorMcpDelegateTaskInput) =>
      next.target?.providerInstanceId === "claudeAgent"
        ? Effect.fail(new OrchestratorMcpFailure({ code: "provider_unavailable", message: "busy" }))
        : service.delegateTask(scope, next);
    const first = yield* delegateRouted(scope, request as never, run, { roleSlug: "reviewer" });
    expect(first.result.providerInstanceId).toBe("antigravity");
    h.state.providers = providers.filter((entry) => entry.instanceId !== "antigravity");
    const store = yield* OrchStore;
    for (const row of yield* store.liveReservations(parentThreadId)) {
      yield* store.releaseReservation(row.id, "terminal");
    }
    yield* store.pruneReleased("9999-01-01T00:00:00.000Z");
    applyMode(
      yield* store.putMode(parentThreadId, { enabled: true, maxActive: 1, source: "owner" }, 1),
    );
    yield* store.reserve(
      {
        id: "filler",
        rootThreadId: parentThreadId,
        parentThreadId,
        kind: "local_delegate",
        requestKey: "command:mcp:ns:delegate-task:filler",
      },
      1,
    );
    const direct = yield* service
      .delegateTask(scope, {
        task: request.task,
        clientRequestId: fallbackRequestId,
        target: { providerInstanceId: "antigravity", model: "gemini-3-pro" },
      } as never)
      .pipe(Effect.flip);
    expect(direct.code).toBe("provider_unavailable");
    return { run, taskId: first.result.taskId };
  });

const launches = (h: ReturnType<typeof replayHarness>) =>
  h.commands.filter((command) => command.type === "delegated_task.request").length;

describe("role guidelines through the real OrchestratorMcpService", () => {
  it.effect(
    "sends one byte-identical block on every failover attempt, reading the caller's checkout",
    () => {
      const checkout = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "mcp-guidelines-"));
      NodeFS.mkdirSync(NodePath.join(checkout, ".umcode", "roles"), { recursive: true });
      NodeFS.writeFileSync(NodePath.join(checkout, ".umcode", "roles", "reviewer.md"), "REPO-RULE");
      const h = replayHarness(checkout);
      return Effect.gen(function* () {
        resetRolesSnapshotForTests();
        resetLiveRolesForTests();
        yield* saveRole("reviewer", {
          chain: [
            { providerInstanceId: "claudeAgent", model: "claude-opus-4" },
            { providerInstanceId: "antigravity", model: "gemini-3-pro" },
          ] as never,
          expectedRevision: 1,
        });
        const store = yield* OrchStore;
        yield* store.putRoleGuideline(null, "*", "GLOBAL-RULE", 0);
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        const tasks: Array<string> = [];
        const run = (next: OrchestratorMcpDelegateTaskInput) => {
          tasks.push(next.task);
          return next.target?.providerInstanceId === "claudeAgent"
            ? Effect.fail(
                new OrchestratorMcpFailure({ code: "provider_unavailable", message: "busy" }),
              )
            : service.delegateTask(scope, next);
        };
        const delegated = yield* delegateRouted(scope, request as never, run, {
          roleSlug: "reviewer",
        });
        expect(delegated.result.providerInstanceId).toBe("antigravity");
        expect(tasks).toHaveLength(2);
        expect(tasks[1]).toBe(tasks[0]);
        expect(tasks[0]!.match(/<role_guidelines /g)).toHaveLength(1);
        expect(tasks[0]!.indexOf("REPO-RULE")).toBeLessThan(tasks[0]!.indexOf("GLOBAL-RULE"));
        expect(tasks[0]!.indexOf("GLOBAL-RULE")).toBeLessThan(
          tasks[0]!.indexOf("Review the change."),
        );
        expect(delegated.guidelines).toMatchObject({ sources: ["repo", "global"] });
        expect(delegated.guidelines?.skipped).toBeUndefined();
      }).pipe(
        Effect.provide(h.layer),
        Effect.ensuring(
          Effect.sync(() => NodeFS.rmSync(checkout, { recursive: true, force: true })),
        ),
      );
    },
  );
});

describe("a committed replay through the real OrchestratorMcpService", () => {
  it.effect("returns the committed fallback task although its provider and slot are gone", () => {
    const h = replayHarness();
    return Effect.gen(function* () {
      const { run, taskId: committed } = yield* commitFallbackThenStrand(h);
      const before = launches(h);
      const replay = yield* delegateRouted(scope, request as never, run, { roleSlug: "reviewer" });
      expect(replay.result.taskId).toBe(committed);
      expect(replay.result.providerInstanceId).toBe("antigravity");
      expect(launches(h)).toBe(before);
    }).pipe(Effect.provide(h.layer));
  });

  it.effect("waits for a committed task that finishes mid-wait", () => {
    const h = replayHarness();
    return Effect.gen(function* () {
      const { run, taskId } = yield* commitFallbackThenStrand(h);
      const waiting = yield* delegateRouted(
        scope,
        { ...request, mode: "wait", timeoutMs: 10_000 } as never,
        run,
        { roleSlug: "reviewer" },
      ).pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(h.watching);
      h.tasks.set(taskId, { ...h.tasks.get(taskId), status: "completed", result: "Reviewed." });
      yield* Deferred.succeed(h.finished, {
        event: { type: "subagent.updated", payload: { id: taskId } },
      });
      const done = yield* Fiber.join(waiting);
      expect(done.result).toMatchObject({ taskId, status: "completed", waitTimedOut: false });
      expect(h.commands.some((command) => command.type === "delegated_task.wake-policy")).toBe(
        false,
      );
    }).pipe(Effect.provide(h.layer));
  });

  it.effect("times a committed wait out and upgrades the task's wake", () => {
    const h = replayHarness();
    return Effect.gen(function* () {
      const { run, taskId } = yield* commitFallbackThenStrand(h);
      const waiting = yield* delegateRouted(
        scope,
        { ...request, mode: "wait", timeoutMs: 5_000 } as never,
        run,
        { roleSlug: "reviewer" },
      ).pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(h.watching);
      yield* TestClock.adjust("6 seconds");
      const done = yield* Fiber.join(waiting);
      expect(done.result).toMatchObject({ taskId, status: "running", waitTimedOut: true });
      expect(h.commands.filter((command) => command.type === "delegated_task.wake-policy")).toEqual(
        [
          {
            type: "delegated_task.wake-policy",
            commandId: `command:mcp:provider-session%3Aroles:delegate-task-wake-policy:${fallbackRequestId}`,
            parentThreadId,
            taskId,
            completionWake: "always",
          },
        ],
      );
    }).pipe(Effect.provide(h.layer));
  });

  it.effect("reads async replay status after prepareRun records a preparation failure", () => {
    const h = replayHarness();
    return Effect.gen(function* () {
      const { run, taskId } = yield* commitFallbackThenStrand(h);
      h.state.prepareRun = () =>
        Effect.sync(() => {
          h.tasks.set(taskId, {
            ...h.tasks.get(taskId),
            status: "failed",
            result: "Worktree setup failed.",
          });
        });
      const replay = yield* delegateRouted(scope, request as never, run, { roleSlug: "reviewer" });
      expect(replay.result).toMatchObject({
        taskId,
        status: "failed",
        summary: "Worktree setup failed.",
      });
    }).pipe(Effect.provide(h.layer));
  });

  it.effect(
    "upgrades wake policy when a committed wait replay is interrupted during prepareRun",
    () => {
      const h = replayHarness();
      return Effect.gen(function* () {
        const { run, taskId } = yield* commitFallbackThenStrand(h);
        const entered = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        h.state.prepareRun = () =>
          Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(release)));
        const waiting = yield* delegateRouted(
          scope,
          { ...request, mode: "wait", timeoutMs: 5_000 } as never,
          run,
          { roleSlug: "reviewer" },
        ).pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(entered);
        const interrupting = yield* Fiber.interrupt(waiting).pipe(
          Effect.forkChild({ startImmediately: true }),
        );
        yield* Deferred.succeed(release, undefined);
        yield* Fiber.join(interrupting);
        expect(
          h.commands.filter((command) => command.type === "delegated_task.wake-policy"),
        ).toEqual([
          {
            type: "delegated_task.wake-policy",
            commandId: `command:mcp:provider-session%3Aroles:delegate-task-wake-policy:${fallbackRequestId}`,
            parentThreadId,
            taskId,
            completionWake: "always",
          },
        ]);
      }).pipe(Effect.provide(h.layer));
    },
  );

  it.effect.each([
    ["an inactive parent", "inactive"],
    ["another provider's session", "foreign"],
  ] as const)("keeps the caller check on a committed replay: %s", ([, caller]) => {
    const h = replayHarness();
    return Effect.gen(function* () {
      const { run } = yield* commitFallbackThenStrand(h);
      if (caller === "inactive") h.state.parentActive = false;
      const callerScope =
        caller === "foreign"
          ? {
              ...scope,
              thread: { ...scope.thread!, providerInstanceId: ProviderInstanceId.make("claude") },
            }
          : scope;
      const refused = yield* delegateRouted(callerScope, request as never, run, {
        roleSlug: "reviewer",
      }).pipe(Effect.flip);
      expect(refused.code).toBe("parent_not_active");
    }).pipe(Effect.provide(h.layer));
  });
});

describe("tool schemas", () => {
  const tools = OrchRolesToolkit.tools;

  it("narrows the task to the brief-line and guidelines budget, caps excludeModels and has no target", () => {
    const parameters = tools.t3_orch_delegate.parametersSchema;
    const decode = Schema.decodeUnknownExit(parameters as never);
    expect(decode({ role: "reviewer", task: "x".repeat(107_456) })._tag).toBe("Success");
    expect(decode({ role: "reviewer", task: "x".repeat(107_457) })._tag).toBe("Failure");
    expect(decode({ role: "Reviewer!", task: "x" })._tag).toBe("Failure");
    expect(
      decode({ role: "reviewer", task: "x", excludeModels: Array.from({ length: 9 }, () => "m") })
        ._tag,
    ).toBe("Failure");
    expect(Object.keys((parameters as unknown as { fields: object }).fields)).not.toContain(
      "target",
    );
  });

  it("reports guidelines in both results and tells the caller not to restate them", () => {
    const decodeRoles = Schema.decodeUnknownExit(tools.t3_orch_roles.successSchema as never);
    const role = {
      slug: "tester",
      label: "Tester",
      kind: "preset",
      base: "implementer",
      upstreamRole: "test",
      chain: [],
      overridden: false,
      route: { target: null, via: "unconfigured", skipped: [] },
    };
    const result = (extra: object) => ({
      rootThreadId: "thread:x",
      roles: [{ ...role, ...extra }],
    });
    expect(decodeRoles(result({ guidelines: { bytes: 10, sources: ["global"] } }))._tag).toBe(
      "Success",
    );
    expect(decodeRoles(result({}))._tag).toBe("Failure");
    expect(
      Object.keys((tools.t3_orch_delegate.successSchema as unknown as { fields: object }).fields),
    ).toContain("guidelines");
    expect(tools.t3_orch_delegate.description).toContain(
      "Role guidelines are attached to the task for you; don't restate them.",
    );
  });

  it("keeps t3_orch_roles read-only and t3_orch_delegate destructive like delegate_task", () => {
    expect(Context.get(tools.t3_orch_roles.annotations, Tool.Readonly)).toBe(true);
    expect(Context.get(tools.t3_orch_delegate.annotations, Tool.Destructive)).toBe(true);
  });
});

const PART_ROOT = "thread:part-root";
const PART_LEAD = "thread:part-lead";
const PART_LEAD_DEEP = "thread:part-lead-deep";
const PART_FANOUT = "thread:part-fanout";
const PART_FANOUT_SHARD = "thread:part-fanout-shard";
const WORKER_SLUG = "mechanical-implementer";

const partSubagentOf = (parent: string) =>
  ({
    lineage: {
      rootThreadId: ThreadId.make(PART_ROOT),
      parentThreadId: ThreadId.make(parent),
      relationshipToParent: "subagent",
    },
  }) as never;

const partThreadsLayer = Layer.effect(
  ThreadManagementService.ThreadManagementService,
  Effect.map(ThreadManagementService.ThreadManagementService, (service) => ({
    ...service,
    hasReceipt: () => Effect.succeed(false),
  })),
).pipe(
  Layer.provide(
    new Phase3World()
      .working(PART_ROOT)
      .working(PART_LEAD, partSubagentOf(PART_ROOT))
      .working(PART_LEAD_DEEP, partSubagentOf(PART_LEAD))
      .working(PART_FANOUT, partSubagentOf(PART_ROOT))
      .working(PART_FANOUT_SHARD, partSubagentOf(PART_FANOUT)).layer,
  ),
);

const partLayer = McpToolAccess.HandlersLayer.layer(rolesHandlersLayer).pipe(
  Layer.provideMerge(
    Layer.mergeAll(
      partThreadsLayer,
      layerWithRoots([PART_ROOT]),
      Layer.mock(OrchestratorMcpService.OrchestratorMcpService)({
        delegateTask: () =>
          Effect.succeed({
            taskId: NodeId.make("node:part-task"),
            childThreadId: ThreadId.make("thread:part-child"),
            childRunId: null,
            childNodeId: NodeId.make("node:part-child-root"),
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
          } as never),
      }),
      ServerSettings.layerTest(settings),
      Layer.mock(ProviderRegistry.ProviderRegistry)({
        getProviders: Effect.succeed([]),
        refreshInstance: () => Effect.succeed([]),
        refreshWorkspaceSnapshot: () => Effect.succeed([]),
      }),
      Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({
        list: () => Effect.succeed([]),
        get: (instanceId) => Effect.succeed({ instanceId } as never),
      }),
      Layer.mock(ProjectService.ProjectService)({ getById: () => Effect.succeedNone }),
    ),
  ),
);

const partSetup = Effect.gen(function* () {
  resetRolesSnapshotForTests();
  resetLiveRolesForTests();
  resetPlanRuntimeForTests();
  yield* member(PART_LEAD, PART_ROOT, PART_ROOT, { roleSlug: "lead", roleSource: "orch_delegate" });
  yield* member(PART_LEAD_DEEP, PART_LEAD, PART_ROOT, {
    roleSlug: "lead",
    roleSource: "orch_delegate",
  });
  yield* member(PART_FANOUT, PART_ROOT, PART_ROOT, {
    roleSlug: "fanout-orchestrator",
    roleSource: "orch_delegate",
  });
  yield* member(PART_FANOUT_SHARD, PART_FANOUT, PART_ROOT, {
    roleSlug: "fanout-orchestrator",
    roleSource: "orch_delegate",
  });
});

const callPartTool = (
  tool: "t3_orch_roles" | "t3_orch_delegate",
  threadId: string,
  params: Record<string, unknown>,
) =>
  Effect.gen(function* () {
    const toolkit = yield* OrchRolesToolkit;
    const parts = yield* toolkit
      .handle(tool, params as never)
      .pipe(Stream.unwrap, Stream.runCollect);
    return parts.at(-1)!;
  }).pipe(
    Effect.provideService(McpInvocationContext.McpInvocationContext, {
      environmentId: EnvironmentId.make("environment:part"),
      requestNamespace: `provider:${threadId}`,
      thread: {
        threadId: ThreadId.make(threadId),
        providerSessionId: `provider:${threadId}`,
        providerInstanceId: ProviderInstanceId.make("codex"),
      },
      client: undefined,
      capabilities: new Set(["orchestration" as const]),
      issuedAt: 0,
    } as never),
  );

const delegatePart = (threadId: string, role: string, extra: Record<string, unknown> = {}) =>
  callPartTool("t3_orch_delegate", threadId, { role, task: "Apply the recipe.", ...extra }).pipe(
    Effect.map((last) => {
      expect(last.isFailure, role).toBe(true);
      return String((last.result as OrchestratorMcpFailure).message);
    }),
  );

const decodeRolesResult = Schema.decodeUnknownSync(
  OrchRolesToolkit.tools.t3_orch_roles.successSchema,
);

const visibleRoles = (threadId: string) =>
  callPartTool("t3_orch_roles", threadId, {}).pipe(
    Effect.map((last) => {
      expect(last.isFailure).toBe(false);
      return decodeRolesResult(last.result).roles;
    }),
  );

describe("fan-out worker parts through the orchestration handlers", () => {
  it.effect("shows the worker part, tagged with its owner, only to the fan-out", () =>
    Effect.gen(function* () {
      yield* partSetup;
      for (const threadId of [PART_ROOT, PART_LEAD]) {
        const roles = yield* visibleRoles(threadId);
        expect(
          roles.map((role) => role.slug),
          threadId,
        ).not.toContain(WORKER_SLUG);
        expect(
          roles.every((role) => !("ownedBy" in role)),
          threadId,
        ).toBe(true);
      }
      const seen = yield* visibleRoles(PART_FANOUT);
      expect(seen.find((role) => role.slug === WORKER_SLUG)).toMatchObject({
        ownedBy: "fanout-orchestrator",
      });
      expect(seen.filter((role) => role.slug !== WORKER_SLUG)).toHaveLength(
        (yield* visibleRoles(PART_ROOT)).length,
      );
    }).pipe(Effect.provide(partLayer)),
  );

  it.effect("refuses the worker part from the root and a lead, naming the fan-out owner", () =>
    Effect.gen(function* () {
      yield* partSetup;
      for (const threadId of [PART_ROOT, PART_LEAD]) {
        const message = yield* delegatePart(threadId, WORKER_SLUG);
        expect(message, threadId).toContain(
          "`mechanical-implementer` is the worker part of `fanout-orchestrator`; only a fanout-orchestrator launches it.",
        );
      }
    }).pipe(Effect.provide(partLayer)),
  );

  it.effect("lets a depth-1 fan-out launch a depth-2 fan-out shard", () =>
    Effect.gen(function* () {
      yield* partSetup;
      const last = yield* callPartTool("t3_orch_delegate", PART_FANOUT, {
        role: "fanout-orchestrator",
        task: "Shard the sweep.",
      });
      expect(last.isFailure, JSON.stringify(last.result)).toBe(false);
      expect(last.result).toMatchObject({
        taskId: "node:part-task",
        route: { roleSlug: "fanout-orchestrator" },
      });
    }).pipe(Effect.provide(partLayer)),
  );

  it.effect("refuses a depth-2 fan-out launching another fan-out and names its worker part", () =>
    Effect.gen(function* () {
      yield* partSetup;
      expect(yield* delegatePart(PART_FANOUT_SHARD, "fanout-orchestrator")).toContain(
        "You are a fan-out; launch lanes as `mechanical-implementer`, not another fan-out.",
      );
    }).pipe(Effect.provide(partLayer)),
  );

  it.effect("refuses a fan-out the child depth cannot let delegate", () =>
    Effect.gen(function* () {
      yield* partSetup;
      expect(yield* delegatePart(PART_LEAD_DEEP, "fanout-orchestrator")).toContain(
        "`fanout-orchestrator` must launch its workers, but a child here is at depth 3 of 3 and cannot delegate.",
      );
    }).pipe(Effect.provide(partLayer)),
  );

  it.effect("lets the fan-out past the launch gate for its own worker part", () =>
    Effect.gen(function* () {
      yield* partSetup;
      const last = yield* callPartTool("t3_orch_delegate", PART_FANOUT, {
        role: WORKER_SLUG,
        task: "Apply the recipe.",
      });
      expect(last.isFailure, JSON.stringify(last.result)).toBe(false);
      expect(last.result).toMatchObject({
        taskId: "node:part-task",
        route: { roleSlug: WORKER_SLUG },
      });
    }).pipe(Effect.provide(partLayer)),
  );

  it.effect("never lists the worker part in an unknown-role error, except to its owner", () =>
    Effect.gen(function* () {
      yield* partSetup;
      for (const threadId of [PART_ROOT, PART_LEAD]) {
        const message = yield* delegatePart(threadId, "ghost-role");
        expect(message, threadId).toContain("Unknown role ghost-role. Roles: ");
        expect(message, threadId).not.toContain(WORKER_SLUG);
        expect(message, threadId).toContain("fanout-orchestrator");
      }
      expect(yield* delegatePart(PART_FANOUT, "ghost-role")).toContain(WORKER_SLUG);
    }).pipe(Effect.provide(partLayer)),
  );

  it.effect("leaves a plan node unbound when the launch is refused", () =>
    Effect.gen(function* () {
      yield* partSetup;
      const store = yield* OrchStore;
      const view = yield* initPlan({
        rootThreadId: PART_ROOT,
        callerId: PART_ROOT,
        title: "Part gate",
        nodes: [{ nodeId: "seam-a", title: "Seam A", kind: "seam" }],
      });
      const planId = view.plan!.planId;
      yield* approvePlanForTest(PART_ROOT, planId);
      const before = yield* store.plans.getNode(planId, "seam-a");
      const message = yield* delegatePart(PART_ROOT, WORKER_SLUG, { planNodeId: "seam-a" });
      expect(message).toContain("is the worker part of `fanout-orchestrator`");
      const after = yield* store.plans.getNode(planId, "seam-a");
      expect(after).toEqual(before);
      expect(after).toMatchObject({ status: "pending", threadId: null });
    }).pipe(Effect.provide(partLayer)),
  );

  it.effect(
    "replays a recorded clientRequestId through t3_orch_delegate even if maxDepth shrinks",
    () =>
      Effect.gen(function* () {
        yield* partSetup;
        const store = yield* OrchStore;
        const first = yield* callPartTool("t3_orch_delegate", PART_LEAD, {
          role: "fanout-orchestrator",
          task: "Apply the recipe.",
          clientRequestId: "fanout-replay-1",
        });
        expect(first.isFailure).toBe(false);
        const mode = (yield* store.getMode(PART_ROOT))!;
        yield* store.putMode(
          PART_ROOT,
          { enabled: true, maxDepth: 2, source: "owner" },
          mode.revision,
        );
        const replay = yield* callPartTool("t3_orch_delegate", PART_LEAD, {
          role: "fanout-orchestrator",
          task: "Apply the recipe.",
          clientRequestId: "fanout-replay-1",
        });
        expect(replay.isFailure).toBe(false);
        expect(
          yield* delegatePart(PART_LEAD, "fanout-orchestrator", {
            clientRequestId: "fanout-new-2",
          }),
        ).toContain("at depth 2 of 2 and cannot delegate");
      }).pipe(Effect.provide(partLayer)),
  );
});

describe("ad-hoc exclusiveResource through t3_orch_delegate", () => {
  const resourceSchema = () =>
    Schema.decodeUnknownExit(OrchRolesToolkit.tools.t3_orch_delegate.parametersSchema as never);

  const liveHolds = (resource: string) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      return (yield* store.liveReservations(PART_ROOT)).filter(
        (row) => row.exclusiveResource === resource,
      );
    });

  it.effect("admits one holder at a time, per resource, and again after the holder finishes", () =>
    Effect.gen(function* () {
      yield* partSetup;
      const store = yield* OrchStore;
      const hold = { role: "implementer", task: "Build it.", exclusiveResource: "cargo-build" };
      const first = yield* callPartTool("t3_orch_delegate", PART_LEAD, hold);
      expect(first.isFailure, JSON.stringify(first.result)).toBe(false);
      const refused = yield* callPartTool("t3_orch_delegate", PART_LEAD, hold);
      expect(refused.isFailure).toBe(true);
      expect((refused.result as OrchestratorMcpFailure).message).toBe(
        resourceHeldText("cargo-build", { kind: "delegate", threadId: "thread:part-child" }),
      );
      expect((refused.result as OrchestratorMcpFailure).message).toContain('"cargo-build"');
      expect(yield* liveHolds("cargo-build")).toHaveLength(1);
      for (const extra of [{ exclusiveResource: "gpu" }, {}]) {
        const other = yield* callPartTool("t3_orch_delegate", PART_LEAD, {
          role: "implementer",
          task: "Build something else.",
          ...extra,
        });
        expect(other.isFailure, JSON.stringify(other.result)).toBe(false);
      }
      for (const row of yield* liveHolds("cargo-build")) {
        yield* store.releaseReservation(row.id, "terminal");
      }
      const again = yield* callPartTool("t3_orch_delegate", PART_LEAD, hold);
      expect(again.isFailure, JSON.stringify(again.result)).toBe(false);
      expect(yield* liveHolds("cargo-build")).toHaveLength(1);
    }).pipe(Effect.provide(partLayer)),
  );

  it.effect("refuses exclusiveResource together with planNodeId before touching the plan", () =>
    Effect.gen(function* () {
      yield* partSetup;
      const message = yield* delegatePart(PART_ROOT, "implementer", {
        planNodeId: "seam-a",
        exclusiveResource: "cargo-build",
      });
      expect(message).toBe(
        "exclusiveResource cannot be combined with planNodeId; declare exclusiveResource on the plan node instead.",
      );
      expect(yield* liveHolds("cargo-build")).toHaveLength(0);
    }).pipe(Effect.provide(partLayer)),
  );

  it("validates exclusiveResource like a plan node's", () => {
    const decode = resourceSchema();
    const base = { role: "implementer", task: "x" };
    expect(decode({ ...base, exclusiveResource: "cargo-build" })._tag).toBe("Success");
    expect(decode({ ...base, exclusiveResource: "a.b:c_d-1".replace("_", "-") })._tag).toBe(
      "Success",
    );
    for (const bad of ["Cargo", "cargo build", "", "x".repeat(49), "cargo/build"]) {
      expect(decode({ ...base, exclusiveResource: bad })._tag, bad).toBe("Failure");
    }
  });

  it.effect("re-reserves the resource on the failover attempt without blocking itself", () => {
    const h = replayHarness();
    return Effect.gen(function* () {
      resetRolesSnapshotForTests();
      resetLiveRolesForTests();
      yield* saveRole("reviewer", {
        chain: [
          { providerInstanceId: "claudeAgent", model: "claude-opus-4" },
          { providerInstanceId: "antigravity", model: "gemini-3-pro" },
        ] as never,
        expectedRevision: 1,
      });
      const store = yield* OrchStore;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      const heldDuringFirst: Array<unknown> = [];
      const run = (next: OrchestratorMcpDelegateTaskInput) =>
        next.target?.providerInstanceId === "claudeAgent"
          ? store.resourceHolder(parentThreadId, "cargo-build").pipe(
              Effect.tap((holder) => Effect.sync(() => heldDuringFirst.push(holder))),
              Effect.orDie,
              Effect.andThen(
                Effect.fail(
                  new OrchestratorMcpFailure({ code: "provider_unavailable", message: "busy" }),
                ),
              ),
            )
          : service.delegateTask(scope, next);
      const role = { roleSlug: "reviewer", exclusiveResource: "cargo-build" };
      const delegated = yield* delegateRouted(scope, request as never, run, role);
      expect(delegated.result.providerInstanceId).toBe("antigravity");
      expect(heldDuringFirst).toMatchObject([{ kind: "delegate" }]);
      const holds = (yield* store.liveReservations(parentThreadId)).filter(
        (row) => row.exclusiveResource === "cargo-build",
      );
      expect(holds).toHaveLength(1);
      const second = yield* delegateRouted(
        scope,
        { task: "Another.", clientRequestId: "second" } as never,
        run,
        role,
      ).pipe(Effect.flip);
      expect(second.message).toContain('"cargo-build"');
    }).pipe(Effect.provide(h.layer));
  });
});
