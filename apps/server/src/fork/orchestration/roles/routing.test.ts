import { expect, it } from "@effect/vitest";
import {
  OrchestratorMcpFailure,
  type OrchestratorMcpDelegateTaskInput,
  type OrchestratorMcpDelegateTaskResult,
} from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";

import type * as McpInvocationContext from "../../../mcp/McpInvocationContext.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import { delegateRequestKey } from "../admission.ts";
import { delegateRouted, failoverClientRequestId, forkDelegate } from "../delegate.ts";
import { applyMode } from "../membership.ts";
import { putMember } from "../membershipCache.ts";
import { layerMemory, OrchStore, OrchStoreError } from "../store.ts";
import { FakeRouting, FakeWorld, fakeProvider, layerWithRoots } from "../testkit.ts";
import { resetLiveRolesForTests } from "./cache.ts";
import { resetRolesSnapshotForTests, saveRole } from "./store.ts";

const scope = {
  environmentId: "environment:local",
  requestNamespace: "ns",
  thread: { threadId: "root", providerSessionId: "s", providerInstanceId: "codex" },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
} as unknown as McpInvocationContext.McpInvocationScope;

const resultOf = (taskId: string, childThreadId: string) =>
  ({
    taskId,
    childThreadId,
    childRunId: null,
    childNodeId: taskId,
    status: "running",
    workState: "working",
  }) as unknown as OrchestratorMcpDelegateTaskResult;

const effort = {
  id: "effort",
  label: "Effort",
  type: "select",
  role: "reasoning",
  options: [
    { id: "low", label: "Low" },
    { id: "high", label: "High" },
  ],
} as const;
const mode = {
  id: "agent_mode",
  label: "Mode",
  type: "select",
  role: "mode",
  options: [{ id: "yolo", label: "Yolo" }],
} as const;

const claude = fakeProvider({
  instanceId: "claudeAgent",
  models: [{ slug: "claude-opus", capabilities: { optionDescriptors: [effort, mode] } }],
  exhausted: { resetsAt: "2099-01-01T00:00:00.000Z" },
});
const freshClaude = fakeProvider({
  instanceId: "claudeAgent",
  models: [{ slug: "claude-opus", capabilities: { optionDescriptors: [effort, mode] } }],
});
const codex = fakeProvider({
  instanceId: "codex",
  driver: "codex",
  models: [{ slug: "gpt-5", capabilities: { optionDescriptors: [effort] } }],
});

const opus = { providerInstanceId: "claudeAgent", model: "claude-opus" };
const gpt = { providerInstanceId: "codex", model: "gpt-5" };

const harness = (
  providers: ReadonlyArray<ReturnType<typeof fakeProvider>>,
  rootMode: "full-access" | "approval-required" = "full-access",
  base: typeof layerMemory = layerMemory,
) => {
  const world = new FakeWorld();
  world.add("root", { runtimeMode: rootMode });
  const routing = new FakeRouting(providers);
  return {
    world,
    routing,
    layer: Layer.mergeAll(layerWithRoots(["root"], base), world.layer, routing.layer()),
  };
};

const setup = (chain: ReadonlyArray<object>) =>
  Effect.gen(function* () {
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    if (chain.length > 0)
      yield* saveRole("reviewer", { chain: chain as never, expectedRevision: 1 });
  });

const routeOfMember = (childThreadId: string) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const row = yield* store.getMember(childThreadId);
    return row?.routeJson === null || row === null ? null : JSON.parse(row.routeJson);
  });

it.effect(
  "routes delegate_task's role to fallback 1 past an exhausted primary and records the route",
  () => {
    const { layer } = harness([claude, codex]);
    return Effect.gen(function* () {
      yield* setup([opus, { ...gpt, options: [{ id: "effort", value: "high" }] }]);
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      const result = yield* forkDelegate(
        scope,
        { task: "Review it", role: "review" } as never,
        (next) => {
          seen.push(next);
          return Effect.succeed(resultOf("task-1", "child-1"));
        },
      );
      expect(result.taskId).toBe("task-1");
      expect(seen[0]!.target).toEqual({
        providerInstanceId: "codex",
        model: "gpt-5",
        options: [{ id: "effort", value: "high" }],
      });
      expect(seen[0]!.role).toBe("review");
      expect(yield* routeOfMember("child-1")).toMatchObject({
        roleSlug: "reviewer",
        via: "reviewer",
        entryIndex: 1,
        target: { providerInstanceId: "codex", model: "gpt-5", effort: "high" },
        skipped: [{ reason: "usage_exhausted", until: "2099-01-01T00:00:00.000Z" }],
      });
    }).pipe(Effect.provide(layer));
  },
);

it.effect("keeps an explicit target and an unconfigured role as the caller sent them", () => {
  const { layer } = harness([freshClaude, codex]);
  return Effect.gen(function* () {
    yield* setup([]);
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const run = (taskId: string) => (next: OrchestratorMcpDelegateTaskInput) => {
      seen.push(next);
      return Effect.succeed(resultOf(taskId, `child-${taskId}`));
    };
    const unconfigured = yield* delegateRouted(scope, { task: "Review it" } as never, run("u"), {
      roleSlug: "reviewer",
    });
    expect(unconfigured.route).toEqual({
      roleSlug: "reviewer",
      via: "unconfigured",
      entryIndex: -1,
      target: null,
      skipped: [],
    });
    expect(seen[0]!.target).toBeUndefined();
    expect(yield* routeOfMember("child-u")).toMatchObject({ via: "unconfigured" });
    expect(yield* (yield* OrchStore).getMember("child-u")).toMatchObject({
      roleSlug: "reviewer",
      roleSource: "orch_delegate",
    });
    yield* saveRole("reviewer", { chain: [opus], expectedRevision: 1 });
    const explicit = yield* delegateRouted(
      scope,
      { task: "Review it", role: "review", target: { model: "gpt-5" } } as never,
      run("e"),
    );
    expect(explicit.route).toMatchObject({ via: "explicit", target: null });
    expect(seen[1]!.target).toEqual({ model: "gpt-5" });
  }).pipe(Effect.provide(layer));
});

it.effect(
  "drops an entry's agent-mode pick for a narrower caller and merges the caller's options",
  () => {
    const { layer } = harness([freshClaude, codex], "approval-required");
    return Effect.gen(function* () {
      yield* setup([
        {
          ...opus,
          options: [
            { id: "agent_mode", value: "yolo" },
            { id: "effort", value: "low" },
          ],
        },
      ]);
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      yield* forkDelegate(
        scope,
        {
          task: "Review it",
          role: "review",
          target: { options: [{ id: "effort", value: "high" }] },
        } as never,
        (next) => {
          seen.push(next);
          return Effect.succeed(resultOf("task-1", "child-1"));
        },
      );
      expect(seen[0]!.target).toEqual({
        providerInstanceId: "claudeAgent",
        model: "claude-opus",
        options: [{ id: "effort", value: "high" }],
      });
    }).pipe(Effect.provide(layer));
  },
);

it.effect(
  "fails over once on a start refusal and a replay attaches to the dispatched fallback",
  () => {
    const { layer } = harness([freshClaude, codex]);
    return Effect.gen(function* () {
      yield* setup([opus, gpt]);
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      const run = (next: OrchestratorMcpDelegateTaskInput) => {
        seen.push(next);
        return next.target?.providerInstanceId === "claudeAgent"
          ? Effect.fail(
              new OrchestratorMcpFailure({
                code: "provider_unavailable",
                message: "Claude is down",
              }),
            )
          : Effect.succeed(resultOf("task-fb", "child-fb"));
      };
      const request = { task: "Review it", clientRequestId: "req-1" } as never;
      const first = yield* delegateRouted(scope, request, run, { roleSlug: "reviewer" });
      expect(first.result.taskId).toBe("task-fb");
      expect(seen.map((next) => [next.target?.providerInstanceId, next.clientRequestId])).toEqual([
        ["claudeAgent", "req-1"],
        ["codex", failoverClientRequestId("command:mcp:ns:delegate-task:req-1", 1)],
      ]);
      expect(first.route).toMatchObject({
        entryIndex: 1,
        skipped: [{ reason: "start_refused", detail: "Claude is down" }],
      });
      const store = yield* OrchStore;
      const live = (yield* store.liveReservations("root")).filter(
        (row) => row.state !== "released",
      );
      expect(live).toHaveLength(1);
      expect(live[0]).toMatchObject({ childThreadId: "child-fb" });

      const replay = yield* delegateRouted(scope, request, run, { roleSlug: "reviewer" });
      expect(replay.result.taskId).toBe("task-fb");
      expect(seen).toHaveLength(3);
      expect(seen[2]).toMatchObject({
        target: { providerInstanceId: "codex" },
        clientRequestId: seen[1]!.clientRequestId,
      });
      expect(replay.route?.entryIndex).toBe(1);
    }).pipe(Effect.provide(layer));
  },
);

const busy = new OrchestratorMcpFailure({ code: "provider_unavailable", message: "busy" });

it.effect("a concurrent duplicate request waits for the owner and attaches to its child", () => {
  const { layer } = harness([freshClaude, codex]);
  return Effect.gen(function* () {
    yield* setup([opus, gpt]);
    const entered = yield* Deferred.make<void>();
    const gate = yield* Deferred.make<void>();
    const children = new Map<string, string>();
    const dispatched: Array<string> = [];
    const run = (next: OrchestratorMcpDelegateTaskInput) =>
      Effect.gen(function* () {
        const id = next.clientRequestId!;
        const known = children.get(id);
        if (known !== undefined) return resultOf(`task-${known}`, known);
        const target = next.target?.providerInstanceId;
        dispatched.push(`${target}:${id}`);
        if (target === "claudeAgent" && dispatched.length > 1) return yield* busy;
        if (target === "claudeAgent") {
          yield* Deferred.succeed(entered, undefined);
          yield* Deferred.await(gate);
        }
        const child = `child-${children.size}`;
        children.set(id, child);
        return resultOf(`task-${child}`, child);
      });
    const request = { task: "Review it", clientRequestId: "req-1" } as never;
    const call = () =>
      delegateRouted(scope, request, run, { roleSlug: "reviewer" }).pipe(
        Effect.forkChild({ startImmediately: true }),
      );
    const owner = yield* call();
    yield* Deferred.await(entered);
    const duplicate = yield* call();
    for (let turn = 0; turn < 20; turn++) yield* Effect.yieldNow;
    yield* Deferred.succeed(gate, undefined);
    const [first, second] = [yield* Fiber.join(owner), yield* Fiber.join(duplicate)];
    expect(second.result.childThreadId).toBe(first.result.childThreadId);
    expect(children.size).toBe(1);
    expect(dispatched).toEqual(["claudeAgent:req-1"]);
  }).pipe(Effect.provide(layer));
});

it.effect("a sequential replay never dispatches a fallback that was already refused", () => {
  const { layer } = harness([freshClaude, codex]);
  return Effect.gen(function* () {
    yield* setup([opus, gpt]);
    const dispatched: Array<string> = [];
    const run = (next: OrchestratorMcpDelegateTaskInput) =>
      Effect.sync(() => dispatched.push(`${next.target?.providerInstanceId}`)).pipe(
        Effect.andThen(Effect.fail(busy)),
      );
    const request = { task: "Review it", clientRequestId: "req-1" } as never;
    const first = yield* Effect.flip(delegateRouted(scope, request, run, { roleSlug: "reviewer" }));
    expect(first.message).toContain("codex/gpt-5 → start_refused");
    expect(dispatched).toEqual(["claudeAgent", "codex"]);
    const replay = yield* Effect.flip(
      delegateRouted(scope, request, run, { roleSlug: "reviewer" }),
    );
    expect(replay.message).toContain("No usable target for role reviewer");
    expect(dispatched).toEqual(["claudeAgent", "codex"]);
    const store = yield* OrchStore;
    expect(yield* store.getRoute("command:mcp:ns:delegate-task:req-1")).toMatchObject({
      activeAttempt: 1,
      state: "refused",
    });
    expect(yield* store.activeCount("root")).toBe(0);
  }).pipe(Effect.provide(layer));
});

it.effect("refuses an unconfigured role whose inherited model excludeModels rules out", () => {
  const { layer } = harness([freshClaude, codex]);
  return Effect.gen(function* () {
    yield* setup([]);
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const run = (next: OrchestratorMcpDelegateTaskInput) => {
      seen.push(next);
      return Effect.succeed(resultOf("task-u", "child-u"));
    };
    for (const excludeModels of [["gpt-5"], ["codex/gpt-5"]]) {
      const refused = yield* Effect.flip(
        delegateRouted(scope, { task: "Review it" } as never, run, {
          roleSlug: "reviewer",
          excludeModels,
        }),
      );
      expect(refused).toMatchObject({ code: "invalid_request" });
      expect(refused.message).toContain("would inherit codex/gpt-5");
    }
    expect(seen).toHaveLength(0);
    expect(yield* (yield* OrchStore).activeCount("root")).toBe(0);
    const allowed = yield* delegateRouted(scope, { task: "Review it" } as never, run, {
      roleSlug: "reviewer",
      excludeModels: ["claude-opus"],
    });
    expect(allowed.route).toMatchObject({ via: "unconfigured", target: null });
    expect(seen).toHaveLength(1);
  }).pipe(Effect.provide(layer));
});

it.effect("refuses with every skip reason when no entry is usable", () => {
  const { layer, routing } = harness([claude]);
  routing.capable = [];
  return Effect.gen(function* () {
    yield* setup([opus, gpt]);
    const failure = yield* Effect.flip(
      forkDelegate(scope, { task: "Review it", role: "review" } as never, () =>
        Effect.succeed(resultOf("never", "never")),
      ),
    );
    expect(failure).toMatchObject({ code: "invalid_request" });
    expect(failure.message).toContain("No usable target for role reviewer");
    expect(failure.message).toContain("claudeAgent/claude-opus → not_orchestration_capable");
    expect(failure.message).toContain("codex/gpt-5 → instance_missing");
    const store = yield* OrchStore;
    expect(yield* store.activeCount("root")).toBe(0);
  }).pipe(Effect.provide(layer));
});

const ORIGIN = delegateRequestKey("ns", "req-1", false);

const singleSlot = Effect.gen(function* () {
  const store = yield* OrchStore;
  applyMode(yield* store.putMode("root", { enabled: true, maxActive: 1, source: "owner" }, null));
});

/** Upstream's receipt: one child per client request id, and a refused start leaves none. */
const upstream = (refuse: (next: OrchestratorMcpDelegateTaskInput) => boolean) => {
  const children = new Map<string, string>();
  const dispatched: Array<string> = [];
  const run = (next: OrchestratorMcpDelegateTaskInput) =>
    Effect.gen(function* () {
      const id = next.clientRequestId!;
      dispatched.push(`${next.target?.providerInstanceId}:${id}`);
      const known = children.get(id);
      if (known !== undefined) return resultOf(`task-${known}`, known);
      if (refuse(next)) return yield* busy;
      const child = `child-${children.size}`;
      children.set(id, child);
      return resultOf(`task-${child}`, child);
    });
  return { children, dispatched, run };
};

it.effect(
  "replays a failed-over request on its recorded attempt after Orchestration Mode is turned off",
  () => {
    const { layer } = harness([freshClaude, codex]);
    return Effect.gen(function* () {
      yield* setup([opus, gpt]);
      const store = yield* OrchStore;
      const fake = upstream((next) => next.target?.providerInstanceId === "claudeAgent");
      const request = { task: "Review it", clientRequestId: "req-1" } as never;
      const first = yield* delegateRouted(scope, request, fake.run, { roleSlug: "reviewer" });
      expect(first.result.childThreadId).toBe("child-0");
      applyMode(
        yield* store.putMode(
          "root",
          { enabled: false, source: "owner" },
          (yield* store.getMode("root"))!.revision,
        ),
      );
      const replay = yield* delegateRouted(scope, request, fake.run, { roleSlug: "reviewer" });
      expect(replay.result.childThreadId).toBe("child-0");
      expect(fake.children.size).toBe(1);
      expect(fake.dispatched.at(-1)).toBe(`codex:${failoverClientRequestId(ORIGIN, 1)}`);
    }).pipe(Effect.provide(layer));
  },
);

const failingRelease = Layer.effect(
  OrchStore,
  Effect.map(Effect.service(OrchStore), (store) =>
    OrchStore.of({
      ...store,
      releaseReservation: () => Effect.fail(new OrchStoreError({ message: "crashed" })),
    }),
  ),
).pipe(Layer.provide(layerMemory));

it.effect(
  "frees a start-refused attempt's slot with its refusal, so the fallback runs at a limit of one",
  () => {
    const { layer } = harness([freshClaude, codex], "full-access", failingRelease);
    return Effect.gen(function* () {
      yield* setup([opus, gpt]);
      yield* singleSlot;
      const fake = upstream((next) => next.target?.providerInstanceId === "claudeAgent");
      const request = { task: "Review it", clientRequestId: "req-1" } as never;
      const done = yield* delegateRouted(scope, request, fake.run, { roleSlug: "reviewer" });
      expect(done.result.childThreadId).toBe("child-0");
      expect(fake.dispatched).toEqual([
        "claudeAgent:req-1",
        `codex:${failoverClientRequestId(ORIGIN, 1)}`,
      ]);
    }).pipe(Effect.provide(layer));
  },
);

it.effect("releases a slot a refused attempt still holds before the next attempt reserves", () => {
  const { layer } = harness([freshClaude, codex]);
  return Effect.gen(function* () {
    yield* setup([opus, gpt]);
    const store = yield* OrchStore;
    const reservation = {
      id: "stale",
      rootThreadId: "root",
      parentThreadId: "root",
      kind: "local_delegate" as const,
      requestKey: ORIGIN,
      requestNamespace: "ns",
      clientRequestId: "req-1",
    };
    yield* store.reserve(reservation, 24);
    yield* store.claimRoute(
      {
        originCommandId: ORIGIN,
        rootThreadId: "root",
        activeAttempt: 0,
        activeClientRequestId: "req-1",
        activeCommandId: ORIGIN,
        activeReservationId: "stale",
        targetJson: JSON.stringify(opus),
        routeJson: JSON.stringify({
          roleSlug: "reviewer",
          via: "reviewer",
          entryIndex: 0,
          target: opus,
          skipped: [],
        }),
      },
      null,
    );
    yield* store.refuseRoute(
      ORIGIN,
      0,
      JSON.stringify([{ ...opus, reason: "start_refused", detail: "busy" }]),
    );
    yield* store.reserve(reservation, 24);
    expect((yield* store.getReservation("stale"))?.state).toBe("reserved");
    yield* singleSlot;
    const fake = upstream(() => false);
    const request = { task: "Review it", clientRequestId: "req-1" } as never;
    const done = yield* delegateRouted(scope, request, fake.run, { roleSlug: "reviewer" });
    expect(done.result.childThreadId).toBe("child-0");
    expect(fake.dispatched).toEqual([`codex:${failoverClientRequestId(ORIGIN, 1)}`]);
    expect(yield* store.getReservation("stale")).toMatchObject({
      state: "released",
      releaseReason: "refused",
    });
  }).pipe(Effect.provide(layer));
});

it.effect("matches a refused target by catalog slug, so an alias of it is skipped too", () => {
  const aliased = {
    ...freshClaude,
    models: freshClaude.models.map((model) => ({ ...model, aliases: ["opus"] })),
  } as typeof freshClaude;
  const { layer } = harness([aliased, codex]);
  return Effect.gen(function* () {
    yield* setup([{ providerInstanceId: "claudeAgent", model: "Opus" }, opus, gpt]);
    const fake = upstream((next) => next.target?.providerInstanceId === "claudeAgent");
    const request = { task: "Review it", clientRequestId: "req-1" } as never;
    const done = yield* delegateRouted(scope, request, fake.run, { roleSlug: "reviewer" });
    expect(done.result.childThreadId).toBe("child-0");
    expect(fake.dispatched).toEqual([
      "claudeAgent:req-1",
      `codex:${failoverClientRequestId(ORIGIN, 1)}`,
    ]);
    expect(done.route).toMatchObject({ entryIndex: 2 });
  }).pipe(Effect.provide(layer));
});

it.effect(
  "replays a committed fallback whose terminal reservation was pruned while the tree is full",
  () => {
    const { layer, world } = harness([freshClaude, codex]);
    return Effect.gen(function* () {
      yield* setup([opus, gpt]);
      yield* singleSlot;
      const store = yield* OrchStore;
      const fake = upstream((next) => next.target?.providerInstanceId === "claudeAgent");
      const request = { task: "Review it", clientRequestId: "req-1" } as never;
      const first = yield* delegateRouted(scope, request, fake.run, { roleSlug: "reviewer" });
      expect(first.result.childThreadId).toBe("child-0");
      const fallbackId = failoverClientRequestId(ORIGIN, 1);
      world.receipts.add(delegateRequestKey("ns", fallbackId, false));
      yield* store.releaseByChild({ threadId: "child-0" }, "terminal");
      yield* store.markEnded("child-0", "2026-01-01T00:00:00.000Z");
      expect(yield* store.pruneReleased("9999-01-01T00:00:00.000Z")).toBeGreaterThan(0);
      yield* forkDelegate(scope, { task: "Other work" } as never, () =>
        Effect.succeed(resultOf("task-other", "child-other")),
      );
      expect(yield* store.activeCount("root")).toBe(1);
      const replay = yield* delegateRouted(scope, request, fake.run, { roleSlug: "reviewer" });
      expect(replay.result.childThreadId).toBe("child-0");
      expect(fake.dispatched.at(-1)).toBe(`codex:${fallbackId}`);
      expect(fake.children.size).toBe(1);
    }).pipe(Effect.provide(layer));
  },
);

const WORKSPACE = "/projects/ws";

/** `current` names `global-model` on the machine and `workspace-model` in the caller's folder. */
const aliasedCodex = (() => {
  const base = fakeProvider({ instanceId: "codex", driver: "codex", models: ["global-model"] });
  const model = (slug: string) => ({
    slug,
    name: slug,
    isCustom: false,
    capabilities: null,
    aliases: ["current"],
  });
  return {
    ...base,
    models: [model("global-model")],
    workspaceSnapshots: [
      {
        cwd: WORKSPACE,
        checkedAt: "2026-12-01T00:00:00.000Z",
        slashCommands: [],
        skills: [],
        models: [model("workspace-model")],
      },
    ],
  } as unknown as typeof base;
})();

const workspaceHarness = (providers: ReadonlyArray<ReturnType<typeof fakeProvider>>) => {
  const world = new FakeWorld();
  world.add("root");
  const routing = new FakeRouting(providers);
  const inWorkspace = Layer.effect(
    ThreadManagementService.ThreadManagementService,
    Effect.map(Effect.service(ThreadManagementService.ThreadManagementService), (threads) => ({
      ...threads,
      getThreadShell: (id: Parameters<typeof threads.getThreadShell>[0]) =>
        threads.getThreadShell(id).pipe(
          Effect.map((shell) =>
            shell == null
              ? shell
              : ({
                  ...shell,
                  worktreePath: WORKSPACE,
                  modelSelection: { instanceId: "codex", model: "current" },
                } as typeof shell),
          ),
        ),
    })),
  ).pipe(Layer.provide(world.layer));
  return {
    world,
    layer: Layer.mergeAll(layerWithRoots(["root"]), inWorkspace, routing.layer()),
  };
};

it.effect(
  "refuses an inherited alias that excludeModels rules out in the caller's workspace",
  () => {
    const { layer } = workspaceHarness([aliasedCodex]);
    return Effect.gen(function* () {
      yield* setup([]);
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      const refused = yield* Effect.flip(
        delegateRouted(
          scope,
          { task: "Review it" } as never,
          (next) => {
            seen.push(next);
            return Effect.succeed(resultOf("task-u", "child-u"));
          },
          { roleSlug: "reviewer", excludeModels: ["workspace-model"] },
        ),
      );
      expect(refused.message).toContain("would inherit codex/current");
      expect(seen).toHaveLength(0);
    }).pipe(Effect.provide(layer));
  },
);

it.effect(
  "records a refused alias by its workspace slug, so the next attempt reaches the fallback",
  () => {
    const { layer } = workspaceHarness([aliasedCodex, freshClaude]);
    return Effect.gen(function* () {
      yield* setup([{ providerInstanceId: "codex", model: "current" }, opus]);
      const fake = upstream((next) => next.target?.providerInstanceId === "codex");
      const request = { task: "Review it", clientRequestId: "req-1" } as never;
      const done = yield* delegateRouted(scope, request, fake.run, { roleSlug: "reviewer" });
      expect(done.result.childThreadId).toBe("child-0");
      expect(fake.dispatched).toEqual([
        "codex:req-1",
        `claudeAgent:${failoverClientRequestId(ORIGIN, 1)}`,
      ]);
      const route = yield* (yield* OrchStore).getRoute(ORIGIN);
      expect(JSON.parse(route!.failedJson)).toEqual([
        expect.objectContaining({ providerInstanceId: "codex", model: "workspace-model" }),
      ]);
    }).pipe(Effect.provide(layer));
  },
);

const callerScope = (threadId: string) =>
  ({
    ...scope,
    thread: { ...scope.thread, threadId },
  }) as unknown as McpInvocationContext.McpInvocationScope;

const asFanout = (threadId: string, roleSlug: string, depth = 1, parentThreadId = "root") =>
  Effect.gen(function* () {
    yield* (yield* OrchStore).upsertMember({
      threadId,
      rootThreadId: "root",
      parentThreadId,
      depth,
      kind: "subagent",
      roleSlug,
      roleSource: "orch_delegate",
      source: "delegate",
    });
    putMember(threadId, {
      rootThreadId: "root",
      depth,
      kind: "subagent",
      parentThreadId,
      roleSlug,
    });
  });

it.effect(
  "refuses a worker part before routing for the root and a lead, then routes it for its fan-out",
  () => {
    const { layer, world } = harness([freshClaude, codex]);
    world.child("root", "lead", "task-lead");
    world.child("root", "fan", "task-fan");
    return Effect.gen(function* () {
      resetRolesSnapshotForTests();
      resetLiveRolesForTests();
      const roles = yield* (yield* OrchStore).listRoles();
      yield* saveRole("mechanical-implementer", {
        chain: [opus],
        expectedRevision: roles.find((role) => role.slug === "mechanical-implementer")!.revision,
      });
      yield* asFanout("lead", "lead");
      yield* asFanout("fan", "fanout-orchestrator");
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      const run = (next: OrchestratorMcpDelegateTaskInput) => {
        seen.push(next);
        return Effect.succeed(resultOf("task-part", "child-part"));
      };
      const request = (id: string) => ({ task: "Apply it", clientRequestId: id }) as never;
      const options = { roleSlug: "mechanical-implementer" };
      for (const threadId of ["root", "lead"]) {
        const refusal = yield* delegateRouted(
          callerScope(threadId),
          request(`refused-${threadId}`),
          run,
          options,
        ).pipe(Effect.flip);
        expect(refusal.message, threadId).toContain(
          "is the worker part of `fanout-orchestrator`; only a fanout-orchestrator launches it.",
        );
        expect(
          yield* (yield* OrchStore).getRoute(`command:mcp:ns:delegate-task:refused-${threadId}`),
        ).toBeNull();
      }
      expect(seen).toHaveLength(0);
      const launched = yield* delegateRouted(callerScope("fan"), request("part-1"), run, options);
      expect(launched.route).toMatchObject({ roleSlug: "mechanical-implementer", target: opus });
      expect(seen).toHaveLength(1);
      expect(yield* routeOfMember("child-part")).toMatchObject({
        roleSlug: "mechanical-implementer",
      });
    }).pipe(Effect.provide(layer));
  },
);

it.effect("refuses a fan-out below depth 2 and a fan-out at the last depth before routing", () => {
  const { layer, world } = harness([freshClaude, codex]);
  world.child("root", "fan", "task-fan");
  world.child("fan", "shard", "task-shard");
  world.child("root", "mid", "task-mid");
  world.child("mid", "deep", "task-deep");
  return Effect.gen(function* () {
    resetRolesSnapshotForTests();
    resetLiveRolesForTests();
    yield* asFanout("fan", "fanout-orchestrator");
    yield* asFanout("shard", "fanout-orchestrator", 2, "fan");
    yield* asFanout("mid", "lead");
    yield* asFanout("deep", "lead", 2, "mid");
    const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
    const run = (next: OrchestratorMcpDelegateTaskInput) => {
      seen.push(next);
      return Effect.succeed(resultOf("task-part", "child-part"));
    };
    const options = { roleSlug: "fanout-orchestrator" };
    const nested = yield* delegateRouted(
      callerScope("shard"),
      { task: "Wave" } as never,
      run,
      options,
    ).pipe(Effect.flip);
    expect(nested.message).toContain("You are a fan-out; launch lanes as `mechanical-implementer`");
    const tooDeep = yield* delegateRouted(
      callerScope("deep"),
      { task: "Wave" } as never,
      run,
      options,
    ).pipe(Effect.flip);
    expect(tooDeep.message).toContain("a child here is at depth 3 of 3 and cannot delegate");
    expect(seen).toHaveLength(0);
    const fromRoot = yield* delegateRouted(scope, { task: "Wave" } as never, run, options);
    expect(fromRoot.route?.roleSlug).toBe("fanout-orchestrator");
    expect(seen).toHaveLength(1);
  }).pipe(Effect.provide(layer));
});

it.effect(
  "routes a depth-1 fan-out's shard, counts it against the cap, and refuses it at depth limit 2",
  () => {
    const { layer, world } = harness([freshClaude, codex]);
    world.child("root", "fan", "task-fan");
    return Effect.gen(function* () {
      resetRolesSnapshotForTests();
      resetLiveRolesForTests();
      const store = yield* OrchStore;
      yield* asFanout("fan", "fanout-orchestrator");
      const seen: Array<OrchestratorMcpDelegateTaskInput> = [];
      const run = (next: OrchestratorMcpDelegateTaskInput) => {
        seen.push(next);
        return Effect.succeed(resultOf("task-shard", "child-shard"));
      };
      const options = { roleSlug: "fanout-orchestrator" };
      const shard = yield* delegateRouted(
        callerScope("fan"),
        { task: "Shard", clientRequestId: "shard-1" } as never,
        run,
        options,
      );
      expect(shard.route?.roleSlug).toBe("fanout-orchestrator");
      expect(seen).toHaveLength(1);
      expect(yield* store.liveReservations("root")).toHaveLength(1);
      applyMode(
        yield* store.putMode(
          "root",
          { enabled: true, maxDepth: 2, source: "owner" },
          (yield* store.getMode("root"))!.revision,
        ),
      );
      const refused = yield* delegateRouted(
        callerScope("fan"),
        { task: "Shard", clientRequestId: "shard-2" } as never,
        run,
        options,
      ).pipe(Effect.flip);
      expect(refused.message).toContain("a child here is at depth 2 of 2 and cannot delegate");
      expect(seen).toHaveLength(1);
    }).pipe(Effect.provide(layer));
  },
);
