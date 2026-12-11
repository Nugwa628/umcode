import * as NodeSqlite from "node:sqlite";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import {
  ProviderInstanceId,
  ProviderInteractionMode,
  RuntimeMode,
  ThreadId,
  type ServerProvider,
  type ServerSettings as ServerSettingsShape,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import * as McpToolAccessTestkit from "../../mcp/McpToolAccess.testkit.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { applyMode } from "./membership.ts";
import { openFallback, resetForTests } from "./membershipCache.ts";
import { resetBarriers } from "./admission.ts";
import { layerFromSql, layerMemory, OrchStore } from "./store.ts";
import { resetTreeCacheForTests } from "./treeCache.ts";

/** An in-memory store with the migration-seeded role guidelines removed, for tests of guideline mechanics. */
export const layerMemoryBare = Layer.effectDiscard(
  Effect.gen(function* () {
    yield* OrchStore;
    const sql = yield* SqlClient.SqlClient;
    yield* sql`DELETE FROM fork_orch_role_guidelines`;
  }),
).pipe(
  Layer.provideMerge(layerFromSql()),
  Layer.provideMerge(NodeSqliteClient.layer({ filename: ":memory:" })),
);

/** An in-memory store whose given threads are enabled roots, in the store and in the sync cache. */
export const layerWithRoots = (
  threadIds: ReadonlyArray<string>,
  base: typeof layerMemory = layerMemory,
) =>
  Layer.effectDiscard(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      resetForTests();
      resetTreeCacheForTests();
      resetBarriers();
      for (const threadId of threadIds) {
        const mode = yield* store.putMode(threadId, { enabled: true, source: "owner" }, null);
        applyMode(mode);
      }
    }),
  ).pipe(Layer.provideMerge(base));

export interface FakeTask {
  readonly id: string;
  readonly childThreadId: string | null;
  status: string;
  cancelledRunId?: string | null;
  readonly remote?: boolean;
  disposed?: boolean;
  startedAt?: string | DateTime.Utc | undefined;
  completedAt?: string | DateTime.Utc | null | undefined;
  updatedAt?: string | DateTime.Utc | undefined;
}

export interface FakeThread {
  readonly id: string;
  readonly parent: string | null;
  relationship: "subagent" | null;
  runtimeMode: RuntimeMode;
  interactionMode: ProviderInteractionMode;
  deleted: boolean;
  workflowRunId: string | null;
  tasks: Array<FakeTask>;
  forkedFromNode?: string | undefined;
  archived?: boolean | undefined;
}

/** A tiny mutable thread world behind a mocked ThreadManagementService. */
export class FakeWorld {
  readonly threads = new Map<string, FakeThread>();
  readonly receipts = new Set<string>();
  readonly sent: Array<{
    readonly threadId: string;
    readonly text: string;
    readonly commandId: string;
  }> = [];
  readonly calls: Array<string> = [];
  readonly events: Array<{ readonly sequence: number }> = [];
  /** Lookups that fail, as `method:threadId`. */
  readonly failing = new Set<string>();
  /** Checkout folders by thread id, as the thread shell's `worktreePath`. */
  readonly worktrees = new Map<string, string>();
  /** Thread shell `lastError` text by thread id. */
  readonly lastErrors = new Map<string, string>();
  /** Pending runtime request kind by thread id, as the thread shell's `pendingRuntimeRequest`. */
  readonly pendingRequests = new Map<string, string>();
  /** Thread ids reported by `listLiveRunThreadIds`. */
  readonly liveRunThreads = new Set<string>();
  readonly dispatched: Array<{ readonly type: string; readonly threadId: string } & object> = [];
  readonly stoppedTasks: Array<string> = [];
  /** Extra projection records by thread id, merged over the empty ones `getThreadRecords` returns. */
  readonly records = new Map<string, object>();
  /** Thread shell `lastErrorClass` by thread id. */
  readonly errorClasses = new Map<string, string>();
  dispatchFailures = 0;
  onDispatch: ((command: { readonly type: string }) => void) | undefined;
  sendFailures = 0;

  add(
    id: string,
    over: Partial<Omit<FakeThread, "id">> & { readonly parent?: string | null } = {},
  ): FakeThread {
    const parent = over.parent ?? null;
    const thread: FakeThread = {
      id,
      parent,
      relationship: over.relationship ?? (parent === null ? null : "subagent"),
      runtimeMode: over.runtimeMode ?? "full-access",
      interactionMode: over.interactionMode ?? "default",
      deleted: over.deleted ?? false,
      workflowRunId: over.workflowRunId ?? null,
      tasks: over.tasks ?? [],
      forkedFromNode: over.forkedFromNode,
      archived: over.archived,
    };
    this.threads.set(id, thread);
    return thread;
  }

  child(parent: string, id: string, taskId: string, over: Partial<Omit<FakeThread, "id">> = {}) {
    this.add(id, { ...over, parent });
    this.threads.get(parent)!.tasks.push({ id: taskId, childThreadId: id, status: "running" });
  }

  shellOf(id: ThreadId) {
    const thread = this.threads.get(id);
    if (thread === undefined) return null;
    const base = McpToolAccessTestkit.liveThreadShell(id, {
      runtimeMode: thread.runtimeMode,
      interactionMode: thread.interactionMode,
    });
    return {
      ...base,
      ...(this.worktrees.has(id) ? { worktreePath: this.worktrees.get(id) } : {}),
      ...(this.lastErrors.has(id) ? { lastError: this.lastErrors.get(id) } : {}),
      ...(this.errorClasses.has(id) ? { lastErrorClass: this.errorClasses.get(id) } : {}),
      ...(this.pendingRequests.has(id)
        ? { pendingRuntimeRequest: { kind: this.pendingRequests.get(id) } }
        : {}),
      deletedAt: thread.deleted ? base.createdAt : null,
      archivedAt: thread.archived === true ? base.createdAt : null,
      ...(thread.forkedFromNode === undefined
        ? {}
        : { forkedFrom: { type: "node", nodeId: thread.forkedFromNode } }),
      lineage: {
        rootThreadId: ThreadId.make(thread.parent ?? thread.id),
        parentThreadId: thread.parent === null ? null : ThreadId.make(thread.parent),
        relationshipToParent: thread.relationship,
      },
      ...(thread.workflowRunId === null
        ? {}
        : {
            workflowRun: { runId: thread.workflowRunId },
            lineage: {
              rootThreadId: ThreadId.make(thread.parent ?? thread.id),
              parentThreadId: thread.parent === null ? null : ThreadId.make(thread.parent),
              relationshipToParent: null,
              workflowStep: true,
            },
          }),
    } as never;
  }

  get layer() {
    const world = this;
    const fails = (method: string, id: string) =>
      world.failing.has(`${method}:${id}`)
        ? Effect.fail({ _tag: "ProjectionUnavailable", message: `${method} failed` } as never)
        : undefined;
    return Layer.mock(ThreadManagementService.ThreadManagementService)({
      getThreadShell: (id) => fails("getThreadShell", id) ?? Effect.succeed(world.shellOf(id)),
      listAppOwnedChildThreadIds: (id) =>
        fails("listAppOwnedChildThreadIds", id) ??
        Effect.succeed(
          [...world.threads.values()]
            .filter((thread) => thread.parent === id && thread.relationship === "subagent")
            .map((thread) => ThreadId.make(thread.id)),
        ),
      listLiveRunThreadIds: () =>
        Effect.succeed([...world.liveRunThreads].map((id) => ThreadId.make(id))),
      getThreadRecords: (id, fields) => {
        world.calls.push(`getThreadRecords:${id}:${(fields ?? []).join(",")}`);
        const failed = fails("getThreadRecords", id);
        if (failed !== undefined) return failed;
        const thread = world.threads.get(id);
        return Effect.succeed({
          thread: {},
          subagents: (thread?.tasks ?? []).map((task) => ({
            id: task.id,
            threadId: id,
            origin: "app_owned",
            status: task.status,
            cancelledRunId: task.cancelledRunId ?? null,
            title: task.id,
            childThreadId: task.childThreadId,
            ...(task.startedAt === undefined ? {} : { startedAt: task.startedAt }),
            ...(task.completedAt === undefined ? {} : { completedAt: task.completedAt }),
            ...(task.updatedAt === undefined ? {} : { updatedAt: task.updatedAt }),
            ...(task.remote === true
              ? {
                  remoteChild: {
                    environmentId: "environment:peer",
                    threadId: "peer-thread",
                    label: "peer",
                  },
                }
              : {}),
            completionDelivery: task.disposed === true ? { state: "disposed" } : undefined,
          })),
          providerTurns: [],
          plans: [],
          runs: [],
          turnItems: [],
          attempts: [],
          providerThreads: [],
          providerSessions: [],
          runtimeRequests: [],
          ...world.records.get(id),
        } as never);
      },
      streamStoredEventsFrom: (input) =>
        Stream.fromIterable(
          world.events.filter((event) => event.sequence > (input?.afterSequence ?? 0)),
        ) as never,
      dispatch: (command) => {
        world.onDispatch?.(command);
        world.dispatched.push(command as never);
        if (world.dispatchFailures > 0) {
          world.dispatchFailures -= 1;
          return Effect.fail({ _tag: "OrchestratorDispatchError", message: "no" } as never);
        }
        return Effect.succeed({ sequence: 1 } as never);
      },
      stopDelegatedTasks: (input) => {
        world.stoppedTasks.push(input.threadId);
        return Effect.succeed(undefined as never);
      },
      hasReceipt: (commandId) => Effect.succeed(world.receipts.has(commandId)),
      sendToThread: (input) => {
        if (world.sendFailures > 0) {
          world.sendFailures -= 1;
          return Effect.fail({ _tag: "SendFailed", message: "no" } as never);
        }
        world.sent.push({ threadId: input.threadId, text: input.text, commandId: input.commandId });
        return Effect.succeed({ delivery: "queued" } as never);
      },
    });
  }
}

type ProjectionRow = { id: string; payload: object; deleted?: boolean };

const writeProjection = (file: string, rows: ReadonlyArray<ProjectionRow>) => {
  const db = new NodeSqlite.DatabaseSync(file);
  db.exec(
    "CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT PRIMARY KEY, payload_json TEXT, deleted_at TEXT)",
  );
  db.exec("CREATE TABLE orchestration_v2_events (sequence INTEGER PRIMARY KEY)");
  const insert = db.prepare("INSERT INTO orchestration_v2_projection_threads VALUES (?, ?, ?)");
  for (const row of rows) insert.run(row.id, JSON.stringify(row.payload), row.deleted ? "x" : null);
  db.close();
};

export const withProjection = Effect.fn("withProjection")(
  function* <A, E, R>(
    rows: ReadonlyArray<ProjectionRow>,
    body: (path: string) => Effect.Effect<A, E, R>,
  ) {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-orch-proj-" });
    const file = path.join(directory, "state.sqlite");
    writeProjection(file, rows);
    const close = openFallback({ projectionPath: file, workflowsPath: undefined });
    return yield* body(file).pipe(Effect.ensuring(Effect.sync(close)));
  },
  Effect.provide(NodeServices.layer),
  Effect.scoped,
);

export interface FakeProviderInput {
  readonly instanceId: string;
  readonly driver?: string;
  readonly models?: ReadonlyArray<
    string | { readonly slug: string; readonly capabilities: unknown }
  >;
  readonly enabled?: boolean;
  readonly exhausted?: { readonly resetsAt: string; readonly modelIds?: ReadonlyArray<string> };
}

export const fakeProvider = (input: FakeProviderInput): ServerProvider =>
  ({
    instanceId: ProviderInstanceId.make(input.instanceId),
    driver: input.driver ?? "claudeAgent",
    enabled: input.enabled ?? true,
    installed: true,
    version: "test",
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: "2026-12-01T00:00:00.000Z",
    models: (input.models ?? []).map((model) =>
      typeof model === "string"
        ? { slug: model, name: model, isCustom: false, capabilities: null }
        : { slug: model.slug, name: model.slug, isCustom: false, capabilities: model.capabilities },
    ),
    slashCommands: [],
    skills: [],
    ...(input.exhausted === undefined
      ? {}
      : {
          usageLimits: {
            windows: [
              {
                id: "five-hour",
                kind: "session",
                label: "5h",
                usedPercent: 100,
                resetsAt: input.exhausted.resetsAt,
                ...(input.exhausted.modelIds === undefined
                  ? {}
                  : { modelIds: input.exhausted.modelIds }),
              },
            ],
          },
        }),
  }) as never;

/** Providers, orchestration adapters, project and settings for role routing, with refreshes recorded. */
export class FakeRouting {
  providers: Array<ServerProvider> = [];
  capable: Array<string> = [];
  /** What a refresh of an instance returns instead of the current list. */
  readonly onRefresh = new Map<string, () => Array<ServerProvider>>();
  readonly refreshed: Array<string> = [];

  constructor(providers: ReadonlyArray<ServerProvider> = []) {
    this.providers = [...providers];
    this.capable = providers.map((provider) => provider.instanceId);
  }

  layer(
    settings: Parameters<typeof ServerSettings.layerTest>[0] = {},
    changes: {
      readonly providers?: Stream.Stream<ReadonlyArray<ServerProvider>>;
      readonly settings?: Stream.Stream<ServerSettingsShape>;
    } = {},
  ) {
    const routing = this;
    const refresh = (instanceId: string) =>
      Effect.sync(() => {
        routing.refreshed.push(instanceId);
        const next = routing.onRefresh.get(instanceId);
        if (next !== undefined) routing.providers = next();
        return routing.providers;
      });
    return Layer.mergeAll(
      Layer.mock(ProviderRegistry.ProviderRegistry)({
        getProviders: Effect.sync(() => routing.providers),
        refreshInstance: (instanceId) => refresh(instanceId),
        refreshWorkspaceSnapshot: () => Effect.sync(() => routing.providers),
        streamChanges: changes.providers ?? Stream.never,
      }),
      Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({
        list: () => Effect.sync(() => routing.capable.map((id) => ProviderInstanceId.make(id))),
      }),
      Layer.mock(ProjectService.ProjectService)({
        getById: () => Effect.succeedNone,
        workspaceScanDirectory: (cwd) => Effect.succeed(cwd),
      }),
      changes.settings === undefined
        ? ServerSettings.layerTest(settings)
        : Layer.effect(
            ServerSettings.ServerSettingsService,
            Effect.gen(function* () {
              const service = yield* ServerSettings.ServerSettingsService;
              return { ...service, streamChanges: changes.settings! };
            }),
          ).pipe(Layer.provide(ServerSettings.layerTest(settings))),
    );
  }
}
