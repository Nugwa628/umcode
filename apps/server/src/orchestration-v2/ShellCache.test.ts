import { assert, describe, it } from "@effect/vitest";
import {
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2AppThread,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2Run,
} from "@t3tools/contracts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Tracer from "effect/Tracer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

import * as Sqlite from "../persistence/Sqlite.ts";
import { layerReaderDatabase } from "../persistence/testkit/SqliteRouting.ts";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionMaintenance from "./ProjectionMaintenance.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { makeShellCache } from "./shellCache.ts";

const layerOn = <E, R>(database: Layer.Layer<SqlClient.SqlClient, E, R>) =>
  Layer.mergeAll(
    EventSink.layer.pipe(
      Layer.provideMerge(
        Layer.merge(
          EventStore.layer,
          ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest)),
        ),
      ),
    ),
    ProjectionMaintenance.layer,
  ).pipe(Layer.provideMerge(database));
const layerMemory = layerOn(Sqlite.layerMemory);
const layerReaders = layerOn(layerReaderDatabase);

const driver = ProviderDriverKind.make("codex");
const providerInstanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId: providerInstanceId, model: "gpt-5" };

const appThread = (
  id: string,
  now: DateTime.Utc,
  overrides: Partial<OrchestrationV2AppThread> = {},
): OrchestrationV2AppThread => ({
  id: ThreadId.make(id),
  projectId: ProjectId.make("project"),
  title: "Thread",
  createdBy: "user",
  creationSource: "web",
  providerInstanceId,
  modelSelection,
  runtimeMode: "full-access",
  interactionMode: "default",
  branch: null,
  worktreePath: null,
  activeProviderThreadId: null,
  lineage: { rootThreadId: ThreadId.make(id), parentThreadId: null, relationshipToParent: null },
  forkedFrom: null,
  createdAt: now,
  updatedAt: now,
  archivedAt: null,
  deletedAt: null,
  settledOverride: null,
  settledAt: null,
  snoozedUntil: null,
  snoozedAt: null,
  lastVisitedAt: null,
  ...overrides,
});

const threadEvent = (
  type: "thread.created" | "thread.metadata-updated" | "thread.deleted",
  thread: OrchestrationV2AppThread,
  now: DateTime.Utc,
  suffix = "",
): OrchestrationV2DomainEvent => ({
  id: EventId.make(`${type}:${thread.id}:${thread.title}${suffix}`),
  type,
  threadId: thread.id,
  occurredAt: now,
  payload: thread,
});

const makeRun = (threadId: ThreadId, id: string, now: DateTime.Utc): OrchestrationV2Run => ({
  id: RunId.make(id),
  threadId,
  ordinal: 1,
  providerInstanceId,
  modelSelection,
  providerThreadId: null,
  userMessageId: MessageId.make(`message:${id}`),
  rootNodeId: NodeId.make(`node:${id}`),
  activeAttemptId: null,
  status: "running",
  requestedAt: now,
  startedAt: now,
  completedAt: null,
  checkpointId: null,
  contextHandoffId: null,
});

const runEvent = (
  type: "run.created" | "run.updated",
  run: OrchestrationV2Run,
  now: DateTime.Utc,
): OrchestrationV2DomainEvent => ({
  id: EventId.make(`${type}:${run.id}:${run.status}`),
  type,
  threadId: run.threadId,
  runId: run.id,
  nodeId: NodeId.make(`node:${run.id}`),
  driver,
  providerInstanceId,
  occurredAt: now,
  payload: run,
});

const turnItemEvent = (
  run: OrchestrationV2Run,
  ordinal: number,
  now: DateTime.Utc,
): OrchestrationV2DomainEvent => ({
  id: EventId.make(`item:${run.id}:${ordinal}`),
  type: "turn-item.updated",
  threadId: run.threadId,
  runId: run.id,
  nodeId: NodeId.make(`node:${run.id}`),
  driver,
  occurredAt: now,
  payload: {
    id: TurnItemId.make(`item:${run.id}:${ordinal}`),
    threadId: run.threadId,
    runId: run.id,
    nodeId: run.rootNodeId,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal,
    status: "completed",
    title: "command",
    startedAt: now,
    completedAt: now,
    updatedAt: now,
    type: "command_execution",
    input: "true",
  },
});

const providerThread = (
  id: string,
  appThreadId: ThreadId,
  now: DateTime.Utc,
): OrchestrationV2ProviderThread => ({
  id: ProviderThreadId.make(id),
  appThreadId,
  driver,
  providerInstanceId,
  providerSessionId: null,
  ownerNodeId: null,
  nativeThreadRef: null,
  nativeConversationHeadRef: null,
  lastRunOrdinal: 1,
  handoffIds: [],
  forkedFrom: null,
  status: "active",
  firstRunOrdinal: 1,
  createdAt: now,
  updatedAt: now,
});

const providerSession = (
  lastError: string | null,
  now: DateTime.Utc,
): OrchestrationV2ProviderSession => ({
  id: ProviderSessionId.make("shared-session"),
  driver,
  providerInstanceId,
  status: lastError === null ? "running" : "error",
  cwd: "/workspace",
  model: modelSelection.model,
  capabilities: CodexProviderCapabilitiesV2,
  extensionStatuses: [],
  createdAt: now,
  updatedAt: now,
  lastError,
});

/** The cached shell must equal an uncached read of the same rows. */
const assertFresh = Effect.fnUntraced(function* (threadId: ThreadId) {
  const store = yield* ProjectionStore.ProjectionStoreV2;
  const cached = yield* store.getThreadShell(threadId);
  const snapshot = yield* store.getShellSnapshot({ threadIds: [threadId] });
  const fresh =
    [...snapshot.threads, ...snapshot.archivedThreads].find((shell) => shell.id === threadId) ??
    null;
  assert.deepEqual(cached, fresh);
  return cached;
});

const countStatements = () => {
  let count = 0;
  const tracer = Tracer.make({
    span(options) {
      const span = new Tracer.NativeSpan(options);
      const end = span.end.bind(span);
      span.end = (endTime, exit) => {
        end(endTime, exit);
        if (typeof span.attributes.get("db.query.text") === "string") count += 1;
      };
      return span;
    },
  });
  return {
    get count() {
      return count;
    },
    trace: <A, E, R>(effect: Effect.Effect<A, E, R>) => effect.pipe(Effect.withTracer(tracer)),
  };
};

const pauseAt = (
  pattern: string,
  pause: Effect.Effect<void>,
): ((statement: Statement.Statement<unknown>) => Effect.Effect<Statement.Statement<unknown>>) => {
  let paused = false;
  return (statement) => {
    if (paused || !statement.compile()[0].includes(pattern)) return Effect.succeed(statement);
    paused = true;
    return Effect.as(pause, statement);
  };
};

describe("makeShellCache", () => {
  const a = ThreadId.make("a");
  const b = ThreadId.make("b");
  const c = ThreadId.make("c");

  it("refuses a read that began before an invalidation of what it read", () => {
    const cache = makeShellCache<string>(8);
    const read = cache.beginRead();
    cache.invalidate([a]);
    assert.isFalse(cache.insert(read, 0, a, { shell: "stale", threadIds: [a] }));
    cache.endRead(0);
    assert.isUndefined(cache.get(a));
    const next = cache.beginRead();
    assert.isTrue(cache.insert(next, 0, a, { shell: "fresh", threadIds: [a] }));
    cache.endRead(0);
    assert.equal(cache.get(a)?.shell, "fresh");
  });

  it("refuses a snapshot that predates the commit that invalidated it", () => {
    const cache = makeShellCache<string>(8);
    cache.invalidate([a], 7);
    const before = cache.beginRead();
    assert.isFalse(cache.insert(before, 6, a, { shell: "pre-commit", threadIds: [a] }));
    cache.endRead(6);
    const after = cache.beginRead();
    assert.isTrue(cache.insert(after, 7, a, { shell: "committed", threadIds: [a] }));
    cache.endRead(7);
    assert.equal(cache.get(a)?.shell, "committed");
  });

  it("evicts every shell that read an invalidated thread, and the least recently used past its limit", () => {
    const cache = makeShellCache<string>(2);
    const read = cache.beginRead();
    cache.insert(read, 0, a, { shell: "fork", threadIds: [a, b] });
    cache.insert(read, 0, b, { shell: "source", threadIds: [b] });
    cache.endRead(0);
    cache.invalidate([b]);
    assert.isUndefined(cache.get(a));
    assert.isUndefined(cache.get(b));

    const next = cache.beginRead();
    cache.insert(next, 0, a, { shell: "a", threadIds: [a] });
    cache.insert(next, 0, b, { shell: "b", threadIds: [b] });
    cache.get(a);
    cache.insert(next, 0, c, { shell: "c", threadIds: [c] });
    cache.endRead(0);
    assert.isUndefined(cache.get(b));
    assert.equal(cache.get(a)?.shell, "a");
    assert.equal(cache.get(c)?.shell, "c");
  });
});

it.effect("N events x M shell reads cost reader statements per event, not per read", () =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const thread = appThread("counted", now);
    yield* sink.write({ events: [threadEvent("thread.created", thread, now)] });
    const events = 5;
    const reads = 10;
    const perEvent: Array<number> = [];
    const unbatched = countStatements();
    for (let event = 0; event < events; event += 1) {
      const counter = countStatements();
      const renamed = { ...thread, title: `Title ${event}` };
      yield* sink.write({ events: [threadEvent("thread.metadata-updated", renamed, now)] });
      for (let read = 0; read < reads; read += 1) {
        const shell = yield* store.getThreadShell(thread.id).pipe(counter.trace);
        assert.equal(shell?.title, renamed.title);
      }
      perEvent.push(counter.count);
      yield* store.getShellSnapshot({ threadIds: [thread.id] }).pipe(unbatched.trace);
    }
    // Every event costs one read of the shell, whatever the number of readers.
    assert.isAbove(perEvent[0]!, 0);
    assert.deepEqual(
      perEvent,
      Array.from({ length: events }, () => perEvent[0]),
    );
    assert.isAtMost(perEvent[0]!, unbatched.count / events + 1);
  }).pipe(Effect.provide(layerMemory)),
);

it.effect("getThreadShells serves hits and reads only the misses, in one batch", () =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const threads = ["batch-a", "batch-b", "batch-c"].map((id) => appThread(id, now));
    yield* sink.write({
      events: threads.map((thread) => threadEvent("thread.created", thread, now)),
    });
    const [first, ...rest] = threads.map((thread) => thread.id);
    yield* store.getThreadShell(first!);
    const missing = ThreadId.make("batch-missing");

    const counter = countStatements();
    const shells = yield* store.getThreadShells([first!, ...rest, missing]).pipe(counter.trace);
    assert.deepEqual([...shells.keys()], [first!, ...rest]);
    for (const threadId of [first!, ...rest])
      assert.deepEqual(shells.get(threadId), yield* assertFresh(threadId));
    const batchCost = counter.count;
    assert.isAbove(batchCost, 0);

    const again = countStatements();
    const cached = yield* store.getThreadShells([first!, ...rest, missing]).pipe(again.trace);
    assert.equal(again.count, 0);
    assert.deepEqual(cached, shells);
  }).pipe(Effect.provide(layerMemory)),
);

it.effect("apply invalidates the threads each event family writes", () =>
  Effect.gen(function* () {
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const later = DateTime.add(now, { minutes: 1 });
    const thread = appThread("families", now);
    yield* store.apply(threadEvent("thread.created", thread, now));
    const changes = (event: OrchestrationV2DomainEvent) =>
      Effect.gen(function* () {
        const before = yield* assertFresh(thread.id);
        yield* store.apply(event);
        const after = yield* assertFresh(thread.id);
        assert.notDeepEqual(after, before, event.type);
      });
    const run = makeRun(thread.id, "families-run", now);
    yield* changes(threadEvent("thread.metadata-updated", { ...thread, title: "Renamed" }, now));
    yield* changes(runEvent("run.created", run, later));
    yield* changes(turnItemEvent(run, 1, later));
    yield* changes({
      id: EventId.make("families-message"),
      type: "message.updated",
      threadId: thread.id,
      occurredAt: later,
      payload: {
        id: MessageId.make("families-message"),
        threadId: thread.id,
        runId: null,
        nodeId: null,
        role: "user",
        text: "hello",
        attachments: [],
        streaming: false,
        createdBy: "user",
        creationSource: "web",
        createdAt: later,
        updatedAt: later,
      },
    });
    yield* changes(
      runEvent("run.updated", { ...run, status: "completed", completedAt: later }, later),
    );
  }).pipe(Effect.provide(layerMemory)),
);

it.effect("a provider thread moving between app threads invalidates both", () =>
  Effect.gen(function* () {
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const from = appThread("provider-from", now);
    const to = appThread("provider-to", now);
    yield* store.apply(threadEvent("thread.created", from, now));
    yield* store.apply(threadEvent("thread.created", to, now));
    const providerThreadUpdated = (appThreadId: ThreadId): OrchestrationV2DomainEvent => ({
      id: EventId.make(`provider-thread:${appThreadId}`),
      type: "provider-thread.updated",
      threadId: appThreadId,
      driver,
      occurredAt: now,
      payload: {
        ...providerThread("moving", appThreadId, now),
        pendingBackgroundTasks: [{ taskId: "task", kind: "command", runId: RunId.make("run") }],
      },
    });
    yield* store.apply(providerThreadUpdated(from.id));
    const fromBefore = yield* assertFresh(from.id);
    const toBefore = yield* assertFresh(to.id);
    yield* store.apply(providerThreadUpdated(to.id));
    assert.notDeepEqual(yield* assertFresh(from.id), fromBefore);
    assert.notDeepEqual(yield* assertFresh(to.id), toBefore);
  }).pipe(Effect.provide(layerMemory)),
);

it.effect("a provider thread owned by a child invalidates the parent's pending item", () =>
  Effect.gen(function* () {
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const parent = appThread("native-parent", now);
    const child = appThread("native-child", now);
    yield* store.apply(threadEvent("thread.created", parent, now));
    yield* store.apply(threadEvent("thread.created", child, now));
    const run = makeRun(parent.id, "native-parent-run", now);
    yield* store.apply(runEvent("run.created", run, now));
    const pending = turnItemEvent(run, 1, now);
    if (pending.type !== "turn-item.updated") return assert.fail("expected a turn item event");
    yield* store.apply({
      ...pending,
      payload: {
        ...pending.payload,
        status: "running",
        completedAt: null,
        providerThreadId: ProviderThreadId.make("pt-child"),
        type: "subagent",
        subagentId: NodeId.make("native-subagent"),
        origin: "provider_native",
        driver,
        providerInstanceId,
        childThreadId: child.id,
        prompt: "Look around",
        result: null,
      },
    });
    // A live run reports its own items; the pending list reads the ones a finished run left.
    yield* store.apply(
      runEvent("run.updated", { ...run, status: "completed", completedAt: now }, now),
    );
    const childThread = (instance: string): OrchestrationV2DomainEvent => ({
      id: EventId.make(`pt-child:${instance}`),
      type: "provider-thread.updated",
      threadId: child.id,
      driver,
      occurredAt: now,
      payload: {
        ...providerThread("pt-child", child.id, now),
        providerInstanceId: ProviderInstanceId.make(instance),
      },
    });
    yield* store.apply(childThread("codex-a"));
    const before = yield* assertFresh(parent.id);
    yield* store.apply(childThread("codex-b"));
    const after = yield* assertFresh(parent.id);
    assert.notDeepEqual(after, before);
  }).pipe(Effect.provide(layerMemory)),
);

it.effect("a provider session update invalidates every thread bound to it", () =>
  Effect.gen(function* () {
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const first = appThread("session-first", now);
    const second = appThread("session-second", now);
    for (const thread of [first, second]) {
      yield* store.apply(threadEvent("thread.created", thread, now));
      yield* store.apply({
        id: EventId.make(`session-attached:${thread.id}`),
        type: "provider-session.attached",
        threadId: thread.id,
        driver,
        occurredAt: now,
        payload: providerSession(null, now),
      });
    }
    const before = yield* assertFresh(first.id);
    yield* store.apply({
      id: EventId.make("session-failed"),
      type: "provider-session.updated",
      threadId: second.id,
      driver,
      occurredAt: now,
      payload: providerSession("Provider crashed", now),
    });
    const after = yield* assertFresh(first.id);
    assert.notDeepEqual(after, before);
  }).pipe(Effect.provide(layerMemory)),
);

it.effect("a change to a fork source invalidates the forks that read it", () =>
  Effect.gen(function* () {
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const source = appThread("fork-source", now);
    const run = makeRun(source.id, "fork-source-run", now);
    yield* store.apply(threadEvent("thread.created", source, now));
    yield* store.apply(runEvent("run.created", run, now));
    yield* store.apply(turnItemEvent(run, 1, now));
    yield* store.apply(
      runEvent("run.updated", { ...run, status: "completed", completedAt: now }, now),
    );
    const fork = appThread("fork", now, {
      forkedFrom: { type: "run", threadId: source.id, runId: run.id },
    });
    yield* store.apply(threadEvent("thread.created", fork, now));
    const before = yield* assertFresh(fork.id);
    yield* store.apply(turnItemEvent(run, 2, now));
    const after = yield* assertFresh(fork.id);
    assert.notDeepEqual(after, before);
  }).pipe(Effect.provide(layerMemory)),
);

it.effect("a provider batch's deferred thread touches reach the cached shell", () =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const now = yield* DateTime.now;
    const later = DateTime.add(now, { minutes: 5 });
    const thread = appThread("touched", now);
    const run = makeRun(thread.id, "touched-run", now);
    yield* sink.write({
      events: [threadEvent("thread.created", thread, now), runEvent("run.created", run, now)],
    });
    const before = yield* assertFresh(thread.id);
    yield* sink.withProviderBatch(sink.write({ events: [turnItemEvent(run, 1, later)] }));
    const after = yield* assertFresh(thread.id);
    assert.isTrue(DateTime.isGreaterThan(after!.updatedAt, before!.updatedAt));
  }).pipe(Effect.provide(layerMemory)),
);

it.effect("a read inside a write transaction never caches its uncommitted rows", () =>
  Effect.gen(function* () {
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const sql = yield* SqlClient.SqlClient;
    const now = yield* DateTime.now;
    const thread = appThread("rolled-back", now);
    yield* store.apply(threadEvent("thread.created", thread, now));
    yield* store.getThreadShell(thread.id);
    yield* sql
      .withTransaction(
        Effect.gen(function* () {
          yield* store.apply(
            threadEvent("thread.metadata-updated", { ...thread, title: "Uncommitted" }, now),
          );
          assert.equal((yield* store.getThreadShell(thread.id))?.title, "Uncommitted");
          return yield* Effect.fail("roll back" as const);
        }),
      )
      .pipe(Effect.flip);
    assert.equal((yield* assertFresh(thread.id))?.title, "Thread");
  }).pipe(Effect.provide(layerMemory)),
);

it.effect("a read between a commit's projection and its commit does not cache the old shell", () =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const thread = appThread("race-sequence", now);
    yield* sink.write({ events: [threadEvent("thread.created", thread, now)] });
    yield* store.getThreadShell(thread.id);
    const readerGo = yield* Deferred.make<void>();
    // Forked before the write, so it holds no transaction and reads committed rows on a reader.
    const reader = yield* Deferred.await(readerGo).pipe(
      Effect.andThen(store.getThreadShell(thread.id)),
      Effect.forkChild,
    );
    yield* sink
      .write({
        events: [threadEvent("thread.metadata-updated", { ...thread, title: "After" }, now)],
      })
      .pipe(
        Effect.provideService(
          Statement.CurrentTransformer,
          pauseAt(
            "INSERT INTO orchestration_v2_projection_metadata",
            Deferred.succeed(readerGo, undefined).pipe(
              Effect.andThen(Fiber.join(reader)),
              Effect.map((shell) => assert.equal(shell?.title, "Thread")),
              Effect.orDie,
            ),
          ),
        ),
      );
    assert.isTrue(yield* Deferred.isDone(readerGo));
    assert.equal((yield* assertFresh(thread.id))?.title, "After");
  }).pipe(Effect.provide(layerReaders)),
);

it.effect("a read that began before a commit does not cache what the commit replaced", () =>
  Effect.gen(function* () {
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const thread = appThread("race-epoch", now);
    yield* store.apply(threadEvent("thread.created", thread, now));
    const writerGo = yield* Deferred.make<void>();
    // Without a sequence, as an already committed writer invalidates; only the epoch guards it.
    const writer = yield* Deferred.await(writerGo).pipe(
      Effect.andThen(
        store.apply(threadEvent("thread.metadata-updated", { ...thread, title: "After" }, now)),
      ),
      Effect.forkChild,
    );
    const during = yield* store
      .getThreadShell(thread.id)
      .pipe(
        Effect.provideService(
          Statement.CurrentTransformer,
          pauseAt(
            "FROM orchestration_v2_projection_provider_threads",
            Deferred.succeed(writerGo, undefined).pipe(
              Effect.andThen(Fiber.join(writer)),
              Effect.orDie,
            ),
          ),
        ),
      );
    assert.equal(during?.title, "Thread");
    assert.equal((yield* assertFresh(thread.id))?.title, "After");
  }).pipe(Effect.provide(layerReaders)),
);

it.effect("a read between a standalone apply's invalidation and its write is evicted after", () =>
  Effect.gen(function* () {
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const thread = appThread("race-standalone", now);
    yield* store.apply(threadEvent("thread.created", thread, now));
    yield* store
      .apply(threadEvent("thread.metadata-updated", { ...thread, title: "After" }, now))
      .pipe(
        Effect.provideService(
          Statement.CurrentTransformer,
          pauseAt(
            "INSERT INTO orchestration_v2_projection_threads",
            store.getThreadShell(thread.id).pipe(
              Effect.map((shell) => assert.equal(shell?.title, "Thread")),
              Effect.orDie,
            ),
          ),
        ),
      );
    assert.equal((yield* assertFresh(thread.id))?.title, "After");
  }).pipe(Effect.provide(layerReaders)),
);

it.effect("purging deleted threads leaves no cached shell stale", () =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
    const now = yield* DateTime.now;
    const source = appThread("purge-source", now);
    const run = makeRun(source.id, "purge-source-run", now);
    const fork = appThread("purge-fork", now, {
      forkedFrom: { type: "run", threadId: source.id, runId: run.id },
    });
    const deleted = appThread("purge-deleted", now);
    const deletedRun = makeRun(deleted.id, "purge-deleted-run", now);
    yield* sink.write({
      events: [
        threadEvent("thread.created", source, now),
        runEvent("run.created", run, now),
        turnItemEvent(run, 1, now),
        runEvent("run.updated", { ...run, status: "completed", completedAt: now }, now),
        threadEvent("thread.created", fork, now),
        threadEvent("thread.created", deleted, now),
        runEvent("run.created", deletedRun, now),
        turnItemEvent(deletedRun, 1, now),
        threadEvent("thread.deleted", { ...source, deletedAt: now }, now),
        threadEvent("thread.deleted", { ...deleted, deletedAt: now }, now),
      ],
    });
    const threadIds = [source.id, fork.id, deleted.id];
    const before = yield* Effect.forEach(threadIds, (threadId) => assertFresh(threadId));
    assert.isNotNull(before[1]);
    assert.isAbove(yield* maintenance.purgeDeletedThread(deleted.id), 0);
    assert.equal(yield* maintenance.purgeDeletedThread(source.id), 0);
    yield* maintenance.pruneEventStore();
    for (const threadId of threadIds) yield* assertFresh(threadId);
  }).pipe(Effect.provide(layerMemory)),
);
