import { expect, it } from "@effect/vitest";
import {
  AuthOrchestrationReadScope,
  AuthTerminalReadScope,
  ThreadId,
  WsRpcGroup,
  type AuthEnvironmentScope,
} from "@t3tools/contracts";
import {
  FORK_ORCH_WS_METHODS,
  type ForkOrchStreamItem,
  type ForkOrchSubscribeInput,
} from "@t3tools/contracts/fork/orchestrationStream";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";
import * as TestClock from "effect/testing/TestClock";
import { RpcMessage, RpcSerialization, RpcServer, RpcTest } from "effect/rpc";

import * as RpcAuthorization from "../../auth/RpcAuthorization.ts";
import {
  RpcInstrumentation,
  rpcInstrumentationLayer,
} from "../../observability/RpcInstrumentation.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { withOutputWindow } from "../../terminal/OutputProtocol.ts";
import { WS_RPC_SERVER_OPTIONS } from "../../ws.ts";
import { FrontsStore, FrontsStoreError } from "../fronts/store.ts";
import { makeFrontsFacade } from "./frontsFacade.ts";
import { putMember } from "./membershipCache.ts";
import { ForkOrchHub, makeLayer, type ForkOrchHubOptions } from "./opsHub.ts";
import { member, Phase3World } from "./phase3.testkit.ts";
import { resetPlanRuntimeForTests } from "./plan.ts";
import { resetLiveRolesForTests } from "./roles/cache.ts";
import { resetRolesSnapshotForTests } from "./roles/store.ts";
import { subscribeForkOrchestration } from "./rpc.ts";
import { OrchStore } from "./store.ts";
import { FakeRouting, layerMemoryBare, layerWithRoots } from "./testkit.ts";
import { upsertTodo } from "./todos.ts";
import { resetBurnForTests } from "./usage/burn.ts";

const ROOT = "thread:rpc-root";
const KID = "thread:rpc-kid";
const UNKNOWN = "thread:rpc-unknown";
const BROKEN = "thread:rpc-broken";

const tid = (id: string) => ThreadId.make(id);

const resetAll = () => {
  resetRolesSnapshotForTests();
  resetLiveRolesForTests();
  resetBurnForTests();
  resetPlanRuntimeForTests();
};

const setupWorld = (phase3: Phase3World, options: ForkOrchHubOptions = {}) => {
  const routing = new FakeRouting();
  const threadsLayer = Layer.effect(
    ThreadManagementService.ThreadManagementService,
    Effect.gen(function* () {
      const inner = yield* ThreadManagementService.ThreadManagementService;
      return {
        ...inner,
        getThreadRecords: (id, fields, filter) =>
          inner.getThreadRecords(id, fields, filter).pipe(
            Effect.map((records) => ({
              plans: [],
              attempts: [],
              ...records,
            })),
          ),
      };
    }),
  ).pipe(Layer.provide(phase3.layer));
  const orchStore = layerWithRoots([ROOT], layerMemoryBare);
  const frontsLayer = Layer.effect(FrontsStore, makeFrontsFacade).pipe(Layer.provide(orchStore));
  const base = Layer.mergeAll(orchStore, frontsLayer, threadsLayer, routing.layer());
  return makeLayer(options).pipe(Layer.provideMerge(base));
};

const addMember = (id: string, parent: string, taskId: string) =>
  Effect.gen(function* () {
    yield* member(id, parent, ROOT, { taskId });
    putMember(id, {
      rootThreadId: ROOT,
      depth: 1,
      kind: "subagent",
      parentThreadId: parent,
      roleSlug: null,
    });
  });

// Slice directly from WsRpcGroup so tests exercise its real RpcScopeAuthorization + RpcInstrumentation stack.
const ForkWsRpcGroup = WsRpcGroup.omit(
  ...[...WsRpcGroup.requests.keys()].filter(
    (
      tag,
    ): tag is Exclude<
      keyof typeof RpcAuthorization.RPC_REQUIRED_SCOPES,
      typeof FORK_ORCH_WS_METHODS.subscribe
    > => tag !== FORK_ORCH_WS_METHODS.subscribe,
  ),
).middleware(RpcInstrumentation);

const makeForkRpcClient = (
  scopes: ReadonlyArray<AuthEnvironmentScope>,
  frontsOverride?: FrontsStore["Service"],
) =>
  Effect.gen(function* () {
    const hub = yield* ForkOrchHub;
    const fronts = frontsOverride ?? (yield* FrontsStore);
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const handlers = ForkWsRpcGroup.toLayerHandler(FORK_ORCH_WS_METHODS.subscribe, (input) =>
      subscribeForkOrchestration(input, { hub, fronts, threads }),
    );
    return yield* RpcTest.makeClient(ForkWsRpcGroup).pipe(
      Effect.provide(
        Layer.mergeAll(handlers, RpcAuthorization.layer(scopes), rpcInstrumentationLayer),
      ),
    );
  });

const openStreamCollector = <E>(stream: Stream.Stream<ForkOrchStreamItem, E>) =>
  Effect.gen(function* () {
    const queue = yield* Queue.unbounded<ForkOrchStreamItem, E | string>();
    const fiber = yield* Effect.forkScoped(
      Stream.runForEach(stream, (item) => Queue.offer(queue, item)).pipe(
        Effect.catchCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.void
            : Queue.fail(queue, Cause.squash(cause) as E).pipe(Effect.asVoid),
        ),
      ),
    );
    return {
      take: () => Queue.take(queue),
      close: () => Fiber.interrupt(fiber),
    };
  });

it.effect("subscribes for bound + snapshot, then streams a delta on hub dirty mark", () => {
  resetAll();
  const phase3 = new Phase3World().idle(ROOT).working(KID);
  return Effect.gen(function* () {
    const hub = yield* ForkOrchHub;
    const store = yield* OrchStore;
    yield* addMember(KID, ROOT, "task-1");

    const client = yield* makeForkRpcClient([AuthOrchestrationReadScope]);
    const sub = yield* openStreamCollector(
      client[FORK_ORCH_WS_METHODS.subscribe]({
        roots: [{ threadId: tid(KID), interests: ["tree", "todos"] }],
        modes: false,
      }),
    );

    const bound = yield* sub.take();
    expect(bound).toEqual({ _tag: "bound", threadId: tid(KID), rootThreadId: tid(ROOT) });

    const snap = yield* sub.take();
    expect(snap._tag).toBe("snapshot");
    if (snap._tag !== "snapshot") return;
    expect(snap.rootThreadId).toBe(tid(ROOT));
    expect(snap.sections.todos).toEqual([]);

    yield* upsertTodo(store, ROOT, { id: "t-1", title: "Ship WS transport" });
    yield* hub.markDirty(ROOT, ["todos"]);

    const delta = yield* sub.take();
    expect(delta._tag).toBe("delta");
    if (delta._tag !== "delta") return;
    expect(delta.rootThreadId).toBe(tid(ROOT));
    expect(delta.rev).toBe(snap.rev + 1);
    expect(delta.todos?.upsert.map((item) => item.id)).toEqual(["t-1"]);

    yield* sub.close();
  }).pipe(Effect.scoped, Effect.provide(setupWorld(phase3)));
});

it.effect(
  "replays deltas from the ring without sending a snapshot when afterRev is in range",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const hub = yield* ForkOrchHub;
      const store = yield* OrchStore;
      const client = yield* makeForkRpcClient([AuthOrchestrationReadScope]);

      const first = yield* openStreamCollector(
        client[FORK_ORCH_WS_METHODS.subscribe]({
          roots: [{ threadId: tid(ROOT), interests: ["todos"] }],
          modes: false,
        }),
      );
      expect((yield* first.take())._tag).toBe("bound");
      const snap = yield* first.take();
      expect(snap._tag).toBe("snapshot");
      if (snap._tag !== "snapshot") return;

      yield* upsertTodo(store, ROOT, { id: "t-1", title: "First" });
      yield* hub.markDirty(ROOT, ["todos"]);
      const d1 = yield* first.take();
      expect(d1._tag).toBe("delta");

      yield* upsertTodo(store, ROOT, { id: "t-2", title: "Second" });
      yield* hub.markDirty(ROOT, ["todos"]);
      const d2 = yield* first.take();
      expect(d2._tag).toBe("delta");

      const resumed = yield* openStreamCollector(
        client[FORK_ORCH_WS_METHODS.subscribe]({
          roots: [{ threadId: tid(ROOT), interests: ["todos"], afterRev: snap.rev }],
          modes: false,
        }),
      );
      expect((yield* resumed.take())._tag).toBe("bound");
      const replayed1 = yield* resumed.take();
      const replayed2 = yield* resumed.take();
      expect(replayed1._tag).toBe("delta");
      expect(replayed2._tag).toBe("delta");
      if (replayed1._tag === "delta" && replayed2._tag === "delta") {
        expect(replayed1.rev).toBe(snap.rev + 1);
        expect(replayed2.rev).toBe(snap.rev + 2);
        expect(replayed1.todos?.upsert.map((item) => item.id)).toEqual(["t-1"]);
        expect(replayed2.todos?.upsert.map((item) => item.id)).toEqual(["t-2"]);
      }

      yield* resumed.close();
      yield* first.close();
    }).pipe(Effect.scoped, Effect.provide(setupWorld(phase3)));
  },
);

it.effect("delivers resync then snapshot when a slow client overflows the hub buffer", () => {
  resetAll();
  const phase3 = new Phase3World().idle(ROOT);
  return Effect.gen(function* () {
    const hub = yield* ForkOrchHub;
    const fronts = yield* FrontsStore;
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const store = yield* OrchStore;

    const responses = yield* Queue.unbounded<RpcMessage.FromServerEncoded>();
    const receive = yield* Deferred.make<Parameters<RpcServer.Protocol["Service"]["run"]>[0]>();
    const protocol = yield* RpcServer.Protocol.make((write) =>
      Effect.gen(function* () {
        yield* Deferred.succeed(receive, write);
        const serialization = yield* RpcSerialization.RpcSerialization;
        return {
          disconnects: yield* Queue.unbounded<number>(),
          send: (_clientId, response) => Queue.offer(responses, response),
          end: () => Effect.void,
          clientIds: Effect.succeed(new Set([0])),
          initialMessage: Effect.succeedNone,
          supportsAck: true,
          supportsTransferables: false,
          supportsSpanPropagation: false,
          supportsNotifications: true,
          codecFor: serialization.codecFor,
        };
      }),
    );

    const handlers = ForkWsRpcGroup.toLayerHandler(FORK_ORCH_WS_METHODS.subscribe, (input) =>
      subscribeForkOrchestration(input, { hub, fronts, threads }),
    );
    yield* RpcServer.make(ForkWsRpcGroup, WS_RPC_SERVER_OPTIONS).pipe(
      Effect.provide(
        Layer.mergeAll(
          handlers,
          RpcAuthorization.layer([AuthOrchestrationReadScope]),
          rpcInstrumentationLayer,
        ),
      ),
      Effect.provideService(RpcServer.Protocol, withOutputWindow(protocol)),
      Effect.forkScoped,
    );

    const write = yield* Deferred.await(receive);
    const input: ForkOrchSubscribeInput = {
      roots: [{ threadId: tid(ROOT), interests: ["todos"] }],
      modes: false,
    };
    yield* write(0, {
      _tag: "Request",
      id: "1",
      tag: FORK_ORCH_WS_METHODS.subscribe,
      payload: input,
      headers: [],
    });

    // The first chunk delivers initial bound + snapshot; hold Ack so the 8-chunk output window fills and stops pulling.
    const initial = yield* Queue.take(responses);
    expect(initial._tag).toBe("Chunk");
    if (initial._tag !== "Chunk") return;
    const initialItems = initial.values as ReadonlyArray<ForkOrchStreamItem>;
    expect(initialItems.map((item) => item._tag)).toEqual(["bound", "snapshot"]);
    const initialSnapshot = initialItems[1];
    if (initialSnapshot?._tag !== "snapshot") return;
    const baseRev = initialSnapshot.rev;

    // More deltas than the output window (8 chunks) plus the hub mailbox (2) can hold while stalled.
    const total = 14;
    for (let i = 1; i <= total; i += 1) {
      yield* upsertTodo(store, ROOT, { id: `overflow-${i}`, title: `Item ${i}` });
      yield* hub.markDirty(ROOT, ["todos"]);
      yield* TestClock.adjust(0);
      const snap = yield* hub.snapshot(ROOT, ["todos"]);
      expect(snap.rev).toBe(baseRev + i);
    }

    const received: Array<ForkOrchStreamItem> = [];
    while (!received.some((item) => item._tag === "snapshot")) {
      const next = yield* Queue.take(responses);
      expect(next._tag).toBe("Chunk");
      if (next._tag === "Chunk")
        received.push(...(next.values as ReadonlyArray<ForkOrchStreamItem>));
      yield* write(0, { _tag: "Ack", requestId: "1" });
    }
    const resyncAt = received.findIndex((item) => item._tag === "resync");
    expect(resyncAt).toBeGreaterThan(0);
    expect(resyncAt).toBeLessThan(total);
    received.slice(0, resyncAt).forEach((item, index) => {
      expect(item._tag).toBe("delta");
      if (item._tag === "delta") expect(item.rev).toBe(baseRev + 1 + index);
    });
    expect(received[resyncAt]).toEqual({ _tag: "resync", rootThreadId: tid(ROOT) });
    const recovered = received[resyncAt + 1];
    expect(recovered?._tag).toBe("snapshot");
    if (recovered?._tag === "snapshot") {
      expect(recovered.rev).toBe(baseRev + total);
      expect(recovered.sections.todos?.length).toBe(total);
    }

    yield* write(0, { _tag: "Interrupt", requestId: "1" });
    expect((yield* Queue.take(responses))._tag).toBe("Exit");
  }).pipe(
    Effect.scoped,
    Effect.provide(
      Layer.mergeAll(setupWorld(phase3, { subscriberBufferSize: 2 }), RpcSerialization.layerJson),
    ),
  );
});

it.effect(
  "streams initial and live fronts revisions, skips unknown threads and retries a failing fronts read with backoff",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT).idle(BROKEN);
    return Effect.gen(function* () {
      const hub = yield* ForkOrchHub;
      const realFronts = yield* FrontsStore;
      const store = yield* OrchStore;

      let failBroken = true;
      let brokenAttempts = 0;
      const frontsWithFailure: FrontsStore["Service"] = {
        ...realFronts,
        changes: (threadId) => {
          if (threadId !== BROKEN) return realFronts.changes(threadId);
          return Stream.suspend(() => {
            brokenAttempts += 1;
            return failBroken
              ? Stream.fail(new FrontsStoreError({ message: "simulated fronts read failure" }))
              : realFronts.changes(threadId);
          });
        },
      };

      const client = yield* makeForkRpcClient([AuthOrchestrationReadScope], frontsWithFailure);
      const sub = yield* openStreamCollector(
        client[FORK_ORCH_WS_METHODS.subscribe]({
          roots: [{ threadId: tid(ROOT), interests: ["todos"] }],
          modes: false,
          frontsThreadIds: [tid(ROOT), tid(UNKNOWN), tid(BROKEN), tid(ROOT)],
        }),
      );

      // Collect initial bound, snapshot, and the one healthy initial fronts revision while BROKEN is failing.
      const seenInitial: Array<ForkOrchStreamItem> = [];
      while (seenInitial.length < 3) {
        seenInitial.push(yield* sub.take());
      }
      expect(seenInitial.some((item) => item._tag === "bound")).toBe(true);
      expect(seenInitial.some((item) => item._tag === "snapshot")).toBe(true);
      const initialFronts = seenInitial.find((item) => item._tag === "fronts");
      expect(initialFronts).toEqual({ _tag: "fronts", threadId: tid(ROOT), revision: 1 });
      expect(brokenAttempts).toBe(1);

      yield* realFronts.upsert(ROOT, {
        id: "front-1",
        title: "Need owner input",
        state: "needs_owner",
        why: "Design decision",
        unparkCondition: "Owner replies",
        ref: undefined,
      });

      let sawFrontUpdate = false;
      let sawOpsDelta = false;
      yield* upsertTodo(store, ROOT, { id: "todo-after-front", title: "Still alive" });
      yield* hub.markDirty(ROOT, ["todos"]);

      while (!sawFrontUpdate || !sawOpsDelta) {
        const item = yield* sub.take();
        if (item._tag === "fronts") {
          expect(item.threadId).toBe(tid(ROOT));
          if (item.revision > 1) sawFrontUpdate = true;
        } else if (item._tag === "delta") {
          if (item.todos?.upsert.some((todo) => todo.id === "todo-after-front")) {
            sawOpsDelta = true;
          }
        }
      }

      expect(sawFrontUpdate).toBe(true);
      expect(sawOpsDelta).toBe(true);
      expect(brokenAttempts).toBe(1);

      // Advance past the first backoff while still failing, then recover and advance past the 2s retry.
      yield* TestClock.adjust(Duration.seconds(1));
      expect(brokenAttempts).toBe(2);

      failBroken = false;
      yield* TestClock.adjust(Duration.seconds(2));
      const recovered = yield* sub.take();
      expect(recovered).toEqual({ _tag: "fronts", threadId: tid(BROKEN), revision: 0 });
      expect(brokenAttempts).toBe(3);

      yield* sub.close();
    }).pipe(Effect.scoped, Effect.provide(setupWorld(phase3)));
  },
);

it.effect(
  "rejects callers lacking orchestration:read scope with EnvironmentAuthorizationError",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const client = yield* makeForkRpcClient([AuthTerminalReadScope]);
      const exit = yield* client[FORK_ORCH_WS_METHODS.subscribe]({
        roots: [{ threadId: tid(ROOT), interests: ["tree"] }],
        modes: false,
      }).pipe(Stream.runCollect, Effect.exit);

      expect(Exit.isFailure(exit)).toBe(true);
      if (Exit.isFailure(exit)) {
        const error = Cause.squash(exit.cause) as {
          readonly _tag?: string;
          readonly requiredScope?: string;
        };
        expect(error._tag).toBe("EnvironmentAuthorizationError");
        expect(error.requiredScope).toBe(AuthOrchestrationReadScope);
      }
    }).pipe(Effect.scoped, Effect.provide(setupWorld(phase3)));
  },
);

it.effect("creates one subscription span, not per-frame spans, under RpcInstrumentation", () => {
  resetAll();
  const phase3 = new Phase3World().idle(ROOT);
  const spanNames: Array<string> = [];
  const recorder = Tracer.make({
    span: (options) => {
      spanNames.push(options.name);
      return new Tracer.NativeSpan(options);
    },
  });

  return Effect.gen(function* () {
    const hub = yield* ForkOrchHub;
    const store = yield* OrchStore;
    const client = yield* makeForkRpcClient([AuthOrchestrationReadScope]);

    const sub = yield* openStreamCollector(
      client[FORK_ORCH_WS_METHODS.subscribe]({
        roots: [{ threadId: tid(ROOT), interests: ["todos"] }],
        modes: false,
      }),
    );
    expect((yield* sub.take())._tag).toBe("bound");
    expect((yield* sub.take())._tag).toBe("snapshot");

    for (let i = 1; i <= 3; i += 1) {
      yield* upsertTodo(store, ROOT, { id: `span-${i}`, title: `Span ${i}` });
      yield* hub.markDirty(ROOT, ["todos"]);
      expect((yield* sub.take())._tag).toBe("delta");
    }

    yield* sub.close();

    const rpcSpans = spanNames.filter(
      (name) => name === `ws.rpc.${FORK_ORCH_WS_METHODS.subscribe}`,
    );
    expect(rpcSpans).toHaveLength(1);
  }).pipe(
    Effect.scoped,
    Effect.provide(setupWorld(phase3)),
    Effect.provideService(Tracer.Tracer, recorder),
  );
});
