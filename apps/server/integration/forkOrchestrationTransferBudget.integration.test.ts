// @effect-diagnostics nodeBuiltinImport:off - Measures the real Node WebSocket transport.
import * as NodeHttp from "node:http";
import * as NodeHttpPlatform from "@effect/platform-node/NodeHttpPlatform";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeWS from "@effect/platform-node/NodeWS";
import { assert, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import {
  FORK_ORCH_WS_METHODS,
  ForkOrchRpcGroup,
  ForkOrchStreamItem,
  type ForkOrchDelta,
  type ForkOrchSubscribeInput,
} from "@t3tools/contracts/fork/orchestrationStream";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { HttpRouter, HttpServer } from "effect/http";
import { RpcClient, RpcSerialization, RpcServer } from "effect/rpc";
import * as Socket from "effect/socket/Socket";

import * as ThreadManagementService from "../src/orchestration-v2/ThreadManagementService.ts";
import { FrontsStore } from "../src/fork/fronts/store.ts";
import * as Bus from "../src/fork/orchestration/bus.ts";
import { makeFrontsFacade } from "../src/fork/orchestration/frontsFacade.ts";
import { flushTreePings, handleStoredEvent } from "../src/fork/orchestration/membership.ts";
import { putMember } from "../src/fork/orchestration/membershipCache.ts";
import { ForkOrchHub, makeLayer } from "../src/fork/orchestration/opsHub.ts";
import {
  endMember,
  member,
  Phase3World,
  seedTodos,
} from "../src/fork/orchestration/phase3.testkit.ts";
import { resetPlanRuntimeForTests } from "../src/fork/orchestration/plan.ts";
import { resetLiveRolesForTests } from "../src/fork/orchestration/roles/cache.ts";
import { resetRolesSnapshotForTests } from "../src/fork/orchestration/roles/store.ts";
import { subscribeForkOrchestration } from "../src/fork/orchestration/rpc.ts";
import { OrchStore } from "../src/fork/orchestration/store.ts";
import { FakeRouting, layerMemoryBare, layerWithRoots } from "../src/fork/orchestration/testkit.ts";
import { upsertTodo } from "../src/fork/orchestration/todos.ts";
import {
  noteBurnEvent,
  publishBurn,
  resetBurnForTests,
} from "../src/fork/orchestration/usage/burn.ts";
import { TREE_NODE_LIMIT, type OpsSection } from "../src/fork/orchestration/wire.ts";
import {
  FORK_ORCH_TRANSFER_BUDGET,
  forkOrchTransferViolations,
  formatForkOrchTransferReport,
  type ForkOrchTransferRun,
} from "./TransferBudgetReport.integration.ts";

const ROOT = "thread:fork-budget-root";
const LEADS = 8;
const MEMBERS = 400;
const KIDS_PER_LEAD = (MEMBERS - LEADS) / LEADS;
const DOCK_INTERESTS: ReadonlyArray<OpsSection> = [
  "mode",
  "summary",
  "tree",
  "roles",
  "todos",
  "holds",
  "flags",
];
const NOW = Date.parse("2026-12-10T12:00:00.000Z");
const QUIET_EPISODE_BASE = NOW - 60 * 60_000;
const FLAGGED_MEMBERS = 8;
const BUILD_PINGS = 10;
const NOOP_PINGS = 12;
const BLUEPRINT_NODE_DELTA_BYTES = 1_500;

const tid = (id: string) => ThreadId.make(id);
const decodeItem = Schema.decodeUnknownSync(ForkOrchStreamItem);

const rawText = (data: NodeWS.RawData): string =>
  Array.isArray(data)
    ? Buffer.concat(data).toString("utf8")
    : Buffer.isBuffer(data)
      ? data.toString("utf8")
      : Buffer.from(data).toString("utf8");

interface WireFrame {
  readonly item: ForkOrchStreamItem;
  readonly bytes: number;
}

interface WireClient {
  readonly name: string;
  readonly frames: Array<WireFrame>;
  readonly messageBytes: Array<number>;
  readonly signal: Queue.Queue<void>;
  readonly wantsModes: boolean;
  wireBytes: () => number;
  rootRev: number;
  modesRev: number;
}

const wireTotals = (client: WireClient, fromMessage: number, fromWire: number) => ({
  messages: client.messageBytes.length - fromMessage,
  decodedBytes: client.messageBytes.slice(fromMessage).reduce((sum, bytes) => sum + bytes, 0),
  wireBytes: client.wireBytes() - fromWire,
});

const openWireClient = Effect.fn("ForkBudget.openWireClient")(function* (
  url: string,
  name: string,
  input: ForkOrchSubscribeInput,
) {
  const client: WireClient = {
    name,
    frames: [],
    messageBytes: [],
    signal: yield* Queue.sliding<void>(1),
    wantsModes: input.modes,
    wireBytes: () => 0,
    rootRev: 0,
    modesRev: 0,
  };
  let openBytes = 0;
  let transport: { readonly bytesRead: number } | null = null;
  const layerWebSocketConstructor = Layer.succeed(
    Socket.WebSocketConstructor,
    (target, protocols) => {
      const socket = new NodeWS.WebSocket(target, protocols as string | Array<string> | undefined, {
        perMessageDeflate: true,
      });
      socket.once("open", () => {
        transport = (socket as unknown as { readonly _socket: { readonly bytesRead: number } })
          ._socket;
        openBytes = transport.bytesRead;
      });
      socket.on("message", (data) => {
        const text = rawText(data);
        client.messageBytes.push(Buffer.byteLength(text));
        const parsed: unknown = JSON.parse(text);
        for (const response of Array.isArray(parsed) ? parsed : [parsed]) {
          if (response._tag !== "Chunk") continue;
          for (const value of response.values as ReadonlyArray<unknown>) {
            const item = decodeItem(value);
            client.frames.push({ item, bytes: Buffer.byteLength(JSON.stringify(value)) });
            if (item._tag === "snapshot" || item._tag === "delta") client.rootRev = item.rev;
            if (item._tag === "modesSnapshot" || item._tag === "modes") client.modesRev = item.rev;
          }
        }
        Queue.offerUnsafe(client.signal, undefined);
      });
      return socket as unknown as globalThis.WebSocket;
    },
  );
  // The ping would time out when TestClock jumps past it before the loopback pong is read.
  const protocol = yield* Layer.build(
    RpcClient.layerProtocolSocket({ pingInterval: Duration.hours(1) }).pipe(
      Layer.provide(
        Socket.layerWebSocket(url, { openTimeout: "10 seconds" }).pipe(
          Layer.provide(layerWebSocketConstructor),
        ),
      ),
      Layer.provide(RpcSerialization.layerJson),
    ),
  );
  const rpc = yield* RpcClient.make(ForkOrchRpcGroup).pipe(Effect.provideContext(protocol));
  yield* rpc[FORK_ORCH_WS_METHODS.subscribe](input).pipe(Stream.runDrain, Effect.forkScoped);
  client.wireBytes = () => (transport?.bytesRead ?? 0) - openBytes;
  return client;
});

const awaitRevs = Effect.fn("ForkBudget.awaitRevs")(function* (
  client: WireClient,
  rootRev: number,
  modesRev: number,
) {
  while (client.rootRev < rootRev || (client.wantsModes && client.modesRev < modesRev)) {
    yield* Queue.take(client.signal);
  }
});

const deltasOf = (client: WireClient, from = 0) =>
  client.frames
    .slice(from)
    .flatMap((frame) =>
      frame.item._tag === "delta"
        ? [{ delta: frame.item as ForkOrchDelta, bytes: frame.bytes }]
        : [],
    );

const sum = (values: ReadonlyArray<number>) => values.reduce((total, value) => total + value, 0);
const max = (values: ReadonlyArray<number>) =>
  values.reduce((top, value) => Math.max(top, value), 0);

it.effect("reports the fork orchestration push-protocol wire budget", () => {
  resetRolesSnapshotForTests();
  resetLiveRolesForTests();
  resetBurnForTests();
  resetPlanRuntimeForTests();

  const world = new Phase3World().idle(ROOT, { title: "Orchestration root" });
  const builds = new Map<OpsSection, number>();
  const modesBuilds = { count: 0 };
  const routing = new FakeRouting();
  const threadsLayer = Layer.effect(
    ThreadManagementService.ThreadManagementService,
    Effect.gen(function* () {
      const inner = yield* ThreadManagementService.ThreadManagementService;
      return {
        ...inner,
        getThreadRecords: (id, fields, filter) =>
          inner
            .getThreadRecords(id, fields, filter)
            .pipe(Effect.map((records) => ({ plans: [], attempts: [], ...records }))),
      };
    }),
  ).pipe(Layer.provide(world.layer));
  const orchStore = layerWithRoots([ROOT], layerMemoryBare);
  const frontsLayer = Layer.effect(FrontsStore, makeFrontsFacade).pipe(Layer.provide(orchStore));
  const hubLayer = makeLayer({
    onSectionBuild: (_root, section) =>
      Effect.sync(() => void builds.set(section, (builds.get(section) ?? 0) + 1)),
    onModesBuild: () => Effect.sync(() => void (modesBuilds.count += 1)),
  }).pipe(
    Layer.provideMerge(Layer.mergeAll(orchStore, frontsLayer, threadsLayer, routing.layer())),
  );

  return Effect.gen(function* () {
    yield* TestClock.setTime(NOW);
    const hub = yield* ForkOrchHub;
    const store = yield* OrchStore;
    const fronts = yield* FrontsStore;
    const threads = yield* ThreadManagementService.ThreadManagementService;

    const leadIds = Array.from({ length: LEADS }, (_, index) => `thread:fork-budget-lead-${index}`);
    const kidIds = leadIds.flatMap((lead, leadIndex) =>
      Array.from(
        { length: KIDS_PER_LEAD },
        (_, index) => `thread:fork-budget-kid-${leadIndex}-${index}`,
      ),
    );
    const addLiveMember = (id: string, parent: string, depth: number, slug: string) =>
      Effect.gen(function* () {
        yield* member(id, parent, ROOT, {
          taskId: `task-${id}`,
          roleSlug: slug,
          roleSource: "delegate_role",
        });
        putMember(id, {
          rootThreadId: ROOT,
          depth,
          kind: "subagent",
          parentThreadId: parent,
          roleSlug: slug,
        });
      });
    for (const [index, lead] of leadIds.entries()) {
      world.idle(lead, { title: `Lead ${index}: coordinate workstream ${index}` });
      yield* addLiveMember(lead, ROOT, 1, "implementer");
    }
    for (const [index, kid] of kidIds.entries()) {
      const working = index % 5 === 0;
      const title = `Task ${index}: implement and verify change ${index}`;
      if (working) world.working(kid, { title });
      else world.idle(kid, { title });
      yield* addLiveMember(kid, leadIds[Math.floor(index / KIDS_PER_LEAD)]!, 2, "implementer");
    }
    yield* seedTodos(ROOT, 5, "root");
    for (const id of [...leadIds, ...kidIds.slice(0, 20)]) yield* seedTodos(id, 3);
    for (const [index, id] of kidIds.slice(0, FLAGGED_MEMBERS).entries()) {
      yield* store.todos.raiseFlag({
        threadId: id,
        kind: "quiet",
        episode: String(QUIET_EPISODE_BASE + index * 1_000),
        detail: { message: "No output for an hour" },
      });
    }

    const server = yield* Layer.build(
      HttpRouter.serve(
        RpcServer.layerHttp({ group: ForkOrchRpcGroup, path: "/ws", protocol: "websocket" }).pipe(
          Layer.provide(
            ForkOrchRpcGroup.toLayer({
              [FORK_ORCH_WS_METHODS.subscribe]: (input) =>
                subscribeForkOrchestration(input, { hub, fronts, threads }),
            }),
          ),
          Layer.provide(RpcSerialization.layerJson),
        ),
        { disableListenLog: true },
      ).pipe(
        Layer.provide(NodeHttpPlatform.layer),
        Layer.provideMerge(
          NodeHttpServer.layer(NodeHttp.createServer, {
            host: "127.0.0.1",
            port: 0,
            websocket: { perMessageDeflate: true },
          }),
        ),
      ),
    );
    const address = Context.get(server, HttpServer.HttpServer).address;
    if (!("port" in address)) return yield* Effect.die("Expected TCP server");
    const url = `ws://127.0.0.1:${address.port}/ws`;

    const settle = Effect.fn("ForkBudget.settle")(function* (clients: ReadonlyArray<WireClient>) {
      const rootRev = (yield* hub.snapshot(ROOT, DOCK_INTERESTS)).rev;
      const modes = yield* Stream.runHead(hub.subscribe({ roots: [], modes: true }));
      const first = Option.getOrThrow(modes);
      const modesRev = first._tag === "modesSnapshot" ? first.rev : 0;
      yield* Effect.forEach(clients, (client) => awaitRevs(client, rootRev, modesRev), {
        discard: true,
      });
      return rootRev;
    });

    const dockInput = (modes: boolean): ForkOrchSubscribeInput => ({
      roots: [{ threadId: tid(ROOT), interests: [...DOCK_INTERESTS] }],
      modes,
    });
    const dock = yield* openWireClient(url, "dock", dockInput(true));
    const second = yield* openWireClient(url, "second", dockInput(false));
    const clients = [dock, second];
    yield* settle(clients);

    const initialRoot = dock.frames.find((frame) => frame.item._tag === "snapshot");
    const initialModes = dock.frames.find((frame) => frame.item._tag === "modesSnapshot");
    assert.isDefined(initialRoot);
    assert.isDefined(initialModes);
    if (initialRoot?.item._tag !== "snapshot" || initialModes?.item._tag !== "modesSnapshot") {
      return yield* Effect.die("Expected initial snapshots");
    }
    const visibleTree = initialRoot.item.sections.tree ?? [];
    assert.equal(visibleTree.length, TREE_NODE_LIMIT);
    assert.equal(initialModes.item.members.length, MEMBERS);
    assert.isAbove((initialRoot.item.sections.flags ?? []).length, FLAGGED_MEMBERS - 1);
    const initialSync = wireTotals(dock, 0, 0);
    const initialSnapshotBytes = initialRoot.bytes;
    const modesSnapshotBytes = initialModes.bytes;

    const visibleKids = visibleTree
      .map((node) => node.threadId as string)
      .filter((id) => kidIds.includes(id));
    const hiddenKids = kidIds.filter((id) => !visibleKids.includes(id));
    assert.isAbove(hiddenKids.length, 0);

    let sequence = 0;
    const touch = (id: string) =>
      handleStoredEvent({
        sequence: (sequence += 1),
        commandId: null,
        event: {
          type: "run.updated",
          threadId: tid(id),
          occurredAt: DateTime.makeUnsafe(NOW),
          payload: { id: `run-${id}`, modelSelection: { instanceId: "claudeAgent", model: "m" } },
        },
      } as never);
    const toggle = (id: string) => {
      const shell = world.shellOf(id);
      if (shell?.activeRunId === null) world.working(id);
      else world.idle(id);
      return touch(id);
    };
    const burnTokens = new Map<string, number>();
    const burn = (id: string) =>
      Effect.sync(() => {
        const total = (burnTokens.get(id) ?? 0) + 4_000;
        burnTokens.set(id, total);
        noteBurnEvent(
          {
            type: "provider-turn.updated",
            threadId: tid(id),
            payload: {
              id: `pt-${id}`,
              runAttemptId: null,
              status: "completed",
              turnTokenUsage: { usageStatus: "complete", inputTokens: total, outputTokens: 500 },
            },
          } as never,
          ROOT,
        );
      });

    const afterInitial = {
      messages: dock.messageBytes.length,
      wire: dock.wireBytes(),
      frames: dock.frames.length,
      secondFrames: second.frames.length,
    };
    builds.clear();
    modesBuilds.count = 0;

    let spawned: string | undefined;
    for (let second_ = 1; second_ <= 60; second_ += 1) {
      yield* TestClock.adjust(Duration.seconds(1));
      if (second_ <= 40 && second_ % 2 === 1) {
        yield* toggle(visibleKids[(second_ * 7) % visibleKids.length]!);
      }
      if (second_ % 10 === 0) yield* toggle(hiddenKids[second_ % hiddenKids.length]!);
      if (second_ === 12 || second_ === 27 || second_ === 44) {
        yield* upsertTodo(store, visibleKids[second_]!, {
          id: `live-${second_}`,
          title: `Follow up on review ${second_}`,
        });
      }
      if (second_ === 18 || second_ === 52) {
        const target = visibleKids[40 + second_]!;
        yield* store.todos.raiseFlag({
          threadId: target,
          kind: "quiet",
          episode: String(NOW + second_ * 1_000),
          detail: { message: "No output for a minute" },
        });
        Bus.publish({ type: "ops", rootThreadId: ROOT, sections: ["flags", "tree", "holds"] });
      }
      if (second_ === 58) {
        yield* store.todos.clearFlags({ threadId: visibleKids[0]! });
        Bus.publish({ type: "ops", rootThreadId: ROOT, sections: ["flags", "tree", "holds"] });
      }
      if (second_ === 30) {
        spawned = "thread:fork-budget-spawned";
        world.working(spawned, { title: "Spawned: investigate failing check" });
        yield* addLiveMember(spawned, leadIds[0]!, 2, "implementer");
        Bus.publish({ type: "members", rootThreadId: ROOT, threadIds: [spawned] });
      }
      if (second_ === 50 && spawned !== undefined) {
        world.idle(spawned);
        yield* endMember(spawned);
        Bus.publish({ type: "members", rootThreadId: ROOT, threadIds: [spawned] });
      }
      if (second_ % 5 === 0) {
        yield* burn(visibleKids[(second_ / 5) % visibleKids.length]!);
        yield* publishBurn;
      }
      yield* flushTreePings;
      yield* settle(clients);
    }

    const minuteDeltas = deltasOf(dock, afterInitial.frames);
    const minuteModes = dock.frames
      .slice(afterInitial.frames)
      .flatMap((frame) => (frame.item._tag === "modes" ? [frame.bytes] : []));
    const minuteTotals = wireTotals(dock, afterInitial.messages, afterInitial.wire);
    const treeDeltas = minuteDeltas.filter(({ delta }) => (delta.tree?.upsert.length ?? 0) > 0);
    const treeBytesPerChangedNode = treeDeltas.map(
      ({ delta }) =>
        Buffer.byteLength(JSON.stringify(delta.tree)) / (delta.tree?.upsert.length ?? 1),
    );
    const bytesPerChangedNode = treeDeltas.map(
      ({ delta, bytes }) => bytes / (delta.tree?.upsert.length ?? 1),
    );
    assert.isAbove(minuteDeltas.length, 20);
    assert.isAbove(minuteModes.length, 0);
    assert.deepEqual(
      dock.frames.filter((frame) => frame.item._tag === "resync"),
      [],
    );
    assert.lengthOf(deltasOf(second, afterInitial.secondFrames), minuteDeltas.length);

    builds.clear();
    const pingFramesStart = { dock: dock.frames.length, second: second.frames.length };
    for (let ping = 0; ping < BUILD_PINGS; ping += 1) {
      yield* TestClock.adjust(Duration.seconds(1));
      yield* toggle(visibleKids[ping * 3]!);
      yield* flushTreePings;
      yield* settle(clients);
    }
    const pingBuilds = new Map(builds);
    const pingDeltas = {
      dock: deltasOf(dock, pingFramesStart.dock).length,
      second: deltasOf(second, pingFramesStart.second).length,
    };

    builds.clear();
    modesBuilds.count = 0;
    const quietRev = (yield* hub.snapshot(ROOT, DOCK_INTERESTS)).rev;
    const quietFramesStart = { dock: dock.frames.length, second: second.frames.length };
    for (let tick = 1; tick <= 12; tick += 1) {
      yield* TestClock.adjust(Duration.seconds(5));
      yield* publishBurn;
    }
    const quietRevAfter = (yield* hub.snapshot(ROOT, DOCK_INTERESTS)).rev;
    const quietBuilds = sum([...builds.values()]) + modesBuilds.count;
    yield* toggle(visibleKids[0]!);
    yield* flushTreePings;
    yield* settle(clients);
    const sentinelDeltas = {
      dock: deltasOf(dock, quietFramesStart.dock),
      second: deltasOf(second, quietFramesStart.second),
    };
    const quietFrames = dock.frames
      .slice(quietFramesStart.dock)
      .filter((frame) => frame.item._tag !== "delta" && frame.item._tag !== "modes");

    builds.clear();
    const noopFramesStart = { dock: dock.frames.length, second: second.frames.length };
    const noopRevBefore = (yield* hub.snapshot(ROOT, DOCK_INTERESTS)).rev;
    for (let ping = 0; ping < NOOP_PINGS; ping += 1) {
      yield* TestClock.adjust(Duration.seconds(5));
      Bus.publish({
        type: "ops",
        rootThreadId: ROOT,
        sections: ["tree", "holds", "flags", "summary"],
      });
      yield* settle(clients);
    }
    const noopRevAfter = (yield* hub.snapshot(ROOT, DOCK_INTERESTS)).rev;
    const noopBuilds = new Map(builds);
    yield* toggle(visibleKids[1]!);
    yield* flushTreePings;
    yield* settle(clients);
    const noopDeltas = {
      dock: deltasOf(dock, noopFramesStart.dock).length,
      second: deltasOf(second, noopFramesStart.second).length,
    };

    const run: ForkOrchTransferRun = {
      initialSnapshotBytes,
      initialSyncWireBytes: initialSync.wireBytes,
      initialSyncMessages: initialSync.messages,
      modesSnapshotBytes,
      minuteDecodedBytes: minuteTotals.decodedBytes,
      minuteWireBytes: minuteTotals.wireBytes,
      minuteMessages: minuteTotals.messages,
      minuteRootDeltas: minuteDeltas.length,
      minuteModesDeltas: minuteModes.length,
      maxBytesPerChangedNode: Math.round(max(bytesPerChangedNode)),
      maxTreeBytesPerChangedNode: Math.round(max(treeBytesPerChangedNode)),
      maxModesDeltaBytes: max(minuteModes),
      maxRootDeltaBytes: max(minuteDeltas.map(({ bytes }) => bytes)),
      buildsPerPing: {
        tree: pingBuilds.get("tree") ?? 0,
        holds: pingBuilds.get("holds") ?? 0,
        pings: BUILD_PINGS,
        subscribers: clients.length,
      },
      quietBuilds,
      quietNoopBuilds: sum([...noopBuilds.values()]),
      quietRevMoved: quietRevAfter - quietRev + (noopRevAfter - noopRevBefore),
    };

    assert.equal(pingBuilds.get("tree"), BUILD_PINGS);
    assert.equal(pingBuilds.get("holds"), BUILD_PINGS);
    assert.deepEqual(pingDeltas, { dock: BUILD_PINGS, second: BUILD_PINGS });
    assert.equal(quietBuilds, 0);
    assert.equal(quietRevAfter, quietRev);
    assert.deepEqual(quietFrames, []);
    assert.lengthOf(sentinelDeltas.dock, 1);
    assert.lengthOf(sentinelDeltas.second, 1);
    for (const section of ["tree", "holds", "flags", "summary"] as const) {
      assert.equal(noopBuilds.get(section), NOOP_PINGS);
    }
    assert.equal(noopRevAfter, noopRevBefore);
    assert.deepEqual(noopDeltas, { dock: 1, second: 1 });

    assert.isAtMost(
      FORK_ORCH_TRANSFER_BUDGET.maxTreeBytesPerChangedNode,
      BLUEPRINT_NODE_DELTA_BYTES,
    );

    const report = formatForkOrchTransferReport(run);
    yield* Effect.log(report);
    assert.deepEqual(forkOrchTransferViolations(run), []);
  }).pipe(Effect.scoped, Effect.provide(hubLayer));
});
