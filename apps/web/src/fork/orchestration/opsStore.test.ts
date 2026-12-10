import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import type {
  ForkOrchDelta,
  ForkOrchSnapshot,
  ForkOrchStreamItem,
  ForkOrchSubscribeInput,
} from "@t3tools/contracts/fork/orchestrationStream";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import { it as effectIt } from "@effect/vitest";
import { describe, expect, it, vi } from "vite-plus/test";

import {
  applyDelta,
  applyModes,
  createOpsStore,
  orderTodosForViewer,
  rootFromSnapshot,
  rootOf,
  SECTION_GRACE_MS,
} from "./opsStore";
import {
  ForkStreamNotBound,
  type ForkOrchTransport,
  type ForkOrchTransportOptions,
} from "./opsTransport";
import type { ModeView, OpsTreeNode, Summary, TodoItem } from "./wire";

const ENV = EnvironmentId.make("env-1");
const ROOT = ThreadId.make("thread:root");
const VIEWER = ThreadId.make("thread:viewer");
const BARRIER = ThreadId.make("thread:barrier");

const MODE: ModeView = {
  threadId: ROOT,
  enabled: true,
  maxDepth: 3,
  maxActive: 24,
  scriptsForLeads: false,
  unassignedCanDelegate: false,
  requireReviewedPlan: false,
  quietAfterMs: 540_000,
  source: "owner",
  revision: 2,
};

const SUMMARY: Summary = { active: 1, activeScripts: 0, holds: 0, listener: "off" };

const node = (id: string, over: Partial<OpsTreeNode> = {}): OpsTreeNode => ({
  threadId: ThreadId.make(id),
  taskId: null,
  parentThreadId: null,
  depth: 0,
  kind: "subagent",
  title: id,
  link: `t3-thread://${id}`,
  status: "working",
  providerInstanceId: "codex",
  model: null,
  effort: null,
  tokens: { total: 1, unknown: false },
  role: null,
  failedOver: false,
  todo: null,
  flags: [],
  activeBackground: 0,
  pendingQuestion: false,
  pendingRequestKind: null,
  openQuestion: null,
  questionsToAnswer: 0,
  startedAt: null,
  endedAt: null,
  ...over,
});

const todo = (threadId: string, id: string): TodoItem => ({
  threadId: ThreadId.make(threadId),
  id,
  title: id,
  status: "pending",
  front: null,
  doneCondition: null,
  ref: null,
  ownerThreadId: null,
  originThreadId: ThreadId.make(threadId),
  checklist: [],
  journal: [],
  sortKey: 1,
  revision: 1,
  createdAt: "2026-12-10T10:00:00.000Z",
  updatedAt: "2026-12-10T10:00:00.000Z",
  closedAt: null,
  closedBy: null,
  handedUpFrom: null,
});

const snapshot = (rev: number, sections: ForkOrchSnapshot["sections"] = {}): ForkOrchSnapshot => ({
  _tag: "snapshot",
  rootThreadId: ROOT,
  rev,
  sections: { mode: MODE, summary: SUMMARY, tree: [node("a"), node("b")], ...sections },
});

const delta = (rev: number, patch: Partial<ForkOrchDelta> = {}): ForkOrchStreamItem => ({
  _tag: "delta",
  rootThreadId: ROOT,
  rev,
  ...patch,
});

const bound: ForkOrchStreamItem = { _tag: "bound", threadId: VIEWER, rootThreadId: ROOT };

type Failure = { readonly _tag: string };

type TaggedItem = readonly [ForkOrchSubscribeInput, ForkOrchStreamItem];
type Queued = Queue.Queue<TaggedItem, Failure | Cause.Done>;

// Emulates subscribeDynamicWithInput: one transport stream per start, switching queues on resubscribe.
const harness = (options?: { readonly sectionGraceMs?: number }) => {
  const inputs: Array<ForkOrchSubscribeInput> = [];
  const queues: Array<Queued> = [];
  const closed: Array<number> = [];
  let starts = 0;
  let lastOptions: ForkOrchTransportOptions | null = null;
  const waiters: Array<{ readonly count: number; readonly resolve: () => void }> = [];
  const notifyWaiters = () => {
    for (const waiter of waiters.filter((entry) => entry.count <= inputs.length)) waiter.resolve();
  };
  const transport: ForkOrchTransport = (_environmentId, transportOptions) => {
    starts += 1;
    lastOptions = transportOptions;
    return Stream.callback<TaggedItem, Failure>((queue) =>
      Effect.gen(function* () {
        let currentIndex: number | null = null;
        const open = () => {
          if (currentIndex !== null) closed.push(currentIndex);
          const input = transportOptions.buildInput();
          const index = inputs.push(input) - 1;
          currentIndex = index;
          queues[index] = queue;
          notifyWaiters();
        };
        open();
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            if (currentIndex !== null) closed.push(currentIndex);
          }),
        );
        yield* Stream.runForEach(transportOptions.resubscribe, () => Effect.sync(open)).pipe(
          Effect.forkScoped({ startImmediately: true }),
        );
      }),
    );
  };
  const subscribed = (count: number) =>
    new Promise<void>((resolve) => {
      if (inputs.length >= count) resolve();
      else waiters.push({ count, resolve });
    });
  const store = createOpsStore({
    environmentId: ENV,
    transport,
    ...(options?.sectionGraceMs === undefined ? {} : { sectionGraceMs: options.sectionGraceMs }),
  });
  const notifications: Array<ReturnType<typeof store.getState>> = [];
  store.subscribe(() => notifications.push(store.getState()));
  const liveIndex = () => inputs.length - 1;
  const pushOn = (index: number, ...items: ReadonlyArray<ForkOrchStreamItem>) => {
    const input = inputs[index]!;
    const queue = queues[index]!;
    for (const item of items) Queue.offerUnsafe(queue, [input, item]);
  };
  const push = (...items: ReadonlyArray<ForkOrchStreamItem>) => pushOn(liveIndex(), ...items);
  let barriers = 0;
  // A fronts revision for an unused thread: once the store reports it, every earlier item has been applied.
  const settle = () =>
    new Promise<void>((resolve) => {
      barriers += 1;
      const target = barriers;
      const off = store.subscribe(() => {
        if (store.getState().fronts.get(BARRIER) !== target) return;
        off();
        resolve();
      });
      push({ _tag: "fronts", threadId: BARRIER, revision: target });
    });
  const reconcile = () => Promise.resolve().then(() => Promise.resolve());
  const feed = async (...items: ReadonlyArray<ForkOrchStreamItem>) => {
    push(...items);
    await settle();
  };
  return {
    store,
    inputs,
    queues,
    closed,
    notifications,
    getStarts: () => starts,
    triggerUnauthorized: () => lastOptions?.onUnauthorized?.(),
    push,
    pushOn,
    settle,
    reconcile,
    feed,
    subscribed,
  };
};

const viewerRoot = (h: ReturnType<typeof harness>) => rootOf(h.store.getState(), VIEWER);

const tree = (h: ReturnType<typeof harness>) => viewerRoot(h)!.tree!;

describe("opsStore", () => {
  it("emits nothing for an empty delta and moves the cursor", async () => {
    const h = harness();
    h.store.acquire(VIEWER, ["tree", "summary"]);
    await h.reconcile();
    await h.feed(bound, snapshot(4));
    const before = viewerRoot(h)!;
    const seen = h.notifications.length;

    await h.feed(delta(5), delta(6, { tree: { upsert: [], remove: [] }, summary: SUMMARY }));

    // Only the barrier's own notification arrived.
    expect(h.notifications.length - seen).toBe(1);
    const after = viewerRoot(h)!;
    expect(after.rev).toBe(6);
    expect(after.tree).toBe(before.tree);
    expect(after.summary).toBe(before.summary);
  });

  it("keeps 199 of 200 node identities and the order when one node changes", async () => {
    const nodes = Array.from({ length: 200 }, (_, index) => node(`n${index}`));
    const h = harness();
    h.store.acquire(VIEWER, ["tree"]);
    await h.reconcile();
    await h.feed(bound, snapshot(1, { tree: nodes }));
    const before = tree(h);

    await h.feed(delta(2, { tree: { upsert: [{ ...nodes[7]!, title: "renamed" }], remove: [] } }));

    const after = tree(h);
    expect(after.order).toBe(before.order);
    expect(after.list).not.toBe(before.list);
    expect(after.list.filter((entry, index) => entry === before.list[index])).toHaveLength(199);
    expect(after.nodes.get(nodes[7]!.threadId)?.title).toBe("renamed");
  });

  it("keeps every section and node identity across a repeated snapshot", async () => {
    const h = harness();
    h.store.acquire(VIEWER, ["tree", "summary"]);
    await h.reconcile();
    await h.feed(bound, snapshot(1));
    const before = viewerRoot(h)!;
    const seen = h.notifications.length;

    await h.feed(snapshot(1));

    expect(viewerRoot(h)).toBe(before);
    expect(h.notifications.length - seen).toBe(1);
  });

  it("resubscribes from the last good rev on a gap and never applies the late delta", async () => {
    const h = harness();
    h.store.acquire(VIEWER, ["tree"]);
    await h.reconcile();
    await h.feed(bound, snapshot(4));

    h.push(delta(6, { tree: { upsert: [node("late")], remove: [] } }));
    await h.subscribed(2);

    expect(h.inputs).toHaveLength(2);
    expect(h.inputs[1]!.roots).toEqual([{ threadId: VIEWER, interests: ["tree"], afterRev: 4 }]);
    expect(viewerRoot(h)!.rev).toBe(4);
    expect(tree(h).nodes.has(ThreadId.make("late"))).toBe(false);
    expect(h.closed).toEqual([0]);
  });

  it("keeps held nodes as an identity source across resync while blocking deltas and afterRev", async () => {
    const h = harness();
    h.store.acquire(VIEWER, ["tree"]);
    await h.reconcile();
    await h.feed(bound, snapshot(4, { tree: [node("a"), node("b")] }));
    const nodeA = tree(h).nodes.get(ThreadId.make("a"))!;
    const beforeRoot = viewerRoot(h)!;
    const seen = h.notifications.length;

    await h.feed({ _tag: "resync", rootThreadId: ROOT });
    // Resync keeps held state visible without flashing to undefined.
    expect(viewerRoot(h)).toBe(beforeRoot);
    expect(h.notifications.length - seen).toBe(1);

    // Deltas arriving before the replacement snapshot are ignored.
    await h.feed(delta(5, { tree: { upsert: [node("x")], remove: [] } }));
    expect(viewerRoot(h)).toBe(beforeRoot);
    expect(tree(h).nodes.has(ThreadId.make("x"))).toBe(false);

    // A resubscribe before the snapshot omits afterRev so the server sends a snapshot.
    const extra = h.store.acquire(VIEWER, ["summary"]);
    await h.reconcile();
    await h.subscribed(2);
    expect(h.inputs[1]!.roots).toEqual([{ threadId: VIEWER, interests: ["tree", "summary"] }]);

    await h.feed(snapshot(9, { tree: [node("a"), node("fresh")] }));
    expect(viewerRoot(h)!.rev).toBe(9);
    expect(tree(h).order).toEqual([ThreadId.make("a"), ThreadId.make("fresh")]);
    expect(tree(h).nodes.get(ThreadId.make("a"))).toBe(nodeA);
    extra();
    await h.reconcile();
  });

  it("drops items tagged with a stale attempt input", async () => {
    const h = harness();
    const offA = h.store.acquire(VIEWER, ["tree"]);
    await h.reconcile();
    await h.feed(bound, snapshot(4, { tree: [node("a")] }));
    expect(viewerRoot(h)!.rev).toBe(4);

    // Trigger a second attempt; attempt 0's input tag is now stale.
    const offB = h.store.acquire(VIEWER, ["summary"]);
    await h.reconcile();
    await h.subscribed(2);
    expect(h.inputs).toHaveLength(2);

    // Late item tagged with attempt 0's input must be dropped.
    h.pushOn(0, delta(5, { tree: { upsert: [node("stale")], remove: [] } }));
    await h.settle();
    expect(viewerRoot(h)!.rev).toBe(4);
    expect(tree(h).nodes.has(ThreadId.make("stale"))).toBe(false);

    // Current attempt's item applies.
    await h.feed(delta(5, { tree: { upsert: [node("fresh")], remove: [] } }));
    expect(viewerRoot(h)!.rev).toBe(5);
    expect(tree(h).nodes.has(ThreadId.make("fresh"))).toBe(true);

    offA();
    offB();
    await h.reconcile();
  });

  it("shares one subscription entry between mounts of the same interest and drops it at zero", async () => {
    const h = harness();
    const first = h.store.acquire(VIEWER, ["tree"]);
    const second = h.store.acquire(VIEWER, ["tree"]);
    await h.reconcile();
    expect(h.inputs).toEqual([
      { roots: [{ threadId: VIEWER, interests: ["tree"] }], modes: false },
    ]);

    first();
    first();
    await h.reconcile();
    expect(h.inputs).toHaveLength(1);
    expect(h.closed).toEqual([]);

    second();
    await h.reconcile();
    expect(h.inputs).toHaveLength(1);
    expect(h.closed).toEqual([0]);
    expect(h.store.getState().connection).toBe("idle");
  });

  it("batches interest changes in the same tick into one resubscribe", async () => {
    const h = harness();
    h.store.acquire(VIEWER, ["tree"]);
    h.store.acquire(VIEWER, ["summary"]);
    h.store.acquireModes();
    await h.reconcile();
    expect(h.inputs).toHaveLength(1);
    expect(h.inputs[0]!.modes).toBe(true);
    expect(h.inputs[0]!.roots[0]!.interests).toEqual(["tree", "summary"]);
  });

  it("resubscribes with the held afterRev when an interest changes and keeps one transport stream", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    try {
      const h = harness();
      const treeInterest = h.store.acquire(VIEWER, ["tree"]);
      await h.reconcile();
      await h.feed(bound, snapshot(4));

      const summaryInterest = h.store.acquire(VIEWER, ["summary"]);
      await h.reconcile();
      expect(h.getStarts()).toBe(1);
      expect(h.inputs[1]!.roots).toEqual([
        { threadId: VIEWER, interests: ["tree", "summary"], afterRev: 4 },
      ]);

      await h.feed(delta(5, { summary: { ...SUMMARY, active: 3 } }));
      summaryInterest();
      await h.reconcile();

      // Within the 30s grace period the section stays subscribed and held.
      expect(h.inputs).toHaveLength(2);
      expect(viewerRoot(h)!.summary).toEqual({ ...SUMMARY, active: 3 });

      await vi.advanceTimersByTimeAsync(SECTION_GRACE_MS);
      await h.reconcile();
      await h.subscribed(3);
      expect(h.inputs[2]!.roots).toEqual([{ threadId: VIEWER, interests: ["tree"], afterRev: 5 }]);
      expect(viewerRoot(h)!.summary).toBeUndefined();

      treeInterest();
      await h.reconcile();
    } finally {
      vi.useRealTimers();
    }
  });

  it("keeps released sections for the grace period so a quick tab switch resumes with afterRev and no snapshot", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    try {
      const h = harness();
      const keepTree = h.store.acquire(VIEWER, ["tree"]);
      const releaseSummary = h.store.acquire(VIEWER, ["summary"]);
      await h.reconcile();
      await h.feed(bound, snapshot(4));
      expect(h.inputs).toHaveLength(1);

      // Tab closes: section enters grace period; no prune and no resubscribe yet.
      releaseSummary();
      await h.reconcile();
      await vi.advanceTimersByTimeAsync(SECTION_GRACE_MS - 1);
      await h.reconcile();
      expect(h.inputs).toHaveLength(1);
      expect(viewerRoot(h)!.summary).toEqual(SUMMARY);

      // Deltas keep the graced section current while the tab is closed.
      await h.feed(delta(5, { summary: { ...SUMMARY, active: 9 } }));
      expect(viewerRoot(h)!.summary).toEqual({ ...SUMMARY, active: 9 });

      // Quick tab switch back cancels the grace timer; even a forced resubscribe carries afterRev.
      const reacquired = h.store.acquire(VIEWER, ["summary"]);
      await h.reconcile();
      await vi.advanceTimersByTimeAsync(SECTION_GRACE_MS);
      await h.reconcile();
      expect(h.inputs).toHaveLength(1);
      expect(viewerRoot(h)!.summary).toEqual({ ...SUMMARY, active: 9 });

      // Another interest change during/after quick reopen still carries afterRev (no snapshot).
      const addModes = h.store.acquireModes();
      await h.reconcile();
      await h.subscribed(2);
      expect(h.inputs[1]!.roots).toEqual([
        { threadId: VIEWER, interests: ["tree", "summary"], afterRev: 5 },
      ]);

      // Release again and let the full grace period expire: summary is pruned and dropped.
      reacquired();
      await h.reconcile();
      await vi.advanceTimersByTimeAsync(SECTION_GRACE_MS);
      await h.reconcile();
      await h.subscribed(3);
      expect(h.inputs[2]!.roots).toEqual([{ threadId: VIEWER, interests: ["tree"], afterRev: 5 }]);
      expect(viewerRoot(h)!.summary).toBeUndefined();

      // Re-acquiring after expiry must request a snapshot (no afterRev).
      const afterExpiry = h.store.acquire(VIEWER, ["summary"]);
      await h.reconcile();
      await h.subscribed(4);
      expect(h.inputs[3]!.roots).toEqual([{ threadId: VIEWER, interests: ["tree", "summary"] }]);

      afterExpiry();
      addModes();
      keepTree();
      await h.reconcile();
    } finally {
      vi.useRealTimers();
    }
  });

  it("asks for a snapshot, not a replay, for a section the root never held", async () => {
    const h = harness();
    h.store.acquire(VIEWER, ["tree"]);
    await h.reconcile();
    await h.feed(bound, snapshot(4));

    h.store.acquire(VIEWER, ["burn"]);
    await h.reconcile();

    expect(h.inputs[1]!.roots).toEqual([{ threadId: VIEWER, interests: ["tree", "burn"] }]);
  });

  it("leaves the rev unchanged when a delta fails to apply and takes a snapshot instead", async () => {
    const h = harness();
    h.store.acquire(VIEWER, ["tree"]);
    await h.reconcile();
    await h.feed(bound, snapshot(4));
    const before = viewerRoot(h)!;

    h.push(delta(5, { tree: { upsert: null as never, remove: [] } }));
    await h.subscribed(2);

    expect(viewerRoot(h)).toBe(before);
    expect(h.inputs).toHaveLength(2);
    expect(h.inputs[1]!.roots).toEqual([{ threadId: VIEWER, interests: ["tree"] }]);
  });

  it("applies an order splice at the head, middle and tail of a held order", () => {
    const ids = ["a", "b", "c", "d"].map((id) => ThreadId.make(id));
    const held = rootFromSnapshot(snapshot(1, { tree: ids.map((id) => node(id)) }), undefined);
    const orderAfter = (
      state: typeof held,
      tree: NonNullable<ForkOrchDelta["tree"]>,
    ): ReadonlyArray<string> => {
      const next = applyDelta(state, { _tag: "delta", rootThreadId: ROOT, rev: 2, tree });
      expect(next).not.toBeNull();
      expect(next!.state.tree!.list.map((entry) => entry.threadId)).toEqual(
        next!.state.tree!.order,
      );
      return next!.state.tree!.order;
    };

    expect(
      orderAfter(held, {
        upsert: [node("x")],
        remove: [],
        orderSplices: [{ at: 0, remove: 0, insert: [ThreadId.make("x")] }],
      }),
    ).toEqual(["x", "a", "b", "c", "d"]);
    expect(
      orderAfter(held, {
        upsert: [node("x")],
        remove: [ThreadId.make("b"), ThreadId.make("c")],
        orderSplices: [{ at: 1, remove: 2, insert: [ThreadId.make("x")] }],
      }),
    ).toEqual(["a", "x", "d"]);
    expect(
      orderAfter(held, {
        upsert: [],
        remove: [ThreadId.make("d")],
        orderSplices: [{ at: 3, remove: 1, insert: [] }],
      }),
    ).toEqual(["a", "b", "c"]);
    expect(
      orderAfter(held, {
        upsert: [],
        remove: [],
        orderSplices: [
          { at: 1, remove: 3, insert: ["d", "c", "b"].map((id) => ThreadId.make(id)) },
        ],
      }),
    ).toEqual(["a", "d", "c", "b"]);
  });

  it("applies several splices in sequence, each indexing the order the previous one made", () => {
    const ids = ["a", "b", "c", "d"].map((id) => ThreadId.make(id));
    const held = rootFromSnapshot(snapshot(1, { tree: ids.map((id) => node(id)) }), undefined);
    const tree = (patch: NonNullable<ForkOrchDelta["tree"]>) =>
      applyDelta(held, { _tag: "delta", rootThreadId: ROOT, rev: 2, tree: patch });
    const next = tree({
      upsert: [node("x")],
      remove: [ThreadId.make("d")],
      orderSplices: [
        { at: 3, remove: 1, insert: [] },
        { at: 1, remove: 0, insert: [ThreadId.make("x")] },
      ],
    });
    expect(next!.state.tree!.order).toEqual(["a", "x", "b", "c"]);
    expect(
      tree({
        upsert: [],
        remove: [ThreadId.make("d")],
        orderSplices: [
          { at: 3, remove: 1, insert: [] },
          { at: 3, remove: 1, insert: [] },
        ],
      }),
    ).toBeNull();
  });

  it("applies a holds order splice and keeps the order identity without one", () => {
    const hold = (id: string, section: "running" | "waiting") => ({
      id,
      section,
      kind: "todo" as const,
      title: id,
      detail: null,
      threadId: ROOT,
    });
    const held = rootFromSnapshot(
      snapshot(1, {
        holds: { total: 2, running: [hold("h1", "running")], waiting: [hold("h2", "waiting")] },
      }),
      undefined,
    );
    const next = applyDelta(held, {
      _tag: "delta",
      rootThreadId: ROOT,
      rev: 2,
      holds: {
        total: 3,
        upsert: [hold("h0", "running")],
        remove: [],
        orderSplices: [{ at: 0, remove: 0, insert: ["h0"] }],
      },
    });
    expect(next!.state.holds!.order).toEqual(["h0", "h1", "h2"]);
    expect(next!.state.holds!.view.running.map((entry) => entry.id)).toEqual(["h0", "h1"]);

    const same = applyDelta(held, {
      _tag: "delta",
      rootThreadId: ROOT,
      rev: 2,
      holds: { total: 2, upsert: [], remove: [] },
    });
    expect(same!.state.holds).toBe(held.holds);
    expect(same!.state.holds!.order).toBe(held.holds!.order);
  });

  it("keeps the tree order array when a patch carries no splice", () => {
    const held = rootFromSnapshot(snapshot(1), undefined);
    const next = applyDelta(held, {
      _tag: "delta",
      rootThreadId: ROOT,
      rev: 2,
      tree: { upsert: [{ ...node("a"), title: "renamed" }], remove: [] },
    });
    expect(next!.state.tree!.order).toBe(held.tree!.order);
  });

  it("patches flags by thread, kind and episode and keeps identity when nothing changes", () => {
    const flag = (episode: string, count = 1) => ({
      threadId: ROOT,
      kind: "quiet" as const,
      episode,
      detail: { count },
      raisedAt: "2026-12-10T10:00:00.000Z",
    });
    const held = rootFromSnapshot(snapshot(1, { flags: [flag("1"), flag("2")] }), undefined);
    const next = applyDelta(held, {
      _tag: "delta",
      rootThreadId: ROOT,
      rev: 2,
      flags: {
        upsert: [flag("2", 5), flag("3")],
        remove: [{ threadId: ROOT, kind: "quiet", episode: "1" }],
      },
    });
    expect(next!.state.flags).toEqual([flag("2", 5), flag("3")]);

    const same = applyDelta(held, {
      _tag: "delta",
      rootThreadId: ROOT,
      rev: 2,
      flags: { upsert: [flag("1")], remove: [] },
    });
    expect(same!.state.flags).toBe(held.flags);
  });

  it("takes a snapshot when a splice runs past the held order or the nodes do not match", () => {
    const held = rootFromSnapshot(snapshot(1), undefined);
    const treeDelta = (tree: NonNullable<ForkOrchDelta["tree"]>) =>
      applyDelta(held, { _tag: "delta", rootThreadId: ROOT, rev: 2, tree });
    expect(
      treeDelta({ upsert: [], remove: [], orderSplices: [{ at: 1, remove: 2, insert: [] }] }),
    ).toBeNull();
    expect(
      treeDelta({ upsert: [], remove: [], orderSplices: [{ at: 3, remove: 0, insert: [] }] }),
    ).toBeNull();
    expect(
      treeDelta({ upsert: [], remove: [], orderSplices: [{ at: -1, remove: 0, insert: [] }] }),
    ).toBeNull();
    expect(
      treeDelta({
        upsert: [],
        remove: [],
        orderSplices: [{ at: 0, remove: 2, insert: [ThreadId.make("ghost")] }],
      }),
    ).toBeNull();
    expect(
      applyDelta(
        { ...held, flags: undefined },
        { _tag: "delta", rootThreadId: ROOT, rev: 2, flags: { upsert: [], remove: [] } },
      ),
    ).toBeNull();
    expect(
      applyDelta(
        { ...held, tree: undefined },
        {
          _tag: "delta",
          rootThreadId: ROOT,
          rev: 2,
          tree: { upsert: [node("a")], remove: [] },
        },
      ),
    ).toBeNull();
  });

  it("resubscribes without afterRev and keeps the rev when a splice runs past the held order", async () => {
    const h = harness();
    h.store.acquire(VIEWER, ["tree"]);
    await h.reconcile();
    await h.feed(bound, snapshot(4));
    const before = viewerRoot(h)!;

    h.push(
      delta(5, {
        tree: { upsert: [], remove: [], orderSplices: [{ at: 1, remove: 5, insert: [] }] },
      }),
    );
    await h.subscribed(2);

    expect(viewerRoot(h)).toBe(before);
    expect(viewerRoot(h)!.rev).toBe(4);
    expect(h.inputs[1]!.roots).toEqual([{ threadId: VIEWER, interests: ["tree"] }]);
  });

  it("records a viewer that is not in an orchestration as unbound", async () => {
    const h = harness();
    h.store.acquire(VIEWER, ["tree"]);
    await h.reconcile();
    await h.feed({ _tag: "bound", threadId: VIEWER, rootThreadId: null });

    expect(h.store.getState().bound.get(VIEWER)).toBeNull();
    expect(viewerRoot(h)).toBeUndefined();
  });

  it("marks offline on unauthorized and recovers to live when items resume", async () => {
    const h = harness();
    const off = h.store.acquire(VIEWER, ["tree"]);
    await h.reconcile();
    expect(h.inputs).toHaveLength(1);

    h.triggerUnauthorized();
    expect(h.store.getState().connection).toBe("offline");
    expect(h.getStarts()).toBe(1);

    await h.feed(bound, snapshot(1));
    expect(h.store.getState().connection).toBe("live");
    expect(h.getStarts()).toBe(1);

    off();
    await h.reconcile();
    expect(h.store.getState().connection).toBe("idle");
  });

  it("caps subscribe roots and frontsThreadIds at 64 deterministically and logs once", async () => {
    using warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const h = harness();
    const releases: Array<() => void> = [];
    for (let i = 0; i < 67; i += 1) {
      releases.push(h.store.acquire(ThreadId.make(`thread:v-${i}`), ["tree"]));
    }
    for (let i = 0; i < 66; i += 1) {
      releases.push(h.store.acquireFronts(ThreadId.make(`thread:f-${i}`)));
    }
    await h.reconcile();

    expect(h.inputs).toHaveLength(1);
    expect(h.inputs[0]!.roots).toHaveLength(64);
    expect(h.inputs[0]!.roots.map((r) => r.threadId)).toEqual(
      Array.from({ length: 64 }, (_, i) => ThreadId.make(`thread:v-${i}`)),
    );
    expect(h.inputs[0]!.frontsThreadIds).toHaveLength(64);
    expect(h.inputs[0]!.frontsThreadIds).toEqual(
      Array.from({ length: 64 }, (_, i) => ThreadId.make(`thread:f-${i}`)),
    );
    expect(warn).toHaveBeenCalledTimes(2);

    // Extra interest beyond cap and subsequent resubscribe do not warn again.
    releases.push(h.store.acquire(ThreadId.make("thread:v-67"), ["tree"]));
    releases.push(h.store.acquireModes());
    await h.reconcile();
    await h.subscribed(2);
    expect(h.inputs).toHaveLength(2);
    expect(h.inputs[1]!.roots).toHaveLength(64);
    expect(warn).toHaveBeenCalledTimes(2);

    // Releasing the oldest viewer promotes the next queued viewer into the 64 cap.
    releases[0]!();
    await h.reconcile();
    await h.subscribed(3);
    expect(h.inputs).toHaveLength(3);
    expect(h.inputs[2]!.roots.map((r) => r.threadId)).toEqual(
      Array.from({ length: 64 }, (_, i) => ThreadId.make(`thread:v-${i + 1}`)),
    );

    for (const release of releases) release();
    await h.reconcile();
  });

  it("does not retry a transport that is not bound", async () => {
    const inputs: Array<ForkOrchSubscribeInput> = [];
    const store = createOpsStore({
      environmentId: ENV,
      transport: (_environmentId, options) => {
        inputs.push(options.buildInput());
        return Stream.fail(new ForkStreamNotBound());
      },
    });
    const unsupported = new Promise<void>((resolve) => {
      const off = store.subscribe(() => {
        if (store.getState().connection !== "unsupported") return;
        off();
        resolve();
      });
    });
    const offA = store.acquire(VIEWER, ["tree"]);
    await unsupported;

    // Interest changes on an unsupported server do not restart the transport.
    const offB = store.acquire(VIEWER, ["summary"]);
    await Promise.resolve().then(() => Promise.resolve());

    expect(store.getState().connection).toBe("unsupported");
    expect(inputs).toHaveLength(1);
    offA();
    offB();
  });

  it("applies modes deltas in place and resubscribes on a modes gap", async () => {
    const h = harness();
    h.store.acquireModes();
    await h.reconcile();
    const member = { threadId: VIEWER, rootThreadId: ROOT, roleSlug: null };
    await h.feed({
      _tag: "modesSnapshot",
      rev: 1,
      roots: [{ threadId: ROOT, maxDepth: 3, maxActive: 24, revision: 1, summary: SUMMARY }],
      members: [member],
      roles: [],
      cooldowns: [],
      truncated: false,
    });
    const before = h.store.getState().modes!.ready;

    await h.feed({ _tag: "modes", rev: 2 });
    expect(h.store.getState().modes!.rev).toBe(2);
    expect(h.store.getState().modes!.ready).toBe(before);

    await h.feed({
      _tag: "modes",
      rev: 3,
      members: { upsert: [{ ...member, roleSlug: "reviewer" }], remove: [] },
    });
    const next = h.store.getState().modes!.ready;
    expect(next.members.get(VIEWER)?.roleSlug).toBe("reviewer");
    expect(next.roots).toBe(before.roots);
    expect(next.memberEpochs.get(VIEWER)).toBe(1);

    h.push({ _tag: "modes", rev: 9 });
    await h.subscribed(2);
    expect(h.inputs.at(-1)!.modesAfterRev).toBe(3);
  });

  effectIt.effect("registers fronts interest and reports each announced revision once", () =>
    Effect.gen(function* () {
      const h = harness();
      const seen = yield* Effect.forkChild(
        h.store.frontsRevisions(VIEWER).pipe(Stream.take(2), Stream.runCollect),
      );
      yield* Effect.promise(() => h.subscribed(1));
      expect(h.inputs[0]!.frontsThreadIds).toEqual([VIEWER]);

      yield* Effect.promise(() =>
        h.feed(
          { _tag: "fronts", threadId: VIEWER, revision: 2 },
          { _tag: "fronts", threadId: VIEWER, revision: 2 },
          { _tag: "fronts", threadId: VIEWER, revision: 1 },
          { _tag: "fronts", threadId: VIEWER, revision: 3 },
        ),
      );

      expect([...(yield* Fiber.join(seen))]).toEqual([2, 3]);
      yield* Effect.promise(() => h.reconcile());
      expect(h.store.getState().connection).toBe("idle");
    }),
  );
});

describe("applyDelta", () => {
  it("replaces whole sections, clears a promotion with null and patches holds, todos and plan by key", () => {
    const hold = {
      id: "h1",
      section: "waiting" as const,
      kind: "todo" as const,
      title: "t",
      detail: null,
      threadId: ROOT,
    };
    const held = rootFromSnapshot(
      snapshot(1, {
        promotion: { state: "pending" } as never,
        todos: [todo("thread:root", "a")],
        holds: { total: 1, running: [], waiting: [hold] },
      }),
      undefined,
    );
    const next = applyDelta(held, {
      _tag: "delta",
      rootThreadId: ROOT,
      rev: 2,
      promotion: null,
      todos: { upsert: [todo("thread:viewer", "b")], remove: [{ threadId: ROOT, id: "a" }] },
      holds: { total: 2, upsert: [{ ...hold, id: "h2", section: "running" }], remove: [] },
    });

    expect(next).not.toBeNull();
    expect(next!.state.promotion).toBeUndefined();
    expect(next!.state.todos!.list.map((entry) => entry.id)).toEqual(["b"]);
    expect(next!.state.holds!.view.total).toBe(2);
    expect(next!.state.holds!.view.running.map((entry) => entry.id)).toEqual(["h2"]);
    expect(next!.state.holds!.view.waiting).toBe(held.holds!.view.waiting);
    expect(next!.changed).toBe(true);
  });
});

describe("applyModes", () => {
  it("keeps the held model for a summary that repeats what it holds", () => {
    const held = {
      _tag: "Ready" as const,
      roots: new Map([
        [ROOT, { threadId: ROOT, maxDepth: 3, maxActive: 24, revision: 1, summary: SUMMARY }],
      ]),
      members: new Map(),
      roles: new Map(),
      truncated: false,
      cooldowns: [],
      epoch: 0,
      memberEpochs: new Map(),
    };
    expect(
      applyModes(held, {
        _tag: "modes",
        rev: 2,
        summaries: [{ threadId: ROOT, summary: SUMMARY }],
      }),
    ).toBe(held);
    const changed = applyModes(held, {
      _tag: "modes",
      rev: 2,
      summaries: [{ threadId: ROOT, summary: { ...SUMMARY, holds: 4 } }],
    });
    expect(changed.roots.get(ROOT)?.summary.holds).toBe(4);
    expect(changed.members).toBe(held.members);
  });

  it("bumps the epoch only when a root is switched on", () => {
    const held = {
      _tag: "Ready" as const,
      roots: new Map(),
      members: new Map(),
      roles: new Map(),
      truncated: false,
      cooldowns: [],
      epoch: 0,
      memberEpochs: new Map(),
    };
    const next = applyModes(held, {
      _tag: "modes",
      rev: 2,
      roots: {
        upsert: [{ threadId: ROOT, maxDepth: 3, maxActive: 24, revision: 1, summary: SUMMARY }],
        remove: [],
      },
    });
    expect(next.epoch).toBe(1);
    expect(
      applyModes(next, { _tag: "modes", rev: 3, roots: { upsert: [], remove: [ROOT] } }).epoch,
    ).toBe(1);
  });
});

describe("orderTodosForViewer", () => {
  it("puts the viewer's list first, then the root's, then the rest", () => {
    const list = [todo("thread:other", "o"), todo("thread:root", "r"), todo("thread:viewer", "v")];
    expect(orderTodosForViewer(list, "thread:viewer", "thread:root").map((t) => t.id)).toEqual([
      "v",
      "r",
      "o",
    ]);
  });

  it("returns the same array when it is already in that order", () => {
    const list = [todo("thread:viewer", "v"), todo("thread:root", "r"), todo("thread:other", "o")];
    expect(orderTodosForViewer(list, "thread:viewer", "thread:root")).toBe(list);
  });
});
