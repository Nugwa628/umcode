import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import type {
  ForkOrchDelta,
  ForkOrchModes,
  ForkOrchStreamItem,
  ForkOrchSubscribeInput,
} from "@t3tools/contracts/fork/orchestrationStream";
import { emptyPlanView, type PlanView } from "@t3tools/contracts/fork/planWire";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as Tracer from "effect/Tracer";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as Bus from "./bus.ts";
import { computeHolds } from "./holds.ts";
import { flushTreePings, handleStoredEvent } from "./membership.ts";
import { putMember } from "./membershipCache.ts";
import {
  diffOrder,
  ForkOrchHub,
  ForkOrchHubError,
  isForkOrchNotMemberError,
  makeLayer,
  type ForkOrchHubOptions,
} from "./opsHub.ts";
import {
  modesOf,
  OPS_TODO_ROOT_LIMIT,
  readAChatInfo,
  readPlanSection,
  readQuestionsSection,
  readTreeSection,
  summaryOf,
  todosAndFlags,
} from "./opsSections.ts";
import { endMember, member, Phase3World, seedTodos } from "./phase3.testkit.ts";
import { addPlanDecision, initPlan, resetPlanRuntimeForTests } from "./plan.ts";
import { resetLiveRolesForTests } from "./roles/cache.ts";
import { computeRootRoles } from "./roles/live.ts";
import { resetRolesSnapshotForTests, saveRole } from "./roles/store.ts";
import { OrchStore, OrchStoreError } from "./store.ts";
import { FakeRouting, layerMemoryBare, layerWithRoots } from "./testkit.ts";
import { ownerTodoAction, upsertTodo } from "./todos.ts";
import { noteTreeEvent } from "./treeCache.ts";
import { noteBurnEvent, publishBurn, resetBurnForTests, treeBurn } from "./usage/burn.ts";
import type {
  CooldownView,
  FlagView,
  HoldItem,
  HoldsView,
  MemberEntry,
  OpsSection,
  OpsSections,
  OpsTreeNode,
  RoleView,
  RootEntry,
  TodoItem,
} from "./wire.ts";

const ROOT = "thread:hub-root";
const ROOT_B = "thread:hub-root-b";
const KID_A = "thread:hub-a";
const KID_B = "thread:hub-b";
const KID_C = "thread:hub-c";
const PLAIN = "thread:hub-plain";

const tid = (id: string) => ThreadId.make(id);

const resetAll = () => {
  resetRolesSnapshotForTests();
  resetLiveRolesForTests();
  resetBurnForTests();
  resetPlanRuntimeForTests();
};

const setupLayer = (
  phase3: Phase3World,
  options: ForkOrchHubOptions = {},
  rootIds: ReadonlyArray<string> = [ROOT],
) => {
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
  const base = Layer.mergeAll(
    layerWithRoots(rootIds, layerMemoryBare),
    threadsLayer,
    routing.layer(),
  );
  return makeLayer(options).pipe(Layer.provideMerge(base));
};

interface FoldedRoot {
  rev: number;
  sections: OpsSections;
}

interface FoldedModes {
  rev: number;
  roots: ReadonlyArray<RootEntry>;
  members: ReadonlyArray<MemberEntry>;
  roles: ReadonlyArray<RoleView>;
  cooldowns: ReadonlyArray<CooldownView>;
  truncated: boolean;
}

const applySplices = <Id>(
  prev: ReadonlyArray<Id>,
  splices: ReadonlyArray<{
    readonly at: number;
    readonly remove: number;
    readonly insert: ReadonlyArray<Id>;
  }>,
) => {
  let order = prev;
  for (const splice of splices) {
    expect(splice.at + splice.remove).toBeLessThanOrEqual(order.length);
    order = order.toSpliced(splice.at, splice.remove, ...splice.insert);
  }
  return order;
};

const patchedOrder = <K>(
  held: ReadonlyArray<K>,
  splices:
    | ReadonlyArray<{
        readonly at: number;
        readonly remove: number;
        readonly insert: ReadonlyArray<K>;
      }>
    | undefined,
  previous: ReadonlyMap<K, unknown>,
  next: ReadonlyMap<K, unknown>,
): ReadonlyArray<K> => {
  if (splices !== undefined) return applySplices(held, splices);
  const appended = [...next.keys()].filter((id) => !previous.has(id));
  return [...held.filter((id) => next.has(id)), ...appended];
};

const flagKeyOf = (flag: { threadId: string; kind: string; episode: string }) =>
  `${flag.threadId}\u0000${flag.kind}\u0000${flag.episode}`;

// Matches client opsStore.ts patch order: upserts then removes for tree/holds/plan, removes then upserts for todos.
const applyRootDelta = (current: FoldedRoot, delta: ForkOrchDelta): FoldedRoot => {
  expect(delta.rev).toBe(current.rev + 1);
  const next: Record<string, unknown> = { ...current.sections };

  if (delta.mode !== undefined) next.mode = delta.mode;
  if (delta.promotion !== undefined) {
    if (delta.promotion === null) delete next.promotion;
    else next.promotion = delta.promotion;
  }
  if (delta.summary !== undefined) next.summary = delta.summary;
  if (delta.roles !== undefined) next.roles = delta.roles;
  if (delta.burn !== undefined) next.burn = delta.burn;
  if (delta.undelivered !== undefined) next.undelivered = delta.undelivered;
  if (delta.flags !== undefined) {
    const map = new Map(
      ((current.sections.flags ?? []) as ReadonlyArray<FlagView>).map((f) => [flagKeyOf(f), f]),
    );
    for (const key of delta.flags.remove) map.delete(flagKeyOf(key));
    for (const item of delta.flags.upsert) map.set(flagKeyOf(item), item);
    next.flags = [...map.values()];
  }
  if (delta.achat !== undefined) next.achat = delta.achat;
  if (delta.questions !== undefined) next.questions = delta.questions;

  if (delta.tree !== undefined) {
    const prevTree = (current.sections.tree ?? []) as ReadonlyArray<OpsTreeNode>;
    const prevMap = new Map<ThreadId, OpsTreeNode>(prevTree.map((n) => [n.threadId, n]));
    const map = new Map(prevMap);
    for (const node of delta.tree.upsert) map.set(node.threadId, node);
    for (const id of delta.tree.remove) map.delete(id);
    const order = patchedOrder(
      prevTree.map((n) => n.threadId),
      delta.tree.orderSplices,
      prevMap,
      map,
    );
    expect(order.length).toBe(map.size);
    next.tree = order.map((id) => map.get(id)!);
  }

  if (delta.holds !== undefined) {
    const prevHolds: HoldsView = current.sections.holds ?? { total: 0, running: [], waiting: [] };
    const prevFlat = [...prevHolds.running, ...prevHolds.waiting];
    const prevMap = new Map<string, HoldItem>(prevFlat.map((item) => [item.id, item]));
    const map = new Map(prevMap);
    for (const item of delta.holds.upsert) map.set(item.id, item);
    for (const id of delta.holds.remove) map.delete(id);
    const order = patchedOrder(
      prevFlat.map((item) => item.id),
      delta.holds.orderSplices,
      prevMap,
      map,
    );
    expect(order.length).toBe(map.size);
    const ordered = order.map((id) => map.get(id)!);
    next.holds = {
      total: delta.holds.total,
      running: ordered.filter((item) => item.section === "running"),
      waiting: ordered.filter((item) => item.section === "waiting"),
    } satisfies HoldsView;
  }

  if (delta.todos !== undefined) {
    const keyOf = (t: Pick<TodoItem, "threadId" | "id">) => `${t.threadId}\u0000${t.id}`;
    const prevTodos = current.sections.todos ?? [];
    const map = new Map<string, TodoItem>(prevTodos.map((t) => [keyOf(t), t]));
    for (const key of delta.todos.remove) map.delete(keyOf(key));
    for (const item of delta.todos.upsert) map.set(keyOf(item), item);
    next.todos = [...map.values()];
  }

  if (delta.plan !== undefined) {
    const prevPlan: PlanView = current.sections.plan ?? emptyPlanView();
    const p = delta.plan;
    const nodesMap = new Map(prevPlan.nodes.map((n) => [n.nodeId, n] as const));
    if (p.nodes !== undefined) {
      for (const node of p.nodes.upsert) nodesMap.set(node.nodeId, node);
      for (const id of p.nodes.remove) nodesMap.delete(id);
    }
    const findingsMap = new Map(prevPlan.findings.map((f) => [f.findingId, f] as const));
    if (p.findings !== undefined) {
      for (const finding of p.findings.upsert) findingsMap.set(finding.findingId, finding);
      for (const id of p.findings.remove) findingsMap.delete(id);
    }
    const decisionsMap = new Map(prevPlan.decisions.map((d) => [d.decisionId, d] as const));
    if (p.decisions !== undefined) {
      for (const decision of p.decisions.upsert) decisionsMap.set(decision.decisionId, decision);
      for (const id of p.decisions.remove) decisionsMap.delete(id);
    }
    next.plan = {
      plan: p.plan !== undefined ? p.plan : prevPlan.plan,
      nodes: [...nodesMap.values()],
      edges: p.edges !== undefined ? p.edges : prevPlan.edges,
      findings: [...findingsMap.values()],
      decisions: [...decisionsMap.values()],
      gate: p.gate !== undefined ? p.gate : prevPlan.gate,
      counts: p.counts !== undefined ? p.counts : prevPlan.counts,
    } satisfies PlanView;
  }

  return { rev: delta.rev, sections: next as OpsSections };
};

// Matches client opsStore.ts applyModes order: upserts then removes for roots and members.
const applyModesDelta = (current: FoldedModes, delta: ForkOrchModes): FoldedModes => {
  expect(delta.rev).toBe(current.rev + 1);
  const rootsMap = new Map(current.roots.map((r) => [r.threadId, r] as const));
  if (delta.roots !== undefined) {
    for (const entry of delta.roots.upsert) rootsMap.set(entry.threadId, entry);
    for (const id of delta.roots.remove) rootsMap.delete(id);
  }
  if (delta.summaries !== undefined) {
    for (const item of delta.summaries) {
      const existing = rootsMap.get(item.threadId);
      if (existing !== undefined)
        rootsMap.set(item.threadId, { ...existing, summary: item.summary });
    }
  }
  const membersMap = new Map(current.members.map((m) => [m.threadId, m] as const));
  if (delta.members !== undefined) {
    for (const entry of delta.members.upsert) membersMap.set(entry.threadId, entry);
    for (const id of delta.members.remove) membersMap.delete(id);
  }
  return {
    rev: delta.rev,
    roots: [...rootsMap.values()],
    members: [...membersMap.values()],
    roles: delta.roles ?? current.roles,
    cooldowns: delta.cooldowns ?? current.cooldowns,
    truncated: delta.truncated ?? current.truncated,
  };
};

const openCollector = (hub: ForkOrchHub["Service"], input: ForkOrchSubscribeInput) =>
  Effect.gen(function* () {
    const queue = yield* Queue.unbounded<ForkOrchStreamItem, string>();
    const fiber = yield* Effect.forkScoped(
      Stream.runForEach(hub.subscribe(input), (item) => Queue.offer(queue, item)).pipe(
        Effect.catchCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.void
            : Queue.fail(queue, Cause.pretty(cause)).pipe(Effect.asVoid),
        ),
      ),
    );
    const take = () => Queue.take(queue);
    const takeN = (count: number) =>
      Effect.forEach(Array.from({ length: count }), () => Queue.take(queue));
    const close = () => Fiber.interrupt(fiber);
    return { queue, take, takeN, close };
  });

const addLiveMember = (
  id: string,
  parent: string,
  taskId: string,
  roleSlug: string | null = null,
) =>
  Effect.gen(function* () {
    yield* member(id, parent, ROOT, {
      taskId,
      roleSlug,
      ...(roleSlug === null ? {} : { roleSource: "delegate_role" as const }),
    });
    putMember(id, {
      rootThreadId: ROOT,
      depth: parent === ROOT ? 1 : 2,
      kind: "subagent",
      parentThreadId: parent,
      roleSlug,
    });
  });

it.effect(
  "folding snapshot plus all deltas equals a fresh build across all sections and plan replacement",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT).working(KID_A).idle(KID_B);
    return Effect.gen(function* () {
      const hub = yield* ForkOrchHub;
      const store = yield* OrchStore;
      yield* addLiveMember(KID_A, ROOT, "task-a", "implementer");

      // Subscribe to every section except `questions` first so we also test adding a section mid-stream.
      const initialSections: ReadonlyArray<OpsSection> = [
        "mode",
        "summary",
        "tree",
        "roles",
        "burn",
        "holds",
        "todos",
        "flags",
        "achat",
        "plan",
      ];
      const sub = yield* openCollector(hub, {
        roots: [{ threadId: tid(KID_A), interests: initialSections }],
        modes: true,
      });

      const bound = yield* sub.take();
      expect(bound).toEqual({ _tag: "bound", threadId: tid(KID_A), rootThreadId: tid(ROOT) });

      const snap = yield* sub.take();
      expect(snap._tag).toBe("snapshot");
      if (snap._tag !== "snapshot") return;
      let folded: FoldedRoot = { rev: snap.rev, sections: snap.sections };

      const modesSnap = yield* sub.take();
      expect(modesSnap._tag).toBe("modesSnapshot");
      if (modesSnap._tag !== "modesSnapshot") return;
      let foldedModes: FoldedModes = {
        rev: modesSnap.rev,
        roots: modesSnap.roots,
        members: modesSnap.members,
        roles: modesSnap.roles,
        cooldowns: modesSnap.cooldowns,
        truncated: modesSnap.truncated,
      };

      const drainNext = (wantRootDeltas: number, wantModesDeltas = 0) =>
        Effect.gen(function* () {
          let gotRoot = 0;
          let gotModes = 0;
          while (gotRoot < wantRootDeltas || gotModes < wantModesDeltas) {
            const item = yield* sub.take();
            if (item._tag === "delta") {
              folded = applyRootDelta(folded, item);
              gotRoot += 1;
            } else if (item._tag === "modes") {
              foldedModes = applyModesDelta(foldedModes, item);
              gotModes += 1;
            }
          }
        });

      // Step 1: add member B.
      yield* addLiveMember(KID_B, ROOT, "task-b", "reviewer");
      Bus.publish({ type: "members", rootThreadId: ROOT, threadIds: [KID_B] });
      yield* drainNext(1, 1);

      // Step 2: status change on KID_A (pending approval request).
      phase3.working(KID_A, { pendingRuntimeRequest: { id: "req-1", kind: "approval" } as never });
      noteTreeEvent({ type: "runtime-request.updated", threadId: KID_A, payload: {} } as never);
      yield* hub.markDirty(ROOT, ["tree", "holds", "summary"]);
      yield* drainNext(1, 1);

      // Step 3: add todos, park + unpark with notify (creates undelivered entry), and raise flag.
      yield* upsertTodo(store, ROOT, {
        id: "t-root",
        title: "Root task",
        front: { state: "parked", why: "waiting", unparkCondition: "owner" },
      });
      yield* ownerTodoAction(store, ROOT, "t-root", 1, "unpark", true);
      yield* upsertTodo(store, KID_A, { id: "t-kid", title: "Kid task" });
      yield* store.todos.raiseFlag({
        threadId: KID_A,
        kind: "quiet",
        episode: "1000",
        detail: { message: "quiet" },
      });
      Bus.publish({
        type: "ops",
        rootThreadId: ROOT,
        sections: ["todos", "flags", "holds", "tree", "summary"],
      });
      yield* drainNext(1, 1);

      // Step 4: mode settings change.
      const currentMode = (yield* store.getMode(ROOT))!;
      yield* store.putMode(
        ROOT,
        { enabled: true, maxActive: 12, source: "owner" },
        currentMode.revision,
      );
      Bus.publish({ type: "mode", threadId: ROOT, enabled: true });
      yield* drainNext(1, 1);

      // Step 5: global role change.
      yield* saveRole("custom-ops", {
        label: "Ops Bot",
        glyph: "bot",
        tint: "cyan",
        chain: [],
        expectedRevision: 0,
      });
      yield* drainNext(1, 1);

      // Step 6: burn change via noteBurnEvent + publishBurn.
      noteBurnEvent(
        {
          type: "provider-turn.updated",
          threadId: tid(KID_A),
          payload: {
            id: "pt-fold-1",
            runAttemptId: null,
            status: "completed",
            turnTokenUsage: { usageStatus: "complete", inputTokens: 250, outputTokens: 50 },
          },
        } as never,
        ROOT,
      );
      yield* publishBurn;
      yield* drainNext(1);

      // Step 7: achat bind then clear (null replacement).
      yield* store.putAChatBinding({
        rootThreadId: ROOT,
        identity: "@ops/agent",
        listenerEnabled: false,
        storageHosts: [],
        boundBySession: "session-1",
        expectedRevision: 0,
      });
      Bus.publish({ type: "ops", rootThreadId: ROOT, sections: ["achat", "summary"] });
      yield* drainNext(1, 1);
      yield* store.deleteAChatBinding(ROOT, 1, "owner_unbound", false);
      Bus.publish({ type: "ops", rootThreadId: ROOT, sections: ["achat", "summary"] });
      yield* drainNext(1, 1);

      // Step 8: create plan 1 (nodes n1 + n-old, decision D1), then replace with plan 2 reusing n1 and D1!
      const plan1 = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Plan One",
        nodes: [
          { nodeId: "n1", title: "Old N1", kind: "review" },
          { nodeId: "n-old", title: "Gone Soon", kind: "review" },
        ],
      });
      yield* drainNext(1);
      const dec1 = yield* addPlanDecision({
        rootThreadId: ROOT,
        callerId: ROOT,
        canGate: true,
        planId: plan1.plan!.planId,
        nodeId: "d1",
        title: "Decision 1",
        question: "Old question?",
        options: [{ id: "yes", label: "Yes" }],
      });
      yield* drainNext(1, 1);

      // Resolve D1 so plan 1 can be replaced, then replace reusing n1 and D1 (dropping n-old).
      yield* store.plans.resolveDecision(plan1.plan!.planId, dec1.decision!.decisionId, {
        answer: "yes",
        optionId: "yes",
        deferredFindingIds: [],
        resolvedBy: "owner",
      });
      yield* store.plans.replace({
        planId: "plan_replaced_2",
        rootThreadId: ROOT,
        title: "Plan Two",
        createdBy: ROOT,
        nodes: [{ nodeId: "n1", title: "Reused N1", kind: "review" }],
      });
      yield* store.plans.addDecision("plan_replaced_2", {
        nodeId: "d1",
        title: "Reused Decision",
        question: "New question on D1?",
        createdBy: ROOT,
      });
      Bus.publish({ type: "ops", rootThreadId: ROOT, sections: ["plan", "holds", "summary"] });
      yield* drainNext(1);

      // Verify reused ids survived upsert-then-remove order!
      expect(folded.sections.plan?.plan?.planId).toBe("plan_replaced_2");
      expect(folded.sections.plan?.nodes.map((n) => n.nodeId).toSorted()).toEqual(["d1", "n1"]);
      expect(folded.sections.plan?.nodes.find((n) => n.nodeId === "n1")?.title).toBe("Reused N1");
      expect(folded.sections.plan?.decisions.map((d) => d.decisionId)).toEqual(["D1"]);
      expect(folded.sections.plan?.decisions[0]?.question).toBe("New question on D1?");

      // Step 9: add a previously unbuilt section (`questions`) mid-stream via a second subscriber with afterRev.
      const questionsSub = yield* openCollector(hub, {
        roots: [{ threadId: tid(ROOT), interests: ["questions"], afterRev: folded.rev }],
        modes: false,
      });
      expect(yield* questionsSub.take()).toEqual({
        _tag: "bound",
        threadId: tid(ROOT),
        rootThreadId: tid(ROOT),
      });
      const forcedQuestionsDelta = yield* questionsSub.take();
      expect(forcedQuestionsDelta._tag).toBe("delta");
      if (forcedQuestionsDelta._tag === "delta") {
        expect(forcedQuestionsDelta.questions).toEqual([]);
      }
      // Primary sub also receives the rev bump cursor delta so rev stays contiguous.
      yield* drainNext(1);
      yield* questionsSub.close();

      // Step 10: end KID_A and clear its pending request.
      yield* endMember(KID_A);
      phase3.idle(KID_A, { pendingRuntimeRequest: null });
      noteTreeEvent({ type: "run.updated", threadId: KID_A, payload: {} } as never);
      yield* hub.markDirty(ROOT, ["tree", "holds", "summary"]);
      yield* drainNext(1, 1);

      // Compare every folded root section against fresh server builders.
      const freshTree = yield* readTreeSection(ROOT);
      const freshHolds = yield* computeHolds(ROOT);
      const freshLists = yield* todosAndFlags(ROOT);
      const freshSummary = yield* summaryOf(ROOT, freshHolds.total);
      const freshPlan = yield* readPlanSection(ROOT);
      const freshQuestions = yield* readQuestionsSection(ROOT);
      const freshRoles = yield* computeRootRoles(ROOT);
      const freshBurn = yield* treeBurn(ROOT);
      const freshAChat = yield* readAChatInfo(ROOT);

      expect(folded.sections.mode?.maxActive).toBe(12);
      expect(folded.sections.tree).toEqual(freshTree.nodes);
      expect(folded.sections.holds).toEqual(freshHolds);
      expect(folded.sections.summary).toEqual(freshSummary);
      expect(
        (folded.sections.todos ?? []).toSorted((a, b) =>
          `${a.threadId}:${a.id}`.localeCompare(`${b.threadId}:${b.id}`),
        ),
      ).toEqual(
        freshLists.todos.toSorted((a, b) =>
          `${a.threadId}:${a.id}`.localeCompare(`${b.threadId}:${b.id}`),
        ),
      );
      expect(folded.sections.undelivered).toEqual(freshLists.undelivered);
      expect(folded.sections.undelivered?.length).toBeGreaterThan(0);
      expect(folded.sections.flags).toEqual(freshLists.flags);
      expect(folded.sections.roles).toEqual(freshRoles);
      expect(folded.sections.burn?.total).toEqual(freshBurn.total);
      expect(folded.sections.burn?.byModel).toEqual(freshBurn.byModel);
      expect(folded.sections.achat).toEqual(freshAChat);
      expect(folded.sections.plan).toEqual(freshPlan);
      expect(freshQuestions).toEqual([]);

      // Compare folded modes state against fresh modesOf.
      const freshModes = yield* modesOf();
      expect(foldedModes.roots).toEqual(freshModes.roots);
      expect(foldedModes.members.toSorted((a, b) => a.threadId.localeCompare(b.threadId))).toEqual(
        freshModes.members.toSorted((a, b) => a.threadId.localeCompare(b.threadId)),
      );
      expect(foldedModes.roles).toEqual(freshModes.roles);
      expect(foldedModes.truncated).toBe(freshModes.truncated);

      yield* sub.close();
    }).pipe(Effect.provide(setupLayer(phase3)));
  },
);

it.effect("2 subscribers on one root share 1 build per dirty ping", () => {
  resetAll();
  const phase3 = new Phase3World().idle(ROOT).working(KID_A);
  const builds = new Map<OpsSection, number>();
  return Effect.gen(function* () {
    const hub = yield* ForkOrchHub;
    yield* addLiveMember(KID_A, ROOT, "task-a");

    const sub1 = yield* openCollector(hub, {
      roots: [{ threadId: tid(ROOT), interests: ["tree", "holds"] }],
      modes: false,
    });
    yield* sub1.takeN(2);

    const sub2 = yield* openCollector(hub, {
      roots: [{ threadId: tid(KID_A), interests: ["tree", "holds"] }],
      modes: false,
    });
    yield* sub2.takeN(2);

    builds.clear();

    phase3.idle(KID_A);
    noteTreeEvent({ type: "run.updated", threadId: KID_A, payload: {} } as never);
    yield* handleStoredEvent({
      sequence: 1,
      commandId: null,
      event: {
        type: "run.updated",
        threadId: tid(KID_A),
        occurredAt: DateTime.makeUnsafe("2026-12-05T00:00:00.000Z"),
        payload: {
          id: "run-a",
          modelSelection: { instanceId: "claudeAgent", model: "claude-sonnet" },
        },
      },
    } as never);
    yield* flushTreePings;

    const d1 = yield* sub1.take();
    const d2 = yield* sub2.take();
    expect(d1._tag).toBe("delta");
    expect(d2._tag).toBe("delta");
    expect(d1).toEqual(d2);
    expect(builds.get("tree")).toBe(1);
    expect(builds.get("holds")).toBe(1);

    yield* sub1.close();
    yield* sub2.close();
  }).pipe(
    Effect.provide(
      setupLayer(phase3, {
        onSectionBuild: (_root, section) =>
          Effect.sync(() => void builds.set(section, (builds.get(section) ?? 0) + 1)),
      }),
    ),
  );
});

it.effect(
  "a dirty ping with no real change emits 0 frames even after clock advances with a flagged node",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT).working(KID_A);
    return Effect.gen(function* () {
      const hub = yield* ForkOrchHub;
      const store = yield* OrchStore;
      yield* addLiveMember(KID_A, ROOT, "task-a");
      yield* store.todos.raiseFlag({
        threadId: KID_A,
        kind: "quiet",
        episode: "1700000000000",
        detail: { message: "quiet" },
      });

      const sub = yield* openCollector(hub, {
        roots: [{ threadId: tid(ROOT), interests: ["tree", "holds", "flags"] }],
        modes: false,
      });
      yield* sub.take(); // bound
      const snap = yield* sub.take();
      expect(snap._tag).toBe("snapshot");
      if (snap._tag !== "snapshot") return;
      const baseRev = snap.rev;
      expect(snap.sections.tree?.find((n) => n.threadId === tid(KID_A))?.flags).toEqual([
        { kind: "quiet", sinceAt: 1700000000000 },
      ]);
      expect(snap.sections.flags?.[0]?.detail.sinceAt).toBe(1700000000000);
      expect(snap.sections.flags?.[0]?.detail.sinceMs).toBeUndefined();

      // Advance the clock by 5 minutes and fire no-op dirty marks: absolute sinceAt must stay identical -> 0 frames!
      yield* TestClock.adjust(Duration.minutes(5));
      yield* hub.markDirty(ROOT, ["tree", "holds", "flags"]);
      Bus.publish({ type: "ops", rootThreadId: ROOT, sections: ["tree", "holds", "flags"] });

      const check = yield* hub.snapshot(ROOT, ["tree", "holds", "flags"]);
      expect(check.rev).toBe(baseRev);

      // One real change produces rev = baseRev + 1 (proving 0 frames were emitted above).
      phase3.idle(KID_A);
      noteTreeEvent({ type: "run.updated", threadId: KID_A, payload: {} } as never);
      yield* hub.markDirty(ROOT, ["tree", "holds"]);

      const delta = yield* sub.take();
      expect(delta._tag).toBe("delta");
      if (delta._tag === "delta") {
        expect(delta.rev).toBe(baseRev + 1);
      }
      yield* sub.close();
    }).pipe(Effect.provide(setupLayer(phase3)));
  },
);

it.effect(
  "afterRev in ring replays deltas without a snapshot; afterRev too old sends snapshot",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT).idle(KID_A);
    return Effect.gen(function* () {
      const hub = yield* ForkOrchHub;
      const store = yield* OrchStore;
      yield* addLiveMember(KID_A, ROOT, "task-a");

      const driver = yield* openCollector(hub, {
        roots: [{ threadId: tid(ROOT), interests: ["todos"] }],
        modes: false,
      });
      yield* driver.take(); // bound
      const snap = yield* driver.take();
      expect(snap._tag).toBe("snapshot");
      if (snap._tag !== "snapshot") return;
      const baseRev = snap.rev;

      // Drive baseRev -> baseRev + 4 (ring size 3 holds baseRev + 2, +3, +4).
      for (let i = 1; i <= 4; i += 1) {
        yield* upsertTodo(store, ROOT, { id: `todo-${i}`, title: `Todo ${i}` });
        yield* hub.markDirty(ROOT, ["todos"]);
        const item = yield* driver.take();
        expect(item._tag === "delta" ? item.rev : -1).toBe(baseRev + i);
      }

      // afterRev = baseRev + 2 is inside the ring -> replays +3 and +4, no snapshot.
      const replaySub = yield* openCollector(hub, {
        roots: [{ threadId: tid(ROOT), interests: ["todos"], afterRev: baseRev + 2 }],
        modes: false,
      });
      const replayItems = yield* replaySub.takeN(3);
      expect(replayItems.map((i) => i._tag)).toEqual(["bound", "delta", "delta"]);
      expect(replayItems[1]?._tag === "delta" ? replayItems[1].rev : -1).toBe(baseRev + 3);
      expect(replayItems[2]?._tag === "delta" ? replayItems[2].rev : -1).toBe(baseRev + 4);

      // afterRev = baseRev is evicted from ring [+2, +3, +4] -> sends snapshot at baseRev + 4.
      const staleSub = yield* openCollector(hub, {
        roots: [{ threadId: tid(ROOT), interests: ["todos"], afterRev: baseRev }],
        modes: false,
      });
      const staleItems = yield* staleSub.takeN(2);
      expect(staleItems.map((i) => i._tag)).toEqual(["bound", "snapshot"]);
      expect(staleItems[1]?._tag === "snapshot" ? staleItems[1].rev : -1).toBe(baseRev + 4);

      // afterRev higher than server rev -> sends snapshot at baseRev + 4.
      const futureSub = yield* openCollector(hub, {
        roots: [{ threadId: tid(ROOT), interests: ["todos"], afterRev: baseRev + 99 }],
        modes: false,
      });
      const futureItems = yield* futureSub.takeN(2);
      expect(futureItems.map((i) => i._tag)).toEqual(["bound", "snapshot"]);
      expect(futureItems[1]?._tag === "snapshot" ? futureItems[1].rev : -1).toBe(baseRev + 4);

      yield* replaySub.close();
      yield* staleSub.close();
      yield* futureSub.close();
      yield* driver.close();
    }).pipe(Effect.provide(setupLayer(phase3, { ringSize: 3 })));
  },
);

it.effect(
  "evicted root and modes use fresh monotonic rev bases so stale cursors snapshot instead of replaying",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT).idle(KID_A).idle(KID_B);
    return Effect.gen(function* () {
      const hub = yield* ForkOrchHub;
      const store = yield* OrchStore;

      // Warm root and modes, record their revs, then let both evict after TTL.
      const oldRootSnap = yield* hub.snapshot(ROOT, ["todos"]);
      const oldModesSub = yield* openCollector(hub, { roots: [], modes: true });
      const oldModesSnap = yield* oldModesSub.take();
      expect(oldModesSnap._tag).toBe("modesSnapshot");
      if (oldModesSnap._tag !== "modesSnapshot") return;
      const oldModesRev = oldModesSnap.rev;
      yield* oldModesSub.close();

      yield* TestClock.adjust(Duration.seconds(6));

      // Rebuild root and modes after eviction and advance both by 2 deltas.
      const driver = yield* openCollector(hub, {
        roots: [{ threadId: tid(ROOT), interests: ["todos"] }],
        modes: true,
      });
      yield* driver.take(); // bound
      const newRootSnap = yield* driver.take();
      const newModesSnap = yield* driver.take();
      expect(newRootSnap._tag).toBe("snapshot");
      expect(newModesSnap._tag).toBe("modesSnapshot");
      if (newRootSnap._tag !== "snapshot" || newModesSnap._tag !== "modesSnapshot") return;
      expect(newRootSnap.rev).toBeGreaterThan(oldRootSnap.rev);
      expect(newModesSnap.rev).toBeGreaterThan(oldModesRev);

      yield* upsertTodo(store, ROOT, { id: "post-evict-1", title: "After evict 1" });
      yield* hub.markDirty(ROOT, ["todos"]);
      expect((yield* driver.take())._tag).toBe("delta");

      yield* addLiveMember(KID_A, ROOT, "task-a");
      Bus.publish({ type: "members", rootThreadId: ROOT, threadIds: [KID_A] });
      expect((yield* driver.take())._tag).toBe("modes");

      // Client resubscribing with pre-eviction cursors must get snapshots, never replay!
      const staleClient = yield* openCollector(hub, {
        roots: [{ threadId: tid(ROOT), interests: ["todos"], afterRev: oldRootSnap.rev }],
        modes: true,
        modesAfterRev: oldModesRev,
      });
      const staleItems = yield* staleClient.takeN(3);
      expect(staleItems.map((i) => i._tag)).toEqual(["bound", "snapshot", "modesSnapshot"]);

      yield* staleClient.close();
      yield* driver.close();
    }).pipe(Effect.provide(setupLayer(phase3, { idleTtl: Duration.seconds(5) })));
  },
);

it.effect(
  "empty-interests subscriber receives a valid rev and contiguous delta when interests are added later",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const hub = yield* ForkOrchHub;
      const emptySub = yield* openCollector(hub, {
        roots: [{ threadId: tid(ROOT), interests: [] }],
        modes: false,
      });
      yield* emptySub.take(); // bound
      const snap = yield* emptySub.take();
      expect(snap._tag).toBe("snapshot");
      if (snap._tag !== "snapshot") return;
      expect(snap.rev).toBeGreaterThan(0);

      // Second subscriber adds `tree` -> rev increments contiguously by +1 (not 0 -> 2).
      const treeSub = yield* openCollector(hub, {
        roots: [{ threadId: tid(ROOT), interests: ["tree"] }],
        modes: false,
      });
      yield* treeSub.take(); // bound
      const treeSnap = yield* treeSub.take();
      expect(treeSnap._tag).toBe("snapshot");
      if (treeSnap._tag !== "snapshot") return;
      expect(treeSnap.rev).toBe(snap.rev + 1);

      const cursorDelta = yield* emptySub.take();
      expect(cursorDelta).toEqual({
        _tag: "delta",
        rootThreadId: tid(ROOT),
        rev: snap.rev + 1,
      });

      yield* treeSub.close();
      yield* emptySub.close();
    }).pipe(Effect.provide(setupLayer(phase3)));
  },
);

it.effect("slow subscriber overflow converts to resync followed by fresh snapshot", () => {
  resetAll();
  const phase3 = new Phase3World().idle(ROOT).idle(KID_A);
  return Effect.gen(function* () {
    const hub = yield* ForkOrchHub;
    const store = yield* OrchStore;
    yield* addLiveMember(KID_A, ROOT, "task-a");

    const fast = yield* openCollector(hub, {
      roots: [{ threadId: tid(ROOT), interests: ["todos"] }],
      modes: false,
    });
    yield* fast.take(); // bound
    const fastSnap = yield* fast.take();
    expect(fastSnap._tag).toBe("snapshot");
    if (fastSnap._tag !== "snapshot") return;
    const baseRev = fastSnap.rev;

    const slowItems = yield* Queue.unbounded<ForkOrchStreamItem>();
    const releaseSlow = yield* Deferred.make<void>();
    const slowReady = yield* Deferred.make<void>();
    let seen = 0;
    const slowFiber = yield* Effect.forkScoped(
      Stream.runForEach(
        hub.subscribe({
          roots: [{ threadId: tid(ROOT), interests: ["todos"] }],
          modes: false,
        }),
        (item) =>
          Effect.gen(function* () {
            yield* Queue.offer(slowItems, item);
            seen += 1;
            if (seen === 2) {
              yield* Deferred.succeed(slowReady, undefined);
              yield* Deferred.await(releaseSlow);
            }
          }),
      ),
    );

    yield* Deferred.await(slowReady);
    const initial = [yield* Queue.take(slowItems), yield* Queue.take(slowItems)];
    expect(initial.map((i) => i._tag)).toEqual(["bound", "snapshot"]);

    for (let i = 1; i <= 4; i += 1) {
      yield* upsertTodo(store, ROOT, { id: `ov-${i}`, title: `Overflow ${i}` });
      yield* hub.markDirty(ROOT, ["todos"]);
      const d = yield* fast.take();
      expect(d._tag === "delta" ? d.rev : -1).toBe(baseRev + i);
    }

    yield* Deferred.succeed(releaseSlow, undefined);
    const resync = yield* Queue.take(slowItems);
    const freshSnap = yield* Queue.take(slowItems);
    expect(resync).toEqual({ _tag: "resync", rootThreadId: tid(ROOT) });
    expect(freshSnap._tag).toBe("snapshot");
    if (freshSnap._tag === "snapshot") {
      expect(freshSnap.rev).toBe(baseRev + 4);
      expect((freshSnap.sections.todos ?? []).map((t) => t.id).toSorted()).toEqual([
        "ov-1",
        "ov-2",
        "ov-3",
        "ov-4",
      ]);
    }

    yield* upsertTodo(store, ROOT, { id: "ov-5", title: "Overflow 5" });
    yield* hub.markDirty(ROOT, ["todos"]);
    const nextDelta = yield* Queue.take(slowItems);
    expect(nextDelta._tag === "delta" ? nextDelta.rev : -1).toBe(baseRev + 5);

    yield* Fiber.interrupt(slowFiber);
    yield* fast.close();
  }).pipe(Effect.provide(setupLayer(phase3, { subscriberBufferSize: 2 })));
});

it.effect("interest gating skips burn when no subscriber wants burn", () => {
  resetAll();
  const phase3 = new Phase3World().idle(ROOT).working(KID_A);
  const builds = new Map<OpsSection, number>();
  return Effect.gen(function* () {
    const hub = yield* ForkOrchHub;
    yield* addLiveMember(KID_A, ROOT, "task-a");

    const treeSub = yield* openCollector(hub, {
      roots: [{ threadId: tid(ROOT), interests: ["tree"] }],
      modes: false,
    });
    yield* treeSub.takeN(2);

    noteBurnEvent(
      {
        type: "provider-turn.updated",
        threadId: tid(KID_A),
        payload: {
          id: "pt-1",
          runAttemptId: null,
          status: "completed",
          turnTokenUsage: { usageStatus: "complete", inputTokens: 100, outputTokens: 20 },
        },
      } as never,
      ROOT,
    );
    yield* publishBurn;
    yield* hub.markDirty(ROOT, ["burn", "plan", "questions"]);

    phase3.idle(KID_A);
    noteTreeEvent({ type: "run.updated", threadId: KID_A, payload: {} } as never);
    yield* hub.markDirty(ROOT, ["tree"]);
    yield* treeSub.take();

    expect(builds.get("burn") ?? 0).toBe(0);
    expect(builds.get("plan") ?? 0).toBe(0);
    expect(builds.get("questions") ?? 0).toBe(0);

    const burnSub = yield* openCollector(hub, {
      roots: [{ threadId: tid(ROOT), interests: ["burn"] }],
      modes: false,
    });
    yield* burnSub.takeN(2);
    expect(builds.get("burn")).toBe(1);

    yield* burnSub.close();
    yield* treeSub.close();
  }).pipe(
    Effect.provide(
      setupLayer(phase3, {
        onSectionBuild: (_root, section) =>
          Effect.sync(() => void builds.set(section, (builds.get(section) ?? 0) + 1)),
      }),
    ),
  );
});

it.effect(
  "dirty marks arriving after reads during an in-flight recompute trigger exactly one more pass",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT).working(KID_A);
    return Effect.gen(function* () {
      const pass2AfterRead = yield* Deferred.make<void>();
      const pass2Release = yield* Deferred.make<void>();
      let treeBuilds = 0;

      const layer = setupLayer(phase3, {
        onSectionBuild: (_root, section) =>
          Effect.sync(() => {
            if (section === "tree") treeBuilds += 1;
          }),
        onAfterRootRead: (_root, sections) =>
          Effect.gen(function* () {
            if (!sections.has("tree") || treeBuilds !== 2) return;
            yield* Deferred.succeed(pass2AfterRead, undefined);
            yield* Deferred.await(pass2Release);
          }),
      });

      yield* Effect.gen(function* () {
        const hub = yield* ForkOrchHub;
        yield* addLiveMember(KID_A, ROOT, "task-a");

        const sub = yield* openCollector(hub, {
          roots: [{ threadId: tid(ROOT), interests: ["tree"] }],
          modes: false,
        });
        yield* sub.takeN(2);
        expect(treeBuilds).toBe(1);

        // Trigger pass 2 and pause AFTER pass 2 has already read the old state (`idle`).
        phase3.idle(KID_A);
        noteTreeEvent({ type: "run.updated", threadId: KID_A, payload: {} } as never);
        yield* hub.markDirty(ROOT, ["tree"]);
        yield* Deferred.await(pass2AfterRead);

        // Write a new state (`input`) + fire 5 dirty marks AFTER pass 2's reads finished.
        phase3.working(KID_A, {
          pendingRuntimeRequest: { id: "req-mid", kind: "approval" } as never,
        });
        noteTreeEvent({ type: "runtime-request.updated", threadId: KID_A, payload: {} } as never);
        for (let i = 0; i < 5; i += 1) {
          yield* hub.markDirty(ROOT, ["tree"]);
        }

        yield* Deferred.succeed(pass2Release, undefined);

        // Pass 2 emits `idle`, then pass 3 (exactly one more pass) emits `input`!
        const d2 = yield* sub.take();
        const d3 = yield* sub.take();
        expect(d2._tag).toBe("delta");
        expect(d3._tag).toBe("delta");
        if (d2._tag === "delta" && d3._tag === "delta") {
          expect(d2.tree?.upsert.find((n) => n.threadId === tid(KID_A))?.status).toBe("idle");
          expect(d3.tree?.upsert.find((n) => n.threadId === tid(KID_A))?.status).toBe("input");
        }
        expect(treeBuilds).toBe(3);

        yield* sub.close();
      }).pipe(Effect.provide(layer));
    });
  },
);

it.effect(
  "snapshot and modesSnapshot wait for in-flight passes (+1) and post-read dirty marks (+2)",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT).idle(KID_A).idle(KID_B);
    return Effect.gen(function* () {
      const rootAfterRead = yield* Deferred.make<void>();
      const rootRelease = yield* Deferred.make<void>();
      const modesAfterRead = yield* Deferred.make<void>();
      const modesRelease = yield* Deferred.make<void>();
      let rootPass = 0;
      let modesPass = 0;

      const layer = setupLayer(phase3, {
        onSectionBuild: (_root, section) =>
          Effect.sync(() => {
            if (section === "todos") rootPass += 1;
          }),
        onAfterRootRead: (_root, sections) =>
          Effect.gen(function* () {
            if (!sections.has("todos") || rootPass !== 2) return;
            yield* Deferred.succeed(rootAfterRead, undefined);
            yield* Deferred.await(rootRelease);
          }),
        onModesBuild: () =>
          Effect.sync(() => {
            modesPass += 1;
          }),
        onAfterModesRead: () =>
          Effect.gen(function* () {
            if (modesPass !== 2) return;
            yield* Deferred.succeed(modesAfterRead, undefined);
            yield* Deferred.await(modesRelease);
          }),
      });

      yield* Effect.gen(function* () {
        const hub = yield* ForkOrchHub;
        const store = yield* OrchStore;

        // Subscribe so dirty marks start recompute passes immediately.
        const sub = yield* openCollector(hub, {
          roots: [{ threadId: tid(ROOT), interests: ["todos"] }],
          modes: true,
        });
        yield* sub.takeN(3); // bound + snapshot + modesSnapshot

        // 1) Root: write `t1`, start pass 2, pause AFTER pass 2 read `t1` (before commit).
        yield* upsertTodo(store, ROOT, { id: "t1", title: "Pass 2 todo" });
        yield* hub.markDirty(ROOT, ["todos"]);
        yield* Deferred.await(rootAfterRead);

        // (a) Snapshot while pass 2 is building (clean dirty set) waits for pass 2 (+1) and sees `t1`!
        const snapWhileBuilding = yield* Effect.forkScoped(hub.snapshot(ROOT, ["todos"]));

        // (b) Write `t2` and mark dirty AFTER pass 2's read -> snapshot must wait for pass 3 (+2) and see `t2`!
        yield* upsertTodo(store, ROOT, { id: "t2", title: "Pass 3 todo" });
        yield* hub.markDirty(ROOT, ["todos"]);
        const snapAfterMidMark = yield* Effect.forkScoped(hub.snapshot(ROOT, ["todos"]));

        yield* Deferred.succeed(rootRelease, undefined);
        const r1 = yield* Fiber.join(snapWhileBuilding);
        const r2 = yield* Fiber.join(snapAfterMidMark);
        expect((r1.sections.todos ?? []).some((t) => t.id === "t1")).toBe(true);
        expect((r2.sections.todos ?? []).map((t) => t.id).toSorted()).toEqual(["t1", "t2"]);

        // 2) Modes: add KID_A, start modes pass 2, pause AFTER pass 2 read KID_A.
        yield* addLiveMember(KID_A, ROOT, "task-a");
        Bus.publish({ type: "members", rootThreadId: ROOT, threadIds: [KID_A] });
        yield* Deferred.await(modesAfterRead);

        // (a) modesSnapshot while pass 2 is building does NOT return stale pre-KID_A state.
        const modesWhileBuilding = yield* Effect.forkScoped(hub.modesSnapshot);

        // (b) Add KID_B after pass 2's read -> modesSnapshot waits for pass 3 (+2) and sees both KID_A and KID_B!
        yield* addLiveMember(KID_B, ROOT, "task-b");
        Bus.publish({ type: "members", rootThreadId: ROOT, threadIds: [KID_B] });
        const modesAfterMidMark = yield* Effect.forkScoped(hub.modesSnapshot);

        yield* Deferred.succeed(modesRelease, undefined);
        const m1 = yield* Fiber.join(modesWhileBuilding);
        const m2 = yield* Fiber.join(modesAfterMidMark);
        expect(m1.members.some((m) => m.threadId === tid(KID_A))).toBe(true);
        expect(m2.members.map((m) => m.threadId).toSorted()).toEqual([tid(KID_A), tid(KID_B)]);

        yield* sub.close();
      }).pipe(Effect.provide(layer));
    });
  },
);

it.effect(
  "per-list todo cap keeps every list up to its cap and root-wide ceiling fills open (root first) then closed",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT).idle(KID_A).idle(KID_B).idle(KID_C);
    return Effect.gen(function* () {
      const hub = yield* ForkOrchHub;
      const store = yield* OrchStore;
      yield* addLiveMember(KID_A, ROOT, "task-a");
      yield* addLiveMember(KID_B, ROOT, "task-b");
      yield* addLiveMember(KID_C, ROOT, "task-c");

      // 1) Per-list cap (3 per list, generous root ceiling): viewer KID_C's list is never cut by siblings.
      for (let i = 1; i <= 6; i += 1) {
        yield* upsertTodo(store, KID_A, { id: `a-${i}`, title: `A ${i}` });
        yield* upsertTodo(store, KID_B, { id: `b-${i}`, title: `B ${i}` });
      }
      yield* upsertTodo(store, KID_C, { id: "c-1", title: "Viewer 1" });
      yield* upsertTodo(store, KID_C, { id: "c-2", title: "Viewer 2" });
      yield* upsertTodo(store, ROOT, { id: "r-1", title: "Root 1" });

      const snap = yield* hub.snapshot(KID_C, ["todos"]);
      const todos = snap.sections.todos ?? [];
      expect(todos.filter((t) => t.threadId === tid(KID_A))).toHaveLength(3);
      expect(todos.filter((t) => t.threadId === tid(KID_B))).toHaveLength(3);
      expect(
        todos
          .filter((t) => t.threadId === tid(KID_C))
          .map((t) => t.id)
          .toSorted(),
      ).toEqual(["c-1", "c-2"]);
      expect(todos.filter((t) => t.threadId === tid(ROOT)).map((t) => t.id)).toEqual(["r-1"]);

      // 2) Root-wide ceiling: add closed todo on ROOT, then check ceiling = 5 keeps all open todos (root first) before any closed.
      yield* upsertTodo(store, ROOT, { id: "r-closed", title: "Root Closed" });
      yield* ownerTodoAction(store, ROOT, "r-closed", 1, "done", false);

      const capped = yield* todosAndFlags(ROOT, 3, 5);
      expect(capped.todos).toHaveLength(5);
      expect(capped.todos.every((t) => t.status === "pending" || t.status === "in_progress")).toBe(
        true,
      );
      expect(capped.todos[0]?.id).toBe("r-1");

      // When ceiling allows room after all 9 open todos (ceiling = 10), root's recent closed todo fills slot 10.
      const withClosed = yield* todosAndFlags(ROOT, 3, 10);
      expect(withClosed.todos).toHaveLength(10);
      expect(withClosed.todos[9]?.id).toBe("r-closed");
    }).pipe(Effect.provide(setupLayer(phase3, { todoPerListLimit: 3 })));
  },
);

it.effect("default root-wide todo ceiling caps a large root at OPS_TODO_ROOT_LIMIT (1,500)", () => {
  resetAll();
  const phase3 = new Phase3World().idle(ROOT);
  for (let i = 0; i < 9; i += 1) phase3.idle(`thread:big-${i}`);
  return Effect.gen(function* () {
    yield* seedTodos(ROOT, 100, "r");
    for (let i = 0; i < 9; i += 1) {
      const id = `thread:big-${i}`;
      yield* addLiveMember(id, ROOT, `task-big-${i}`);
      yield* seedTodos(id, 200, `m${i}`);
    }
    // 100 + 9 * 200 = 1,900 open todos > OPS_TODO_ROOT_LIMIT (1,500).
    const lists = yield* todosAndFlags(ROOT);
    expect(lists.todos).toHaveLength(OPS_TODO_ROOT_LIMIT);
    expect(lists.todos.filter((t) => t.threadId === tid(ROOT))).toHaveLength(100);
  }).pipe(Effect.provide(setupLayer(phase3)));
});

it.effect(
  "evicts idle root model after TTL, serves non-member bound null, and emits one recompute span",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT).idle(KID_A).idle(PLAIN);
    let treeBuilds = 0;
    const spans: Array<Tracer.NativeSpan> = [];
    const captureTracer = Tracer.make({
      span: (options) => {
        const span = new Tracer.NativeSpan(options);
        spans.push(span);
        return span;
      },
    });

    return Effect.gen(function* () {
      const hub = yield* ForkOrchHub;
      yield* addLiveMember(KID_A, ROOT, "task-a");

      const notMember = yield* Effect.exit(hub.snapshot(PLAIN, ["tree"]));
      expect(notMember._tag).toBe("Failure");
      if (notMember._tag === "Failure") {
        expect(
          notMember.cause.reasons[0]?._tag === "Fail" &&
            isForkOrchNotMemberError(notMember.cause.reasons[0].error),
        ).toBe(true);
      }

      const unboundSub = yield* openCollector(hub, {
        roots: [{ threadId: tid(PLAIN), interests: ["tree"] }],
        modes: false,
      });
      expect(yield* unboundSub.take()).toEqual({
        _tag: "bound",
        threadId: tid(PLAIN),
        rootThreadId: null,
      });
      yield* unboundSub.close();

      const first = yield* hub.snapshot(ROOT, ["tree"]);
      const second = yield* hub.snapshot(ROOT, ["tree"]);
      expect(first.rev).toBe(second.rev);
      expect(treeBuilds).toBe(1);

      const recomputeSpans = spans.filter((s) => s.name === "ForkOrchHub.recompute");
      expect(recomputeSpans).toHaveLength(1);
      expect(recomputeSpans[0]!.attributes.get("root")).toBe(ROOT);
      expect(recomputeSpans[0]!.attributes.get("dirty")).toBe("tree");
      expect(recomputeSpans[0]!.attributes.get("nodes")).toBe(2);
      expect(typeof recomputeSpans[0]!.attributes.get("patchBytes")).toBe("number");
      expect(typeof recomputeSpans[0]!.attributes.get("changed")).toBe("boolean");

      yield* TestClock.adjust(Duration.seconds(6));
      const third = yield* hub.snapshot(ROOT, ["tree"]);
      expect(treeBuilds).toBe(2);
      expect(third.rev).toBeGreaterThan(first.rev);
    }).pipe(
      Effect.provide(
        setupLayer(phase3, {
          idleTtl: Duration.seconds(5),
          onSectionBuild: (_root, section) =>
            Effect.sync(() => {
              if (section === "tree") treeBuilds += 1;
            }),
        }),
      ),
      Effect.withTracer(captureTracer),
    );
  },
);

it.effect(
  "bus publish delivers dirty marks losslessly when ROOT event precedes 300 other events",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const hub = yield* ForkOrchHub;
      const store = yield* OrchStore;

      const sub = yield* openCollector(hub, {
        roots: [{ threadId: tid(ROOT), interests: ["todos"] }],
        modes: false,
      });
      yield* sub.takeN(2);

      // Publish ROOT event FIRST, then 300 others (the old Queue.sliding(256) would have evicted ROOT!).
      yield* upsertTodo(store, ROOT, { id: "before-burst", title: "Never evicted" });
      Bus.publish({ type: "ops", rootThreadId: ROOT, sections: ["todos"] });
      for (let i = 0; i < 300; i += 1) {
        Bus.publish({ type: "ops", rootThreadId: "thread:other", sections: ["tree"] });
      }

      const delta = yield* sub.take();
      expect(delta._tag).toBe("delta");
      if (delta._tag === "delta") {
        expect(delta.todos?.upsert.some((t) => t.id === "before-burst")).toBe(true);
      }

      yield* sub.close();
    }).pipe(Effect.provide(setupLayer(phase3)));
  },
);

it.effect("modes ring replays deltas when modesAfterRev is in ring and snapshots on gap", () => {
  resetAll();
  const phase3 = new Phase3World().idle(ROOT).idle(KID_A).idle(KID_B).idle(KID_C);
  return Effect.gen(function* () {
    const hub = yield* ForkOrchHub;

    const driver = yield* openCollector(hub, { roots: [], modes: true });
    const snap = yield* driver.take();
    expect(snap._tag).toBe("modesSnapshot");
    if (snap._tag !== "modesSnapshot") return;
    const baseRev = snap.rev;

    // 3 member additions -> modes rev baseRev + 1, +2, +3 (ring size 2 holds +2, +3).
    const additions = [
      [KID_A, "task-a"],
      [KID_B, "task-b"],
      [KID_C, "task-c"],
    ] as const;
    for (const [index, [kid, taskId]] of additions.entries()) {
      yield* addLiveMember(kid, ROOT, taskId);
      Bus.publish({ type: "members", rootThreadId: ROOT, threadIds: [kid] });
      const item = yield* driver.take();
      expect(item._tag).toBe("modes");
      expect(item._tag === "modes" ? item.rev : -1).toBe(baseRev + index + 1);
    }

    // modesAfterRev = baseRev + 2 is in ring -> replays +3 without modesSnapshot.
    const replay = yield* openCollector(hub, {
      roots: [],
      modes: true,
      modesAfterRev: baseRev + 2,
    });
    const replayed = yield* replay.take();
    expect(replayed._tag).toBe("modes");
    expect(replayed._tag === "modes" ? replayed.rev : -1).toBe(baseRev + 3);

    // modesAfterRev = baseRev is evicted -> sends modesSnapshot at baseRev + 3.
    const stale = yield* openCollector(hub, {
      roots: [],
      modes: true,
      modesAfterRev: baseRev,
    });
    const resnapped = yield* stale.take();
    expect(resnapped._tag).toBe("modesSnapshot");
    expect(resnapped._tag === "modesSnapshot" ? resnapped.rev : -1).toBe(baseRev + 3);

    yield* replay.close();
    yield* stale.close();
    yield* driver.close();
  }).pipe(Effect.provide(setupLayer(phase3, { ringSize: 2 })));
});

const ids = (count: number, from = 0) => Array.from({ length: count }, (_, i) => `n${from + i}`);

const expectFolds = (prev: ReadonlyArray<string>, next: ReadonlyArray<string>) => {
  const splices = diffOrder(prev, next);
  if (splices === undefined) {
    expect(next).toEqual(prev);
    return splices;
  }
  expect(applySplices(prev, splices)).toEqual(next);
  return splices;
};

it("diffOrder returns undefined for equal orders and one small splice for a single insert or remove", () => {
  const base = ["a", "b", "c", "d", "e"];
  expect(diffOrder(base, [...base])).toBeUndefined();
  expect(diffOrder([], [])).toBeUndefined();
  expect(diffOrder(base, base.toSpliced(0, 0, "x"))).toEqual([{ at: 0, remove: 0, insert: ["x"] }]);
  expect(diffOrder(base, base.toSpliced(2, 0, "x"))).toEqual([{ at: 2, remove: 0, insert: ["x"] }]);
  expect(diffOrder(base, base.toSpliced(5, 0, "x"))).toEqual([{ at: 5, remove: 0, insert: ["x"] }]);
  expect(diffOrder(base, base.toSpliced(0, 1))).toEqual([{ at: 0, remove: 1, insert: [] }]);
  expect(diffOrder(base, base.toSpliced(2, 1))).toEqual([{ at: 2, remove: 1, insert: [] }]);
  expect(diffOrder(base, base.toSpliced(4, 1))).toEqual([{ at: 4, remove: 1, insert: [] }]);
});

it("diffOrder gives two small splices for a spawn inside a capped window and for an end", () => {
  const prev = ids(200);
  const spawned = [...prev.slice(0, 9), "spawned", ...prev.slice(9, 199)];
  const spawn = expectFolds(prev, spawned)!;
  expect(spawn).toEqual([
    { at: 199, remove: 1, insert: [] },
    { at: 9, remove: 0, insert: ["spawned"] },
  ]);
  const ended = prev.toSpliced(40, 1);
  expect(expectFolds(prev, ended)).toEqual([{ at: 40, remove: 1, insert: [] }]);
  const endAndReplace = [...prev.slice(0, 40), ...prev.slice(41), "tail-new"];
  const swapped = expectFolds(prev, endAndReplace)!;
  expect(swapped).toEqual([
    { at: 40, remove: 1, insert: [] },
    { at: 199, remove: 0, insert: ["tail-new"] },
  ]);
  expect(JSON.stringify(swapped).length).toBeLessThan(150);
});

it("diffOrder folds scattered inserts and removes as removal runs then insertion runs", () => {
  const prev = ids(200);
  const next = [
    "x",
    ...prev.slice(1, 50),
    "y",
    "z",
    ...prev.slice(52, 150),
    ...prev.slice(153, 200),
    "w",
  ];
  const splices = expectFolds(prev, next)!;
  expect(splices).toEqual([
    { at: 150, remove: 3, insert: [] },
    { at: 50, remove: 2, insert: [] },
    { at: 0, remove: 1, insert: [] },
    { at: 0, remove: 0, insert: ["x"] },
    { at: 50, remove: 0, insert: ["y", "z"] },
    { at: 197, remove: 0, insert: ["w"] },
  ]);
});

it("diffOrder keeps the single trim splice when it encodes smaller than the scattered ones", () => {
  const prev = ids(12);
  const next = ["x", "n1", "n2", "y", "z", "n5", "n6", "n9", "n10", "n11", "w"];
  expect(expectFolds(prev, next)).toHaveLength(1);
});

it("diffOrder falls back to one prefix and suffix splice when the common ids are reordered", () => {
  const base = ["a", "b", "c", "d", "e"];
  expect(expectFolds(base, ["a", "c", "b", "d", "e"])).toEqual([
    { at: 1, remove: 2, insert: ["c", "b"] },
  ]);
  expect(expectFolds(base, ["e", "d", "c", "b", "a"])).toHaveLength(1);
  expect(expectFolds(base, ["e", "a", "b", "c", "d"])).toHaveLength(1);
  expect(expectFolds(base, ["b", "a", "x", "d"])).toHaveLength(1);
  expect(expectFolds(base, ["x", "y", "z"])).toHaveLength(1);
  expect(expectFolds(base, [])).toHaveLength(1);
  expect(diffOrder([], base)).toEqual([{ at: 0, remove: 0, insert: base }]);
});

it("diffOrder never encodes more than the single trim splice", () => {
  const prev = ids(8);
  const next = ["n7", "q", "n0", "n1", "n2", "n3", "n4", "n5", "n6"];
  const splices = expectFolds(prev, next)!;
  expect(splices).toHaveLength(1);
});

it.effect(
  "isolates a failing cold root from other roots and modes and delivers its snapshot on recovery",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT).idle(ROOT_B);
    let failRootBTree = true;
    let rootBTreeAttempts = 0;
    const spans: Array<Tracer.NativeSpan> = [];
    const captureTracer = Tracer.make({
      span: (options) => {
        const span = new Tracer.NativeSpan(options);
        spans.push(span);
        return span;
      },
    });

    return Effect.gen(function* () {
      const hub = yield* ForkOrchHub;
      const store = yield* OrchStore;

      const sub = yield* openCollector(hub, {
        roots: [
          { threadId: tid(ROOT), interests: ["todos"] },
          { threadId: tid(ROOT_B), interests: ["tree"] },
        ],
        modes: true,
      });

      const initial = yield* sub.takeN(4);
      expect(initial.map((item) => item._tag)).toEqual([
        "bound",
        "bound",
        "snapshot",
        "modesSnapshot",
      ]);
      expect(initial[2]?._tag === "snapshot" ? initial[2].rootThreadId : null).toBe(tid(ROOT));
      expect(rootBTreeAttempts).toBe(1);

      // Root A keeps streaming deltas while cold root B is failing.
      yield* upsertTodo(store, ROOT, { id: "a-while-b-fails", title: "Root A alive" });
      yield* hub.markDirty(ROOT, ["todos"]);
      const deltaA = yield* sub.take();
      expect(deltaA._tag).toBe("delta");
      if (deltaA._tag === "delta") {
        expect(deltaA.rootThreadId).toBe(tid(ROOT));
        expect(deltaA.todos?.upsert.map((t) => t.id)).toEqual(["a-while-b-fails"]);
      }

      // First backoff retry fails without adding a recompute span.
      const spansBeforeRetry = spans.filter((s) => s.name === "ForkOrchHub.recompute").length;
      yield* TestClock.adjust(Duration.seconds(1));
      expect(rootBTreeAttempts).toBe(2);
      expect(spans.filter((s) => s.name === "ForkOrchHub.recompute")).toHaveLength(
        spansBeforeRetry,
      );

      // One-shot HTTP snapshot still fails with ForkOrchHubError while root B is broken.
      const snapErr = yield* hub.snapshot(ROOT_B, ["tree"]).pipe(Effect.flip);
      expect(snapErr).toBeInstanceOf(ForkOrchHubError);
      expect(rootBTreeAttempts).toBe(3);

      // Recover root B; after the 4s backoff step (attempt 3), B's snapshot arrives on the existing stream.
      failRootBTree = false;
      yield* TestClock.adjust(Duration.seconds(4));
      const snapB = yield* sub.take();
      expect(snapB._tag).toBe("snapshot");
      if (snapB._tag === "snapshot") {
        expect(snapB.rootThreadId).toBe(tid(ROOT_B));
        expect(snapB.sections.tree?.length).toBeGreaterThan(0);
      }

      yield* sub.close();
    }).pipe(
      Effect.provide(
        setupLayer(
          phase3,
          {
            onSectionBuild: (rootThreadId, section) =>
              rootThreadId === ROOT_B && section === "tree"
                ? Effect.suspend(() => {
                    rootBTreeAttempts += 1;
                    return failRootBTree
                      ? Effect.fail(
                          new ForkOrchHubError({ operation: "test", cause: "root B tree down" }),
                        )
                      : Effect.void;
                  })
                : Effect.void,
          },
          [ROOT, ROOT_B],
        ),
      ),
      Effect.withTracer(captureTracer),
    );
  },
);

it.effect(
  "failing warm section emits nothing without bumping rev and emits one contiguous delta on recovery",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT).working(KID_A);
    let failTree = false;
    let treeAttempts = 0;
    const spans: Array<Tracer.NativeSpan> = [];
    const captureTracer = Tracer.make({
      span: (options) => {
        const span = new Tracer.NativeSpan(options);
        spans.push(span);
        return span;
      },
    });

    return Effect.gen(function* () {
      const hub = yield* ForkOrchHub;
      yield* addLiveMember(KID_A, ROOT, "task-a");

      const sub = yield* openCollector(hub, {
        roots: [{ threadId: tid(ROOT), interests: ["tree", "todos"] }],
        modes: false,
      });
      yield* sub.take();
      const snap = yield* sub.take();
      expect(snap._tag).toBe("snapshot");
      if (snap._tag !== "snapshot") return;
      const baseRev = snap.rev;

      // Break tree on a warm root and trigger dirty marks + backoff retries.
      failTree = true;
      phase3.idle(KID_A);
      noteTreeEvent({ type: "run.updated", threadId: KID_A, payload: {} } as never);
      yield* hub.markDirty(ROOT, ["tree"]);
      yield* TestClock.adjust(0);
      const spansAfterFirstFail = spans.filter((s) => s.name === "ForkOrchHub.recompute").length;

      yield* TestClock.adjust(Duration.seconds(1));
      yield* hub.markDirty(ROOT, ["tree"]);
      yield* TestClock.adjust(0);
      expect(treeAttempts).toBeGreaterThanOrEqual(3);
      expect(spans.filter((s) => s.name === "ForkOrchHub.recompute")).toHaveLength(
        spansAfterFirstFail,
      );

      // Rev did not bump and no frame was queued for the failed section.
      const cleanSnap = yield* hub.snapshot(ROOT, ["todos"]);
      expect(cleanSnap.rev).toBe(baseRev);
      expect(yield* Queue.size(sub.queue)).toBe(0);

      // Recover tree; after backoff, one delta arrives at baseRev + 1 with the updated tree.
      failTree = false;
      yield* TestClock.adjust(Duration.seconds(4));
      const recovered = yield* sub.take();
      expect(recovered._tag).toBe("delta");
      if (recovered._tag === "delta") {
        expect(recovered.rev).toBe(baseRev + 1);
        expect(recovered.tree?.upsert.find((n) => n.threadId === tid(KID_A))?.status).toBe("idle");
      }

      yield* sub.close();
    }).pipe(
      Effect.provide(
        setupLayer(phase3, {
          onSectionBuild: (rootThreadId, section) =>
            rootThreadId === ROOT && section === "tree"
              ? Effect.suspend(() => {
                  treeAttempts += 1;
                  return failTree
                    ? Effect.fail(
                        new ForkOrchHubError({ operation: "test", cause: "warm tree failure" }),
                      )
                    : Effect.void;
                })
              : Effect.void,
        }),
      ),
      Effect.withTracer(captureTracer),
    );
  },
);

it.effect(
  "isolates a failing cold modes model so root traffic keeps flowing and delivers modesSnapshot on recovery",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT);
    let failModes = true;
    let modesAttempts = 0;

    return Effect.gen(function* () {
      const hub = yield* ForkOrchHub;
      const store = yield* OrchStore;

      const sub = yield* openCollector(hub, {
        roots: [{ threadId: tid(ROOT), interests: ["todos"] }],
        modes: true,
      });

      const initial = yield* sub.takeN(2);
      expect(initial.map((item) => item._tag)).toEqual(["bound", "snapshot"]);
      expect(modesAttempts).toBe(1);

      yield* upsertTodo(store, ROOT, { id: "root-while-modes-down", title: "Still flowing" });
      yield* hub.markDirty(ROOT, ["todos"]);
      const delta = yield* sub.take();
      expect(delta._tag).toBe("delta");

      const modesErr = yield* hub.modesSnapshot.pipe(Effect.flip);
      expect(modesErr).toBeInstanceOf(ForkOrchHubError);
      expect(modesAttempts).toBe(2);

      failModes = false;
      yield* TestClock.adjust(Duration.seconds(2));
      const modesSnap = yield* sub.take();
      expect(modesSnap._tag).toBe("modesSnapshot");

      yield* sub.close();
    }).pipe(
      Effect.provide(
        setupLayer(phase3, {
          onModesBuild: () =>
            Effect.suspend(() => {
              modesAttempts += 1;
              return failModes
                ? Effect.fail(new ForkOrchHubError({ operation: "test", cause: "modes down" }))
                : Effect.void;
            }),
        }),
      ),
    );
  },
);

it.effect(
  "skips a viewer whose membership resolution fails without emitting bound null while other viewers flow",
  () => {
    resetAll();
    const phase3 = new Phase3World().idle(ROOT).idle(ROOT_B);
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
    const failingStoreLayer = Layer.effect(
      OrchStore,
      Effect.gen(function* () {
        const inner = yield* OrchStore;
        return {
          ...inner,
          getMode: (threadId) =>
            threadId === ROOT_B
              ? Effect.fail(new OrchStoreError({ message: "simulated mode read failure" }))
              : inner.getMode(threadId),
        };
      }),
    ).pipe(Layer.provide(layerWithRoots([ROOT, ROOT_B], layerMemoryBare)));
    const layer = makeLayer().pipe(
      Layer.provideMerge(Layer.mergeAll(failingStoreLayer, threadsLayer, routing.layer())),
    );

    return Effect.gen(function* () {
      const hub = yield* ForkOrchHub;
      const store = yield* OrchStore;

      const sub = yield* openCollector(hub, {
        roots: [
          { threadId: tid(ROOT_B), interests: ["tree"] },
          { threadId: tid(ROOT), interests: ["todos"] },
        ],
        modes: false,
      });

      const bound = yield* sub.take();
      expect(bound).toEqual({ _tag: "bound", threadId: tid(ROOT), rootThreadId: tid(ROOT) });

      const snap = yield* sub.take();
      expect(snap._tag).toBe("snapshot");
      if (snap._tag === "snapshot") {
        expect(snap.rootThreadId).toBe(tid(ROOT));
      }

      yield* upsertTodo(store, ROOT, { id: "after-resolve-err", title: "Other viewer alive" });
      yield* hub.markDirty(ROOT, ["todos"]);
      const delta = yield* sub.take();
      expect(delta._tag).toBe("delta");
      if (delta._tag === "delta") {
        expect(delta.rootThreadId).toBe(tid(ROOT));
        expect(delta.todos?.upsert.map((t) => t.id)).toEqual(["after-resolve-err"]);
      }
      expect(yield* Queue.size(sub.queue)).toBe(0);

      yield* sub.close();
    }).pipe(Effect.provide(layer));
  },
);
