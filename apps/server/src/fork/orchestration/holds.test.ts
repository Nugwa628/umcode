import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { WorkflowsJobStore } from "../workflows/store.ts";
import { forkOrchestrationNotes } from "./context.ts";
import {
  aggregateHolds,
  computeHolds,
  decisionHoldItems,
  remoteHoldItems,
  shellHoldItems,
  todoHoldItems,
} from "./holds.ts";
import { STATUS_NOTE_KEY, STATUS_NOTE_MAX_BYTES, statusNote } from "./instructions.ts";
import { putMember } from "./membershipCache.ts";
import * as OpsHub from "./opsHub.ts";
import { endMember, member, Phase3World, seedTodos } from "./phase3.testkit.ts";
import { statusLayer, statusNoteFor } from "./status.ts";
import { OrchStore } from "./store.ts";
import { FakeRouting, layerWithRoots } from "./testkit.ts";
import { upsertTodo } from "./todos.ts";
import { noteTreeEvent } from "./treeCache.ts";

const ROOT = "thread:hold-root";
const LEAD = "thread:hold-lead";
const LEAF = "thread:hold-leaf";
const PR = "https://github.test/o/r/pull/3";

const jobsLayer = Layer.mock(WorkflowsJobStore)({
  openJobs: () =>
    Effect.succeed([
      { runId: "run-open", callerThreadId: LEAD, state: "running", pausedAt: null },
      {
        runId: "run-paused",
        callerThreadId: ROOT,
        state: "admitted",
        pausedAt: "2026-12-04T00:00:00.000Z",
      },
      {
        runId: "run-elsewhere",
        callerThreadId: "thread:stranger",
        state: "running",
        pausedAt: null,
      },
    ] as never),
  heldAttempts: (runId) =>
    Effect.succeed(
      (runId === "run-open"
        ? [{ runId, callName: "review", attemptKey: "review#0", holdReason: "capacity" }]
        : []) as never,
    ),
  openJobsByCallerThread: (threadId) =>
    Effect.succeed(
      (threadId === ROOT
        ? [{ runId: "run-paused", pausedAt: "2026-12-04T00:00:00.000Z" }]
        : []) as never,
    ),
});

const world = () =>
  new Phase3World()
    .idle(ROOT, { pullRequests: [{ url: PR, number: 3, watch: {} }] as never })
    .working(LEAD, {
      pendingBackgroundTasks: [
        { kind: "command", taskId: "bg-1", command: "vp build" },
        { kind: "subagent", taskId: "native" },
      ] as never,
    })
    .idle(LEAF, { pendingRuntimeRequest: { id: "req-1", kind: "approval" } as never });

const provide = (phase3: Phase3World, withJobs = true) => {
  const base = withJobs
    ? Layer.mergeAll(layerWithRoots([ROOT]), phase3.layer, jobsLayer, new FakeRouting().layer())
    : Layer.mergeAll(layerWithRoots([ROOT]), phase3.layer, new FakeRouting().layer());
  return Effect.provide(OpsHub.makeLayer().pipe(Layer.provideMerge(base)));
};

const tree = Effect.gen(function* () {
  yield* member(LEAD, ROOT, ROOT, { taskId: "task-lead" });
  yield* member(LEAF, LEAD, ROOT, { taskId: "task-leaf" });
  putMember(LEAD, {
    rootThreadId: ROOT,
    depth: 1,
    kind: "subagent",
    parentThreadId: ROOT,
    roleSlug: null,
  });
  putMember(LEAF, {
    rootThreadId: ROOT,
    depth: 2,
    kind: "subagent",
    parentThreadId: LEAD,
    roleSlug: null,
  });
});

it.effect("holds list every running and waiting source of the tree", () => {
  const phase3 = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* tree;
    yield* store.reserve(
      {
        id: "res-bound",
        rootThreadId: ROOT,
        parentThreadId: LEAD,
        kind: "remote_delegate",
        requestKey: "k1",
        requestNamespace: "ns",
        clientRequestId: "k1",
        environmentId: "env-vps",
      },
      24,
    );
    yield* store.bindReservation("res-bound", {
      taskId: "task-remote",
      childThreadId: "thread:remote",
    });
    yield* store.reserve(
      {
        id: "res-leased",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        kind: "remote_delegate",
        requestKey: "k2",
        requestNamespace: "ns",
        clientRequestId: "k2",
        environmentId: "env-lan",
        leaseUntil: "2026-12-04T01:00:00.000Z",
      },
      24,
    );
    yield* store.reserve(
      {
        id: "res-local",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        kind: "local_delegate",
        requestKey: "k3",
        requestNamespace: "ns",
        clientRequestId: "k3",
      },
      24,
    );
    yield* upsertTodo(store, ROOT, { id: "plain", title: "Plain" });
    yield* upsertTodo(store, LEAF, {
      id: "parked",
      title: "Parked",
      front: { state: "parked", why: "w", unparkCondition: "u" },
    });
    yield* upsertTodo(store, ROOT, { id: "gone", title: "Gone" });
    yield* store.todos.write({
      ...(yield* store.todos.get(ROOT, "gone"))!,
      status: "done",
      closedAt: "x",
      closedBy: "agent",
    });
    yield* store.todos.raiseFlag({
      threadId: LEAD,
      kind: "quiet",
      episode: "1",
      detail: { minutes: 12 },
    });
    yield* store.todos.raiseFlag({
      threadId: ROOT,
      kind: "needs_recheck",
      episode: "boot:b:plain",
      detail: { todoId: "plain", message: "Recheck" },
    });
    const holds = yield* computeHolds(ROOT);
    const ids = (items: ReadonlyArray<{ readonly id: string }>) =>
      items.map((item) => item.id).sort();
    expect(ids(holds.running)).toEqual(
      [
        `working:${LEAD}`,
        `bg:${LEAD}:bg-1`,
        "script:run-open",
        "script:run-paused",
        "remote:res-bound",
        "remote:res-leased",
      ].sort(),
    );
    expect(ids(holds.waiting)).toEqual(
      [
        `request:${LEAF}:req-1`,
        `pr:${ROOT}:${PR}`,
        "paused:run-paused",
        "held:run-open:review#0",
        `todo:${ROOT}:plain`,
        `front:${LEAF}:parked`,
        `flag:${LEAD}:quiet:1`,
        `flag:${ROOT}:needs_recheck:boot:b:plain`,
      ].sort(),
    );
    expect(holds.total).toBe(holds.running.length + holds.waiting.length);
    const byId = new Map(
      [...holds.running, ...holds.waiting].map((item) => [item.id, item] as const),
    );
    expect(byId.get("remote:res-leased")?.detail).toBe(
      "linked launch unconfirmed until 2026-12-04T01:00:00.000Z",
    );
    expect(byId.get("remote:res-bound")).toMatchObject({ title: "Task on env-vps", detail: null });
    expect(byId.get("held:run-open:review#0")?.detail).toBe("capacity");
    expect(byId.get(`todo:${ROOT}:plain`)?.needsRecheck).toBe(true);
    expect(byId.get(`flag:${ROOT}:needs_recheck:boot:b:plain`)).toMatchObject({
      flagKind: "needs_recheck",
      todoId: "plain",
    });
  }).pipe(provide(phase3));
});

it.effect(
  "the status note goes to the root and to leads only, and stays under the byte cap",
  () => {
    const phase3 = world();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* tree;
      expect(yield* statusNoteFor(LEAF)).toBeNull();
      yield* store.todos.raiseFlag({
        threadId: LEAF,
        kind: "quiet",
        episode: "1",
        detail: { minutes: 12 },
      });
      yield* upsertTodo(store, LEAD, { id: "own", title: "Own" });
      const lead = yield* statusNoteFor(LEAD);
      expect(lead?.key).toBe(STATUS_NOTE_KEY);
      expect(lead?.text).toContain(`Quiet `);
      expect(lead?.text).toContain(`thread ${LEAF}`);
      yield* store.todos.raiseFlag({
        threadId: LEAF,
        kind: "needs_recheck",
        episode: "boot:b:x",
        detail: { todoId: "x", message: "Recheck x." },
      });
      yield* seedTodos(ROOT, 3);
      const root = (yield* statusNoteFor(ROOT))!;
      expect(root.text.split("\n")[0]).toMatch(
        /^Open todos here: 3 \(0 in progress, 3 pending, 0 parked, 0 needs owner\)\. Tree holds: \d+ running, \d+ waiting\.$/,
      );
      expect(root.text).toContain("Needs recheck after the server restart: 1 todos (Recheck x.)");
      expect(root.text).toContain("Paused scripts: run-paused.");
      for (let n = 0; n < 60; n++) {
        yield* store.todos.raiseFlag({
          threadId: `thread:hold-gone-${n}`,
          kind: "silent_exit",
          episode: `e${n}`,
          detail: { count: 2, parentThreadId: ROOT },
        });
      }
      const full = (yield* statusNoteFor(ROOT))!;
      expect(new TextEncoder().encode(full.text).length).toBeLessThanOrEqual(STATUS_NOTE_MAX_BYTES);
      expect(full.text).toMatch(/\+\d+ more; see the Ops dock\.$/);
    }).pipe(provide(phase3));
  },
);

it.effect(
  "a bloat flag is a Bloated worker hold and a Bloated line in its lead's status note",
  () => {
    const phase3 = world();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* tree;
      yield* store.todos.raiseFlag({
        threadId: LEAF,
        kind: "worker_bloat",
        episode: "b1",
        detail: { tokens: 260_000, items: 12, context: "ctx", message: "260k tokens · 12 items" },
      });
      const hold = (yield* computeHolds(ROOT)).waiting.find(
        (item) => item.id === `flag:${LEAF}:worker_bloat:b1`,
      );
      expect(hold).toMatchObject({
        kind: "flag",
        title: "Bloated worker",
        detail: "260k tokens · 12 items",
        flagKind: "worker_bloat",
        flagEpisode: "b1",
      });
      const note = yield* statusNoteFor(LEAD);
      expect(note?.text).toContain(`Bloated: thread ${LEAF} at 260k tokens · 12 items.`);
      expect(note?.text).not.toContain("Quiet ");
    }).pipe(provide(phase3));
  },
);

it.effect(
  "an ended child's surviving PR watch still holds the tree; a deleted one does not",
  () => {
    const childPr = "https://github.test/o/r/pull/8";
    const phase3 = world().idle(LEAF, {
      pendingRuntimeRequest: null,
      pullRequests: [{ url: childPr, number: 8, watch: {} }] as never,
    });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* tree;
      yield* endMember(LEAF);
      expect((yield* store.getMember(LEAF))?.endedAt).not.toBeNull();
      const holds = yield* computeHolds(ROOT);
      const watch = holds.waiting.find((item) => item.id === `pr:${LEAF}:${childPr}`);
      expect(watch).toMatchObject({ kind: "watched_pr", url: childPr });
      expect(holds.total).toBe(holds.running.length + holds.waiting.length);
      yield* store.softDeleteMember(LEAF, "2026-12-04T00:00:00.000Z");
      const after = yield* computeHolds(ROOT);
      expect(after.waiting.some((item) => item.id === `pr:${LEAF}:${childPr}`)).toBe(false);
      expect(after.total).toBe(holds.total - 1);
    }).pipe(provide(phase3));
  },
);

it.effect("holds count every open todo of a large tree without a row cap", () => {
  const phase3 = world();
  return Effect.gen(function* () {
    yield* tree;
    const lists = [ROOT, LEAD, LEAF];
    for (let n = 0; n < 3; n++) {
      yield* member(`thread:hold-extra-${n}`, ROOT, ROOT);
      lists.push(`thread:hold-extra-${n}`);
    }
    for (const list of lists) yield* seedTodos(list, 200);
    const holds = yield* computeHolds(ROOT);
    expect(holds.waiting.filter((item) => item.kind === "todo")).toHaveLength(1_200);
  }).pipe(provide(phase3));
});

it("statusNote keeps whole lines and never cuts one", () => {
  const lines = Array.from({ length: 40 }, (_, n) => `line ${n} ${"é".repeat(40)}`);
  const text = statusNote(lines);
  expect(new TextEncoder().encode(text).length).toBeLessThanOrEqual(STATUS_NOTE_MAX_BYTES);
  for (const line of text.split("\n").slice(0, -1)) expect(lines).toContain(line);
  expect(statusNote(["a", "b"])).toBe("a\nb");
});

it.effect(
  "the status layer appends the note to the turn's orchestration notes and removes it on release",
  () => {
    const phase3 = world();
    return Effect.gen(function* () {
      yield* tree;
      yield* seedTodos(ROOT, 1);
      const keys = (notes: ReadonlyArray<{ readonly key: string }>) =>
        notes.map((note) => note.key);
      expect(keys(yield* forkOrchestrationNotes(ROOT))).not.toContain(STATUS_NOTE_KEY);
      yield* Effect.scoped(
        Effect.gen(function* () {
          yield* Layer.build(statusLayer);
          expect(keys(yield* forkOrchestrationNotes(ROOT))).toContain(STATUS_NOTE_KEY);
          expect(keys(yield* forkOrchestrationNotes(LEAF))).not.toContain(STATUS_NOTE_KEY);
        }),
      );
      expect(keys(yield* forkOrchestrationNotes(ROOT))).not.toContain(STATUS_NOTE_KEY);
    }).pipe(provide(phase3));
  },
);

it.effect(
  "includes pending plan_decision holds and emits status note plan line on a quiet tree",
  () => {
    const quiet = new Phase3World().idle(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      expect(yield* statusNoteFor(ROOT)).toBeNull();

      const plan = yield* store.plans.init({
        planId: "plan_hold1",
        rootThreadId: ROOT,
        title: "Phase 6 Plan",
        createdBy: ROOT,
        nodes: [{ nodeId: "n1", title: "Work", kind: "review" }],
      });
      const created = yield* store.plans.addDecision(plan.planId, {
        nodeId: "decision-d1",
        title: "Decide",
        question: "Ship with strict mode?",
        dependsOn: ["n1"],
        createdBy: ROOT,
      });

      const holds = yield* computeHolds(ROOT);
      const decHold = holds.waiting.find((h) => h.kind === "plan_decision");
      expect(decHold).toMatchObject({
        id: `decision:${plan.planId}:${created.decision.decisionId}`,
        section: "waiting",
        kind: "plan_decision",
        title: "Ship with strict mode?",
        planDecisionId: created.decision.decisionId,
      });
      expect(decHold?.detail).toContain("1 prerequisite pending");

      // Quiet tree (0 todos, only active plan + decision hold) emits status note with plan line & updatedAt.
      const note = yield* statusNoteFor(ROOT);
      expect(note).not.toBeNull();
      expect(note!.text).toContain('Plan "Phase 6 Plan":');
      expect(note!.text).toContain("1 pending decisions");
      const latestPlan = (yield* store.plans.get(plan.planId))!;
      expect(note!.updatedAt >= latestPlan.updatedAt).toBe(true);

      // Resolving removes the plan_decision hold, yet quiet tree STILL emits status note because plan is active.
      yield* store.plans.transitionNodeStatus(plan.planId, "n1", {
        status: "done",
        doneVia: "direct",
      });
      yield* store.plans.resolveDecision(plan.planId, created.decision.decisionId, {
        answer: "yes",
        optionId: null,
        deferredFindingIds: [],
        resolvedBy: "owner",
      });
      const afterHolds = yield* computeHolds(ROOT);
      expect(afterHolds.waiting.some((h) => h.kind === "plan_decision")).toBe(false);
      expect(afterHolds.total).toBe(0);

      const quietWithActivePlan = yield* statusNoteFor(ROOT);
      expect(quietWithActivePlan).not.toBeNull();
      expect(quietWithActivePlan!.text).toContain('Plan "Phase 6 Plan":');
    }).pipe(provide(quiet, false));
  },
);

it.effect("holds read each shell once while warm and again after that thread's event", () => {
  const phase3 = world();
  const reads: Array<string> = [];
  phase3.shellGate = (id) => Effect.sync(() => void reads.push(id));
  return Effect.gen(function* () {
    yield* tree;
    const first = yield* computeHolds(ROOT);
    expect(reads.toSorted()).toEqual([LEAD, LEAF, ROOT].toSorted());
    expect(first.running.map((item) => item.kind)).toContain("background_task");

    phase3.idle(LEAD, { pendingBackgroundTasks: [] });
    reads.length = 0;
    expect((yield* computeHolds(ROOT)).running.map((item) => item.kind)).toContain(
      "background_task",
    );
    expect(reads).toEqual([]);

    noteTreeEvent({ type: "run.updated", threadId: LEAD, payload: {} } as never);
    const fresh = yield* computeHolds(ROOT);
    expect(reads).toEqual([LEAD]);
    expect(fresh.running.map((item) => item.kind)).not.toContain("background_task");
  }).pipe(provide(phase3));
});

it("pure per-thread and root hold builders aggregate to a HoldsView", () => {
  const leadBucket = shellHoldItems(ROOT, LEAD, {
    title: "Lead",
    deleted: false,
    activeRunId: "run-1",
    status: "running",
    activityRunStatus: "running",
    activityRunStartedAtMs: null,
    providerInstanceId: "codex",
    modelInstanceId: "codex",
    model: "gpt",
    activeBackground: 1,
    activeSubagents: 0,
    pendingRequestKind: "approval",
    pendingRequest: { id: "req-1", kind: "approval" },
    backgroundTasks: [
      {
        taskId: "bg-1",
        kind: "command",
        title: "vp test",
        identity: "bg-1",
        awaited: false,
        runId: null,
      },
    ],
    watchedPullRequests: [{ url: PR, number: 3 }],
    updatedAtMs: 0,
    blockedOnThreadWait: false,
  });
  const rootDeleted = shellHoldItems(ROOT, ROOT, {
    title: "Root",
    deleted: true,
    activeRunId: "run-0",
    status: "running",
    activityRunStatus: "running",
    activityRunStartedAtMs: null,
    providerInstanceId: "codex",
    modelInstanceId: "codex",
    model: "gpt",
    activeBackground: 0,
    activeSubagents: 0,
    pendingRequestKind: null,
    pendingRequest: null,
    backgroundTasks: [],
    watchedPullRequests: [],
    updatedAtMs: 0,
    blockedOnThreadWait: false,
  });
  const remote = remoteHoldItems([
    {
      id: "r1",
      rootThreadId: ROOT,
      parentThreadId: LEAD,
      kind: "remote_delegate",
      state: "bound",
      requestKey: "k",
      requestNamespace: "ns",
      clientRequestId: "k",
      taskId: "t1",
      childThreadId: null,
      childRunId: null,
      environmentId: "env-a",
      roleSlug: null,
      roleSource: null,
      routeJson: null,
      reviewSubject: null,
      releaseReason: null,
      leaseUntil: null,
      createdAt: "2026-12-04T00:00:00.000Z",
      updatedAt: "2026-12-04T00:00:00.000Z",
    },
  ]);
  const decisions = decisionHoldItems(ROOT, [
    {
      planId: "plan_1",
      decisionId: "D1",
      nodeId: "n1",
      rootThreadId: ROOT,
      question: "Ship it?",
      createdAt: "2026-12-04T00:00:00.000Z",
      prerequisitesPending: 0,
    },
  ]);
  const todos = todoHoldItems([], []);
  const view = aggregateHolds([
    rootDeleted,
    leadBucket,
    { running: remote },
    { waiting: todos },
    { waiting: decisions },
  ]);
  expect(view.total).toBe(6);
  expect(view.running.map((item) => item.id)).toEqual([
    `working:${LEAD}`,
    `bg:${LEAD}:bg-1`,
    "remote:r1",
  ]);
  expect(view.waiting.map((item) => item.id)).toEqual([
    `request:${LEAD}:req-1`,
    `pr:${LEAD}:${PR}`,
    "decision:plan_1:D1",
  ]);
});
