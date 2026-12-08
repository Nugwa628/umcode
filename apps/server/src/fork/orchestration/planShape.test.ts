import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import type {
  PlanDecisionRow,
  PlanEdgeRow,
  PlanFindingRow,
  PlanNodeRow,
  PlanRow,
  PlanSnapshot,
} from "./planStore.ts";
import { PLAN_LIMITS } from "./planWire.ts";
import {
  applyShapeOps,
  formatOpPrefix,
  normalizeShapeOp,
  toGateNodes,
  type ShapeOpInput,
} from "./planShape.ts";

const NOW = "2026-12-08T12:00:00.000Z";
const PLAN_ID = "plan_shape_test_1";

const makePlan = (overrides: Partial<PlanRow> = {}): PlanRow => ({
  planId: PLAN_ID,
  rootThreadId: "thread-root",
  title: "Test Plan",
  state: "active",
  archiveReason: null,
  policy: { rules: [], builtins: [] },
  policyRevision: 1,
  nextFinding: 1,
  nextDecision: 1,
  revision: 1,
  createdBy: "thread-root",
  createdAt: NOW,
  updatedAt: NOW,
  archivedAt: null,
  workspacePath: null,
  workspaceCommonDir: null,
  ambientFiles: [],
  structuralRevision: 1,
  reviewState: "unreviewed",
  reviewRevision: null,
  reviewGeneration: 0,
  reviewerThreadId: null,
  reviewReason: null,
  reviewNote: null,
  reviewedAt: null,
  ...overrides,
});

const makeNode = (nodeId: string, overrides: Partial<PlanNodeRow> = {}): PlanNodeRow => ({
  planId: PLAN_ID,
  nodeId,
  title: `Node ${nodeId}`,
  kind: "lane",
  status: "pending",
  allowEmpty: false,
  ownedFiles: [],
  produces: [],
  consumes: [],
  launchAttemptId: null,
  launchCount: 0,
  dispatchCommandId: null,
  clientRequestAlias: null,
  dispatchEpoch: 0,
  claimedAt: null,
  claimRootHead: null,
  threadId: null,
  lastThreadId: null,
  lastHead: null,
  taskId: null,
  worktreePath: null,
  baseCommitSha: null,
  baseSource: null,
  stampId: null,
  verifiedHeadSha: null,
  doneVia: null,
  attestedSha: null,
  reviewSlot: null,
  exclusiveResource: null,
  reuseThreadId: null,
  baseTree: null,
  artifactPath: null,
  notes: null,
  spec: null,
  sortKey: 0,
  revision: 1,
  createdAt: NOW,
  updatedAt: NOW,
  startedAt: null,
  finishedAt: null,
  ...overrides,
});

const makeEdge = (nodeId: string, dependsOn: string): PlanEdgeRow => ({
  planId: PLAN_ID,
  nodeId,
  dependsOn,
});

const makeFinding = (
  findingId: string,
  nodeId: string | null,
  overrides: Partial<PlanFindingRow> = {},
): PlanFindingRow => ({
  planId: PLAN_ID,
  findingId,
  source: "review",
  severity: "P1",
  summary: "Issue",
  nodeId,
  status: "open",
  deferredBy: null,
  note: null,
  createdBy: "thread-root",
  closedBy: null,
  revision: 1,
  createdAt: NOW,
  updatedAt: NOW,
  ...overrides,
});

const makeDecision = (
  decisionId: string,
  nodeId: string,
  status: PlanDecisionRow["status"],
): PlanDecisionRow => ({
  planId: PLAN_ID,
  decisionId,
  nodeId,
  question: "Approve approach?",
  options: [],
  linkedFindingIds: [],
  status,
  answer: status === "resolved" ? "yes" : null,
  optionId: null,
  deferredFindingIds: [],
  resolvedBy: status === "resolved" ? "owner" : null,
  resolvedAt: status === "resolved" ? NOW : null,
  createdBy: "thread-root",
  revision: 1,
  createdAt: NOW,
  updatedAt: NOW,
  context: null,
  supersedesDecisionId: null,
});

const makeSnap = (input: {
  readonly plan?: Partial<PlanRow>;
  readonly nodes: ReadonlyArray<PlanNodeRow>;
  readonly edges?: ReadonlyArray<PlanEdgeRow>;
  readonly findings?: ReadonlyArray<PlanFindingRow>;
  readonly decisions?: ReadonlyArray<PlanDecisionRow>;
}): PlanSnapshot => ({
  plan: makePlan(input.plan),
  nodes: input.nodes,
  edges: input.edges ?? [],
  findings: input.findings ?? [],
  decisions: input.decisions ?? [],
  stamps: [],
  endedNodeIds: new Set(),
});

const runBatch = (
  snap: PlanSnapshot,
  rawOps: ReadonlyArray<ShapeOpInput>,
  options: {
    readonly stampCounts?: ReadonlyMap<string, number>;
    readonly amendAttemptIds?: ReadonlyMap<string, string>;
    readonly inFlight?: (attemptId: string) => boolean;
    readonly prefixErrors?: boolean;
  } = {},
) =>
  Effect.gen(function* () {
    const ops = [];
    for (let i = 0; i < rawOps.length; i++) {
      ops.push(
        yield* normalizeShapeOp(
          rawOps[i]!,
          i,
          options.prefixErrors === undefined ? undefined : { prefixErrors: options.prefixErrors },
        ),
      );
    }
    return yield* applyShapeOps({
      snap,
      ops,
      stampCounts: options.stampCounts ?? new Map(),
      amendAttemptIds: options.amendAttemptIds ?? new Map(),
      inFlight: options.inFlight ?? (() => false),
      ...(options.prefixErrors === undefined ? {} : { prefixErrors: options.prefixErrors }),
    });
  });

const flipError = <A, E extends { readonly _tag: string; readonly message: string }>(
  effect: Effect.Effect<A, E>,
) => Effect.flip(effect);

describe("planShape normalizeShapeOp & helpers", () => {
  it.effect("canonicalizes fields, checks snapshot-free rules, and formats op prefixes", () =>
    Effect.gen(function* () {
      expect(formatOpPrefix({ op: "add", node: { nodeId: "p1" } }, 0)).toBe('ops[0] add "p1"');
      expect(formatOpPrefix({ op: "remove", nodeId: "p2" }, 1)).toBe('ops[1] remove "p2"');
      expect(formatOpPrefix({ op: "update", nodeId: "gate" }, 2)).toBe('ops[2] update "gate"');

      const added = yield* normalizeShapeOp(
        {
          op: "add",
          node: {
            nodeId: "p1",
            title: "Lane 1",
            kind: "lane",
            dependsOn: ["b", "a", "b"],
            ownedFiles: ["src/b.ts", "lib/", "src/b.ts"],
            produces: ["ZApi", "AApi", "ZApi"],
            consumes: ["Base"],
            spec: "  Build carefully  ",
            exclusiveResource: "gpu-0",
          },
        },
        0,
      );
      expect(added.node).toEqual({
        nodeId: "p1",
        title: "Lane 1",
        kind: "lane",
        dependsOn: ["a", "b"],
        ownedFiles: ["lib/**", "src/b.ts"],
        produces: ["AApi", "ZApi"],
        consumes: ["Base"],
        allowEmpty: false,
        artifactPath: null,
        notes: null,
        spec: "Build carefully",
        sortKey: undefined,
        reviewSlot: null,
        exclusiveResource: "gpu-0",
      });

      const clearedSpec = yield* normalizeShapeOp({ op: "update", nodeId: "p1", spec: "   " }, 1);
      expect(clearedSpec.patch.spec).toBeNull();

      const selfDep = yield* flipError(
        normalizeShapeOp(
          { op: "add", node: { nodeId: "p1", title: "P1", kind: "lane", dependsOn: ["p1"] } },
          0,
        ),
      );
      expect(selfDep._tag).toBe("PlanInvalid");
      expect(selfDep.message).toBe('ops[0] add "p1": Node "p1" cannot depend on itself.');

      const tooManyDeps = yield* flipError(
        normalizeShapeOp(
          {
            op: "update",
            nodeId: "p1",
            dependsOn: Array.from(
              { length: PLAN_LIMITS.maxDependsOnPerNode + 1 },
              (_, i) => `n-${i}`,
            ),
          },
          3,
        ),
      );
      expect(tooManyDeps.message).toContain('ops[3] update "p1":');
      expect(tooManyDeps.message).toContain(String(PLAN_LIMITS.maxDependsOnPerNode));

      const decisionAdd = yield* flipError(
        normalizeShapeOp({ op: "add", node: { nodeId: "d1", title: "D1", kind: "decision" } }, 0, {
          prefixErrors: false,
        }),
      );
      expect(decisionAdd.message).toBe("Use decision_add to create decision nodes.");

      const decisionWithResource = yield* flipError(
        normalizeShapeOp(
          {
            op: "add",
            node: { nodeId: "d1", title: "D1", kind: "decision", exclusiveResource: "gpu" },
          },
          0,
        ),
      );
      expect(decisionWithResource.message).toContain('ops[0] add "d1":');
      expect(decisionWithResource.message).toContain("exclusiveResource is not valid on decision");

      const badSlotKind = yield* flipError(
        normalizeShapeOp(
          { op: "add", node: { nodeId: "b1", title: "B1", kind: "build", reviewSlot: "rev-a" } },
          2,
        ),
      );
      expect(badSlotKind.message).toContain('ops[2] add "b1": reviewSlot is only valid on review');

      const badResourceToken = yield* flipError(
        normalizeShapeOp({ op: "update", nodeId: "p1", exclusiveResource: "BAD SPACE!" }, 1),
      );
      expect(badResourceToken.message).toContain('ops[1] update "p1": Invalid exclusiveResource');

      const gateNodes = toGateNodes([
        makeNode("rv", { kind: "review", reviewSlot: "rev-a", exclusiveResource: "gpu" }),
      ]);
      expect(gateNodes[0]).toMatchObject({
        nodeId: "rv",
        reviewSlot: "rev-a",
        exclusiveResource: "gpu",
      });
    }),
  );
});

describe("planShape applyShapeOps", () => {
  it.effect("Test 1: ordered intra-batch add/add/update wires draft edges and writes", () =>
    Effect.gen(function* () {
      const snap = makeSnap({
        nodes: [
          makeNode("old", { sortKey: 0, ownedFiles: ["src/old.ts"] }),
          makeNode("gate", { kind: "build", sortKey: 2 }),
        ],
        edges: [makeEdge("gate", "old")],
      });

      const plan = yield* runBatch(snap, [
        {
          op: "add",
          node: { nodeId: "p1", title: "P1", kind: "lane", ownedFiles: ["src/p1.ts"] },
        },
        {
          op: "add",
          node: {
            nodeId: "p2",
            title: "P2",
            kind: "lane",
            dependsOn: ["p1"],
            ownedFiles: ["src/p2.ts"],
          },
        },
        {
          op: "update",
          nodeId: "gate",
          dependsOn: ["old", "p1", "p2"],
        },
      ]);

      expect(plan.structural).toBe(true);
      expect(plan.touched).toEqual(["p1", "p2", "gate"]);
      expect(plan.removed).toEqual([]);
      expect(plan.writes.map((w) => [w.kind, w.opIndex, w.opPrefix])).toEqual([
        ["insertNode", 0, 'ops[0] add "p1"'],
        ["insertNode", 1, 'ops[1] add "p2"'],
        ["patchNode", 2, 'ops[2] update "gate"'],
      ]);
      expect(plan.draft.nodes.map((n) => [n.nodeId, n.sortKey])).toEqual([
        ["old", 0],
        ["gate", 2],
        ["p1", 3],
        ["p2", 4],
      ]);
      expect(plan.draft.edges).toEqual([
        makeEdge("p2", "p1"),
        makeEdge("gate", "old"),
        makeEdge("gate", "p1"),
        makeEdge("gate", "p2"),
      ]);
    }),
  );

  it.effect("Test 2: forward reference fails with ops[0] prefix", () =>
    Effect.gen(function* () {
      const snap = makeSnap({ nodes: [] });
      const err = yield* flipError(
        runBatch(snap, [
          { op: "add", node: { nodeId: "p2", title: "P2", kind: "lane", dependsOn: ["p1"] } },
          { op: "add", node: { nodeId: "p1", title: "P1", kind: "lane" } },
        ]),
      );
      expect(err._tag).toBe("PlanInvalid");
      expect(err.message).toBe('ops[0] add "p2": Dependency "p1" does not exist in this plan.');
    }),
  );

  it.effect("Test 3: remove after dropping dependent passes; reverse order fails at remove", () =>
    Effect.gen(function* () {
      const snap = makeSnap({
        nodes: [makeNode("a", { sortKey: 0 }), makeNode("b", { sortKey: 1 })],
        edges: [makeEdge("b", "a")],
      });

      const ok = yield* runBatch(snap, [
        { op: "update", nodeId: "b", dependsOn: [] },
        { op: "remove", nodeId: "a" },
      ]);
      expect(ok.structural).toBe(true);
      expect(ok.touched).toEqual(["b"]);
      expect(ok.removed).toEqual(["a"]);
      expect(ok.draft.nodes.map((n) => n.nodeId)).toEqual(["b"]);
      expect(ok.draft.edges).toEqual([]);

      const reversed = yield* flipError(
        runBatch(snap, [
          { op: "remove", nodeId: "a" },
          { op: "update", nodeId: "b", dependsOn: [] },
        ]),
      );
      expect(reversed._tag).toBe("PlanInvalid");
      expect(reversed.message).toBe('ops[0] remove "a": Cannot remove "a"; depended on by: b.');
    }),
  );

  it.effect(
    "Test 3b: remove enforces status, findings, stamps, and decision-gate constraints",
    () =>
      Effect.gen(function* () {
        const snap = makeSnap({
          nodes: [
            makeNode("run", { status: "running", launchAttemptId: "la_1" }),
            makeNode("done", { status: "done" }),
            makeNode("with-finding"),
            makeNode("with-stamp"),
            makeNode("dec-open", { kind: "decision" }),
            makeNode("gated-open"),
            makeNode("dec-done", { kind: "decision", status: "done" }),
            makeNode("gated-done"),
          ],
          edges: [makeEdge("gated-open", "dec-open"), makeEdge("gated-done", "dec-done")],
          findings: [makeFinding("F1", "with-finding")],
          decisions: [
            makeDecision("D1", "dec-open", "pending"),
            makeDecision("D2", "dec-done", "resolved"),
          ],
        });

        expect((yield* flipError(runBatch(snap, [{ op: "remove", nodeId: "missing" }])))._tag).toBe(
          "PlanNotFound",
        );
        expect(
          (yield* flipError(runBatch(snap, [{ op: "remove", nodeId: "dec-open" }])))._tag,
        ).toBe("PlanForbidden");
        expect(
          (yield* flipError(runBatch(snap, [{ op: "remove", nodeId: "run" }]))).message,
        ).toContain('Cannot remove running node "run"');
        expect(
          (yield* flipError(runBatch(snap, [{ op: "remove", nodeId: "done" }]))).message,
        ).toContain('Cannot remove done node "done"');
        expect(
          (yield* flipError(runBatch(snap, [{ op: "remove", nodeId: "with-finding" }]))).message,
        ).toContain("findings reference it: F1");
        expect(
          (yield* flipError(
            runBatch(snap, [{ op: "remove", nodeId: "with-stamp" }], {
              stampCounts: new Map([["with-stamp", 2]]),
            }),
          )).message,
        ).toContain("verification stamps");

        const gatedErr = yield* flipError(runBatch(snap, [{ op: "remove", nodeId: "gated-open" }]));
        expect(gatedErr._tag).toBe("PlanForbidden");
        expect(gatedErr.message).toContain("unresolved decision D1");

        const resolvedOk = yield* runBatch(snap, [{ op: "remove", nodeId: "gated-done" }]);
        expect(resolvedOk.removed).toEqual(["gated-done"]);
      }),
  );

  it.effect(
    "Test 4: gate-invalid intermediate with valid final passes; final cycle fails with batch: prefix",
    () =>
      Effect.gen(function* () {
        const snap = makeSnap({
          nodes: [
            makeNode("a", { ownedFiles: ["src/x.ts"], produces: ["Api"] }),
            makeNode("b", { ownedFiles: ["src/y.ts"], consumes: ["Api"] }),
          ],
          edges: [makeEdge("b", "a")],
        });

        // After op 0, c collides with a on ownedFiles and produces; ops 1-2 resolve both before batch Gate-1.
        const swapped = yield* runBatch(snap, [
          {
            op: "add",
            node: {
              nodeId: "c",
              title: "C",
              kind: "lane",
              ownedFiles: ["src/x.ts"],
              produces: ["Api"],
            },
          },
          { op: "update", nodeId: "b", dependsOn: ["c"] },
          { op: "remove", nodeId: "a" },
        ]);
        expect(swapped.touched).toEqual(["c", "b"]);
        expect(swapped.removed).toEqual(["a"]);
        expect(swapped.draft.nodes.map((n) => n.nodeId)).toEqual(["b", "c"]);

        const cycleSnap = makeSnap({
          nodes: [makeNode("a"), makeNode("b")],
        });
        const cycleErr = yield* flipError(
          runBatch(cycleSnap, [
            { op: "update", nodeId: "a", dependsOn: ["b"] },
            { op: "update", nodeId: "b", dependsOn: ["a"] },
          ]),
        );
        expect(cycleErr._tag).toBe("PlanInvalid");
        expect(cycleErr.message).toMatch(/^batch: Gate-1 rejected the write/);
        expect(cycleErr.message).toContain("cycle|a|b");
      }),
  );

  it.effect("Test 5: enforces one-node-per-batch update and add-then-remove refusals", () =>
    Effect.gen(function* () {
      const snap = makeSnap({ nodes: [makeNode("a"), makeNode("b")] });

      const doubleUpdate = yield* flipError(
        runBatch(snap, [
          { op: "update", nodeId: "a", title: "A1" },
          { op: "update", nodeId: "a", notes: "second" },
        ]),
      );
      expect(doubleUpdate._tag).toBe("PlanInvalid");
      expect(doubleUpdate.message).toContain('ops[1] update "a":');
      expect(doubleUpdate.message).toContain("cannot be updated more than once");

      const addThenRemove = yield* flipError(
        runBatch(snap, [
          { op: "add", node: { nodeId: "p1", title: "P1", kind: "lane" } },
          { op: "remove", nodeId: "p1" },
        ]),
      );
      expect(addThenRemove._tag).toBe("PlanInvalid");
      expect(addThenRemove.message).toContain('ops[1] remove "p1":');
      expect(addThenRemove.message).toContain("added earlier in the same batch");

      const duplicateAdd = yield* flipError(
        runBatch(snap, [
          { op: "add", node: { nodeId: "p1", title: "P1", kind: "lane" } },
          { op: "add", node: { nodeId: "p1", title: "P1 dup", kind: "lane" } },
        ]),
      );
      expect(duplicateAdd.message).toBe('ops[1] add "p1": Node "p1" already exists in this plan.');

      const recreate = yield* runBatch(snap, [
        { op: "remove", nodeId: "b" },
        { op: "add", node: { nodeId: "b", title: "B seam", kind: "seam" } },
      ]);
      expect(recreate.touched).toEqual(["b"]);
      expect(recreate.removed).toEqual([]);
      expect(recreate.draft.nodes.find((n) => n.nodeId === "b")?.kind).toBe("seam");
    }),
  );

  it.effect(
    "Test 6: enforces done/running/decision patch rules and running ownedFiles amends",
    () =>
      Effect.gen(function* () {
        const snap = makeSnap({
          nodes: [
            makeNode("done-lane", { status: "done", ownedFiles: ["src/done.ts"] }),
            makeNode("run-1", {
              status: "running",
              launchAttemptId: "la_run_1",
              ownedFiles: ["src/a.ts"],
            }),
            makeNode("run-2", {
              status: "running",
              launchAttemptId: "la_run_2",
              ownedFiles: ["lib/**"],
            }),
            makeNode("run-free", {
              kind: "build",
              status: "running",
              launchAttemptId: "la_free",
            }),
            makeNode("dec-open", { kind: "decision" }),
            makeNode("dec-done", { kind: "decision", status: "done" }),
            makeNode("gated"),
          ],
          edges: [makeEdge("gated", "dec-open")],
          decisions: [
            makeDecision("D1", "dec-open", "pending"),
            makeDecision("D2", "dec-done", "resolved"),
          ],
        });

        for (const patch of [
          { title: "Renamed" },
          { spec: "New spec" },
          { ownedFiles: ["src/other.ts"] },
          { dependsOn: ["run-free"] },
          { sortKey: 99 },
        ] as const) {
          const err = yield* flipError(
            runBatch(snap, [{ op: "update", nodeId: "done-lane", ...patch }]),
          );
          expect(err._tag).toBe("PlanInvalid");
          expect(err.message).toContain(
            'Topology fields cannot be edited while node "done-lane" is done.',
          );
        }

        const doneNotes = yield* runBatch(snap, [
          { op: "update", nodeId: "done-lane", notes: "audit note" },
        ]);
        expect(doneNotes.structural).toBe(false);

        const runTitle = yield* flipError(
          runBatch(snap, [{ op: "update", nodeId: "run-1", title: "Renamed" }]),
        );
        expect(runTitle.message).toContain(
          'Topology fields cannot be edited while node "run-1" is running.',
        );

        const runMixed = yield* flipError(
          runBatch(snap, [
            { op: "update", nodeId: "run-1", ownedFiles: ["src/a.ts", "src/b.ts"], title: "X" },
          ]),
        );
        expect(runMixed.message).toContain("can only be edited on their own");

        const runToFileless = yield* flipError(
          runBatch(snap, [{ op: "update", nodeId: "run-1", ownedFiles: [] }]),
        );
        expect(runToFileless.message).toContain("cannot switch between file-owning and fileless");

        const runFromFileless = yield* flipError(
          runBatch(snap, [{ op: "update", nodeId: "run-free", ownedFiles: ["src/z.ts"] }]),
        );
        expect(runFromFileless.message).toContain("cannot switch between file-owning and fileless");

        const runInFlight = yield* flipError(
          runBatch(
            snap,
            [{ op: "update", nodeId: "run-1", ownedFiles: ["src/a.ts", "src/b.ts"] }],
            {
              amendAttemptIds: new Map([["run-1", "la_amend_1"]]),
              inFlight: (id) => id === "la_run_1",
            },
          ),
        );
        expect(runInFlight.message).toContain("Launch la_run_1 is still in flight");

        const runOverlap = yield* flipError(
          runBatch(
            snap,
            [{ op: "update", nodeId: "run-1", ownedFiles: ["src/a.ts", "lib/x.ts"] }],
            { amendAttemptIds: new Map([["run-1", "la_amend_1"]]) },
          ),
        );
        expect(runOverlap.message).toBe(
          'batch: ownedFiles overlap with running node "run-2"; running lanes cannot share files.',
        );

        const runOk = yield* runBatch(
          snap,
          [{ op: "update", nodeId: "run-1", ownedFiles: ["src/a.ts", "src/extra.ts"] }],
          { amendAttemptIds: new Map([["run-1", "la_amend_1"]]) },
        );
        expect(runOk.structural).toBe(true);
        expect(runOk.writes[0]).toMatchObject({
          kind: "patchNode",
          nodeId: "run-1",
          patch: {
            amendAttemptId: "la_amend_1",
            ownedFiles: ["src/a.ts", "src/extra.ts"],
            expectedStatus: "running",
            expectedAttemptId: "la_run_1",
          },
        });

        const decDepsOpen = yield* flipError(
          runBatch(snap, [{ op: "update", nodeId: "dec-open", dependsOn: [] }]),
        );
        expect(decDepsOpen._tag).toBe("PlanForbidden");
        expect(decDepsOpen.message).toContain("D1's prerequisites are fixed");

        const decDepsDone = yield* flipError(
          runBatch(snap, [{ op: "update", nodeId: "dec-done", dependsOn: [] }]),
        );
        expect(decDepsDone._tag).toBe("PlanInvalid");
        expect(decDepsDone.message).toContain("Decision node dependencies cannot be modified.");

        const decTitle = yield* flipError(
          runBatch(snap, [{ op: "update", nodeId: "dec-open", title: "New" }]),
        );
        expect(decTitle.message).toContain("Decision node topology fields cannot be modified.");

        const dropGate = yield* flipError(
          runBatch(snap, [{ op: "update", nodeId: "gated", dependsOn: [] }]),
        );
        expect(dropGate._tag).toBe("PlanForbidden");
        expect(dropGate.message).toContain("Cannot remove gate into unresolved decision D1.");
      }),
  );

  it.effect(
    "Test 7: notes-only is non-structural; exclusiveResource and widened reviewSlot rules apply",
    () =>
      Effect.gen(function* () {
        const snap = makeSnap({
          nodes: [
            makeNode("seam-p", { kind: "seam", status: "pending" }),
            makeNode("lane-f", { kind: "lane", status: "failed" }),
            makeNode("build-b", { kind: "build", status: "blocked" }),
            makeNode("rev-f", { kind: "review", status: "failed" }),
            makeNode("rev-b", { kind: "review", status: "blocked", reviewSlot: "slot-a" }),
            makeNode("rev-r", { kind: "review", status: "running", launchAttemptId: "la_rv" }),
            makeNode("rev-d", { kind: "review", status: "done" }),
            makeNode("lane-r", { kind: "lane", status: "running", launchAttemptId: "la_l" }),
            makeNode("lane-d", { kind: "lane", status: "done" }),
            makeNode("dec", { kind: "decision" }),
          ],
        });

        const notesOnly = yield* runBatch(snap, [
          { op: "update", nodeId: "seam-p", notes: "just a runtime log" },
        ]);
        expect(notesOnly.structural).toBe(false);
        expect(notesOnly.touched).toEqual(["seam-p"]);

        const resourceSet = yield* runBatch(snap, [
          { op: "update", nodeId: "seam-p", exclusiveResource: "gpu" },
          { op: "update", nodeId: "lane-f", exclusiveResource: "gpu" },
          { op: "update", nodeId: "build-b", exclusiveResource: "db" },
          { op: "update", nodeId: "rev-f", reviewSlot: "slot-b", exclusiveResource: "gpu" },
          { op: "update", nodeId: "rev-b", reviewSlot: null },
        ]);
        expect(resourceSet.structural).toBe(true);
        expect(resourceSet.draft.nodes.find((n) => n.nodeId === "seam-p")?.exclusiveResource).toBe(
          "gpu",
        );
        expect(resourceSet.draft.nodes.find((n) => n.nodeId === "lane-f")?.exclusiveResource).toBe(
          "gpu",
        );
        expect(resourceSet.draft.nodes.find((n) => n.nodeId === "build-b")?.exclusiveResource).toBe(
          "db",
        );
        expect(resourceSet.draft.nodes.find((n) => n.nodeId === "rev-f")).toMatchObject({
          reviewSlot: "slot-b",
          exclusiveResource: "gpu",
        });
        expect(resourceSet.draft.nodes.find((n) => n.nodeId === "rev-b")?.reviewSlot).toBeNull();

        const sameResource = yield* runBatch(
          makeSnap({ nodes: [makeNode("seam-p", { kind: "seam", exclusiveResource: "gpu" })] }),
          [{ op: "update", nodeId: "seam-p", exclusiveResource: "gpu" }],
        );
        expect(sameResource.structural).toBe(false);

        const clearResource = yield* runBatch(
          makeSnap({ nodes: [makeNode("seam-p", { kind: "seam", exclusiveResource: "gpu" })] }),
          [{ op: "update", nodeId: "seam-p", exclusiveResource: null }],
        );
        expect(clearResource.structural).toBe(true);
        expect(clearResource.draft.nodes[0]?.exclusiveResource).toBeNull();

        for (const nodeId of ["lane-r", "lane-d"] as const) {
          const err = yield* flipError(
            runBatch(snap, [{ op: "update", nodeId, exclusiveResource: "gpu" }]),
          );
          expect(err._tag).toBe("PlanInvalid");
          expect(err.message).toContain("exclusiveResource can only change while");
        }

        for (const val of ["gpu", null] as const) {
          const err = yield* flipError(
            runBatch(snap, [{ op: "update", nodeId: "dec", exclusiveResource: val }]),
          );
          expect(err._tag).toBe("PlanInvalid");
          expect(err.message).toContain('exclusiveResource is not valid on decision nodes ("dec")');
        }

        for (const nodeId of ["rev-r", "rev-d"] as const) {
          const err = yield* flipError(
            runBatch(snap, [{ op: "update", nodeId, reviewSlot: "slot-x" }]),
          );
          expect(err._tag).toBe("PlanInvalid");
          expect(err.message).toContain("reviewSlot can only change while");
        }

        const nonReviewSlot = yield* flipError(
          runBatch(snap, [{ op: "update", nodeId: "lane-f", reviewSlot: "slot-x" }]),
        );
        expect(nonReviewSlot.message).toContain(
          'reviewSlot is only valid on review nodes ("lane-f")',
        );

        const unprefixed = yield* flipError(
          runBatch(snap, [{ op: "update", nodeId: "lane-r", exclusiveResource: "gpu" }], {
            prefixErrors: false,
          }),
        );
        expect(unprefixed.message).not.toMatch(/^ops\[/);

        const unprefixedOk = yield* runBatch(
          snap,
          [{ op: "update", nodeId: "seam-p", exclusiveResource: "gpu" }],
          { prefixErrors: false },
        );
        expect(unprefixedOk.writes[0]?.opPrefix).toBeUndefined();
      }),
  );
});
