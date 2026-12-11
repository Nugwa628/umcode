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
  MILESTONE_READ_ONLY,
  applyShapeOps,
  checkGraphLimits,
  formatOpPrefix,
  normalizeShapeOp,
  orderCarryOverAdds,
  toGateNodes,
  type GraphLimitNode,
  type NormalizedOp,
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
  reviewPending: false,
  compactedInto: null,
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
  readonly landedProducers?: ReadonlyMap<string, ReadonlyArray<string>>;
}): PlanSnapshot => ({
  plan: makePlan(input.plan),
  nodes: input.nodes,
  edges: input.edges ?? [],
  findings: input.findings ?? [],
  decisions: input.decisions ?? [],
  stamps: [],
  endedNodeIds: new Set(),
  compactedCount: 0,
  landedInterfaces: [...(input.landedProducers?.keys() ?? [])],
  landedProducers: input.landedProducers ?? new Map(),
});

const runBatch = (
  snap: PlanSnapshot,
  rawOps: ReadonlyArray<ShapeOpInput>,
  options: {
    readonly stampCounts?: ReadonlyMap<string, number>;
    readonly amendAttemptIds?: ReadonlyMap<string, string>;
    readonly inFlight?: (attemptId: string) => boolean;
    readonly prefixErrors?: boolean;
    readonly compactedAliases?: ReadonlyMap<string, string>;
    readonly landedProducers?: ReadonlyMap<string, ReadonlyArray<string>>;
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
      ...(options.compactedAliases === undefined
        ? {}
        : { compactedAliases: options.compactedAliases }),
      ...(options.landedProducers === undefined
        ? {}
        : { landedProducers: options.landedProducers }),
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

  it.effect("rejects a new producer of an interface a compacted node produced", () =>
    Effect.gen(function* () {
      const snap = makeSnap({ nodes: [], landedProducers: new Map([["Api", ["p1"]]]) });
      const err = yield* flipError(
        runBatch(snap, [
          { op: "add", node: { nodeId: "p2", title: "P2", kind: "lane", produces: ["Api"] } },
        ]),
      );
      expect(err.message).toContain("interface_multiple_producers|Api|p1|p2");
      const consumer = yield* runBatch(snap, [
        { op: "add", node: { nodeId: "c1", title: "C1", kind: "lane", consumes: ["Api"] } },
      ]);
      expect(consumer.touched).toEqual(["c1"]);
    }),
  );

  it.effect("checks proposed interfaces against landed producers the caller supplies", () =>
    Effect.gen(function* () {
      const snap = makeSnap({ nodes: [], landedProducers: new Map([["Other", ["old"]]]) });
      const landedProducers = new Map([["Api", ["p1"]]]);
      const err = yield* flipError(
        runBatch(
          snap,
          [{ op: "add", node: { nodeId: "p2", title: "P2", kind: "lane", produces: ["Api"] } }],
          { landedProducers },
        ),
      );
      expect(err.message).toContain("interface_multiple_producers|Api|p1|p2");
      const consumer = yield* runBatch(
        snap,
        [{ op: "add", node: { nodeId: "c1", title: "C1", kind: "lane", consumes: ["Api"] } }],
        { landedProducers },
      );
      expect(consumer.touched).toEqual(["c1"]);
      const orphan = yield* flipError(
        runBatch(snap, [
          { op: "add", node: { nodeId: "c1", title: "C1", kind: "lane", consumes: ["Api"] } },
        ]),
      );
      expect(orphan.message).toContain("interface_no_producer|Api|c1");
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

describe("planShape checkGraphLimits", () => {
  const overLimitNodes = (
    status: GraphLimitNode["status"],
    kind: GraphLimitNode["kind"] = "lane",
  ): ReadonlyArray<GraphLimitNode> => [
    ...Array.from({ length: 9 }, (_, i) => ({
      kind,
      status,
      ownedFiles: Array.from({ length: 128 }, (_, j) => `src/f${i}/${j}.ts`),
      produces: [],
      consumes: [],
    })),
    ...Array.from({ length: 17 }, (_, i) => ({
      kind,
      status,
      ownedFiles: [`*/w${i}.ts`],
      produces: [],
      consumes: [],
    })),
    ...Array.from({ length: 9 }, (_, i) => ({
      kind,
      status,
      ownedFiles: [],
      produces: Array.from({ length: 64 }, (_, j) => `Iface${i}x${j}`),
      consumes: [],
    })),
  ];
  const singleCap = (nodes: ReadonlyArray<GraphLimitNode>, from: number, to: number) =>
    nodes.slice(from, to);

  it.effect("ignores done and milestone nodes for owned-file, wildcard and interface caps", () =>
    Effect.gen(function* () {
      yield* checkGraphLimits(overLimitNodes("done"), 0);
      yield* checkGraphLimits(overLimitNodes("done", "milestone"), 0);
      yield* checkGraphLimits(overLimitNodes("pending", "milestone"), 0);
      yield* checkGraphLimits(
        [
          ...overLimitNodes("done"),
          { status: "pending", ownedFiles: ["src/live.ts"], produces: ["Live"], consumes: [] },
        ],
        0,
      );
    }),
  );

  it.effect(
    "still enforces those caps on pending, running, blocked, failed and unstated nodes",
    () =>
      Effect.gen(function* () {
        for (const status of ["pending", "running", "blocked", "failed", undefined] as const) {
          const nodes = overLimitNodes(status);
          const files = yield* flipError(checkGraphLimits(singleCap(nodes, 0, 9), 0));
          expect(files.message).toBe(
            `Plan cannot exceed ${PLAN_LIMITS.maxOwnedFilesPerPlan} owned file patterns total.`,
          );
          const wildcards = yield* flipError(checkGraphLimits(singleCap(nodes, 9, 26), 0));
          expect(wildcards.message).toBe(
            `Plan cannot exceed ${PLAN_LIMITS.maxLeadingWildcardPatterns} leading-wildcard patterns.`,
          );
          const ifaces = yield* flipError(checkGraphLimits(singleCap(nodes, 26, 35), 0));
          expect(ifaces.message).toBe(
            `Plan cannot exceed ${PLAN_LIMITS.maxInterfaceRefsPerPlan} interface references total.`,
          );
        }
      }),
  );

  it.effect("keeps maxNodes and maxEdges on the whole live graph, done nodes included", () =>
    Effect.gen(function* () {
      const done = Array.from({ length: PLAN_LIMITS.maxNodes + 1 }, () => ({
        status: "done" as const,
        ownedFiles: [],
        produces: [],
        consumes: [],
      }));
      const tooMany = yield* flipError(checkGraphLimits(done, 0));
      expect(tooMany.message).toBe(`Plan cannot exceed ${PLAN_LIMITS.maxNodes} nodes.`);
      const tooManyEdges = yield* flipError(checkGraphLimits([], PLAN_LIMITS.maxEdges + 1));
      expect(tooManyEdges.message).toBe(`Plan cannot exceed ${PLAN_LIMITS.maxEdges} edges.`);
    }),
  );
});

describe("planShape reviewDelta", () => {
  const snap = makeSnap({
    nodes: [
      makeNode("base", { produces: ["BaseApi"], sortKey: 0 }),
      makeNode("x", {
        spec: "spec",
        ownedFiles: ["src/x.ts"],
        exclusiveResource: "gpu",
        sortKey: 1,
      }),
      makeNode("y", { sortKey: 2 }),
      makeNode("other", { sortKey: 3 }),
      makeNode("fx", { status: "failed", spec: "old", sortKey: 4 }),
      makeNode("bx", { status: "blocked", sortKey: 5 }),
      makeNode("run", {
        status: "running",
        launchAttemptId: "la_run",
        ownedFiles: ["src/run.ts"],
        sortKey: 6,
      }),
      makeNode("hot", { kind: "hotfix", ownedFiles: ["src/hot.ts"], sortKey: 7 }),
      makeNode("rev", { kind: "review", reviewSlot: "rev-a", sortKey: 8 }),
      makeNode("dec", { kind: "decision", status: "done", sortKey: 9 }),
      makeNode("pend", { reviewPending: true, sortKey: 10 }),
    ],
    edges: [
      makeEdge("x", "base"),
      makeEdge("y", "x"),
      makeEdge("rev", "x"),
      makeEdge("other", "dec"),
    ],
    decisions: [makeDecision("D1", "dec", "resolved")],
  });
  const pendingOf = (plan: { readonly draft: { readonly nodes: ReadonlyArray<PlanNodeRow> } }) =>
    Object.fromEntries(plan.draft.nodes.map((n) => [n.nodeId, n.reviewPending]));

  it.effect("marks only the edited node for every review-relevant change", () =>
    Effect.gen(function* () {
      const triggers: ReadonlyArray<
        Omit<Extract<ShapeOpInput, { op: "update" }>, "op" | "nodeId">
      > = [
        { spec: "spec2" },
        { spec: null },
        { ownedFiles: ["src/x2.ts"] },
        { ownedFiles: ["src/x.ts", "src/x3.ts"] },
        { produces: ["XApi"] },
        { consumes: ["BaseApi"] },
        { allowEmpty: true },
        { dependsOn: [] },
        { dependsOn: ["other"] },
        { exclusiveResource: "cpu" },
        { exclusiveResource: null },
        { title: "Renamed", spec: "spec2" },
      ];
      for (const patch of triggers) {
        const result = yield* runBatch(snap, [{ op: "update", nodeId: "x", ...patch }]);
        expect([...result.reviewDelta], JSON.stringify(patch)).toEqual(["x"]);
        const pending = pendingOf(result);
        expect(pending.x).toBe(true);
        expect(pending.y).toBe(false);
        expect(pending.rev).toBe(false);
      }

      const failed = yield* runBatch(snap, [{ op: "update", nodeId: "fx", spec: "new" }]);
      expect([...failed.reviewDelta]).toEqual(["fx"]);
      const blocked = yield* runBatch(snap, [
        { op: "update", nodeId: "bx", ownedFiles: ["src/bx.ts"] },
      ]);
      expect([...blocked.reviewDelta]).toEqual(["bx"]);
    }),
  );

  it.effect("leaves the delta empty for bookkeeping, conservative and exempt edits", () =>
    Effect.gen(function* () {
      const quiet: ReadonlyArray<ShapeOpInput> = [
        { op: "update", nodeId: "x", title: "Renamed" },
        { op: "update", nodeId: "x", notes: "progress" },
        { op: "update", nodeId: "x", artifactPath: "out/x.md" },
        { op: "update", nodeId: "x", sortKey: 42 },
        { op: "update", nodeId: "x", spec: "spec" },
        { op: "update", nodeId: "x", ownedFiles: ["src/x.ts"] },
        { op: "update", nodeId: "x", dependsOn: ["base"] },
        { op: "update", nodeId: "x", dependsOn: ["base", "other"] },
        { op: "update", nodeId: "x", exclusiveResource: "gpu" },
        { op: "update", nodeId: "other", exclusiveResource: "gpu2" },
        { op: "remove", nodeId: "y" },
        { op: "update", nodeId: "hot", ownedFiles: ["src/hot2.ts"], spec: "fix it" },
        { op: "update", nodeId: "hot", exclusiveResource: "db" },
        { op: "update", nodeId: "rev", spec: "look closer", reviewSlot: "rev-b" },
        { op: "update", nodeId: "rev", dependsOn: ["base"] },
        { op: "update", nodeId: "dec", notes: "context" },
        {
          op: "add",
          node: { nodeId: "h2", title: "Hotfix", kind: "hotfix", ownedFiles: ["src/h2.ts"] },
        },
        { op: "add", node: { nodeId: "r2", title: "Review", kind: "review", dependsOn: ["x"] } },
      ];
      for (const op of quiet) {
        const result = yield* runBatch(snap, [op]);
        expect(result.reviewDelta.size, JSON.stringify(op)).toBe(0);
        expect(pendingOf(result).x).toBe(false);
      }

      const amend = yield* runBatch(
        snap,
        [{ op: "update", nodeId: "run", ownedFiles: ["src/run.ts", "src/run2.ts"] }],
        { amendAttemptIds: new Map([["run", "amend_1"]]) },
      );
      expect(amend.reviewDelta.size).toBe(0);
      expect(pendingOf(amend).run).toBe(false);

      const preserved = yield* runBatch(snap, [{ op: "update", nodeId: "pend", title: "Still" }]);
      expect(preserved.reviewDelta.size).toBe(0);
      expect(pendingOf(preserved).pend).toBe(true);
    }),
  );

  it.effect("marks added non-exempt nodes and keeps them through a same-batch update", () =>
    Effect.gen(function* () {
      const result = yield* runBatch(snap, [
        { op: "add", node: { nodeId: "n1", title: "N1", kind: "lane", dependsOn: ["x"] } },
        { op: "add", node: { nodeId: "n2", title: "N2", kind: "seam" } },
        { op: "update", nodeId: "n2", title: "N2 renamed" },
        { op: "add", node: { nodeId: "h2", title: "H2", kind: "hotfix" } },
        { op: "add", node: { nodeId: "r2", title: "R2", kind: "review", dependsOn: ["n1"] } },
      ]);
      expect([...result.reviewDelta].toSorted()).toEqual(["n1", "n2"]);
      const pending = pendingOf(result);
      expect(pending).toMatchObject({ n1: true, n2: true, h2: false, r2: false });
      const inserted = Object.fromEntries(
        result.writes.flatMap((w) =>
          w.kind === "insertNode" ? [[w.input.nodeId, w.input.reviewPending]] : [],
        ),
      );
      expect(inserted).toEqual({ n1: true, n2: true, h2: false, r2: false });

      const addRemove = yield* flipError(
        runBatch(snap, [
          { op: "add", node: { nodeId: "n3", title: "N3", kind: "lane" } },
          { op: "remove", nodeId: "n3" },
        ]),
      );
      expect(addRemove.message).toContain(
        'Cannot remove node "n3" added earlier in the same batch.',
      );
    }),
  );
});

describe("planShape compaction aliases and milestones", () => {
  const snap = makeSnap({
    nodes: [
      makeNode("ms", { kind: "milestone", status: "done", sortKey: 0 }),
      makeNode("a", { sortKey: 1 }),
      makeNode("c", { sortKey: 2 }),
    ],
    edges: [makeEdge("c", "ms")],
  });
  const compactedAliases = new Map([
    ["old1", "ms"],
    ["old2", "ms"],
  ]);

  it.effect("rewrites compacted dependsOn to the milestone and dedupes", () =>
    Effect.gen(function* () {
      const added = yield* runBatch(
        snap,
        [
          {
            op: "add",
            node: { nodeId: "n", title: "N", kind: "lane", dependsOn: ["old2", "a", "old1"] },
          },
        ],
        { compactedAliases },
      );
      const insert = added.writes[0];
      expect(insert?.kind === "insertNode" ? insert.deps : undefined).toEqual(["a", "ms"]);
      expect(added.draft.edges.filter((e) => e.nodeId === "n").map((e) => e.dependsOn)).toEqual([
        "a",
        "ms",
      ]);

      const updated = yield* runBatch(
        snap,
        [{ op: "update", nodeId: "a", dependsOn: ["old1", "ms"] }],
        { compactedAliases },
      );
      const patch = updated.writes[0];
      expect(patch?.kind === "patchNode" ? patch.deps : undefined).toEqual(["ms"]);
      expect(updated.reviewDelta.size).toBe(0);

      const sameDeps = yield* runBatch(snap, [{ op: "update", nodeId: "c", dependsOn: ["old2"] }], {
        compactedAliases,
      });
      expect(sameDeps.reviewDelta.size).toBe(0);
      expect(sameDeps.structural).toBe(false);

      const widened = yield* runBatch(
        snap,
        [{ op: "update", nodeId: "c", dependsOn: ["old1", "a"] }],
        { compactedAliases },
      );
      expect(widened.reviewDelta.size).toBe(0);

      const lost = yield* runBatch(snap, [{ op: "update", nodeId: "c", dependsOn: ["a"] }], {
        compactedAliases,
      });
      expect([...lost.reviewDelta]).toEqual(["c"]);
    }),
  );

  it.effect("refuses to add, update or remove a compacted node id", () =>
    Effect.gen(function* () {
      const add = yield* flipError(
        runBatch(snap, [{ op: "add", node: { nodeId: "old1", title: "Again", kind: "lane" } }], {
          compactedAliases,
        }),
      );
      expect(add.message).toBe('ops[0] add "old1": Node "old1" exists (compacted into "ms").');
      const update = yield* flipError(
        runBatch(snap, [{ op: "update", nodeId: "old2", notes: "x" }], { compactedAliases }),
      );
      expect(update.message).toContain('Node "old2" exists (compacted into "ms").');
      const remove = yield* flipError(
        runBatch(snap, [{ op: "remove", nodeId: "old2" }], { compactedAliases }),
      );
      expect(remove.message).toContain('Node "old2" exists (compacted into "ms").');
    }),
  );

  it.effect("keeps milestones read-only and uncreatable, but dependable", () =>
    Effect.gen(function* () {
      const normalizeAdd = yield* flipError(
        normalizeShapeOp({ op: "add", node: { nodeId: "m2", title: "M2", kind: "milestone" } }, 0),
      );
      expect(normalizeAdd.message).toBe(
        'ops[0] add "m2": Milestone nodes are created only by plan_compact.',
      );
      const rawMilestoneAdd = {
        op: "add",
        node: {
          nodeId: "m2",
          title: "M2",
          kind: "milestone",
          dependsOn: [],
          ownedFiles: [],
          produces: [],
          consumes: [],
          allowEmpty: false,
          artifactPath: null,
          notes: null,
          spec: null,
          sortKey: undefined,
          reviewSlot: null,
          exclusiveResource: null,
        },
      } as unknown as NormalizedOp;
      const applyAdd = yield* flipError(
        applyShapeOps({
          snap,
          ops: [rawMilestoneAdd],
          stampCounts: new Map(),
          amendAttemptIds: new Map(),
          inFlight: () => false,
        }),
      );
      expect(applyAdd.message).toContain("Milestone nodes are created only by plan_compact.");

      for (const op of [
        { op: "update", nodeId: "ms", title: "Renamed" },
        { op: "update", nodeId: "ms", notes: "note" },
        { op: "remove", nodeId: "ms" },
      ] as const) {
        const err = yield* flipError(runBatch(snap, [op]));
        expect(err._tag).toBe("PlanInvalid");
        expect(err.message).toContain(MILESTONE_READ_ONLY);
      }

      const dependent = yield* runBatch(snap, [
        { op: "add", node: { nodeId: "n", title: "N", kind: "lane", dependsOn: ["ms"] } },
        { op: "update", nodeId: "a", dependsOn: ["ms"] },
      ]);
      expect(
        dependent.draft.edges.filter((e) => e.dependsOn === "ms").map((e) => e.nodeId),
      ).toEqual(["c", "n", "a"]);
    }),
  );
});

describe("planShape hotfix nodes", () => {
  it.effect("own files like lanes, collide like lanes, and never need review", () =>
    Effect.gen(function* () {
      const snap = makeSnap({
        nodes: [
          makeNode("lane", { ownedFiles: ["src/a.ts"], sortKey: 0 }),
          makeNode("hot", { kind: "hotfix", ownedFiles: ["src/h.ts"], sortKey: 1 }),
        ],
      });
      const added = yield* runBatch(snap, [
        {
          op: "add",
          node: {
            nodeId: "fix",
            title: "Fix",
            kind: "hotfix",
            ownedFiles: ["src/fix/"],
            produces: ["FixApi"],
            allowEmpty: true,
            exclusiveResource: "db",
          },
        },
      ]);
      const insert = added.writes[0];
      expect(insert?.kind === "insertNode" ? insert.input : undefined).toMatchObject({
        kind: "hotfix",
        ownedFiles: ["src/fix/**"],
        produces: ["FixApi"],
        allowEmpty: true,
        exclusiveResource: "db",
        reviewPending: false,
      });
      expect(added.reviewDelta.size).toBe(0);
      expect(added.structural).toBe(true);

      const updated = yield* runBatch(snap, [
        { op: "update", nodeId: "hot", ownedFiles: ["src/h.ts", "src/h2.ts"], spec: "patch" },
      ]);
      expect(updated.reviewDelta.size).toBe(0);
      expect(updated.structural).toBe(true);

      const collision = yield* flipError(
        runBatch(snap, [{ op: "update", nodeId: "hot", ownedFiles: ["src/a.ts"] }]),
      );
      expect(collision.message).toContain("file_collision|hot|lane");

      const ordered = yield* runBatch(snap, [
        { op: "update", nodeId: "hot", ownedFiles: ["src/a.ts"], dependsOn: ["lane"] },
      ]);
      expect(ordered.reviewDelta.size).toBe(0);
    }),
  );
});

describe("planShape orderCarryOverAdds", () => {
  const add = (nodeId: string, dependsOn: ReadonlyArray<string> = []) => ({ nodeId, dependsOn });
  const ids = (nodes: ReadonlyArray<{ readonly nodeId: string }>) => nodes.map((n) => n.nodeId);

  it.effect("puts new prerequisites before their dependents", () =>
    Effect.gen(function* () {
      expect(ids(yield* orderCarryOverAdds([add("b", ["a"]), add("a")]))).toEqual(["a", "b"]);
    }),
  );

  it.effect("orders a diamond deterministically by input order", () =>
    Effect.gen(function* () {
      const diamond = [add("d", ["b", "c"]), add("c", ["a"]), add("b", ["a"]), add("a")];
      expect(ids(yield* orderCarryOverAdds(diamond))).toEqual(["a", "c", "b", "d"]);
      expect(ids(yield* orderCarryOverAdds([...diamond].toReversed()))).toEqual([
        "a",
        "b",
        "c",
        "d",
      ]);
    }),
  );

  it.effect("ignores dependencies on existing and compacted nodes", () =>
    Effect.gen(function* () {
      const aliases = new Map([["old", "m1"]]);
      const ordered = yield* orderCarryOverAdds(
        [add("y", ["x", "old"]), add("x", ["live", "m1"]), add("z", ["old"])],
        aliases,
      );
      expect(ids(ordered)).toEqual(["x", "y", "z"]);
    }),
  );

  it.effect("rejects a cycle among new nodes and names only its members", () =>
    Effect.gen(function* () {
      const error = yield* flipError(
        orderCarryOverAdds([add("c", ["b"]), add("a", ["b"]), add("b", ["a"])]),
      );
      expect(error._tag).toBe("PlanInvalid");
      expect(error.message).toBe("Cycle detected among new nodes: a, b.");
    }),
  );
});
