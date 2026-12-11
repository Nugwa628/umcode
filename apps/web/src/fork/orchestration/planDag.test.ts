import { describe, expect, it } from "vite-plus/test";

import {
  PLAN_NODE_HEIGHT,
  PLAN_NODE_WIDTH,
  buildPlanTree,
  hideDonePlanView,
  layoutPlanDag,
  planCardChips,
  planCompletion,
  planNodeTone,
  planStatusLabel,
  readyPlanNodeIds,
  visibleTreeRows,
  type PlanDagLayout,
  type PlanDagOrientation,
  type PlanTreeNode,
  type PositionedPlanNode,
} from "./planDag";
import {
  emptyPlanView,
  type PlanEdgeView,
  type PlanNodeId,
  type PlanNodeKind,
  type PlanNodeView,
  type PlanView,
} from "./planWire";

const makeNode = (nodeId: PlanNodeId, sortKey = 0, kind: PlanNodeKind = "lane"): PlanNodeView => ({
  nodeId,
  title: `Node ${nodeId}`,
  kind,
  status: "pending",
  allowEmpty: false,
  ownedFiles: [],
  produces: [],
  consumes: [],
  launchAttemptId: null,
  launchCount: 0,
  threadId: null,
  taskId: null,
  threadEnded: false,
  worktreeBound: false,
  baseCommitSha: null,
  baseSource: null,
  verifiedHeadSha: null,
  stamp: null,
  artifactPath: null,
  notes: null,
  notesTruncated: false,
  sortKey,
  revision: 1,
  createdAt: "2026-12-04T00:00:00.000Z",
  updatedAt: "2026-12-04T00:00:00.000Z",
  startedAt: null,
  finishedAt: null,
});

const makeEdge = (dependsOn: PlanNodeId, nodeId: PlanNodeId): PlanEdgeView => ({
  nodeId,
  dependsOn,
});

const makePlan = (
  nodes: ReadonlyArray<PlanNodeView>,
  edges: ReadonlyArray<PlanEdgeView> = [],
): PlanView => ({
  ...emptyPlanView(),
  nodes,
  edges,
});

const assertValidLayout = (layout: PlanDagLayout, expectedNodeCount: number) => {
  expect(layout.nodes).toHaveLength(expectedNodeCount);
  for (const node of layout.nodes) {
    expect(node.width).toBe(PLAN_NODE_WIDTH);
    expect(node.height).toBe(PLAN_NODE_HEIGHT);
    expect(node.x).toBeGreaterThanOrEqual(0);
    expect(node.y).toBeGreaterThanOrEqual(0);
    expect(node.x + node.width).toBeLessThanOrEqual(layout.width);
    expect(node.y + node.height).toBeLessThanOrEqual(layout.height);
  }
  for (let i = 0; i < layout.nodes.length; i += 1) {
    const a = layout.nodes[i]!;
    for (let j = i + 1; j < layout.nodes.length; j += 1) {
      const b = layout.nodes[j]!;
      const separated =
        a.x + a.width <= b.x ||
        b.x + b.width <= a.x ||
        a.y + a.height <= b.y ||
        b.y + b.height <= a.y;
      expect(separated).toBe(true);
    }
  }
  for (const edge of layout.edges) {
    expect(edge.path).toMatch(/^M -?\d+(?:\.\d+)? -?\d+(?:\.\d+)? C /);
  }
};

const collectPrimaryIds = (roots: ReadonlyArray<PlanTreeNode>): Array<PlanNodeId> => {
  const ids: Array<PlanNodeId> = [];
  const walk = (entries: ReadonlyArray<PlanTreeNode>) => {
    for (const entry of entries) {
      if (!entry.isRef) ids.push(entry.nodeId);
      walk(entry.children);
    }
  };
  walk(roots);
  return ids;
};

describe("layoutPlanDag", () => {
  it("returns an empty layout for an empty plan", () => {
    const horizontal = layoutPlanDag(emptyPlanView(), "horizontal");
    expect(horizontal).toEqual({
      orientation: "horizontal",
      width: 0,
      height: 0,
      nodes: [],
      edges: [],
      hasCycles: false,
    });

    const vertical = layoutPlanDag(emptyPlanView(), "vertical");
    expect(vertical).toEqual({
      orientation: "vertical",
      width: 0,
      height: 0,
      nodes: [],
      edges: [],
      hasCycles: false,
    });
  });

  it("places a linear chain along increasing ranks in horizontal and vertical orientations", () => {
    const plan = makePlan(
      [makeNode("a", 1), makeNode("b", 2), makeNode("c", 3)],
      [makeEdge("a", "b"), makeEdge("b", "c")],
    );

    const horizontal = layoutPlanDag(plan);
    assertValidLayout(horizontal, 3);
    expect(horizontal.orientation).toBe("horizontal");
    expect(horizontal.hasCycles).toBe(false);
    expect(horizontal.nodes.map((n) => [n.nodeId, n.rank])).toEqual([
      ["a", 0],
      ["b", 1],
      ["c", 2],
    ]);
    expect(horizontal.nodes[0]!.x).toBeLessThan(horizontal.nodes[1]!.x);
    expect(horizontal.nodes[1]!.x).toBeLessThan(horizontal.nodes[2]!.x);
    expect(new Set(horizontal.nodes.map((n) => n.y)).size).toBe(1);
    expect(horizontal.width).toBeGreaterThan(horizontal.height);
    expect(horizontal.edges.every((edge) => !edge.isBackEdge)).toBe(true);

    const vertical = layoutPlanDag(plan, "vertical");
    assertValidLayout(vertical, 3);
    expect(vertical.orientation).toBe("vertical");
    expect(vertical.hasCycles).toBe(false);
    expect(vertical.nodes[0]!.y).toBeLessThan(vertical.nodes[1]!.y);
    expect(vertical.nodes[1]!.y).toBeLessThan(vertical.nodes[2]!.y);
    expect(new Set(vertical.nodes.map((n) => n.x)).size).toBe(1);
    expect(vertical.height).toBeGreaterThan(vertical.width);
  });

  it("lays out a diamond DAG with centered layers and non-overlapping boxes", () => {
    const plan = makePlan(
      [makeNode("a", 1), makeNode("b", 2), makeNode("c", 3), makeNode("d", 4)],
      [makeEdge("a", "b"), makeEdge("a", "c"), makeEdge("b", "d"), makeEdge("c", "d")],
    );

    for (const orientation of ["horizontal", "vertical"] as const) {
      const layout = layoutPlanDag(plan, orientation);
      assertValidLayout(layout, 4);
      expect(layout.hasCycles).toBe(false);
      expect(layout.edges).toHaveLength(4);
      expect(layout.edges.every((edge) => !edge.isBackEdge)).toBe(true);
      const byId = new Map(layout.nodes.map((node) => [node.nodeId, node]));
      expect(byId.get("a")?.rank).toBe(0);
      expect(byId.get("b")?.rank).toBe(1);
      expect(byId.get("c")?.rank).toBe(1);
      expect(byId.get("d")?.rank).toBe(2);
    }
  });

  it("uses longest-path ranks and routes skip-edges cleanly around intermediate nodes", () => {
    const plan = makePlan(
      [makeNode("a", 1), makeNode("b", 2), makeNode("c", 3)],
      [makeEdge("a", "b"), makeEdge("b", "c"), makeEdge("a", "c")],
    );

    for (const orientation of ["horizontal", "vertical"] as const) {
      const layout = layoutPlanDag(plan, orientation);
      assertValidLayout(layout, 3);
      const byId = new Map(layout.nodes.map((node) => [node.nodeId, node]));
      expect(byId.get("a")?.rank).toBe(0);
      expect(byId.get("b")?.rank).toBe(1);
      expect(byId.get("c")?.rank).toBe(2);
      const skip = layout.edges.find((edge) => edge.from === "a" && edge.to === "c");
      expect(skip).toBeDefined();
      expect(skip?.isBackEdge).toBe(false);
    }
  });

  it("orders rank-1 nodes by barycenter to avoid unnecessary crossings", () => {
    const plan = makePlan(
      [makeNode("r1", 1), makeNode("r2", 2), makeNode("x", 1), makeNode("y", 2)],
      [makeEdge("r2", "x"), makeEdge("r1", "y")],
    );

    const layout = layoutPlanDag(plan, "horizontal");
    assertValidLayout(layout, 4);
    const byId = new Map(layout.nodes.map((node) => [node.nodeId, node]));
    expect(byId.get("y")!.order).toBe(0);
    expect(byId.get("x")!.order).toBe(1);
    expect(byId.get("y")!.y).toBeLessThan(byId.get("x")!.y);
  });

  it("lays out disconnected components without overlapping boxes", () => {
    const plan = makePlan(
      [
        makeNode("a1", 1),
        makeNode("a2", 2),
        makeNode("b1", 3),
        makeNode("b2", 4),
        makeNode("z", 5),
      ],
      [makeEdge("a1", "a2"), makeEdge("b1", "b2")],
    );

    for (const orientation of ["horizontal", "vertical"] as const) {
      const layout = layoutPlanDag(plan, orientation);
      assertValidLayout(layout, 5);
      expect(layout.hasCycles).toBe(false);
    }
  });

  it("breaks self-loops, 2-node cycles, and 3-node cycles cleanly into back-edges", () => {
    const selfLoop = makePlan([makeNode("self", 1)], [makeEdge("self", "self")]);
    for (const orientation of ["horizontal", "vertical"] as const) {
      const layout = layoutPlanDag(selfLoop, orientation);
      assertValidLayout(layout, 1);
      expect(layout.hasCycles).toBe(true);
      expect(layout.edges).toHaveLength(1);
      expect(layout.edges[0]?.isBackEdge).toBe(true);
    }

    const twoCycle = makePlan(
      [makeNode("a", 1), makeNode("b", 2)],
      [makeEdge("a", "b"), makeEdge("b", "a")],
    );
    for (const orientation of ["horizontal", "vertical"] as const) {
      const layout = layoutPlanDag(twoCycle, orientation);
      assertValidLayout(layout, 2);
      expect(layout.hasCycles).toBe(true);
      expect(layout.edges.filter((edge) => edge.isBackEdge)).toHaveLength(1);
      expect(layout.edges.filter((edge) => !edge.isBackEdge)).toHaveLength(1);
    }

    const threeCycle = makePlan(
      [makeNode("a", 1), makeNode("b", 2), makeNode("c", 3)],
      [makeEdge("a", "b"), makeEdge("b", "c"), makeEdge("c", "a")],
    );
    for (const orientation of ["horizontal", "vertical"] as const) {
      const layout = layoutPlanDag(threeCycle, orientation);
      assertValidLayout(layout, 3);
      expect(layout.hasCycles).toBe(true);
      expect(layout.edges.filter((edge) => edge.isBackEdge)).toHaveLength(1);
      expect(layout.edges.filter((edge) => !edge.isBackEdge)).toHaveLength(2);
    }
  });

  it("is deterministic regardless of input node or edge order and ignores dangling/duplicate edges", () => {
    const nodes = [makeNode("a", 1), makeNode("b", 2), makeNode("c", 2), makeNode("d", 3)];
    const edges = [makeEdge("a", "b"), makeEdge("a", "c"), makeEdge("b", "d"), makeEdge("c", "d")];
    const forward = layoutPlanDag(makePlan(nodes, edges), "horizontal");
    const reversed = layoutPlanDag(
      makePlan(
        [...nodes].reverse(),
        [...edges, makeEdge("a", "b"), makeEdge("missing", "a"), makeEdge("d", "ghost")].reverse(),
      ),
      "horizontal",
    );
    expect(reversed).toEqual(forward);
  });
});

const ORIENTATIONS = ["horizontal", "vertical"] as const;
const CROSS_GAP = 20;

const crossCenter = (node: PositionedPlanNode, orientation: PlanDagOrientation) =>
  orientation === "vertical" ? node.x + node.width / 2 : node.y + node.height / 2;

const crossSizeOf = (orientation: PlanDagOrientation) =>
  orientation === "vertical" ? PLAN_NODE_WIDTH : PLAN_NODE_HEIGHT;

const nodesById = (layout: PlanDagLayout) =>
  new Map(layout.nodes.map((node) => [node.nodeId, node] as const));

const samplePath = (path: string): Array<readonly [number, number]> => {
  const tokens = path.trim().split(/\s+/);
  const points: Array<readonly [number, number]> = [];
  let cursor: readonly [number, number] = [0, 0];
  let i = 0;
  const pair = (): readonly [number, number] => [Number(tokens[i++]), Number(tokens[i++])];
  while (i < tokens.length) {
    const command = tokens[i++];
    if (command === "M") {
      cursor = pair();
      points.push(cursor);
    } else if (command === "L") {
      const end = pair();
      const start = cursor;
      for (let s = 1; s <= 32; s += 1) {
        const t = s / 32;
        points.push([start[0] + (end[0] - start[0]) * t, start[1] + (end[1] - start[1]) * t]);
      }
      cursor = end;
    } else if (command === "C") {
      const [c1, c2, end] = [pair(), pair(), pair()];
      const start = cursor;
      for (let s = 1; s <= 32; s += 1) {
        const t = s / 32;
        const u = 1 - t;
        const at = (k: 0 | 1) =>
          u * u * u * start[k] + 3 * u * u * t * c1[k] + 3 * u * t * t * c2[k] + t * t * t * end[k];
        points.push([at(0), at(1)]);
      }
      cursor = end;
    } else {
      throw new Error(`unexpected path command ${command}`);
    }
  }
  return points;
};

const forwardEdgesThroughCards = (layout: PlanDagLayout): Array<string> => {
  const hits: Array<string> = [];
  for (const edge of layout.edges) {
    if (edge.isBackEdge) continue;
    const points = samplePath(edge.path);
    for (const node of layout.nodes) {
      if (node.nodeId === edge.from || node.nodeId === edge.to) continue;
      const inside = points.some(
        ([x, y]) =>
          x > node.x + 0.5 &&
          x < node.x + node.width - 0.5 &&
          y > node.y + 0.5 &&
          y < node.y + node.height - 0.5,
      );
      if (inside) hits.push(`${edge.id} crosses ${node.nodeId}`);
    }
  }
  return hits;
};

describe("layoutPlanDag grouping", () => {
  it("keeps a node that awaits one prerequisite directly beside it on the same line", () => {
    const plan = makePlan(
      [
        makeNode("a", 1),
        makeNode("b", 2),
        makeNode("c", 3),
        makeNode("x", 4),
        makeNode("y", 5),
        makeNode("z", 6),
      ],
      [
        makeEdge("a", "b"),
        makeEdge("b", "c"),
        makeEdge("x", "y"),
        makeEdge("c", "z"),
        makeEdge("y", "z"),
      ],
    );
    for (const orientation of ORIENTATIONS) {
      const layout = layoutPlanDag(plan, orientation);
      assertValidLayout(layout, 6);
      const byId = nodesById(layout);
      const cross = (id: string) => crossCenter(byId.get(id)!, orientation);
      for (const [pred, node] of [
        ["a", "b"],
        ["b", "c"],
        ["x", "y"],
      ] as const) {
        expect(byId.get(node)!.rank).toBe(byId.get(pred)!.rank + 1);
        expect(cross(node)).toBe(cross(pred));
      }
      expect(byId.get("x")!.rank).toBe(1);
      expect(forwardEdgesThroughCards(layout)).toEqual([]);
    }
  });

  it("places two prerequisites of one node next to each other and centers the node between them", () => {
    const plan = makePlan(
      [
        makeNode("p1", 1),
        makeNode("o1", 2),
        makeNode("p2", 3),
        makeNode("o2", 4),
        makeNode("c", 5),
      ],
      [makeEdge("p1", "c"), makeEdge("p2", "c"), makeEdge("o1", "o2")],
    );
    for (const orientation of ORIENTATIONS) {
      const layout = layoutPlanDag(plan, orientation);
      assertValidLayout(layout, 5);
      const byId = nodesById(layout);
      const p1 = byId.get("p1")!;
      const p2 = byId.get("p2")!;
      expect(Math.abs(p1.order - p2.order)).toBe(1);
      expect(Math.abs(crossCenter(p1, orientation) - crossCenter(p2, orientation))).toBe(
        crossSizeOf(orientation) + CROSS_GAP,
      );
      expect(crossCenter(byId.get("c")!, orientation)).toBe(
        (crossCenter(p1, orientation) + crossCenter(p2, orientation)) / 2,
      );
    }
  });

  it("stacks two nodes that await the same two prerequisites symmetrically without overlap", () => {
    const plan = makePlan(
      [makeNode("p1", 1), makeNode("p2", 2), makeNode("c1", 3), makeNode("c2", 4)],
      [makeEdge("p1", "c1"), makeEdge("p2", "c1"), makeEdge("p1", "c2"), makeEdge("p2", "c2")],
    );
    for (const orientation of ORIENTATIONS) {
      const layout = layoutPlanDag(plan, orientation);
      assertValidLayout(layout, 4);
      const byId = nodesById(layout);
      const cross = (id: string) => crossCenter(byId.get(id)!, orientation);
      expect(Math.abs(cross("c1") - cross("c2"))).toBeGreaterThanOrEqual(
        crossSizeOf(orientation) + CROSS_GAP,
      );
      expect((cross("c1") + cross("c2")) / 2).toBe((cross("p1") + cross("p2")) / 2);
      expect(forwardEdgesThroughCards(layout)).toEqual([]);
    }
  });

  it("pulls a short branch right to hug the gate it shares with a longer chain", () => {
    const plan = makePlan(
      [
        makeNode("a1", 1),
        makeNode("a2", 2),
        makeNode("a3", 3),
        makeNode("a4", 4),
        makeNode("b1", 5),
        makeNode("b2", 6),
        makeNode("gate", 7),
      ],
      [
        makeEdge("a1", "a2"),
        makeEdge("a2", "a3"),
        makeEdge("a3", "a4"),
        makeEdge("a4", "gate"),
        makeEdge("b1", "b2"),
        makeEdge("b2", "gate"),
      ],
    );
    for (const orientation of ORIENTATIONS) {
      const layout = layoutPlanDag(plan, orientation);
      assertValidLayout(layout, 7);
      const byId = nodesById(layout);
      expect(byId.get("gate")!.rank).toBe(4);
      expect(byId.get("b2")!.rank).toBe(3);
      expect(byId.get("b1")!.rank).toBe(2);
      expect(forwardEdgesThroughCards(layout)).toEqual([]);
    }
  });

  it("lays out a 50-node multi-wave plan with no overlapping cards and no edge through a card", () => {
    const ids: Array<string> = [];
    const edges: Array<PlanEdgeView> = [];
    const add = (id: string, ...deps: Array<string>) => {
      ids.push(id);
      for (const dep of deps) edges.push(makeEdge(dep, id));
    };
    const range = (prefix: string, count: number) =>
      Array.from({ length: count }, (_, i) => `${prefix}${String(i).padStart(2, "0")}`);
    add("c0");
    add("c1", "c0");
    add("c2", "c1");
    add("c3", "c2");
    const roots = range("r", 15);
    for (const root of roots) add(root);
    add("g1", ...roots, "c3");
    const wave = range("w", 10);
    for (const id of wave) add(id, "g1");
    add("s0", "w00");
    add("s1", "s0");
    add("s2", "s1");
    add("b0");
    add("b1", "b0");
    add("g2", ...wave, "s2", "b1", "c1");
    add("k0", "w03", "w04");
    add("k1", "w03", "w04");
    const finals = range("f", 10);
    for (const [i, id] of finals.entries()) {
      add(id, "g2", ...(i === 0 ? ["k0"] : i === 1 ? ["k1"] : []));
    }
    add("done", ...finals, "c0");
    add("audit", "r07", "s1");
    expect(ids).toHaveLength(50);
    const plan = makePlan(
      ids.map((id, i) => makeNode(id, i)),
      edges,
    );
    const depsOf = new Map<string, Array<string>>();
    for (const edge of edges)
      depsOf.set(edge.nodeId, [...(depsOf.get(edge.nodeId) ?? []), edge.dependsOn]);

    for (const orientation of ORIENTATIONS) {
      const layout = layoutPlanDag(plan, orientation);
      assertValidLayout(layout, 50);
      expect(layout.hasCycles).toBe(false);
      expect(forwardEdgesThroughCards(layout)).toEqual([]);
      const byId = nodesById(layout);
      const rankOf = (id: string) => byId.get(id)!.rank;
      for (const root of roots) expect(rankOf(root)).toBe(rankOf("g1") - 1);
      expect(rankOf("b1")).toBe(rankOf("g2") - 1);
      expect(rankOf("b0")).toBe(rankOf("b1") - 1);
      for (const [id, deps] of depsOf) {
        if (deps.length === 1) expect(rankOf(id)).toBe(rankOf(deps[0]!) + 1);
      }
    }
  });

  it("keeps gates level across asymmetric multi-wave chains instead of drifting wave after wave", () => {
    const waves = 5;
    const ids: Array<string> = ["g0"];
    const edges: Array<PlanEdgeView> = [];
    for (let w = 1; w <= waves; w += 1) {
      const gate = `g${w}`;
      const prev = `g${w - 1}`;
      for (let b = 0; b < 2; b += 1) {
        const chain = [`w${w}d${b}a`, `w${w}d${b}b`, `w${w}d${b}c`];
        ids.push(...chain);
        edges.push(makeEdge(prev, chain[0]!), makeEdge(chain[0]!, chain[1]!));
        edges.push(makeEdge(chain[1]!, chain[2]!), makeEdge(chain[2]!, gate));
      }
      for (let b = 0; b < 4; b += 1) {
        const shallow = `w${w}s${b}`;
        ids.push(shallow);
        edges.push(makeEdge(prev, shallow), makeEdge(shallow, gate));
      }
      ids.push(gate);
    }
    const plan = makePlan(
      ids.map((id, i) => makeNode(id, i)),
      edges,
    );
    for (const orientation of ORIENTATIONS) {
      const layout = layoutPlanDag(plan, orientation);
      assertValidLayout(layout, ids.length);
      expect(forwardEdgesThroughCards(layout)).toEqual([]);
      const byId = nodesById(layout);
      const gateCenters = Array.from({ length: waves + 1 }, (_, w) =>
        crossCenter(byId.get(`g${w}`)!, orientation),
      );
      expect(Math.abs(gateCenters[waves]! - gateCenters[0]!)).toBeLessThanOrEqual(100);
      expect(Math.max(...gateCenters) - Math.min(...gateCenters)).toBeLessThanOrEqual(100);
    }
  });

  it("runs long bypass edges and stacked parallel corridors as flat rails around a tall wave", () => {
    const spine = Array.from({ length: 11 }, (_, i) => `s${i}`);
    const wave = Array.from({ length: 10 }, (_, i) => `w${i}`);
    const edges: Array<PlanEdgeView> = [];
    for (let i = 1; i < spine.length; i += 1) {
      if (i === 5 || i === 6) continue;
      edges.push(makeEdge(spine[i - 1]!, spine[i]!));
    }
    for (const id of wave) edges.push(makeEdge("s4", id), makeEdge(id, "s6"));
    const bypasses = [
      ["s0", "s10"],
      ["s0", "s9"],
      ["s1", "s10"],
    ] as const;
    for (const [from, to] of bypasses) edges.push(makeEdge(from, to));
    const ids = [...spine.filter((id) => id !== "s5"), ...wave];
    const plan = makePlan(
      ids.map((id, i) => makeNode(id, i)),
      edges,
    );
    const rails = (layout: PlanDagLayout, edgeId: string): Array<number> => {
      const edge = layout.edges.find((candidate) => candidate.id === edgeId)!;
      const tokens = edge.path.trim().split(/\s+/);
      const crosses: Array<number> = [];
      for (let i = 0; i < tokens.length; i += 1) {
        if (tokens[i] !== "C") continue;
        crosses.push(Number(tokens[i + (layout.orientation === "vertical" ? 5 : 6)]));
      }
      return crosses.slice(0, -1);
    };
    for (const orientation of ORIENTATIONS) {
      const layout = layoutPlanDag(plan, orientation);
      assertValidLayout(layout, ids.length);
      expect(forwardEdgesThroughCards(layout)).toEqual([]);
      for (const [from, to] of bypasses) {
        const corridor = rails(layout, `${from}>${to}`);
        expect(corridor.length).toBeGreaterThanOrEqual(7);
        expect(new Set(corridor).size).toBe(1);
      }
    }
  });

  it("lays out zero-edge nodes in a compact shelf below the connected graph", () => {
    const ids = ["root", ...Array.from({ length: 8 }, (_, i) => `m${i}`), "gate"];
    const edges = [
      ...ids.slice(1, 9).map((id) => makeEdge("root", id)),
      ...ids.slice(1, 9).map((id) => makeEdge(id, "gate")),
    ];
    const loose = Array.from({ length: 6 }, (_, i) => `loose${i}`);
    const plan = makePlan(
      [...ids, ...loose].map((id, i) => makeNode(id, i)),
      edges,
    );
    for (const orientation of ORIENTATIONS) {
      const layout = layoutPlanDag(plan, orientation);
      assertValidLayout(layout, ids.length + loose.length);
      expect(forwardEdgesThroughCards(layout)).toEqual([]);
      const byId = nodesById(layout);
      const connected = ids.map((id) => byId.get(id)!);
      const shelf = loose.map((id) => byId.get(id)!);
      const connectedBottom = Math.max(...connected.map((node) => node.y + node.height));
      for (const node of shelf) expect(node.y).toBeGreaterThanOrEqual(connectedBottom);
      expect(new Set(shelf.map((node) => node.y)).size).toBeLessThanOrEqual(2);
      expect(new Set(shelf.map((node) => `${node.rank}:${node.order}`)).size).toBe(loose.length);
    }
  });

  it("starts the shelf at the padding origin when every node is isolated", () => {
    const plan = makePlan(Array.from({ length: 6 }, (_, i) => makeNode(`n${i}`, i)));
    for (const orientation of ORIENTATIONS) {
      const layout = layoutPlanDag(plan, orientation);
      assertValidLayout(layout, 6);
      expect(Math.min(...layout.nodes.map((node) => node.x))).toBe(16);
      expect(Math.min(...layout.nodes.map((node) => node.y))).toBe(16);
      expect(new Set(layout.nodes.map((node) => node.y)).size).toBe(2);
    }
  });

  it("swaps adjacent nodes to remove a crossing that barycenter sweeps leave behind", () => {
    const edgeList =
      "u0>l0,u0>l3,u1>l1,u1>l2,u1>l5,u2>l2,u2>l3,u2>l4,u3>l2,u3>l3,u4>l2,u4>l3,u4>l5,u5>l0,u5>l3,u5>l4";
    const pairs = edgeList.split(",").map((pair) => pair.split(">") as [string, string]);
    const ids = ["u", "l"].flatMap((prefix) =>
      Array.from({ length: 6 }, (_, i) => `${prefix}${i}`),
    );
    const plan = makePlan(
      ids.map((id, i) => makeNode(id, i)),
      pairs.map(([from, to]) => makeEdge(from, to)),
    );
    for (const orientation of ORIENTATIONS) {
      const layout = layoutPlanDag(plan, orientation);
      const orderOf = new Map(layout.nodes.map((node) => [node.nodeId, node.order] as const));
      let crossings = 0;
      for (const [i, [a, b]] of pairs.entries()) {
        for (const [x, y] of pairs.slice(i + 1)) {
          if ((orderOf.get(a)! - orderOf.get(x)!) * (orderOf.get(b)! - orderOf.get(y)!) < 0) {
            crossings += 1;
          }
        }
      }
      expect(crossings).toBeLessThanOrEqual(8);
    }
  });

  it("keeps cyclic plans readable in both orientations", () => {
    const plan = makePlan(
      [
        makeNode("a", 1),
        makeNode("b", 2),
        makeNode("c", 3),
        makeNode("d", 4),
        makeNode("x", 5),
        makeNode("loop", 6),
      ],
      [
        makeEdge("a", "b"),
        makeEdge("b", "c"),
        makeEdge("c", "a"),
        makeEdge("c", "d"),
        makeEdge("x", "d"),
        makeEdge("a", "d"),
        makeEdge("loop", "loop"),
      ],
    );
    for (const orientation of ORIENTATIONS) {
      const layout = layoutPlanDag(plan, orientation);
      assertValidLayout(layout, 6);
      expect(layout.hasCycles).toBe(true);
      expect(layout.edges.filter((edge) => edge.isBackEdge).map((edge) => edge.id)).toEqual([
        "c<a",
        "loop<loop",
      ]);
      expect(forwardEdgesThroughCards(layout)).toEqual([]);
    }
  });
});

describe("buildPlanTree", () => {
  it("returns an empty tree for an empty plan", () => {
    expect(buildPlanTree(emptyPlanView())).toEqual({
      roots: [],
      hasCycles: false,
      nodeCount: 0,
    });
  });

  it("builds a single rooted chain for a linear plan", () => {
    const plan = makePlan(
      [makeNode("a", 1), makeNode("b", 2), makeNode("c", 3)],
      [makeEdge("a", "b"), makeEdge("b", "c")],
    );
    const tree = buildPlanTree(plan);
    expect(tree.hasCycles).toBe(false);
    expect(tree.nodeCount).toBe(3);
    expect(tree.roots).toHaveLength(1);
    expect(collectPrimaryIds(tree.roots)).toEqual(["a", "b", "c"]);
    expect(tree.roots[0]?.children[0]?.children[0]?.depth).toBe(2);
    expect(tree.roots[0]?.alsoDependsOn).toEqual([]);
  });

  it("handles diamond DAGs with one primary parent, alsoDependsOn, and ref leaves without exponential duplication", () => {
    const plan = makePlan(
      [makeNode("a", 1), makeNode("b", 2), makeNode("c", 3), makeNode("d", 4), makeNode("e", 5)],
      [
        makeEdge("a", "b"),
        makeEdge("a", "c"),
        makeEdge("b", "d"),
        makeEdge("c", "d"),
        makeEdge("d", "e"),
      ],
    );
    const tree = buildPlanTree(plan);
    expect(tree.hasCycles).toBe(false);
    expect(collectPrimaryIds(tree.roots)).toEqual(["a", "b", "d", "e", "c"]);

    const root = tree.roots[0]!;
    const branchB = root.children[0]!;
    const branchC = root.children[1]!;
    expect(branchB.nodeId).toBe("b");
    expect(branchC.nodeId).toBe("c");

    const primaryD = branchB.children[0]!;
    expect(primaryD.nodeId).toBe("d");
    expect(primaryD.isRef).toBe(false);
    expect(primaryD.isCycleRef).toBe(false);
    expect(primaryD.alsoDependsOn).toEqual(["c"]);
    expect(primaryD.children.map((child) => child.nodeId)).toEqual(["e"]);

    const refD = branchC.children[0]!;
    expect(refD.nodeId).toBe("d");
    expect(refD.isRef).toBe(true);
    expect(refD.isCycleRef).toBe(false);
    expect(refD.children).toEqual([]);
  });

  it("stays linear on 15 stacked diamonds instead of exploding exponentially", () => {
    const nodes: Array<PlanNodeView> = [makeNode("n0", 0)];
    const edges: Array<PlanEdgeView> = [];
    for (let i = 1; i <= 15; i += 1) {
      const prev = `n${i - 1}` as PlanNodeId;
      const left = `l${i}` as PlanNodeId;
      const right = `r${i}` as PlanNodeId;
      const next = `n${i}` as PlanNodeId;
      nodes.push(makeNode(left, i * 3 - 2), makeNode(right, i * 3 - 1), makeNode(next, i * 3));
      edges.push(
        makeEdge(prev, left),
        makeEdge(prev, right),
        makeEdge(left, next),
        makeEdge(right, next),
      );
    }

    const tree = buildPlanTree(makePlan(nodes, edges));
    const rows = visibleTreeRows(tree, new Set());
    expect(tree.nodeCount).toBe(46);
    expect(collectPrimaryIds(tree.roots)).toHaveLength(46);
    expect(rows).toHaveLength(61);
  });

  it("includes every disconnected component as roots in (sortKey, nodeId) order", () => {
    const plan = makePlan(
      [makeNode("z", 1), makeNode("a", 1), makeNode("b", 2), makeNode("c", 3)],
      [makeEdge("a", "b")],
    );
    const tree = buildPlanTree(plan);
    expect(tree.roots.map((root) => root.nodeId)).toEqual(["a", "z", "c"]);
    expect(collectPrimaryIds(tree.roots)).toEqual(["a", "b", "z", "c"]);
  });

  it("terminates cleanly and includes every node for self-loops, 2-cycles, 3-cycles, and lead-in cycles", () => {
    const selfLoop = buildPlanTree(makePlan([makeNode("self", 1)], [makeEdge("self", "self")]));
    expect(selfLoop.hasCycles).toBe(true);
    expect(collectPrimaryIds(selfLoop.roots)).toEqual(["self"]);
    expect(selfLoop.roots[0]?.isCycleRoot).toBe(true);
    expect(selfLoop.roots[0]?.children).toHaveLength(1);
    expect(selfLoop.roots[0]?.children[0]?.isCycleRef).toBe(true);

    const twoCycle = buildPlanTree(
      makePlan([makeNode("a", 1), makeNode("b", 2)], [makeEdge("a", "b"), makeEdge("b", "a")]),
    );
    expect(twoCycle.hasCycles).toBe(true);
    expect(collectPrimaryIds(twoCycle.roots)).toEqual(["a", "b"]);
    expect(twoCycle.roots[0]?.isCycleRoot).toBe(true);
    expect(twoCycle.roots[0]?.alsoDependsOn).toEqual(["b"]);
    expect(twoCycle.roots[0]?.children[0]?.children[0]?.isCycleRef).toBe(true);
    expect(twoCycle.roots[0]?.children[0]?.children[0]?.nodeId).toBe("a");

    const threeCycle = buildPlanTree(
      makePlan(
        [makeNode("a", 1), makeNode("b", 2), makeNode("c", 3)],
        [makeEdge("a", "b"), makeEdge("b", "c"), makeEdge("c", "a")],
      ),
    );
    expect(threeCycle.hasCycles).toBe(true);
    expect(collectPrimaryIds(threeCycle.roots)).toEqual(["a", "b", "c"]);
    const tailRef = threeCycle.roots[0]?.children[0]?.children[0]?.children[0];
    expect(tailRef?.nodeId).toBe("a");
    expect(tailRef?.isRef).toBe(true);
    expect(tailRef?.isCycleRef).toBe(true);

    const leadInCycle = buildPlanTree(
      makePlan(
        [makeNode("r", 10), makeNode("a", 1), makeNode("b", 2)],
        [makeEdge("r", "a"), makeEdge("a", "b"), makeEdge("b", "a")],
      ),
    );
    expect(leadInCycle.hasCycles).toBe(true);
    expect(leadInCycle.roots.map((root) => root.nodeId)).toEqual(["r"]);
    expect(leadInCycle.roots[0]?.isCycleRoot).toBe(false);
    expect(collectPrimaryIds(leadInCycle.roots)).toEqual(["r", "a", "b"]);
    const leadInRef = leadInCycle.roots[0]?.children[0]?.children[0]?.children[0];
    expect(leadInRef?.nodeId).toBe("a");
    expect(leadInRef?.isCycleRef).toBe(true);
  });
});

describe("visibleTreeRows", () => {
  const diamondPlan = makePlan(
    [makeNode("a", 1), makeNode("b", 2), makeNode("c", 3), makeNode("d", 4), makeNode("e", 5)],
    [
      makeEdge("a", "b"),
      makeEdge("a", "c"),
      makeEdge("b", "d"),
      makeEdge("c", "d"),
      makeEdge("d", "e"),
    ],
  );

  it("flattens all rows in pre-order when nothing is collapsed", () => {
    const tree = buildPlanTree(diamondPlan);
    const rows = visibleTreeRows(tree, new Set());
    expect(rows.map((row) => [row.key, row.depth, row.isRef, row.hasChildren])).toEqual([
      ["a", 0, false, true],
      ["b", 1, false, true],
      ["d", 2, false, true],
      ["e", 3, false, false],
      ["c", 1, false, true],
      ["c->d", 2, true, false],
    ]);
  });

  it("hides descendants of collapsed nodes while keeping siblings and ref leaves intact", () => {
    const tree = buildPlanTree(diamondPlan);
    const collapsedB = visibleTreeRows(tree, new Set(["b"]));
    expect(collapsedB.map((row) => [row.key, row.isCollapsed])).toEqual([
      ["a", false],
      ["b", true],
      ["c", false],
      ["c->d", false],
    ]);

    const collapsedRoot = visibleTreeRows(tree.roots, new Set(["a"]));
    expect(collapsedRoot.map((row) => [row.key, row.isCollapsed, row.childCount])).toEqual([
      ["a", true, 2],
    ]);
  });

  it("ignores collapse entries for leaf nodes", () => {
    const tree = buildPlanTree(diamondPlan);
    const rows = visibleTreeRows(tree, new Set(["e", "c->d"]));
    expect(rows).toHaveLength(6);
    expect(rows.every((row) => !row.isCollapsed)).toBe(true);
  });
});

describe("large plan fixture", () => {
  const FAN_IN = 64;
  const buildLargePlan = () => {
    const ids = Array.from({ length: 100 }, (_, i) => `n${String(i).padStart(3, "0")}`);
    const nodes = ids.map((id, i) => makeNode(id, i));
    const edges: Array<PlanEdgeView> = [];
    const seen = new Set<string>();
    const add = (from: number, to: number) => {
      const key = `${from}>${to}`;
      if (seen.has(key)) return;
      seen.add(key);
      edges.push(makeEdge(ids[from]!, ids[to]!));
    };
    for (let i = 0; i < FAN_IN; i += 1) add(i, 99);
    for (let offset = 1; edges.length < 512; offset += 1) {
      for (let to = offset; to < 99 && edges.length < 512; to += 1) add(to - offset, to);
    }
    return { plan: makePlan(nodes, edges), ids };
  };

  it("lays out 100 nodes, 512 edges and a 64-way fan-in without back edges", () => {
    const { plan, ids } = buildLargePlan();
    expect(plan.edges).toHaveLength(512);
    expect(plan.edges.filter((edge) => edge.nodeId === ids[99]).length).toBeGreaterThanOrEqual(
      FAN_IN,
    );

    for (const orientation of ["horizontal", "vertical"] as const) {
      const layout = layoutPlanDag(plan, orientation);
      assertValidLayout(layout, 100);
      expect(layout.hasCycles).toBe(false);
      expect(layout.edges).toHaveLength(512);
      expect(layout.edges.every((edge) => !edge.isBackEdge)).toBe(true);
      const sink = layout.nodes.find((placed) => placed.nodeId === ids[99])!;
      expect(sink.rank).toBe(FAN_IN);
    }
  });

  it("builds the tree view and ready set for the same fixture", () => {
    const { plan } = buildLargePlan();
    expect(buildPlanTree(plan).nodeCount).toBe(100);
    expect([...readyPlanNodeIds(plan)]).toEqual(["n000"]);
  });
});

describe("readyPlanNodeIds", () => {
  const withStatus = (node: PlanNodeView, status: PlanNodeView["status"]): PlanNodeView => ({
    ...node,
    status,
  });

  it("marks pending nodes whose prerequisites are all done, excluding decisions", () => {
    const plan = makePlan(
      [
        withStatus(makeNode("a", 0), "done"),
        withStatus(makeNode("b", 1), "running"),
        makeNode("c", 2),
        makeNode("d", 3),
        makeNode("e", 4),
        makeNode("dec", 5, "decision"),
      ],
      [makeEdge("a", "c"), makeEdge("b", "d"), makeEdge("a", "e"), makeEdge("a", "dec")],
    );
    expect([...readyPlanNodeIds(plan)].toSorted()).toEqual(["c", "e"]);
  });

  it("excludes review nodes whose slot is occupied and nodes out of launches", () => {
    const review = (id: PlanNodeId, over: Partial<PlanNodeView> = {}): PlanNodeView => ({
      ...makeNode(id, 0, "review"),
      reviewSlot: "main",
      ...over,
    });
    const plan = makePlan([
      review("busy", { status: "running" }),
      review("blocked"),
      review("other-slot", { reviewSlot: "alt" }),
      makeNode("spent", 1),
      { ...makeNode("exhausted", 2), launchCount: 20 },
    ]);
    expect([...readyPlanNodeIds(plan)].toSorted()).toEqual(["other-slot", "spent"]);
  });

  it("withholds nodes whose exclusive resource is held by a running node", () => {
    const res = (id: PlanNodeId, over: Partial<PlanNodeView> = {}): PlanNodeView => ({
      ...makeNode(id, 0),
      exclusiveResource: "gpu",
      ...over,
    });
    const held = makePlan([
      res("holder", { status: "running" }),
      res("waiting"),
      res("other", { exclusiveResource: "db" }),
      makeNode("plain", 1),
    ]);
    expect([...readyPlanNodeIds(held)].toSorted()).toEqual(["other", "plain"]);

    const released = makePlan([
      res("holder", { status: "done" }),
      res("waiting"),
      res("other", { exclusiveResource: "db" }),
    ]);
    expect([...readyPlanNodeIds(released)].toSorted()).toEqual(["other", "waiting"]);
  });

  it("excludes pending-review work nodes but keeps approved siblings and exempt kinds", () => {
    const plan = makePlan([
      { ...makeNode("pending", 0), reviewPending: true },
      { ...makeNode("approved", 1), reviewPending: false },
      makeNode("legacy", 2),
      { ...makeNode("hf", 3, "hotfix"), reviewPending: true },
    ]);
    expect([...readyPlanNodeIds(plan)].toSorted()).toEqual(["approved", "hf", "legacy"]);
  });

  it("ignores edges that reference missing nodes", () => {
    const plan = makePlan([makeNode("a", 0)], [makeEdge("ghost", "a")]);
    expect([...readyPlanNodeIds(plan)]).toEqual(["a"]);
  });

  it("keeps nodes behind resolved decisions unready until upstream prerequisites finish", () => {
    const runningPlan = makePlan(
      [
        withStatus(makeNode("sl-perf", 0), "running"),
        withStatus(makeNode("d1", 1, "decision"), "done"),
        withStatus(makeNode("d2", 2, "decision"), "done"),
        makeNode("release", 3),
      ],
      [makeEdge("sl-perf", "d1"), makeEdge("d1", "d2"), makeEdge("d2", "release")],
    );
    expect([...readyPlanNodeIds(runningPlan)]).toEqual([]);

    const donePlan = makePlan(
      runningPlan.nodes.map((node) =>
        node.nodeId === "sl-perf" ? withStatus(node, "done") : node,
      ),
      runningPlan.edges,
    );
    expect([...readyPlanNodeIds(donePlan)]).toEqual(["release"]);
  });
});

describe("hideDonePlanView", () => {
  const withStatus = (node: PlanNodeView, status: PlanNodeView["status"]): PlanNodeView => ({
    ...node,
    status,
  });
  const plan = {
    ...makePlan(
      [
        withStatus(makeNode("d1", 0), "done"),
        withStatus(makeNode("d2", 1), "done"),
        withStatus(makeNode("ms", 2, "milestone"), "done"),
        withStatus(makeNode("run", 3), "running"),
        makeNode("pend", 4),
        withStatus(makeNode("blk", 5), "blocked"),
        withStatus(makeNode("fail", 6), "failed"),
      ],
      [
        makeEdge("d1", "d2"),
        makeEdge("d2", "ms"),
        makeEdge("d2", "run"),
        makeEdge("ms", "run"),
        makeEdge("ms", "pend"),
        makeEdge("run", "pend"),
        makeEdge("pend", "blk"),
        makeEdge("blk", "fail"),
      ],
    ),
    counts: { ...emptyPlanView().counts, done: 3, running: 1, pending: 1, blocked: 1, failed: 1 },
  };

  it("drops done nodes and their edges but keeps the milestone anchor and active nodes", () => {
    const view = hideDonePlanView(plan);
    expect(view.nodes.map((node) => node.nodeId)).toEqual(["ms", "run", "pend", "blk", "fail"]);
    expect(view.edges.map((edge) => [edge.dependsOn, edge.nodeId])).toEqual([
      ["ms", "run"],
      ["ms", "pend"],
      ["run", "pend"],
      ["pend", "blk"],
      ["blk", "fail"],
    ]);
  });

  it("leaves counts and the rest of the plan intact", () => {
    const view = hideDonePlanView(plan);
    expect(view).not.toBe(plan);
    expect(view).toEqual({ ...plan, nodes: view.nodes, edges: view.edges });
    expect(view.counts).toBe(plan.counts);
  });

  it("returns the same plan when nothing is done", () => {
    const active = makePlan(
      [makeNode("a", 0), makeNode("m", 1, "milestone")],
      [makeEdge("a", "m")],
    );
    expect(hideDonePlanView(active)).toBe(active);
    const milestoneOnly = makePlan([withStatus(makeNode("m", 0, "milestone"), "done")]);
    expect(hideDonePlanView(milestoneOnly)).toBe(milestoneOnly);
  });

  it("still lays out and builds a tree once done nodes are gone", () => {
    const view = hideDonePlanView(plan);
    for (const orientation of ORIENTATIONS) {
      const layout = layoutPlanDag(view, orientation);
      assertValidLayout(layout, 5);
      expect(layout.edges).toHaveLength(5);
      expect(forwardEdgesThroughCards(layout)).toEqual([]);
    }
    const tree = buildPlanTree(view);
    expect(tree.nodeCount).toBe(5);
    expect(tree.roots.map((root) => root.nodeId)).toEqual(["ms"]);
    expect(collectPrimaryIds(tree.roots).toSorted()).toEqual(["blk", "fail", "ms", "pend", "run"]);
  });
});

describe("planCompletion and card chips", () => {
  const done = (over: Partial<PlanNodeView>): PlanNodeView => ({
    ...makeNode("x"),
    status: "done",
    ...over,
  });

  it("maps doneVia and file ownership to verified, adopted and done", () => {
    expect(planCompletion(done({ doneVia: "verify", ownedFiles: ["a.ts"] }))).toBe("verified");
    expect(planCompletion(done({ doneVia: "direct", ownedFiles: ["a.ts"] }))).toBe("adopted");
    expect(planCompletion(done({ doneVia: "direct" }))).toBe("done");
    expect(planCompletion(done({ doneVia: "report" }))).toBe("done");
    expect(planCompletion(done({ doneVia: "decision" }))).toBeNull();
  });

  it("stays null for old servers and non-done nodes", () => {
    expect(planCompletion(done({}))).toBeNull();
    expect(planCompletion({ ...makeNode("x"), doneVia: "verify" })).toBeNull();
    expect(planStatusLabel(done({}), false)).toBe("done");
    expect(planStatusLabel(makeNode("x"), true)).toBe("ready");
    expect(planStatusLabel(makeNode("x"), false)).toBe("pending");
  });

  it("emits a truncated resource chip right after the slot chip", () => {
    const node: PlanNodeView = {
      ...makeNode("x", 0, "review"),
      reviewSlot: "a",
      exclusiveResource: "gpu",
    };
    expect(planCardChips(node, "done", 0).map((chip) => chip.key)).toEqual(["slot", "resource"]);
    const long = planCardChips(
      { ...makeNode("z"), exclusiveResource: "a-very-long-resource" },
      "pending",
      0,
    );
    expect(long.map((chip) => chip.text)).toEqual(["res a-very-lo…"]);
    const short = planCardChips({ ...makeNode("y"), exclusiveResource: "gpu" }, "pending", 0);
    expect(short.map((chip) => [chip.key, chip.text])).toEqual([["resource", "res gpu"]]);
  });

  it("adds a review chip while a review is pending and the node is not done", () => {
    const pending = { ...makeNode("x"), reviewPending: true };
    expect(planCardChips(pending, "pending", 0).map((chip) => [chip.key, chip.text])).toEqual([
      ["review", "review"],
    ]);
    expect(planCardChips({ ...pending, status: "done" }, "done", 0)).toEqual([]);
    expect(planCardChips({ ...makeNode("x"), reviewPending: false }, "pending", 0)).toEqual([]);
  });

  it("adds a compacted count chip on milestones only", () => {
    const milestone = { ...makeNode("m", 0, "milestone"), status: "done" as const };
    expect(planCardChips({ ...milestone, compactedCount: 42 }, "done", 0)).toMatchObject([
      { key: "compacted", text: "✓ 42" },
    ]);
    expect(planCardChips({ ...milestone, compactedCount: 0 }, "done", 0)[0]?.text).toBe("✓ 0");
    expect(planCardChips(milestone, "done", 0)).toEqual([]);
    expect(planCardChips({ ...makeNode("x"), compactedCount: 3 }, "pending", 0)).toEqual([]);
  });

  it("keeps chips in priority order and drops those that do not fit", () => {
    const node: PlanNodeView = {
      ...makeNode("x", 0, "review"),
      reviewSlot: "rev-a",
      ownedFiles: ["a.ts"],
    };
    expect(planCardChips(node, "pending", 2).map((chip) => chip.key)).toEqual([
      "findings",
      "files",
    ]);
    expect(planCardChips(node, "pending", 0).map((chip) => chip.key)).toEqual(["slot"]);
    expect(planCardChips(node, "ready", 0).map((chip) => chip.key)).toEqual(["slot", "files"]);
    expect(planCardChips(makeNode("y"), "pending", 0)).toEqual([]);
    const total = planCardChips(node, "verified", 99).reduce(
      (sum, chip) => sum + chip.width + 4,
      0,
    );
    expect(total + 50).toBeLessThanOrEqual(PLAN_NODE_WIDTH);
  });
});

describe("planNodeTone", () => {
  it("colors cards by status", () => {
    expect(planNodeTone("done", "lane").card).toContain("fill-success/10");
    expect(planNodeTone("running", "build")).toEqual({
      card: "fill-orange-500/10 stroke-orange-500/50",
      accent: "fill-orange-500",
      pill: "fill-orange-500/15",
      pillText: "fill-orange-700 dark:fill-orange-400",
    });
    expect(planNodeTone("running", "lane").accent).not.toBe(planNodeTone("blocked", "lane").accent);
    expect(planNodeTone("pending", "lane").accent).toContain("muted-foreground");
    expect(planNodeTone("failed", "lane").accent).toBe("fill-destructive");
    expect(planNodeTone("blocked", "lane").accent).toBe("fill-warning");
  });

  it("gives ready pending nodes a distinct primary accent", () => {
    const ready = planNodeTone("pending", "lane", true);
    const waiting = planNodeTone("pending", "lane", false);
    expect(ready.card).toContain("stroke-primary/50");
    expect(ready.accent).toBe("fill-primary");
    expect(ready).not.toEqual(waiting);
    expect(planNodeTone("running", "lane", true)).toEqual(planNodeTone("running", "lane"));
    expect(planNodeTone("pending", "decision", true).accent).toBe("fill-purple-500");
  });

  it("tones hotfix warning while pending or running, then by status", () => {
    const warning = planNodeTone("blocked", "lane");
    expect(planNodeTone("pending", "hotfix")).toEqual(warning);
    expect(planNodeTone("pending", "hotfix", true)).toEqual(warning);
    expect(planNodeTone("running", "hotfix")).toEqual(warning);
    expect(planNodeTone("done", "hotfix")).toEqual(planNodeTone("done", "lane"));
    expect(planNodeTone("failed", "hotfix").accent).toBe("fill-destructive");
    expect(planNodeTone("blocked", "hotfix")).toEqual(warning);
  });

  it("tones milestone success in every status", () => {
    const success = planNodeTone("done", "lane");
    for (const status of ["pending", "running", "done", "failed", "blocked"] as const) {
      expect(planNodeTone(status, "milestone")).toEqual(success);
    }
  });

  it("marks pending decisions bright purple", () => {
    expect(planNodeTone("pending", "decision")).toEqual({
      card: "fill-purple-500/12 stroke-purple-500/70",
      accent: "fill-purple-500",
      pill: "fill-purple-500/18",
      pillText: "fill-purple-700 dark:fill-purple-300",
    });
    expect(planNodeTone("pending", "decision", true)).toEqual(planNodeTone("pending", "decision"));
    expect(planNodeTone("done", "decision").accent).toBe("fill-success");
    expect(planNodeTone("blocked", "decision").accent).toBe("fill-warning");
    expect(planNodeTone("pending", "lane").accent).not.toBe("fill-purple-500");
  });
});
