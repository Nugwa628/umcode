import type { ThreadId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import {
  AGENT_NODE_HEIGHT,
  AGENT_NODE_WIDTH,
  layoutAgentTree,
  SCRIPT_NODE_HEIGHT,
} from "./agentTreeLayout";
import { buildForest, viewAgentTree } from "./tree";
import type { TreeNode } from "./wire";

const node = (
  id: string,
  parent: string | null,
  depth: number,
  over: Partial<TreeNode> = {},
): TreeNode => ({
  threadId: id as ThreadId,
  taskId: null,
  parentThreadId: parent as ThreadId | null,
  depth,
  kind: depth === 0 ? "root" : "subagent",
  title: id,
  link: `/env/${id}`,
  status: "working",
  providerInstanceId: "codex",
  model: null,
  effort: null,
  tokens: { total: 0, unknown: true },
  role: null,
  failedOver: false,
  todo: null,
  flags: [],
  activeBackground: 0,
  pendingQuestion: false,
  pendingRequestKind: null,
  openQuestion: null,
  questionsToAnswer: 0,
  startedAt: `2026-01-01T00:00:0${depth}.000Z`,
  endedAt: null,
  ...over,
});

const layoutOf = (nodes: ReadonlyArray<TreeNode>, collapsed: ReadonlySet<string> = new Set()) =>
  layoutAgentTree(
    viewAgentTree(buildForest(nodes), "root", { filter: "all", query: "", expanded: new Set() })
      .root,
    collapsed,
  );

const TREE = [
  node("root", null, 0),
  node("a", "root", 1, { startedAt: "2026-01-01T00:00:01.000Z" }),
  node("b", "root", 1, { startedAt: "2026-01-01T00:00:02.000Z" }),
  node("a1", "a", 2, { startedAt: "2026-01-01T00:00:03.000Z" }),
  node("a2", "a", 2, { startedAt: "2026-01-01T00:00:04.000Z" }),
];

const at = (layout: ReturnType<typeof layoutOf>, key: string) =>
  layout.nodes.find((placed) => placed.key === key)!;

describe("layoutAgentTree", () => {
  it("returns an empty layout without a root", () => {
    expect(layoutAgentTree(null, new Set())).toEqual({ width: 0, height: 0, nodes: [], edges: [] });
  });

  it("places each depth in its own column, left to right", () => {
    const layout = layoutOf(TREE);
    const xs = (key: string) => at(layout, key).x;
    expect(xs("a")).toBe(xs("b"));
    expect(xs("a1")).toBe(xs("a2"));
    expect(xs("a")).toBeGreaterThan(xs("root") + AGENT_NODE_WIDTH);
    expect(xs("a1")).toBeGreaterThan(xs("a") + AGENT_NODE_WIDTH);
    expect(layout.width).toBeGreaterThanOrEqual(xs("a1") + AGENT_NODE_WIDTH);
  });

  it("centres every parent on its children and keeps siblings apart", () => {
    const layout = layoutOf(TREE);
    const centre = (key: string) => at(layout, key).y + at(layout, key).height / 2;
    expect(centre("a")).toBeCloseTo((centre("a1") + centre("a2")) / 2);
    expect(centre("root")).toBeCloseTo((centre("a") + centre("b")) / 2);
    expect(at(layout, "a2").y - at(layout, "a1").y).toBeGreaterThanOrEqual(AGENT_NODE_HEIGHT);
    expect(at(layout, "b").y - at(layout, "a").y).toBeGreaterThan(0);
    for (const placed of layout.nodes) {
      expect(placed.y).toBeGreaterThanOrEqual(0);
      expect(placed.y + placed.height).toBeLessThanOrEqual(layout.height);
    }
  });

  it("draws one bezier edge per parent-child pair from the right edge to the left edge", () => {
    const layout = layoutOf(TREE);
    expect(layout.edges.map((edge) => edge.id).toSorted()).toEqual([
      "a->a1",
      "a->a2",
      "root->a",
      "root->b",
    ]);
    const edge = layout.edges.find((candidate) => candidate.id === "root->a")!;
    const root = at(layout, "root");
    const child = at(layout, "a");
    expect(edge.path.startsWith(`M ${root.x + root.width} ${root.y + root.height / 2} C`)).toBe(
      true,
    );
    expect(edge.path.endsWith(`${child.x} ${child.y + child.height / 2}`)).toBe(true);
  });

  it("drops the children of a collapsed node and their edges", () => {
    const layout = layoutOf(TREE, new Set(["a"]));
    expect(layout.nodes.map((placed) => placed.key).toSorted()).toEqual(["a", "b", "root"]);
    expect(at(layout, "a").collapsed).toBe(true);
    expect(layout.edges.map((edge) => edge.id).toSorted()).toEqual(["root->a", "root->b"]);
  });

  it("lays a script group between its parent and its workers", () => {
    const worker = (id: string) =>
      node(id, "a", 2, { kind: "script_worker", scriptRunId: "run-1" });
    const layout = layoutOf([
      node("root", null, 0),
      node("a", "root", 1),
      worker("w1"),
      worker("w2"),
    ]);
    const group = at(layout, "a:run-1");
    expect(group.height).toBe(SCRIPT_NODE_HEIGHT);
    expect(group.view.kind).toBe("script");
    expect(layout.edges.map((edge) => edge.id).toSorted()).toEqual([
      "a->a:run-1",
      "a:run-1->w1",
      "a:run-1->w2",
      "root->a",
    ]);
  });

  it("lays out just the root when it has no visible children", () => {
    const layout = layoutOf([node("root", null, 0)]);
    expect(layout.nodes).toHaveLength(1);
    expect(layout.edges).toEqual([]);
    expect(layout.height).toBeGreaterThanOrEqual(AGENT_NODE_HEIGHT);
  });
});
