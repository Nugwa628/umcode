import { NODE_HEIGHT, NODE_WIDTH } from "../workflows/flow";
import {
  findExclusiveHolder,
  PLAN_LIMITS,
  type PlanNodeId,
  type PlanNodeKind,
  type PlanNodeStatus,
  type PlanNodeView,
  type PlanView,
} from "./planWire";

export const PLAN_NODE_WIDTH = NODE_WIDTH;
export const PLAN_NODE_HEIGHT = NODE_HEIGHT;
export const PLAN_DAG_HORIZONTAL_MIN_WIDTH = 480;

export interface PlanNodeTone {
  readonly card: string;
  readonly accent: string;
  readonly pill: string;
  readonly pillText: string;
}

const TONE_SUCCESS: PlanNodeTone = {
  card: "fill-success/10 stroke-success/50",
  accent: "fill-success",
  pill: "fill-success/15",
  pillText: "fill-success-foreground",
};
const TONE_RUNNING: PlanNodeTone = {
  card: "fill-orange-500/10 stroke-orange-500/50",
  accent: "fill-orange-500",
  pill: "fill-orange-500/15",
  pillText: "fill-orange-700 dark:fill-orange-400",
};
const TONE_ERROR: PlanNodeTone = {
  card: "fill-destructive/10 stroke-destructive/50",
  accent: "fill-destructive",
  pill: "fill-destructive/15",
  pillText: "fill-destructive-foreground",
};
const TONE_WARNING: PlanNodeTone = {
  card: "fill-warning/10 stroke-warning/50",
  accent: "fill-warning",
  pill: "fill-warning/15",
  pillText: "fill-warning-foreground",
};
const TONE_READY: PlanNodeTone = {
  card: "fill-primary/10 stroke-primary/50",
  accent: "fill-primary",
  pill: "fill-primary/15",
  pillText: "fill-primary",
};
const TONE_IDLE: PlanNodeTone = {
  card: "fill-muted/50 stroke-border",
  accent: "fill-muted-foreground/50",
  pill: "fill-muted",
  pillText: "fill-muted-foreground",
};

/** Status tones for DAG cards; `ready` lifts a runnable pending node above waiting ones. */
export function planNodeTone(
  status: PlanNodeStatus,
  kind: PlanNodeKind,
  ready = false,
): PlanNodeTone {
  if (kind === "decision" && status === "pending") return TONE_WARNING;
  switch (status) {
    case "done":
      return TONE_SUCCESS;
    case "running":
      return TONE_RUNNING;
    case "failed":
      return TONE_ERROR;
    case "blocked":
      return TONE_WARNING;
    case "pending":
      return ready ? TONE_READY : TONE_IDLE;
  }
}

/** Pending, non-decision nodes whose direct and decision-transitive prerequisites are done, whose review slot and exclusive resource are free and that have launches left. */
export function readyPlanNodeIds(plan: PlanView): ReadonlySet<PlanNodeId> {
  const nodeById = new Map<PlanNodeId, PlanNodeView>();
  const depsById = new Map<PlanNodeId, Array<PlanNodeId>>();
  for (const node of plan.nodes) nodeById.set(node.nodeId, node);
  for (const edge of plan.edges) {
    if (!nodeById.has(edge.dependsOn)) continue;
    const list = depsById.get(edge.nodeId);
    if (list === undefined) depsById.set(edge.nodeId, [edge.dependsOn]);
    else list.push(edge.dependsOn);
  }
  const hasIncompletePrereq = (startId: PlanNodeId): boolean => {
    const visited = new Set<PlanNodeId>([startId]);
    const stack = [...(depsById.get(startId) ?? [])];
    while (stack.length > 0) {
      const depId = stack.pop()!;
      if (visited.has(depId)) continue;
      visited.add(depId);
      const dep = nodeById.get(depId);
      if (dep === undefined) continue;
      if (dep.status !== "done") return true;
      if (dep.kind === "decision") {
        for (const nextDep of depsById.get(depId) ?? []) {
          if (!visited.has(nextDep)) stack.push(nextDep);
        }
      }
    }
    return false;
  };
  const ready = new Set<PlanNodeId>();
  for (const node of plan.nodes) {
    if (node.status !== "pending" || node.kind === "decision") continue;
    if (hasIncompletePrereq(node.nodeId)) continue;
    if (node.launchCount >= PLAN_LIMITS.maxLaunchesPerNode) continue;
    if (findExclusiveHolder(plan.nodes, node) !== null) continue;
    ready.add(node.nodeId);
  }
  return ready;
}

export type PlanCompletion = "verified" | "adopted" | "done";

/** Completion badge for done nodes; null on old servers that send no `doneVia`. */
export function planCompletion(node: PlanNodeView): PlanCompletion | null {
  if (node.status !== "done") return null;
  switch (node.doneVia ?? null) {
    case "verify":
      return "verified";
    case "direct":
      return node.ownedFiles.length > 0 ? "adopted" : "done";
    case "report":
      return "done";
    default:
      return null;
  }
}

export function planStatusLabel(node: PlanNodeView, ready: boolean): string {
  if (node.status === "pending" && ready) return "ready";
  return planCompletion(node) ?? node.status;
}

export interface PlanCardChip {
  readonly key: "findings" | "slot" | "resource" | "files";
  readonly text: string;
  readonly width: number;
}

const CARD_CONTENT_WIDTH = PLAN_NODE_WIDTH - 12 - 8;
export const PLAN_CARD_CHIP_GAP = 4;
const CHIP_GAP = PLAN_CARD_CHIP_GAP;
const CHAR_WIDTH = 5.6;
const CHIP_PAD = 10;
export const PLAN_CARD_PILL_HEIGHT = 16;

export const planChipWidth = (text: string) => Math.ceil(text.length * CHAR_WIDTH + CHIP_PAD);

/** Chips that fit on the card's bottom row after the status pill, highest priority first. */
export function planCardChips(
  node: PlanNodeView,
  statusLabel: string,
  openFindings: number,
): ReadonlyArray<PlanCardChip> {
  const candidates: Array<Omit<PlanCardChip, "width">> = [];
  if (openFindings > 0) candidates.push({ key: "findings", text: `${openFindings} open` });
  if (node.reviewSlot !== undefined && node.reviewSlot !== null) {
    const slot = node.reviewSlot.length > 10 ? `${node.reviewSlot.slice(0, 9)}…` : node.reviewSlot;
    candidates.push({ key: "slot", text: `slot ${slot}` });
  }
  if (node.exclusiveResource) {
    const resource =
      node.exclusiveResource.length > 10
        ? `${node.exclusiveResource.slice(0, 9)}…`
        : node.exclusiveResource;
    candidates.push({ key: "resource", text: `res ${resource}` });
  }
  if (node.ownedFiles.length > 0)
    candidates.push({ key: "files", text: `${node.ownedFiles.length}f` });

  let used = planChipWidth(statusLabel);
  const chips: Array<PlanCardChip> = [];
  for (const candidate of candidates) {
    const width = planChipWidth(candidate.text);
    if (used + CHIP_GAP + width > CARD_CONTENT_WIDTH) continue;
    used += CHIP_GAP + width;
    chips.push({ ...candidate, width });
  }
  return chips;
}

const RANK_GAP = 56;
const CROSS_GAP = 20;
const PAD = 16;
const BACK_EDGE_BASE = 28;
const BACK_EDGE_STEP = 14;
const BACK_EDGE_MARGIN = 12;
const SKIP_EDGE_CLEARANCE = 16;

export type PlanDagOrientation = "horizontal" | "vertical";

export interface PositionedPlanNode {
  readonly nodeId: PlanNodeId;
  readonly node: PlanNodeView;
  readonly rank: number;
  readonly order: number;
  readonly x: number;
  readonly y: number;
  readonly width: number;
  readonly height: number;
}

export interface PositionedPlanEdge {
  readonly id: string;
  readonly from: PlanNodeId;
  readonly to: PlanNodeId;
  readonly path: string;
  readonly isBackEdge: boolean;
}

export interface PlanDagLayout {
  readonly orientation: PlanDagOrientation;
  readonly width: number;
  readonly height: number;
  readonly nodes: ReadonlyArray<PositionedPlanNode>;
  readonly edges: ReadonlyArray<PositionedPlanEdge>;
  readonly hasCycles: boolean;
}

export interface PlanTreeNode {
  readonly key: string;
  readonly nodeId: PlanNodeId;
  readonly node: PlanNodeView;
  readonly depth: number;
  readonly parentId: PlanNodeId | null;
  readonly isRef: boolean;
  readonly isCycleRef: boolean;
  readonly isCycleRoot: boolean;
  readonly alsoDependsOn: ReadonlyArray<PlanNodeId>;
  readonly children: ReadonlyArray<PlanTreeNode>;
}

export interface PlanTree {
  readonly roots: ReadonlyArray<PlanTreeNode>;
  readonly hasCycles: boolean;
  readonly nodeCount: number;
}

export interface PlanTreeRow {
  readonly key: string;
  readonly nodeId: PlanNodeId;
  readonly node: PlanNodeView;
  readonly depth: number;
  readonly parentId: PlanNodeId | null;
  readonly isRef: boolean;
  readonly isCycleRef: boolean;
  readonly isCycleRoot: boolean;
  readonly alsoDependsOn: ReadonlyArray<PlanNodeId>;
  readonly hasChildren: boolean;
  readonly isCollapsed: boolean;
  readonly childCount: number;
}

interface NormalizedEdge {
  readonly from: PlanNodeId;
  readonly to: PlanNodeId;
  readonly key: string;
}

interface AnalyzedGraph {
  readonly sortedNodes: ReadonlyArray<PlanNodeView>;
  readonly nodeById: ReadonlyMap<PlanNodeId, PlanNodeView>;
  readonly edges: ReadonlyArray<NormalizedEdge>;
  readonly outEdges: ReadonlyMap<PlanNodeId, ReadonlyArray<PlanNodeId>>;
  readonly inEdges: ReadonlyMap<PlanNodeId, ReadonlyArray<PlanNodeId>>;
  readonly backEdgeKeys: ReadonlySet<string>;
  readonly cycleComponentOf: ReadonlyMap<PlanNodeId, number>;
  readonly hasCycles: boolean;
}

const compareIds = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0);

const compareNodes = (a: PlanNodeView, b: PlanNodeView): number =>
  a.sortKey - b.sortKey || compareIds(a.nodeId, b.nodeId);

const edgeKey = (from: PlanNodeId, to: PlanNodeId): string => `${from}\0${to}`;

function computeCycleComponentMap(
  sortedNodes: ReadonlyArray<PlanNodeView>,
  outEdges: ReadonlyMap<PlanNodeId, ReadonlyArray<PlanNodeId>>,
): ReadonlyMap<PlanNodeId, number> {
  let nextIndex = 0;
  let nextComponent = 0;
  const index = new Map<PlanNodeId, number>();
  const lowlink = new Map<PlanNodeId, number>();
  const onStack = new Set<PlanNodeId>();
  const stack: Array<PlanNodeId> = [];
  const componentOf = new Map<PlanNodeId, number>();

  const strongConnect = (v: PlanNodeId) => {
    const idx = nextIndex++;
    index.set(v, idx);
    lowlink.set(v, idx);
    stack.push(v);
    onStack.add(v);

    for (const w of outEdges.get(v) ?? []) {
      const wIdx = index.get(w);
      if (wIdx === undefined) {
        strongConnect(w);
        lowlink.set(v, Math.min(lowlink.get(v) ?? idx, lowlink.get(w) ?? idx));
      } else if (onStack.has(w)) {
        lowlink.set(v, Math.min(lowlink.get(v) ?? idx, wIdx));
      }
    }

    if (lowlink.get(v) === idx) {
      const compId = nextComponent++;
      const members: Array<PlanNodeId> = [];
      while (stack.length > 0) {
        const w = stack.pop();
        if (w === undefined) break;
        onStack.delete(w);
        members.push(w);
        if (w === v) break;
      }
      if (members.length > 1) {
        for (const member of members) componentOf.set(member, compId);
      }
    }
  };

  for (const node of sortedNodes) {
    if (!index.has(node.nodeId)) strongConnect(node.nodeId);
  }
  return componentOf;
}

function analyzePlanGraph(plan: PlanView): AnalyzedGraph {
  const nodeById = new Map<PlanNodeId, PlanNodeView>();
  for (const node of plan.nodes) nodeById.set(node.nodeId, node);
  const sortedNodes = [...nodeById.values()].toSorted(compareNodes);

  const rankOf = new Map<PlanNodeId, number>();
  sortedNodes.forEach((node, idx) => rankOf.set(node.nodeId, idx));
  const byNodeOrder = (a: PlanNodeId, b: PlanNodeId) => (rankOf.get(a) ?? 0) - (rankOf.get(b) ?? 0);

  const seenEdges = new Set<string>();
  const edges: Array<NormalizedEdge> = [];
  const outMap = new Map<PlanNodeId, Array<PlanNodeId>>();
  const inMap = new Map<PlanNodeId, Array<PlanNodeId>>();

  for (const raw of plan.edges) {
    if (!nodeById.has(raw.dependsOn) || !nodeById.has(raw.nodeId)) continue;
    const key = edgeKey(raw.dependsOn, raw.nodeId);
    if (seenEdges.has(key)) continue;
    seenEdges.add(key);
    edges.push({ from: raw.dependsOn, to: raw.nodeId, key });

    const outs = outMap.get(raw.dependsOn);
    if (outs === undefined) outMap.set(raw.dependsOn, [raw.nodeId]);
    else outs.push(raw.nodeId);

    const ins = inMap.get(raw.nodeId);
    if (ins === undefined) inMap.set(raw.nodeId, [raw.dependsOn]);
    else ins.push(raw.dependsOn);
  }

  for (const list of outMap.values()) list.sort(byNodeOrder);
  for (const list of inMap.values()) list.sort(byNodeOrder);
  edges.sort((a, b) => byNodeOrder(a.from, b.from) || byNodeOrder(a.to, b.to));

  const startOrder = [
    ...sortedNodes.filter((node) => (inMap.get(node.nodeId)?.length ?? 0) === 0),
    ...sortedNodes.filter((node) => (inMap.get(node.nodeId)?.length ?? 0) > 0),
  ];

  // DFS from in-degree-0 roots first breaks cycles into a minimal deterministic feedback arc set.
  const backEdgeKeys = new Set<string>();
  const color = new Map<PlanNodeId, 0 | 1 | 2>();
  for (const start of startOrder) {
    if ((color.get(start.nodeId) ?? 0) !== 0) continue;
    const stack: Array<{ readonly id: PlanNodeId; nextIdx: number }> = [
      { id: start.nodeId, nextIdx: 0 },
    ];
    color.set(start.nodeId, 1);
    while (stack.length > 0) {
      const top = stack[stack.length - 1];
      if (top === undefined) break;
      const outs = outMap.get(top.id) ?? [];
      if (top.nextIdx >= outs.length) {
        color.set(top.id, 2);
        stack.pop();
        continue;
      }
      const nextId = outs[top.nextIdx];
      top.nextIdx += 1;
      if (nextId === undefined) continue;
      const nextColor = color.get(nextId) ?? 0;
      if (nextColor === 1) {
        backEdgeKeys.add(edgeKey(top.id, nextId));
      } else if (nextColor === 0) {
        color.set(nextId, 1);
        stack.push({ id: nextId, nextIdx: 0 });
      }
    }
  }

  const cycleComponentOf = computeCycleComponentMap(sortedNodes, outMap);

  return {
    sortedNodes,
    nodeById,
    edges,
    outEdges: outMap,
    inEdges: inMap,
    backEdgeKeys,
    cycleComponentOf,
    hasCycles: backEdgeKeys.size > 0,
  };
}

export function layoutPlanDag(
  plan: PlanView,
  orientation: PlanDagOrientation = "horizontal",
): PlanDagLayout {
  const graph = analyzePlanGraph(plan);
  if (graph.sortedNodes.length === 0) {
    return {
      orientation,
      width: 0,
      height: 0,
      nodes: [],
      edges: [],
      hasCycles: false,
    };
  }

  const dagOutEdges = new Map<PlanNodeId, Array<PlanNodeId>>();
  const dagInEdges = new Map<PlanNodeId, Array<PlanNodeId>>();
  const inDegree = new Map<PlanNodeId, number>();
  for (const node of graph.sortedNodes) inDegree.set(node.nodeId, 0);

  const backEdges: Array<NormalizedEdge> = [];
  for (const edge of graph.edges) {
    if (graph.backEdgeKeys.has(edge.key)) {
      backEdges.push(edge);
      continue;
    }
    const outs = dagOutEdges.get(edge.from);
    if (outs === undefined) dagOutEdges.set(edge.from, [edge.to]);
    else outs.push(edge.to);

    const ins = dagInEdges.get(edge.to);
    if (ins === undefined) dagInEdges.set(edge.to, [edge.from]);
    else ins.push(edge.from);

    inDegree.set(edge.to, (inDegree.get(edge.to) ?? 0) + 1);
  }

  const rank = new Map<PlanNodeId, number>();
  for (const node of graph.sortedNodes) rank.set(node.nodeId, 0);

  const queue: Array<PlanNodeView> = graph.sortedNodes.filter(
    (node) => (inDegree.get(node.nodeId) ?? 0) === 0,
  );
  let head = 0;
  while (head < queue.length) {
    const current = queue[head];
    head += 1;
    if (current === undefined) break;
    const currentRank = rank.get(current.nodeId) ?? 0;
    for (const nextId of dagOutEdges.get(current.nodeId) ?? []) {
      const prevRank = rank.get(nextId) ?? 0;
      if (currentRank + 1 > prevRank) rank.set(nextId, currentRank + 1);
      const remaining = (inDegree.get(nextId) ?? 0) - 1;
      inDegree.set(nextId, remaining);
      if (remaining === 0) {
        const nextNode = graph.nodeById.get(nextId);
        if (nextNode !== undefined) queue.push(nextNode);
      }
    }
  }

  const maxRank = Math.max(0, ...graph.sortedNodes.map((node) => rank.get(node.nodeId) ?? 0));
  const layers: Array<Array<PlanNodeView>> = Array.from({ length: maxRank + 1 }, () => []);
  for (const node of graph.sortedNodes) {
    layers[rank.get(node.nodeId) ?? 0]?.push(node);
  }

  const orderInLayer = new Map<PlanNodeId, number>();
  for (const [layerIdx, layer] of layers.entries()) {
    if (layerIdx > 0) {
      const barycenter = new Map<PlanNodeId, number>();
      for (const node of layer) {
        const preds = dagInEdges.get(node.nodeId) ?? [];
        if (preds.length === 0) {
          barycenter.set(node.nodeId, Number.POSITIVE_INFINITY);
        } else {
          let sum = 0;
          for (const pred of preds) sum += orderInLayer.get(pred) ?? 0;
          barycenter.set(node.nodeId, sum / preds.length);
        }
      }
      layer.sort((a, b) => {
        const ba = barycenter.get(a.nodeId) ?? Number.POSITIVE_INFINITY;
        const bb = barycenter.get(b.nodeId) ?? Number.POSITIVE_INFINITY;
        return ba - bb || compareNodes(a, b);
      });
    }
    layer.forEach((node, idx) => orderInLayer.set(node.nodeId, idx));
  }

  const vertical = orientation === "vertical";
  const primarySize = vertical ? PLAN_NODE_HEIGHT : PLAN_NODE_WIDTH;
  const crossSize = vertical ? PLAN_NODE_WIDTH : PLAN_NODE_HEIGHT;
  const layerSpan = (count: number) =>
    count === 0 ? 0 : count * crossSize + (count - 1) * CROSS_GAP;
  const maxCrossSpan = Math.max(0, ...layers.map((layer) => layerSpan(layer.length)));
  const primarySpan = (maxRank + 1) * primarySize + maxRank * RANK_GAP;

  const backEdgeLane = new Map<string, number>();
  backEdges.forEach((edge, idx) => backEdgeLane.set(edge.key, idx));
  const maxBackDepth =
    backEdges.length === 0 ? 0 : BACK_EDGE_BASE + BACK_EDGE_STEP * (backEdges.length - 1);
  const backEdgeRoom = maxBackDepth > 0 ? maxBackDepth + BACK_EDGE_MARGIN : 0;

  const positionedNodes: Array<PositionedPlanNode> = [];
  const placedById = new Map<PlanNodeId, PositionedPlanNode>();

  for (const [r, layer] of layers.entries()) {
    const span = layerSpan(layer.length);
    const crossStart = (vertical ? PAD : PAD + backEdgeRoom) + (maxCrossSpan - span) / 2;
    const primaryOffset = PAD + r * (primarySize + RANK_GAP);
    for (const [idx, node] of layer.entries()) {
      const crossOffset = Math.round(crossStart + idx * (crossSize + CROSS_GAP));
      const placed: PositionedPlanNode = {
        nodeId: node.nodeId,
        node,
        rank: r,
        order: idx,
        x: vertical ? crossOffset : primaryOffset,
        y: vertical ? primaryOffset : crossOffset,
        width: PLAN_NODE_WIDTH,
        height: PLAN_NODE_HEIGHT,
      };
      positionedNodes.push(placed);
      placedById.set(node.nodeId, placed);
    }
  }

  let width = PAD * 2 + (vertical ? maxCrossSpan + backEdgeRoom : primarySpan);
  let height = PAD * 2 + (vertical ? primarySpan : maxCrossSpan + backEdgeRoom);

  const positionedEdges: Array<PositionedPlanEdge> = [];
  for (const edge of graph.edges) {
    const from = placedById.get(edge.from);
    const to = placedById.get(edge.to);
    if (from === undefined || to === undefined) continue;
    const isBackEdge = graph.backEdgeKeys.has(edge.key);
    const id = isBackEdge ? `${edge.from}<${edge.to}` : `${edge.from}>${edge.to}`;

    if (isBackEdge) {
      const lane = backEdgeLane.get(edge.key) ?? 0;
      const depth = BACK_EDGE_BASE + BACK_EDGE_STEP * lane;
      const isSelf = edge.from === edge.to;
      if (vertical) {
        const x1 = from.x + PLAN_NODE_WIDTH;
        const y1 = isSelf ? from.y + PLAN_NODE_HEIGHT * 0.7 : from.y + PLAN_NODE_HEIGHT / 2;
        const x2 = to.x + PLAN_NODE_WIDTH;
        const y2 = isSelf ? to.y + PLAN_NODE_HEIGHT * 0.3 : to.y + PLAN_NODE_HEIGHT / 2;
        const archX = PAD + maxCrossSpan + depth;
        const path = `M ${x1} ${y1} C ${archX} ${y1} ${archX} ${y2} ${x2} ${y2}`;
        positionedEdges.push({ id, from: edge.from, to: edge.to, path, isBackEdge: true });
      } else {
        const x1 = isSelf ? from.x + PLAN_NODE_WIDTH * 0.7 : from.x + PLAN_NODE_WIDTH / 2;
        const y1 = from.y;
        const x2 = isSelf ? to.x + PLAN_NODE_WIDTH * 0.3 : to.x + PLAN_NODE_WIDTH / 2;
        const y2 = to.y;
        const archY = PAD + backEdgeRoom - depth;
        const path = `M ${x1} ${y1} C ${x1} ${archY} ${x2} ${archY} ${x2} ${y2}`;
        positionedEdges.push({ id, from: edge.from, to: edge.to, path, isBackEdge: true });
      }
      continue;
    }

    if (vertical) {
      const x1 = from.x + PLAN_NODE_WIDTH / 2;
      const y1 = from.y + PLAN_NODE_HEIGHT;
      const x2 = to.x + PLAN_NODE_WIDTH / 2;
      const y2 = to.y;
      const span = to.rank - from.rank;
      let blockingRight = -1;
      if (span > 1) {
        const minX = Math.min(x1, x2);
        const maxX = Math.max(x1, x2);
        for (let r = from.rank + 1; r < to.rank; r += 1) {
          for (const candidate of layers[r] ?? []) {
            const placed = placedById.get(candidate.nodeId);
            if (placed && placed.x <= maxX && placed.x + PLAN_NODE_WIDTH >= minX) {
              blockingRight = Math.max(blockingRight, placed.x + PLAN_NODE_WIDTH);
            }
          }
        }
      }
      if (blockingRight >= 0) {
        const cx = blockingRight + SKIP_EDGE_CLEARANCE;
        width = Math.max(width, cx + PAD);
        const path = `M ${x1} ${y1} C ${cx} ${y1} ${cx} ${y2} ${x2} ${y2}`;
        positionedEdges.push({ id, from: edge.from, to: edge.to, path, isBackEdge: false });
      } else {
        const dy = Math.max(24, (y2 - y1) / 2);
        const path = `M ${x1} ${y1} C ${x1} ${y1 + dy} ${x2} ${y2 - dy} ${x2} ${y2}`;
        positionedEdges.push({ id, from: edge.from, to: edge.to, path, isBackEdge: false });
      }
    } else {
      const x1 = from.x + PLAN_NODE_WIDTH;
      const y1 = from.y + PLAN_NODE_HEIGHT / 2;
      const x2 = to.x;
      const y2 = to.y + PLAN_NODE_HEIGHT / 2;
      const span = to.rank - from.rank;
      let blockingBottom = -1;
      if (span > 1) {
        const minY = Math.min(y1, y2);
        const maxY = Math.max(y1, y2);
        for (let r = from.rank + 1; r < to.rank; r += 1) {
          for (const candidate of layers[r] ?? []) {
            const placed = placedById.get(candidate.nodeId);
            if (placed && placed.y <= maxY && placed.y + PLAN_NODE_HEIGHT >= minY) {
              blockingBottom = Math.max(blockingBottom, placed.y + PLAN_NODE_HEIGHT);
            }
          }
        }
      }
      if (blockingBottom >= 0) {
        const cy = blockingBottom + SKIP_EDGE_CLEARANCE;
        height = Math.max(height, cy + PAD);
        const path = `M ${x1} ${y1} C ${x1} ${cy} ${x2} ${cy} ${x2} ${y2}`;
        positionedEdges.push({ id, from: edge.from, to: edge.to, path, isBackEdge: false });
      } else {
        const dx = Math.max(24, (x2 - x1) / 2);
        const path = `M ${x1} ${y1} C ${x1 + dx} ${y1} ${x2 - dx} ${y2} ${x2} ${y2}`;
        positionedEdges.push({ id, from: edge.from, to: edge.to, path, isBackEdge: false });
      }
    }
  }

  return {
    orientation,
    width,
    height,
    nodes: positionedNodes,
    edges: positionedEdges,
    hasCycles: graph.hasCycles,
  };
}

export function buildPlanTree(plan: PlanView): PlanTree {
  const graph = analyzePlanGraph(plan);
  if (graph.sortedNodes.length === 0) {
    return { roots: [], hasCycles: false, nodeCount: 0 };
  }

  const primaryParent = new Map<PlanNodeId, PlanNodeId | null>();
  for (const node of graph.sortedNodes) {
    const forwardPrereqs = (graph.inEdges.get(node.nodeId) ?? []).filter(
      (pred) => !graph.backEdgeKeys.has(edgeKey(pred, node.nodeId)),
    );
    primaryParent.set(node.nodeId, forwardPrereqs[0] ?? null);
  }

  const isEdgeCyclic = (from: PlanNodeId, to: PlanNodeId): boolean => {
    if (from === to) return true;
    const fromComp = graph.cycleComponentOf.get(from);
    return fromComp !== undefined && fromComp === graph.cycleComponentOf.get(to);
  };

  const buildNode = (
    node: PlanNodeView,
    depth: number,
    parentId: PlanNodeId | null,
    ancestors: ReadonlySet<PlanNodeId>,
  ): PlanTreeNode => {
    const nextAncestors = new Set(ancestors);
    nextAncestors.add(node.nodeId);

    const primaryChildren: Array<PlanTreeNode> = [];
    const refChildren: Array<PlanTreeNode> = [];
    const cycleRefChildren: Array<PlanTreeNode> = [];

    for (const childId of graph.outEdges.get(node.nodeId) ?? []) {
      const child = graph.nodeById.get(childId);
      if (child === undefined) continue;
      if (primaryParent.get(childId) === node.nodeId && !nextAncestors.has(childId)) {
        primaryChildren.push(buildNode(child, depth + 1, node.nodeId, nextAncestors));
      } else {
        const isCycleRef = nextAncestors.has(childId) || isEdgeCyclic(node.nodeId, childId);
        const refEntry: PlanTreeNode = {
          key: `${node.nodeId}->${childId}`,
          nodeId: childId,
          node: child,
          depth: depth + 1,
          parentId: node.nodeId,
          isRef: true,
          isCycleRef,
          isCycleRoot: false,
          alsoDependsOn: [],
          children: [],
        };
        if (isCycleRef) cycleRefChildren.push(refEntry);
        else refChildren.push(refEntry);
      }
    }

    const allPrereqs = graph.inEdges.get(node.nodeId) ?? [];
    const alsoDependsOn =
      parentId === null ? [...allPrereqs] : allPrereqs.filter((pred) => pred !== parentId);

    return {
      key: node.nodeId,
      nodeId: node.nodeId,
      node,
      depth,
      parentId,
      isRef: false,
      isCycleRef: false,
      isCycleRoot: parentId === null && allPrereqs.length > 0,
      alsoDependsOn,
      children: [...primaryChildren, ...refChildren, ...cycleRefChildren],
    };
  };

  const rootNodes = graph.sortedNodes.filter((node) => primaryParent.get(node.nodeId) === null);
  const roots = rootNodes.map((node) => buildNode(node, 0, null, new Set()));

  return {
    roots,
    hasCycles: graph.hasCycles,
    nodeCount: graph.sortedNodes.length,
  };
}

export function visibleTreeRows(
  tree: PlanTree | ReadonlyArray<PlanTreeNode>,
  collapsedIds: ReadonlySet<string>,
): ReadonlyArray<PlanTreeRow> {
  const roots = "roots" in tree ? tree.roots : tree;
  const rows: Array<PlanTreeRow> = [];

  const visit = (entries: ReadonlyArray<PlanTreeNode>) => {
    for (const entry of entries) {
      const hasChildren = entry.children.length > 0;
      const isCollapsed =
        hasChildren && (collapsedIds.has(entry.nodeId) || collapsedIds.has(entry.key));
      rows.push({
        key: entry.key,
        nodeId: entry.nodeId,
        node: entry.node,
        depth: entry.depth,
        parentId: entry.parentId,
        isRef: entry.isRef,
        isCycleRef: entry.isCycleRef,
        isCycleRoot: entry.isCycleRoot,
        alsoDependsOn: entry.alsoDependsOn,
        hasChildren,
        isCollapsed,
        childCount: entry.children.length,
      });
      if (hasChildren && !isCollapsed) visit(entry.children);
    }
  };

  visit(roots);
  return rows;
}
