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
const TONE_QUESTION: PlanNodeTone = {
  card: "fill-purple-500/12 stroke-purple-500/70",
  accent: "fill-purple-500",
  pill: "fill-purple-500/18",
  pillText: "fill-purple-700 dark:fill-purple-300",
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
  if (kind === "decision" && status === "pending") return TONE_QUESTION;
  if (kind === "milestone") return TONE_SUCCESS;
  if (kind === "hotfix" && (status === "pending" || status === "running")) return TONE_WARNING;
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

const REVIEW_EXEMPT_KINDS: ReadonlySet<PlanNodeKind> = new Set([
  "review",
  "decision",
  "hotfix",
  "milestone",
]);

/** True when the node still awaits a delta review before it may launch. */
const isPlanNodeAwaitingReview = (node: PlanNodeView): boolean =>
  node.reviewPending === true && !REVIEW_EXEMPT_KINDS.has(node.kind);

/** True when some unfinished work node is covered by the current approval. */
export const hasApprovedActivePlanWork = (plan: PlanView): boolean =>
  plan.nodes.some(
    (node) =>
      node.status !== "done" && !REVIEW_EXEMPT_KINDS.has(node.kind) && node.reviewPending !== true,
  );

/** Pending, non-decision nodes that are not awaiting delta review, whose direct and decision-transitive prerequisites are done, whose review slot and exclusive resource are free and that have launches left. */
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
    if (isPlanNodeAwaitingReview(node)) continue;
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
  readonly key: "findings" | "compacted" | "review" | "slot" | "resource" | "files";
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
  if (node.kind === "milestone" && node.compactedCount !== undefined) {
    candidates.push({ key: "compacted", text: `✓ ${node.compactedCount}` });
  }
  if (node.reviewPending === true && node.status !== "done") {
    candidates.push({ key: "review", text: "review" });
  }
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

/** Drops done nodes (keeping milestone anchors) and their edges; counts, review and findings stay whole-plan. */
export function hideDonePlanView(plan: PlanView): PlanView {
  const hidden = new Set<PlanNodeId>();
  for (const node of plan.nodes) {
    if (node.status === "done" && node.kind !== "milestone") hidden.add(node.nodeId);
  }
  if (hidden.size === 0) return plan;
  return {
    ...plan,
    nodes: plan.nodes.filter((node) => !hidden.has(node.nodeId)),
    edges: plan.edges.filter((edge) => !hidden.has(edge.nodeId) && !hidden.has(edge.dependsOn)),
  };
}

const RANK_GAP = 56;
const CROSS_GAP = 20;
const PAD = 16;
const BACK_EDGE_BASE = 28;
const BACK_EDGE_STEP = 14;
const BACK_EDGE_MARGIN = 12;
const DUMMY_CLEARANCE = 12;
const DUMMY_SPACING = 10;
const ORDER_SWEEPS = 8;
const TRANSPOSE_PASSES = 6;
const ALIGN_ROUNDS = 24;
const ALIGN_EPSILON = 0.05;
const FLATTEN_PASSES = 3;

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

interface LayerItem {
  readonly node: PlanNodeView | null;
  readonly rank: number;
  readonly ups: Array<LayerItem>;
  readonly downs: Array<LayerItem>;
  pos: number;
  center: number;
}

function longestPathRanks(
  sortedNodes: ReadonlyArray<PlanNodeView>,
  dagOut: ReadonlyMap<PlanNodeId, ReadonlyArray<PlanNodeId>>,
  dagIn: ReadonlyMap<PlanNodeId, ReadonlyArray<PlanNodeId>>,
): { readonly rank: Map<PlanNodeId, number>; readonly topo: ReadonlyArray<PlanNodeId> } {
  const rank = new Map<PlanNodeId, number>();
  const remaining = new Map<PlanNodeId, number>();
  const topo: Array<PlanNodeId> = [];
  for (const node of sortedNodes) {
    rank.set(node.nodeId, 0);
    const inDegree = dagIn.get(node.nodeId)?.length ?? 0;
    remaining.set(node.nodeId, inDegree);
    if (inDegree === 0) topo.push(node.nodeId);
  }
  for (let head = 0; head < topo.length; head += 1) {
    const id = topo[head]!;
    const next = (rank.get(id) ?? 0) + 1;
    for (const succ of dagOut.get(id) ?? []) {
      if (next > (rank.get(succ) ?? 0)) rank.set(succ, next);
      const left = (remaining.get(succ) ?? 0) - 1;
      remaining.set(succ, left);
      if (left === 0) topo.push(succ);
    }
  }
  return { rank, topo };
}

/** Shifts upstream groups right while that shortens total edge span, never past the last rank and never detaching a node from its only prerequisite. */
function tightenRanks(
  topo: ReadonlyArray<PlanNodeId>,
  dagOut: ReadonlyMap<PlanNodeId, ReadonlyArray<PlanNodeId>>,
  dagIn: ReadonlyMap<PlanNodeId, ReadonlyArray<PlanNodeId>>,
  rank: Map<PlanNodeId, number>,
): void {
  const maxRank = Math.max(0, ...rank.values());
  const promote = (start: PlanNodeId): boolean => {
    const moved = new Set<PlanNodeId>([start]);
    const stack = [start];
    while (stack.length > 0) {
      const id = stack.pop()!;
      const next = (rank.get(id) ?? 0) + 1;
      if (next > maxRank) return false;
      for (const succ of dagOut.get(id) ?? []) {
        if (rank.get(succ) === next && !moved.has(succ)) {
          moved.add(succ);
          stack.push(succ);
        }
      }
    }
    let spanDelta = 0;
    for (const id of moved) {
      const preds = dagIn.get(id) ?? [];
      for (const pred of preds) {
        if (moved.has(pred)) continue;
        if (preds.length === 1) return false;
        spanDelta += 1;
      }
      for (const succ of dagOut.get(id) ?? []) {
        if (!moved.has(succ)) spanDelta -= 1;
      }
    }
    if (spanDelta >= 0) return false;
    for (const id of moved) rank.set(id, (rank.get(id) ?? 0) + 1);
    return true;
  };

  const reverseTopo = topo.toReversed();
  for (let pass = 0; pass < topo.length; pass += 1) {
    let improved = false;
    for (const id of reverseTopo) {
      while (promote(id)) improved = true;
    }
    if (!improved) break;
  }
  const minRank = Math.min(...rank.values());
  if (minRank > 0) for (const [id, r] of rank) rank.set(id, r - minRank);
}

function countLayerCrossings(upper: ReadonlyArray<LayerItem>, lowerSize: number): number {
  const ends: Array<number> = [];
  for (const item of upper) {
    const downs = item.downs.map((down) => down.pos).toSorted((a, b) => a - b);
    for (const pos of downs) ends.push(pos);
  }
  const tree = new Array<number>(lowerSize + 1).fill(0);
  let crossings = 0;
  for (const [seen, pos] of ends.entries()) {
    let atOrBelow = 0;
    for (let i = pos + 1; i > 0; i -= i & -i) atOrBelow += tree[i] ?? 0;
    crossings += seen - atOrBelow;
    for (let i = pos + 1; i <= lowerSize; i += i & -i) tree[i] = (tree[i] ?? 0) + 1;
  }
  return crossings;
}

const countCrossings = (layers: ReadonlyArray<ReadonlyArray<LayerItem>>): number => {
  let total = 0;
  for (let r = 0; r + 1 < layers.length; r += 1) {
    total += countLayerCrossings(layers[r]!, layers[r + 1]!.length);
  }
  return total;
};

/** Barycenter reorder; items with no neighbor on the swept side join their siblings at the less cohesive end. */
function reorderLayer(layer: Array<LayerItem>, side: "ups" | "downs"): void {
  const other = side === "ups" ? "downs" : "ups";
  const sorted: Array<{ readonly item: LayerItem; readonly bary: number }> = [];
  const free: Array<LayerItem> = [];
  const sortedBefore = new Map<LayerItem, number>();
  for (const item of layer) {
    const neighbors = item[side];
    if (neighbors.length === 0) {
      sortedBefore.set(item, sorted.length);
      free.push(item);
      continue;
    }
    let sum = 0;
    for (const neighbor of neighbors) sum += neighbor.pos;
    sorted.push({ item, bary: sum / neighbors.length });
  }
  sorted.sort((a, b) => a.bary - b.bary || a.item.pos - b.item.pos);
  const sortedIndex = new Map(sorted.map((entry, idx) => [entry.item, idx] as const));
  const baryGap = (idx: number) =>
    idx <= 0 || idx >= sorted.length
      ? Number.POSITIVE_INFINITY
      : sorted[idx]!.bary - sorted[idx - 1]!.bary;

  const insertAt = new Map<LayerItem, number>();
  for (const item of free) {
    let first = Number.POSITIVE_INFINITY;
    let last = Number.NEGATIVE_INFINITY;
    for (const shared of item[other]) {
      for (const sibling of shared[side]) {
        const idx = sortedIndex.get(sibling);
        if (idx === undefined) continue;
        first = Math.min(first, idx);
        last = Math.max(last, idx);
      }
    }
    insertAt.set(
      item,
      first <= last
        ? baryGap(last + 1) > baryGap(first)
          ? last + 1
          : first
        : (sortedBefore.get(item) ?? 0),
    );
  }
  const freeInOrder = free.toSorted(
    (a, b) => (insertAt.get(a) ?? 0) - (insertAt.get(b) ?? 0) || a.pos - b.pos,
  );

  const reordered: Array<LayerItem> = [];
  let nextFree = 0;
  for (let idx = 0; idx <= sorted.length; idx += 1) {
    while (nextFree < freeInOrder.length && insertAt.get(freeInOrder[nextFree]!) === idx) {
      reordered.push(freeInOrder[nextFree++]!);
    }
    const entry = sorted[idx];
    if (entry !== undefined) reordered.push(entry.item);
  }
  for (const [idx, item] of reordered.entries()) {
    layer[idx] = item;
    item.pos = idx;
  }
}

const crossingsBetween = (
  left: ReadonlyArray<LayerItem>,
  right: ReadonlyArray<LayerItem>,
  leftBeforeRight: boolean,
): number => {
  let crossings = 0;
  for (const a of left) {
    for (const b of right) if (leftBeforeRight ? a.pos > b.pos : a.pos < b.pos) crossings += 1;
  }
  return crossings;
};

/** Swaps adjacent items whenever that strictly lowers crossings, which barycenter sweeps leave behind. */
function transposeLayers(layers: ReadonlyArray<Array<LayerItem>>): void {
  for (let pass = 0; pass < TRANSPOSE_PASSES; pass += 1) {
    let improved = false;
    for (const layer of layers) {
      for (let idx = 0; idx + 1 < layer.length; idx += 1) {
        const a = layer[idx]!;
        const b = layer[idx + 1]!;
        const kept =
          crossingsBetween(a.ups, b.ups, true) + crossingsBetween(a.downs, b.downs, true);
        const swapped =
          crossingsBetween(a.ups, b.ups, false) + crossingsBetween(a.downs, b.downs, false);
        if (swapped >= kept) continue;
        layer[idx] = b;
        layer[idx + 1] = a;
        b.pos = idx;
        a.pos = idx + 1;
        improved = true;
      }
    }
    if (!improved) break;
  }
}

function orderLayers(layers: Array<Array<LayerItem>>): void {
  const setPositions = () => {
    for (const layer of layers) for (const [idx, item] of layer.entries()) item.pos = idx;
  };
  setPositions();
  let best = layers.map((layer) => [...layer]);
  let bestCrossings = countCrossings(layers);
  for (let sweep = 0; sweep < ORDER_SWEEPS && bestCrossings > 0; sweep += 1) {
    if (sweep % 2 === 0) {
      for (let r = 1; r < layers.length; r += 1) reorderLayer(layers[r]!, "ups");
    } else {
      for (let r = layers.length - 2; r >= 0; r -= 1) reorderLayer(layers[r]!, "downs");
    }
    const crossings = countCrossings(layers);
    if (crossings < bestCrossings) {
      bestCrossings = crossings;
      best = layers.map((layer) => [...layer]);
    }
  }
  for (const [r, layer] of best.entries()) layers[r] = layer;
  setPositions();
  transposeLayers(layers);
}

/** Weighted isotonic regression (pool adjacent violators): the non-decreasing fit closest to `targets`. */
function poolAdjacentViolators(
  targets: ReadonlyArray<number>,
  weights: ReadonlyArray<number>,
): Array<number> {
  const blocks: Array<{ sum: number; weight: number; count: number }> = [];
  for (const [idx, target] of targets.entries()) {
    const weight = weights[idx] ?? 1;
    blocks.push({ sum: target * weight, weight, count: 1 });
    while (blocks.length > 1) {
      const last = blocks[blocks.length - 1]!;
      const prev = blocks[blocks.length - 2]!;
      if (prev.sum / prev.weight <= last.sum / last.weight) break;
      prev.sum += last.sum;
      prev.weight += last.weight;
      prev.count += last.count;
      blocks.pop();
    }
  }
  return blocks.flatMap((block) =>
    Array.from({ length: block.count }, () => block.sum / block.weight),
  );
}

const alignWeight = (a: LayerItem, b: LayerItem): number =>
  a.node === null && b.node === null ? 8 : 1;

/** Snaps each multi-dummy corridor into maximal flat runs inside the live slack its layer neighbors leave, so bypass wires run as rails instead of stair-stepping. */
function flattenDummyCorridors(
  layers: ReadonlyArray<ReadonlyArray<LayerItem>>,
  chains: Iterable<ReadonlyArray<LayerItem>>,
  separation: (a: LayerItem, b: LayerItem) => number,
): void {
  const corridors = [...chains]
    .filter((chain) => chain.length >= 4)
    .toSorted((a, b) => b.length - a.length);
  const boundsOf = (item: LayerItem) => {
    const layer = layers[item.rank]!;
    const before = layer[item.pos - 1];
    const after = layer[item.pos + 1];
    return {
      lo:
        before === undefined ? Number.NEGATIVE_INFINITY : before.center + separation(before, item),
      hi: after === undefined ? Number.POSITIVE_INFINITY : after.center - separation(item, after),
    };
  };
  for (let pass = 0; pass < FLATTEN_PASSES; pass += 1) {
    for (const chain of corridors) {
      const from = chain[0]!;
      const to = chain[chain.length - 1]!;
      const dummies = chain.slice(1, -1);
      let start = 0;
      while (start < dummies.length) {
        const first = boundsOf(dummies[start]!);
        let runLo = first.lo;
        let runHi = first.hi;
        let end = start;
        while (end + 1 < dummies.length) {
          const next = boundsOf(dummies[end + 1]!);
          const nextLo = Math.max(runLo, next.lo);
          const nextHi = Math.min(runHi, next.hi);
          if (nextLo > nextHi) break;
          runLo = nextLo;
          runHi = nextHi;
          end += 1;
        }
        const left = start === 0 ? from : dummies[start - 1]!;
        const right = end === dummies.length - 1 ? to : dummies[end + 1]!;
        const anchor = (left.center + right.center) / 2;
        const y = Math.min(runHi, Math.max(runLo, anchor));
        for (let i = start; i <= end; i += 1) dummies[i]!.center = y;
        start = end + 1;
      }
    }
  }
}

/** Assigns cross-axis centers: each item pulls toward its weighted neighbors while keeping layer order and minimum spacing. */
function assignCrossCenters(
  layers: ReadonlyArray<ReadonlyArray<LayerItem>>,
  chains: Iterable<ReadonlyArray<LayerItem>>,
  crossSize: number,
) {
  const half = (item: LayerItem) => (item.node === null ? 0 : crossSize / 2);
  const separation = (a: LayerItem, b: LayerItem) =>
    half(a) +
    half(b) +
    (a.node !== null && b.node !== null
      ? CROSS_GAP
      : a.node === null && b.node === null
        ? DUMMY_SPACING
        : DUMMY_CLEARANCE);
  const offsetsOf = (layer: ReadonlyArray<LayerItem>) => {
    const offsets: Array<number> = [];
    let offset = 0;
    for (const [idx, item] of layer.entries()) {
      if (idx > 0) offset += separation(layer[idx - 1]!, item);
      offsets.push(offset);
    }
    return offsets;
  };
  const layerOffsets = layers.map(offsetsOf);
  for (const [r, layer] of layers.entries()) {
    const offsets = layerOffsets[r]!;
    const mid = layer.length > 0 ? (offsets[0]! + offsets[offsets.length - 1]!) / 2 : 0;
    for (const [idx, item] of layer.entries()) item.center = offsets[idx]! - mid;
  }

  const alignLayer = (r: number): number => {
    const layer = layers[r]!;
    const offsets = layerOffsets[r]!;
    const targets: Array<number> = [];
    const weights: Array<number> = [];
    for (const [idx, item] of layer.entries()) {
      let sum = 0;
      let weight = 0;
      for (const side of [item.ups, item.downs]) {
        for (const neighbor of side) {
          const w = alignWeight(item, neighbor);
          sum += w * neighbor.center;
          weight += w;
        }
      }
      targets.push((weight > 0 ? sum / weight : item.center) - offsets[idx]!);
      weights.push(weight > 0 ? weight : 1);
    }
    const fitted = poolAdjacentViolators(targets, weights);
    let moved = 0;
    for (const [idx, item] of layer.entries()) {
      const center = fitted[idx]! + offsets[idx]!;
      moved = Math.max(moved, Math.abs(center - item.center));
      item.center = center;
    }
    return moved;
  };

  for (let round = 0; round < ALIGN_ROUNDS; round += 1) {
    let moved = 0;
    for (let r = 0; r < layers.length; r += 1) moved = Math.max(moved, alignLayer(r));
    for (let r = layers.length - 1; r >= 0; r -= 1) moved = Math.max(moved, alignLayer(r));
    if (moved < ALIGN_EPSILON) break;
  }
  flattenDummyCorridors(layers, chains, separation);

  let min = Number.POSITIVE_INFINITY;
  let max = Number.NEGATIVE_INFINITY;
  for (const layer of layers) {
    for (const item of layer) {
      min = Math.min(min, item.center - half(item));
      max = Math.max(max, item.center + half(item));
    }
  }
  return { min, max };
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

  const dagOut = new Map<PlanNodeId, Array<PlanNodeId>>();
  const dagIn = new Map<PlanNodeId, Array<PlanNodeId>>();
  const forwardEdges: Array<NormalizedEdge> = [];
  const backEdges: Array<NormalizedEdge> = [];
  for (const edge of graph.edges) {
    if (graph.backEdgeKeys.has(edge.key)) {
      backEdges.push(edge);
      continue;
    }
    forwardEdges.push(edge);
    const outs = dagOut.get(edge.from);
    if (outs === undefined) dagOut.set(edge.from, [edge.to]);
    else outs.push(edge.to);
    const ins = dagIn.get(edge.to);
    if (ins === undefined) dagIn.set(edge.to, [edge.from]);
    else ins.push(edge.from);
  }

  const linked = new Set<PlanNodeId>();
  for (const edge of graph.edges) {
    linked.add(edge.from);
    linked.add(edge.to);
  }
  const connectedNodes = graph.sortedNodes.filter((node) => linked.has(node.nodeId));
  const isolatedNodes = graph.sortedNodes.filter((node) => !linked.has(node.nodeId));

  const { rank, topo } = longestPathRanks(connectedNodes, dagOut, dagIn);
  tightenRanks(topo, dagOut, dagIn, rank);
  const maxRank = Math.max(0, ...rank.values());

  const layers: Array<Array<LayerItem>> = Array.from({ length: maxRank + 1 }, () => []);
  const itemOf = new Map<PlanNodeId, LayerItem>();
  const addItem = (node: PlanNodeView | null, r: number): LayerItem => {
    const item: LayerItem = { node, rank: r, ups: [], downs: [], pos: 0, center: 0 };
    layers[r]!.push(item);
    return item;
  };
  for (const node of connectedNodes) {
    itemOf.set(node.nodeId, addItem(node, rank.get(node.nodeId) ?? 0));
  }
  const chains = new Map<string, ReadonlyArray<LayerItem>>();
  for (const edge of forwardEdges) {
    const from = itemOf.get(edge.from)!;
    const to = itemOf.get(edge.to)!;
    const chain = [from];
    for (let r = from.rank + 1; r < to.rank; r += 1) chain.push(addItem(null, r));
    chain.push(to);
    for (let i = 1; i < chain.length; i += 1) {
      chain[i - 1]!.downs.push(chain[i]!);
      chain[i]!.ups.push(chain[i - 1]!);
    }
    chains.set(edge.key, chain);
  }

  orderLayers(layers);

  const vertical = orientation === "vertical";
  const primarySize = vertical ? PLAN_NODE_HEIGHT : PLAN_NODE_WIDTH;
  const crossSize = vertical ? PLAN_NODE_WIDTH : PLAN_NODE_HEIGHT;
  const primarySpan = (maxRank + 1) * primarySize + maxRank * RANK_GAP;
  const rankStart = (r: number) => PAD + r * (primarySize + RANK_GAP);

  const backEdgeLane = new Map<string, number>();
  backEdges.forEach((edge, idx) => backEdgeLane.set(edge.key, idx));
  const maxBackDepth =
    backEdges.length === 0 ? 0 : BACK_EDGE_BASE + BACK_EDGE_STEP * (backEdges.length - 1);
  const backEdgeRoom = maxBackDepth > 0 ? maxBackDepth + BACK_EDGE_MARGIN : 0;

  const hasConnected = connectedNodes.length > 0;
  const extent = hasConnected
    ? assignCrossCenters(layers, chains.values(), crossSize)
    : { min: 0, max: 0 };
  const crossShift = (vertical ? PAD : PAD + backEdgeRoom) - extent.min;
  for (const layer of layers) {
    for (const item of layer) item.center = Math.round(item.center + crossShift);
  }
  const crossEnd = Math.ceil(extent.max + crossShift);

  const positionedNodes: Array<PositionedPlanNode> = [];
  const placedById = new Map<PlanNodeId, PositionedPlanNode>();
  for (const [r, layer] of layers.entries()) {
    let order = 0;
    for (const item of layer) {
      if (item.node === null) continue;
      const crossOffset = item.center - crossSize / 2;
      const placed: PositionedPlanNode = {
        nodeId: item.node.nodeId,
        node: item.node,
        rank: r,
        order: order++,
        x: vertical ? crossOffset : rankStart(r),
        y: vertical ? rankStart(r) : crossOffset,
        width: PLAN_NODE_WIDTH,
        height: PLAN_NODE_HEIGHT,
      };
      positionedNodes.push(placed);
      placedById.set(placed.nodeId, placed);
    }
  }

  const connectedWidth = !hasConnected
    ? 0
    : vertical
      ? crossEnd + backEdgeRoom + PAD
      : PAD * 2 + primarySpan;
  const connectedHeight = !hasConnected ? 0 : vertical ? PAD * 2 + primarySpan : crossEnd + PAD;

  // Zero-edge nodes wrap into rows below the graph instead of stacking in rank 0.
  const shelfLimit = Math.max(connectedWidth - PAD, PAD + 4 * PLAN_NODE_WIDTH + 3 * CROSS_GAP);
  const shelfTop = hasConnected ? connectedHeight - PAD + CROSS_GAP * 2 : PAD;
  const shelfRankBase = hasConnected ? maxRank + 1 : 0;
  let shelfRight = 0;
  let shelfBottom = 0;
  let shelfRow = 0;
  let shelfCol = 0;
  let shelfX = PAD;
  for (const node of isolatedNodes) {
    if (shelfCol > 0 && shelfX + PLAN_NODE_WIDTH > shelfLimit) {
      shelfRow += 1;
      shelfCol = 0;
      shelfX = PAD;
    }
    const y = shelfTop + shelfRow * (PLAN_NODE_HEIGHT + CROSS_GAP);
    const placed: PositionedPlanNode = {
      nodeId: node.nodeId,
      node,
      rank: shelfRankBase + shelfRow,
      order: shelfCol,
      x: shelfX,
      y,
      width: PLAN_NODE_WIDTH,
      height: PLAN_NODE_HEIGHT,
    };
    positionedNodes.push(placed);
    placedById.set(placed.nodeId, placed);
    shelfRight = Math.max(shelfRight, shelfX + PLAN_NODE_WIDTH);
    shelfBottom = y + PLAN_NODE_HEIGHT;
    shelfX += PLAN_NODE_WIDTH + CROSS_GAP;
    shelfCol += 1;
  }

  const width = Math.max(connectedWidth, isolatedNodes.length > 0 ? shelfRight + PAD : 0);
  const height = Math.max(connectedHeight, isolatedNodes.length > 0 ? shelfBottom + PAD : 0);
  const point = (primary: number, cross: number) =>
    vertical ? `${cross} ${primary}` : `${primary} ${cross}`;

  const positionedEdges: Array<PositionedPlanEdge> = [];
  for (const edge of graph.edges) {
    const from = placedById.get(edge.from);
    const to = placedById.get(edge.to);
    if (from === undefined || to === undefined) continue;
    const chain = chains.get(edge.key);

    if (chain === undefined) {
      const lane = backEdgeLane.get(edge.key) ?? 0;
      const depth = BACK_EDGE_BASE + BACK_EDGE_STEP * lane;
      const isSelf = edge.from === edge.to;
      const id = `${edge.from}<${edge.to}`;
      if (vertical) {
        const x1 = from.x + PLAN_NODE_WIDTH;
        const y1 = isSelf ? from.y + PLAN_NODE_HEIGHT * 0.7 : from.y + PLAN_NODE_HEIGHT / 2;
        const x2 = to.x + PLAN_NODE_WIDTH;
        const y2 = isSelf ? to.y + PLAN_NODE_HEIGHT * 0.3 : to.y + PLAN_NODE_HEIGHT / 2;
        const archX = crossEnd + depth;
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

    // Long edges run straight through their dummy slots and bend only inside the gaps between ranks.
    let exitPrimary = rankStart(from.rank) + primarySize;
    let exitCross = itemOf.get(edge.from)!.center;
    const segments = [`M ${point(exitPrimary, exitCross)}`];
    for (const item of chain.slice(1)) {
      const entryPrimary = rankStart(item.rank);
      const bend = (entryPrimary - exitPrimary) / 2;
      segments.push(
        `C ${point(exitPrimary + bend, exitCross)} ${point(entryPrimary - bend, item.center)} ${point(entryPrimary, item.center)}`,
      );
      exitPrimary = entryPrimary + primarySize;
      exitCross = item.center;
      if (item.node === null) segments.push(`L ${point(exitPrimary, exitCross)}`);
    }
    positionedEdges.push({
      id: `${edge.from}>${edge.to}`,
      from: edge.from,
      to: edge.to,
      path: segments.join(" "),
      isBackEdge: false,
    });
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
