import type { AgentViewNode } from "./tree";

export const AGENT_NODE_WIDTH = 256;
// Fits the five card rows plus 2px borders at the below-`sm` 28px footer height with slack.
export const AGENT_NODE_HEIGHT = 136;
export const SCRIPT_NODE_HEIGHT = 56;

const RANK_GAP = 64;
const SLOT_GAP = 16;
const PAD = 24;

export interface PositionedAgentNode {
  readonly key: string;
  readonly view: AgentViewNode;
  readonly rank: number;
  readonly x: number;
  readonly y: number;
  readonly width: number;
  readonly height: number;
  readonly collapsed: boolean;
}

export interface PositionedAgentEdge {
  readonly id: string;
  readonly from: string;
  readonly to: string;
  readonly path: string;
}

export interface AgentTreeLayout {
  readonly width: number;
  readonly height: number;
  readonly nodes: ReadonlyArray<PositionedAgentNode>;
  readonly edges: ReadonlyArray<PositionedAgentEdge>;
}

const heightOf = (view: AgentViewNode) =>
  view.kind === "script" ? SCRIPT_NODE_HEIGHT : AGENT_NODE_HEIGHT;

/** Left-to-right tidy tree: each leaf takes one slot, every parent is centred on its children. */
export function layoutAgentTree(
  root: AgentViewNode | null,
  collapsed: ReadonlySet<string>,
): AgentTreeLayout {
  if (root === null) return { width: 0, height: 0, nodes: [], edges: [] };

  const drawn = (view: AgentViewNode) => (collapsed.has(view.key) ? [] : view.children);
  const spans = new Map<string, number>();
  const spanOf = (view: AgentViewNode): number => {
    const own = heightOf(view) + SLOT_GAP;
    const kids = drawn(view).reduce((sum, child) => sum + spanOf(child), 0);
    const span = Math.max(own, kids);
    spans.set(view.key, span);
    return span;
  };
  spanOf(root);

  const nodes: Array<PositionedAgentNode> = [];
  const edges: Array<PositionedAgentEdge> = [];
  let maxRank = 0;
  const columnX = (rank: number) => PAD + rank * (AGENT_NODE_WIDTH + RANK_GAP);
  // Returns the vertical centre of the placed node so its parent can aim an edge at it and centre on its children.
  const place = (view: AgentViewNode, rank: number, top: number): number => {
    const span = spans.get(view.key) ?? 0;
    const height = heightOf(view);
    const kids = drawn(view);
    const block = kids.reduce((sum, child) => sum + (spans.get(child.key) ?? 0), 0);
    let cursor = top + (span - block) / 2;
    const centres = kids.map((child) => {
      const centre = place(child, rank + 1, cursor);
      cursor += spans.get(child.key) ?? 0;
      return centre;
    });
    const first = centres[0];
    const last = centres[centres.length - 1];
    const centre = first === undefined || last === undefined ? top + span / 2 : (first + last) / 2;
    const x = columnX(rank);
    const y = centre - height / 2;
    maxRank = Math.max(maxRank, rank);
    nodes.push({
      key: view.key,
      view,
      rank,
      x,
      y,
      width: AGENT_NODE_WIDTH,
      height,
      collapsed: collapsed.has(view.key),
    });
    kids.forEach((child, index) => {
      const x1 = x + AGENT_NODE_WIDTH;
      const x2 = columnX(rank + 1);
      const y2 = centres[index] ?? centre;
      const mid = (x1 + x2) / 2;
      edges.push({
        id: `${view.key}->${child.key}`,
        from: view.key,
        to: child.key,
        path: `M ${x1} ${centre} C ${mid} ${centre} ${mid} ${y2} ${x2} ${y2}`,
      });
    });
    return centre;
  };
  place(root, 0, PAD);

  const placedByKey = new Map(nodes.map((placed) => [placed.key, placed]));
  const ordered: Array<PositionedAgentNode> = [];
  const walk = (view: AgentViewNode): void => {
    const placed = placedByKey.get(view.key);
    if (placed === undefined) return;
    ordered.push(placed);
    for (const child of drawn(view)) walk(child);
  };
  walk(root);

  return {
    width: PAD * 2 + (maxRank + 1) * AGENT_NODE_WIDTH + maxRank * RANK_GAP,
    height: PAD * 2 + (spans.get(root.key) ?? 0) - SLOT_GAP,
    nodes: ordered,
    edges,
  };
}
