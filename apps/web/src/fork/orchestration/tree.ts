import * as Equal from "effect/Equal";

import { isActiveTreeNode, isStoppedTreeNode } from "./deckState";
import { needsOwnerInput } from "./questionsLogic";
import type { TreeNode } from "./wire";

export type TreeFocus = "root" | "leads" | "all";

export type ForestNode =
  | {
      readonly kind: "thread";
      readonly node: TreeNode;
      readonly children: ReadonlyArray<ForestNode>;
    }
  | {
      readonly kind: "script";
      readonly key: string;
      readonly scriptRunId: string;
      readonly children: ReadonlyArray<ForestNode>;
    };

/** Deep value equality over every wire field, so a field added to `TreeNode` is compared without an edit here. */
export const sameTreeNode = (a: TreeNode, b: TreeNode): boolean => Equal.equals(a, b);

const startedKey = (node: TreeNode) => node.startedAt ?? "9999";

const byStart = (a: TreeNode, b: TreeNode) =>
  startedKey(a).localeCompare(startedKey(b)) || a.threadId.localeCompare(b.threadId);

/** Children ordered by start; workers of one script share a group node; a node whose parent is absent becomes top level. */
export function buildForest(nodes: ReadonlyArray<TreeNode>): ReadonlyArray<ForestNode> {
  const present = new Set(nodes.map((node) => node.threadId));
  const childrenOf = new Map<string | null, Array<TreeNode>>();
  for (const node of nodes) {
    const parent =
      node.parentThreadId !== null && present.has(node.parentThreadId) ? node.parentThreadId : null;
    const siblings = childrenOf.get(parent);
    if (siblings === undefined) childrenOf.set(parent, [node]);
    else siblings.push(node);
  }
  const build = (parent: string | null, seen: ReadonlySet<string>): ReadonlyArray<ForestNode> => {
    const out: Array<ForestNode> = [];
    const groups = new Map<string, Array<ForestNode>>();
    for (const node of [...(childrenOf.get(parent) ?? [])].sort(byStart)) {
      if (seen.has(node.threadId)) continue;
      const entry: ForestNode = {
        kind: "thread",
        node,
        children: build(node.threadId, new Set(seen).add(node.threadId)),
      };
      if (node.kind !== "script_worker" || node.scriptRunId === undefined) {
        out.push(entry);
        continue;
      }
      const key = `${parent ?? "top"}:${node.scriptRunId}`;
      const group = groups.get(key);
      if (group === undefined) {
        const members = [entry];
        groups.set(key, members);
        out.push({ kind: "script", key, scriptRunId: node.scriptRunId, children: members });
      } else group.push(entry);
    }
    return out;
  };
  return build(null, new Set());
}

// A node that leads others stays even when every one of them is a hidden leaf.
function leads(entries: ReadonlyArray<ForestNode>): ReadonlyArray<ForestNode> {
  const out: Array<ForestNode> = [];
  for (const entry of entries) {
    const children = leads(entry.children);
    const keep =
      entry.kind === "script"
        ? children.length > 0
        : entry.node.depth <= 1 || entry.children.length > 0;
    if (keep) out.push({ ...entry, children });
  }
  return out;
}

// A script group sits between a thread and its workers, so it spends no level.
function limit(entries: ReadonlyArray<ForestNode>, levels: number): ReadonlyArray<ForestNode> {
  return entries.map((entry) =>
    entry.kind === "script"
      ? { ...entry, children: limit(entry.children, levels) }
      : { ...entry, children: levels > 1 ? limit(entry.children, levels - 1) : [] },
  );
}

/** root: the root and its direct children; leads: depth 1 and up, plus any node with children; all: everything. */
export function filterFocus(
  forest: ReadonlyArray<ForestNode>,
  focus: TreeFocus,
): ReadonlyArray<ForestNode> {
  if (focus === "all") return forest;
  return focus === "leads" ? leads(forest) : limit(forest, 2);
}

/** The shown thread's subtree, or the whole forest when the thread is not in it. */
export function subtreeOf(
  forest: ReadonlyArray<ForestNode>,
  threadId: string,
): ReadonlyArray<ForestNode> {
  const find = (entries: ReadonlyArray<ForestNode>): ForestNode | undefined => {
    for (const entry of entries) {
      if (entry.kind === "thread" && entry.node.threadId === threadId) return entry;
      const inner = find(entry.children);
      if (inner !== undefined) return inner;
    }
    return undefined;
  };
  const found = find(forest);
  return found === undefined ? forest : [found];
}

export function formatTokens(tokens: {
  readonly total: number;
  readonly unknown: boolean;
}): string {
  // oxlint-disable-next-line t3code/no-em-dash-copy -- SPEC H §7.2 unknown-token marker
  if (tokens.unknown && tokens.total === 0) return "—";
  const { total } = tokens;
  if (total < 1000) return `${total}`;
  if (total < 1_000_000) return `${(total / 1000).toFixed(1).replace(/\.0$/, "")}k`;
  return `${(total / 1_000_000).toFixed(1).replace(/\.0$/, "")}M`;
}

export type AgentTreeFilter = "active" | "failed" | "all";

export type AgentViewNode =
  | {
      readonly kind: "thread";
      readonly key: string;
      readonly node: TreeNode;
      readonly children: ReadonlyArray<AgentViewNode>;
      readonly hasChildren: boolean;
      readonly hidden: number;
    }
  | {
      readonly kind: "script";
      readonly key: string;
      readonly scriptRunId: string;
      readonly children: ReadonlyArray<AgentViewNode>;
      readonly hasChildren: boolean;
      readonly hidden: number;
    };

export const RECENTLY_ENDED_MS = 60_000;
const MAX_FUTURE_SKEW_MS = 5_000;

export interface AgentTreeTotals {
  readonly all: number;
  readonly active: number;
  readonly failed: number;
  readonly stopped: number;
}

export interface AgentTreeView {
  readonly root: AgentViewNode | null;
  readonly totals: AgentTreeTotals;
}

export interface AgentTreeViewOptions {
  readonly filter: AgentTreeFilter;
  readonly query: string;
  readonly expanded: ReadonlySet<string>;
  readonly nowMs?: number;
}

const isTerminalTreeNode = (node: TreeNode): boolean =>
  node.status === "completed" ||
  node.status === "cancelled" ||
  node.status === "interrupted" ||
  node.status === "failed";

function endedTimestampMs(node: TreeNode): number | null {
  if (node.endedAt !== null) {
    const parsed = Date.parse(node.endedAt);
    return Number.isFinite(parsed) ? parsed : null;
  }
  if (node.startedAt === null) return null;
  const parsed = Date.parse(node.startedAt);
  return Number.isFinite(parsed) ? parsed : null;
}

export function isRecentlyEndedTreeNode(node: TreeNode, nowMs: number): boolean {
  if (!isTerminalTreeNode(node) || isActiveTreeNode(node)) return false;
  const ts = endedTimestampMs(node);
  if (ts === null) return false;
  const age = nowMs - ts;
  return age >= -MAX_FUTURE_SKEW_MS && age < RECENTLY_ENDED_MS;
}

export function nextRecentlyEndedExpiryMs(
  nodes: ReadonlyArray<TreeNode>,
  nowMs: number,
): number | null {
  let earliest: number | null = null;
  for (const node of nodes) {
    if (node.kind === "root" || !isTerminalTreeNode(node) || isActiveTreeNode(node)) continue;
    const pinned = needsAttention(node) || node.flags.length > 0;
    if (pinned && !isStoppedTreeNode(node)) continue;
    const ts = endedTimestampMs(node);
    if (ts === null) continue;
    const age = nowMs - ts;
    if (age < -MAX_FUTURE_SKEW_MS || age >= RECENTLY_ENDED_MS) continue;
    const expiry = ts + RECENTLY_ENDED_MS;
    if (earliest === null || expiry < earliest) earliest = expiry;
  }
  return earliest;
}

const entryKey = (entry: ForestNode) => (entry.kind === "thread" ? entry.node.threadId : entry.key);

const needsAttention = (node: TreeNode) =>
  needsOwnerInput(node) || node.pendingQuestion || (node.questionsToAnswer ?? 0) > 0;

const isFailedNode = (node: TreeNode) => node.status === "failed" || node.flags.length > 0;

function countThreads(entries: ReadonlyArray<ForestNode>): number {
  let total = 0;
  for (const entry of entries) {
    if (entry.kind === "thread") total += 1;
    total += countThreads(entry.children);
  }
  return total;
}

function matchesQuery(node: TreeNode, needle: string): boolean {
  return (
    node.title.toLowerCase().includes(needle) ||
    (node.role?.label.toLowerCase().includes(needle) ?? false) ||
    (node.model?.toLowerCase().includes(needle) ?? false) ||
    (node.todo?.title.toLowerCase().includes(needle) ?? false) ||
    node.threadId.toLowerCase().includes(needle)
  );
}

/** Active keeps live work, open questions, flags and recently ended agents; a query searches every agent; kept nodes pull in their ancestors. */
export function viewAgentTree(
  forest: ReadonlyArray<ForestNode>,
  rootThreadId: string,
  options: AgentTreeViewOptions,
): AgentTreeView {
  const rootEntry = forest.find(
    (entry): entry is Extract<ForestNode, { kind: "thread" }> =>
      entry.kind === "thread" && entry.node.threadId === rootThreadId,
  );
  if (rootEntry === undefined)
    return { root: null, totals: { all: 0, active: 0, failed: 0, stopped: 0 } };
  const top: ReadonlyArray<ForestNode> = [
    ...rootEntry.children,
    ...forest.filter((entry) => entry !== rootEntry),
  ];
  const needle = options.query.trim().toLowerCase();
  const searching = needle.length > 0;
  const nowMs = options.nowMs ?? Date.now();
  const keeps = (node: TreeNode) =>
    searching
      ? matchesQuery(node, needle)
      : options.filter === "all" ||
        (options.filter === "active"
          ? isActiveTreeNode(node) ||
            needsAttention(node) ||
            node.flags.length > 0 ||
            isRecentlyEndedTreeNode(node, nowMs)
          : isFailedNode(node));

  const totals = { all: 0, active: 0, failed: 0, stopped: 0 };
  const tally = (entries: ReadonlyArray<ForestNode>) => {
    for (const entry of entries) {
      if (entry.kind === "thread") {
        totals.all += 1;
        if (isActiveTreeNode(entry.node)) totals.active += 1;
        if (isFailedNode(entry.node)) totals.failed += 1;
        if (isStoppedTreeNode(entry.node) && isRecentlyEndedTreeNode(entry.node, nowMs)) {
          totals.stopped += 1;
        }
      }
      tally(entry.children);
    }
  };
  tally(top);

  const prune = (entry: ForestNode, forced: boolean): AgentViewNode | null => {
    const key = entryKey(entry);
    const forceChildren =
      !searching && (options.expanded.has(key) || (entry.kind === "script" && forced));
    const views: Array<AgentViewNode> = [];
    let hidden = 0;
    for (const child of entry.children) {
      const view = prune(child, forceChildren);
      if (view === null)
        hidden +=
          child.kind === "thread" ? 1 + countThreads(child.children) : countThreads(child.children);
      else views.push(view);
    }
    const own = entry.kind === "thread" && (forced || keeps(entry.node));
    if (!own && views.length === 0) return null;
    return entry.kind === "thread"
      ? {
          kind: "thread",
          key,
          node: entry.node,
          children: views,
          hasChildren: entry.children.length > 0,
          hidden,
        }
      : {
          kind: "script",
          key,
          scriptRunId: entry.scriptRunId,
          children: views,
          hasChildren: entry.children.length > 0,
          hidden,
        };
  };

  const children: Array<AgentViewNode> = [];
  let hidden = 0;
  const rootForced = !searching && options.expanded.has(rootThreadId);
  for (const entry of top) {
    const view = prune(entry, rootForced);
    if (view === null)
      hidden +=
        entry.kind === "thread" ? 1 + countThreads(entry.children) : countThreads(entry.children);
    else children.push(view);
  }
  return {
    root: {
      kind: "thread",
      key: rootThreadId,
      node: rootEntry.node,
      children,
      hasChildren: top.length > 0,
      hidden,
    },
    totals,
  };
}
