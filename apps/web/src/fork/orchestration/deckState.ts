import type { ThreadId } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

import { getLocalStorageItem, setLocalStorageItem } from "~/hooks/useLocalStorage";
import { needsOwnerInput } from "./questionsLogic";
import type { TreeNode } from "./wire";

export type OpsPaneTab = "tree" | "plan" | "todos" | "scripts" | "usage";

export const OPS_PANE_TABS: ReadonlyArray<OpsPaneTab> = [
  "tree",
  "plan",
  "todos",
  "scripts",
  "usage",
];

export type DeckOrientationMode = "auto" | "horizontal" | "vertical";

const DECK_ORIENTATION_MODES: ReadonlyArray<DeckOrientationMode> = [
  "auto",
  "horizontal",
  "vertical",
];

export const DECK_MAX_PANES = 4;
export const DECK_PORTRAIT_MIN_WIDTH = 980;
export const DECK_WIDE_PORTRAIT_WIDTH = 1060;
export const DECK_MOBILE_MAX_WIDTH = 640;
const OPS_MIN_WIDTH = 380;
const COORD_MIN_WIDTH = 380;
const COORD_MIN_HEIGHT = 220;

const OrientationSchema = Schema.Literals(DECK_ORIENTATION_MODES);
const OpsTabSchema = Schema.Literals(OPS_PANE_TABS);

const DeckPrefsSchema = Schema.Struct({
  pinnedIds: Schema.Array(Schema.String),
  dismissedIds: Schema.Array(Schema.String),
  orientation: OrientationSchema,
  opsTab: OpsTabSchema,
  opsRatio: Schema.Finite,
  coordHeightRatio: Schema.Finite,
});

export type DeckPrefs = typeof DeckPrefsSchema.Type;

// Stored prefs may still name the retired "agents" tab; the removed crewRailOpen key is ignored on decode.
const StoredDeckPrefsSchema = Schema.Struct({
  ...DeckPrefsSchema.fields,
  opsTab: Schema.Literals([...OPS_PANE_TABS, "agents"]),
});

export const DEFAULT_DECK_PREFS: DeckPrefs = {
  pinnedIds: [],
  dismissedIds: [],
  orientation: "auto",
  opsTab: "tree",
  opsRatio: 0.45,
  coordHeightRatio: 0.44,
};

const prefsStorageKey = (rootThreadId: string) => `umcode:orch:deck-v3:${rootThreadId}`;

export function readDeckPrefs(rootThreadId: string): DeckPrefs {
  try {
    const stored = getLocalStorageItem(prefsStorageKey(rootThreadId), StoredDeckPrefsSchema);
    if (stored === null) return DEFAULT_DECK_PREFS;
    return { ...stored, opsTab: stored.opsTab === "agents" ? "tree" : stored.opsTab };
  } catch {
    return DEFAULT_DECK_PREFS;
  }
}

export function writeDeckPrefs(rootThreadId: string, prefs: DeckPrefs): void {
  try {
    setLocalStorageItem(prefsStorageKey(rootThreadId), prefs, DeckPrefsSchema);
  } catch {
    // Storage may be blocked; keep preferences for the current session only.
  }
}

export const isWorkingTreeNode = (node: TreeNode): boolean =>
  node.status === "starting" ||
  node.status === "working" ||
  node.status === "waiting" ||
  node.status === "input";

export const isActiveTreeNode = (node: TreeNode): boolean =>
  isWorkingTreeNode(node) || node.activeBackground > 0;

export const isStoppedTreeNode = (node: TreeNode): boolean =>
  node.status === "cancelled" || node.status === "interrupted";

export function needsAttentionTreeNode(node: TreeNode): boolean {
  return needsOwnerInput(node) || node.flags.length > 0;
}

export function resolveDeckOrientation(
  mode: DeckOrientationMode,
  width: number,
  height: number,
): "horizontal" | "vertical" {
  if (mode === "horizontal") return "horizontal";
  if (mode === "vertical") return "vertical";
  if (width <= 0 || height <= 0) return "horizontal";
  return height > width || width < DECK_PORTRAIT_MIN_WIDTH ? "vertical" : "horizontal";
}

function parseIso(iso: string | null): number {
  if (iso === null) return 0;
  const parsed = Date.parse(iso);
  return Number.isFinite(parsed) ? parsed : 0;
}

// Sort by startedAt first because retroactive tree scans bulk-stamp endedAt to the scan time.
export function compareNodesNewest(a: TreeNode, b: TreeNode): number {
  const startDiff = parseIso(b.startedAt) - parseIso(a.startedAt);
  if (startDiff !== 0) return startDiff;
  const endDiff = parseIso(b.endedAt) - parseIso(a.endedAt);
  if (endDiff !== 0) return endDiff;
  if (b.tokens.total !== a.tokens.total) return b.tokens.total - a.tokens.total;
  return b.threadId.localeCompare(a.threadId);
}

export function formatRelativeTime(iso: string | null, nowMs = Date.now()): string | null {
  if (iso === null) return null;
  const parsed = Date.parse(iso);
  if (!Number.isFinite(parsed)) return null;
  const deltaSec = Math.max(0, Math.round((nowMs - parsed) / 1000));
  if (deltaSec < 60) return "now";
  const mins = Math.round(deltaSec / 60);
  if (mins < 60) return `${mins}m`;
  const hours = Math.round(mins / 60);
  if (hours < 24) return `${hours}h`;
  return `${Math.round(hours / 24)}d`;
}

/** A member the server tree omits (it caps at 200 nodes) still opens as a live pane. */
function untrackedMemberNode(threadId: string, rootThreadId: string, title: string): TreeNode {
  return {
    threadId: threadId as ThreadId,
    taskId: null,
    parentThreadId: rootThreadId as ThreadId,
    depth: 1,
    kind: "subagent",
    title,
    link: "",
    status: "idle",
    providerInstanceId: "",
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
    startedAt: null,
    endedAt: null,
  };
}

/** Adds a pane for every focused or pinned member the server tree omits, so none vanishes. */
export function withUntrackedMembers(
  tree: ReadonlyArray<TreeNode>,
  rootThreadId: string,
  ids: ReadonlyArray<string | null>,
  titleFor: (threadId: string) => string,
): ReadonlyArray<TreeNode> {
  const known = new Set(tree.map((node) => node.threadId as string));
  const missing = new Set<string>();
  for (const id of ids) {
    if (id !== null && id !== rootThreadId && !known.has(id)) missing.add(id);
  }
  if (missing.size === 0) return tree;
  return [
    ...tree,
    ...[...missing].map((id) => untrackedMemberNode(id, rootThreadId, titleFor(id))),
  ];
}

const OPS_MIN_HEIGHT = 240;
const SPLITTER_THICKNESS = { horizontal: 4, vertical: 8 } as const;
const SPLITTER_RANGE = {
  horizontal: { min: 0.28, max: 0.64 },
  vertical: { min: 0.28, max: 0.65 },
} as const;

export interface SplitterBounds {
  readonly min: number;
  readonly max: number;
  /** Pixel minimums of the ops pane (first in horizontal, last in vertical) and the coordinator, shrunk to fit. */
  readonly opsMinPx: number;
  readonly coordMinPx: number;
}

/** Ratio limits of the measured split area that keep both panes at their minimum size, shrunk to fit tight stages. */
export function splitterBounds(
  orientation: "horizontal" | "vertical",
  stage: { readonly width: number; readonly height: number },
): SplitterBounds {
  const portrait = orientation === "vertical";
  const total = Math.max(1, portrait ? stage.height : stage.width);
  const range = SPLITTER_RANGE[orientation];
  const usable = Math.max(0, total - SPLITTER_THICKNESS[orientation]);
  const half = Math.floor(usable / 2);
  const coordMinPx = Math.min(portrait ? COORD_MIN_HEIGHT : COORD_MIN_WIDTH, half);
  const opsMinPx = Math.min(portrait ? OPS_MIN_HEIGHT : OPS_MIN_WIDTH, half);
  const firstMin = portrait ? coordMinPx : opsMinPx;
  const otherMin = portrait ? opsMinPx : coordMinPx;
  const room = Math.floor(((total - SPLITTER_THICKNESS[orientation] - otherMin) / total) * 1000);
  const max = Math.max(0, Math.min(range.max, room / 1000));
  const min = Math.min(max, Math.max(range.min, Math.ceil((firstMin / total) * 1000) / 1000));
  return { min, max, opsMinPx, coordMinPx };
}

export const clampSplitterRatio = (value: number, bounds: SplitterBounds): number =>
  Math.min(bounds.max, Math.max(bounds.min, value));

const DIFF_HANDOFF_TTL_MS = 10_000;
let pendingDiffHandoff: { readonly threadKey: string; readonly expiresAt: number } | null = null;

/** Remembers that the next workspace showing this thread should open its diff drawer. */
export function requestDiffHandoff(threadKey: string, now = Date.now()): void {
  pendingDiffHandoff = { threadKey, expiresAt: now + DIFF_HANDOFF_TTL_MS };
}

export function takeDiffHandoff(threadKey: string, now = Date.now()): boolean {
  const pending = pendingDiffHandoff;
  if (pending === null || pending.threadKey !== threadKey) return false;
  pendingDiffHandoff = null;
  return pending.expiresAt >= now;
}

export function pinLatest(pinnedIds: ReadonlyArray<string>, threadId: string): Array<string> {
  return [...pinnedIds.filter((id) => id !== threadId), threadId].slice(-DECK_MAX_PANES);
}

export interface DeckSelection {
  readonly panes: ReadonlyArray<TreeNode>;
  readonly overflowActive: ReadonlyArray<TreeNode>;
  readonly activeCount: number;
  readonly settledCount: number;
  readonly sortedMembers: ReadonlyArray<TreeNode>;
  readonly autoSelectedIdle: boolean;
}

/** The panes the chat view shows; a latest-idle auto preview is never opened on its own. */
export const chatPanesOf = (selection: DeckSelection): ReadonlyArray<TreeNode> =>
  selection.autoSelectedIdle ? [] : selection.panes;

export function selectDeckPanes(
  tree: ReadonlyArray<TreeNode>,
  rootThreadId: string,
  prefs: Pick<DeckPrefs, "pinnedIds" | "dismissedIds">,
  focusedThreadId: string | null,
): DeckSelection {
  const members = tree
    .filter((node) => node.threadId !== rootThreadId && node.kind !== "root")
    .toSorted(compareNodesNewest);
  const pinnedSet = new Set(prefs.pinnedIds);
  const dismissedSet = new Set(prefs.dismissedIds);

  const active = members.filter(isActiveTreeNode);
  const settled = members.filter((node) => !isActiveTreeNode(node));

  const attentionFirst = (a: TreeNode, b: TreeNode) => {
    const aAttn = needsAttentionTreeNode(a) ? 0 : 1;
    const bAttn = needsAttentionTreeNode(b) ? 0 : 1;
    if (aAttn !== bAttn) return aAttn - bAttn;
    const aPin = pinnedSet.has(a.threadId) ? 0 : 1;
    const bPin = pinnedSet.has(b.threadId) ? 0 : 1;
    if (aPin !== bPin) return aPin - bPin;
    return compareNodesNewest(a, b);
  };

  const chosen: Array<TreeNode> = [];
  const chosenIds = new Set<string>();
  const add = (node: TreeNode) => {
    if (chosenIds.has(node.threadId) || chosen.length >= DECK_MAX_PANES) return;
    chosenIds.add(node.threadId);
    chosen.push(node);
  };

  if (focusedThreadId !== null) {
    const focused = members.find((node) => node.threadId === focusedThreadId);
    if (focused !== undefined) add(focused);
  }

  for (const id of prefs.pinnedIds) {
    const pinnedNode = members.find((node) => node.threadId === id);
    if (pinnedNode !== undefined) add(pinnedNode);
  }

  for (const node of [...active].sort(attentionFirst)) {
    if (!dismissedSet.has(node.threadId)) add(node);
  }

  // When idle with nothing pinned, auto-load the latest substantive agent so the Ops stage stays alive.
  let autoSelectedIdle = false;
  if (chosen.length === 0 && settled.length > 0) {
    const substantive = settled.find((node) => node.tokens.total > 0) ?? settled[0];
    if (substantive !== undefined) {
      add(substantive);
      autoSelectedIdle = true;
    }
  }

  const overflowActive = [...active]
    .sort(attentionFirst)
    .filter((node) => !chosenIds.has(node.threadId));

  return {
    panes: chosen,
    overflowActive,
    activeCount: active.length,
    settledCount: settled.length,
    sortedMembers: members,
    autoSelectedIdle,
  };
}
