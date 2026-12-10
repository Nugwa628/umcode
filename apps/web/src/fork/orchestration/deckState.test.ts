import type { ThreadId } from "@t3tools/contracts";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";

import {
  clampSplitterRatio,
  compareNodesNewest,
  DECK_MAX_PANES,
  DECK_PORTRAIT_MIN_WIDTH,
  type DeckPrefs,
  DEFAULT_DECK_PREFS,
  formatRelativeTime,
  isActiveTreeNode,
  isWorkingTreeNode,
  pinLatest,
  readDeckPrefs,
  requestDiffHandoff,
  resolveDeckOrientation,
  selectDeckPanes,
  splitterBounds,
  takeDiffHandoff,
  withUntrackedMembers,
  writeDeckPrefs,
} from "./deckState";
import type { TreeNode } from "./wire";

const node = (id: string, over: Partial<TreeNode> = {}): TreeNode => ({
  threadId: id as ThreadId,
  taskId: null,
  parentThreadId: "root" as ThreadId,
  depth: 1,
  kind: "subagent",
  title: id,
  link: `/env/${id}`,
  status: "working",
  providerInstanceId: "codex",
  model: "gpt-5",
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
  startedAt: "2026-01-01T00:00:00.000Z",
  endedAt: null,
  ...over,
});

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("isWorkingTreeNode and isActiveTreeNode", () => {
  it.each([
    ["starting", 0, true, true],
    ["working", 0, true, true],
    ["waiting", 0, true, true],
    ["input", 0, true, true],
    ["completed", 0, false, false],
    ["completed", 2, false, true],
    ["failed", 0, false, false],
    ["failed", 1, false, true],
    ["interrupted", 1, false, true],
    ["cancelled", 0, false, false],
    ["idle", 0, false, false],
    ["idle", 3, false, true],
  ] as const)("%s with %i background tasks", (status, activeBackground, working, active) => {
    const entry = node("n", { status, activeBackground });
    expect(isWorkingTreeNode(entry)).toBe(working);
    expect(isActiveTreeNode(entry)).toBe(active);
  });
});

describe("splitterBounds", () => {
  it("keeps both panes at their minimum size at the extremes", () => {
    const wide = splitterBounds("horizontal", { width: 1000, height: 700 });
    expect(wide.min).toBeGreaterThanOrEqual(380 / 1000);
    expect(1000 * wide.max).toBeLessThanOrEqual(1000 - 4 - 380);
    const tall = splitterBounds("vertical", { width: 800, height: 900 });
    expect(900 * tall.min).toBeGreaterThanOrEqual(220);
    expect(900 * tall.max).toBeLessThanOrEqual(900 - 8 - 240);
  });

  it("fits both pane minimums inside a 700px horizontal stage", () => {
    const bounds = splitterBounds("horizontal", { width: 700, height: 900 });
    const opsPx = clampSplitterRatio(1, bounds) * 700;
    expect(bounds.opsMinPx).toBeLessThan(380);
    expect(bounds.coordMinPx).toBeLessThan(380);
    expect(opsPx + bounds.coordMinPx + 4).toBeLessThanOrEqual(700);
    expect(clampSplitterRatio(0, bounds) * 700).toBeGreaterThan(bounds.opsMinPx - 1);
  });

  it("fits both pane minimums inside a 400px vertical stage", () => {
    const bounds = splitterBounds("vertical", { width: 900, height: 400 });
    const coordPx = clampSplitterRatio(1, bounds) * 400;
    expect(bounds.coordMinPx).toBeLessThan(220);
    expect(bounds.opsMinPx).toBeLessThan(240);
    expect(coordPx + bounds.opsMinPx + 8).toBeLessThanOrEqual(400);
    expect(clampSplitterRatio(0, bounds) * 400).toBeGreaterThan(bounds.coordMinPx - 1);
  });

  it("never inverts when the area is too small for both minimums", () => {
    const tiny = splitterBounds("horizontal", { width: 500, height: 500 });
    expect(tiny.max).toBeGreaterThanOrEqual(tiny.min);
    expect(clampSplitterRatio(0.99, tiny)).toBe(tiny.max);
    expect(clampSplitterRatio(0, tiny)).toBe(tiny.min);
  });
});

describe("withUntrackedMembers", () => {
  it("adds one pane per focused or pinned id outside the tree and skips the root", () => {
    const tree = [node("known")];
    const next = withUntrackedMembers(tree, "root", ["far", "known", "root", null, "far"], (id) =>
      id === "far" ? "Far agent" : "Agent",
    );
    expect(next.map((entry) => entry.threadId)).toEqual(["known", "far"]);
    expect(next[1]?.title).toBe("Far agent");
    expect(withUntrackedMembers(tree, "root", ["known"], () => "x")).toBe(tree);
  });
});

describe("diff handoff", () => {
  it("is consumed once, only by its thread, and only before it expires", () => {
    requestDiffHandoff("env:a", 1_000);
    expect(takeDiffHandoff("env:b", 1_001)).toBe(false);
    expect(takeDiffHandoff("env:a", 1_001)).toBe(true);
    expect(takeDiffHandoff("env:a", 1_002)).toBe(false);
    requestDiffHandoff("env:a", 1_000);
    expect(takeDiffHandoff("env:a", 1_000 + 60_000)).toBe(false);
  });
});

describe("resolveDeckOrientation", () => {
  it("resolves auto to horizontal on wide landscape and vertical on portrait or narrow viewports", () => {
    expect(resolveDeckOrientation("auto", 1440, 900)).toBe("horizontal");
    expect(resolveDeckOrientation("auto", DECK_PORTRAIT_MIN_WIDTH, 900)).toBe("horizontal");
    expect(resolveDeckOrientation("auto", DECK_PORTRAIT_MIN_WIDTH - 1, 900)).toBe("vertical");
    expect(resolveDeckOrientation("auto", 1000, 1200)).toBe("vertical");
  });

  it("honors explicit horizontal and vertical overrides regardless of dimensions", () => {
    expect(resolveDeckOrientation("horizontal", 600, 1400)).toBe("horizontal");
    expect(resolveDeckOrientation("vertical", 1800, 900)).toBe("vertical");
  });

  it("falls back to horizontal when width or height is zero or negative", () => {
    expect(resolveDeckOrientation("auto", 0, 900)).toBe("horizontal");
    expect(resolveDeckOrientation("auto", 1440, 0)).toBe("horizontal");
    expect(resolveDeckOrientation("auto", -10, 500)).toBe("horizontal");
  });
});

describe("compareNodesNewest", () => {
  it("sorts by startedAt descending even when endedAt is bulk-stamped identically", () => {
    const older = node("a", {
      startedAt: "2026-01-01T01:00:00.000Z",
      endedAt: "2026-01-01T05:00:00.000Z",
      tokens: { total: 9_000, unknown: false },
    });
    const newer = node("b", {
      startedAt: "2026-01-01T02:00:00.000Z",
      endedAt: "2026-01-01T05:00:00.000Z",
      tokens: { total: 100, unknown: false },
    });
    expect([older, newer].toSorted(compareNodesNewest).map((entry) => entry.threadId)).toEqual([
      "b",
      "a",
    ]);
  });

  it("breaks equal startedAt ties by endedAt desc, then tokens.total desc, then threadId desc", () => {
    const base = { startedAt: "2026-01-01T01:00:00.000Z" };
    const endLater = node("a", { ...base, endedAt: "2026-01-01T03:00:00.000Z" });
    const moreTokens = node("b", {
      ...base,
      endedAt: "2026-01-01T02:00:00.000Z",
      tokens: { total: 500, unknown: false },
    });
    const tieHigh = node("z", {
      ...base,
      endedAt: "2026-01-01T02:00:00.000Z",
      tokens: { total: 100, unknown: false },
    });
    const tieLow = node("c", {
      ...base,
      endedAt: "2026-01-01T02:00:00.000Z",
      tokens: { total: 100, unknown: false },
    });
    expect(
      [tieLow, tieHigh, moreTokens, endLater]
        .toSorted(compareNodesNewest)
        .map((entry) => entry.threadId),
    ).toEqual(["a", "b", "z", "c"]);
  });
});

describe("formatRelativeTime", () => {
  const now = Date.parse("2026-01-02T12:00:00.000Z");

  it("returns null for null or invalid timestamps", () => {
    expect(formatRelativeTime(null, now)).toBeNull();
    expect(formatRelativeTime("not-a-date", now)).toBeNull();
  });

  it("formats seconds, minutes, hours, and days compactly", () => {
    expect(formatRelativeTime("2026-01-02T11:59:30.000Z", now)).toBe("now");
    expect(formatRelativeTime("2026-01-02T12:05:00.000Z", now)).toBe("now");
    expect(formatRelativeTime("2026-01-02T11:45:00.000Z", now)).toBe("15m");
    expect(formatRelativeTime("2026-01-02T09:00:00.000Z", now)).toBe("3h");
    expect(formatRelativeTime("2025-12-31T12:00:00.000Z", now)).toBe("2d");
  });
});

describe("selectDeckPanes", () => {
  const root = node("root", { parentThreadId: null, depth: 0, kind: "root" });

  it("excludes the root, caps panes at DECK_MAX_PANES, prioritizes focused/attention/pinned, and fills overflowActive", () => {
    const focused = node("focused", {
      status: "completed",
      startedAt: "2026-01-01T00:01:00.000Z",
    });
    const needsInput = node("attn", {
      status: "input",
      pendingRequestKind: "user_input",
      startedAt: "2026-01-01T00:02:00.000Z",
    });
    const pinnedActive = node("pinned", {
      status: "working",
      startedAt: "2026-01-01T00:03:00.000Z",
    });
    const newestActive = node("newest", {
      status: "working",
      startedAt: "2026-01-01T00:06:00.000Z",
    });
    const overflow = node("overflow", {
      status: "waiting",
      startedAt: "2026-01-01T00:04:00.000Z",
    });
    const dismissed = node("dismissed", {
      status: "working",
      startedAt: "2026-01-01T00:07:00.000Z",
    });

    const result = selectDeckPanes(
      [root, focused, needsInput, pinnedActive, newestActive, overflow, dismissed],
      "root",
      { pinnedIds: ["pinned"], dismissedIds: ["dismissed"] },
      "focused",
    );

    expect(result.panes).toHaveLength(DECK_MAX_PANES);
    expect(result.panes.map((entry) => entry.threadId)).toEqual([
      "focused",
      "pinned",
      "attn",
      "newest",
    ]);
    expect(result.overflowActive.map((entry) => entry.threadId)).toEqual(["dismissed", "overflow"]);
    expect(result.activeCount).toBe(5);
    expect(result.settledCount).toBe(1);
    expect(result.autoSelectedIdle).toBe(false);
    expect(result.sortedMembers.some((entry) => entry.threadId === "root")).toBe(false);
  });

  it("shows a pinned settled agent even when four active agents are running", () => {
    const actives = ["a1", "a2", "a3", "a4"].map((id, index) =>
      node(id, { startedAt: `2026-01-01T00:0${index + 1}:00.000Z` }),
    );
    const settled = node("done", { status: "completed" });
    const result = selectDeckPanes(
      [root, ...actives, settled],
      "root",
      { pinnedIds: ["done"], dismissedIds: [] },
      null,
    );
    expect(result.panes.map((entry) => entry.threadId)).toEqual(["done", "a4", "a3", "a2"]);
    expect(result.overflowActive.map((entry) => entry.threadId)).toEqual(["a1"]);
  });

  it("keeps a dismissed active agent visible when it is also pinned", () => {
    const both = node("pinned-dismissed", { status: "working" });
    const result = selectDeckPanes(
      [root, both],
      "root",
      { pinnedIds: ["pinned-dismissed"], dismissedIds: ["pinned-dismissed"] },
      null,
    );
    expect(result.panes.map((entry) => entry.threadId)).toEqual(["pinned-dismissed"]);
    expect(result.overflowActive).toEqual([]);
  });

  it("auto-selects the latest substantive settled agent when idle with nothing pinned", () => {
    const emptyNewest = node("empty-new", {
      status: "completed",
      startedAt: "2026-01-01T00:05:00.000Z",
      tokens: { total: 0, unknown: true },
    });
    const substantive = node("work-done", {
      status: "completed",
      startedAt: "2026-01-01T00:04:00.000Z",
      tokens: { total: 1200, unknown: false },
    });
    const olderSubstantive = node("older-work", {
      status: "completed",
      startedAt: "2026-01-01T00:02:00.000Z",
      tokens: { total: 9000, unknown: false },
    });

    const result = selectDeckPanes(
      [root, emptyNewest, substantive, olderSubstantive],
      "root",
      { pinnedIds: [], dismissedIds: [] },
      null,
    );

    expect(result.panes.map((entry) => entry.threadId)).toEqual(["work-done"]);
    expect(result.autoSelectedIdle).toBe(true);
    expect(result.activeCount).toBe(0);
    expect(result.settledCount).toBe(3);
  });

  it("falls back to the newest settled agent when none have token counts", () => {
    const newest = node("s2", { status: "completed", startedAt: "2026-01-01T00:05:00.000Z" });
    const older = node("s1", { status: "completed", startedAt: "2026-01-01T00:01:00.000Z" });
    const result = selectDeckPanes(
      [root, older, newest],
      "root",
      { pinnedIds: [], dismissedIds: [] },
      null,
    );
    expect(result.panes.map((entry) => entry.threadId)).toEqual(["s2"]);
    expect(result.autoSelectedIdle).toBe(true);
  });
});

describe("pinLatest", () => {
  it("appends the newest pin and drops the oldest past the pane cap", () => {
    expect(pinLatest(["a", "b"], "c")).toEqual(["a", "b", "c"]);
    expect(pinLatest(["a", "b"], "a")).toEqual(["b", "a"]);
    expect(pinLatest(["a", "b", "c", "d"], "e")).toEqual(["b", "c", "d", "e"]);
  });
});

describe("readDeckPrefs and writeDeckPrefs", () => {
  const memoryStorage = () => {
    const map = new Map<string, string>();
    return {
      map,
      storage: {
        clear: () => map.clear(),
        getItem: (key: string) => map.get(key) ?? null,
        key: (index: number) => [...map.keys()][index] ?? null,
        get length() {
          return map.size;
        },
        removeItem: (key: string) => {
          map.delete(key);
        },
        setItem: (key: string, value: string) => {
          map.set(key, value);
        },
      } satisfies Storage,
    };
  };

  it("round-trips valid preferences", () => {
    const { storage } = memoryStorage();
    vi.stubGlobal("window", { localStorage: storage });
    const custom: DeckPrefs = {
      pinnedIds: ["a", "b"],
      dismissedIds: ["c"],
      orientation: "vertical",
      opsTab: "plan",
      opsRatio: 0.52,
      coordHeightRatio: 0.4,
    };
    writeDeckPrefs("root-1", custom);
    expect(readDeckPrefs("root-1")).toEqual(custom);
  });

  it("migrates the retired agents tab to tree and ignores the removed crewRailOpen key", () => {
    const { map, storage } = memoryStorage();
    vi.stubGlobal("window", { localStorage: storage });
    map.set(
      "umcode:orch:deck-v3:legacy",
      JSON.stringify({
        pinnedIds: ["a"],
        dismissedIds: [],
        orientation: "horizontal",
        opsTab: "agents",
        opsRatio: 0.5,
        coordHeightRatio: 0.4,
        crewRailOpen: false,
      }),
    );
    const read = readDeckPrefs("legacy");
    expect(read).toEqual({
      pinnedIds: ["a"],
      dismissedIds: [],
      orientation: "horizontal",
      opsTab: "tree",
      opsRatio: 0.5,
      coordHeightRatio: 0.4,
    });
    expect("crewRailOpen" in read).toBe(false);
    writeDeckPrefs("legacy", read);
    expect(JSON.parse(map.get("umcode:orch:deck-v3:legacy") ?? "{}").opsTab).toBe("tree");
  });

  it("falls back to DEFAULT_DECK_PREFS on corrupt JSON, schema mismatch, or storage errors", () => {
    const { map, storage } = memoryStorage();
    vi.stubGlobal("window", { localStorage: storage });

    map.set("umcode:orch:deck-v3:bad-json", "{corrupt");
    expect(readDeckPrefs("bad-json")).toEqual(DEFAULT_DECK_PREFS);

    map.set("umcode:orch:deck-v3:bad-schema", JSON.stringify({ opsTab: "unknown" }));
    expect(readDeckPrefs("bad-schema")).toEqual(DEFAULT_DECK_PREFS);

    vi.stubGlobal("window", {
      localStorage: {
        ...storage,
        getItem: () => {
          throw new Error("blocked");
        },
        setItem: () => {
          throw new Error("blocked");
        },
      },
    });
    expect(() => writeDeckPrefs("blocked", DEFAULT_DECK_PREFS)).not.toThrow();
    expect(readDeckPrefs("blocked")).toEqual(DEFAULT_DECK_PREFS);
  });
});
