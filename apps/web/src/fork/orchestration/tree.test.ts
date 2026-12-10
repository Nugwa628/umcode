import type { ThreadId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import {
  type AgentViewNode,
  buildForest,
  viewAgentTree,
  filterFocus,
  type ForestNode,
  formatTokens,
  isRecentlyEndedTreeNode,
  nextRecentlyEndedExpiryMs,
  RECENTLY_ENDED_MS,
  sameTreeNode,
  subtreeOf,
  type TreeFocus,
} from "./tree";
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

const ids = (forest: ReadonlyArray<ForestNode>): Array<string> =>
  forest.flatMap((entry) =>
    entry.kind === "thread"
      ? [entry.node.threadId, ...ids(entry.children)]
      : [`script:${entry.scriptRunId}`, ...ids(entry.children)],
  );

// root → lead → worker → deep, plus a second lead with no children
const NODES = [
  node("deep", "worker", 3),
  node("lead-b", "root", 1, { startedAt: "2026-01-01T00:00:09.000Z" }),
  node("worker", "lead-a", 2),
  node("lead-a", "root", 1, { startedAt: "2026-01-01T00:00:05.000Z" }),
  node("root", null, 0),
];

describe("buildForest", () => {
  it("nests children under their parents, ordered by start", () => {
    expect(ids(buildForest(NODES))).toEqual(["root", "lead-a", "worker", "deep", "lead-b"]);
  });

  it("puts a node whose parent is absent at the top, and puts unstarted nodes last", () => {
    const forest = buildForest([
      node("orphan", "gone", 2, { startedAt: null }),
      node("root", null, 0),
    ]);
    expect(ids(forest)).toEqual(["root", "orphan"]);
  });

  it("survives a parent cycle without looping", () => {
    const forest = buildForest([node("a", "b", 1), node("b", "a", 1)]);
    expect(ids(forest)).toEqual([]);
  });

  it("groups the workers of one script under one script node", () => {
    const worker = (id: string, run: string) =>
      node(id, "root", 1, { kind: "script_worker", scriptRunId: run });
    const forest = buildForest([
      node("root", null, 0),
      worker("w1", "run-1"),
      worker("w2", "run-1"),
      worker("w3", "run-2"),
      node("lead", "root", 1),
    ]);
    expect(ids(forest)).toEqual(["root", "lead", "script:run-1", "w1", "w2", "script:run-2", "w3"]);
  });
});

describe("filterFocus", () => {
  const forest = buildForest(NODES);
  const at = (focus: TreeFocus) => ids(filterFocus(forest, focus));

  it("shows everything for all", () => {
    expect(at("all")).toEqual(["root", "lead-a", "worker", "deep", "lead-b"]);
  });

  it("shows the root and its direct children for root", () => {
    expect(at("root")).toEqual(["root", "lead-a", "lead-b"]);
  });

  it("shows depth one and up plus any node with children for leads", () => {
    expect(at("leads")).toEqual(["root", "lead-a", "worker", "lead-b"]);
  });

  it("keeps a script group only while a worker under it stays visible", () => {
    const worker = (id: string, run: string, depth: number, parent: string) =>
      node(id, parent, depth, { kind: "script_worker", scriptRunId: run });
    const scripted = buildForest([
      node("root", null, 0),
      node("lead", "root", 1),
      worker("w1", "run-1", 2, "lead"),
    ]);
    expect(ids(filterFocus(scripted, "leads"))).toEqual(["root", "lead"]);
    expect(ids(filterFocus(scripted, "root"))).toEqual(["root", "lead"]);
    expect(ids(filterFocus(scripted, "all"))).toEqual(["root", "lead", "script:run-1", "w1"]);
  });

  it("lets a script's workers count as the level of the thread that ran it", () => {
    const scripted = buildForest([
      node("root", null, 0),
      node("w1", "root", 1, { kind: "script_worker", scriptRunId: "run-1" }),
    ]);
    expect(ids(filterFocus(scripted, "root"))).toEqual(["root", "script:run-1", "w1"]);
  });
});

describe("subtreeOf", () => {
  const forest = buildForest(NODES);

  it("returns the shown thread's subtree", () => {
    expect(ids(subtreeOf(forest, "lead-a"))).toEqual(["lead-a", "worker", "deep"]);
  });

  it("returns the whole forest when the thread is not in it", () => {
    expect(subtreeOf(forest, "elsewhere")).toBe(forest);
  });
});

describe("formatTokens", () => {
  it("renders a dash when usage is unknown and nothing is counted", () => {
    expect(formatTokens({ total: 0, unknown: true })).toBe("—");
  });

  it("renders counts compactly", () => {
    expect(formatTokens({ total: 0, unknown: false })).toBe("0");
    expect(formatTokens({ total: 999, unknown: false })).toBe("999");
    expect(formatTokens({ total: 12_400, unknown: false })).toBe("12.4k");
    expect(formatTokens({ total: 3_000, unknown: false })).toBe("3k");
    expect(formatTokens({ total: 2_500_000, unknown: false })).toBe("2.5M");
  });

  it("shows what is known even when some usage is not", () => {
    expect(formatTokens({ total: 4_200, unknown: true })).toBe("4.2k");
  });
});

describe("viewAgentTree", () => {
  const history = [
    node("root", null, 0),
    node("lead-live", "root", 1, { status: "working", startedAt: "2026-01-01T00:00:01.000Z" }),
    node("worker-done", "lead-live", 2, {
      status: "completed",
      startedAt: "2026-01-01T00:00:02.000Z",
    }),
    node("lead-done", "root", 1, { status: "completed", startedAt: "2026-01-01T00:00:03.000Z" }),
    node("mid-done", "lead-done", 2, {
      status: "completed",
      startedAt: "2026-01-01T00:00:04.000Z",
    }),
    node("lead-failed", "root", 1, { status: "failed", startedAt: "2026-01-01T00:00:05.000Z" }),
  ];
  const NOW_MS = Date.parse("2026-01-01T00:05:00.000Z");
  const view = (
    nodes: ReadonlyArray<TreeNode>,
    over: Partial<{
      filter: "active" | "failed" | "all";
      query: string;
      expanded: Set<string>;
      nowMs: number;
    }> = {},
  ) =>
    viewAgentTree(buildForest(nodes), "root", {
      filter: "active",
      query: "",
      expanded: new Set(),
      nowMs: NOW_MS,
      ...over,
    });
  const keys = (entry: AgentViewNode | null): Array<string> =>
    entry === null ? [] : [entry.key, ...entry.children.flatMap((child) => keys(child))];

  it("hides completed history by default and counts it on the parent", () => {
    const result = view(history);
    expect(keys(result.root)).toEqual(["root", "lead-live"]);
    expect(result.root?.hidden).toBe(3);
    const lead = result.root?.children[0];
    expect(lead?.hidden).toBe(1);
    expect(result.totals).toEqual({ all: 5, active: 1, failed: 1, stopped: 0 });
  });

  it("keeps recently stopped agents under Active, counts them, and expires old ones", () => {
    const recentEnd = new Date(NOW_MS - 10_000).toISOString();
    const expiredEnd = new Date(NOW_MS - RECENTLY_ENDED_MS).toISOString();
    const nodes = history.map((entry) =>
      entry.threadId === "lead-done"
        ? { ...entry, status: "interrupted" as const, endedAt: recentEnd }
        : entry.threadId === "mid-done"
          ? { ...entry, status: "cancelled" as const, endedAt: recentEnd }
          : entry,
    );
    const recent = view(nodes);
    expect(keys(recent.root)).toEqual(["root", "lead-live", "lead-done", "mid-done"]);
    expect(recent.root?.hidden).toBe(1);
    expect(recent.totals.stopped).toBe(2);

    const expired = view(
      nodes.map((entry) =>
        entry.threadId === "lead-done" || entry.threadId === "mid-done"
          ? { ...entry, endedAt: expiredEnd }
          : entry,
      ),
    );
    expect(keys(expired.root)).toEqual(["root", "lead-live"]);
    expect(expired.root?.hidden).toBe(3);
    expect(expired.totals.stopped).toBe(0);
  });

  it("keeps a done agent under Active only while its background work runs", () => {
    const withBackground = (count: number) =>
      history.map((entry) =>
        entry.threadId === "lead-done" ? { ...entry, activeBackground: count } : entry,
      );
    const running = view(withBackground(2));
    expect(keys(running.root)).toEqual(["root", "lead-live", "lead-done"]);
    expect(running.totals.active).toBe(2);
    const ended = view(withBackground(0));
    expect(keys(ended.root)).not.toContain("lead-done");
    expect(ended.totals.active).toBe(1);
  });

  it("keeps the whole ancestor chain of a live agent under done parents", () => {
    const nodes = history.map((entry) =>
      entry.threadId === "mid-done" ? { ...entry, status: "working" as const } : entry,
    );
    expect(keys(view(nodes).root)).toEqual(["root", "lead-live", "lead-done", "mid-done"]);
  });

  it("keeps done agents with open questions, owner input or flags", () => {
    const nodes = history.map((entry) => {
      if (entry.threadId === "worker-done") return { ...entry, pendingQuestion: true };
      if (entry.threadId === "lead-done") return { ...entry, questionsToAnswer: 2 };
      return entry;
    });
    expect(keys(view(nodes).root)).toEqual(["root", "lead-live", "worker-done", "lead-done"]);
    const flagged = history.map((entry) =>
      entry.threadId === "mid-done"
        ? { ...entry, flags: [{ kind: "quiet", episode: "e1" } as never] }
        : entry,
    );
    expect(keys(view(flagged).root)).toContain("mid-done");
  });

  it("shows only the failed branch and its ancestors under the Failed filter", () => {
    expect(keys(view(history, { filter: "failed" }).root)).toEqual(["root", "lead-failed"]);
  });

  it("shows everything under All", () => {
    expect(keys(view(history, { filter: "all" }).root)).toHaveLength(6);
    expect(view(history, { filter: "all" }).root?.hidden).toBe(0);
  });

  it("reveals the hidden children of an expanded parent only", () => {
    const result = view(history, { expanded: new Set(["root"]) });
    expect(keys(result.root)).toEqual(["root", "lead-live", "lead-done", "lead-failed"]);
    expect(result.root?.hidden).toBe(0);
    expect(result.root?.children[1]?.hidden).toBe(1);
  });

  it("searches completed agents across every filter and pulls in their ancestors", () => {
    const result = view(history, { query: "MID-done" });
    expect(keys(result.root)).toEqual(["root", "lead-done", "mid-done"]);
    expect(keys(view(history, { filter: "failed", query: "worker" }).root)).toEqual([
      "root",
      "lead-live",
      "worker-done",
    ]);
    expect(keys(view(history, { query: "nothing-matches" }).root)).toEqual(["root"]);
  });

  it("matches a query on role label, model and todo title", () => {
    const nodes = history.map((entry) =>
      entry.threadId === "mid-done"
        ? {
            ...entry,
            model: "claude-haiku",
            role: {
              slug: "reviewer",
              label: "Reviewer",
              glyph: "scan-eye",
              tint: "amber",
            } as never,
            todo: { id: "t1", title: "Tidy the parser", status: "open" },
          }
        : entry,
    );
    for (const query of ["haiku", "reviewer", "parser"]) {
      expect(keys(view(nodes, { query }).root)).toContain("mid-done");
    }
  });

  it("groups script workers and hides a finished script until a worker is live", () => {
    const worker = (id: string, status: TreeNode["status"]) =>
      node(id, "lead-live", 2, {
        kind: "script_worker",
        scriptRunId: "run-1234",
        status,
        startedAt: "2026-01-01T00:00:09.000Z",
      });
    const base = [node("root", null, 0), node("lead-live", "root", 1), worker("w1", "completed")];
    const done = view(base);
    expect(keys(done.root)).toEqual(["root", "lead-live"]);
    expect(done.root?.children[0]?.hidden).toBe(1);
    const live = view([...base, worker("w2", "working")]);
    expect(keys(live.root)).toEqual(["root", "lead-live", "lead-live:run-1234", "w2"]);
    const group = live.root?.children[0]?.children[0];
    expect(group).toMatchObject({ kind: "script", scriptRunId: "run-1234", hidden: 1 });
  });

  it("returns no root when the root is absent from the tree", () => {
    expect(view([node("lead", "root", 1)]).root).toBeNull();
  });

  describe("recently ended window", () => {
    const endedAt = Date.parse("2026-01-01T00:05:00.000Z");
    const iso = (ms: number) => new Date(ms).toISOString();

    it("keeps completed, cancelled, interrupted and failed nodes under Active for < 60s and hides them at >= 60s", () => {
      const nodes = [
        node("root", null, 0),
        node("done", "root", 1, { status: "completed", endedAt: iso(endedAt) }),
        node("cancelled", "root", 1, { status: "cancelled", endedAt: iso(endedAt) }),
        node("interrupted", "root", 1, { status: "interrupted", endedAt: iso(endedAt) }),
        node("failed", "root", 1, { status: "failed", endedAt: iso(endedAt) }),
      ];

      const beforeExpiry = view(nodes, { nowMs: endedAt + RECENTLY_ENDED_MS - 1 });
      expect(keys(beforeExpiry.root)).toEqual([
        "root",
        "cancelled",
        "done",
        "failed",
        "interrupted",
      ]);
      expect(beforeExpiry.root?.hidden).toBe(0);
      expect(beforeExpiry.totals).toEqual({ all: 4, active: 0, failed: 1, stopped: 2 });

      const atExpiry = view(nodes, { nowMs: endedAt + RECENTLY_ENDED_MS });
      expect(keys(atExpiry.root)).toEqual(["root"]);
      expect(atExpiry.root?.hidden).toBe(4);
      expect(atExpiry.totals).toEqual({ all: 4, active: 0, failed: 1, stopped: 0 });
    });

    it("falls back to startedAt only when endedAt is null, and expires ancient null-endedAt nodes", () => {
      const recentStart = iso(endedAt - 10_000);
      const oldStart = iso(endedAt - 120_000);
      const nodes = [
        node("root", null, 0),
        node("fresh-null", "root", 1, {
          status: "interrupted",
          startedAt: recentStart,
          endedAt: null,
        }),
        node("ancient-null", "root", 1, {
          status: "interrupted",
          startedAt: oldStart,
          endedAt: null,
        }),
        node("bad-ended", "root", 1, {
          status: "completed",
          startedAt: recentStart,
          endedAt: "not-a-date",
        }),
      ];

      const result = view(nodes, { nowMs: endedAt });
      expect(keys(result.root)).toEqual(["root", "fresh-null"]);
      expect(result.root?.hidden).toBe(2);
      expect(result.totals.stopped).toBe(1);
      expect(isRecentlyEndedTreeNode(nodes[1]!, endedAt)).toBe(true);
      expect(isRecentlyEndedTreeNode(nodes[2]!, endedAt)).toBe(false);
      expect(isRecentlyEndedTreeNode(nodes[3]!, endedAt)).toBe(false);
    });

    it("keeps live, attention and flagged nodes pinned in Active regardless of age", () => {
      const ancient = iso(endedAt - 86_400_000);
      const nodes = [
        node("root", null, 0),
        node("working", "root", 1, { status: "working", startedAt: ancient }),
        node("bg", "root", 1, {
          status: "interrupted",
          activeBackground: 1,
          startedAt: ancient,
          endedAt: ancient,
        }),
        node("question", "root", 1, {
          status: "completed",
          pendingQuestion: true,
          startedAt: ancient,
          endedAt: ancient,
        }),
        node("flagged", "root", 1, {
          status: "completed",
          flags: [{ kind: "quiet", episode: "e1" } as never],
          startedAt: ancient,
          endedAt: ancient,
        }),
        node("old-done", "root", 1, {
          status: "completed",
          startedAt: ancient,
          endedAt: ancient,
        }),
      ];

      const result = view(nodes, { nowMs: endedAt });
      expect(keys(result.root)).toEqual(["root", "bg", "flagged", "question", "working"]);
      expect(result.root?.hidden).toBe(1);
      expect(result.totals).toEqual({ all: 5, active: 2, failed: 1, stopped: 0 });
    });

    it("pulls in the ancestor chain of a recently ended child until it expires", () => {
      const ancient = iso(endedAt - 3_600_000);
      const nodes = [
        node("root", null, 0),
        node("parent-done", "root", 1, {
          status: "completed",
          startedAt: ancient,
          endedAt: ancient,
        }),
        node("child-recent", "parent-done", 2, {
          status: "completed",
          startedAt: iso(endedAt - 5_000),
          endedAt: iso(endedAt),
        }),
      ];

      expect(keys(view(nodes, { nowMs: endedAt + 30_000 }).root)).toEqual([
        "root",
        "parent-done",
        "child-recent",
      ]);
      const expired = view(nodes, { nowMs: endedAt + RECENTLY_ENDED_MS });
      expect(keys(expired.root)).toEqual(["root"]);
      expect(expired.root?.hidden).toBe(2);
    });

    it("rejects idle nodes and wildly future timestamps while tolerating minor future clock skew", () => {
      const nodes = [
        node("root", null, 0),
        node("idle-recent", "root", 1, {
          status: "idle",
          startedAt: iso(endedAt - 5_000),
          endedAt: null,
        }),
        node("minor-future", "root", 1, {
          status: "completed",
          endedAt: iso(endedAt + 2_000),
        }),
        node("far-future", "root", 1, {
          status: "completed",
          endedAt: iso(endedAt + 3_600_000),
        }),
      ];

      expect(isRecentlyEndedTreeNode(nodes[1]!, endedAt)).toBe(false);
      expect(isRecentlyEndedTreeNode(nodes[2]!, endedAt)).toBe(true);
      expect(isRecentlyEndedTreeNode(nodes[3]!, endedAt)).toBe(false);
      const result = view(nodes, { nowMs: endedAt });
      expect(keys(result.root)).toEqual(["root", "minor-future"]);
      expect(result.root?.hidden).toBe(2);
      expect(nextRecentlyEndedExpiryMs(nodes, endedAt)).toBe(endedAt + 2_000 + RECENTLY_ENDED_MS);
    });

    it("computes the earliest non-root expiry timestamp, including pinned stopped nodes for totals.stopped", () => {
      const nodes = [
        node("root", null, 0, { status: "completed", endedAt: iso(endedAt - 55_000) }),
        node("live", "root", 1, { status: "working", startedAt: iso(endedAt - 50_000) }),
        node("attention-done", "root", 1, {
          status: "completed",
          pendingQuestion: true,
          endedAt: iso(endedAt - 50_000),
        }),
        node("flagged-done", "root", 1, {
          status: "completed",
          flags: [{ kind: "quiet", episode: "e1" } as never],
          endedAt: iso(endedAt - 50_000),
        }),
        node("flagged-stopped", "root", 1, {
          status: "interrupted",
          flags: [{ kind: "quiet", episode: "e2" } as never],
          endedAt: iso(endedAt - 45_000),
        }),
        node("already-expired", "root", 1, {
          status: "completed",
          endedAt: iso(endedAt - RECENTLY_ENDED_MS),
        }),
        node("later", "root", 1, { status: "completed", endedAt: iso(endedAt - 10_000) }),
        node("sooner", "root", 1, { status: "cancelled", endedAt: iso(endedAt - 40_000) }),
      ];

      expect(view(nodes, { nowMs: endedAt }).totals.stopped).toBe(2);
      expect(nextRecentlyEndedExpiryMs(nodes, endedAt)).toBe(endedAt - 45_000 + RECENTLY_ENDED_MS);
      expect(view(nodes, { nowMs: endedAt + 15_000 }).totals.stopped).toBe(1);
      expect(nextRecentlyEndedExpiryMs(nodes, endedAt + 15_000)).toBe(
        endedAt - 40_000 + RECENTLY_ENDED_MS,
      );
      expect(nextRecentlyEndedExpiryMs(nodes, endedAt + 20_000)).toBe(
        endedAt - 10_000 + RECENTLY_ENDED_MS,
      );
      expect(nextRecentlyEndedExpiryMs(nodes, endedAt + 50_000)).toBeNull();
    });
  });
});

describe("sameTreeNode", () => {
  const base = () =>
    node("a", null, 0, {
      role: { slug: "lead", label: "Lead", kind: "core", glyph: "g", tint: "amber" } as never,
      todo: { id: "t", title: "Work", status: "open" },
      flags: [{ kind: "needs_recheck" }],
      progress: { done: 1, total: 2, ownDone: 1, ownTotal: 1, childrenDone: 0, childrenTotal: 1 },
    });

  it("equals a separately built node with the same values", () => {
    expect(sameTreeNode(base(), base())).toBe(true);
  });

  it("sees a change in a nested or optional field", () => {
    expect(sameTreeNode(base(), { ...base(), tokens: { total: 1, unknown: false } })).toBe(false);
    expect(sameTreeNode(base(), { ...base(), flags: [] })).toBe(false);
    expect(
      sameTreeNode(base(), { ...base(), todo: { id: "t", title: "Work", status: "done" } }),
    ).toBe(false);
    expect(sameTreeNode(base(), { ...base(), progress: null })).toBe(false);
    expect(sameTreeNode(base(), { ...base(), callName: "x" })).toBe(false);
  });
});
