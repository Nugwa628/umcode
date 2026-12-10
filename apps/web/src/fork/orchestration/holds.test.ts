import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { formatThreadLink, type ThreadLink } from "@t3tools/shared/threadLinks";
import { describe, expect, it } from "vite-plus/test";

import {
  checklistProgress,
  dismissibleFlag,
  findFlag,
  flagLabelAt,
  holdBadgeLabel,
  holdSections,
  holdTarget,
  planBadgeCount,
  recentJournal,
  resolveJournalThreadLink,
  splitThreadLinkSegments,
  todosBadgeCount,
  todosForThread,
} from "./holds";
import type { FlagView, HoldItem, HoldsView, TodoItem } from "./wire";

const todo = (over: Partial<TodoItem> = {}): TodoItem =>
  ({
    threadId: "root",
    id: "a",
    title: "A",
    status: "pending",
    front: null,
    doneCondition: null,
    ref: null,
    ownerThreadId: null,
    originThreadId: "root",
    checklist: [],
    journal: [],
    sortKey: 0,
    revision: 1,
    createdAt: "2026-12-04T10:00:00.000Z",
    updatedAt: "2026-12-04T10:00:00.000Z",
    closedAt: null,
    closedBy: null,
    handedUpFrom: null,
    ...over,
  }) as TodoItem;

const hold = (over: Partial<HoldItem> = {}): HoldItem =>
  ({
    id: "h",
    section: "waiting",
    kind: "todo",
    title: "T",
    detail: null,
    threadId: null,
    ...over,
  }) as HoldItem;

const flag = (over: Partial<FlagView> = {}): FlagView =>
  ({
    threadId: "root",
    kind: "needs_recheck",
    episode: "e1",
    detail: {},
    raisedAt: "2026-12-04T10:00:00.000Z",
    ...over,
  }) as FlagView;

describe("todosForThread", () => {
  it("keeps only the shown thread's todos, open ones by sort key, closed ones newest first", () => {
    const todos = [
      todo({ id: "late", sortKey: 5 }),
      todo({ id: "early", sortKey: 1, status: "in_progress" }),
      todo({ id: "old", status: "done", closedAt: "2026-12-01T00:00:00.000Z" }),
      todo({ id: "new", status: "dropped", closedAt: "2026-12-03T00:00:00.000Z" }),
      todo({ id: "member", threadId: "member" as never }),
    ];
    const { open, closed } = todosForThread(todos, "root");
    expect(open.map((item) => item.id)).toEqual(["early", "late"]);
    expect(closed.map((item) => item.id)).toEqual(["new", "old"]);
    expect(todosForThread(todos, "member").open.map((item) => item.id)).toEqual(["member"]);
    expect(todosForThread(todos, "nobody")).toEqual({ open: [], closed: [] });
  });

  it("does not reorder the input", () => {
    const todos = [todo({ id: "b", sortKey: 2 }), todo({ id: "a", sortKey: 1 })];
    todosForThread(todos, "root");
    expect(todos.map((item) => item.id)).toEqual(["b", "a"]);
  });
});

describe("todo detail", () => {
  it("reads checklist progress, and nothing without a checklist", () => {
    expect(checklistProgress(todo())).toBeNull();
    const checklist = [
      { id: "1", text: "x", done: true },
      { id: "2", text: "y", done: false },
      { id: "3", text: "z", done: true },
    ];
    expect(checklistProgress(todo({ checklist }))).toBe("2/3");
  });

  it("keeps the last five journal lines in order", () => {
    const journal = Array.from({ length: 7 }, (_, index) => ({
      at: `2026-12-04T10:0${index}:00.000Z`,
      by: "agent" as const,
      text: `line ${index}`,
    }));
    expect(recentJournal(todo({ journal })).map((entry) => entry.text)).toEqual([
      "line 2",
      "line 3",
      "line 4",
      "line 5",
      "line 6",
    ]);
  });
});

describe("todosBadgeCount", () => {
  it("counts the shown thread's open todos and every open flag", () => {
    const todos = [
      todo({ id: "a" }),
      todo({ id: "b", status: "done" }),
      todo({ id: "c", threadId: "member" as never }),
    ];
    expect(todosBadgeCount(todos, [flag(), flag({ episode: "e2" })], "root")).toBe(3);
    expect(todosBadgeCount([], [], "root")).toBe(0);
  });
});

describe("flag labels", () => {
  const NOW = 1_700_000_000_000;

  it("names each kind, with minutes and the background caveat for quiet", () => {
    expect(flagLabelAt({ kind: "silent_exit" }, NOW)).toBe("Silent exit");
    expect(flagLabelAt({ kind: "needs_recheck" }, NOW)).toBe("Needs recheck");
    expect(flagLabelAt({ kind: "quiet", sinceMs: 720_000 }, NOW)).toBe("Quiet 12m");
    expect(flagLabelAt({ kind: "quiet", sinceMs: 1_920_000, bgUnknown: true }, NOW)).toBe(
      "Quiet 32m · background unknown",
    );
    expect(flagLabelAt({ kind: "quiet" }, NOW)).toBe("Quiet");
  });

  it("names a bloated worker with its tokens and items when known", () => {
    expect(flagLabelAt({ kind: "worker_bloat", tokens: 412_000, items: 183 }, NOW)).toBe(
      "Bloated · 412k tokens · 183 items",
    );
    expect(flagLabelAt({ kind: "worker_bloat", items: 183 }, NOW)).toBe("Bloated · 183 items");
    expect(flagLabelAt({ kind: "worker_bloat" }, NOW)).toBe("Bloated");
  });

  it("rounds to whole minutes with a one minute floor", () => {
    expect(flagLabelAt({ kind: "quiet", sinceMs: 20_000 }, NOW)).toBe("Quiet 1m");
    expect(flagLabelAt({ kind: "quiet", sinceMs: 89_000 }, NOW)).toBe("Quiet 1m");
    expect(flagLabelAt({ kind: "quiet", sinceMs: 91_000 }, NOW)).toBe("Quiet 2m");
  });

  it("computes elapsed minutes from absolute sinceAt and falls back to sinceMs", () => {
    expect(flagLabelAt({ kind: "quiet", sinceAt: NOW - 720_000 }, NOW)).toBe("Quiet 12m");
    expect(flagLabelAt({ kind: "quiet", sinceAt: NOW - 1_920_000, bgUnknown: true }, NOW)).toBe(
      "Quiet 32m · background unknown",
    );
    expect(flagLabelAt({ kind: "quiet", sinceAt: NOW + 5_000 }, NOW)).toBe("Quiet 1m");
    expect(flagLabelAt({ kind: "quiet", sinceAt: NOW - 120_000, sinceMs: 600_000 }, NOW)).toBe(
      "Quiet 2m",
    );
  });
});

describe("holdSections", () => {
  it("returns the running and waiting sections in that order, with their titles", () => {
    const holds: HoldsView = {
      total: 2,
      running: [hold({ id: "r", section: "running" })],
      waiting: [hold({ id: "w" })],
    };
    expect(holdSections(holds).map((section) => [section.id, section.title])).toEqual([
      ["running", "Actively running"],
      ["waiting", "Waiting / owes work"],
    ]);
    expect(holdSections(holds).map((section) => section.items.map((item) => item.id))).toEqual([
      ["r"],
      ["w"],
    ]);
  });

  it("puts plan_decision holds first in waiting while keeping relative order", () => {
    const holds: HoldsView = {
      total: 4,
      running: [],
      waiting: [
        hold({ id: "t1", kind: "todo" }),
        hold({ id: "d1", kind: "plan_decision", planDecisionId: "D1" }),
        hold({ id: "t2", kind: "front" }),
        hold({ id: "d2", kind: "plan_decision", planDecisionId: "D2" }),
      ],
    };
    expect(holdSections(holds)[1]!.items.map((item) => item.id)).toEqual(["d1", "d2", "t1", "t2"]);
  });
});

describe("plan decision holds", () => {
  it("counts plan_decision holds for the Plan tab badge and labels them", () => {
    expect(planBadgeCount(undefined)).toBe(0);
    const holds: HoldsView = {
      total: 3,
      running: [hold({ id: "r", section: "running", kind: "descendant_working" })],
      waiting: [
        hold({ id: "t", kind: "todo" }),
        hold({ id: "d1", kind: "plan_decision", planDecisionId: "D1" }),
        hold({ id: "d2", kind: "plan_decision", planDecisionId: "D2" }),
      ],
    };
    expect(planBadgeCount(holds)).toBe(2);
    expect(holdBadgeLabel(hold({ kind: "plan_decision" }))).toBe("Plan decision");
    expect(holdBadgeLabel(hold({ kind: "todo" }))).toBeNull();
  });
});

describe("holdTarget", () => {
  it("opens a PR's link before the watching thread", () => {
    expect(
      holdTarget(hold({ kind: "watched_pr", url: "https://x/pull/1", threadId: "t" as never })),
    ).toEqual({ _tag: "link", url: "https://x/pull/1" });
  });

  it("goes to the Scripts tab for a script run, paused or held script", () => {
    for (const kind of ["script_run", "script_paused", "script_held"] as const) {
      expect(holdTarget(hold({ kind, scriptRunId: "run-1" }))).toEqual({ _tag: "scripts" });
    }
  });

  it("goes to the Plan tab for a plan_decision hold even when threadId is set", () => {
    expect(
      holdTarget(
        hold({
          kind: "plan_decision",
          planDecisionId: "D1",
          threadId: "root" as never,
        }),
      ),
    ).toEqual({ _tag: "plan" });
  });

  it("opens the thread of anything else, and nothing for a row without one", () => {
    expect(holdTarget(hold({ kind: "descendant_working", threadId: "child" as never }))).toEqual({
      _tag: "thread",
      threadId: "child",
    });
    expect(holdTarget(hold())).toEqual({ _tag: "none" });
  });
});

describe("flags", () => {
  it("offers a dismiss only for a flag row that names its kind and episode", () => {
    expect(
      dismissibleFlag(hold({ kind: "flag", flagKind: "silent_exit", flagEpisode: "e1" })),
    ).toEqual({ kind: "silent_exit", episode: "e1" });
    expect(dismissibleFlag(hold({ kind: "flag", flagKind: "silent_exit" }))).toBeNull();
    expect(dismissibleFlag(hold({ kind: "todo", flagKind: "quiet", flagEpisode: "e" }))).toBeNull();
  });

  it("finds the open flag for a thread, kind and todo", () => {
    const flags = [
      flag({ episode: "e1", detail: { todoId: "a" } }),
      flag({ episode: "e2", detail: { todoId: "b" } }),
      flag({ episode: "e3", threadId: "member" as never }),
    ];
    expect(findFlag(flags, { threadId: "root", kind: "needs_recheck", todoId: "b" })?.episode).toBe(
      "e2",
    );
    expect(findFlag(flags, { threadId: "member", kind: "needs_recheck" })?.episode).toBe("e3");
    expect(findFlag(flags, { threadId: "root", kind: "quiet" })).toBeUndefined();
    expect(
      findFlag(flags, { threadId: "root", kind: "needs_recheck", todoId: "z" }),
    ).toBeUndefined();
  });
});

describe("journal thread links", () => {
  const env = "environment-local" as EnvironmentId;
  const other = "environment-other" as EnvironmentId;
  const encodedId =
    "thread:delegated-task:command%3Amcp%3Aabc%3Adelegate-task%3Aumcode-1" as ThreadId;
  const decodedId = "thread:delegated-task:command:mcp:abc:delegate-task:umcode-1" as ThreadId;
  const v2 = (environmentId: EnvironmentId, threadId: ThreadId) =>
    `t3-thread://v2/${environmentId}/${threadId}`;
  const link = (threadId: ThreadId, environmentId: EnvironmentId | null = env): ThreadLink => ({
    environmentId,
    threadId,
  });

  describe("splitThreadLinkSegments", () => {
    it("returns plain text as a single segment", () => {
      expect(splitThreadLinkSegments("owner ended completed")).toEqual([
        { kind: "text", text: "owner ended completed" },
      ]);
    });

    it("splits a server-emitted autolink out of its sentence, keeping the literal id", () => {
      const text = `owner <${v2(env, encodedId)}> ended completed`;
      expect(splitThreadLinkSegments(text)).toEqual([
        { kind: "text", text: "owner " },
        { kind: "thread", link: link(encodedId), label: undefined },
        { kind: "text", text: " ended completed" },
      ]);
    });

    it("keeps a markdown link's own label", () => {
      expect(
        splitThreadLinkSegments(`see ${formatThreadLink(link("t-1" as ThreadId), "Old")}`),
      ).toEqual([
        { kind: "text", text: "see " },
        { kind: "thread", link: link("t-1" as ThreadId), label: "Old" },
      ]);
    });

    it("splits several links in one line", () => {
      const text = `<${v2(env, "a" as ThreadId)}> then <${v2(env, "b" as ThreadId)}>`;
      expect(splitThreadLinkSegments(text).map((segment) => segment.kind)).toEqual([
        "thread",
        "text",
        "thread",
      ]);
    });

    it("leaves a code-spanned link as literal text", () => {
      const text = `run \`<${v2(env, "a" as ThreadId)}>\` now`;
      expect(splitThreadLinkSegments(text)).toEqual([{ kind: "text", text }]);
    });

    it("survives text that already holds the sentinel", () => {
      const text = `\u0000t3tl <${v2(env, "a" as ThreadId)}> \u0000t3tlx`;
      expect(splitThreadLinkSegments(text)).toEqual([
        { kind: "text", text: "\u0000t3tl " },
        { kind: "thread", link: link("a" as ThreadId), label: undefined },
        { kind: "text", text: " \u0000t3tlx" },
      ]);
    });
  });

  describe("resolveJournalThreadLink", () => {
    it("matches the id as written first", () => {
      const titles = new Map([
        [encodedId, "Written"],
        [decodedId, "Decoded"],
      ]);
      expect(resolveJournalThreadLink(link(encodedId), undefined, env, titles)).toEqual({
        threadRef: { environmentId: env, threadId: encodedId },
        label: "Written",
      });
    });

    it("falls back to the percent-decoded id", () => {
      expect(
        resolveJournalThreadLink(
          link(encodedId),
          undefined,
          env,
          new Map([[decodedId, "Decoded"]]),
        ),
      ).toEqual({ threadRef: { environmentId: env, threadId: decodedId }, label: "Decoded" });
    });

    it("lets the live title override a stale label", () => {
      expect(
        resolveJournalThreadLink(link("t-1" as ThreadId), "Old", env, new Map([["t-1", "Live"]])),
      ).toMatchObject({ label: "Live" });
    });

    it("falls back to the markdown label, then to Agent", () => {
      const titles = new Map<string, string>();
      expect(resolveJournalThreadLink(link("t-1" as ThreadId), " Old ", env, titles)).toEqual({
        threadRef: { environmentId: env, threadId: "t-1" },
        label: "Old",
      });
      expect(resolveJournalThreadLink(link("t-1" as ThreadId), undefined, env, titles).label).toBe(
        "Agent",
      );
    });

    it("ignores a blank title", () => {
      expect(
        resolveJournalThreadLink(link("t-1" as ThreadId), "Old", env, new Map([["t-1", "  "]]))
          .label,
      ).toBe("Old");
    });

    it("uses the shown environment for a v1 link", () => {
      expect(
        resolveJournalThreadLink(
          link("t-1" as ThreadId, null),
          undefined,
          env,
          new Map([["t-1", "T"]]),
        ),
      ).toEqual({ threadRef: { environmentId: env, threadId: "t-1" }, label: "T" });
    });

    it("keeps a cross-environment link's own environment and never reads local titles", () => {
      expect(
        resolveJournalThreadLink(
          link("t-1" as ThreadId, other),
          undefined,
          env,
          new Map([["t-1", "Local"]]),
        ),
      ).toEqual({ threadRef: { environmentId: other, threadId: "t-1" }, label: "Agent" });
    });
  });
});
