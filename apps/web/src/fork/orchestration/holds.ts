/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import type { EnvironmentId, ScopedThreadRef, ThreadId } from "@t3tools/contracts";
import {
  hasThreadLinks,
  replaceThreadLinks,
  threadLinkCandidates,
  type ThreadLink,
} from "@t3tools/shared/threadLinks";

import type { FlagView, HoldItem, HoldsView, TodoItem, TreeFlag } from "./wire";

const isOpenTodo = (todo: TodoItem) => todo.status === "pending" || todo.status === "in_progress";

const byRecency = (a: TodoItem, b: TodoItem) =>
  (b.closedAt ?? b.updatedAt).localeCompare(a.closedAt ?? a.updatedAt);

/** The shown thread's todos: open ones in list order, then closed ones newest first. */
export function todosForThread(todos: ReadonlyArray<TodoItem>, threadId: string) {
  const own = todos.filter((todo) => todo.threadId === threadId);
  return {
    open: own.filter(isOpenTodo).toSorted((a, b) => a.sortKey - b.sortKey),
    closed: own.filter((todo) => !isOpenTodo(todo)).toSorted(byRecency),
  };
}

export const checklistProgress = (todo: TodoItem) =>
  todo.checklist.length === 0
    ? null
    : `${todo.checklist.filter((item) => item.done).length}/${todo.checklist.length}`;

/** The last five journal lines, oldest first. */
export const recentJournal = (todo: TodoItem) => todo.journal.slice(-5);

type JournalSegment =
  | { readonly kind: "text"; readonly text: string }
  | { readonly kind: "thread"; readonly link: ThreadLink; readonly label: string | undefined };

/** A journal line split into plain text and the thread links outside code spans. */
export function splitThreadLinkSegments(text: string): ReadonlyArray<JournalSegment> {
  if (!hasThreadLinks(text)) return [{ kind: "text", text }];
  let sentinel = "\u0000t3tl";
  while (text.includes(sentinel)) sentinel += "x";
  const links: Array<{ link: ThreadLink; label: string | undefined }> = [];
  const rewritten = replaceThreadLinks(text, (link, label) => {
    links.push({ link, label });
    return sentinel;
  });
  if (links.length === 0) return [{ kind: "text", text }];
  const segments: Array<JournalSegment> = [];
  rewritten.split(sentinel).forEach((part, index) => {
    if (part !== "") segments.push({ kind: "text", text: part });
    const found = links[index];
    if (found !== undefined) segments.push({ kind: "thread", ...found });
  });
  return segments;
}

/** The thread a journal link opens and its chip label: the live title when known, else the link's own label. */
export function resolveJournalThreadLink(
  link: ThreadLink,
  label: string | undefined,
  shownEnvironmentId: EnvironmentId,
  threadTitles: ReadonlyMap<string, string>,
): { readonly threadRef: ScopedThreadRef; readonly label: string } {
  const candidates = threadLinkCandidates(link, shownEnvironmentId);
  if (link.environmentId === null || link.environmentId === shownEnvironmentId) {
    for (const candidate of candidates) {
      const title = threadTitles.get(candidate.threadId)?.trim();
      if (title) return { threadRef: candidate, label: title };
    }
  }
  return { threadRef: candidates[0]!, label: label?.trim() || "Agent" };
}

/** What the Todos tab counts: the shown thread's open todos plus every open flag. */
export const todosBadgeCount = (
  todos: ReadonlyArray<TodoItem>,
  flags: ReadonlyArray<FlagView>,
  threadId: string,
) => todos.filter((todo) => todo.threadId === threadId && isOpenTodo(todo)).length + flags.length;

const quietElapsedMs = (
  flag: { readonly sinceAt?: number; readonly sinceMs?: number },
  nowMs: number,
) => (flag.sinceAt !== undefined ? Math.max(0, nowMs - flag.sinceAt) : flag.sinceMs);

const quietMinutes = (sinceMs: number | undefined) =>
  sinceMs === undefined ? "" : ` ${Math.max(1, Math.round(sinceMs / 60_000))}m`;

const quietLabel = (
  flag: { readonly sinceAt?: number; readonly sinceMs?: number; readonly bgUnknown?: true },
  nowMs: number,
) =>
  `Quiet${quietMinutes(quietElapsedMs(flag, nowMs))}${flag.bgUnknown === true ? " · background unknown" : ""}`;

type FlagText = Pick<TreeFlag, "kind" | "sinceAt" | "sinceMs" | "bgUnknown" | "tokens" | "items">;

const bloatLabel = (flag: FlagText) =>
  [
    "Bloated",
    flag.tokens === undefined ? null : `${Math.round(flag.tokens / 1000)}k tokens`,
    flag.items === undefined ? null : `${flag.items} items`,
  ]
    .filter((part) => part !== null)
    .join(" · ");

export const flagLabelAt = (flag: FlagText, nowMs: number) =>
  flag.kind === "silent_exit"
    ? "Silent exit"
    : flag.kind === "needs_recheck"
      ? "Needs recheck"
      : flag.kind === "worker_bloat"
        ? bloatLabel(flag)
        : quietLabel(flag, nowMs);

interface HoldSection {
  readonly id: "running" | "waiting";
  readonly title: string;
  readonly items: ReadonlyArray<HoldItem>;
}

export const holdSections = (holds: HoldsView): ReadonlyArray<HoldSection> => [
  { id: "running", title: "Actively running", items: holds.running },
  {
    id: "waiting",
    title: "Waiting / owes work",
    items: [
      ...holds.waiting.filter((item) => item.kind === "plan_decision"),
      ...holds.waiting.filter((item) => item.kind !== "plan_decision"),
    ],
  },
];

export const planBadgeCount = (holds: HoldsView | undefined): number =>
  holds === undefined
    ? 0
    : holds.running.filter((item) => item.kind === "plan_decision").length +
      holds.waiting.filter((item) => item.kind === "plan_decision").length;

export const holdBadgeLabel = (item: HoldItem): string | null =>
  item.kind === "plan_decision" ? "Plan decision" : null;

type HoldTarget =
  | { readonly _tag: "link"; readonly url: string }
  | { readonly _tag: "scripts" }
  | { readonly _tag: "plan" }
  | { readonly _tag: "thread"; readonly threadId: ThreadId }
  | { readonly _tag: "none" };

/** Where a click on a hold row goes: a PR opens its link, a script run the Scripts tab, a plan decision the Plan tab, anything else its thread. */
export function holdTarget(item: HoldItem): HoldTarget {
  if (item.url !== undefined) return { _tag: "link", url: item.url };
  if (item.scriptRunId !== undefined) return { _tag: "scripts" };
  if (item.kind === "plan_decision" || item.planDecisionId !== undefined) return { _tag: "plan" };
  if (item.threadId !== null) return { _tag: "thread", threadId: item.threadId };
  return { _tag: "none" };
}

export const dismissibleFlag = (item: HoldItem) =>
  item.kind === "flag" && item.flagKind !== undefined && item.flagEpisode !== undefined
    ? { kind: item.flagKind, episode: item.flagEpisode }
    : null;

/** The open flag behind a tree badge or a todo's recheck mark, when the server listed one. */
export const findFlag = (
  flags: ReadonlyArray<FlagView>,
  match: { readonly threadId: string; readonly kind: FlagView["kind"]; readonly todoId?: string },
) =>
  flags.find(
    (flag) =>
      flag.threadId === match.threadId &&
      flag.kind === match.kind &&
      (match.todoId === undefined || flag.detail.todoId === match.todoId),
  );
