import { ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { formatUnparkText } from "../fronts/summary.ts";
import { liveDelegation } from "./agentPolicy.ts";
import * as Bus from "./bus.ts";
import type { OrchStore, OrchStoreError, OutboxRow } from "./store.ts";
import { isHandedUpTombstone, isOpenTodo, type FlagRow, type TodoRow } from "./todoStore.ts";
import { refusalText } from "./visibility.ts";
import {
  TODO_JOURNAL_LIMIT,
  TODO_OPEN_LIMIT,
  type TodoActor,
  type TodoChecklistItem,
  type TodoFrontState,
  type TodoItem,
  type TodoOpenCount,
  type TodosToolInput,
} from "./wire.ts";

const TODO_FRONTS_LIMIT = 50;

export class TodoNotFound extends Schema.TaggedError<TodoNotFound>()("TodoNotFound", {
  todoId: Schema.String,
}) {}

export class TodoStale extends Schema.TaggedError<TodoStale>()("TodoStale", {
  currentRevision: Schema.Int,
}) {}

export class TodoInvalid extends Schema.TaggedError<TodoInvalid>()("TodoInvalid", {
  message: Schema.String,
}) {}

export class TodoLimit extends Schema.TaggedError<TodoLimit>()("TodoLimit", {
  limit: Schema.Int,
  what: Schema.Literals(["todos", "fronts"]),
}) {}

type Store = OrchStore["Service"];

const now = Effect.map(DateTime.now, DateTime.formatIso);

export const slugFromTitle = (title: string, fallback = "todo"): string => {
  const slug = title
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 48)
    .replace(/-+$/g, "");
  return slug === "" ? fallback : slug;
};

export const withJournal = (
  journal: ReadonlyArray<{ readonly at: string; readonly by: TodoActor; readonly text: string }>,
  at: string,
  by: TodoActor,
  text: string,
) => [...journal, { at, by, text }].slice(-TODO_JOURNAL_LIMIT);

const normalizeChecklist = (
  items: ReadonlyArray<{ readonly id?: string; readonly text: string; readonly done: boolean }>,
): ReadonlyArray<TodoChecklistItem> => {
  const used = new Set(items.flatMap((item) => (item.id === undefined ? [] : [item.id])));
  let next = 1;
  return items.map((item) => {
    if (item.id !== undefined) return { id: item.id, text: item.text, done: item.done };
    while (used.has(`c${next}`)) next++;
    const id = `c${next++}`;
    used.add(id);
    return { id, text: item.text, done: item.done };
  });
};

export const recheckKey = (threadId: string, todoId: string) => `${threadId}\u0000${todoId}`;

export const recheckSet = (flags: ReadonlyArray<FlagRow>): ReadonlySet<string> =>
  new Set(
    flags.flatMap((flag) =>
      flag.kind === "needs_recheck" && flag.detail.todoId !== undefined
        ? [recheckKey(flag.threadId, flag.detail.todoId)]
        : [],
    ),
  );

export const todoView = (row: TodoRow, recheck: ReadonlySet<string> = new Set()): TodoItem => ({
  threadId: ThreadId.make(row.threadId),
  id: row.id,
  title: row.title,
  status: row.status,
  front:
    row.frontState === null
      ? null
      : { state: row.frontState, why: row.why ?? "", unparkCondition: row.unparkCondition ?? "" },
  doneCondition: row.doneCondition,
  ref: row.ref,
  ownerThreadId: row.ownerThreadId === null ? null : ThreadId.make(row.ownerThreadId),
  originThreadId: ThreadId.make(row.originThreadId),
  checklist: row.checklist,
  journal: row.journal,
  sortKey: row.sortKey,
  revision: row.revision,
  createdAt: row.createdAt,
  updatedAt: row.updatedAt,
  closedAt: row.closedAt,
  closedBy: row.closedBy,
  handedUpFrom: row.handedUpFrom === null ? null : ThreadId.make(row.handedUpFrom),
  ...(recheck.has(recheckKey(row.threadId, row.id)) ? { needsRecheck: true as const } : {}),
});

export const openCountOf = (
  rows: ReadonlyArray<TodoRow>,
  live: { readonly runningDelegates: number; readonly watchedPullRequests: number },
): TodoOpenCount => {
  const open = rows.filter(isOpenTodo);
  const parked = open.filter((row) => row.frontState === "parked").length;
  const needsOwner = open.filter((row) => row.frontState === "needs_owner").length;
  const plain = open.filter((row) => row.frontState === null);
  const pending = plain.filter((row) => row.status === "pending").length;
  const inProgress = plain.length - pending;
  return {
    total:
      live.runningDelegates + live.watchedPullRequests + parked + needsOwner + pending + inProgress,
    runningDelegates: live.runningDelegates,
    watchedPullRequests: live.watchedPullRequests,
    parked,
    needsOwner,
    pending,
    inProgress,
  };
};

const rootOf = Effect.fn("OrchTodos.rootOf")(function* (store: Store, threadId: string) {
  const member = yield* store.getMember(threadId);
  if (member !== null) return member.rootThreadId;
  const mode = yield* store.getMode(threadId);
  return mode === null ? null : threadId;
});

export const publishTodoChange = Effect.fn("OrchTodos.publish")(function* (
  store: Store,
  threadId: string,
) {
  const root = yield* rootOf(store, threadId);
  if (root === null) return;
  Bus.publish({ type: "ops", rootThreadId: root, sections: ["todos", "holds", "flags", "tree"] });
  Bus.publish({ type: "summary", rootThreadId: root });
});

const movedTouched = (flag: FlagRow, rows: ReadonlyMap<string, TodoRow | null>) =>
  (flag.detail.moved ?? []).every((moved) => {
    const row = rows.get(recheckKey(moved.threadId, moved.id));
    return row === null || row === undefined ? true : row.revision > moved.revision;
  });

const clearFlagsAfterAgentWrite = Effect.fn("OrchTodos.clearFlagsAfterAgentWrite")(function* (
  store: Store,
  threadId: string,
  todoIds: ReadonlyArray<string>,
  options?: { readonly requireMatchedMoved?: boolean },
) {
  const touchedIds = new Set(todoIds);
  for (const todoId of todoIds) {
    yield* store.todos.clearFlags({ threadId, kind: "needs_recheck", todoId });
  }
  for (const flag of yield* store.todos.silentExitsFor(threadId)) {
    const movedList = flag.detail.moved ?? [];
    if (
      options?.requireMatchedMoved === true &&
      !movedList.some((moved) => moved.threadId === threadId && touchedIds.has(moved.id))
    ) {
      continue;
    }
    const rows = new Map<string, TodoRow | null>();
    for (const moved of movedList) {
      rows.set(
        recheckKey(moved.threadId, moved.id),
        yield* store.todos.get(moved.threadId, moved.id),
      );
    }
    if (movedTouched(flag, rows)) {
      yield* store.todos.clearFlags({
        threadId: flag.threadId,
        kind: flag.kind,
        episode: flag.episode,
      });
    }
  }
});

/** Runs after any agent write to a list: clears restart markers and silent exits the parent has now handled. */
export const afterAgentWrite = Effect.fn("OrchTodos.afterAgentWrite")(function* (
  store: Store,
  threadId: string,
  todoIds: ReadonlyArray<string>,
) {
  yield* clearFlagsAfterAgentWrite(store, threadId, todoIds);
  yield* publishTodoChange(store, threadId);
});

const blank = (
  threadId: string,
  id: string,
  title: string,
  at: string,
  sortKey: number,
): TodoRow => ({
  threadId,
  id,
  title,
  status: "pending",
  frontState: null,
  why: null,
  unparkCondition: null,
  doneCondition: null,
  ref: null,
  ownerThreadId: null,
  originThreadId: threadId,
  checklist: [],
  journal: [],
  sortKey,
  revision: 0,
  createdAt: at,
  updatedAt: at,
  closedAt: null,
  closedBy: null,
  closeReason: null,
  lastFrontState: null,
  handedUpFrom: null,
});

const reopened = (row: TodoRow): TodoRow => ({
  ...row,
  status: "pending",
  closedAt: null,
  closedBy: null,
  closeReason: null,
});

const closed = (
  row: TodoRow,
  status: "done" | "dropped",
  by: TodoActor,
  reason: string | null,
  at: string,
): TodoRow => ({
  ...row,
  status,
  closedAt: at,
  closedBy: by,
  closeReason: reason,
  frontState: null,
  lastFrontState: row.frontState ?? row.lastFrontState,
});

export const SUPERSEDED = "superseded by a later change";

/** Writes `next` as the row's next revision and bumps the list revision; call inside the todo lock and a transaction. */
const commit = Effect.fn("OrchTodos.commit")(function* (store: Store, next: TodoRow, at: string) {
  const row: TodoRow = { ...next, revision: next.revision + 1, updatedAt: at };
  // An unpark note is only true while the todo stays open and off the fronts; re-parking or closing voids it.
  if (!isOpenTodo(row) || row.frontState !== null) {
    yield* store.todos.abandonUnpark(row.threadId, row.id, SUPERSEDED);
  }
  yield* store.todos.write(row);
  yield* store.todos.bump(row.threadId);
  return row;
});

const ensureCapacity = Effect.fn("OrchTodos.ensureCapacity")(function* (
  store: Store,
  threadId: string,
  opening: boolean,
  fronting: boolean,
) {
  const counts = yield* store.todos.openCounts(threadId);
  if (opening && counts.open >= TODO_OPEN_LIMIT) {
    return yield* new TodoLimit({ limit: TODO_OPEN_LIMIT, what: "todos" });
  }
  if (fronting && counts.fronts >= TODO_FRONTS_LIMIT) {
    return yield* new TodoLimit({ limit: TODO_FRONTS_LIMIT, what: "fronts" });
  }
});

const locked = <A, E>(
  store: Store,
  threadId: string,
  todoId: string,
  effect: Effect.Effect<A, E>,
) => store.withTodoLock(threadId, todoId, store.transaction(effect));

const REVIVED = "revived by the agent";

/** Reopens a closed row for an agent write as a fresh item: cap check, and its pending unpark notes are abandoned. */
const revive = Effect.fn("OrchTodos.revive")(function* (
  store: Store,
  row: TodoRow,
  fronting: boolean,
) {
  yield* ensureCapacity(store, row.threadId, true, fronting);
  yield* store.todos.abandonUnpark(row.threadId, row.id, REVIVED);
  return {
    ...reopened(row),
    lastFrontState: null,
    handedUpFrom: null,
    ownerThreadId: null,
  } satisfies TodoRow;
});

export interface FrontInput {
  readonly state: TodoFrontState;
  readonly why: string;
  readonly unparkCondition: string;
}

export interface UpsertInput {
  readonly id: string;
  readonly title: string | undefined;
  readonly status?: TodoRow["status"] | undefined;
  readonly doneCondition?: string | null | undefined;
  readonly ref?: string | null | undefined;
  readonly checklist?: TodosToolInput["checklist"];
  readonly front?: FrontInput | undefined;
}

const OWNER_FRONT_REFUSAL =
  "Only root and depth-1 leads raise owner fronts; ask your parent with t3_orch_ask_parent. Park it with front parked if it waits on something else.";

export interface OwnerFrontOptions {
  readonly requireEnabledTree?: boolean;
}

/** Only the root and depth-1 leads raise owner fronts; non-tree writes pass unless the caller requires an enabled tree. */
const refuseOwnerFront = Effect.fn("OrchTodos.refuseOwnerFront")(function* (
  store: Store,
  threadId: string,
  state: TodoFrontState,
  options?: OwnerFrontOptions,
) {
  if (state !== "needs_owner") return;
  const row = yield* store.getMember(threadId);
  const subject =
    row === null || row.deletedAt !== null
      ? ({ rootThreadId: threadId, kind: "root", depth: 0, roleSlug: null } as const)
      : {
          rootThreadId: row.rootThreadId,
          kind: row.kind,
          depth: row.depth,
          roleSlug: row.roleSlug,
        };
  const live = yield* liveDelegation(store, subject);
  if (live === null) {
    if (options?.requireEnabledTree === true) {
      return yield* new TodoInvalid({ message: refusalText("t3_todos") });
    }
    return;
  }
  if (!live.canAskUser) return yield* new TodoInvalid({ message: OWNER_FRONT_REFUSAL });
});

/** Creates or edits a todo; a closed one is revived (the fronts rule). `front` makes or keeps it a front. */
export const upsertTodo = (
  store: Store,
  threadId: string,
  input: UpsertInput,
  options?: OwnerFrontOptions,
) =>
  locked(
    store,
    threadId,
    input.id,
    Effect.gen(function* () {
      const closing = input.status === "done" || input.status === "dropped";
      if (closing && input.front !== undefined) {
        return yield* new TodoInvalid({
          message: "Cannot set a front on a closed todo.",
        });
      }
      if (input.front !== undefined)
        yield* refuseOwnerFront(store, threadId, input.front.state, options);
      const at = yield* now;
      const existing = yield* store.todos.get(threadId, input.id);
      const fronting = input.front !== undefined && !closing;
      let base: TodoRow;
      if (existing === null) {
        if (input.title === undefined) {
          return yield* new TodoInvalid({
            message: `No todo "${input.id}"; upsert needs a title to create it.`,
          });
        }
        if (!closing) yield* ensureCapacity(store, threadId, true, fronting);
        base = blank(threadId, input.id, input.title, at, yield* store.todos.nextSortKey(threadId));
      } else if (isHandedUpTombstone(existing)) {
        if (input.title === undefined) {
          return yield* new TodoInvalid({
            message: `No todo "${input.id}"; upsert needs a title to create it.`,
          });
        }
        if (!closing) yield* ensureCapacity(store, threadId, true, fronting);
        yield* store.todos.abandonUnpark(threadId, input.id, REVIVED);
        base = {
          ...blank(threadId, input.id, input.title, at, yield* store.todos.nextSortKey(threadId)),
          revision: existing.revision,
        };
      } else if (!isOpenTodo(existing)) {
        base = closing ? reopened(existing) : yield* revive(store, existing, fronting);
      } else {
        if (fronting && existing.frontState === null) {
          yield* ensureCapacity(store, threadId, false, true);
        }
        base = existing;
      }
      const drafted: TodoRow = {
        ...base,
        title: input.title ?? base.title,
        status: input.status ?? base.status,
        doneCondition: input.doneCondition === undefined ? base.doneCondition : input.doneCondition,
        ref: input.ref === undefined ? base.ref : input.ref,
        checklist:
          input.checklist === undefined ? base.checklist : normalizeChecklist(input.checklist),
        ...(input.front === undefined
          ? {}
          : {
              frontState: input.front.state,
              why: input.front.why,
              unparkCondition: input.front.unparkCondition,
            }),
      };
      const next = closing ? closed(drafted, input.status, "agent", null, at) : drafted;
      return yield* commit(store, next, at);
    }),
  );

const requireRow = Effect.fn("OrchTodos.requireRow")(function* (
  store: Store,
  threadId: string,
  id: string,
) {
  const row = yield* store.todos.get(threadId, id);
  if (row === null || isHandedUpTombstone(row)) return yield* new TodoNotFound({ todoId: id });
  return row;
});

export const setStatus = (store: Store, threadId: string, id: string, status: TodoRow["status"]) =>
  locked(
    store,
    threadId,
    id,
    Effect.gen(function* () {
      const at = yield* now;
      const row = yield* requireRow(store, threadId, id);
      if (status === "done" || status === "dropped") {
        if (!isOpenTodo(row) && row.status === status) return row;
        const base = isOpenTodo(row) ? row : reopened(row);
        return yield* commit(store, closed(base, status, "agent", null, at), at);
      }
      const base = isOpenTodo(row) ? row : yield* revive(store, row, false);
      return yield* commit(store, { ...base, status }, at);
    }),
  );

export const setFront = (
  store: Store,
  threadId: string,
  id: string,
  front: FrontInput | null,
  options?: OwnerFrontOptions,
) =>
  locked(
    store,
    threadId,
    id,
    Effect.gen(function* () {
      if (front !== null) yield* refuseOwnerFront(store, threadId, front.state, options);
      const at = yield* now;
      const row = yield* requireRow(store, threadId, id);
      if (!isOpenTodo(row)) {
        return yield* new TodoInvalid({
          message: `Todo "${id}" is closed; reopen it before you change its front.`,
        });
      }
      if (front === null) {
        if (row.frontState === null) return row;
        return yield* commit(
          store,
          { ...row, frontState: null, lastFrontState: row.frontState },
          at,
        );
      }
      if (row.frontState === null) yield* ensureCapacity(store, threadId, false, true);
      return yield* commit(
        store,
        { ...row, frontState: front.state, why: front.why, unparkCondition: front.unparkCondition },
        at,
      );
    }),
  );

export const assignTodo = (
  store: Store,
  threadId: string,
  id: string,
  ownerThreadId: string | null,
) =>
  locked(
    store,
    threadId,
    id,
    Effect.gen(function* () {
      const at = yield* now;
      const row = yield* requireRow(store, threadId, id);
      if (!isOpenTodo(row)) {
        return yield* new TodoInvalid({
          message: `Todo "${id}" is closed; only open todos can be assigned.`,
        });
      }
      if (row.ownerThreadId === ownerThreadId) return row;
      return yield* commit(store, { ...row, ownerThreadId }, at);
    }),
  );

export const logTodo = (store: Store, threadId: string, id: string, line: string) =>
  locked(
    store,
    threadId,
    id,
    Effect.gen(function* () {
      const at = yield* now;
      const row = yield* requireRow(store, threadId, id);
      return yield* commit(
        store,
        { ...row, journal: withJournal(row.journal, at, "agent", line) },
        at,
      );
    }),
  );

/** A todo is untouched while its newest journal line is still the system's handed-up note. */
export const handedUpUntouched = (row: TodoRow) => {
  const last = row.journal.at(-1);
  return last !== undefined && last.by === "system" && last.text.startsWith("handed up from ");
};

const ACKNOWLEDGED = "acknowledged handed-up todo";

const withSortedTodoLocks = <A, E>(
  store: Store,
  threadId: string,
  ids: ReadonlyArray<string>,
  effect: Effect.Effect<A, E>,
): Effect.Effect<A, E> =>
  ids.reduceRight((acc, id) => store.withTodoLock(threadId, id, acc), effect);

/** Marks handed-up todos as seen without changing status; `ids` scopes it, omitted means every untouched one. */
export const ackHandedUp = Effect.fn("OrchTodos.ackHandedUp")(function* (
  store: Store,
  threadId: string,
  ids: ReadonlyArray<string> | undefined,
) {
  const targets = new Set<string>();
  if (ids === undefined) {
    for (const row of yield* store.todos.list(threadId)) {
      if (isOpenTodo(row) && handedUpUntouched(row)) targets.add(row.id);
    }
  } else {
    const seen = new Set<string>();
    for (const id of ids) {
      if (seen.has(id)) continue;
      seen.add(id);
      const row = yield* store.todos.get(threadId, id);
      if (row === null || isHandedUpTombstone(row)) {
        return yield* new TodoNotFound({ todoId: id });
      }
      if (isOpenTodo(row) && handedUpUntouched(row)) targets.add(id);
    }
  }
  if (targets.size === 0) return [];
  const orderedIds = [...targets].sort();
  const acked = yield* withSortedTodoLocks(
    store,
    threadId,
    orderedIds,
    store.transaction(
      Effect.gen(function* () {
        const written: Array<TodoRow> = [];
        for (const id of orderedIds) {
          const row = yield* store.todos.get(threadId, id);
          if (row === null || !isOpenTodo(row) || !handedUpUntouched(row)) continue;
          const at = yield* now;
          written.push(
            yield* commit(
              store,
              { ...row, journal: withJournal(row.journal, at, "agent", ACKNOWLEDGED) },
              at,
            ),
          );
        }
        if (written.length > 0) {
          yield* clearFlagsAfterAgentWrite(
            store,
            threadId,
            written.map((row) => row.id),
            { requireMatchedMoved: true },
          );
        }
        return written;
      }),
    ),
  );
  if (acked.length > 0) yield* publishTodoChange(store, threadId);
  return acked;
});

/** The agent's retire of an open front (t3_fronts retire/remove); null when it is not an open front. */
export const retireFrontByAgent = (
  store: Store,
  threadId: string,
  id: string,
  reason: string | null,
) =>
  locked(
    store,
    threadId,
    id,
    Effect.gen(function* () {
      const at = yield* now;
      const row = yield* store.todos.get(threadId, id);
      if (row === null || !isOpenTodo(row) || row.frontState === null) return null;
      const next = closed(row, "done", "agent", reason, at);
      return yield* commit(
        store,
        {
          ...next,
          journal: withJournal(
            row.journal,
            at,
            "agent",
            `retired by agent: ${reason ?? "no reason given"}`,
          ),
        },
        at,
      );
    }),
  );

export type OwnerTodoAction = "unpark" | "retire" | "reopen" | "done";

export interface OwnerActionOutcome {
  readonly row: TodoRow;
  readonly replayed: boolean;
  readonly notify: OutboxRow | null;
  readonly threadRevision: number;
}

const OWNER_LINES: Record<OwnerTodoAction, string> = {
  unpark: "unparked by the owner",
  retire: "retired by the owner",
  reopen: "reopened by the owner",
  done: "marked done by the owner",
};

const lastOwnerLine = (row: TodoRow) => {
  const last = row.journal.at(-1);
  return last !== undefined && last.by === "owner" ? last.text : null;
};

const isUnparked = (row: TodoRow) =>
  isOpenTodo(row) && row.frontState === null && row.lastFrontState !== null;

const isReplay = (row: TodoRow, expected: number, action: OwnerTodoAction): boolean => {
  if (row.revision !== expected + 1) return false;
  switch (action) {
    case "retire":
      return row.status === "dropped" && row.closedBy === "owner" && row.closeReason === "retired";
    case "done":
      return row.status === "done" && row.closedBy === "owner" && row.closeReason === "done";
    case "reopen":
      return isOpenTodo(row) && lastOwnerLine(row) === OWNER_LINES.reopen;
    case "unpark":
      return (
        (isUnparked(row) && lastOwnerLine(row) === OWNER_LINES.unpark) ||
        (row.closedBy === "owner" && row.closeReason === "unparked")
      );
  }
};

const applicable = (row: TodoRow, action: OwnerTodoAction): boolean => {
  switch (action) {
    case "unpark":
      return isOpenTodo(row) && row.frontState !== null;
    case "retire":
    case "done":
      return isOpenTodo(row);
    case "reopen":
      return !isOpenTodo(row);
  }
};

const unparkIds = (threadId: string, todoId: string, fromRevision: number) => ({
  commandId: `fork-fronts-unpark:${threadId}:${todoId}:${fromRevision}`,
  messageId: `fork-fronts-unpark-message:${threadId}:${todoId}:${fromRevision}`,
  dedupeKey: `unpark:${threadId}:${todoId}:${fromRevision}`,
});

/** One owner action with replay recognition: the same POST repeated returns the stored outcome. */
export const ownerTodoAction = (
  store: Store,
  threadId: string,
  todoId: string,
  expected: number,
  action: OwnerTodoAction,
  notify: boolean,
): Effect.Effect<OwnerActionOutcome, TodoNotFound | TodoStale | TodoLimit | OrchStoreError> =>
  locked(
    store,
    threadId,
    todoId,
    Effect.gen(function* () {
      const row = yield* store.todos.get(threadId, todoId);
      if (row === null || isHandedUpTombstone(row)) return yield* new TodoNotFound({ todoId });
      if (row.revision === expected && applicable(row, action)) {
        const at = yield* now;
        const journal = withJournal(row.journal, at, "owner", OWNER_LINES[action]);
        let next: TodoRow;
        if (action === "unpark") {
          next = { ...row, frontState: null, lastFrontState: row.frontState, journal };
        } else if (action === "reopen") {
          yield* ensureCapacity(store, threadId, true, false);
          yield* store.todos.abandonUnpark(threadId, todoId, "reopened by the owner");
          next = { ...reopened(row), journal };
        } else {
          const reason = action === "retire" ? "retired" : "done";
          next = {
            ...closed(row, action === "retire" ? "dropped" : "done", "owner", reason, at),
            journal,
          };
        }
        const written = yield* commit(store, next, at);
        let note: OutboxRow | null = null;
        if (action === "unpark" && notify) {
          note = yield* store.enqueueOutbox({
            ...unparkIds(threadId, todoId, expected),
            threadId,
            kind: "unpark",
            subjectId: todoId,
            fromRevision: expected,
            title: row.title,
            text: formatUnparkText(row.title, row.unparkCondition ?? ""),
            createdBy: "user",
          });
        }
        return {
          row: written,
          replayed: false,
          notify: note,
          threadRevision: yield* store.threadRevision(threadId),
        };
      }
      if (isReplay(row, expected, action)) {
        return {
          row,
          replayed: true,
          notify:
            action === "unpark" ? yield* store.todos.unparkNote(threadId, todoId, expected) : null,
          threadRevision: yield* store.threadRevision(threadId),
        };
      }
      // Superseding writes abandon pending notes, so a pending one still belongs to this unparked generation.
      if (action === "unpark" && row.revision > expected && isUnparked(row)) {
        const note = yield* store.todos.unparkNote(threadId, todoId, expected);
        if (note !== null && note.state === "pending") {
          return {
            row,
            replayed: true,
            notify: note,
            threadRevision: yield* store.threadRevision(threadId),
          };
        }
      }
      return yield* new TodoStale({ currentRevision: row.revision });
    }),
  );

/** Drops every open todo of a deleted thread and clears its flags. */
export const dropDeletedThread = Effect.fn("OrchTodos.dropDeletedThread")(function* (
  store: Store,
  threadId: string,
) {
  const at = yield* now;
  for (const row of yield* store.todos.list(threadId)) {
    yield* store.todos.abandonUnpark(threadId, row.id, "thread deleted");
    const next = closed(row, "dropped", "system", "thread deleted", at);
    yield* store.todos.write({
      ...next,
      revision: row.revision + 1,
      updatedAt: at,
      journal: withJournal(row.journal, at, "system", "thread deleted"),
    });
  }
  yield* store.todos.clearFlags({ threadId });
});
