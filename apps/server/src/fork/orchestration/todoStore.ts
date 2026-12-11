import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";

import type { OrchStoreError, OutboxDb, OutboxRow } from "./store.ts";
import type {
  FlagKind,
  TodoActor,
  TodoChecklistItem,
  TodoFrontState,
  TodoJournalEntry,
  TodoStatus,
} from "./wire.ts";

export const TODO_MIGRATION: ReadonlyArray<string> = [
  `CREATE TABLE fork_orch_todos (
    thread_id        TEXT NOT NULL,
    id               TEXT NOT NULL CHECK (id GLOB '[a-z0-9]*' AND length(id) <= 48),
    title            TEXT NOT NULL,
    status           TEXT NOT NULL CHECK (status IN ('pending','in_progress','done','dropped')),
    front_state      TEXT CHECK (front_state IN ('parked','needs_owner')),
    why              TEXT,
    unpark_condition TEXT,
    done_condition   TEXT,
    ref              TEXT,
    owner_thread_id  TEXT,
    origin_thread_id TEXT NOT NULL,
    checklist_json   TEXT NOT NULL DEFAULT '[]',
    journal_json     TEXT NOT NULL DEFAULT '[]',
    sort_key         INTEGER NOT NULL,
    revision         INTEGER NOT NULL,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    closed_at        TEXT,
    closed_by        TEXT CHECK (closed_by IN ('agent','owner','system')),
    close_reason     TEXT,
    last_front_state TEXT CHECK (last_front_state IN ('parked','needs_owner')),
    handed_up_from   TEXT,
    PRIMARY KEY (thread_id, id),
    CHECK (front_state IS NULL OR (why IS NOT NULL AND unpark_condition IS NOT NULL)),
    CHECK (front_state IS NULL OR status IN ('pending','in_progress')),
    CHECK ((status IN ('done','dropped')) = (closed_at IS NOT NULL)),
    CHECK ((closed_at IS NULL) = (closed_by IS NULL))
  )`,
  `CREATE INDEX fork_orch_todos_open ON fork_orch_todos (thread_id, sort_key) WHERE status IN ('pending','in_progress')`,
  `CREATE INDEX fork_orch_todos_owner ON fork_orch_todos (owner_thread_id) WHERE owner_thread_id IS NOT NULL AND status IN ('pending','in_progress')`,
  `CREATE TABLE fork_orch_flags (
    thread_id   TEXT NOT NULL,
    kind        TEXT NOT NULL CHECK (kind IN ('silent_exit','quiet','needs_recheck')),
    episode     TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    raised_at   TEXT NOT NULL,
    cleared_at  TEXT,
    notified_at TEXT,
    PRIMARY KEY (thread_id, kind, episode)
  )`,
  `CREATE INDEX fork_orch_flags_open ON fork_orch_flags (thread_id) WHERE cleared_at IS NULL`,
];

export const WORKER_BLOAT_MIGRATION: ReadonlyArray<string> = [
  `CREATE TABLE fork_orch_flags_v11 (
    thread_id   TEXT NOT NULL,
    kind        TEXT NOT NULL CHECK (kind IN ('silent_exit','quiet','needs_recheck','worker_bloat')),
    episode     TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    raised_at   TEXT NOT NULL,
    cleared_at  TEXT,
    notified_at TEXT,
    PRIMARY KEY (thread_id, kind, episode)
  )`,
  `INSERT INTO fork_orch_flags_v11 (thread_id, kind, episode, detail_json, raised_at, cleared_at, notified_at)
    SELECT thread_id, kind, episode, detail_json, raised_at, cleared_at, notified_at FROM fork_orch_flags`,
  `DROP TABLE fork_orch_flags`,
  `ALTER TABLE fork_orch_flags_v11 RENAME TO fork_orch_flags`,
  `CREATE INDEX fork_orch_flags_open ON fork_orch_flags (thread_id) WHERE cleared_at IS NULL`,
  `CREATE TABLE fork_orch_outbox_v11 (
    command_id       TEXT PRIMARY KEY,
    message_id       TEXT NOT NULL,
    thread_id        TEXT NOT NULL,
    kind             TEXT NOT NULL CHECK (kind IN ('unpark','bubble_up','quiet','silent_exit','ancestor_cancel','failover','achat','plan_decision','parent_question','question_answer','mode_enabled','worker_bloat')),
    dedupe_key       TEXT NOT NULL UNIQUE,
    subject_id       TEXT,
    from_revision    INTEGER,
    title            TEXT,
    text             TEXT NOT NULL,
    created_by       TEXT NOT NULL CHECK (created_by IN ('user','agent')),
    state            TEXT NOT NULL CHECK (state IN ('pending','sent','abandoned')),
    delivery         TEXT CHECK (delivery IN ('started','queued','steered','restarted','inline')),
    last_error       TEXT,
    attempts         INTEGER NOT NULL DEFAULT 0,
    next_at          TEXT NOT NULL,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    binding_revision INTEGER,
    CHECK (kind <> 'unpark' OR (subject_id IS NOT NULL AND from_revision IS NOT NULL AND title IS NOT NULL)),
    CHECK (kind <> 'plan_decision' OR (subject_id IS NOT NULL AND from_revision IS NOT NULL)),
    CHECK (kind NOT IN ('parent_question','question_answer') OR subject_id IS NOT NULL)
  )`,
  `INSERT INTO fork_orch_outbox_v11 (
    command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title, text,
    created_by, state, delivery, last_error, attempts, next_at, created_at, updated_at, binding_revision
  ) SELECT
    command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title, text,
    created_by, state, delivery, last_error, attempts, next_at, created_at, updated_at, binding_revision
  FROM fork_orch_outbox`,
  `DROP TABLE fork_orch_outbox`,
  `ALTER TABLE fork_orch_outbox_v11 RENAME TO fork_orch_outbox`,
  `CREATE INDEX fork_orch_outbox_pending ON fork_orch_outbox (next_at) WHERE state = 'pending'`,
  `CREATE UNIQUE INDEX fork_orch_outbox_unpark ON fork_orch_outbox (thread_id, subject_id, from_revision) WHERE kind = 'unpark'`,
  `CREATE INDEX fork_orch_outbox_achat_pending ON fork_orch_outbox (thread_id) WHERE kind = 'achat' AND state = 'pending'`,
  `CREATE INDEX fork_orch_outbox_plan_pending ON fork_orch_outbox (subject_id) WHERE kind = 'plan_decision' AND state = 'pending'`,
  `CREATE INDEX fork_orch_outbox_question_pending ON fork_orch_outbox (subject_id) WHERE kind IN ('parent_question','question_answer') AND state = 'pending'`,
];

export interface TodoRow {
  readonly threadId: string;
  readonly id: string;
  readonly title: string;
  readonly status: TodoStatus;
  readonly frontState: TodoFrontState | null;
  readonly why: string | null;
  readonly unparkCondition: string | null;
  readonly doneCondition: string | null;
  readonly ref: string | null;
  readonly ownerThreadId: string | null;
  readonly originThreadId: string;
  readonly checklist: ReadonlyArray<TodoChecklistItem>;
  readonly journal: ReadonlyArray<TodoJournalEntry>;
  readonly sortKey: number;
  readonly revision: number;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly closedAt: string | null;
  readonly closedBy: TodoActor | null;
  readonly closeReason: string | null;
  readonly lastFrontState: TodoFrontState | null;
  readonly handedUpFrom: string | null;
}

export const isHandedUpTombstone = (row: TodoRow): boolean =>
  row.status === "dropped" && row.closedBy === "system" && row.closeReason === "handed_up";

export interface MovedTodo {
  readonly threadId: string;
  readonly id: string;
  readonly revision: number;
}

export interface FlagDetail {
  readonly bgUnknown?: boolean;
  readonly count?: number;
  readonly todoId?: string;
  readonly message?: string;
  readonly parentThreadId?: string;
  readonly moved?: ReadonlyArray<MovedTodo>;
  readonly minutes?: number;
  readonly tokens?: number;
  readonly items?: number;
  readonly context?: string;
  readonly recovered?: boolean;
}

export interface FlagRow {
  readonly threadId: string;
  readonly kind: FlagKind;
  readonly episode: string;
  readonly detail: FlagDetail;
  readonly raisedAt: string;
  readonly clearedAt: string | null;
  readonly notifiedAt: string | null;
}

interface TodoDb {
  readonly thread_id: string;
  readonly id: string;
  readonly title: string;
  readonly status: TodoStatus;
  readonly front_state: TodoFrontState | null;
  readonly why: string | null;
  readonly unpark_condition: string | null;
  readonly done_condition: string | null;
  readonly ref: string | null;
  readonly owner_thread_id: string | null;
  readonly origin_thread_id: string;
  readonly checklist_json: string;
  readonly journal_json: string;
  readonly sort_key: number;
  readonly revision: number;
  readonly created_at: string;
  readonly updated_at: string;
  readonly closed_at: string | null;
  readonly closed_by: TodoActor | null;
  readonly close_reason: string | null;
  readonly last_front_state: TodoFrontState | null;
  readonly handed_up_from: string | null;
}

interface FlagDb {
  readonly thread_id: string;
  readonly kind: FlagKind;
  readonly episode: string;
  readonly detail_json: string;
  readonly raised_at: string;
  readonly cleared_at: string | null;
  readonly notified_at: string | null;
}

const parseJson = (text: string): unknown => {
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
};

const parseArray = <A>(text: string): ReadonlyArray<A> => {
  const value = parseJson(text);
  return Array.isArray(value) ? (value as ReadonlyArray<A>) : [];
};

const parseDetail = (text: string): FlagDetail => {
  const value = parseJson(text);
  return typeof value === "object" && value !== null ? (value as FlagDetail) : {};
};

const toTodo = (row: TodoDb): TodoRow => ({
  threadId: row.thread_id,
  id: row.id,
  title: row.title,
  status: row.status,
  frontState: row.front_state,
  why: row.why,
  unparkCondition: row.unpark_condition,
  doneCondition: row.done_condition,
  ref: row.ref,
  ownerThreadId: row.owner_thread_id,
  originThreadId: row.origin_thread_id,
  checklist: parseArray<TodoChecklistItem>(row.checklist_json),
  journal: parseArray<TodoJournalEntry>(row.journal_json),
  sortKey: row.sort_key,
  revision: row.revision,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
  closedAt: row.closed_at,
  closedBy: row.closed_by,
  closeReason: row.close_reason,
  lastFrontState: row.last_front_state,
  handedUpFrom: row.handed_up_from,
});

const toFlag = (row: FlagDb): FlagRow => ({
  threadId: row.thread_id,
  kind: row.kind,
  episode: row.episode,
  detail: parseDetail(row.detail_json),
  raisedAt: row.raised_at,
  clearedAt: row.cleared_at,
  notifiedAt: row.notified_at,
});

export const isOpenTodo = (row: Pick<TodoRow, "status">): boolean =>
  row.status === "pending" || row.status === "in_progress";

type StoreResult<A> = Effect.Effect<A, OrchStoreError>;

interface Deps {
  readonly sql: SqlClient.SqlClient;
  readonly now: Effect.Effect<string>;
  readonly bump: (threadId: string) => Effect.Effect<number, SqlError>;
  readonly query: <A>(message: string, effect: Effect.Effect<A, SqlError>) => StoreResult<A>;
  readonly toOutbox: (row: OutboxDb) => OutboxRow;
}

export interface FlagMatch {
  readonly threadId?: string | undefined;
  readonly kind?: FlagKind | undefined;
  readonly episode?: string | undefined;
  readonly todoId?: string | undefined;
}

export interface ProgressUnitsOptions {
  readonly rootThreadId?: string | undefined;
  readonly recentClosedSince?: string | undefined;
  readonly recentClosedUntil?: string | undefined;
}

export const makeTodoQueries = ({ sql, now, query, toOutbox, ...deps }: Deps) => {
  const ids = (values: ReadonlyArray<string>) => JSON.stringify(values);
  const detailJson = (detail: FlagDetail) => JSON.stringify(detail);

  const get = (threadId: string, id: string): StoreResult<TodoRow | null> =>
    query(
      "Could not read the todo.",
      sql<TodoDb>`SELECT * FROM fork_orch_todos WHERE thread_id = ${threadId} AND id = ${id}`.pipe(
        Effect.map((rows) => (rows[0] === undefined ? null : toTodo(rows[0]))),
      ),
    );

  const list = (threadId: string, openOnly = true): StoreResult<ReadonlyArray<TodoRow>> =>
    query(
      "Could not list todos.",
      sql<TodoDb>`SELECT * FROM fork_orch_todos WHERE thread_id = ${threadId}
        AND (${openOnly ? 1 : 0} = 0 OR status IN ('pending','in_progress'))
        ORDER BY sort_key, id`.pipe(Effect.map((rows) => rows.map(toTodo))),
    );

  const listForThreads = (
    threadIds: ReadonlyArray<string>,
    closedSince: string | null,
    limit: number,
  ): StoreResult<ReadonlyArray<TodoRow>> =>
    query(
      "Could not list todos.",
      sql<TodoDb>`SELECT * FROM fork_orch_todos
        WHERE thread_id IN (SELECT value FROM json_each(${ids(threadIds)}))
          AND NOT (status = 'dropped' AND closed_by IS 'system' AND close_reason IS 'handed_up')
          AND (status IN ('pending','in_progress')
            OR (${closedSince} IS NOT NULL AND closed_at >= ${closedSince}))
        ORDER BY CASE WHEN status IN ('pending','in_progress') THEN 0 ELSE 1 END, thread_id, sort_key, id
        LIMIT ${limit}`.pipe(Effect.map((rows) => rows.map(toTodo))),
    );

  const openCounts = (threadId: string) =>
    query(
      "Could not count todos.",
      sql<{ readonly open: number; readonly fronts: number | null }>`SELECT
          count(*) AS open,
          sum(CASE WHEN front_state IS NOT NULL THEN 1 ELSE 0 END) AS fronts
        FROM fork_orch_todos WHERE thread_id = ${threadId} AND status IN ('pending','in_progress')`.pipe(
        Effect.map((rows) => ({ open: rows[0]?.open ?? 0, fronts: rows[0]?.fronts ?? 0 })),
      ),
    );

  const progressUnits = (
    threadIds: ReadonlyArray<string>,
    options?: ProgressUnitsOptions,
  ): StoreResult<
    ReadonlyArray<{
      readonly threadId: string;
      readonly done: number;
      readonly total: number;
      readonly hasDelegated: boolean;
      readonly latestUpdatedAt: string | null;
    }>
  > => {
    if (threadIds.length === 0) return Effect.succeed([]);
    const rootThreadId = options?.rootThreadId ?? null;
    const recentClosedSince = options?.recentClosedSince ?? null;
    const recentClosedUntil = options?.recentClosedUntil ?? null;
    return query(
      "Could not count todo progress.",
      sql<{
        readonly thread_id: string;
        readonly done: number;
        readonly total: number;
        readonly has_delegated: number;
        readonly latest_updated_at: string | null;
      }>`
        SELECT thread_id,
          SUM(CASE WHEN json_array_length(checklist_json) > 0 THEN json_array_length(checklist_json) ELSE 1 END) AS total,
          SUM(CASE
            WHEN status = 'done' THEN CASE WHEN json_array_length(checklist_json) > 0 THEN json_array_length(checklist_json) ELSE 1 END
            WHEN json_array_length(checklist_json) > 0 THEN
              (SELECT count(*) FROM json_each(checklist_json) WHERE json_extract(value, '$.done') = 1)
            ELSE 0 END) AS done,
          MAX(CASE WHEN owner_thread_id IS NOT NULL THEN 1 ELSE 0 END) AS has_delegated,
          MAX(updated_at) AS latest_updated_at
        FROM fork_orch_todos
        WHERE thread_id IN (SELECT value FROM json_each(${ids(threadIds)}))
          AND status <> 'dropped'
          AND (
            ${rootThreadId} IS NULL
            OR ${recentClosedSince} IS NULL
            OR thread_id <> ${rootThreadId}
            OR status IN ('pending','in_progress')
            OR (
              closed_at >= ${recentClosedSince}
              AND (${recentClosedUntil} IS NULL OR closed_at <= ${recentClosedUntil})
            )
          )
        GROUP BY thread_id
      `.pipe(
        Effect.map((rows) =>
          rows.map((r) => ({
            threadId: r.thread_id,
            done: Number(r.done),
            total: Number(r.total),
            hasDelegated: Number(r.has_delegated) === 1,
            latestUpdatedAt: r.latest_updated_at,
          })),
        ),
      ),
    );
  };

  const hasNonDroppedTodo = (threadId: string): StoreResult<boolean> =>
    query(
      "Could not check todo history.",
      sql<{ readonly present: number }>`SELECT 1 AS present FROM fork_orch_todos
        WHERE thread_id = ${threadId} AND status <> 'dropped' LIMIT 1`.pipe(
        Effect.map((rows) => rows.length > 0),
      ),
    );

  const write = (row: TodoRow): StoreResult<void> =>
    query(
      "Could not write the todo.",
      sql`INSERT INTO fork_orch_todos (
          thread_id, id, title, status, front_state, why, unpark_condition, done_condition, ref,
          owner_thread_id, origin_thread_id, checklist_json, journal_json, sort_key, revision,
          created_at, updated_at, closed_at, closed_by, close_reason, last_front_state, handed_up_from
        ) VALUES (
          ${row.threadId}, ${row.id}, ${row.title}, ${row.status}, ${row.frontState}, ${row.why},
          ${row.unparkCondition}, ${row.doneCondition}, ${row.ref}, ${row.ownerThreadId},
          ${row.originThreadId}, ${JSON.stringify(row.checklist)}, ${JSON.stringify(row.journal)},
          ${row.sortKey}, ${row.revision}, ${row.createdAt}, ${row.updatedAt}, ${row.closedAt},
          ${row.closedBy}, ${row.closeReason}, ${row.lastFrontState}, ${row.handedUpFrom}
        ) ON CONFLICT (thread_id, id) DO UPDATE SET
          title = excluded.title, status = excluded.status, front_state = excluded.front_state,
          why = excluded.why, unpark_condition = excluded.unpark_condition,
          done_condition = excluded.done_condition, ref = excluded.ref,
          owner_thread_id = excluded.owner_thread_id, origin_thread_id = excluded.origin_thread_id,
          checklist_json = excluded.checklist_json, journal_json = excluded.journal_json,
          sort_key = excluded.sort_key, revision = excluded.revision,
          updated_at = excluded.updated_at, closed_at = excluded.closed_at,
          closed_by = excluded.closed_by, close_reason = excluded.close_reason,
          last_front_state = excluded.last_front_state, handed_up_from = excluded.handed_up_from`.pipe(
        Effect.asVoid,
      ),
    );

  const remove = (threadId: string, id: string): StoreResult<void> =>
    query(
      "Could not move the todo.",
      sql`DELETE FROM fork_orch_todos WHERE thread_id = ${threadId} AND id = ${id}`.pipe(
        Effect.asVoid,
      ),
    );

  const nextSortKey = (threadId: string): StoreResult<number> =>
    query(
      "Could not order the todo.",
      sql<{ readonly next: number }>`SELECT coalesce(max(sort_key), -1) + 1 AS next
        FROM fork_orch_todos WHERE thread_id = ${threadId}`.pipe(
        Effect.map((rows) => rows[0]?.next ?? 0),
      ),
    );

  const openOwnedBy = (
    ownerThreadIds: ReadonlyArray<string>,
  ): StoreResult<ReadonlyArray<TodoRow>> =>
    query(
      "Could not list assigned todos.",
      sql<TodoDb>`SELECT * FROM fork_orch_todos
        WHERE owner_thread_id IN (SELECT value FROM json_each(${ids(ownerThreadIds)}))
          AND status IN ('pending','in_progress')
        ORDER BY updated_at DESC, id`.pipe(Effect.map((rows) => rows.map(toTodo))),
    );

  const bump = (threadId: string): StoreResult<number> =>
    query("Could not bump the revision.", deps.bump(threadId));

  const abandonUnpark = (threadId: string, todoId: string, reason: string): StoreResult<number> =>
    query(
      "Could not abandon the unpark note.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows = yield* sql<{ readonly command_id: string }>`UPDATE fork_orch_outbox
          SET state = 'abandoned', last_error = ${reason}, updated_at = ${at}
          WHERE kind = 'unpark' AND thread_id = ${threadId} AND subject_id = ${todoId}
            AND state = 'pending'
          RETURNING command_id`;
        return rows.length;
      }),
    );

  const pendingUnparks = (threadId: string): StoreResult<ReadonlyArray<OutboxRow>> =>
    query(
      "Could not read unpark notes.",
      sql<OutboxDb>`SELECT * FROM fork_orch_outbox WHERE kind = 'unpark'
        AND thread_id = ${threadId} AND state = 'pending'
        ORDER BY created_at, command_id`.pipe(Effect.map((rows) => rows.map(toOutbox))),
    );

  const pendingUnparksForThreads = (
    threadIds: ReadonlyArray<string>,
  ): StoreResult<ReadonlyArray<OutboxRow>> =>
    threadIds.length === 0
      ? Effect.succeed([])
      : query(
          "Could not read unpark notes.",
          sql<OutboxDb>`SELECT * FROM fork_orch_outbox WHERE kind = 'unpark' AND state = 'pending'
            AND thread_id IN (SELECT value FROM json_each(${ids(threadIds)}))
            ORDER BY created_at, command_id`.pipe(Effect.map((rows) => rows.map(toOutbox))),
        );

  const unparkNote = (
    threadId: string,
    todoId: string,
    fromRevision: number,
  ): StoreResult<OutboxRow | null> =>
    query(
      "Could not read the unpark note.",
      sql<OutboxDb>`SELECT * FROM fork_orch_outbox WHERE kind = 'unpark' AND thread_id = ${threadId}
        AND subject_id = ${todoId} AND from_revision = ${fromRevision}`.pipe(
        Effect.map((rows) => (rows[0] === undefined ? null : toOutbox(rows[0]))),
      ),
    );

  const raiseFlag = (flag: {
    readonly threadId: string;
    readonly kind: FlagKind;
    readonly episode: string;
    readonly detail: FlagDetail;
  }): StoreResult<boolean> =>
    query(
      "Could not raise the flag.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows = yield* sql<{ readonly kind: string }>`INSERT INTO fork_orch_flags
            (thread_id, kind, episode, detail_json, raised_at)
          VALUES (${flag.threadId}, ${flag.kind}, ${flag.episode}, ${detailJson(flag.detail)}, ${at})
          ON CONFLICT (thread_id, kind, episode) DO NOTHING RETURNING kind`;
        return rows.length > 0;
      }),
    );

  const getFlag = (
    threadId: string,
    kind: FlagKind,
    episode: string,
  ): StoreResult<FlagRow | null> =>
    query(
      "Could not read the flag.",
      sql<FlagDb>`SELECT * FROM fork_orch_flags
        WHERE thread_id = ${threadId} AND kind = ${kind} AND episode = ${episode}`.pipe(
        Effect.map((rows) => (rows[0] === undefined ? null : toFlag(rows[0]))),
      ),
    );

  const latestFlag = (threadId: string, kind: FlagKind): StoreResult<FlagRow | null> =>
    query(
      "Could not read the flag.",
      sql<FlagDb>`SELECT * FROM fork_orch_flags WHERE thread_id = ${threadId} AND kind = ${kind}
        ORDER BY CASE WHEN episode GLOB 'b[0-9]*' AND episode NOT GLOB 'b*[^0-9]*'
                      THEN CAST(substr(episode, 2) AS INTEGER) ELSE -1 END DESC,
                 raised_at DESC, episode DESC
        LIMIT 1`.pipe(Effect.map((rows) => (rows[0] === undefined ? null : toFlag(rows[0])))),
    );

  const setFlagDetail = (
    flag: Pick<FlagRow, "threadId" | "kind" | "episode">,
    detail: FlagDetail,
  ): StoreResult<void> =>
    query(
      "Could not update the flag.",
      sql`UPDATE fork_orch_flags SET detail_json = ${JSON.stringify(detail)}
        WHERE thread_id = ${flag.threadId} AND kind = ${flag.kind} AND episode = ${flag.episode}`.pipe(
        Effect.asVoid,
      ),
    );

  const markFlagNotified = (flag: Pick<FlagRow, "threadId" | "kind" | "episode">) =>
    query(
      "Could not update the flag.",
      Effect.flatMap(
        now,
        (at) => sql`UPDATE fork_orch_flags SET notified_at = coalesce(notified_at, ${at})
          WHERE thread_id = ${flag.threadId} AND kind = ${flag.kind} AND episode = ${flag.episode}`,
      ).pipe(Effect.asVoid),
    );

  const clearFlags = (match: FlagMatch): StoreResult<ReadonlyArray<FlagRow>> =>
    query(
      "Could not clear the flag.",
      Effect.gen(function* () {
        const at = yield* now;
        const threadId = match.threadId ?? null;
        const kind = match.kind ?? null;
        const episode = match.episode ?? null;
        const todoId = match.todoId ?? null;
        const rows = yield* sql<FlagDb>`UPDATE fork_orch_flags SET cleared_at = ${at}
          WHERE cleared_at IS NULL
            AND (${threadId} IS NULL OR thread_id = ${threadId})
            AND (${kind} IS NULL OR kind = ${kind})
            AND (${episode} IS NULL OR episode = ${episode})
            AND (${todoId} IS NULL OR json_extract(detail_json, '$.todoId') = ${todoId})
          RETURNING *`;
        return rows.map(toFlag);
      }),
    );

  const openFlags = (
    threadIds: ReadonlyArray<string> | null,
  ): StoreResult<ReadonlyArray<FlagRow>> =>
    query(
      "Could not list flags.",
      sql<FlagDb>`SELECT * FROM fork_orch_flags WHERE cleared_at IS NULL
        AND (${threadIds === null ? 1 : 0} = 1
          OR thread_id IN (SELECT value FROM json_each(${ids(threadIds ?? [])})))
        ORDER BY raised_at, thread_id, kind, episode`.pipe(Effect.map((rows) => rows.map(toFlag))),
    );

  const silentExitsFor = (parentThreadId: string): StoreResult<ReadonlyArray<FlagRow>> =>
    query(
      "Could not list flags.",
      sql<FlagDb>`SELECT * FROM fork_orch_flags WHERE cleared_at IS NULL AND kind = 'silent_exit'
        AND json_extract(detail_json, '$.parentThreadId') = ${parentThreadId}`.pipe(
        Effect.map((rows) => rows.map(toFlag)),
      ),
    );

  const frontThreads = (): StoreResult<ReadonlyArray<string>> =>
    query(
      "Could not list front threads.",
      sql<{ readonly thread_id: string }>`SELECT thread_id FROM fork_orch_todos
          WHERE front_state IS NOT NULL AND status IN ('pending','in_progress')
        UNION SELECT thread_id FROM fork_orch_outbox WHERE kind = 'unpark' AND state = 'pending'`.pipe(
        Effect.map((rows) => rows.map((row) => row.thread_id)),
      ),
    );

  return {
    get,
    list,
    listForThreads,
    openCounts,
    progressUnits,
    hasNonDroppedTodo,
    write,
    remove,
    nextSortKey,
    openOwnedBy,
    bump,
    abandonUnpark,
    pendingUnparks,
    pendingUnparksForThreads,
    unparkNote,
    raiseFlag,
    getFlag,
    latestFlag,
    setFlagDetail,
    markFlagNotified,
    clearFlags,
    openFlags,
    silentExitsFor,
    frontThreads,
  };
};

export type TodoQueries = ReturnType<typeof makeTodoQueries>;
