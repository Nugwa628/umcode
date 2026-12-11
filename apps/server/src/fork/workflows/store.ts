import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";
import { SqlError } from "effect/sql/SqlError";

import * as ServerConfig from "../../config.ts";
import { publishJobChange, publishThreadRun } from "./changes.ts";
import { jsonText, newToken, parseJson } from "./names.ts";

export class WorkflowsStoreError extends Schema.TaggedError<WorkflowsStoreError>()(
  "WorkflowsStoreError",
  { message: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {}

export type JobState = "admitted" | "running" | "stopping" | "finishing" | "ended";
export type DrainReason = "completed" | "failed" | "cancelled";
export type JobOutcome = "completed" | "stopped" | "cancelled" | "skipped";
export type EventKind = "call" | "settle" | "log" | "phase" | "budget";
export type WakeState = "pending" | "sent" | "abandoned";
export type WakeDelivery = "started" | "queued" | "steered" | "restarted" | "receipt";

export interface JobRow {
  readonly startKey: string;
  readonly runId: string | null;
  readonly hostVersion: number;
  readonly callerThreadId: string;
  readonly projectId: string;
  readonly payloadJson: string;
  readonly state: JobState;
  readonly drainReason: DrainReason | null;
  readonly resultJson: string | null;
  readonly outcome: JobOutcome | null;
  readonly outcomeDetail: string | null;
  readonly doneToken: string;
  readonly pausedAt: string | null;
  readonly pausedBy: PausedBy | null;
  readonly pauseSeq: number;
}

export type PausedBy = "agent" | "owner";
export type HoldReason = "paused" | "capacity";

export interface PauseState {
  readonly paused: boolean;
  readonly pausedBy: PausedBy | null;
  readonly pauseSeq: number;
}

export interface ThreadJob extends JobRow {
  readonly createdAt: string;
  readonly updatedAt: string;
}

export interface Snapshot {
  readonly job: JobRow;
  readonly calls: ReadonlyArray<EventRow>;
  readonly settles: ReadonlyArray<SettleSummary>;
  readonly budgets: ReadonlyArray<EventRow>;
  readonly logs: ReadonlyArray<EventRow>;
}

export interface JobInput {
  readonly startKey: string;
  readonly hostVersion: number;
  readonly callerThreadId: string;
  readonly projectId: string;
  readonly payloadJson: string;
}

export interface ChildRunOrigin {
  readonly callerThreadId: string;
  readonly scriptRunId: string;
  readonly callName: string;
  readonly attempt: number;
}

export type AttemptStatus = "journaled" | "held" | "admitted" | "settled" | "refused" | "stopped";

/** Step 1's answer: a reservation, no tracked capacity at all (no tree), or a full tree. */
export type AttemptCapacity =
  | { readonly _tag: "Reserved"; readonly reservationId: string }
  | { readonly _tag: "Untracked" }
  | { readonly _tag: "Full" };

export interface AttemptDecisionInput extends Omit<AttemptInput, "reservationId"> {
  readonly capacity: AttemptCapacity;
}

export type AttemptDecision =
  | { readonly _tag: "Admitted"; readonly row: AttemptRow }
  | { readonly _tag: "Held"; readonly reason: HoldReason; readonly row: AttemptRow }
  | { readonly _tag: "Stopping" }
  | { readonly _tag: "Closed"; readonly row: AttemptRow };

export interface HeldCounts {
  readonly paused: number;
  readonly capacity: number;
}

export type SteerState = "pending" | "queued" | "steered" | "started_followup" | "rejected";

export interface SteerInsert {
  readonly runId: string;
  readonly callName: string;
  readonly attemptIndex: number;
  readonly childRunId: string;
  readonly childThreadId: string;
  readonly targetRunId: string;
  readonly text: string;
  readonly by: PausedBy;
  readonly seq?: number | undefined;
}

export interface SteerRow {
  readonly runId: string;
  readonly seq: number;
  readonly callName: string;
  readonly attemptIndex: number;
  readonly childRunId: string;
  readonly childThreadId: string;
  readonly targetRunId: string;
  readonly clientRequestId: string;
  readonly commandId: string;
  readonly messageId: string;
  readonly text: string;
  readonly by: PausedBy;
  readonly state: SteerState;
  readonly landedRunId: string | null;
  readonly error: string | null;
  readonly at: string;
  readonly updatedAt: string;
}

/** `undefined` keeps a field, `null` clears it. */
export interface SteerUpdate {
  readonly state: SteerState;
  readonly landedRunId?: string | null | undefined;
  readonly error?: string | null | undefined;
}

export interface AttemptInput {
  readonly runId: string;
  readonly callName: string;
  readonly payloadJson: string;
  readonly payloadHash: string;
  readonly reservationId: string | null;
  readonly attemptKey?: string | undefined;
  readonly attemptIndex?: number | undefined;
  readonly modelJson?: string | null | undefined;
  readonly routeJson?: string | null | undefined;
}

export interface AttemptRow {
  readonly runId: string;
  readonly callName: string;
  readonly attemptIndex: number;
  readonly attemptKey: string;
  readonly childRunId: string | null;
  readonly payloadJson: string;
  readonly payloadHash: string;
  readonly status: AttemptStatus;
  readonly holdReason: HoldReason | null;
  readonly reservationId: string | null;
  readonly modelJson: string | null;
  readonly routeJson: string | null;
  readonly decisionJson: string | null;
  readonly tokenDelta: number | null;
  readonly tokenUnknown: boolean;
  readonly charged: boolean;
  /** Why an attempt closed unstarted: only `start_refused` may retry, `refused` (fence or admission) settles. */
  readonly refusal: AttemptRefusal | null;
  readonly createdAt: string;
  readonly updatedAt: string;
}

export interface AttemptRefusal {
  readonly kind: "start_refused" | "refused";
  readonly reason: string;
}

/** The next attempt of a call, journaled in the same write that settles and charges the failed one. */
export interface NextAttempt {
  readonly runId: string;
  readonly callName: string;
  readonly attemptIndex: number;
  readonly attemptKey: string;
  readonly payloadJson: string;
  readonly payloadHash: string;
  readonly modelJson: string | null;
  readonly routeJson: string | null;
  readonly decisionJson: string;
  readonly failed: {
    readonly attemptKey: string;
    readonly tokenDelta: number;
    readonly tokenUnknown: boolean;
  };
}

export interface UnboundClose {
  readonly status: "refused" | "stopped";
  readonly startRefused?: string;
  readonly settle?: unknown;
  readonly refusal?: AttemptRefusal;
}

export interface EventRow {
  readonly runId: string;
  readonly seq: number;
  readonly kind: EventKind;
  readonly callName: string | null;
  readonly childRunId: string | null;
  readonly body: unknown;
  readonly at: string;
}

export interface BudgetCharge {
  readonly delta: number;
  readonly usageUnknown: boolean;
  readonly threadId?: string | undefined;
}

export interface Charged {
  readonly settle: EventRow;
  readonly budget: EventRow;
}

export interface SettleSummary {
  readonly callName: string;
  readonly ok: boolean | null;
  readonly message: string | null;
}

export interface WakeInput {
  readonly commandId: string;
  readonly messageId: string;
  readonly threadId: string;
  readonly projectId: string;
  readonly text: string;
}

export interface PauseNotice extends WakeInput {
  readonly runId: string;
}

export interface WakeRow extends WakeInput {
  readonly runId: string;
  readonly state: WakeState;
  readonly delivery: WakeDelivery | null;
  readonly lastError: string | null;
  readonly attempts: number;
  readonly nextAt: string;
  readonly createdAt: string;
}

export type WakeOutcome =
  | { readonly _tag: "Sent"; readonly delivery: WakeDelivery }
  | { readonly _tag: "Failed"; readonly error: string; readonly nextAt: string }
  | { readonly _tag: "Abandoned"; readonly reason: string };

export interface Stopped {
  readonly reason: DrainReason;
  readonly resultJson: string | null;
}

type Failure = WorkflowsStoreError;

export class WorkflowsJobStore extends Context.Service<
  WorkflowsJobStore,
  {
    readonly admit: (job: JobInput) => Effect.Effect<void, Failure>;
    readonly refused: (startKey: string) => Effect.Effect<boolean, Failure>;
    readonly started: (startKey: string, runId: string) => Effect.Effect<void, Failure>;
    readonly job: (startKey: string) => Effect.Effect<JobRow | null, Failure>;
    readonly jobByRun: (runId: string) => Effect.Effect<JobRow | null, Failure>;
    readonly jobsByCallerThread: (
      callerThreadId: string,
      limit?: number,
    ) => Effect.Effect<ReadonlyArray<ThreadJob>, Failure>;
    readonly openJobsByCallerThread: (
      callerThreadId: string,
    ) => Effect.Effect<ReadonlyArray<ThreadJob>, Failure>;
    readonly readSnapshot: (
      runId: string,
      logLimit: number,
    ) => Effect.Effect<Snapshot | null, Failure>;
    readonly readSnapshotForThread: (
      runId: string,
      callerThreadId: string,
      logLimit: number,
    ) => Effect.Effect<Snapshot | null, Failure>;
    readonly openJobs: () => Effect.Effect<ReadonlyArray<JobRow>, Failure>;
    /** Every agent child run of the scripts this thread started, ended scripts included. */
    readonly workersByCaller: (
      callerThreadId: string,
    ) => Effect.Effect<ReadonlyArray<ChildRunOrigin & { readonly childRunId: string }>, Failure>;
    /** The thread that started the script whose agent call ran as this child run. */
    readonly callerOfChildRun: (
      childRunId: string,
    ) => Effect.Effect<ChildRunOrigin | null, Failure>;
    /** Agent child runs of a script that are not settled yet; ended workers are never listed. */
    readonly liveWorkersOfRun: (
      runId: string,
    ) => Effect.Effect<ReadonlyArray<ChildRunOrigin & { readonly childRunId: string }>, Failure>;
    /** Writes the attempt before its agent starts; a reservation id makes it `admitted`, none leaves it `journaled`. */
    readonly journalAttempt: (input: AttemptInput) => Effect.Effect<AttemptRow, Failure>;
    readonly attempt: (runId: string, name: string) => Effect.Effect<AttemptRow | null, Failure>;
    /** Every attempt of one logical call, in attempt order. */
    readonly attemptsOf: (
      runId: string,
      callName: string,
    ) => Effect.Effect<ReadonlyArray<AttemptRow>, Failure>;
    readonly appendAttempt: (next: NextAttempt) => Effect.Effect<AttemptRow, Failure>;
    /** Every attempt of a script, in call order. */
    readonly allAttemptsOfRun: (runId: string) => Effect.Effect<ReadonlyArray<AttemptRow>, Failure>;
    /** Attempts of a script waiting in `held` (paused or out of capacity), in call order. */
    readonly heldAttempts: (runId: string) => Effect.Effect<ReadonlyArray<AttemptRow>, Failure>;
    readonly heldCountsOfRun: (runId: string) => Effect.Effect<HeldCounts, Failure>;
    /** Open, unpaused runs with a held attempt, optionally only those started by these threads. */
    readonly openRunsWithHeldAttempts: (
      callerThreadIds?: ReadonlyArray<string>,
    ) => Effect.Effect<ReadonlyArray<string>, Failure>;
    /** The single admission commit point: re-reads the pause and job state and writes the attempt in one `BEGIN IMMEDIATE`. */
    readonly decideAttempt: (
      input: AttemptDecisionInput,
    ) => Effect.Effect<AttemptDecision, Failure>;
    /** Null when the job is missing or no longer open. */
    readonly pauseJob: (runId: string, by: PausedBy) => Effect.Effect<PauseState | null, Failure>;
    readonly resumeJob: (runId: string) => Effect.Effect<PauseState | null, Failure>;
    /** Writes a `pending` steer intent; a repeated `seq` returns the existing row instead. */
    readonly insertSteer: (
      input: SteerInsert,
    ) => Effect.Effect<{ readonly row: SteerRow; readonly existing: boolean }, Failure>;
    readonly getSteer: (runId: string, seq: number) => Effect.Effect<SteerRow | null, Failure>;
    readonly listSteers: (runId: string) => Effect.Effect<ReadonlyArray<SteerRow>, Failure>;
    readonly pendingOrQueuedSteers: () => Effect.Effect<ReadonlyArray<SteerRow>, Failure>;
    /** Moves a `pending` or `queued` steer; a settled steer is returned unchanged. */
    readonly updateSteer: (
      runId: string,
      seq: number,
      patch: SteerUpdate,
    ) => Effect.Effect<SteerRow | null, Failure>;
    /** Closes an attempt refused before admission as terminal, so a repair after a crash settles it instead of admitting it again. */
    readonly refuseAttempt: (
      input: AttemptInput,
      refusal: AttemptRefusal,
    ) => Effect.Effect<AttemptRow, Failure>;
    /** How many retries the run journaled; each counts as an agent() call. */
    readonly retryCount: (runId: string) => Effect.Effect<number, Failure>;
    /** What `budget.spent()` is after every charge so far: budget events plus charged attempts not yet in one. */
    readonly spentTotal: (runId: string) => Effect.Effect<number, Failure>;
    /** Binds the child run once; false when the attempt is missing, closed or bound to another run. */
    readonly bindAttemptChild: (
      runId: string,
      name: string,
      childRunId: string,
    ) => Effect.Effect<boolean, Failure>;
    readonly closeAttempt: (
      runId: string,
      name: string,
      status: "settled" | "refused" | "stopped",
    ) => Effect.Effect<void, Failure>;
    /** Closes an open attempt with its call refusal or settle in one write while no child is bound; returns the bound child instead. */
    readonly closeUnboundAttempt: (
      runId: string,
      name: string,
      close: UnboundClose,
      attemptKey?: string,
    ) => Effect.Effect<string | null, Failure>;
    readonly events: (runId: string) => Effect.Effect<ReadonlyArray<EventRow>, Failure>;
    readonly call: (runId: string, name: string) => Effect.Effect<EventRow | null, Failure>;
    readonly appendCall: (
      runId: string,
      name: string,
      body: unknown,
    ) => Effect.Effect<EventRow, Failure>;
    readonly setChild: (
      runId: string,
      name: string,
      childRunId: string,
    ) => Effect.Effect<void, Failure>;
    readonly patchCall: (
      runId: string,
      name: string,
      fields: Record<string, unknown>,
    ) => Effect.Effect<void, Failure>;
    readonly appendSettle: (
      runId: string,
      name: string,
      body: unknown,
    ) => Effect.Effect<EventRow, Failure>;
    readonly appendLog: (runId: string, body: unknown) => Effect.Effect<void, Failure>;
    readonly appendBudget: (
      runId: string,
      name: string,
      charge: BudgetCharge,
    ) => Effect.Effect<EventRow, Failure>;
    /** Settles a call with its budget event; with `attemptKey`, the final attempt is charged and closed in the same write. */
    readonly settleCharged: (
      runId: string,
      name: string,
      body: unknown,
      charge: BudgetCharge,
      attemptKey?: string,
    ) => Effect.Effect<Charged, Failure>;
    readonly settleOf: (runId: string, name: string) => Effect.Effect<EventRow | null, Failure>;
    readonly calls: (runId: string) => Effect.Effect<ReadonlyArray<EventRow>, Failure>;
    readonly settleSummaries: (
      runId: string,
    ) => Effect.Effect<ReadonlyArray<SettleSummary>, Failure>;
    readonly budgets: (runId: string) => Effect.Effect<ReadonlyArray<EventRow>, Failure>;
    readonly recentLogs: (
      runId: string,
      limit: number,
    ) => Effect.Effect<ReadonlyArray<EventRow>, Failure>;
    readonly notice: (wake: PauseNotice) => Effect.Effect<boolean, Failure>;
    readonly transition: (
      runId: string,
      from: ReadonlyArray<JobState>,
      to: JobState,
    ) => Effect.Effect<boolean, Failure>;
    readonly stopping: (
      runId: string,
      from: ReadonlyArray<JobState>,
      reason: DrainReason,
      resultJson: string | null,
    ) => Effect.Effect<Stopped | null, Failure>;
    readonly finish: (runId: string) => Effect.Effect<boolean, Failure>;
    readonly ended: (
      runId: string,
      outcome: JobOutcome,
      detail: string | null,
      wake: WakeInput,
    ) => Effect.Effect<boolean, Failure>;
    readonly suppressWake: (runId: string, reason: string) => Effect.Effect<void, Failure>;
    readonly abandonPendingWakesForCallers: (
      threadIds: ReadonlyArray<string>,
      reason: string,
    ) => Effect.Effect<number, Failure>;
    readonly wake: (commandId: string) => Effect.Effect<WakeRow | null, Failure>;
    readonly pendingWakes: (now: string) => Effect.Effect<ReadonlyArray<WakeRow>, Failure>;
    readonly markWake: (
      commandId: string,
      outcome: WakeOutcome,
    ) => Effect.Effect<WakeRow | null, Failure>;
  }
>()("t3/fork/workflows/store/WorkflowsJobStore") {}

const MIGRATIONS: ReadonlyArray<readonly [number, ReadonlyArray<string>]> = [
  [
    1,
    [
      `CREATE TABLE fork_wf_jobs (
        start_key        TEXT PRIMARY KEY,
        run_id           TEXT UNIQUE,
        host_version     INTEGER NOT NULL,
        caller_thread_id TEXT NOT NULL,
        project_id       TEXT NOT NULL,
        payload_json     TEXT NOT NULL,
        state            TEXT NOT NULL CHECK (state IN ('admitted','running','stopping','finishing','ended')),
        drain_reason     TEXT CHECK (drain_reason IN ('completed','failed','cancelled')),
        result_json      TEXT,
        outcome          TEXT CHECK (outcome IN ('completed','stopped','cancelled','skipped')),
        outcome_detail   TEXT,
        created_at       TEXT NOT NULL,
        updated_at       TEXT NOT NULL
      )`,
      `CREATE INDEX fork_wf_jobs_open ON fork_wf_jobs (state) WHERE state <> 'ended'`,
      `CREATE TABLE fork_wf_events (
        run_id        TEXT NOT NULL,
        seq           INTEGER NOT NULL,
        kind          TEXT NOT NULL CHECK (kind IN ('call','settle','log','phase','budget')),
        call_name     TEXT,
        child_run_id  TEXT,
        body_json     TEXT NOT NULL,
        at            TEXT NOT NULL,
        PRIMARY KEY (run_id, seq)
      )`,
      `CREATE UNIQUE INDEX fork_wf_events_call ON fork_wf_events (run_id, call_name) WHERE kind = 'call'`,
      `CREATE UNIQUE INDEX fork_wf_events_settle ON fork_wf_events (run_id, call_name) WHERE kind = 'settle'`,
      `CREATE TABLE fork_wf_wakes (
        command_id  TEXT PRIMARY KEY,
        message_id  TEXT NOT NULL,
        run_id      TEXT NOT NULL UNIQUE,
        thread_id   TEXT NOT NULL,
        project_id  TEXT NOT NULL,
        text        TEXT NOT NULL,
        state       TEXT NOT NULL CHECK (state IN ('pending','sent','abandoned')),
        delivery    TEXT CHECK (delivery IN ('started','queued','steered','restarted','receipt')),
        last_error  TEXT,
        attempts    INTEGER NOT NULL DEFAULT 0,
        next_at     TEXT NOT NULL,
        created_at  TEXT NOT NULL,
        updated_at  TEXT NOT NULL
      )`,
      `CREATE INDEX fork_wf_wakes_pending ON fork_wf_wakes (next_at) WHERE state = 'pending'`,
    ],
  ],
  [
    2,
    [
      `ALTER TABLE fork_wf_jobs ADD COLUMN done_token TEXT`,
      `UPDATE fork_wf_jobs SET done_token = lower(hex(randomblob(32))) WHERE done_token IS NULL`,
    ],
  ],
  [
    3,
    [
      `CREATE TABLE fork_wf_wakes_v3 (
        command_id  TEXT PRIMARY KEY,
        message_id  TEXT NOT NULL,
        run_id      TEXT NOT NULL,
        thread_id   TEXT NOT NULL,
        project_id  TEXT NOT NULL,
        text        TEXT NOT NULL,
        state       TEXT NOT NULL CHECK (state IN ('pending','sent','abandoned')),
        delivery    TEXT CHECK (delivery IN ('started','queued','steered','restarted','receipt')),
        last_error  TEXT,
        attempts    INTEGER NOT NULL DEFAULT 0,
        next_at     TEXT NOT NULL,
        created_at  TEXT NOT NULL,
        updated_at  TEXT NOT NULL
      )`,
      `INSERT INTO fork_wf_wakes_v3 SELECT command_id, message_id, run_id, thread_id, project_id, text,
        state, delivery, last_error, attempts, next_at, created_at, updated_at FROM fork_wf_wakes`,
      `DROP TABLE fork_wf_wakes`,
      `ALTER TABLE fork_wf_wakes_v3 RENAME TO fork_wf_wakes`,
      `CREATE INDEX fork_wf_wakes_pending ON fork_wf_wakes (next_at) WHERE state = 'pending'`,
      `CREATE INDEX fork_wf_wakes_run ON fork_wf_wakes (run_id)`,
    ],
  ],
  [
    4,
    [
      `CREATE INDEX IF NOT EXISTS fork_wf_jobs_caller ON fork_wf_jobs (caller_thread_id, created_at)`,
    ],
  ],
  [
    5,
    [
      `CREATE INDEX IF NOT EXISTS fork_wf_events_child ON fork_wf_events (child_run_id) WHERE child_run_id IS NOT NULL`,
      `CREATE TABLE IF NOT EXISTS fork_wf_attempts (
        run_id         TEXT NOT NULL,
        call_name      TEXT NOT NULL,
        attempt_index  INTEGER NOT NULL CHECK (attempt_index BETWEEN 0 AND 3),
        attempt_key    TEXT NOT NULL,
        child_run_id   TEXT,
        payload_json   TEXT NOT NULL,
        payload_hash   TEXT NOT NULL,
        model_json     TEXT,
        route_json     TEXT,
        decision_json  TEXT,
        status         TEXT NOT NULL CHECK (status IN ('journaled','held','admitted','settled','refused','stopped')),
        hold_reason    TEXT CHECK (hold_reason IN ('paused','capacity')),
        reservation_id TEXT,
        token_delta    INTEGER,
        token_unknown  INTEGER NOT NULL DEFAULT 0 CHECK (token_unknown IN (0,1)),
        charged        INTEGER NOT NULL DEFAULT 0 CHECK (charged IN (0,1)),
        outcome_json   TEXT,
        created_at     TEXT NOT NULL,
        updated_at     TEXT NOT NULL,
        PRIMARY KEY (run_id, attempt_key),
        UNIQUE (run_id, call_name, attempt_index),
        CHECK ((status = 'held') = (hold_reason IS NOT NULL)),
        CHECK (status <> 'admitted' OR reservation_id IS NOT NULL)
      )`,
      `CREATE INDEX IF NOT EXISTS fork_wf_attempts_child ON fork_wf_attempts (child_run_id) WHERE child_run_id IS NOT NULL`,
      `ALTER TABLE fork_wf_jobs ADD COLUMN paused_at TEXT`,
      `ALTER TABLE fork_wf_jobs ADD COLUMN paused_by TEXT CHECK (paused_by IN ('agent','owner'))`,
      `ALTER TABLE fork_wf_jobs ADD COLUMN pause_seq INTEGER NOT NULL DEFAULT 0`,
      `CREATE TABLE IF NOT EXISTS fork_wf_steers (
        run_id            TEXT NOT NULL,
        seq               INTEGER NOT NULL,
        call_name         TEXT NOT NULL,
        attempt_index     INTEGER NOT NULL,
        child_run_id      TEXT NOT NULL,
        child_thread_id   TEXT NOT NULL,
        target_run_id     TEXT NOT NULL,
        client_request_id TEXT NOT NULL UNIQUE,
        command_id        TEXT NOT NULL UNIQUE,
        message_id        TEXT NOT NULL UNIQUE,
        text              TEXT NOT NULL,
        by                TEXT NOT NULL CHECK (by IN ('agent','owner')),
        state             TEXT NOT NULL CHECK (state IN ('pending','queued','steered','started_followup','rejected')),
        landed_run_id     TEXT,
        error             TEXT,
        at                TEXT NOT NULL,
        updated_at        TEXT NOT NULL,
        PRIMARY KEY (run_id, seq)
      )`,
    ],
  ],
  [
    6,
    [
      `ALTER TABLE fork_wf_jobs ADD COLUMN wake_suppressed INTEGER NOT NULL DEFAULT 0`,
      `ALTER TABLE fork_wf_jobs ADD COLUMN wake_suppressed_reason TEXT`,
    ],
  ],
];

const KNOWN_VERSION = MIGRATIONS.at(-1)![0];

interface ThreadJobDbRow extends JobDbRow {
  readonly created_at: string;
  readonly updated_at: string;
}

interface JobDbRow {
  readonly start_key: string;
  readonly run_id: string | null;
  readonly host_version: number;
  readonly caller_thread_id: string;
  readonly project_id: string;
  readonly payload_json: string;
  readonly state: JobState;
  readonly drain_reason: DrainReason | null;
  readonly result_json: string | null;
  readonly outcome: JobOutcome | null;
  readonly outcome_detail: string | null;
  readonly done_token: string | null;
  readonly paused_at: string | null;
  readonly paused_by: PausedBy | null;
  readonly pause_seq: number | null;
}

interface AttemptDbRow {
  readonly run_id: string;
  readonly call_name: string;
  readonly attempt_index: number;
  readonly attempt_key: string;
  readonly child_run_id: string | null;
  readonly payload_json: string;
  readonly payload_hash: string;
  readonly status: AttemptStatus;
  readonly hold_reason: HoldReason | null;
  readonly reservation_id: string | null;
  readonly model_json: string | null;
  readonly route_json: string | null;
  readonly decision_json: string | null;
  readonly token_delta: number | null;
  readonly token_unknown: number;
  readonly charged: number;
  readonly outcome_json: string | null;
  readonly created_at: string;
  readonly updated_at: string;
}

interface SteerDbRow {
  readonly run_id: string;
  readonly seq: number;
  readonly call_name: string;
  readonly attempt_index: number;
  readonly child_run_id: string;
  readonly child_thread_id: string;
  readonly target_run_id: string;
  readonly client_request_id: string;
  readonly command_id: string;
  readonly message_id: string;
  readonly text: string;
  readonly by: PausedBy;
  readonly state: SteerState;
  readonly landed_run_id: string | null;
  readonly error: string | null;
  readonly at: string;
  readonly updated_at: string;
}

const toSteer = (row: SteerDbRow): SteerRow => ({
  runId: row.run_id,
  seq: row.seq,
  callName: row.call_name,
  attemptIndex: row.attempt_index,
  childRunId: row.child_run_id,
  childThreadId: row.child_thread_id,
  targetRunId: row.target_run_id,
  clientRequestId: row.client_request_id,
  commandId: row.command_id,
  messageId: row.message_id,
  text: row.text,
  by: row.by,
  state: row.state,
  landedRunId: row.landed_run_id,
  error: row.error,
  at: row.at,
  updatedAt: row.updated_at,
});

export const steerIds = (runId: string, seq: number) => ({
  clientRequestId: `fork-wf-steer:${runId}:${seq}`,
  commandId: `command:fork:wf-steer:${runId}:${seq}`,
  messageId: `message:fork:wf-steer:${runId}:${seq}`,
});

interface EventDbRow {
  readonly run_id: string;
  readonly seq: number;
  readonly kind: EventKind;
  readonly call_name: string | null;
  readonly child_run_id: string | null;
  readonly body_json: string;
  readonly at: string;
}

interface WakeDbRow {
  readonly command_id: string;
  readonly message_id: string;
  readonly run_id: string;
  readonly thread_id: string;
  readonly project_id: string;
  readonly text: string;
  readonly state: WakeState;
  readonly delivery: WakeDelivery | null;
  readonly last_error: string | null;
  readonly attempts: number;
  readonly next_at: string;
  readonly created_at: string;
}

const toJob = (row: JobDbRow): JobRow => ({
  startKey: row.start_key,
  runId: row.run_id,
  hostVersion: row.host_version,
  callerThreadId: row.caller_thread_id,
  projectId: row.project_id,
  payloadJson: row.payload_json,
  state: row.state,
  drainReason: row.drain_reason,
  resultJson: row.result_json,
  outcome: row.outcome,
  outcomeDetail: row.outcome_detail,
  doneToken: row.done_token ?? "",
  pausedAt: row.paused_at ?? null,
  pausedBy: row.paused_by ?? null,
  pauseSeq: row.pause_seq ?? 0,
});

const toThreadJob = (row: ThreadJobDbRow): ThreadJob => ({
  ...toJob(row),
  createdAt: row.created_at,
  updatedAt: row.updated_at,
});

const toEvent = (row: EventDbRow): EventRow => ({
  runId: row.run_id,
  seq: row.seq,
  kind: row.kind,
  callName: row.call_name,
  childRunId: row.child_run_id,
  body: parseJson(row.body_json),
  at: row.at,
});

const toWake = (row: WakeDbRow): WakeRow => ({
  commandId: row.command_id,
  messageId: row.message_id,
  runId: row.run_id,
  threadId: row.thread_id,
  projectId: row.project_id,
  text: row.text,
  state: row.state,
  delivery: row.delivery,
  lastError: row.last_error,
  attempts: row.attempts,
  nextAt: row.next_at,
  createdAt: row.created_at,
});

const isSqlError = Schema.is(SqlError);

const storeError = (message: string) => (cause: unknown) =>
  new WorkflowsStoreError({ message, cause });

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const now = Effect.map(DateTime.now, DateTime.formatIso);

  yield* Effect.gen(function* () {
    yield* sql.unsafe("PRAGMA busy_timeout = 5000");
    yield* sql.unsafe("PRAGMA journal_mode = WAL");
    yield* sql.unsafe("PRAGMA synchronous = NORMAL");
    yield* sql.unsafe("PRAGMA temp_store = MEMORY");
  }).pipe(Effect.mapError(storeError("Could not configure workflows.sqlite.")));

  yield* sql
    .withTransaction(
      Effect.gen(function* () {
        const [row] = yield* sql.unsafe<{ readonly user_version: number }>("PRAGMA user_version");
        const current = row?.user_version ?? 0;
        if (current > KNOWN_VERSION) {
          return yield* new WorkflowsStoreError({
            message: `workflows.sqlite is from a newer build (user_version ${current}, this build knows ${KNOWN_VERSION}).`,
          });
        }
        for (const [version, statements] of MIGRATIONS) {
          if (version <= current) continue;
          for (const statement of statements) {
            const added = /^ALTER TABLE (\w+) ADD COLUMN (\w+)/.exec(statement);
            if (added !== null) {
              const columns = yield* sql.unsafe<{ readonly name: string }>(
                `PRAGMA table_info(${added[1]})`,
              );
              if (columns.some((column) => column.name === added[2])) continue;
            }
            yield* sql.unsafe(statement);
          }
          yield* sql.unsafe(`PRAGMA user_version = ${version}`);
        }
      }),
    )
    .pipe(
      Effect.mapError((error) =>
        error._tag === "WorkflowsStoreError"
          ? error
          : storeError("Could not migrate workflows.sqlite.")(error),
      ),
    );

  const tx = <A, E>(
    message: string,
    body: Effect.Effect<A, E | SqlError, never>,
  ): Effect.Effect<A, Exclude<E, SqlError> | WorkflowsStoreError> =>
    sql
      .withTransaction(body)
      .pipe(
        Effect.mapError((error: E | SqlError): Exclude<E, SqlError> | WorkflowsStoreError =>
          isSqlError(error) ? storeError(message)(error) : (error as Exclude<E, SqlError>),
        ),
      );

  const jobByKey = (startKey: string) =>
    sql<JobDbRow>`SELECT * FROM fork_wf_jobs WHERE start_key = ${startKey}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toJob(rows[0]))),
    );

  const jobByRunId = (runId: string) =>
    sql<JobDbRow>`SELECT * FROM fork_wf_jobs WHERE run_id = ${runId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toJob(rows[0]))),
    );

  const jobByRunIdForThread = (runId: string, callerThreadId: string) =>
    sql<JobDbRow>`SELECT * FROM fork_wf_jobs
      WHERE run_id = ${runId} AND caller_thread_id = ${callerThreadId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toJob(rows[0]))),
    );

  const nextSeq = (runId: string) =>
    sql<{
      readonly n: number;
    }>`SELECT COALESCE(MAX(seq), 0) + 1 AS n FROM fork_wf_events WHERE run_id = ${runId}`.pipe(
      Effect.map((rows) => rows[0]!.n),
    );

  const callRow = (runId: string, name: string) =>
    sql<EventDbRow>`SELECT * FROM fork_wf_events
      WHERE run_id = ${runId} AND call_name = ${name} AND kind = 'call'`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toEvent(rows[0]))),
    );

  const insertEvent = Effect.fn("forkWorkflows.insertEvent")(function* (
    runId: string,
    kind: EventKind,
    name: string | null,
    body: unknown,
  ) {
    const at = yield* now;
    const seq = yield* nextSeq(runId);
    yield* sql`INSERT INTO fork_wf_events (run_id, seq, kind, call_name, child_run_id, body_json, at)
      VALUES (${runId}, ${seq}, ${kind}, ${name}, NULL, ${jsonText(body)}, ${at})`;
    const row: EventRow = { runId, seq, kind, callName: name, childRunId: null, body, at };
    return row;
  });

  const admit: WorkflowsJobStore["Service"]["admit"] = Effect.fn("forkWorkflows.admit")(
    function* (job) {
      const at = yield* now;
      yield* sql`INSERT INTO fork_wf_jobs (start_key, run_id, host_version, caller_thread_id,
        project_id, payload_json, state, done_token, created_at, updated_at)
        VALUES (${job.startKey}, NULL, ${job.hostVersion}, ${job.callerThreadId}, ${job.projectId},
        ${job.payloadJson}, 'admitted', ${newToken()}, ${at}, ${at})`;
      publishJobChange(job.callerThreadId);
    },
    Effect.mapError(storeError("Could not record the workflow script.")),
  );

  const refused: WorkflowsJobStore["Service"]["refused"] = (startKey) =>
    sql<{
      readonly start_key: string;
      readonly caller_thread_id: string;
    }>`DELETE FROM fork_wf_jobs WHERE start_key = ${startKey} AND state = 'admitted'
      AND run_id IS NULL RETURNING start_key, caller_thread_id`.pipe(
      Effect.tap((rows) =>
        Effect.sync(() => {
          for (const row of rows) publishJobChange(row.caller_thread_id);
        }),
      ),
      Effect.map((rows) => rows.length > 0),
      Effect.mapError(storeError("Could not remove a refused workflow script.")),
    );

  const callers = new Map<string, string>();

  const started: WorkflowsJobStore["Service"]["started"] = Effect.fn("forkWorkflows.started")(
    function* (startKey, runId) {
      const at = yield* now;
      yield* sql`UPDATE fork_wf_jobs SET run_id = ${runId},
        state = CASE WHEN state = 'admitted' THEN 'running' ELSE state END, updated_at = ${at}
        WHERE start_key = ${startKey} AND (run_id IS NULL OR run_id = ${runId})`;
      const bound = yield* jobByRunId(runId);
      if (bound !== null) {
        callers.set(runId, bound.callerThreadId);
        publishThreadRun(bound.callerThreadId, runId);
        publishJobChange(bound.callerThreadId);
      }
    },
    Effect.mapError(storeError("Could not record a started workflow script.")),
  );

  const read =
    <A, Args extends ReadonlyArray<unknown>>(
      message: string,
      body: (...args: Args) => Effect.Effect<A, SqlError>,
    ) =>
    (...args: Args): Effect.Effect<A, Failure> =>
      body(...args).pipe(Effect.mapError(storeError(message)));

  const job = read("Could not read a workflow script.", jobByKey);
  const jobByRun = read("Could not read a workflow script.", jobByRunId);
  const openJobs = read("Could not read open workflow scripts.", () =>
    sql<JobDbRow>`SELECT * FROM fork_wf_jobs WHERE state <> 'ended' ORDER BY created_at, start_key`.pipe(
      Effect.map((rows) => rows.map(toJob)),
    ),
  );
  const events = read("Could not read workflow events.", (runId: string) =>
    sql<EventDbRow>`SELECT * FROM fork_wf_events WHERE run_id = ${runId} ORDER BY seq`.pipe(
      Effect.map((rows) => rows.map(toEvent)),
    ),
  );
  const call = read("Could not read a workflow call.", callRow);

  const appendCall: WorkflowsJobStore["Service"]["appendCall"] = (runId, name, body) =>
    tx(
      "Could not record a workflow call.",
      Effect.gen(function* () {
        const existing = yield* callRow(runId, name);
        return existing ?? (yield* insertEvent(runId, "call", name, body));
      }),
    );

  const setChild: WorkflowsJobStore["Service"]["setChild"] = (runId, name, childRunId) =>
    tx(
      "Could not record a workflow child.",
      Effect.gen(function* () {
        yield* sql`UPDATE fork_wf_events SET child_run_id = ${childRunId}
          WHERE run_id = ${runId} AND call_name = ${name} AND kind = 'call'`;
        yield* sql`UPDATE fork_wf_attempts SET child_run_id = ${childRunId}, updated_at = ${yield* now}
          WHERE run_id = ${runId} AND attempt_key = ${name} AND child_run_id IS NULL`;
      }),
    );

  const toAttempt = (row: AttemptDbRow): AttemptRow => ({
    runId: row.run_id,
    callName: row.call_name,
    attemptIndex: row.attempt_index,
    attemptKey: row.attempt_key,
    childRunId: row.child_run_id,
    payloadJson: row.payload_json,
    payloadHash: row.payload_hash,
    status: row.status,
    holdReason: row.hold_reason,
    reservationId: row.reservation_id,
    modelJson: row.model_json,
    routeJson: row.route_json,
    decisionJson: row.decision_json,
    tokenDelta: row.token_delta,
    tokenUnknown: row.token_unknown === 1,
    charged: row.charged === 1,
    refusal: refusalOf(row.outcome_json),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  });

  const refusalOf = (json: string | null): AttemptRefusal | null => {
    if (json === null) return null;
    const value = parseJson(json) as Partial<AttemptRefusal> | null;
    return (value?.kind === "start_refused" || value?.kind === "refused") &&
      typeof value.reason === "string"
      ? { kind: value.kind, reason: value.reason }
      : null;
  };

  const attemptRow = (runId: string, name: string) =>
    sql<AttemptDbRow>`SELECT * FROM fork_wf_attempts
      WHERE run_id = ${runId} AND attempt_key = ${name}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toAttempt(rows[0]))),
    );

  const attempt = read("Could not read a workflow attempt.", attemptRow);

  const attemptsOf = read("Could not read workflow attempts.", (runId: string, callName: string) =>
    sql<AttemptDbRow>`SELECT * FROM fork_wf_attempts
      WHERE run_id = ${runId} AND call_name = ${callName} ORDER BY attempt_index`.pipe(
      Effect.map((rows) => rows.map(toAttempt)),
    ),
  );

  // rowid breaks ties inside one millisecond, so the order is the order the calls were made.
  const allAttemptsOfRun = read("Could not read workflow attempts.", (runId: string) =>
    sql<AttemptDbRow>`SELECT * FROM fork_wf_attempts
      WHERE run_id = ${runId} ORDER BY created_at, rowid`.pipe(
      Effect.map((rows) => rows.map(toAttempt)),
    ),
  );

  // Ordered by the call's journal seq, so a retry journaled later still resumes in its call's place.
  const heldAttempts = read("Could not read workflow attempts.", (runId: string) =>
    sql<AttemptDbRow>`SELECT a.* FROM fork_wf_attempts a
      LEFT JOIN fork_wf_events e ON e.run_id = a.run_id AND e.kind = 'call' AND e.call_name = a.call_name
      WHERE a.run_id = ${runId} AND a.status = 'held'
      ORDER BY COALESCE(e.seq, 9223372036854775807), a.attempt_index, a.rowid`.pipe(
      Effect.map((rows) => rows.map(toAttempt)),
    ),
  );

  const heldCountsOfRun = read("Could not count held workflow attempts.", (runId: string) =>
    sql<{
      readonly paused: number | null;
      readonly capacity: number | null;
    }>`SELECT sum(hold_reason = 'paused') AS paused, sum(hold_reason = 'capacity') AS capacity
      FROM fork_wf_attempts WHERE run_id = ${runId} AND status = 'held'`.pipe(
      Effect.map((rows) => ({ paused: rows[0]?.paused ?? 0, capacity: rows[0]?.capacity ?? 0 })),
    ),
  );

  const openRunsWithHeldAttempts = read(
    "Could not read held workflow attempts.",
    (callerThreadIds?: ReadonlyArray<string>) =>
      sql<{ readonly run_id: string }>`SELECT DISTINCT j.run_id FROM fork_wf_jobs j
        JOIN fork_wf_attempts a ON a.run_id = j.run_id AND a.status = 'held'
        WHERE j.state IN ('admitted', 'running') AND j.paused_at IS NULL
          AND (${callerThreadIds === undefined ? 1 : 0} = 1
            OR j.caller_thread_id IN (SELECT value FROM json_each(${jsonText(callerThreadIds ?? [])})))
        ORDER BY j.created_at, j.run_id`.pipe(Effect.map((rows) => rows.map((row) => row.run_id))),
  );

  const writeAttempt = Effect.fn("forkWorkflows.writeAttempt")(function* (
    input: AttemptInput,
    status: "journaled" | "admitted",
  ) {
    const at = yield* now;
    const key = input.attemptKey ?? input.callName;
    yield* sql`INSERT INTO fork_wf_attempts (run_id, call_name, attempt_index, attempt_key,
          payload_json, payload_hash, model_json, route_json, status, hold_reason, reservation_id,
          created_at, updated_at)
        VALUES (${input.runId}, ${input.callName}, ${input.attemptIndex ?? 0}, ${key},
          ${input.payloadJson}, ${input.payloadHash}, ${input.modelJson ?? null},
          ${input.routeJson ?? null}, ${status}, NULL, ${input.reservationId}, ${at}, ${at})
        ON CONFLICT (run_id, attempt_key) DO UPDATE SET
          reservation_id = CASE WHEN fork_wf_attempts.status IN ('journaled', 'held')
            THEN excluded.reservation_id ELSE fork_wf_attempts.reservation_id END,
          status = CASE WHEN fork_wf_attempts.status IN ('journaled', 'held')
            THEN excluded.status ELSE fork_wf_attempts.status END,
          hold_reason = CASE WHEN fork_wf_attempts.status IN ('journaled', 'held')
            THEN excluded.hold_reason ELSE fork_wf_attempts.hold_reason END,
          updated_at = excluded.updated_at`;
    return (yield* attemptRow(input.runId, key))!;
  });

  const journalAttempt: WorkflowsJobStore["Service"]["journalAttempt"] = (input) =>
    tx(
      "Could not record a workflow attempt.",
      writeAttempt(input, input.reservationId === null ? "journaled" : "admitted"),
    );

  const decideAttempt: WorkflowsJobStore["Service"]["decideAttempt"] = (input) =>
    tx(
      "Could not decide a workflow attempt.",
      Effect.gen(function* () {
        const job = yield* jobByRunId(input.runId);
        if (job === null || (job.state !== "admitted" && job.state !== "running")) {
          return { _tag: "Stopping" } satisfies AttemptDecision;
        }
        const key = input.attemptKey ?? input.callName;
        const prior = yield* attemptRow(input.runId, key);
        if (prior !== null && prior.status === "admitted") {
          return { _tag: "Admitted", row: prior } satisfies AttemptDecision;
        }
        if (prior !== null && prior.status !== "journaled" && prior.status !== "held") {
          return { _tag: "Closed", row: prior } satisfies AttemptDecision;
        }
        const capacity = input.capacity;
        const hold: HoldReason | null =
          job.pausedAt !== null ? "paused" : capacity._tag === "Full" ? "capacity" : null;
        const reservationId =
          hold === null && capacity._tag === "Reserved" ? capacity.reservationId : null;
        const status = hold !== null ? "held" : reservationId === null ? "journaled" : "admitted";
        const at = yield* now;
        yield* sql`INSERT INTO fork_wf_attempts (run_id, call_name, attempt_index, attempt_key,
            payload_json, payload_hash, model_json, route_json, status, hold_reason, reservation_id,
            created_at, updated_at)
          VALUES (${input.runId}, ${input.callName}, ${input.attemptIndex ?? 0}, ${key},
            ${input.payloadJson}, ${input.payloadHash}, ${input.modelJson ?? null},
            ${input.routeJson ?? null}, ${status}, ${hold}, ${reservationId}, ${at}, ${at})
          ON CONFLICT (run_id, attempt_key) DO UPDATE SET status = excluded.status,
            hold_reason = excluded.hold_reason, reservation_id = excluded.reservation_id,
            updated_at = excluded.updated_at`;
        const row = (yield* attemptRow(input.runId, key))!;
        return hold === null
          ? ({ _tag: "Admitted", row } satisfies AttemptDecision)
          : ({ _tag: "Held", reason: hold, row } satisfies AttemptDecision);
      }),
    );

  const setPause = (runId: string, by: PausedBy | null) =>
    tx(
      by === null ? "Could not resume a workflow script." : "Could not pause a workflow script.",
      Effect.gen(function* () {
        const row = yield* jobByRunId(runId);
        if (row === null || (row.state !== "admitted" && row.state !== "running")) return null;
        const paused = by !== null;
        if ((row.pausedAt !== null) !== paused) {
          const at = yield* now;
          yield* sql`UPDATE fork_wf_jobs SET paused_at = ${paused ? at : null},
            paused_by = ${by}, pause_seq = pause_seq + 1, updated_at = ${at}
            WHERE run_id = ${runId}`;
        }
        const after = (yield* jobByRunId(runId))!;
        return {
          state: { paused, pausedBy: after.pausedBy, pauseSeq: after.pauseSeq },
          callerThreadId: after.callerThreadId,
        };
      }),
    ).pipe(
      Effect.tap((written) =>
        Effect.sync(() => {
          if (written === null) return;
          publishThreadRun(written.callerThreadId, runId);
          publishJobChange(written.callerThreadId);
        }),
      ),
      Effect.map((written): PauseState | null => written?.state ?? null),
    );

  const pauseJob: WorkflowsJobStore["Service"]["pauseJob"] = (runId, by) => setPause(runId, by);
  const resumeJob: WorkflowsJobStore["Service"]["resumeJob"] = (runId) => setPause(runId, null);

  const steerRow = (runId: string, seq: number) =>
    sql<SteerDbRow>`SELECT * FROM fork_wf_steers WHERE run_id = ${runId} AND seq = ${seq}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toSteer(rows[0]))),
    );

  const insertSteer: WorkflowsJobStore["Service"]["insertSteer"] = (input) =>
    tx(
      "Could not record a workflow steer.",
      Effect.gen(function* () {
        if (input.seq !== undefined) {
          const known = yield* steerRow(input.runId, input.seq);
          if (known !== null) return { row: known, existing: true };
        }
        const seq =
          input.seq ??
          (yield* sql<{ readonly n: number }>`SELECT COALESCE(MAX(seq), 0) + 1 AS n
            FROM fork_wf_steers WHERE run_id = ${input.runId}`)[0]!.n;
        const ids = steerIds(input.runId, seq);
        const at = yield* now;
        yield* sql`INSERT INTO fork_wf_steers (run_id, seq, call_name, attempt_index, child_run_id,
            child_thread_id, target_run_id, client_request_id, command_id, message_id, text, by,
            state, at, updated_at)
          VALUES (${input.runId}, ${seq}, ${input.callName}, ${input.attemptIndex},
            ${input.childRunId}, ${input.childThreadId}, ${input.targetRunId},
            ${ids.clientRequestId}, ${ids.commandId}, ${ids.messageId}, ${input.text}, ${input.by},
            'pending', ${at}, ${at})`;
        return { row: (yield* steerRow(input.runId, seq))!, existing: false };
      }),
    );

  const getSteer = read("Could not read a workflow steer.", steerRow);
  const listSteers = read("Could not read workflow steers.", (runId: string) =>
    sql<SteerDbRow>`SELECT * FROM fork_wf_steers WHERE run_id = ${runId} ORDER BY seq`.pipe(
      Effect.map((rows) => rows.map(toSteer)),
    ),
  );
  const pendingOrQueuedSteers = read("Could not read workflow steers.", () =>
    sql<SteerDbRow>`SELECT * FROM fork_wf_steers WHERE state IN ('pending', 'queued')
      ORDER BY at, run_id, seq`.pipe(Effect.map((rows) => rows.map(toSteer))),
  );

  const updateSteer: WorkflowsJobStore["Service"]["updateSteer"] = (runId, seq, patch) =>
    tx(
      "Could not update a workflow steer.",
      Effect.gen(function* () {
        const row = yield* steerRow(runId, seq);
        if (row === null || (row.state !== "pending" && row.state !== "queued")) return row;
        const landed = patch.landedRunId === undefined ? row.landedRunId : patch.landedRunId;
        const error = patch.error === undefined ? row.error : patch.error;
        yield* sql`UPDATE fork_wf_steers SET state = ${patch.state}, landed_run_id = ${landed},
            error = ${error}, updated_at = ${yield* now}
          WHERE run_id = ${runId} AND seq = ${seq}`;
        return yield* steerRow(runId, seq);
      }),
    );

  const refuseAttempt: WorkflowsJobStore["Service"]["refuseAttempt"] = (input, refusal) =>
    tx(
      "Could not record a refused workflow attempt.",
      Effect.gen(function* () {
        const at = yield* now;
        const key = input.attemptKey ?? input.callName;
        yield* sql`INSERT INTO fork_wf_attempts (run_id, call_name, attempt_index, attempt_key,
              payload_json, payload_hash, model_json, route_json, status, outcome_json,
              created_at, updated_at)
            VALUES (${input.runId}, ${input.callName}, ${input.attemptIndex ?? 0}, ${key},
              ${input.payloadJson}, ${input.payloadHash}, ${input.modelJson ?? null},
              ${input.routeJson ?? null}, 'refused', ${jsonText(refusal)}, ${at}, ${at})
            ON CONFLICT (run_id, attempt_key) DO UPDATE SET status = 'refused', hold_reason = NULL,
              outcome_json = excluded.outcome_json, updated_at = excluded.updated_at
            WHERE fork_wf_attempts.status IN ('journaled', 'held') AND fork_wf_attempts.child_run_id IS NULL`;
        return (yield* attemptRow(input.runId, key))!;
      }),
    );

  const retryCount: WorkflowsJobStore["Service"]["retryCount"] = (runId) =>
    tx(
      "Could not count workflow retries.",
      sql<{ readonly retries: number }>`SELECT count(*) AS retries FROM fork_wf_attempts
        WHERE run_id = ${runId} AND attempt_index > 0`.pipe(
        Effect.map((rows) => rows[0]?.retries ?? 0),
      ),
    );

  const appendAttempt: WorkflowsJobStore["Service"]["appendAttempt"] = (next) =>
    tx(
      "Could not record a workflow retry.",
      Effect.gen(function* () {
        const at = yield* now;
        yield* sql`UPDATE fork_wf_attempts SET status = 'settled', token_delta = ${next.failed.tokenDelta},
            token_unknown = ${next.failed.tokenUnknown ? 1 : 0}, charged = 1, updated_at = ${at}
          WHERE run_id = ${next.runId} AND attempt_key = ${next.failed.attemptKey} AND charged = 0`;
        yield* sql`INSERT INTO fork_wf_attempts (run_id, call_name, attempt_index, attempt_key,
            payload_json, payload_hash, model_json, route_json, decision_json, status, created_at, updated_at)
          VALUES (${next.runId}, ${next.callName}, ${next.attemptIndex}, ${next.attemptKey},
            ${next.payloadJson}, ${next.payloadHash}, ${next.modelJson}, ${next.routeJson},
            ${next.decisionJson}, 'journaled', ${at}, ${at})
          ON CONFLICT (run_id, attempt_key) DO NOTHING`;
        return (yield* attemptRow(next.runId, next.attemptKey))!;
      }),
    );

  const spentIn = (runId: string, excludeCall: string | null) =>
    sql<{ readonly spent: number }>`SELECT
        COALESCE((SELECT sum(json_extract(body_json, '$.delta')) FROM fork_wf_events
          WHERE run_id = ${runId} AND kind = 'budget'), 0)
        + COALESCE((SELECT sum(a.token_delta) FROM fork_wf_attempts a
          WHERE a.run_id = ${runId} AND a.charged = 1
            AND (${excludeCall} IS NULL OR a.call_name <> ${excludeCall})
            AND NOT EXISTS (SELECT 1 FROM fork_wf_events e
              WHERE e.run_id = a.run_id AND e.call_name = a.call_name AND e.kind = 'budget')), 0)
        AS spent`.pipe(Effect.map((rows) => rows[0]?.spent ?? 0));

  const spentTotal: WorkflowsJobStore["Service"]["spentTotal"] = (runId) =>
    tx("Could not read the workflow spend.", spentIn(runId, null));

  const bindAttemptChild: WorkflowsJobStore["Service"]["bindAttemptChild"] = (
    runId,
    name,
    childRunId,
  ) =>
    tx(
      "Could not bind a workflow attempt.",
      Effect.gen(function* () {
        const rows = yield* sql<{
          readonly run_id: string;
        }>`UPDATE fork_wf_attempts SET child_run_id = ${childRunId}, updated_at = ${yield* now}
          WHERE run_id = ${runId} AND attempt_key = ${name} AND status IN ('journaled', 'admitted')
            AND (child_run_id IS NULL OR child_run_id = ${childRunId}) RETURNING run_id`;
        return rows.length > 0;
      }),
    );

  const closeAttempt: WorkflowsJobStore["Service"]["closeAttempt"] = Effect.fn(
    "forkWorkflows.closeAttempt",
  )(
    function* (runId: string, name: string, status: "settled" | "refused" | "stopped") {
      yield* sql`UPDATE fork_wf_attempts SET status = ${status}, hold_reason = NULL, updated_at = ${yield* now}
      WHERE run_id = ${runId} AND attempt_key = ${name} AND status IN ('journaled', 'admitted', 'held')`;
    },
    Effect.mapError(storeError("Could not close a workflow attempt.")),
  );

  const closeUnboundAttempt: WorkflowsJobStore["Service"]["closeUnboundAttempt"] = (
    runId,
    name,
    close,
    attemptKey = name,
  ) =>
    tx(
      "Could not close a workflow attempt.",
      Effect.gen(function* () {
        const first = attemptKey === name;
        const bound = (yield* attemptRow(runId, attemptKey))?.childRunId ?? null;
        const recorded =
          bound ?? (first ? (yield* callRow(runId, name))?.childRunId : null) ?? null;
        if (recorded !== null) return recorded;
        yield* sql`UPDATE fork_wf_attempts SET status = ${close.status}, hold_reason = NULL,
            outcome_json = ${close.refusal === undefined ? null : jsonText(close.refusal)},
            updated_at = ${yield* now}
          WHERE run_id = ${runId} AND attempt_key = ${attemptKey} AND status IN ('journaled', 'admitted', 'held')
            AND child_run_id IS NULL`;
        if (first && close.startRefused !== undefined) {
          yield* sql`UPDATE fork_wf_events
            SET body_json = json_patch(body_json, ${jsonText({ startRefused: { reason: close.startRefused } })})
            WHERE run_id = ${runId} AND call_name = ${name} AND kind = 'call'`;
        }
        if (close.settle !== undefined && (yield* settleRow(runId, name)) === null) {
          yield* insertEvent(runId, "settle", name, close.settle);
        }
        return null;
      }),
    );

  const patchCall: WorkflowsJobStore["Service"]["patchCall"] = (runId, name, fields) =>
    sql`UPDATE fork_wf_events SET body_json = json_patch(body_json, ${jsonText(fields)})
      WHERE run_id = ${runId} AND call_name = ${name} AND kind = 'call'`.pipe(
      Effect.asVoid,
      Effect.mapError(storeError("Could not update a workflow call.")),
    );

  const appendSettle: WorkflowsJobStore["Service"]["appendSettle"] = (runId, name, body) =>
    tx(
      "Could not record a workflow settle.",
      Effect.gen(function* () {
        const [existing] = yield* sql<EventDbRow>`SELECT * FROM fork_wf_events
          WHERE run_id = ${runId} AND call_name = ${name} AND kind = 'settle'`;
        return existing === undefined
          ? yield* insertEvent(runId, "settle", name, body)
          : toEvent(existing);
      }),
    );

  const settleRow = (runId: string, name: string) =>
    sql<EventDbRow>`SELECT * FROM fork_wf_events
      WHERE run_id = ${runId} AND call_name = ${name} AND kind = 'settle'`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toEvent(rows[0]))),
    );

  const settleOf = read("Could not read a workflow settle.", settleRow);
  const callRows = (runId: string) =>
    sql<EventDbRow>`SELECT * FROM fork_wf_events WHERE run_id = ${runId} AND kind = 'call'
      ORDER BY seq`.pipe(Effect.map((rows) => rows.map(toEvent)));
  const budgetRows = (runId: string) =>
    sql<EventDbRow>`SELECT * FROM fork_wf_events WHERE run_id = ${runId} AND kind = 'budget'
      ORDER BY seq`.pipe(Effect.map((rows) => rows.map(toEvent)));
  const logRows = (runId: string, limit: number) =>
    sql<EventDbRow>`SELECT * FROM (SELECT * FROM fork_wf_events
      WHERE run_id = ${runId} AND kind = 'log' ORDER BY seq DESC LIMIT ${limit}) ORDER BY seq`.pipe(
      Effect.map((rows) => rows.map(toEvent)),
    );
  const calls = read("Could not read workflow calls.", callRows);
  const budgets = read("Could not read workflow budget events.", budgetRows);
  const recentLogs = read("Could not read workflow logs.", logRows);
  const settleRows = (runId: string) =>
    sql<{
      readonly call_name: string;
      readonly ok: number | null;
      readonly reason: string | null;
      readonly error: string | null;
    }>`SELECT call_name, json_extract(body_json, '$.outcome.ok') AS ok,
        json_extract(body_json, '$.outcome.reason') AS reason,
        json_extract(body_json, '$.error.message') AS error
      FROM fork_wf_events WHERE run_id = ${runId} AND kind = 'settle' ORDER BY seq`.pipe(
      Effect.map((rows) =>
        rows.map((row) => ({
          callName: row.call_name,
          ok: row.ok === null ? null : row.ok === 1,
          message: row.reason ?? row.error,
        })),
      ),
    );
  const settleSummaries = read("Could not read workflow settles.", settleRows);

  const openJobsByCallerThread = read(
    "Could not read open workflow scripts.",
    (callerThreadId: string) =>
      sql<ThreadJobDbRow>`SELECT * FROM fork_wf_jobs
        WHERE caller_thread_id = ${callerThreadId} AND run_id IS NOT NULL AND state <> 'ended'
        ORDER BY created_at DESC, start_key DESC`.pipe(Effect.map((rows) => rows.map(toThreadJob))),
  );

  // Open scripts are never capped; the history limit applies only to ended runs.
  const jobsByCallerThread: WorkflowsJobStore["Service"]["jobsByCallerThread"] = (
    callerThreadId: string,
    limit: number = 100,
  ) =>
    tx(
      "Could not read workflow scripts.",
      Effect.gen(function* () {
        const open = yield* sql<ThreadJobDbRow>`SELECT * FROM fork_wf_jobs
          WHERE caller_thread_id = ${callerThreadId} AND run_id IS NOT NULL AND state <> 'ended'
          ORDER BY created_at DESC, start_key DESC`;
        const ended = yield* sql<ThreadJobDbRow>`SELECT * FROM fork_wf_jobs
          WHERE caller_thread_id = ${callerThreadId} AND run_id IS NOT NULL AND state = 'ended'
          ORDER BY created_at DESC, start_key DESC LIMIT ${limit}`;
        return [...open, ...ended]
          .toSorted(
            (left, right) =>
              right.created_at.localeCompare(left.created_at) ||
              right.start_key.localeCompare(left.start_key),
          )
          .map(toThreadJob);
      }),
    );

  // One read transaction, so a settle and its budget charge are seen together or not at all.
  const snapshotOf = (loadJob: Effect.Effect<JobRow | null, SqlError>, logLimit: number) =>
    tx(
      "Could not read a workflow script.",
      Effect.gen(function* () {
        const job = yield* loadJob;
        if (job === null || job.runId === null) return null;
        const runId = job.runId;
        return {
          job,
          calls: yield* callRows(runId),
          settles: yield* settleRows(runId),
          budgets: yield* budgetRows(runId),
          logs: yield* logRows(runId, logLimit),
        } satisfies Snapshot;
      }),
    );
  const readSnapshot: WorkflowsJobStore["Service"]["readSnapshot"] = (runId, logLimit) =>
    snapshotOf(jobByRunId(runId), logLimit);
  const readSnapshotForThread: WorkflowsJobStore["Service"]["readSnapshotForThread"] = (
    runId,
    callerThreadId,
    logLimit,
  ) => snapshotOf(jobByRunIdForThread(runId, callerThreadId), logLimit);

  // The cumulative total is read and written in the caller's transaction, so it only ever grows.
  const chargeIn = Effect.fn("forkWorkflows.chargeIn")(function* (
    runId: string,
    name: string,
    charge: BudgetCharge,
  ) {
    const [existing] = yield* sql<EventDbRow>`SELECT * FROM fork_wf_events
      WHERE run_id = ${runId} AND call_name = ${name} AND kind = 'budget'`;
    if (existing !== undefined) return toEvent(existing);
    const [prior] = yield* sql<{
      readonly delta: number | null;
      readonly unknown: number | null;
    }>`SELECT sum(token_delta) AS delta, max(token_unknown) AS unknown FROM fork_wf_attempts
      WHERE run_id = ${runId} AND call_name = ${name} AND charged = 1`;
    const delta = charge.delta + (prior?.delta ?? 0);
    const before = yield* spentIn(runId, name);
    return yield* insertEvent(runId, "budget", name, {
      delta,
      spent: before + delta,
      usageUnknown: charge.usageUnknown || prior?.unknown === 1,
      ...(charge.threadId === undefined ? {} : { threadId: charge.threadId }),
    });
  });

  const appendBudget: WorkflowsJobStore["Service"]["appendBudget"] = (runId, name, charge) =>
    tx("Could not record a workflow budget.", chargeIn(runId, name, charge));

  const settleCharged: WorkflowsJobStore["Service"]["settleCharged"] = (
    runId,
    name,
    body,
    charge,
    attemptKey,
  ) =>
    tx(
      "Could not record a workflow settle.",
      Effect.gen(function* () {
        const budget = yield* chargeIn(runId, name, charge);
        if (attemptKey !== undefined) {
          yield* sql`UPDATE fork_wf_attempts SET charged = 1, token_delta = ${charge.delta},
              token_unknown = ${charge.usageUnknown ? 1 : 0}, hold_reason = NULL,
              status = CASE WHEN status IN ('journaled', 'admitted', 'held') THEN 'settled' ELSE status END,
              updated_at = ${yield* now}
            WHERE run_id = ${runId} AND attempt_key = ${attemptKey} AND charged = 0`;
        }
        const [existing] = yield* sql<EventDbRow>`SELECT * FROM fork_wf_events
          WHERE run_id = ${runId} AND call_name = ${name} AND kind = 'settle'`;
        const settle =
          existing === undefined
            ? yield* insertEvent(runId, "settle", name, body)
            : toEvent(existing);
        return { settle, budget };
      }),
    );

  const appendLog: WorkflowsJobStore["Service"]["appendLog"] = (runId, body) =>
    tx(
      "Could not record a workflow log.",
      Effect.gen(function* () {
        const n = (body as { readonly n?: unknown } | null)?.n;
        if (typeof n === "number") {
          const seen = yield* sql`SELECT 1 FROM fork_wf_events WHERE run_id = ${runId}
            AND kind = 'log' AND json_extract(body_json, '$.n') = ${n}`;
          if (seen.length > 0) return;
        }
        yield* insertEvent(runId, "log", null, body);
      }),
    );

  const transition: WorkflowsJobStore["Service"]["transition"] = (runId, from, to) =>
    tx(
      "Could not move a workflow script.",
      Effect.gen(function* () {
        const row = yield* jobByRunId(runId);
        if (row === null || !from.includes(row.state)) return false;
        const at = yield* now;
        yield* sql`UPDATE fork_wf_jobs SET state = ${to}, updated_at = ${at} WHERE run_id = ${runId}`;
        return true;
      }),
    );

  const stopping: WorkflowsJobStore["Service"]["stopping"] = (runId, from, reason, resultJson) =>
    tx(
      "Could not stop a workflow script.",
      Effect.gen(function* () {
        const row = yield* jobByRunId(runId);
        if (row === null) return null;
        if (row.state === "stopping" && row.drainReason !== null) {
          return { reason: row.drainReason, resultJson: row.resultJson };
        }
        if (!from.includes(row.state)) return null;
        const at = yield* now;
        yield* sql`UPDATE fork_wf_jobs SET state = 'stopping', drain_reason = ${reason},
          result_json = ${resultJson}, updated_at = ${at} WHERE run_id = ${runId}`;
        return { reason, resultJson };
      }),
    );

  const finish: WorkflowsJobStore["Service"]["finish"] = (runId) =>
    transition(runId, ["stopping"], "finishing");

  const insertWake = (runId: string, wake: WakeInput, at: string, abandonedReason?: string) =>
    sql<{
      readonly command_id: string;
    }>`INSERT OR IGNORE INTO fork_wf_wakes (command_id, message_id, run_id, thread_id,
      project_id, text, state, last_error, attempts, next_at, created_at, updated_at)
      VALUES (${wake.commandId}, ${wake.messageId}, ${runId}, ${wake.threadId},
      ${wake.projectId}, ${wake.text}, ${abandonedReason === undefined ? "pending" : "abandoned"},
      ${abandonedReason ?? null}, 0, ${at}, ${at}, ${at})
      RETURNING command_id`.pipe(Effect.map((rows) => rows.length > 0));

  const ended: WorkflowsJobStore["Service"]["ended"] = (runId, outcome, detail, wake) =>
    tx(
      "Could not end a workflow script.",
      Effect.gen(function* () {
        const at = yield* now;
        const suppressed = yield* sql<{
          readonly wake_suppressed: number;
          readonly wake_suppressed_reason: string | null;
        }>`SELECT wake_suppressed, wake_suppressed_reason FROM fork_wf_jobs WHERE run_id = ${runId}`;
        yield* sql`UPDATE fork_wf_jobs SET state = 'ended', outcome = ${outcome},
          outcome_detail = ${detail}, updated_at = ${at}
          WHERE run_id = ${runId} AND state <> 'ended'`;
        const reason =
          suppressed[0]?.wake_suppressed === 1
            ? (suppressed[0].wake_suppressed_reason ?? "wake suppressed")
            : undefined;
        return yield* insertWake(runId, wake, at, reason);
      }),
    );

  const suppressWake: WorkflowsJobStore["Service"]["suppressWake"] = (runId, reason) =>
    tx(
      "Could not suppress a workflow script's wake.",
      Effect.gen(function* () {
        const at = yield* now;
        yield* sql`UPDATE fork_wf_jobs SET wake_suppressed = 1, wake_suppressed_reason = ${reason},
          updated_at = ${at} WHERE run_id = ${runId}`;
        yield* sql`UPDATE fork_wf_wakes SET state = 'abandoned', last_error = ${reason},
          updated_at = ${at} WHERE run_id = ${runId} AND state = 'pending'
          AND command_id = ${`fork-wf:${runId}:end`}`;
      }),
    );

  const abandonPendingWakesForCallers: WorkflowsJobStore["Service"]["abandonPendingWakesForCallers"] =
    (threadIds, reason) =>
      threadIds.length === 0
        ? Effect.succeed(0)
        : tx(
            "Could not abandon workflow wakes.",
            Effect.gen(function* () {
              const at = yield* now;
              const rows = yield* sql<{
                readonly command_id: string;
              }>`UPDATE fork_wf_wakes SET state = 'abandoned', last_error = ${reason},
                updated_at = ${at} WHERE state = 'pending' AND thread_id IN ${sql.in(threadIds)}
                RETURNING command_id`;
              return rows.length;
            }),
          );

  const notice: WorkflowsJobStore["Service"]["notice"] = (wake) =>
    tx(
      "Could not record a workflow notice.",
      Effect.gen(function* () {
        return yield* insertWake(wake.runId, wake, yield* now);
      }),
    );

  const wakeBy = (commandId: string) =>
    sql<WakeDbRow>`SELECT * FROM fork_wf_wakes WHERE command_id = ${commandId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toWake(rows[0]))),
    );

  const wake = read("Could not read a workflow wake.", wakeBy);
  const pendingWakes = read("Could not read pending workflow wakes.", (at: string) =>
    sql<WakeDbRow>`SELECT * FROM fork_wf_wakes WHERE state = 'pending' AND next_at <= ${at}
      ORDER BY created_at, command_id`.pipe(Effect.map((rows) => rows.map(toWake))),
  );

  const markWake: WorkflowsJobStore["Service"]["markWake"] = (commandId, outcome) =>
    tx(
      "Could not update a workflow wake.",
      Effect.gen(function* () {
        const row = yield* wakeBy(commandId);
        if (row === null || row.state !== "pending") return row;
        const at = yield* now;
        if (outcome._tag === "Sent") {
          yield* sql`UPDATE fork_wf_wakes SET state = 'sent', delivery = ${outcome.delivery},
            last_error = NULL, attempts = attempts + 1, updated_at = ${at}
            WHERE command_id = ${commandId}`;
        } else if (outcome._tag === "Failed") {
          yield* sql`UPDATE fork_wf_wakes SET attempts = attempts + 1, last_error = ${outcome.error},
            next_at = ${outcome.nextAt}, updated_at = ${at} WHERE command_id = ${commandId}`;
        } else {
          yield* sql`UPDATE fork_wf_wakes SET state = 'abandoned', last_error = ${outcome.reason},
            updated_at = ${at} WHERE command_id = ${commandId}`;
        }
        return yield* wakeBy(commandId);
      }),
    );

  const callerOfChildRun = Effect.fn("forkWorkflows.callerOfChildRun")(function* (
    childRunId: string,
  ) {
    return yield* Effect.gen(function* () {
      const viaAttempt = yield* sql<{
        readonly caller_thread_id: string;
        readonly run_id: string;
        readonly call_name: string;
        readonly attempt_index: number;
      }>`SELECT j.caller_thread_id, a.run_id, a.call_name, a.attempt_index FROM fork_wf_attempts a
        JOIN fork_wf_jobs j ON j.run_id = a.run_id
        WHERE a.child_run_id = ${childRunId} LIMIT 1`;
      const attempt = viaAttempt[0];
      if (attempt !== undefined) {
        return {
          callerThreadId: attempt.caller_thread_id,
          scriptRunId: attempt.run_id,
          callName: attempt.call_name,
          attempt: attempt.attempt_index,
        };
      }
      const viaEvent = yield* sql<{
        readonly caller_thread_id: string;
        readonly run_id: string;
        readonly call_name: string;
      }>`SELECT j.caller_thread_id, e.run_id, e.call_name FROM fork_wf_events e
        JOIN fork_wf_jobs j ON j.run_id = e.run_id
        WHERE e.kind = 'call' AND e.child_run_id = ${childRunId} LIMIT 1`;
      const event = viaEvent[0];
      return event === undefined
        ? null
        : {
            callerThreadId: event.caller_thread_id,
            scriptRunId: event.run_id,
            callName: event.call_name,
            attempt: 0,
          };
    }).pipe(Effect.mapError(storeError("Could not look up a workflow child.")));
  });

  const workersByCaller = Effect.fn("forkWorkflows.workersByCaller")(function* (
    callerThreadId: string,
  ) {
    return yield* Effect.gen(function* () {
      const fromEvents = yield* sql<{
        readonly child_run_id: string;
        readonly run_id: string;
        readonly call_name: string;
      }>`SELECT e.child_run_id, e.run_id, e.call_name FROM fork_wf_events e
        JOIN fork_wf_jobs j ON j.run_id = e.run_id
        WHERE e.kind = 'call' AND e.child_run_id IS NOT NULL AND j.caller_thread_id = ${callerThreadId}`;
      const fromAttempts = yield* sql<{
        readonly child_run_id: string;
        readonly run_id: string;
        readonly call_name: string;
        readonly attempt_index: number;
      }>`SELECT a.child_run_id, a.run_id, a.call_name, a.attempt_index FROM fork_wf_attempts a
        JOIN fork_wf_jobs j ON j.run_id = a.run_id
        WHERE a.child_run_id IS NOT NULL AND j.caller_thread_id = ${callerThreadId}`;
      const found = new Map<string, ChildRunOrigin & { readonly childRunId: string }>();
      for (const row of fromEvents) {
        found.set(row.child_run_id, {
          childRunId: row.child_run_id,
          callerThreadId,
          scriptRunId: row.run_id,
          callName: row.call_name,
          attempt: 0,
        });
      }
      for (const row of fromAttempts) {
        found.set(row.child_run_id, {
          childRunId: row.child_run_id,
          callerThreadId,
          scriptRunId: row.run_id,
          callName: row.call_name,
          attempt: row.attempt_index,
        });
      }
      return [...found.values()];
    }).pipe(Effect.mapError(storeError("Could not list workflow children.")));
  });

  const liveWorkersOfRun = Effect.fn("forkWorkflows.liveWorkersOfRun")(function* (runId: string) {
    return yield* Effect.gen(function* () {
      const caller = (yield* jobByRunId(runId))?.callerThreadId;
      if (caller === undefined) return [];
      const rows = yield* sql<{
        readonly child_run_id: string;
        readonly call_name: string;
        readonly attempt: number;
      }>`SELECT e.child_run_id AS child_run_id, e.call_name AS call_name, 0 AS attempt
          FROM fork_wf_events e
          WHERE e.run_id = ${runId} AND e.kind = 'call' AND e.child_run_id IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM fork_wf_events s
              WHERE s.run_id = e.run_id AND s.kind = 'settle' AND s.call_name = e.call_name)
            AND NOT EXISTS (SELECT 1 FROM fork_wf_attempts a
              WHERE a.run_id = e.run_id AND a.attempt_key = e.call_name
                AND a.status IN ('settled', 'refused', 'stopped'))
        UNION
        SELECT a.child_run_id, a.call_name, a.attempt_index
          FROM fork_wf_attempts a
          WHERE a.run_id = ${runId} AND a.child_run_id IS NOT NULL
            AND a.status IN ('journaled', 'held', 'admitted')
            AND NOT EXISTS (SELECT 1 FROM fork_wf_events s
              WHERE s.run_id = a.run_id AND s.kind = 'settle' AND s.call_name = a.call_name)`;
      return rows.map((row) => ({
        childRunId: row.child_run_id,
        callerThreadId: caller,
        scriptRunId: runId,
        callName: row.call_name,
        attempt: row.attempt,
      }));
    }).pipe(Effect.mapError(storeError("Could not list live workflow children.")));
  });

  const callerOf = Effect.fn("forkWorkflows.callerOf")(function* (runId: string) {
    const known = callers.get(runId);
    if (known !== undefined) return known;
    const row = yield* jobByRunId(runId);
    if (row !== null) callers.set(runId, row.callerThreadId);
    return row?.callerThreadId;
  });

  // Announced after the write returns, so a reader woken by it sees the committed rows.
  const announcing =
    <Args extends readonly [string, ...Array<unknown>], A>(
      write: (...args: Args) => Effect.Effect<A, Failure>,
    ) =>
    (...args: Args): Effect.Effect<A, Failure> =>
      write(...args).pipe(
        Effect.tap(() =>
          callerOf(args[0]).pipe(
            Effect.tap((thread) =>
              thread === undefined
                ? Effect.void
                : Effect.sync(() => publishThreadRun(thread, args[0])),
            ),
            Effect.ignore,
          ),
        ),
      );

  return WorkflowsJobStore.of({
    admit,
    refused,
    started,
    job,
    jobByRun,
    jobsByCallerThread,
    openJobsByCallerThread,
    readSnapshot,
    readSnapshotForThread,
    openJobs,
    callerOfChildRun,
    workersByCaller,
    liveWorkersOfRun,
    journalAttempt,
    attempt,
    attemptsOf,
    allAttemptsOfRun,
    heldAttempts,
    heldCountsOfRun,
    openRunsWithHeldAttempts,
    decideAttempt: Effect.fn("WorkflowsJobStore.decideAttempt")((input) =>
      announcing((_runId: string) => decideAttempt(input))(input.runId),
    ),
    pauseJob,
    resumeJob,
    insertSteer: Effect.fn("WorkflowsJobStore.insertSteer")((input) =>
      announcing((_runId: string) => insertSteer(input))(input.runId),
    ),
    getSteer,
    listSteers,
    pendingOrQueuedSteers,
    updateSteer: announcing(updateSteer),
    appendAttempt,
    refuseAttempt,
    retryCount,
    spentTotal,
    bindAttemptChild,
    closeAttempt,
    closeUnboundAttempt: announcing(closeUnboundAttempt),
    events,
    call,
    appendCall: announcing(appendCall),
    setChild: announcing(setChild),
    patchCall: announcing(patchCall),
    appendSettle: announcing(appendSettle),
    appendLog: announcing(appendLog),
    appendBudget: announcing(appendBudget),
    settleCharged: announcing(settleCharged),
    settleOf,
    calls,
    settleSummaries,
    budgets,
    recentLogs,
    notice,
    transition: announcing(transition),
    stopping: announcing(stopping),
    finish: announcing(finish),
    ended: Effect.fn("forkWorkflows.endedAnnounced")(function* (
      runId: string,
      outcome: JobOutcome,
      detail: string | null,
      wake: WakeInput,
    ) {
      const written = yield* announcing(ended)(runId, outcome, detail, wake);
      const thread = yield* callerOf(runId).pipe(Effect.orElseSucceed(() => undefined));
      if (thread !== undefined) publishJobChange(thread);
      return written;
    }),
    suppressWake,
    abandonPendingWakesForCallers,
    wake,
    pendingWakes,
    markWake,
  });
});

export const layerFile = (filename: string) =>
  Layer.effect(WorkflowsJobStore, make).pipe(
    Layer.provide(NodeSqliteClient.layer({ filename, spanAttributes: { "db.name": "workflows" } })),
  );

export const layerMemory = layerFile(":memory:");

interface SharedStore {
  users: number;
  readonly scope: Scope.Closeable;
  readonly store: WorkflowsJobStore["Service"];
}

const shared = new Map<string, SharedStore>();
const sharing = Semaphore.makeUnsafe(1);

// Every layer graph (the engine host, the routes, the MCP tools) lands on one handle per file.
const sharedFile = (filename: string) =>
  Layer.effect(
    WorkflowsJobStore,
    Effect.acquireRelease(
      sharing.withPermits(1)(
        Effect.gen(function* () {
          const known = shared.get(filename);
          if (known !== undefined) {
            known.users += 1;
            return known;
          }
          const scope = yield* Scope.make();
          const context = yield* Layer.buildWithScope(layerFile(filename), scope).pipe(
            Effect.onError(() => Scope.close(scope, Exit.void)),
          );
          const entry: SharedStore = {
            users: 1,
            scope,
            store: Context.get(context, WorkflowsJobStore),
          };
          shared.set(filename, entry);
          return entry;
        }),
      ),
      (entry) =>
        sharing.withPermits(1)(
          Effect.suspend(() => {
            entry.users -= 1;
            if (entry.users > 0) return Effect.void;
            if (shared.get(filename) === entry) shared.delete(filename);
            return Scope.close(entry.scope, Exit.void);
          }),
        ),
    ).pipe(Effect.map((entry) => entry.store)),
  );

export const storeLayer = Layer.unwrap(
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = path.join(config.stateDir, "fork");
    yield* fileSystem.makeDirectory(directory, { recursive: true });
    return sharedFile(path.join(directory, "workflows.sqlite"));
  }),
).pipe(Layer.orDie);
