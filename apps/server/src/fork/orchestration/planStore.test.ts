import * as NodeSqlite from "node:sqlite";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { CommandId } from "@t3tools/contracts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { SqlError } from "effect/sql/SqlError";

import { delegateRequestKey } from "./admission.ts";
import {
  V13_DROP_STATEMENTS,
  V14_TO_V13_STATEMENTS,
  V15_TO_V14_STATEMENTS,
  V17_TO_V16_STATEMENTS,
  V19_TO_V18_STATEMENTS,
} from "./planV9.testkit.ts";
import { planDelegateNamespace } from "./plan.ts";
import {
  buildPlanView,
  isPlanApproved,
  parsePlanBatchDecisions,
  planFindingsLimitOf,
  type ShapeWrite,
} from "./planStore.ts";
import { PLAN_LIMITS, PlanView, PlanViewId } from "./planWire.ts";
import {
  KNOWN_VERSION,
  layerFile,
  layerFromSql,
  layerMemory,
  OrchStore,
  OrchStoreError,
} from "./store.ts";

const SHA_A = "a".repeat(40);
const SHA_B = "b".repeat(40);
const SHA_C = "c".repeat(40);
const HASH_A = "1".repeat(64);
const HASH_B = "2".repeat(64);
const decodePlanView = Schema.decodeEffect(PlanView);

const tempFile = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-orch-plan-store-" });
  return path.join(directory, "orchestration.sqlite");
});

const withRawFile = <A, E>(
  body: (
    filename: string,
    store: OrchStore["Service"],
    db: NodeSqlite.DatabaseSync,
  ) => Effect.Effect<A, E>,
) =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    return yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      const db = yield* Effect.acquireRelease(
        Effect.sync(() => {
          const handle = new NodeSqlite.DatabaseSync(filename);
          handle.exec("PRAGMA foreign_keys = ON; PRAGMA recursive_triggers = ON;");
          return handle;
        }),
        (handle) => Effect.sync(() => handle.close()),
      );
      return yield* body(filename, store, db);
    }).pipe(Effect.provide(layerFile(filename)));
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped);

const expectSqlFailure = (db: NodeSqlite.DatabaseSync, statement: string, fragment: string) => {
  let caught: unknown;
  try {
    db.exec(statement);
  } catch (error) {
    caught = error;
  }
  expect(caught).toBeDefined();
  expect(String(caught)).toContain(fragment);
};

const downgradeFileToV4 = (filename: string) => {
  const db = new NodeSqlite.DatabaseSync(filename);
  try {
    db.exec("PRAGMA foreign_keys = OFF;");
    for (const statement of [
      ...V17_TO_V16_STATEMENTS,
      "ALTER TABLE fork_orch_modes DROP COLUMN require_reviewed_plan",
      "ALTER TABLE fork_orch_roles DROP COLUMN can_delegate",
      "ALTER TABLE fork_orch_modes DROP COLUMN unassigned_can_delegate",
      "DROP TABLE fork_orch_promotions",
      "ALTER TABLE fork_orch_members DROP COLUMN review_subject",
      "ALTER TABLE fork_orch_reservations DROP COLUMN review_subject",
      "DROP TABLE fork_orch_role_guidelines",
      "DROP TABLE fork_orch_questions",
      "DROP TABLE fork_orch_plan_attempts",
      "DROP TABLE fork_orch_plan_findings",
      "DROP TABLE fork_orch_plan_decisions",
      "DROP TABLE fork_orch_plan_edges",
      "DROP TABLE fork_orch_plan_nodes",
      "DROP TABLE fork_orch_plan_stamps",
      "DROP TABLE fork_orch_plans",
      "DROP TABLE fork_orch_outbox",
      `CREATE TABLE fork_orch_outbox (
        command_id    TEXT PRIMARY KEY,
        message_id    TEXT NOT NULL,
        thread_id     TEXT NOT NULL,
        kind          TEXT NOT NULL CHECK (kind IN ('unpark','bubble_up','quiet','silent_exit','ancestor_cancel','failover','achat')),
        dedupe_key    TEXT NOT NULL UNIQUE,
        subject_id    TEXT,
        from_revision INTEGER,
        title         TEXT,
        text          TEXT NOT NULL,
        created_by    TEXT NOT NULL CHECK (created_by IN ('user','agent')),
        state         TEXT NOT NULL CHECK (state IN ('pending','sent','abandoned')),
        delivery      TEXT CHECK (delivery IN ('started','queued','steered','restarted')),
        last_error    TEXT,
        attempts      INTEGER NOT NULL DEFAULT 0,
        next_at       TEXT NOT NULL,
        created_at    TEXT NOT NULL,
        updated_at    TEXT NOT NULL,
        binding_revision INTEGER,
        CHECK (kind <> 'unpark' OR (subject_id IS NOT NULL AND from_revision IS NOT NULL AND title IS NOT NULL))
      )`,
      `CREATE INDEX fork_orch_outbox_pending ON fork_orch_outbox (next_at) WHERE state = 'pending'`,
      `CREATE UNIQUE INDEX fork_orch_outbox_unpark ON fork_orch_outbox (thread_id, subject_id, from_revision) WHERE kind = 'unpark'`,
      `CREATE INDEX fork_orch_outbox_achat_pending ON fork_orch_outbox (thread_id) WHERE kind = 'achat' AND state = 'pending'`,
      "PRAGMA user_version = 4",
    ]) {
      db.exec(statement);
    }
  } finally {
    db.close();
  }
};

it.effect(
  "migrates v4 to v5 preserving all 7 outbox kinds, 18 columns, 3 verbatim indexes, CHECKs, and FK integrity",
  () =>
    Effect.gen(function* () {
      const filename = yield* tempFile;
      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
      downgradeFileToV4(filename);

      const v4Db = new NodeSqlite.DatabaseSync(filename);
      const v4IndexSql = new Map<string, string>();
      const v4Rows = [
        [
          "cmd-unpark",
          "msg-unpark",
          "root",
          "unpark",
          "unpark:root:todo-1:2",
          "todo-1",
          2,
          "Unpark title",
          "unpark body",
          "user",
          "pending",
          null,
          null,
          0,
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:00:00.000Z",
          null,
        ],
        [
          "cmd-bubble",
          "msg-bubble",
          "root",
          "bubble_up",
          "bubble:1",
          null,
          null,
          null,
          "bubble body",
          "agent",
          "sent",
          "queued",
          null,
          1,
          "2026-01-01T00:01:00.000Z",
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:01:00.000Z",
          null,
        ],
        [
          "cmd-quiet",
          "msg-quiet",
          "root",
          "quiet",
          "quiet:1",
          "child-1",
          null,
          null,
          "quiet body",
          "agent",
          "abandoned",
          null,
          "thread gone",
          2,
          "2026-01-01T00:02:00.000Z",
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:02:00.000Z",
          null,
        ],
        [
          "cmd-silent",
          "msg-silent",
          "root",
          "silent_exit",
          "silent:1",
          "child-2",
          1,
          "Silent",
          "silent body",
          "agent",
          "sent",
          "started",
          null,
          1,
          "2026-01-01T00:03:00.000Z",
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:03:00.000Z",
          null,
        ],
        [
          "cmd-cancel",
          "msg-cancel",
          "root",
          "ancestor_cancel",
          "cancel:1",
          null,
          null,
          null,
          "cancel body",
          "agent",
          "sent",
          "steered",
          null,
          1,
          "2026-01-01T00:04:00.000Z",
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:04:00.000Z",
          null,
        ],
        [
          "cmd-failover",
          "msg-failover",
          "root",
          "failover",
          "failover:1",
          "task-1",
          null,
          null,
          "failover body",
          "agent",
          "sent",
          "restarted",
          "retry ok",
          3,
          "2026-01-01T00:05:00.000Z",
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:05:00.000Z",
          null,
        ],
        [
          "cmd-achat",
          "msg-achat",
          "root",
          "achat",
          "achat:@umcode/main:b1",
          "reply_affinity",
          null,
          null,
          "achat body",
          "agent",
          "pending",
          null,
          null,
          0,
          "2026-01-01T00:06:00.000Z",
          "2026-01-01T00:00:00.000Z",
          "2026-01-01T00:06:00.000Z",
          4,
        ],
      ] as const;

      const insert = v4Db.prepare(`INSERT INTO fork_orch_outbox (
        command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title, text,
        created_by, state, delivery, last_error, attempts, next_at, created_at, updated_at, binding_revision
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
      for (const row of v4Rows) insert.run(...row);

      const expectedBefore = v4Db
        .prepare("SELECT * FROM fork_orch_outbox ORDER BY command_id")
        .all();
      for (const idx of v4Db
        .prepare(
          `SELECT name, sql FROM sqlite_schema WHERE type = 'index' AND name IN (
            'fork_orch_outbox_pending', 'fork_orch_outbox_unpark', 'fork_orch_outbox_achat_pending'
          )`,
        )
        .all() as Array<{ name: string; sql: string }>) {
        v4IndexSql.set(idx.name, idx.sql);
      }
      v4Db.close();

      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));

      const v5Db = new NodeSqlite.DatabaseSync(filename);
      try {
        expect(
          (v5Db.prepare("PRAGMA user_version").get() as { user_version: number }).user_version,
        ).toBe(KNOWN_VERSION);

        const actualAfter = v5Db
          .prepare("SELECT * FROM fork_orch_outbox ORDER BY command_id")
          .all();
        expect(actualAfter).toEqual(expectedBefore);
        expect(Object.keys(actualAfter[0] as Record<string, unknown>)).toHaveLength(18);

        for (const [name, expectedSql] of v4IndexSql) {
          const actual = v5Db
            .prepare("SELECT sql FROM sqlite_schema WHERE type = 'index' AND name = ?")
            .get(name) as { sql: string } | undefined;
          expect(actual?.sql).toBe(expectedSql);
        }

        const planIndex = v5Db
          .prepare(
            "SELECT sql FROM sqlite_schema WHERE type = 'index' AND name = 'fork_orch_outbox_plan_pending'",
          )
          .get() as { sql: string } | undefined;
        expect(planIndex?.sql).toContain("kind = 'plan_decision'");

        expectSqlFailure(
          v5Db,
          `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, text, created_by, state, next_at, created_at, updated_at)
            VALUES ('bad-unpark', 'm', 'root', 'unpark', 'd-bad-unpark', 'todo-2', 1, 'body', 'user', 'pending', 'x', 'x', 'x')`,
          "CHECK constraint failed",
        );

        expectSqlFailure(
          v5Db,
          `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, text, created_by, state, next_at, created_at, updated_at)
            VALUES ('dup-key', 'm', 'root', 'quiet', 'quiet:1', 'body', 'agent', 'pending', 'x', 'x', 'x')`,
          "UNIQUE constraint failed",
        );

        expectSqlFailure(
          v5Db,
          `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, text, created_by, state, next_at, created_at, updated_at)
            VALUES ('bad-pd', 'm', 'root', 'plan_decision', 'pd:bad', 'body', 'user', 'pending', 'x', 'x', 'x')`,
          "CHECK constraint failed",
        );

        v5Db.exec(
          `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, text, created_by, state, next_at, created_at, updated_at)
            VALUES ('ok-pd', 'm', 'root', 'plan_decision', 'plan_decision:plan_1:D1:2:root', 'plan_1/D1', 2, 'answered', 'user', 'pending', 'x', 'x', 'x')`,
        );

        expect(v5Db.prepare("PRAGMA foreign_key_check").all()).toEqual([]);
      } finally {
        v5Db.close();
      }
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("rolls back v4 to v5 migration cleanly on failure and refuses a newer database", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    downgradeFileToV4(filename);

    const db = new NodeSqlite.DatabaseSync(filename);
    db.exec(
      `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, text, created_by, state, next_at, created_at, updated_at)
        VALUES ('keep-me', 'm', 'root', 'quiet', 'quiet:keep', 'body', 'agent', 'pending', 'x', 'x', 'x')`,
    );
    db.exec("CREATE TABLE fork_orch_plans (dummy TEXT)");
    db.close();

    const failed = yield* Effect.asVoid(OrchStore).pipe(
      Effect.provide(layerFile(filename)),
      Effect.result,
    );
    expect(failed._tag).toBe("Failure");

    const check = new NodeSqlite.DatabaseSync(filename);
    try {
      expect(
        (check.prepare("PRAGMA user_version").get() as { user_version: number }).user_version,
      ).toBe(4);
      const row = check
        .prepare("SELECT command_id FROM fork_orch_outbox WHERE command_id = 'keep-me'")
        .get() as { command_id: string } | undefined;
      expect(row?.command_id).toBe("keep-me");
      check.exec(`PRAGMA user_version = ${KNOWN_VERSION + 1}`);
    } finally {
      check.close();
    }

    const v6Err = yield* Effect.asVoid(OrchStore).pipe(
      Effect.provide(layerFile(filename)),
      Effect.flip,
    );
    expect(v6Err).toBeInstanceOf(OrchStoreError);
    expect(v6Err.message).toContain("newer build");
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect(
  "enforces open-time foreign_keys and recursive_triggers pragmas and single-connection layerFile",
  () =>
    Effect.gen(function* () {
      const filename = yield* tempFile;
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const [fk] = yield* sql.unsafe<{ readonly foreign_keys: number }>("PRAGMA foreign_keys");
        const [rt] = yield* sql.unsafe<{ readonly recursive_triggers: number }>(
          "PRAGMA recursive_triggers",
        );
        expect(fk?.foreign_keys).toBe(1);
        expect(rt?.recursive_triggers).toBe(1);
      }).pipe(
        Effect.provide(Layer.provideMerge(layerFromSql(), NodeSqliteClient.layer({ filename }))),
      );

      const makeFakeSql = (fkValue: number, rtValue: number) =>
        Layer.succeed(SqlClient.SqlClient, {
          unsafe: (query: string) => {
            if (query === "PRAGMA foreign_keys") return Effect.succeed([{ foreign_keys: fkValue }]);
            if (query === "PRAGMA recursive_triggers") {
              return Effect.succeed([{ recursive_triggers: rtValue }]);
            }
            return Effect.succeed([]);
          },
          withTransaction: <A, E, R>(eff: Effect.Effect<A, E, R>) => eff,
        } as unknown as SqlClient.SqlClient);

      const fkOff = yield* Effect.asVoid(OrchStore).pipe(
        Effect.provide(layerFromSql().pipe(Layer.provide(makeFakeSql(0, 1)))),
        Effect.flip,
      );
      expect(fkOff).toBeInstanceOf(OrchStoreError);
      expect(fkOff.message).toContain("without foreign_keys/recursive_triggers");

      const rtOff = yield* Effect.asVoid(OrchStore).pipe(
        Effect.provide(layerFromSql().pipe(Layer.provide(makeFakeSql(1, 0)))),
        Effect.flip,
      );
      expect(rtOff).toBeInstanceOf(OrchStoreError);
      expect(rtOff.message).toContain("without foreign_keys/recursive_triggers");

      const fileSystem = yield* FileSystem.FileSystem;
      const storeSource = yield* fileSystem.readFileString(
        new URL("./store.ts", import.meta.url).pathname,
      );
      expect(storeSource).toMatch(/NodeSqliteClient\.layer\(\{\s*filename\b/);
      expect(storeSource).not.toContain("readerWorker");
      expect(storeSource).not.toContain("writerWorker");
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect(
  "enforces plan triggers T-P1 through T-P5 and archived child triggers T-C1 through T-C4",
  () =>
    withRawFile((_filename, store, db) =>
      Effect.gen(function* () {
        yield* store.putMode("root-dead", { enabled: true, source: "owner" }, null);
        yield* store.transaction(store.deleteRoot("root-dead", "2026-01-01T00:00:00.000Z"));
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plans (plan_id, root_thread_id, title, state, revision, created_by, created_at, updated_at)
          VALUES ('plan_dead', 'root-dead', 'Dead', 'active', 1, 'root-dead', 'x', 'x')`,
          "T-P1",
        );

        yield* store.putMode("root-live", { enabled: true, source: "owner" }, null);
        yield* store.plans.init({
          planId: "plan_1",
          rootThreadId: "root-live",
          title: "Plan 1",
          createdBy: "root-live",
          nodes: [
            { nodeId: "n1", title: "Node 1", kind: "lane", ownedFiles: ["src/a.ts"] },
            { nodeId: "n2", title: "Node 2", kind: "lane", ownedFiles: ["src/b.ts"] },
          ],
          edges: [{ nodeId: "n2", dependsOn: "n1" }],
        });

        expectSqlFailure(db, `DELETE FROM fork_orch_plans WHERE plan_id = 'plan_1'`, "T-P2");

        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET plan_id = 'plan_renamed' WHERE plan_id = 'plan_1'`,
          "T-P3",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET root_thread_id = 'other' WHERE plan_id = 'plan_1'`,
          "T-P3",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET created_by = 'someone' WHERE plan_id = 'plan_1'`,
          "T-P3",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET created_at = '2099-01-01T00:00:00.000Z' WHERE plan_id = 'plan_1'`,
          "T-P3",
        );
        db.exec(`UPDATE fork_orch_plans SET title = 'Plan 1 Renamed' WHERE plan_id = 'plan_1'`);

        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET state = 'archived', archived_at = 'x' WHERE plan_id = 'plan_1'`,
          "T-P4",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET state = 'archived', archive_reason = 'root_deleted', archived_at = 'x' WHERE plan_id = 'plan_1'`,
          "T-P4",
        );

        yield* store.plans.claimNode("plan_1", "n1", {
          launchAttemptId: "la_1",
          dispatchCommandId: "cmd-1",
          clientRequestAlias: null,
          claimRootHead: SHA_A,
        });
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET state = 'archived', archive_reason = 'agent_replace', archived_at = 'x' WHERE plan_id = 'plan_1'`,
          "T-P4",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET state = 'archived', archive_reason = 'owner_archive', archived_at = 'x' WHERE plan_id = 'plan_1'`,
          "T-P4",
        );
        yield* store.plans.transitionNodeToPending("plan_1", "n1");

        const finding = yield* store.plans.addFinding("plan_1", {
          source: "review",
          severity: "P1",
          summary: "Open finding",
          nodeId: "n1",
          createdBy: "root-live",
        });
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET state = 'archived', archive_reason = 'agent_replace', archived_at = 'x' WHERE plan_id = 'plan_1'`,
          "T-P4",
        );

        const { decision } = yield* store.plans.addDecision("plan_1", {
          nodeId: "d-gate",
          title: "Decision",
          question: "Proceed?",
          createdBy: "root-live",
        });
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET state = 'archived', archive_reason = 'agent_replace', archived_at = 'x' WHERE plan_id = 'plan_1'`,
          "T-P4",
        );

        const archived = yield* store.plans.archive("plan_1", "owner_archive");
        expect(archived?.state).toBe("archived");

        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET state = 'active', archive_reason = NULL, archived_at = NULL WHERE plan_id = 'plan_1'`,
          "T-P5",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET archive_reason = 'agent_replace' WHERE plan_id = 'plan_1'`,
          "T-P5",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET archived_at = '2099-01-01T00:00:00.000Z' WHERE plan_id = 'plan_1'`,
          "T-P5",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET updated_at = '2099-01-01T00:00:00.000Z' WHERE plan_id = 'plan_1'`,
          "T-P5",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plans SET title = 'Mutated' WHERE plan_id = 'plan_1'`,
          "T-P5",
        );

        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, sort_key, revision, created_at, updated_at)
          VALUES ('plan_1', 'n3', 'N3', 'lane', 'pending', 3, 1, 'x', 'x')`,
          "T-C1",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_nodes SET title = 'Edited' WHERE plan_id = 'plan_1' AND node_id = 'n2'`,
          "T-C1",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_nodes WHERE plan_id = 'plan_1' AND node_id = 'n2'`,
          "T-C1",
        );

        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on) VALUES ('plan_1', 'n1', 'n2')`,
          "T-C2",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_edges SET depends_on = 'n1' WHERE plan_id = 'plan_1' AND node_id = 'n2'`,
          "T-C2",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_edges WHERE plan_id = 'plan_1' AND node_id = 'n2'`,
          "T-C2",
        );

        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_findings (plan_id, finding_id, source, severity, summary, status, created_by, revision, created_at, updated_at)
          VALUES ('plan_1', 'F9', 'review', 'P2', 'Late', 'open', 'root-live', 1, 'x', 'x')`,
          "T-C3",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_findings SET note = 'edited' WHERE plan_id = 'plan_1' AND finding_id = '${finding.findingId}'`,
          "T-C3",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_findings WHERE plan_id = 'plan_1' AND finding_id = '${finding.findingId}'`,
          "T-C3",
        );

        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_decisions (plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at)
          VALUES ('plan_1', 'D9', 'n2', 'Q', 'pending', 'root-live', 1, 'x', 'x')`,
          "T-C4",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_decisions SET updated_at = 'y' WHERE plan_id = 'plan_1' AND decision_id = '${decision.decisionId}'`,
          "T-C4",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_decisions WHERE plan_id = 'plan_1' AND decision_id = '${decision.decisionId}'`,
          "T-C4",
        );

        yield* store.plans.init({
          planId: "plan_2",
          rootThreadId: "root-live",
          title: "Clean Plan",
          createdBy: "root-live",
          nodes: [{ nodeId: "a", title: "A", kind: "review" }],
        });
        const replaced = yield* store.plans.replace({
          planId: "plan_3",
          rootThreadId: "root-live",
          title: "Replacement",
          createdBy: "root-live",
        });
        expect(replaced.archivedPlanId).toBe("plan_2");
        expect((yield* store.plans.get("plan_2"))?.archiveReason).toBe("agent_replace");
      }),
    ),
);

it.effect("enforces node triggers T-N1 through T-N11 including all 5 T-N7 binding fields", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_n",
        rootThreadId: "root",
        title: "Nodes",
        createdBy: "root",
        nodes: [
          { nodeId: "file-node", title: "File Node", kind: "lane", ownedFiles: ["src/a.ts"] },
          { nodeId: "rev-node", title: "Review Node", kind: "review" },
          { nodeId: "done-node", title: "Done Node", kind: "review" },
          { nodeId: "del-node", title: "Delete Node", kind: "lane", ownedFiles: ["src/d.ts"] },
        ],
      });

      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET kind = 'build' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N1",
      );
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET node_id = 'renamed' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N1",
      );

      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, sort_key, revision, created_at, updated_at)
          VALUES ('plan_n', 'bad-done', 'Bad', 'review', 'done', 9, 1, 'x', 'x')`,
        "T-N2",
      );
      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, dispatch_epoch, sort_key, revision, created_at, updated_at)
          VALUES ('plan_n', 'bad-ep', 'Bad', 'review', 'pending', 1, 9, 1, 'x', 'x')`,
        "T-N2",
      );
      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, thread_id, sort_key, revision, created_at, updated_at)
          VALUES ('plan_n', 'bad-th', 'Bad', 'review', 'pending', 't1', 9, 1, 'x', 'x')`,
        "T-N2",
      );

      const f1 = yield* store.plans.addFinding("plan_n", {
        source: "review",
        severity: "P0",
        summary: "Blocking finding",
        nodeId: "rev-node",
        createdBy: "root",
      });
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET status = 'done', done_via = 'direct' WHERE plan_id = 'plan_n' AND node_id = 'rev-node'`,
        "T-N3",
      );

      expectSqlFailure(
        db,
        `DELETE FROM fork_orch_plan_nodes WHERE plan_id = 'plan_n' AND node_id = 'rev-node'`,
        "T-N10",
      );
      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, sort_key, revision, created_at, updated_at)
          VALUES ('plan_n', 'rev-node', 'Convert', 'decision', 'pending', 1, 1, 'x', 'x')`,
        "T-N11",
      );

      yield* store.plans.updateFinding("plan_n", f1.findingId, {
        status: "verified_closed",
        note: "fixed",
        closedBy: "root",
      });
      yield* store.plans.transitionNodeStatus("plan_n", "rev-node", {
        status: "done",
        doneVia: "direct",
      });
      expect((yield* store.plans.getNode("plan_n", "rev-node"))?.status).toBe("done");

      yield* store.plans.transitionNodeStatus("plan_n", "done-node", {
        status: "done",
        doneVia: "direct",
      });
      expectSqlFailure(
        db,
        `DELETE FROM fork_orch_plan_nodes WHERE plan_id = 'plan_n' AND node_id = 'done-node'`,
        "T-N6",
      );

      const { decision } = yield* store.plans.addDecision("plan_n", {
        nodeId: "dec-1",
        title: "Dec 1",
        question: "Approve?",
        createdBy: "root",
      });
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET status = 'done', done_via = 'decision' WHERE plan_id = 'plan_n' AND node_id = 'dec-1'`,
        "T-N4",
      );
      expectSqlFailure(
        db,
        `DELETE FROM fork_orch_plan_nodes WHERE plan_id = 'plan_n' AND node_id = 'dec-1'`,
        "T-N5",
      );
      yield* store.plans.resolveDecision("plan_n", decision.decisionId, {
        answer: "Yes",
        optionId: null,
        deferredFindingIds: [],
        resolvedBy: "owner",
      });
      expect((yield* store.plans.getNode("plan_n", "dec-1"))?.status).toBe("done");

      yield* store.plans.claimNode("plan_n", "file-node", {
        launchAttemptId: "la_1",
        dispatchCommandId: "cmd-1",
        clientRequestAlias: "alias-1",
        claimRootHead: SHA_A,
      });
      yield* store.plans.bindNodeExecution("plan_n", "file-node", {
        launchAttemptId: "la_1",
        threadId: "t-file",
        taskId: "task-file",
        worktreePath: "/wt/lane-1",
        baseCommitSha: SHA_A,
        baseSource: "manual",
      });

      expectSqlFailure(
        db,
        `DELETE FROM fork_orch_plan_nodes WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N6",
      );

      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET status = 'done' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N7",
      );

      const { stamp: stamp1 } = yield* store.plans.appendStamp("plan_n", "file-node", {
        launchAttemptId: "la_1",
        worktreePath: "/wt/lane-1",
        baseCommitSha: SHA_A,
        verifiedHeadSha: SHA_B,
        diffHash: HASH_A,
        policyRevision: 1,
        changedCount: 1,
        statsJson: "{}",
        verifiedBy: "root",
      });

      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET stamp_id = ${stamp1.stampId}, verified_head_sha = '${SHA_C}', status = 'done' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N7",
      );
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET stamp_id = ${stamp1.stampId}, verified_head_sha = '${SHA_B}', worktree_path = '/wt/other', status = 'done' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N7",
      );
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET stamp_id = ${stamp1.stampId}, verified_head_sha = '${SHA_B}', base_commit_sha = '${SHA_C}', status = 'done' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N7",
      );
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET stamp_id = ${stamp1.stampId}, verified_head_sha = '${SHA_B}', launch_attempt_id = 'la_other', status = 'done' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N7",
      );

      yield* store.plans.updatePolicy("plan_n", { rules: [], builtins: ["no_multiline_comments"] });
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET stamp_id = ${stamp1.stampId}, verified_head_sha = '${SHA_B}', status = 'done' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
        "T-N7",
      );

      const { stamp: stamp2 } = yield* store.plans.appendStamp("plan_n", "file-node", {
        launchAttemptId: "la_1",
        worktreePath: "/wt/lane-1",
        baseCommitSha: SHA_A,
        verifiedHeadSha: SHA_B,
        diffHash: HASH_B,
        policyRevision: 2,
        changedCount: 1,
        statsJson: "{}",
        verifiedBy: "root",
      });
      const doneNode = yield* store.plans.attachStampToNode(
        "plan_n",
        "file-node",
        stamp2.stampId,
        SHA_B,
        true,
      );
      expect(doneNode?.status).toBe("done");

      for (const colUpdate of [
        `stamp_id = ${stamp1.stampId}`,
        `verified_head_sha = '${SHA_C}'`,
        `base_commit_sha = '${SHA_C}'`,
        `base_source = 'prepared'`,
        `launch_attempt_id = 'la_2'`,
        `thread_id = 't-other'`,
        `worktree_path = '/wt/other'`,
        `owned_json = '["src/x.ts"]'`,
        `produces_json = '["IfaceA"]'`,
        `consumes_json = '["IfaceB"]'`,
      ]) {
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_nodes SET ${colUpdate} WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
          "T-N8",
        );
      }
      db.exec(
        `UPDATE fork_orch_plan_nodes SET notes = 'note allowed on done' WHERE plan_id = 'plan_n' AND node_id = 'file-node'`,
      );

      expect(yield* store.plans.removeNode("plan_n", "del-node")).toBe(true);
    }),
  ),
);

it.effect(
  "enforces edge, finding, decision, and stamp triggers (T-E1..4, T-F1..8, T-D1..5, T-S1..2)",
  () =>
    withRawFile((_filename, store, db) =>
      Effect.gen(function* () {
        yield* store.putMode("root", { enabled: true, source: "owner" }, null);
        yield* store.plans.init({
          planId: "plan_e",
          rootThreadId: "root",
          title: "All Triggers",
          createdBy: "root",
          nodes: [
            { nodeId: "pre", title: "Prereq", kind: "review" },
            { nodeId: "extra", title: "Extra", kind: "review" },
            { nodeId: "pre2", title: "Prereq Two", kind: "review" },
            { nodeId: "work", title: "Work", kind: "lane", ownedFiles: ["src/w.ts"] },
            { nodeId: "gated", title: "Gated", kind: "lane", ownedFiles: ["src/g.ts"] },
          ],
        });

        const { decision } = yield* store.plans.addDecision("plan_e", {
          nodeId: "dec",
          title: "Decision",
          question: "Defer?",
          dependsOn: ["pre"],
          gates: ["gated"],
          createdBy: "root",
        });

        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_edges WHERE plan_id = 'plan_e' AND node_id = 'gated' AND depends_on = 'dec'`,
          "T-E1",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_edges SET depends_on = 'pre' WHERE plan_id = 'plan_e' AND node_id = 'gated'`,
          "T-E2",
        );
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on) VALUES ('plan_e', 'dec', 'extra')`,
          "T-E4",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_edges WHERE plan_id = 'plan_e' AND node_id = 'dec' AND depends_on = 'pre'`,
          "T-E4",
        );

        yield* store.plans.claimNode("plan_e", "work", {
          launchAttemptId: "la_w1",
          dispatchCommandId: "cmd-w1",
          clientRequestAlias: null,
          claimRootHead: SHA_A,
        });
        yield* store.plans.bindNodeExecution("plan_e", "work", {
          launchAttemptId: "la_w1",
          threadId: "t-w1",
          taskId: "task-w1",
          worktreePath: "/wt/w1",
          baseCommitSha: SHA_A,
          baseSource: "manual",
        });
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on) VALUES ('plan_e', 'work', 'pre')`,
          "T-E3",
        );
        yield* store.plans.transitionNodeStatus("plan_e", "pre2", {
          status: "done",
          doneVia: "direct",
        });
        yield* store.plans.addEdge("plan_e", "extra", "pre2");
        yield* store.plans.transitionNodeStatus("plan_e", "extra", {
          status: "done",
          doneVia: "direct",
        });
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_edges WHERE plan_id = 'plan_e' AND node_id = 'extra' AND depends_on = 'pre2'`,
          "T-E3",
        );

        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_findings (plan_id, finding_id, source, severity, summary, node_id, status, created_by, revision, created_at, updated_at)
          VALUES ('plan_e', 'F99', 'review', 'P1', 'On dec', 'dec', 'assigned', 'root', 1, 'x', 'x')`,
          "T-F8",
        );
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_findings (plan_id, finding_id, source, severity, summary, node_id, status, note, created_by, closed_by, revision, created_at, updated_at)
          VALUES ('plan_e', 'F98', 'review', 'P1', 'Closed init', NULL, 'verified_closed', 'n', 'root', 'root', 1, 'x', 'x')`,
          "T-F2",
        );
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_findings (plan_id, finding_id, source, severity, summary, node_id, status, created_by, revision, created_at, updated_at)
          VALUES ('plan_e', 'F97', 'review', 'P1', 'On done', 'extra', 'assigned', 'root', 1, 'x', 'x')`,
          "T-F3",
        );

        const finding = yield* store.plans.addFinding("plan_e", {
          source: "review",
          severity: "P1",
          summary: "Real finding",
          nodeId: "work",
          createdBy: "root",
        });
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_findings SET created_by = 'hacker' WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
          "T-F1",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_findings SET node_id = 'dec' WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
          "T-F8",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_findings SET node_id = 'extra' WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
          "T-F3",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_findings SET node_id = NULL, status = 'open' WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
          "T-F4",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_findings SET status = 'owner_deferred', deferred_by = '${decision.decisionId}' WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
          "T-F5",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_findings WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
          "T-F7",
        );

        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_decisions (plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at)
          VALUES ('plan_e', 'D99', 'work', 'Bad', 'pending', 'root', 1, 'x', 'x')`,
          "T-D4",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_decisions SET question = 'Altered' WHERE plan_id = 'plan_e' AND decision_id = '${decision.decisionId}'`,
          "T-D1",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_decisions WHERE plan_id = 'plan_e' AND decision_id = '${decision.decisionId}'`,
          "T-D5",
        );

        yield* store.plans.transitionNodeStatus("plan_e", "pre", {
          status: "done",
          doneVia: "direct",
        });
        yield* store.plans.resolveDecision("plan_e", decision.decisionId, {
          answer: "Defer F1",
          optionId: null,
          deferredFindingIds: [finding.findingId],
          resolvedBy: "owner",
        });

        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_decisions SET answer = 'Changed' WHERE plan_id = 'plan_e' AND decision_id = '${decision.decisionId}'`,
          "T-D2",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_findings SET summary = 'Mutated' WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
          "T-F6",
        );
        db.exec(
          `UPDATE fork_orch_plan_findings SET note = 'context ok' WHERE plan_id = 'plan_e' AND finding_id = '${finding.findingId}'`,
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_decisions SET status = 'pending', answer = NULL, option_id = NULL, deferred_json = '[]', resolved_by = NULL, resolved_at = NULL
          WHERE plan_id = 'plan_e' AND decision_id = '${decision.decisionId}'`,
          "T-D3",
        );

        const reopened = yield* store.plans.reopenDecision("plan_e", decision.decisionId);
        expect(reopened?.decision.status).toBe("pending");
        expect(reopened?.reopenedFindingIds).toEqual([finding.findingId]);
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on) VALUES ('plan_e', 'dec', 'extra')`,
          "T-E4",
        );

        const { stamp } = yield* store.plans.appendStamp("plan_e", "work", {
          launchAttemptId: "la_w1",
          worktreePath: "/wt/w1",
          baseCommitSha: SHA_A,
          verifiedHeadSha: SHA_B,
          diffHash: HASH_A,
          policyRevision: 1,
          changedCount: 1,
          statsJson: "{}",
          verifiedBy: "root",
        });
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_stamps SET changed_count = 2 WHERE plan_id = 'plan_e' AND node_id = 'work' AND stamp_id = ${stamp.stampId}`,
          "T-S1",
        );
        expectSqlFailure(
          db,
          `DELETE FROM fork_orch_plan_stamps WHERE plan_id = 'plan_e' AND node_id = 'work' AND stamp_id = ${stamp.stampId}`,
          "T-S1",
        );
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_stamps (plan_id, node_id, stamp_id, launch_attempt_id, worktree_path, base_commit_sha, verified_head_sha, diff_hash, policy_revision, changed_count, stats_json, verified_by, verified_at)
          VALUES ('plan_e', 'work', 2, 'la_wrong', '/wt/w1', '${SHA_A}', '${SHA_C}', '${HASH_B}', 1, 1, '{}', 'root', 'x')`,
          "T-S2",
        );

        yield* store.transaction(store.deleteRoot("root", "2026-01-02T00:00:00.000Z"));
        expect((yield* store.plans.get("plan_e"))?.state).toBe("archived");
        expect((yield* store.plans.getNode("plan_e", "work"))?.status).toBe("running");
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_stamps (plan_id, node_id, stamp_id, launch_attempt_id, worktree_path, base_commit_sha, verified_head_sha, diff_hash, policy_revision, changed_count, stats_json, verified_by, verified_at)
          VALUES ('plan_e', 'work', 3, 'la_w1', '/wt/w1', '${SHA_A}', '${SHA_C}', '${HASH_B}', 1, 1, '{}', 'root', 'x')`,
          "T-S2",
        );
      }),
    ),
);

it.effect(
  "blocks INSERT OR REPLACE on all 6 protected tables via delete triggers (recursive_triggers=ON), with OFF control proving bypass and T-N11 BEFORE INSERT guard",
  () =>
    withRawFile((filename, store, db) =>
      Effect.gen(function* () {
        yield* store.putMode("root", { enabled: true, source: "owner" }, null);
        yield* store.putMode("root2", { enabled: true, source: "owner" }, null);
        yield* store.plans.init({
          planId: "plan_empty",
          rootThreadId: "root2",
          title: "Unreferenced Plan",
          createdBy: "root2",
        });
        yield* store.plans.init({
          planId: "plan_r",
          rootThreadId: "root",
          title: "Replace Guard",
          createdBy: "root",
          nodes: [
            {
              nodeId: "work-p",
              title: "Pending With Finding",
              kind: "lane",
              ownedFiles: ["src/p.ts"],
            },
            { nodeId: "work-run", title: "Running Node", kind: "lane", ownedFiles: ["src/r.ts"] },
            { nodeId: "gated-n", title: "Gated Node", kind: "lane", ownedFiles: ["src/g.ts"] },
          ],
        });
        const finding = yield* store.plans.addFinding("plan_r", {
          source: "review",
          severity: "P1",
          summary: "Pinned finding",
          nodeId: "work-p",
          createdBy: "root",
        });
        const { decision } = yield* store.plans.addDecision("plan_r", {
          nodeId: "dec-r",
          title: "Decision R",
          question: "Gate?",
          gates: ["gated-n"],
          createdBy: "root",
        });
        yield* store.plans.claimNode("plan_r", "work-run", {
          launchAttemptId: "la_r1",
          dispatchCommandId: "cmd-r1",
          clientRequestAlias: null,
          claimRootHead: SHA_A,
        });
        yield* store.plans.bindNodeExecution("plan_r", "work-run", {
          launchAttemptId: "la_r1",
          threadId: "t-r1",
          taskId: "task-r1",
          worktreePath: "/wt/r1",
          baseCommitSha: SHA_A,
          baseSource: "manual",
        });
        const { stamp } = yield* store.plans.appendStamp("plan_r", "work-run", {
          launchAttemptId: "la_r1",
          worktreePath: "/wt/r1",
          baseCommitSha: SHA_A,
          verifiedHeadSha: SHA_B,
          diffHash: HASH_A,
          policyRevision: 1,
          changedCount: 1,
          statsJson: "{}",
          verifiedBy: "root",
        });

        const replacePlanSql = `INSERT OR REPLACE INTO fork_orch_plans (
          plan_id, root_thread_id, title, state, revision, created_by, created_at, updated_at
        ) VALUES ('plan_empty', 'root2', 'Replaced Plan', 'active', 2, 'root2', 'x', 'x')`;
        const replaceSameKindNodeSql = `INSERT OR REPLACE INTO fork_orch_plan_nodes (
          plan_id, node_id, title, kind, status, owned_json, sort_key, revision, created_at, updated_at
        ) VALUES ('plan_r', 'work-p', 'Replaced Work', 'lane', 'pending', '["src/p.ts"]', 0, 2, 'x', 'x')`;
        const replaceDecisionKindNodeSql = `INSERT OR REPLACE INTO fork_orch_plan_nodes (
          plan_id, node_id, title, kind, status, owned_json, sort_key, revision, created_at, updated_at
        ) VALUES ('plan_r', 'work-p', 'Converted To Decision', 'decision', 'pending', '[]', 0, 2, 'x', 'x')`;
        const replaceEdgeSql = `INSERT OR REPLACE INTO fork_orch_plan_edges (plan_id, node_id, depends_on)
          VALUES ('plan_r', 'gated-n', 'dec-r')`;
        const replaceFindingSql = `INSERT OR REPLACE INTO fork_orch_plan_findings (
          plan_id, finding_id, source, severity, summary, node_id, status, created_by, revision, created_at, updated_at
        ) VALUES ('plan_r', '${finding.findingId}', 'review', 'info', 'Downgraded', 'work-p', 'open', 'root', 2, 'x', 'x')`;
        const replaceDecisionSql = `INSERT OR REPLACE INTO fork_orch_plan_decisions (
          plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at
        ) VALUES ('plan_r', '${decision.decisionId}', 'dec-r', 'Replaced Q', 'pending', 'root', 2, 'x', 'x')`;
        const replaceStampSql = `INSERT OR REPLACE INTO fork_orch_plan_stamps (
          plan_id, node_id, stamp_id, launch_attempt_id, worktree_path, base_commit_sha,
          verified_head_sha, diff_hash, policy_revision, changed_count, stats_json, verified_by, verified_at
        ) VALUES ('plan_r', 'work-run', ${stamp.stampId}, 'la_r1', '/wt/r1', '${SHA_A}', '${SHA_B}', '${HASH_B}', 1, 99, '{}', 'root', 'x')`;

        expectSqlFailure(db, replacePlanSql, "T-P2");
        expectSqlFailure(db, replaceSameKindNodeSql, "T-N10");
        expectSqlFailure(db, replaceDecisionKindNodeSql, "T-N11");
        expectSqlFailure(db, replaceEdgeSql, "T-E1");
        expectSqlFailure(db, replaceFindingSql, "T-F7");
        expectSqlFailure(db, replaceDecisionSql, "T-D5");
        expectSqlFailure(db, replaceStampSql, "T-S1");

        const rawOff = new NodeSqlite.DatabaseSync(filename);
        try {
          rawOff.exec("PRAGMA foreign_keys = ON; PRAGMA recursive_triggers = OFF;");
          expectSqlFailure(rawOff, replaceDecisionKindNodeSql, "T-N11");

          rawOff.exec("BEGIN");
          rawOff.exec(replacePlanSql);
          rawOff.exec(replaceSameKindNodeSql);
          rawOff.exec(replaceEdgeSql);
          rawOff.exec(replaceFindingSql);
          rawOff.exec(replaceDecisionSql);
          rawOff.exec(replaceStampSql);
          expect(
            (
              rawOff
                .prepare(
                  "SELECT title FROM fork_orch_plan_nodes WHERE plan_id = 'plan_r' AND node_id = 'work-p'",
                )
                .get() as { title: string }
            ).title,
          ).toBe("Replaced Work");
          rawOff.exec("ROLLBACK");
        } finally {
          rawOff.close();
        }
      }),
    ),
);

it.effect("enforces composite cross-plan FKs and at most one active plan per root", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root-a", { enabled: true, source: "owner" }, null);
      yield* store.putMode("root-b", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_a",
        rootThreadId: "root-a",
        title: "Plan A",
        createdBy: "root-a",
        nodes: [{ nodeId: "a1", title: "A1", kind: "lane" }],
      });
      yield* store.plans.init({
        planId: "plan_b",
        rootThreadId: "root-b",
        title: "Plan B",
        createdBy: "root-b",
        nodes: [{ nodeId: "b1", title: "B1", kind: "lane" }],
      });

      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plans (plan_id, root_thread_id, title, state, revision, created_by, created_at, updated_at)
          VALUES ('plan_a2', 'root-a', 'Second Active', 'active', 1, 'root-a', 'x', 'x')`,
        "UNIQUE constraint failed",
      );
      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on) VALUES ('plan_a', 'a1', 'b1')`,
        "FOREIGN KEY constraint failed",
      );
      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_findings (plan_id, finding_id, source, severity, summary, node_id, status, created_by, revision, created_at, updated_at)
          VALUES ('plan_a', 'F1', 'review', 'P1', 'Cross plan', 'b1', 'assigned', 'root-a', 1, 'x', 'x')`,
        "FOREIGN KEY constraint failed",
      );
    }),
  ),
);

it.effect(
  "applies full pending reset across running/failed/blocked/done transitions and projects bounded PlanView with truncation flags",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.upsertMember({
        threadId: "t-ended",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
      yield* store.markEnded("t-ended", "2026-01-01T00:05:00.000Z");

      yield* store.plans.init({
        planId: "plan_full",
        rootThreadId: "root",
        title: "Full Lifecycle",
        createdBy: "root",
        nodes: [
          { nodeId: "n-cycle", title: "Cycle Node", kind: "lane", ownedFiles: ["src/c.ts"] },
          {
            nodeId: "n-view",
            title: "View Node",
            kind: "lane",
            ownedFiles: ["src/v.ts"],
            notes: `${"a".repeat(PLAN_LIMITS.maxNodeNotesView - 1)}😀tail`,
          },
        ],
      });

      yield* store.plans.claimNode("plan_full", "n-cycle", {
        launchAttemptId: "la_1",
        dispatchCommandId: "cmd-1",
        clientRequestAlias: "alias-1",
        claimRootHead: SHA_A,
      });
      const epochBumped = yield* store.plans.bumpNodeDispatchEpoch("plan_full", "n-cycle", "la_1");
      expect(epochBumped?.dispatchEpoch).toBe(2);

      yield* store.plans.bindNodeExecution("plan_full", "n-cycle", {
        launchAttemptId: "la_1",
        expectedEpoch: 2,
        threadId: "t-ended",
        taskId: "task-1",
      });
      const unknownPin = yield* store.plans.pinNodeBase("plan_full", "n-cycle", {
        launchAttemptId: "la_1",
        worktreePath: "/wt/cycle",
        baseCommitSha: null,
        baseSource: "unknown",
      });
      expect(unknownPin?.baseSource).toBe("unknown");
      const manualPin = yield* store.plans.pinNodeBase("plan_full", "n-cycle", {
        launchAttemptId: "la_1",
        baseCommitSha: SHA_A,
        baseSource: "manual",
        allowOverwriteUnknown: true,
      });
      expect(manualPin?.baseSource).toBe("manual");
      expect(
        yield* store.plans.pinNodeBase("plan_full", "n-cycle", {
          launchAttemptId: "la_1",
          baseCommitSha: SHA_B,
          baseSource: "manual",
          allowOverwriteUnknown: true,
        }),
      ).toBeNull();

      yield* store.plans.transitionNodeStatus("plan_full", "n-cycle", {
        status: "failed",
        notes: "timed out",
      });
      yield* store.plans.transitionNodeStatus("plan_full", "n-cycle", {
        status: "blocked",
        notes: "waiting on fix",
      });
      const afterBlockedReset = yield* store.plans.transitionNodeStatus("plan_full", "n-cycle", {
        status: "pending",
      });
      expect(afterBlockedReset).toMatchObject({
        status: "pending",
        launchAttemptId: null,
        claimedAt: null,
        dispatchCommandId: null,
        clientRequestAlias: null,
        claimRootHead: null,
        threadId: null,
        taskId: null,
        worktreePath: null,
        baseCommitSha: null,
        baseSource: null,
        stampId: null,
        verifiedHeadSha: null,
        startedAt: null,
        finishedAt: null,
        launchCount: 1,
        dispatchEpoch: 2,
      });

      yield* store.plans.claimNode("plan_full", "n-cycle", {
        launchAttemptId: "la_2",
        dispatchCommandId: "cmd-2",
        clientRequestAlias: "alias-2",
        claimRootHead: SHA_A,
        threadId: "t-ended",
        taskId: "task-2",
        worktreePath: "/wt/cycle2",
        baseCommitSha: SHA_A,
        baseSource: "manual",
      });
      const { stamp, inserted } = yield* store.plans.appendStamp("plan_full", "n-cycle", {
        launchAttemptId: "la_2",
        worktreePath: "/wt/cycle2",
        baseCommitSha: SHA_A,
        verifiedHeadSha: SHA_B,
        diffHash: HASH_A,
        policyRevision: 1,
        changedCount: 1,
        statsJson: "{}",
        verifiedBy: "root",
      });
      expect(inserted).toBe(true);
      const idempotent = yield* store.plans.appendStamp("plan_full", "n-cycle", {
        launchAttemptId: "la_2",
        worktreePath: "/wt/cycle2",
        baseCommitSha: SHA_A,
        verifiedHeadSha: SHA_B,
        diffHash: HASH_A,
        policyRevision: 1,
        changedCount: 1,
        statsJson: "{}",
        verifiedBy: "root",
      });
      expect(idempotent.inserted).toBe(false);
      expect(idempotent.stamp.stampId).toBe(stamp.stampId);

      yield* store.plans.attachStampToNode("plan_full", "n-cycle", stamp.stampId, SHA_B, true);
      const afterDoneReset = yield* store.plans.transitionNodeStatus("plan_full", "n-cycle", {
        status: "pending",
      });
      expect(afterDoneReset).toMatchObject({
        status: "pending",
        stampId: null,
        verifiedHeadSha: null,
        launchAttemptId: null,
        worktreePath: null,
        baseCommitSha: null,
        baseSource: null,
        launchCount: 2,
        dispatchEpoch: 3,
      });

      yield* store.plans.claimNode("plan_full", "n-view", {
        launchAttemptId: "la_v1",
        dispatchCommandId: "cmd-v1",
        clientRequestAlias: null,
        claimRootHead: SHA_A,
        threadId: "t-ended",
        taskId: "task-v1",
      });

      yield* store.plans.addFinding("plan_full", {
        source: "review",
        severity: "P0",
        summary: "Truncated note finding",
        nodeId: "n-cycle",
        note: "n".repeat(PLAN_LIMITS.maxFindingNoteView + 25),
        createdBy: "root",
      });
      yield* store.plans.addDecision("plan_full", {
        nodeId: "dec-pending",
        title: "Pending Decision",
        question: "Waiting on n-cycle?",
        dependsOn: ["n-cycle"],
        createdBy: "root",
      });
      const { decision: d2 } = yield* store.plans.addDecision("plan_full", {
        nodeId: "dec-resolved",
        title: "Resolved Decision",
        question: "Ship?",
        createdBy: "root",
      });
      yield* store.plans.resolveDecision("plan_full", d2.decisionId, {
        answer: "x".repeat(PLAN_LIMITS.maxDecisionAnswerView + 50),
        optionId: null,
        deferredFindingIds: [],
        resolvedBy: "owner",
      });

      const holds = yield* store.plans.listPendingDecisionHolds("root");
      expect(holds).toHaveLength(1);
      expect(holds[0]).toMatchObject({
        decisionId: "D1",
        prerequisitesPending: 1,
      });

      const view = yield* store.plans.getPlanView("root");
      yield* decodePlanView(view);

      const viewNode = view.nodes.find((n) => n.nodeId === "n-view");
      expect(viewNode?.notesTruncated).toBe(true);
      expect(viewNode?.notes?.length).toBeLessThanOrEqual(PLAN_LIMITS.maxNodeNotesView);
      expect(viewNode?.threadEnded).toBe(true);

      expect(view.findings[0]?.noteTruncated).toBe(true);
      expect(view.findings[0]?.note?.length).toBe(PLAN_LIMITS.maxFindingNoteView);

      const resolvedDec = view.decisions.find((d) => d.decisionId === d2.decisionId);
      expect(resolvedDec?.answerTruncated).toBe(true);
      expect(resolvedDec?.answer?.length).toBe(PLAN_LIMITS.maxDecisionAnswerView);

      expect(view.counts).toMatchObject({
        running: 1,
        pendingDecisions: 1,
        decisionsAwaitingPrerequisites: 1,
        openFindings: { total: 1, p0: 1, unassigned: 0 },
        complete: false,
      });

      const empty = yield* store.plans.getPlanView("no-plan-root");
      expect(empty.plan).toBeNull();
      yield* decodePlanView(empty);
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "preserves verbatim ~705-char Unicode delegated thread IDs while compacting >64-char task and actor IDs in PlanView",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const planId = `plan_${"a".repeat(35)}`;
      const nodeId = "n".repeat(48);
      const attemptId = `la_${"b".repeat(37)}`;
      const commandId = CommandId.make(
        delegateRequestKey("thread:019a0000-eb4d-75a5-5784-4d1f9cb59b408", "あ".repeat(40), false),
      );
      const longThreadId = derive.delegatedTaskThread({ commandId });
      const longTaskId = derive.delegatedTaskNode({ commandId });
      expect(longThreadId.length).toBe(705);
      expect(longTaskId.length).toBe(703);

      const quotedActor = 'actor"with\\escapes';
      yield* store.putMode(longThreadId, { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId,
        rootThreadId: longThreadId,
        title: "Long IDs",
        createdBy: longThreadId,
        nodes: [{ nodeId, title: "Worker", kind: "lane", ownedFiles: ["src/a.ts"] }],
      });
      yield* store.plans.claimNode(planId, nodeId, {
        launchAttemptId: attemptId,
        dispatchCommandId: delegateRequestKey(
          planDelegateNamespace(planId, nodeId),
          `plan:${planId}:${nodeId}:${attemptId}`,
          false,
        ),
        clientRequestAlias: null,
        claimRootHead: SHA_A,
      });
      yield* store.plans.bindNodeExecution(planId, nodeId, {
        launchAttemptId: attemptId,
        threadId: longThreadId,
        taskId: longTaskId,
        worktreePath: "/wt/long",
        baseCommitSha: SHA_A,
        baseSource: "manual",
      });
      const { stamp } = yield* store.plans.appendStamp(planId, nodeId, {
        launchAttemptId: attemptId,
        worktreePath: "/wt/long",
        baseCommitSha: SHA_A,
        verifiedHeadSha: SHA_B,
        diffHash: HASH_A,
        policyRevision: 1,
        changedCount: 1,
        statsJson: "{}",
        verifiedBy: longThreadId,
      });
      yield* store.plans.attachStampToNode(planId, nodeId, stamp.stampId, SHA_B, false);

      const f1 = yield* store.plans.addFinding(planId, {
        source: "review",
        severity: "P1",
        summary: "Worker finding",
        nodeId,
        createdBy: longThreadId,
      });
      yield* store.plans.updateFinding(planId, f1.findingId, {
        status: "verified_closed",
        note: "fixed",
        closedBy: quotedActor,
      });
      const { decision } = yield* store.plans.addDecision(planId, {
        nodeId: "dec-long",
        title: "Approve",
        question: "Proceed?",
        createdBy: longThreadId,
      });
      yield* store.plans.resolveDecision(planId, decision.decisionId, {
        answer: "Yes",
        optionId: null,
        deferredFindingIds: [],
        resolvedBy: quotedActor,
      });

      const view = yield* store.plans.getPlanView(longThreadId);
      const decoded = yield* decodePlanView(view);
      const isViewId = Schema.is(PlanViewId);

      expect(decoded.plan?.rootThreadId).toBe(longThreadId);
      const viewNode = decoded.nodes.find((n) => n.nodeId === nodeId);
      expect(viewNode?.threadId).toBe(longThreadId);
      expect(viewNode?.taskId).toMatch(/^task:[0-9a-f]{16}$/);
      expect(isViewId(viewNode?.taskId)).toBe(true);
      expect((yield* store.plans.getNode(planId, nodeId))?.taskId).toBe(longTaskId);

      const expectedCompacted = decoded.plan!.createdBy;
      expect(expectedCompacted).toMatch(/^actor:[0-9a-f]{16}$/);
      expect(isViewId(expectedCompacted)).toBe(true);
      expect(viewNode?.stamp?.verifiedBy).toBe(expectedCompacted);
      expect(decoded.findings[0]?.createdBy).toBe(expectedCompacted);
      expect(decoded.findings[0]?.closedBy).toMatch(/^actor:[0-9a-f]{16}$/);
      expect(decoded.decisions[0]?.createdBy).toBe(expectedCompacted);
      expect(decoded.decisions[0]?.resolvedBy).toBe(decoded.findings[0]?.closedBy);

      // SQLite retains full verbatim actor IDs so decision resolution still wakes the real thread.
      expect((yield* store.plans.getDecision(planId, decision.decisionId))?.createdBy).toBe(
        longThreadId,
      );
      expect((yield* store.plans.getFinding(planId, f1.findingId))?.createdBy).toBe(longThreadId);
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "persists and decodes worst-case JSON-escaped decision options exceeding 2500 chars",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-opts", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_opts",
        rootThreadId: "root-opts",
        title: "Escaped Options",
        createdBy: "root-opts",
      });
      const options = Array.from({ length: PLAN_LIMITS.maxDecisionOptions }, (_, idx) => ({
        id: `opt-${idx}-${"a".repeat(PLAN_LIMITS.maxDecisionOptionId - 6)}`,
        label: "\u001f".repeat(PLAN_LIMITS.maxDecisionOptionLabel),
      }));
      expect(JSON.stringify(options).length).toBeGreaterThan(2500);

      yield* store.plans.addDecision("plan_opts", {
        nodeId: "dec-opts",
        title: "Big Options",
        question: "Choose one?",
        options,
        createdBy: "root-opts",
      });

      const view = yield* store.plans.getPlanView("root-opts");
      const decoded = yield* decodePlanView(view);
      expect(decoded.decisions[0]?.options).toEqual(options);
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "keeps bindNodeExecution idempotent on replay without erasing manual/prepared base, worktree, or stamp",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-bind", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_bind",
        rootThreadId: "root-bind",
        title: "Bind Idempotency",
        createdBy: "root-bind",
        nodes: [
          { nodeId: "lane-manual", title: "Manual Base", kind: "lane", ownedFiles: ["src/a.ts"] },
          {
            nodeId: "lane-prepared",
            title: "Prepared Base",
            kind: "lane",
            ownedFiles: ["src/b.ts"],
          },
        ],
      });

      yield* store.plans.claimNode("plan_bind", "lane-manual", {
        launchAttemptId: "la_m1",
        dispatchCommandId: "cmd-m1",
        clientRequestAlias: "req-m1",
        claimRootHead: SHA_A,
      });
      yield* store.plans.bindNodeExecution("plan_bind", "lane-manual", {
        launchAttemptId: "la_m1",
        threadId: "t-m1",
        taskId: "task-m1",
        worktreePath: "/wt/manual",
        baseCommitSha: null,
        baseSource: "unknown",
      });
      yield* store.plans.pinNodeBase("plan_bind", "lane-manual", {
        launchAttemptId: "la_m1",
        baseCommitSha: SHA_A,
        baseSource: "manual",
        allowOverwriteUnknown: true,
      });
      const { stamp } = yield* store.plans.appendStamp("plan_bind", "lane-manual", {
        launchAttemptId: "la_m1",
        worktreePath: "/wt/manual",
        baseCommitSha: SHA_A,
        verifiedHeadSha: SHA_B,
        diffHash: HASH_A,
        policyRevision: 1,
        changedCount: 1,
        statsJson: "{}",
        verifiedBy: "root-bind",
      });
      yield* store.plans.attachStampToNode("plan_bind", "lane-manual", stamp.stampId, SHA_B, false);

      const replayedManual = yield* store.plans.bindNodeExecution("plan_bind", "lane-manual", {
        launchAttemptId: "la_m1",
        threadId: "t-m1",
        taskId: "task-m1",
        worktreePath: "/wt/replay-different",
        baseCommitSha: null,
        baseSource: "unknown",
      });
      expect(replayedManual).toMatchObject({
        worktreePath: "/wt/manual",
        baseCommitSha: SHA_A,
        baseSource: "manual",
        stampId: stamp.stampId,
        verifiedHeadSha: SHA_B,
      });

      yield* store.plans.claimNode("plan_bind", "lane-prepared", {
        launchAttemptId: "la_p1",
        dispatchCommandId: "cmd-p1",
        clientRequestAlias: "req-p1",
        claimRootHead: SHA_A,
        worktreePath: "/wt/prepared",
        baseCommitSha: SHA_A,
        baseSource: "prepared",
      });
      const replayedPrepared = yield* store.plans.bindNodeExecution("plan_bind", "lane-prepared", {
        launchAttemptId: "la_p1",
        threadId: "t-p1",
        taskId: "task-p1",
        worktreePath: null,
        baseCommitSha: null,
        baseSource: "unknown",
      });
      expect(replayedPrepared).toMatchObject({
        worktreePath: "/wt/prepared",
        baseCommitSha: SHA_A,
        baseSource: "prepared",
      });
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "enforces optimistic expectedStatus, expectedAttemptId, and expectedEpoch guards on node updates and transitions",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-guard", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_guard",
        rootThreadId: "root-guard",
        title: "Optimistic Guards",
        createdBy: "root-guard",
        nodes: [{ nodeId: "n1", title: "Initial", kind: "review" }],
      });

      expect(
        yield* store.plans.updateNode("plan_guard", "n1", {
          title: "Wrong Status",
          expectedStatus: "running",
        }),
      ).toBeNull();
      expect(
        yield* store.plans.updateNode("plan_guard", "n1", {
          title: "Wrong Attempt",
          expectedAttemptId: "la_1",
        }),
      ).toBeNull();
      expect(
        yield* store.plans.updateNode("plan_guard", "n1", {
          title: "Wrong Epoch",
          expectedEpoch: 1,
        }),
      ).toBeNull();
      const updatedPending = yield* store.plans.updateNode("plan_guard", "n1", {
        title: "Guarded Title",
        expectedStatus: "pending",
        expectedAttemptId: null,
        expectedEpoch: 0,
      });
      expect(updatedPending?.title).toBe("Guarded Title");

      yield* store.plans.claimNode("plan_guard", "n1", {
        launchAttemptId: "la_g1",
        dispatchCommandId: "cmd-g1",
        clientRequestAlias: null,
        claimRootHead: null,
      });
      expect(
        yield* store.plans.transitionNodeStatus("plan_guard", "n1", {
          status: "failed",
          notes: "stale",
          expectedStatus: "pending",
        }),
      ).toBeNull();
      expect(
        yield* store.plans.transitionNodeStatus("plan_guard", "n1", {
          status: "failed",
          notes: "stale",
          expectedAttemptId: null,
        }),
      ).toBeNull();
      expect(
        yield* store.plans.transitionNodeStatus("plan_guard", "n1", {
          status: "failed",
          notes: "stale",
          expectedEpoch: 99,
        }),
      ).toBeNull();

      const failed = yield* store.plans.transitionNodeStatus("plan_guard", "n1", {
        status: "failed",
        notes: "real fail",
        expectedStatus: "running",
        expectedAttemptId: "la_g1",
        expectedEpoch: 1,
      });
      expect(failed?.status).toBe("failed");

      expect(
        yield* store.plans.transitionNodeToPending("plan_guard", "n1", {
          expectedStatus: "running",
        }),
      ).toBeNull();
      const reset = yield* store.plans.transitionNodeToPending("plan_guard", "n1", {
        expectedStatus: "failed",
        expectedAttemptId: "la_g1",
        expectedEpoch: 1,
      });
      expect(reset?.status).toBe("pending");
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "round-trips schema-valid quote-heavy ownedFiles, 256-char clientRequestAlias, and 20-rule escaped Policy through SQLite CHECKs",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-checks", { enabled: true, source: "owner" }, null);

      const ownedFiles = Array.from(
        { length: 100 },
        (_, idx) =>
          `src/${String(idx).padStart(2, "0")}/${'"'.repeat(PLAN_LIMITS.maxPatternLength - 7)}`,
      );
      expect(JSON.stringify(ownedFiles).length).toBeGreaterThan(20_000);
      expect(JSON.stringify(ownedFiles).length).toBeLessThanOrEqual(24_000);

      const policy = {
        rules: Array.from({ length: PLAN_LIMITS.maxPolicyRules }, (_, idx) => ({
          id: `rule-${String(idx).padStart(2, "0")}-${"a".repeat(PLAN_LIMITS.maxPolicyRuleId - 8)}`,
          description: "\u001f".repeat(PLAN_LIMITS.maxPolicyRuleDescription),
          pattern: "\u001f".repeat(PLAN_LIMITS.maxPolicyRulePattern),
          flags: "i" as const,
          pathGlob: "\u001f".repeat(PLAN_LIMITS.maxPolicyRulePathGlob),
          scope: "added_lines" as const,
        })),
        builtins: ["no_multiline_comments" as const],
      };
      expect(JSON.stringify(policy).length).toBeGreaterThan(50_000);

      yield* store.plans.init({
        planId: "plan_checks",
        rootThreadId: "root-checks",
        title: "SQLite Check Bounds",
        createdBy: "root-checks",
        policy,
        nodes: [{ nodeId: "lane-big", title: "Big Lane", kind: "lane", ownedFiles }],
      });

      const alias256 = "c".repeat(256);
      const claimed = yield* store.plans.claimNode("plan_checks", "lane-big", {
        launchAttemptId: "la_chk1",
        dispatchCommandId: "cmd-chk1",
        clientRequestAlias: alias256,
        claimRootHead: SHA_A,
      });
      expect(claimed?.clientRequestAlias).toBe(alias256);

      const storedPlan = yield* store.plans.get("plan_checks");
      expect(storedPlan?.policy).toEqual(policy);
      const storedNode = yield* store.plans.getNode("plan_checks", "lane-big");
      expect(storedNode?.ownedFiles).toEqual(ownedFiles);
      expect(storedNode?.clientRequestAlias).toBe(alias256);

      const view = yield* store.plans.getPlanView("root-checks");
      const decoded = yield* decodePlanView(view);
      expect(decoded.plan?.policy).toEqual(policy);
      expect(decoded.nodes[0]?.ownedFiles).toEqual(ownedFiles);
    }).pipe(Effect.provide(layerMemory)),
);

it.effect("remembers the thread and head a review node last ran on across resets", () =>
  withRawFile((_filename, store) =>
    Effect.gen(function* () {
      yield* store.putMode("root-live", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_r",
        rootThreadId: "root-live",
        title: "Plan R",
        createdBy: "root-live",
        nodes: [{ nodeId: "rv", title: "Review", kind: "review" }],
        edges: [],
      });
      expect(yield* store.plans.getNode("plan_r", "rv")).toMatchObject({
        lastThreadId: null,
        lastHead: null,
      });
      yield* store.plans.claimNode("plan_r", "rv", {
        launchAttemptId: "la_1",
        dispatchCommandId: "cmd-1",
        clientRequestAlias: null,
        claimRootHead: SHA_A,
      });
      yield* store.plans.bindNodeExecution("plan_r", "rv", {
        launchAttemptId: "la_1",
        threadId: "rev-thread",
        taskId: "task-1",
      });
      const reset = yield* store.plans.transitionNodeToPending("plan_r", "rv");
      expect(reset).toMatchObject({
        status: "pending",
        threadId: null,
        lastThreadId: "rev-thread",
        lastHead: SHA_A,
      });
      yield* store.plans.claimNode("plan_r", "rv", {
        launchAttemptId: "la_2",
        dispatchCommandId: "cmd-2",
        clientRequestAlias: null,
        claimRootHead: SHA_B,
      });
      const unbound = yield* store.plans.transitionNodeToPending("plan_r", "rv");
      expect(unbound).toMatchObject({
        lastThreadId: "rev-thread",
        lastHead: SHA_A,
        launchCount: 2,
      });
    }),
  ),
);

const TREE_A = "d".repeat(40);
const TREE_B = "e".repeat(40);
const TREE_S = "f".repeat(40);

const claimInput = (attempt: string, extra: Record<string, unknown> = {}) => ({
  launchAttemptId: attempt,
  dispatchCommandId: `cmd-${attempt}`,
  clientRequestAlias: null,
  claimRootHead: null,
  ...extra,
});

const doneSql = (planId: string, nodeId: string, via: string | null, extra = "") =>
  `UPDATE fork_orch_plan_nodes SET status = 'done', done_via = ${via === null ? "NULL" : `'${via}'`}${extra} WHERE plan_id = '${planId}' AND node_id = '${nodeId}'`;

const nodeSql = (planId: string, nodeId: string, set: string) =>
  `UPDATE fork_orch_plan_nodes SET ${set} WHERE plan_id = '${planId}' AND node_id = '${nodeId}'`;

const rawRunning = (planId: string, nodeId: string, attempt: string, extra = "") =>
  nodeSql(
    planId,
    nodeId,
    `status = 'running', launch_attempt_id = '${attempt}', launch_count = launch_count + 1, claimed_at = '2026-01-01T00:00:00.000Z', started_at = '2026-01-01T00:00:00.000Z'${extra}`,
  );

const completeVerified = (
  store: OrchStore["Service"],
  planId: string,
  nodeId: string,
  attempt: string,
) =>
  Effect.gen(function* () {
    yield* store.plans.claimNode(planId, nodeId, claimInput(attempt));
    yield* store.plans.bindNodeExecution(planId, nodeId, {
      launchAttemptId: attempt,
      threadId: `t-${nodeId}`,
      taskId: `task-${nodeId}`,
      worktreePath: `/wt/${nodeId}`,
      baseCommitSha: SHA_A,
      baseSource: "manual",
    });
    const plan = (yield* store.plans.get(planId))!;
    const { stamp } = yield* store.plans.appendStamp(planId, nodeId, {
      launchAttemptId: attempt,
      worktreePath: `/wt/${nodeId}`,
      baseCommitSha: SHA_A,
      verifiedHeadSha: SHA_B,
      diffHash: HASH_A,
      policyRevision: plan.policyRevision,
      changedCount: 1,
      statsJson: "{}",
      verifiedBy: "root",
    });
    return yield* store.plans.attachStampToNode(planId, nodeId, stamp.stampId, SHA_B, true);
  });

it.effect("enforces the T-N7 completion matrix for every kind, prior status and done_via", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      const fileless = [
        "report-ok",
        "report-pending",
        "direct-ok",
        "direct-running",
        "verify-fileless",
        "null-via",
        "failed-report",
        "decision-via",
      ];
      const fileOwning = [
        "fo-direct-ok",
        "fo-direct-launched",
        "fo-direct-attempt",
        "fo-report",
        "fo-direct-running",
        "fo-no-stamp",
        "fo-verified",
      ];
      yield* store.plans.init({
        planId: "plan_m",
        rootThreadId: "root",
        title: "Matrix",
        createdBy: "root",
        nodes: [
          ...fileless.map((nodeId) => ({ nodeId, title: nodeId, kind: "review" as const })),
          ...fileOwning.map((nodeId) => ({
            nodeId,
            title: nodeId,
            kind: "lane" as const,
            ownedFiles: [`src/${nodeId}.ts`],
          })),
        ],
      });
      const claim = (nodeId: string) =>
        store.plans.claimNode("plan_m", nodeId, claimInput(`la_${nodeId}`));

      yield* claim("report-ok");
      db.exec(doneSql("plan_m", "report-ok", "report"));
      expectSqlFailure(db, doneSql("plan_m", "report-pending", "report"), "T-N7");
      db.exec(doneSql("plan_m", "direct-ok", "direct"));
      yield* claim("direct-running");
      expectSqlFailure(db, doneSql("plan_m", "direct-running", "direct"), "T-N7");
      yield* claim("verify-fileless");
      expectSqlFailure(db, doneSql("plan_m", "verify-fileless", "verify"), "T-N7");
      yield* claim("null-via");
      expectSqlFailure(db, doneSql("plan_m", "null-via", null), "T-N7");
      yield* claim("failed-report");
      yield* store.plans.transitionNodeStatus("plan_m", "failed-report", {
        status: "failed",
        notes: "boom",
      });
      expectSqlFailure(db, doneSql("plan_m", "failed-report", "report"), "T-N7");
      expectSqlFailure(db, doneSql("plan_m", "decision-via", "decision"), "T-N7");

      db.exec(doneSql("plan_m", "fo-direct-ok", "direct"));
      yield* claim("fo-direct-launched");
      yield* store.plans.transitionNodeToPending("plan_m", "fo-direct-launched");
      expectSqlFailure(db, doneSql("plan_m", "fo-direct-launched", "direct"), "T-N7");
      db.exec(
        `INSERT INTO fork_orch_plan_attempts (plan_id, node_id, launch_attempt_id, owned_json, started_at, ended_at)
        VALUES ('plan_m', 'fo-direct-attempt', 'la_raw', '[]', 'x', 'x')`,
      );
      expectSqlFailure(db, doneSql("plan_m", "fo-direct-attempt", "direct"), "T-N7");
      yield* claim("fo-report");
      expectSqlFailure(db, doneSql("plan_m", "fo-report", "report"), "T-N7");
      yield* claim("fo-direct-running");
      expectSqlFailure(db, doneSql("plan_m", "fo-direct-running", "direct"), "T-N7");
      yield* claim("fo-no-stamp");
      expectSqlFailure(db, doneSql("plan_m", "fo-no-stamp", "verify"), "T-N7");
      const verified = yield* completeVerified(store, "plan_m", "fo-verified", "la_fo-verified");
      expect(verified?.doneVia).toBe("verify");

      const { decision } = yield* store.plans.addDecision("plan_m", {
        nodeId: "dec",
        title: "Decision",
        question: "Go?",
        createdBy: "root",
      });
      db.exec(
        `UPDATE fork_orch_plan_decisions SET status = 'resolved', answer = 'y', resolved_by = 'o', resolved_at = 'x'
        WHERE plan_id = 'plan_m' AND decision_id = '${decision.decisionId}'`,
      );
      for (const via of ["direct", "report", "verify"]) {
        expectSqlFailure(db, doneSql("plan_m", "dec", via), "T-N7");
      }
      db.exec(doneSql("plan_m", "dec", "decision"));
      const { decision: second } = yield* store.plans.addDecision("plan_m", {
        nodeId: "dec2",
        title: "Decision 2",
        question: "Again?",
        createdBy: "root",
      });
      const resolved = yield* store.plans.resolveDecision("plan_m", second.decisionId, {
        answer: "yes",
        optionId: null,
        deferredFindingIds: [],
        resolvedBy: "owner",
      });
      expect(resolved?.node.doneVia).toBe("decision");

      const via = new Map(
        (yield* store.plans.listNodes("plan_m")).map((node) => [node.nodeId, node.doneVia]),
      );
      expect(via.get("report-ok")).toBe("report");
      expect(via.get("direct-ok")).toBe("direct");
      expect(via.get("fo-direct-ok")).toBe("direct");
      expect(via.get("fo-verified")).toBe("verify");
      expect(via.get("dec")).toBe("decision");
      expect(via.get("report-pending")).toBeNull();
    }),
  ),
);

it.effect("keeps notes editable on a verified done node after a policy bump (T-N8, not T-N7)", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_p",
        rootThreadId: "root",
        title: "Policy bump",
        createdBy: "root",
        nodes: [
          { nodeId: "fo", title: "File", kind: "lane", ownedFiles: ["src/fo.ts"] },
          { nodeId: "rv", title: "Review", kind: "review" },
        ],
      });
      yield* completeVerified(store, "plan_p", "fo", "la_fo");
      yield* store.plans.claimNode("plan_p", "rv", claimInput("la_rv"));
      db.exec(doneSql("plan_p", "rv", "report"));
      yield* store.plans.updatePolicy("plan_p", { rules: [], builtins: ["no_multiline_comments"] });

      db.exec(nodeSql("plan_p", "fo", "notes = 'raw note after bump'"));
      const edited = yield* store.plans.updateNode("plan_p", "fo", { notes: "store note" });
      expect(edited).toMatchObject({ status: "done", doneVia: "verify", notes: "store note" });

      for (const set of [
        "done_via = 'direct'",
        "review_slot = 'rev-a'",
        `base_tree = '${TREE_A}'`,
        "reuse_thread_id = 'thr-x'",
        `attested_sha = '${SHA_A}'`,
      ]) {
        expectSqlFailure(db, nodeSql("plan_p", "rv", set), "T-N8");
      }
      expectSqlFailure(db, nodeSql("plan_p", "fo", "done_via = 'report'"), "T-N8");
    }),
  ),
);

it.effect(
  "requires tree evidence in shared plans and forbids it in worktree plans (T-S2, T-N7)",
  () =>
    withRawFile((_filename, store, db) =>
      Effect.gen(function* () {
        yield* store.putMode("root", { enabled: true, source: "owner" }, null);
        yield* store.putMode("root-s", { enabled: true, source: "owner" }, null);
        yield* store.plans.init({
          planId: "plan_w",
          rootThreadId: "root",
          title: "Worktree",
          createdBy: "root",
          nodes: [{ nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/w.ts"] }],
        });
        const shared = yield* store.plans.init({
          planId: "plan_s",
          rootThreadId: "root-s",
          title: "Shared",
          createdBy: "root",
          workspacePath: "/ws/shared",
          workspaceCommonDir: "/ws/shared/.git",
          ambientFiles: ["Cargo.lock"],
          nodes: [{ nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/s.ts"] }],
        });
        expect(shared).toMatchObject({
          workspacePath: "/ws/shared",
          workspaceCommonDir: "/ws/shared/.git",
          ambientFiles: ["Cargo.lock"],
        });
        expect(yield* store.plans.get("plan_w")).toMatchObject({
          workspacePath: null,
          workspaceCommonDir: null,
          ambientFiles: [],
        });

        const stamp = (extra: Record<string, unknown>) => ({
          launchAttemptId: "la_1",
          worktreePath: "/ws/shared",
          baseCommitSha: SHA_A,
          verifiedHeadSha: TREE_S,
          diffHash: HASH_A,
          policyRevision: 1,
          changedCount: 1,
          statsJson: "{}",
          verifiedBy: "root",
          ...extra,
        });
        yield* store.plans.claimNode("plan_s", "lane", claimInput("la_1", { baseTree: TREE_A }));
        yield* store.plans.bindNodeExecution("plan_s", "lane", {
          launchAttemptId: "la_1",
          threadId: "t-s",
          taskId: "task-s",
          worktreePath: "/ws/shared",
          baseCommitSha: SHA_A,
          baseSource: "prepared",
        });
        const rejected = (extra: Record<string, unknown>) =>
          Effect.flip(store.plans.appendStamp("plan_s", "lane", stamp(extra)));
        expect((yield* rejected({}))._tag).toBe("OrchStoreError");
        expect((yield* rejected({ evidenceKind: "tree", verifiedCommitSha: SHA_C }))._tag).toBe(
          "OrchStoreError",
        );
        expect(
          (yield* rejected({ evidenceKind: "tree", baseTree: TREE_B, verifiedCommitSha: SHA_C }))
            ._tag,
        ).toBe("OrchStoreError");
        expect((yield* rejected({ evidenceKind: "tree", baseTree: TREE_A }))._tag).toBe(
          "OrchStoreError",
        );
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_stamps (plan_id, node_id, stamp_id, launch_attempt_id, worktree_path, base_commit_sha, verified_head_sha, diff_hash, policy_revision, changed_count, stats_json, verified_by, verified_at)
        VALUES ('plan_s', 'lane', 9, 'la_1', '/ws/shared', '${SHA_A}', '${TREE_S}', '${HASH_A}', 1, 1, '{}', 'root', 'x')`,
          "T-S2",
        );

        const { stamp: tree, inserted } = yield* store.plans.appendStamp(
          "plan_s",
          "lane",
          stamp({ evidenceKind: "tree", baseTree: TREE_A, verifiedCommitSha: SHA_C }),
        );
        expect(inserted).toBe(true);
        expect(tree).toMatchObject({
          evidenceKind: "tree",
          baseTree: TREE_A,
          verifiedCommitSha: SHA_C,
          verifiedHeadSha: TREE_S,
        });
        const again = yield* store.plans.appendStamp(
          "plan_s",
          "lane",
          stamp({ evidenceKind: "tree", baseTree: TREE_A, verifiedCommitSha: SHA_C }),
        );
        expect(again.inserted).toBe(false);

        db.exec(nodeSql("plan_s", "lane", `base_tree = '${TREE_B}'`));
        expectSqlFailure(
          db,
          nodeSql(
            "plan_s",
            "lane",
            `stamp_id = ${tree.stampId}, verified_head_sha = '${TREE_S}', done_via = 'verify', status = 'done'`,
          ),
          "T-N7",
        );
        db.exec(nodeSql("plan_s", "lane", `base_tree = '${TREE_A}'`));
        const done = yield* store.plans.attachStampToNode(
          "plan_s",
          "lane",
          tree.stampId,
          TREE_S,
          true,
        );
        expect(done).toMatchObject({ status: "done", doneVia: "verify", baseTree: TREE_A });

        yield* store.plans.claimNode("plan_w", "lane", claimInput("la_w"));
        yield* store.plans.bindNodeExecution("plan_w", "lane", {
          launchAttemptId: "la_w",
          threadId: "t-w",
          taskId: "task-w",
          worktreePath: "/wt/w",
          baseCommitSha: SHA_A,
          baseSource: "manual",
        });
        const wtStamp = (extra: Record<string, unknown>) =>
          Effect.flip(
            store.plans.appendStamp("plan_w", "lane", {
              launchAttemptId: "la_w",
              worktreePath: "/wt/w",
              baseCommitSha: SHA_A,
              verifiedHeadSha: SHA_B,
              diffHash: HASH_A,
              policyRevision: 1,
              changedCount: 1,
              statsJson: "{}",
              verifiedBy: "root",
              ...extra,
            }),
          );
        expect((yield* wtStamp({ evidenceKind: "tree", verifiedCommitSha: SHA_C }))._tag).toBe(
          "OrchStoreError",
        );
        expect((yield* wtStamp({ baseTree: TREE_A }))._tag).toBe("OrchStoreError");
        expect((yield* wtStamp({ verifiedCommitSha: SHA_C }))._tag).toBe("OrchStoreError");
      }),
    ),
);

it.effect("enforces running-thread exclusivity and reuse binding (T-N12, T-N13)", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.putMode("root-2", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_t",
        rootThreadId: "root",
        title: "Threads",
        createdBy: "root",
        nodes: ["a", "b", "c", "d"].map((nodeId) => ({
          nodeId,
          title: nodeId,
          kind: "review" as const,
        })),
      });
      yield* store.plans.init({
        planId: "plan_t2",
        rootThreadId: "root-2",
        title: "Other root",
        createdBy: "root",
        nodes: [{ nodeId: "x", title: "x", kind: "review" }],
      });

      yield* store.plans.claimNode("plan_t", "a", claimInput("la_a", { threadId: "thr-1" }));
      expectSqlFailure(db, rawRunning("plan_t", "b", "la_b", ", thread_id = 'thr-1'"), "T-N12");
      expectSqlFailure(
        db,
        rawRunning("plan_t", "b", "la_b", ", reuse_thread_id = 'thr-1'"),
        "T-N12",
      );
      expectSqlFailure(db, rawRunning("plan_t2", "x", "la_x", ", thread_id = 'thr-1'"), "T-N12");
      yield* store.plans.claimNode("plan_t", "b", claimInput("la_b", { threadId: "thr-2" }));
      expectSqlFailure(
        db,
        rawRunning("plan_t", "c", "la_c", ", reuse_thread_id = 'thr-2'"),
        "T-N12",
      );

      yield* store.plans.claimNode("plan_t", "c", claimInput("la_c", { reuseThreadId: "thr-r" }));
      expect((yield* store.plans.getNode("plan_t", "c"))?.reuseThreadId).toBe("thr-r");
      expectSqlFailure(db, rawRunning("plan_t", "d", "la_d", ", thread_id = 'thr-r'"), "T-N12");
      expectSqlFailure(
        db,
        rawRunning("plan_t", "d", "la_d", ", reuse_thread_id = 'thr-r'"),
        "T-N12",
      );

      expectSqlFailure(db, nodeSql("plan_t", "c", "thread_id = 'thr-other'"), "T-N13");
      const mismatched = yield* Effect.flip(
        store.plans.bindNodeExecution("plan_t", "c", {
          launchAttemptId: "la_c",
          threadId: "thr-other",
          taskId: null,
        }),
      );
      expect(mismatched._tag).toBe("OrchStoreError");
      const bound = yield* store.plans.bindNodeExecution("plan_t", "c", {
        launchAttemptId: "la_c",
        threadId: "thr-r",
        taskId: null,
      });
      expect(bound).toMatchObject({ threadId: "thr-r", reuseThreadId: "thr-r" });
      expectSqlFailure(db, rawRunning("plan_t", "d", "la_d", ", thread_id = 'thr-r'"), "T-N12");

      yield* store.plans.transitionNodeStatus("plan_t", "c", {
        status: "failed",
        notes: "done with it",
      });
      yield* store.plans.claimNode("plan_t", "d", claimInput("la_d", { threadId: "thr-r" }));
      expect((yield* store.plans.getNode("plan_t", "d"))?.threadId).toBe("thr-r");
    }),
  ),
);

it.effect("limits review_slot to review nodes and one running node per slot (T-N14, IX-slot)", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_slot",
        rootThreadId: "root",
        title: "Slots",
        createdBy: "root",
        nodes: [
          { nodeId: "rv-a", title: "A", kind: "review", reviewSlot: "rev-a" },
          { nodeId: "rv-b", title: "B", kind: "review", reviewSlot: "rev-a" },
          { nodeId: "rv-c", title: "C", kind: "review" },
          { nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/l.ts"] },
        ],
      });
      expectSqlFailure(db, nodeSql("plan_slot", "lane", "review_slot = 'rev-a'"), "T-N14");
      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, review_slot, sort_key, revision, created_at, updated_at)
        VALUES ('plan_slot', 'lane2', 'L', 'lane', 'pending', 'rev-a', 9, 1, 'x', 'x')`,
        "T-N14",
      );
      expectSqlFailure(
        db,
        nodeSql("plan_slot", "rv-c", "review_slot = 'Rev A'"),
        "CHECK constraint",
      );
      const moved = yield* store.plans.updateNode("plan_slot", "rv-c", { reviewSlot: "rev-b" });
      expect(moved?.reviewSlot).toBe("rev-b");
      const cleared = yield* store.plans.updateNode("plan_slot", "rv-c", { reviewSlot: null });
      expect(cleared?.reviewSlot).toBeNull();

      yield* store.plans.claimNode("plan_slot", "rv-a", claimInput("la_a"));
      expectSqlFailure(db, rawRunning("plan_slot", "rv-b", "la_b"), "UNIQUE constraint failed");
      const raced = yield* Effect.flip(
        store.plans.claimNode("plan_slot", "rv-b", claimInput("la_b")),
      );
      expect(raced._tag).toBe("OrchStoreError");
      db.exec(doneSql("plan_slot", "rv-a", "report"));
      const claimed = yield* store.plans.claimNode("plan_slot", "rv-b", claimInput("la_b"));
      expect(claimed?.status).toBe("running");
    }),
  ),
);

it.effect("keeps the done set down-closed on entry and exit (T-N15, T-N16)", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_g",
        rootThreadId: "root",
        title: "Graph",
        createdBy: "root",
        nodes: ["a", "b", "c"].map((nodeId) => ({
          nodeId,
          title: nodeId,
          kind: "review" as const,
        })),
        edges: [
          { nodeId: "b", dependsOn: "a" },
          { nodeId: "c", dependsOn: "a" },
        ],
      });
      expectSqlFailure(db, doneSql("plan_g", "b", "direct"), "T-N15");
      const doneA = yield* store.plans.transitionNodeStatus("plan_g", "a", {
        status: "done",
        doneVia: "direct",
      });
      expect(doneA?.doneVia).toBe("direct");
      yield* store.plans.transitionNodeStatus("plan_g", "b", { status: "done", doneVia: "direct" });
      yield* store.plans.claimNode("plan_g", "c", claimInput("la_c"));

      const blocked = yield* Effect.flip(store.plans.transitionNodeToPending("plan_g", "a"));
      expect(blocked._tag).toBe("OrchStoreError");
      expectSqlFailure(db, nodeSql("plan_g", "a", "status = 'pending'"), "T-N16");
      const reopenedB = yield* store.plans.transitionNodeToPending("plan_g", "b");
      expect(reopenedB?.status).toBe("pending");
      expectSqlFailure(db, nodeSql("plan_g", "a", "status = 'pending'"), "T-N16");
      yield* store.plans.transitionNodeStatus("plan_g", "c", { status: "failed", notes: "n" });
      const reopenedA = yield* store.plans.transitionNodeToPending("plan_g", "a");
      expect(reopenedA).toMatchObject({ status: "pending", doneVia: null, attestedSha: null });
    }),
  ),
);

it.effect("allows attested_sha only on direct or report completion (T-N17)", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_att",
        rootThreadId: "root",
        title: "Attested",
        createdBy: "root",
        nodes: ["direct", "report", "pending", "failed"].map((nodeId) => ({
          nodeId,
          title: nodeId,
          kind: "review" as const,
        })),
      });
      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, attested_sha, sort_key, revision, created_at, updated_at)
        VALUES ('plan_att', 'ins', 'I', 'review', 'pending', '${SHA_A}', 9, 1, 'x', 'x')`,
        "T-N17",
      );
      expectSqlFailure(db, nodeSql("plan_att", "pending", `attested_sha = '${SHA_A}'`), "T-N17");
      expectSqlFailure(
        db,
        doneSql("plan_att", "pending", "direct", ", attested_sha = 'abc'"),
        "CHECK constraint",
      );
      const direct = yield* store.plans.transitionNodeStatus("plan_att", "direct", {
        status: "done",
        doneVia: "direct",
        attestedSha: SHA_A,
      });
      expect(direct).toMatchObject({ doneVia: "direct", attestedSha: SHA_A });
      yield* store.plans.claimNode("plan_att", "report", claimInput("la_r"));
      const report = yield* store.plans.transitionNodeStatus("plan_att", "report", {
        status: "done",
        doneVia: "report",
        attestedSha: SHA_B,
      });
      expect(report).toMatchObject({ doneVia: "report", attestedSha: SHA_B });
      yield* store.plans.claimNode("plan_att", "failed", claimInput("la_f"));
      expectSqlFailure(
        db,
        nodeSql("plan_att", "failed", `status = 'failed', attested_sha = '${SHA_A}'`),
        "T-N17",
      );
    }),
  ),
);

it.effect("records immutable attempt windows and closes them on every exit from running", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_att",
        rootThreadId: "root",
        title: "Attempts",
        createdBy: "root",
        nodes: [
          { nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/a.ts"] },
          { nodeId: "other", title: "Other", kind: "lane", ownedFiles: ["src/o.ts"] },
          { nodeId: "fo", title: "Verified", kind: "lane", ownedFiles: ["src/f.ts"] },
          { nodeId: "rv", title: "Review", kind: "review" },
        ],
      });
      const first = yield* store.plans.claimNode(
        "plan_att",
        "lane",
        claimInput("la_1", { reuseThreadId: "thr-r", baseTree: TREE_A }),
      );
      expect(first).toMatchObject({ reuseThreadId: "thr-r", baseTree: TREE_A });
      const [open] = yield* store.plans.listAttempts("plan_att", "lane");
      expect(open).toEqual({
        planId: "plan_att",
        nodeId: "lane",
        launchAttemptId: "la_1",
        ownedFiles: ["src/a.ts"],
        startedAt: first!.claimedAt,
        endedAt: null,
      });
      const missingAmend = yield* Effect.exit(
        store.plans.updateNode("plan_att", "lane", { ownedFiles: ["src/changed.ts"] }),
      );
      expect(missingAmend._tag).toBe("Failure");
      expect((yield* store.plans.getNode("plan_att", "lane"))?.ownedFiles).toEqual(["src/a.ts"]);

      yield* store.plans.updateNode("plan_att", "lane", {
        ownedFiles: ["src/changed.ts"],
        amendAttemptId: "la_1a",
      });
      expect((yield* store.plans.getNode("plan_att", "lane"))?.launchAttemptId).toBe("la_1");
      const amended = yield* store.plans.listAttempts("plan_att", "lane");
      expect(
        amended.map((a) => [a.launchAttemptId, a.ownedFiles, a.endedAt === null] as const),
      ).toEqual([
        ["la_1", ["src/a.ts"], false],
        ["la_1a", ["src/changed.ts"], true],
      ]);
      yield* store.plans.updateNode("plan_att", "lane", {
        ownedFiles: ["src/changed.ts"],
        amendAttemptId: "la_unused",
      });
      expect(yield* store.plans.listAttempts("plan_att", "lane")).toHaveLength(2);

      const reset = yield* store.plans.transitionNodeToPending("plan_att", "lane");
      expect(reset).toMatchObject({
        reuseThreadId: null,
        baseTree: null,
        doneVia: null,
        attestedSha: null,
      });
      yield* store.plans.claimNode("plan_att", "lane", claimInput("la_2"));
      const attempts = yield* store.plans.listAttempts("plan_att", "lane");
      expect(attempts.map((a) => [a.launchAttemptId, a.endedAt === null])).toEqual([
        ["la_1", false],
        ["la_1a", false],
        ["la_2", true],
      ]);
      expect(attempts[2]?.ownedFiles).toEqual(["src/changed.ts"]);

      yield* store.plans.claimNode("plan_att", "other", claimInput("la_o"));
      yield* store.plans.transitionNodeStatus("plan_att", "other", {
        status: "failed",
        notes: "boom",
      });
      yield* completeVerified(store, "plan_att", "fo", "la_fo");
      yield* store.plans.claimNode("plan_att", "rv", claimInput("la_rv"));
      yield* store.plans.transitionNodeStatus("plan_att", "rv", {
        status: "done",
        doneVia: "report",
      });
      const byNode = new Map<string, boolean>();
      for (const attempt of yield* store.plans.listAttempts("plan_att")) {
        byNode.set(`${attempt.nodeId}/${attempt.launchAttemptId}`, attempt.endedAt !== null);
      }
      expect([...byNode]).toEqual(
        expect.arrayContaining([
          ["lane/la_1", true],
          ["lane/la_1a", true],
          ["lane/la_2", false],
          ["other/la_o", true],
          ["fo/la_fo", true],
          ["rv/la_rv", true],
        ]),
      );

      const everything = { excludeNodeId: "none", claimedAt: "0000", verifyTime: "9999" };
      const ids = (rows: ReadonlyArray<{ readonly launchAttemptId: string }>) =>
        rows.map((row) => row.launchAttemptId).toSorted();
      expect(ids(yield* store.plans.listOverlappingAttempts("plan_att", everything))).toEqual([
        "la_1",
        "la_1a",
        "la_2",
        "la_fo",
        "la_o",
        "la_rv",
      ]);
      expect(
        ids(
          yield* store.plans.listOverlappingAttempts("plan_att", {
            ...everything,
            excludeNodeId: "lane",
          }),
        ),
      ).toEqual(["la_fo", "la_o", "la_rv"]);
      expect(
        ids(
          yield* store.plans.listOverlappingAttempts("plan_att", {
            ...everything,
            verifyTime: "0000",
          }),
        ),
      ).toEqual([]);
      expect(
        ids(
          yield* store.plans.listOverlappingAttempts("plan_att", {
            ...everything,
            claimedAt: "9999",
          }),
        ),
      ).toEqual(["la_2"]);
      expect(yield* store.plans.closeAttempts("plan_att", "lane")).toBe(1);
      expect(yield* store.plans.closeAttempts("plan_att", "lane")).toBe(0);

      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_attempts SET owned_json = '[]' WHERE plan_id = 'plan_att' AND launch_attempt_id = 'la_1'`,
        "T-A1",
      );
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_attempts SET ended_at = NULL WHERE plan_id = 'plan_att' AND launch_attempt_id = 'la_1'`,
        "T-A1",
      );
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_attempts SET ended_at = 'later' WHERE plan_id = 'plan_att' AND launch_attempt_id = 'la_1'`,
        "T-A1",
      );
      expectSqlFailure(
        db,
        `DELETE FROM fork_orch_plan_attempts WHERE plan_id = 'plan_att' AND launch_attempt_id = 'la_1'`,
        "T-A1",
      );
    }),
  ),
);

it.effect("freezes attempts of an archived plan (T-C5)", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_arch",
        rootThreadId: "root",
        title: "Archive",
        createdBy: "root",
        nodes: [{ nodeId: "lane", title: "Lane", kind: "lane", ownedFiles: ["src/a.ts"] }],
      });
      db.exec(
        `INSERT INTO fork_orch_plan_attempts (plan_id, node_id, launch_attempt_id, owned_json, started_at, ended_at)
        VALUES ('plan_arch', 'lane', 'la_open', '[]', 'x', NULL)`,
      );
      yield* store.plans.archive("plan_arch", "owner_archive");
      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plan_attempts (plan_id, node_id, launch_attempt_id, owned_json, started_at, ended_at)
        VALUES ('plan_arch', 'lane', 'la_new', '[]', 'x', NULL)`,
        "T-C5",
      );
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_attempts SET ended_at = 'y' WHERE plan_id = 'plan_arch' AND launch_attempt_id = 'la_open'`,
        "T-C5",
      );
      expectSqlFailure(
        db,
        `DELETE FROM fork_orch_plan_attempts WHERE plan_id = 'plan_arch' AND launch_attempt_id = 'la_open'`,
        "plan invariant",
      );
    }),
  ),
);

it.effect("reports threadEnded per attempt when a reviewer thread is reused across nodes", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.upsertMember({
        threadId: "thr-rev",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
      yield* store.plans.init({
        planId: "plan_end",
        rootThreadId: "root",
        title: "Ended",
        createdBy: "root",
        nodes: [
          { nodeId: "rv-a", title: "A", kind: "review" },
          { nodeId: "rv-b", title: "B", kind: "review" },
        ],
      });
      yield* store.plans.claimNode("plan_end", "rv-a", claimInput("la_a", { threadId: "thr-rev" }));
      db.exec(nodeSql("plan_end", "rv-a", "claimed_at = '2026-01-01T00:00:00.000Z'"));
      yield* store.plans.transitionNodeStatus("plan_end", "rv-a", {
        status: "done",
        doneVia: "report",
      });
      yield* store.plans.claimNode("plan_end", "rv-b", claimInput("la_b", { threadId: "thr-rev" }));
      db.exec(nodeSql("plan_end", "rv-b", "claimed_at = '2026-01-03T00:00:00.000Z'"));
      yield* store.markEnded("thr-rev", "2026-01-02T00:00:00.000Z");

      const ended = (planView: {
        readonly nodes: ReadonlyArray<{ nodeId: string; threadEnded: boolean }>;
      }) => Object.fromEntries(planView.nodes.map((node) => [node.nodeId, node.threadEnded]));
      expect(ended(yield* store.plans.getPlanView("root"))).toEqual({
        "rv-a": true,
        "rv-b": false,
      });
      db.exec(
        "UPDATE fork_orch_members SET ended_at = '2026-01-04T00:00:00.000Z' WHERE thread_id = 'thr-rev'",
      );
      expect(ended(yield* store.plans.getPlanView("root"))).toEqual({ "rv-a": true, "rv-b": true });
    }),
  ),
);

it.effect("enforces the R1 review row invariant and never lowers revisions", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root-r1", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_r1",
        rootThreadId: "root-r1",
        title: "R1",
        createdBy: "root-r1",
        nodes: [{ nodeId: "a", title: "A", kind: "lane" }],
      });
      const fresh = (yield* store.plans.get("plan_r1"))!;
      expect(fresh).toMatchObject({
        reviewState: "unreviewed",
        structuralRevision: 1,
        reviewRevision: null,
        reviewGeneration: 0,
        reviewerThreadId: null,
      });
      const update = (set: string) => `UPDATE fork_orch_plans SET ${set} WHERE plan_id = 'plan_r1'`;
      const r1 = "R1 review state must match its pinned revision";
      expectSqlFailure(db, update("review_state = 'in_review', review_revision = 1"), r1);
      expectSqlFailure(
        db,
        update("review_state = 'approved', review_revision = 1, reviewer_thread_id = NULL"),
        r1,
      );
      expectSqlFailure(db, update("review_revision = 1"), r1);
      expectSqlFailure(db, update("review_state = 'bogus'"), r1);
      expectSqlFailure(
        db,
        update("review_state = 'in_review', review_revision = 2, reviewer_thread_id = 'rv'"),
        r1,
      );

      db.exec(update("review_state = 'owner_approved', review_revision = 1"));
      db.exec(
        update(
          "review_state = 'unreviewed', review_revision = NULL, structural_revision = 3, review_generation = 2",
        ),
      );
      expectSqlFailure(db, update("structural_revision = 2"), r1);
      expectSqlFailure(db, update("review_generation = 1"), r1);
      db.exec(
        update(
          "review_state = 'in_review', structural_revision = 3, review_revision = 3, reviewer_thread_id = 'rv'",
        ),
      );
      expectSqlFailure(db, update("structural_revision = 4"), r1);

      expectSqlFailure(
        db,
        `INSERT INTO fork_orch_plans (plan_id, root_thread_id, title, state, revision, created_by, created_at, updated_at, review_state, structural_revision, review_revision)
          VALUES ('plan_r1_bad', 'root-r1', 'Bad', 'archived', 1, 'x', 'x', 'x', 'approved', 1, 1)`,
        r1,
      );
    }),
  ),
);

it.effect("bounds reviewer_thread_id by UTF-8 bytes, not characters", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const filename = yield* tempFile;
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* store.putMode("root-bytes", { enabled: true, source: "owner" }, null);
        yield* store.plans.init({
          planId: "plan_bytes",
          rootThreadId: "root-bytes",
          title: "Bytes",
          createdBy: "root-bytes",
          nodes: [{ nodeId: "a", title: "A", kind: "lane" }],
        });
      }).pipe(Effect.provide(layerFile(filename)));
      const db = new NodeSqlite.DatabaseSync(filename);
      try {
        const set = (id: string) =>
          `UPDATE fork_orch_plans SET review_state = 'in_review', review_revision = structural_revision, reviewer_thread_id = '${id}' WHERE plan_id = 'plan_bytes'`;
        const tooLong = "é".repeat(PLAN_LIMITS.maxThreadIdBytes / 2 + 1);
        expect(tooLong.length).toBeLessThanOrEqual(PLAN_LIMITS.maxThreadIdBytes);
        expect(Buffer.byteLength(tooLong)).toBeGreaterThan(PLAN_LIMITS.maxThreadIdBytes);
        expectSqlFailure(db, set(tooLong), "CHECK constraint failed");
        db.exec(set("é".repeat(PLAN_LIMITS.maxThreadIdBytes / 2)));
      } finally {
        db.close();
      }
    }),
  ).pipe(Effect.provide(NodeServices.layer)),
);

it.effect(
  "migrates v12 to v13: active plans become owner-approved, archived ones stay unreviewed",
  () =>
    Effect.gen(function* () {
      const filename = yield* tempFile;
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        for (const root of ["root-live", "root-old"]) {
          yield* store.putMode(root, { enabled: true, source: "owner" }, null);
          yield* store.plans.init({
            planId: `plan_${root.slice(5)}`,
            rootThreadId: root,
            title: root,
            createdBy: root,
            nodes: [{ nodeId: "a", title: "A", kind: "lane" }],
          });
        }
        yield* store.plans.archive("plan_old", "owner_archive");
      }).pipe(Effect.provide(layerFile(filename)));

      const db = new NodeSqlite.DatabaseSync(filename);
      try {
        db.exec("PRAGMA foreign_keys = OFF;");
        for (const statement of [
          ...V17_TO_V16_STATEMENTS,
          ...V13_DROP_STATEMENTS,
          "PRAGMA user_version = 12",
        ]) {
          db.exec(statement);
        }
      } finally {
        db.close();
      }

      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        const live = (yield* store.plans.get("plan_live"))!;
        const old = (yield* store.plans.get("plan_old"))!;
        expect(live).toMatchObject({
          reviewState: "owner_approved",
          reviewRevision: 1,
          structuralRevision: 1,
          reviewGeneration: 1,
          reviewerThreadId: null,
          reviewNote: "Approved automatically: this plan predates plan review.",
        });
        expect(live.reviewedAt).not.toBeNull();
        expect(old).toMatchObject({
          reviewState: "unreviewed",
          reviewRevision: null,
          reviewGeneration: 0,
        });
        expect((yield* store.getMode("root-live"))?.requireReviewedPlan).toBe(false);
      }).pipe(Effect.provide(layerFile(filename)));
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect(
  "allows early decision resolution while T-N15 blocks non-decision completion across resolved decisions",
  () =>
    withRawFile((_filename, store, db) =>
      Effect.gen(function* () {
        yield* store.putMode("root", { enabled: true, source: "owner" }, null);
        yield* store.plans.init({
          planId: "plan_early",
          rootThreadId: "root",
          title: "Early Decision",
          createdBy: "root",
          nodes: [
            { nodeId: "sl-perf", title: "Perf", kind: "review" },
            { nodeId: "direct-wait", title: "Direct", kind: "review" },
            { nodeId: "release", title: "Release", kind: "review" },
          ],
          edges: [{ nodeId: "direct-wait", dependsOn: "sl-perf" }],
        });
        yield* store.plans.claimNode("plan_early", "sl-perf", claimInput("la_perf"));
        const d1 = yield* store.plans.addDecision("plan_early", {
          nodeId: "decision-d1",
          title: "D1",
          question: "Tag v0.1.3?",
          dependsOn: ["sl-perf"],
          createdBy: "root",
        });
        const d2 = yield* store.plans.addDecision("plan_early", {
          nodeId: "decision-d2",
          title: "D2",
          question: "Notify channel?",
          dependsOn: ["decision-d1"],
          gates: ["release"],
          createdBy: "root",
        });

        const resolved1 = yield* store.plans.resolveDecision("plan_early", d1.decision.decisionId, {
          answer: "Tag v0.1.3",
          optionId: null,
          deferredFindingIds: [],
          resolvedBy: "owner",
        });
        expect(resolved1?.decision.status).toBe("resolved");
        expect(resolved1?.node).toMatchObject({ status: "done", doneVia: "decision" });

        // Chained pending decision D2 (sl-perf -> D1 [done] -> D2 [pending]) must still surface sl-perf
        // in PlanView prerequisites and pending decision holds while sl-perf is running.
        const viewBeforeD2 = yield* store.plans.getPlanView("root");
        const d2View = viewBeforeD2.decisions.find((d) => d.decisionId === d2.decision.decisionId);
        expect(d2View?.prerequisites).toContainEqual({ nodeId: "sl-perf", status: "running" });
        expect(viewBeforeD2.counts.decisionsAwaitingPrerequisites).toBe(1);
        const holdsBeforeD2 = yield* store.plans.listPendingDecisionHolds("root");
        expect(
          holdsBeforeD2.find((h) => h.decisionId === d2.decision.decisionId)?.prerequisitesPending,
        ).toBe(1);

        const resolved2 = yield* store.plans.resolveDecision("plan_early", d2.decision.decisionId, {
          answer: "Notify",
          optionId: null,
          deferredFindingIds: [],
          resolvedBy: "owner",
        });
        expect(resolved2?.decision.status).toBe("resolved");
        expect(resolved2?.node).toMatchObject({ status: "done", doneVia: "decision" });

        // Direct store claimNode must also refuse claiming downstream nodes with incomplete
        // transitive prerequisites behind resolved decisions.
        expect(
          yield* store.plans.claimNode(
            "plan_early",
            "direct-wait",
            claimInput("la_direct_blocked"),
          ),
        ).toBeNull();
        expect(
          yield* store.plans.claimNode("plan_early", "release", claimInput("la_release_blocked")),
        ).toBeNull();

        expectSqlFailure(db, doneSql("plan_early", "direct-wait", "direct"), "T-N15");
        expectSqlFailure(db, doneSql("plan_early", "release", "direct"), "T-N15");

        const reopened2 = yield* store.plans.reopenDecision("plan_early", d2.decision.decisionId);
        expect(reopened2?.decision.status).toBe("pending");
        yield* store.plans.resolveDecision("plan_early", d2.decision.decisionId, {
          answer: "Notify again",
          optionId: null,
          deferredFindingIds: [],
          resolvedBy: "owner",
        });

        yield* store.plans.transitionNodeStatus("plan_early", "sl-perf", {
          status: "failed",
          notes: "flake",
        });
        yield* store.plans.transitionNodeToPending("plan_early", "sl-perf");
        yield* store.plans.claimNode("plan_early", "sl-perf", claimInput("la_perf2"));
        expectSqlFailure(db, doneSql("plan_early", "release", "direct"), "T-N15");

        yield* store.plans.transitionNodeStatus("plan_early", "sl-perf", {
          status: "done",
          doneVia: "report",
        });
        const doneRelease = yield* store.plans.transitionNodeStatus("plan_early", "release", {
          status: "done",
          doneVia: "direct",
        });
        expect(doneRelease?.status).toBe("done");
        const doneDirect = yield* store.plans.transitionNodeStatus("plan_early", "direct-wait", {
          status: "done",
          doneVia: "direct",
        });
        expect(doneDirect?.status).toBe("done");
      }),
    ),
);

it.effect("migrates v13 to v14 on an existing plan with pending decision", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-mig", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_mig14",
        rootThreadId: "root-mig",
        title: "Mig14",
        createdBy: "root-mig",
        nodes: [
          { nodeId: "prep", title: "Prep", kind: "review" },
          { nodeId: "after", title: "After", kind: "review" },
        ],
      });
      yield* store.plans.addDecision("plan_mig14", {
        nodeId: "decision-d1",
        title: "D1",
        question: "Proceed?",
        dependsOn: ["prep"],
        gates: ["after"],
        createdBy: "root-mig",
      });
    }).pipe(Effect.provide(layerFile(filename)));

    const db = new NodeSqlite.DatabaseSync(filename);
    try {
      for (const statement of [...V17_TO_V16_STATEMENTS, ...V14_TO_V13_STATEMENTS]) {
        db.exec(statement);
      }
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_decisions SET status = 'resolved', answer = 'y', resolved_by = 'owner', resolved_at = 'x' WHERE plan_id = 'plan_mig14' AND decision_id = 'D1'`,
        "T-D6",
      );
    } finally {
      db.close();
    }

    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      const resolved = yield* store.plans.resolveDecision("plan_mig14", "D1", {
        answer: "Proceed",
        optionId: null,
        deferredFindingIds: [],
        resolvedBy: "owner",
      });
      expect(resolved?.decision.status).toBe("resolved");
      const blocked = yield* Effect.flip(
        store.plans.transitionNodeStatus("plan_mig14", "after", {
          status: "done",
          doneVia: "direct",
        }),
      );
      expect(blocked._tag).toBe("OrchStoreError");
    }).pipe(Effect.provide(layerFile(filename)));
    const verifyDb = new NodeSqlite.DatabaseSync(filename);
    try {
      expectSqlFailure(verifyDb, doneSql("plan_mig14", "after", "direct"), "T-N15");
    } finally {
      verifyDb.close();
    }
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect(
  "bounds chained decision prerequisites to maxDependsOnPerNode so PlanView decodes at 64+ upstream deps",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-cap64", { enabled: true, source: "owner" }, null);
      const prereqIds = Array.from(
        { length: PLAN_LIMITS.maxDependsOnPerNode },
        (_, i) => `p-${String(i).padStart(2, "0")}`,
      );
      yield* store.plans.init({
        planId: "plan_cap64",
        rootThreadId: "root-cap64",
        title: "Chained 64 Prereqs",
        createdBy: "root-cap64",
        nodes: prereqIds.map((nodeId) => ({
          nodeId,
          title: nodeId,
          kind: "review" as const,
        })),
      });
      const d1 = yield* store.plans.addDecision("plan_cap64", {
        nodeId: "decision-d1",
        title: "D1",
        question: "First decision?",
        dependsOn: prereqIds,
        createdBy: "root-cap64",
      });
      const d2 = yield* store.plans.addDecision("plan_cap64", {
        nodeId: "decision-d2",
        title: "D2",
        question: "Second decision?",
        dependsOn: [d1.node.nodeId],
        createdBy: "root-cap64",
      });
      yield* store.plans.resolveDecision("plan_cap64", d1.decision.decisionId, {
        answer: "Approved",
        optionId: null,
        deferredFindingIds: [],
        resolvedBy: "owner",
      });

      const view = yield* store.plans.getPlanView("root-cap64");
      const decoded = yield* decodePlanView(view);
      const d2View = decoded.decisions.find((d) => d.decisionId === d2.decision.decisionId);
      expect(d2View?.prerequisites.length).toBe(PLAN_LIMITS.maxDependsOnPerNode);
      expect(d2View?.prerequisites.every((p) => p.status !== "done")).toBe(true);
      expect(decoded.counts.decisionsAwaitingPrerequisites).toBe(1);

      const holds = yield* store.plans.listPendingDecisionHolds("root-cap64");
      expect(holds.find((h) => h.decisionId === d2.decision.decisionId)?.prerequisitesPending).toBe(
        PLAN_LIMITS.maxDependsOnPerNode,
      );
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "persists 64 80-char interfaces per list and allows running -> blocked closing attempts on v15",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-v15", { enabled: true, source: "owner" }, null);
      const produces = Array.from({ length: 64 }, (_, i) => `P${String(i).padStart(79, "a")}`);
      const consumes = Array.from({ length: 64 }, (_, i) => `C${String(i).padStart(79, "b")}`);
      expect(JSON.stringify(produces).length).toBeGreaterThan(5000);
      expect(JSON.stringify(consumes).length).toBeGreaterThan(5000);

      yield* store.plans.init({
        planId: "plan_v15_iface",
        rootThreadId: "root-v15",
        title: "V15 Interfaces",
        createdBy: "root-v15",
        nodes: [
          { nodeId: "producer", title: "Producer", kind: "seam", produces },
          { nodeId: "consumer", title: "Consumer", kind: "lane", produces: [], consumes },
        ],
        edges: [{ nodeId: "consumer", dependsOn: "producer" }],
      });
      const storedProd = (yield* store.plans.getNode("plan_v15_iface", "producer"))!;
      const storedCons = (yield* store.plans.getNode("plan_v15_iface", "consumer"))!;
      expect(storedProd.produces).toEqual(produces);
      expect(storedCons.consumes).toEqual(consumes);

      yield* store.plans.claimNode("plan_v15_iface", "producer", claimInput("la_v15"));
      const beforeBlock = yield* store.plans.listAttempts("plan_v15_iface", "producer");
      expect(beforeBlock).toHaveLength(1);
      expect(beforeBlock[0]?.endedAt).toBeNull();

      const blocked = yield* store.plans.transitionNodeStatus("plan_v15_iface", "producer", {
        status: "blocked",
        notes: "needs review follow-up",
      });
      expect(blocked?.status).toBe("blocked");
      expect(blocked?.finishedAt).not.toBeNull();
      const afterBlock = yield* store.plans.listAttempts("plan_v15_iface", "producer");
      expect(afterBlock[0]?.endedAt).not.toBeNull();
    }).pipe(Effect.provide(layerMemory)),
);

it.effect("migrates a populated v14 file to v15 preserving FKs, triggers, and data", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-mig15", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_mig15",
        rootThreadId: "root-mig15",
        title: "Mig15",
        createdBy: "root-mig15",
        nodes: [
          { nodeId: "seam-1", title: "Seam", kind: "seam", ownedFiles: ["src/a.ts"] },
          { nodeId: "rev-1", title: "Review", kind: "review" },
        ],
        edges: [{ nodeId: "rev-1", dependsOn: "seam-1" }],
      });
      yield* store.plans.claimNode("plan_mig15", "seam-1", {
        launchAttemptId: "la_1",
        dispatchCommandId: "cmd-1",
        clientRequestAlias: null,
        claimRootHead: SHA_A,
        threadId: "t-seam",
        worktreePath: "/wt/seam",
        baseCommitSha: SHA_A,
        baseSource: "prepared",
      });
      const { stamp } = yield* store.plans.appendStamp("plan_mig15", "seam-1", {
        launchAttemptId: "la_1",
        worktreePath: "/wt/seam",
        baseCommitSha: SHA_A,
        verifiedHeadSha: SHA_B,
        diffHash: HASH_A,
        policyRevision: 1,
        changedCount: 1,
        statsJson: "{}",
        verifiedBy: "root-mig15",
      });
      yield* store.plans.attachStampToNode("plan_mig15", "seam-1", stamp.stampId, SHA_B, false);
      yield* store.plans.addFinding("plan_mig15", {
        source: "review",
        severity: "P1",
        summary: "open issue",
        nodeId: "rev-1",
        status: "assigned",
        createdBy: "root-mig15",
      });
      yield* store.plans.addDecision("plan_mig15", {
        nodeId: "decision-d1",
        title: "D1",
        question: "Proceed?",
        dependsOn: ["seam-1"],
        createdBy: "root-mig15",
      });
    }).pipe(Effect.provide(layerFile(filename)));

    const produces64 = Array.from({ length: 64 }, (_, i) => `I${String(i).padStart(79, "x")}`);
    const db = new NodeSqlite.DatabaseSync(filename);
    try {
      for (const statement of [...V17_TO_V16_STATEMENTS, ...V15_TO_V14_STATEMENTS]) {
        db.exec(statement);
      }
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET produces_json = '${JSON.stringify(produces64)}' WHERE plan_id = 'plan_mig15' AND node_id = 'seam-1'`,
        "CHECK constraint failed",
      );
      expectSqlFailure(
        db,
        `UPDATE fork_orch_plan_nodes SET status = 'blocked' WHERE plan_id = 'plan_mig15' AND node_id = 'seam-1'`,
        "T-N9",
      );
    } finally {
      db.close();
    }

    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      const updated = yield* store.plans.updateNode("plan_mig15", "rev-1", {
        produces: produces64,
        consumes: produces64,
      });
      expect(updated?.produces).toEqual(produces64);
      expect(updated?.consumes).toEqual(produces64);
      const blocked = yield* store.plans.transitionNodeStatus("plan_mig15", "seam-1", {
        status: "blocked",
        notes: "blocked after v15",
      });
      expect(blocked?.status).toBe("blocked");
      const snap = (yield* store.plans.getSnapshot("plan_mig15"))!;
      expect(snap.nodes).toHaveLength(3);
      expect(snap.edges).toHaveLength(2);
      expect(snap.stamps).toHaveLength(1);
      expect(snap.findings).toHaveLength(1);
      expect(snap.decisions).toHaveLength(1);
    }).pipe(Effect.provide(layerFile(filename)));

    const checkDb = new NodeSqlite.DatabaseSync(filename);
    try {
      expect(checkDb.prepare("PRAGMA foreign_key_check").all()).toEqual([]);
      expect(
        (checkDb.prepare("PRAGMA user_version").get() as { user_version: number }).user_version,
      ).toBe(KNOWN_VERSION);
    } finally {
      checkDb.close();
    }
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect(
  "round-trips decision context/supersedesDecisionId, enforces T-D1/FK/self-check, and separates structural spec from runtime notes",
  () =>
    withRawFile((_filename, store, db) =>
      Effect.gen(function* () {
        yield* store.putMode("root-v16", { enabled: true, source: "owner" }, null);
        yield* store.putMode("root-v16-other", { enabled: true, source: "owner" }, null);
        yield* store.plans.init({
          planId: "plan_v16",
          rootThreadId: "root-v16",
          title: "V16 Features",
          createdBy: "root-v16",
          nodes: [
            { nodeId: "a", title: "Node A", kind: "build", spec: "initial spec", notes: null },
            { nodeId: "b", title: "Node B", kind: "build", spec: "spec B" },
          ],
        });
        yield* store.plans.init({
          planId: "plan_v16_other",
          rootThreadId: "root-v16-other",
          title: "Other Plan",
          createdBy: "root-v16-other",
        });

        const d1 = yield* store.plans.addDecision("plan_v16", {
          nodeId: "decision-d1",
          title: "D1",
          question: "q".repeat(PLAN_LIMITS.maxDecisionQuestion),
          context: "c".repeat(PLAN_LIMITS.maxDecisionContext),
          createdBy: "root-v16",
        });
        expect(d1.decision.context).toBe("c".repeat(PLAN_LIMITS.maxDecisionContext));
        expect(d1.decision.supersedesDecisionId).toBeNull();

        const d2 = yield* store.plans.addDecision("plan_v16", {
          nodeId: "decision-d2",
          title: "D2",
          question: "Follow-up?",
          context: "Narrowing D1",
          supersedesDecisionId: d1.decision.decisionId,
          createdBy: "root-v16",
        });
        expect(d2.decision.context).toBe("Narrowing D1");
        expect(d2.decision.supersedesDecisionId).toBe(d1.decision.decisionId);

        const view = yield* store.plans.getPlanView("root-v16");
        const decoded = yield* decodePlanView(view);
        expect(
          decoded.decisions.find((d) => d.decisionId === d1.decision.decisionId),
        ).toMatchObject({
          context: "c".repeat(PLAN_LIMITS.maxDecisionContext),
          supersedesDecisionId: null,
        });
        expect(
          decoded.decisions.find((d) => d.decisionId === d2.decision.decisionId),
        ).toMatchObject({
          context: "Narrowing D1",
          supersedesDecisionId: d1.decision.decisionId,
        });
        const viewA = decoded.nodes.find((n) => n.nodeId === "a")!;
        expect("spec" in viewA).toBe(false);

        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_decisions SET context = 'mutated' WHERE plan_id = 'plan_v16' AND decision_id = 'D2'`,
          "T-D1",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_decisions SET supersedes_decision_id = NULL WHERE plan_id = 'plan_v16' AND decision_id = 'D2'`,
          "T-D1",
        );
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_decisions SET supersedes_decision_id = 'D2' WHERE plan_id = 'plan_v16' AND decision_id = 'D1'`,
          "T-D1",
        );

        db.exec(
          `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, sort_key, revision, created_at, updated_at)
            VALUES ('plan_v16', 'decision-self', 'Self', 'decision', 'pending', 9, 1, 'x', 'x')`,
        );
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_decisions (plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at, supersedes_decision_id)
            VALUES ('plan_v16', 'D9', 'decision-self', 'Self?', 'pending', 'root-v16', 1, 'x', 'x', 'D9')`,
          "CHECK constraint failed",
        );
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_decisions (plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at, supersedes_decision_id)
            VALUES ('plan_v16', 'D9', 'decision-self', 'Missing?', 'pending', 'root-v16', 1, 'x', 'x', 'D99')`,
          "FOREIGN KEY constraint failed",
        );
        db.exec(
          `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, sort_key, revision, created_at, updated_at)
            VALUES ('plan_v16_other', 'decision-cross', 'Cross', 'decision', 'pending', 0, 1, 'x', 'x')`,
        );
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_decisions (plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at, supersedes_decision_id)
            VALUES ('plan_v16_other', 'D1', 'decision-cross', 'Cross?', 'pending', 'root-v16-other', 1, 'x', 'x', 'D2')`,
          "FOREIGN KEY constraint failed",
        );

        // Notes updates are non-structural; spec updates bump structuralRevision.
        const beforeNotes = (yield* store.plans.get("plan_v16"))!;
        yield* store.plans.updateNode("plan_v16", "a", { notes: "runtime progress" });
        const afterNotes = (yield* store.plans.get("plan_v16"))!;
        expect(afterNotes.structuralRevision).toBe(beforeNotes.structuralRevision);
        expect(yield* store.plans.getNode("plan_v16", "a")).toMatchObject({
          spec: "initial spec",
          notes: "runtime progress",
        });

        yield* store.plans.updateNode("plan_v16", "a", { spec: "revised spec" });
        const afterSpec = (yield* store.plans.get("plan_v16"))!;
        expect(afterSpec.structuralRevision).toBe(beforeNotes.structuralRevision + 1);
        expect(yield* store.plans.getNode("plan_v16", "a")).toMatchObject({
          spec: "revised spec",
          notes: "runtime progress",
        });

        // Claim -> fail -> retry with notes does not bump structuralRevision and preserves spec.
        yield* store.plans.claimNode("plan_v16", "a", claimInput("la_v16_a"));
        yield* store.plans.transitionNodeStatus("plan_v16", "a", {
          status: "failed",
          notes: "attempt 1 crashed",
        });
        yield* store.plans.transitionNodeToPending("plan_v16", "a", {
          notes: "retrying with fix",
        });
        expect((yield* store.plans.get("plan_v16"))!.structuralRevision).toBe(
          afterSpec.structuralRevision,
        );
        expect(yield* store.plans.getNode("plan_v16", "a")).toMatchObject({
          spec: "revised spec",
          notes: "retrying with fix",
        });

        // T-N8 freezes spec on done nodes while keeping notes editable.
        yield* store.plans.transitionNodeStatus("plan_v16", "b", {
          status: "done",
          doneVia: "direct",
          notes: "done B",
        });
        expectSqlFailure(
          db,
          `UPDATE fork_orch_plan_nodes SET spec = 'altered' WHERE plan_id = 'plan_v16' AND node_id = 'b'`,
          "T-N8",
        );
        const doneWithNotes = yield* store.plans.updateNode("plan_v16", "b", {
          notes: "post-done note",
        });
        expect(doneWithNotes).toMatchObject({ spec: "spec B", notes: "post-done note" });
      }),
    ),
);

it.effect(
  "reopenDecision abandons matching pending batch outbox rows by exact decision ID token without touching D10",
  () =>
    Effect.gen(function* () {
      expect(parsePlanBatchDecisions("D1:2,D2:3")).toEqual([
        { decisionId: "D1", revision: 2 },
        { decisionId: "D2", revision: 3 },
      ]);
      expect(parsePlanBatchDecisions("D10:2")).toEqual([{ decisionId: "D10", revision: 2 }]);
      expect(parsePlanBatchDecisions(null)).toBeNull();
      expect(parsePlanBatchDecisions("")).toBeNull();
      expect(parsePlanBatchDecisions("D0:1")).toBeNull();
      expect(parsePlanBatchDecisions("D1:2,D1:3")).toBeNull();
      expect(parsePlanBatchDecisions("D1:99999999999999999999")).toBeNull();

      const store = yield* OrchStore;
      yield* store.putMode("root-batch-reopen", { enabled: true, source: "owner" }, null);
      yield* store.putMode("root-batch-other", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_batch_reopen",
        rootThreadId: "root-batch-reopen",
        title: "Batch Reopen Store Plan",
        createdBy: "root-batch-reopen",
      });
      yield* store.plans.init({
        planId: "plan_batch_reopen_other",
        rootThreadId: "root-batch-other",
        title: "Other Plan",
        createdBy: "root-batch-other",
      });

      const decisionIds: Array<string> = [];
      for (let i = 1; i <= 10; i += 1) {
        const added = yield* store.plans.addDecision("plan_batch_reopen", {
          nodeId: `dec-${i}`,
          title: `Decision ${i}`,
          question: `Question ${i}?`,
          createdBy: i <= 2 ? "lead-a" : "root-batch-reopen",
        });
        decisionIds.push(added.decision.decisionId);
      }
      expect(decisionIds[0]).toBe("D1");
      expect(decisionIds[1]).toBe("D2");
      expect(decisionIds[9]).toBe("D10");

      for (const decisionId of ["D1", "D2", "D10"] as const) {
        yield* store.plans.resolveDecision("plan_batch_reopen", decisionId, {
          answer: `answer-${decisionId}`,
          optionId: null,
          deferredFindingIds: [],
          resolvedBy: "session:owner",
        });
      }

      const singleRow = yield* store.enqueueOutbox({
        commandId: "command:umcode-orch:plan-decision:plan_batch_reopen:D1:2:root",
        messageId: "message:umcode-orch:plan-decision:plan_batch_reopen:D1:2:root",
        threadId: "root-batch-reopen",
        kind: "plan_decision",
        dedupeKey: "plan_decision:plan_batch_reopen:D1:2:root",
        subjectId: "plan_batch_reopen/D1",
        fromRevision: 2,
        text: "single D1",
        createdBy: "user",
      });
      const rootBatch12 = yield* store.enqueueOutbox({
        commandId: "command:umcode-orch:plan-decision-batch:plan_batch_reopen:20:root",
        messageId: "message:umcode-orch:plan-decision-batch:plan_batch_reopen:20:root",
        threadId: "root-batch-reopen",
        kind: "plan_decision",
        dedupeKey: "plan_decision_batch:plan_batch_reopen:20:root",
        subjectId: "plan_batch_reopen/batch:20",
        fromRevision: 20,
        title: "D1:2,D2:2",
        text: "batch D1 D2 for root",
        createdBy: "user",
      });
      const leadBatch12 = yield* store.enqueueOutbox({
        commandId: "command:umcode-orch:plan-decision-batch:plan_batch_reopen:20:creator:lead-a",
        messageId: "message:umcode-orch:plan-decision-batch:plan_batch_reopen:20:creator:lead-a",
        threadId: "lead-a",
        kind: "plan_decision",
        dedupeKey: "plan_decision_batch:plan_batch_reopen:20:creator:lead-a",
        subjectId: "plan_batch_reopen/batch:20",
        fromRevision: 20,
        title: "D1:2,D2:2",
        text: "batch D1 D2 for lead-a",
        createdBy: "user",
      });
      const rootBatch10 = yield* store.enqueueOutbox({
        commandId: "command:umcode-orch:plan-decision-batch:plan_batch_reopen:21:root",
        messageId: "message:umcode-orch:plan-decision-batch:plan_batch_reopen:21:root",
        threadId: "root-batch-reopen",
        kind: "plan_decision",
        dedupeKey: "plan_decision_batch:plan_batch_reopen:21:root",
        subjectId: "plan_batch_reopen/batch:21",
        fromRevision: 21,
        title: "D10:2",
        text: "batch D10 only",
        createdBy: "user",
      });
      const otherPlanBatch = yield* store.enqueueOutbox({
        commandId: "command:umcode-orch:plan-decision-batch:plan_batch_reopen_other:20:root",
        messageId: "message:umcode-orch:plan-decision-batch:plan_batch_reopen_other:20:root",
        threadId: "root-batch-other",
        kind: "plan_decision",
        dedupeKey: "plan_decision_batch:plan_batch_reopen_other:20:root",
        subjectId: "plan_batch_reopen_other/batch:20",
        fromRevision: 20,
        title: "D1:2",
        text: "other plan D1",
        createdBy: "user",
      });

      const reopened = (yield* store.plans.reopenDecision(
        "plan_batch_reopen",
        "D1",
        "decision reopened",
      ))!;
      expect(reopened.decision.status).toBe("pending");
      expect(reopened.abandonedOutbox).toBe(3);
      expect(
        reopened.abandonedBatchRows.toSorted((a, b) => a.threadId.localeCompare(b.threadId)),
      ).toEqual([
        { threadId: "lead-a", title: "D1:2,D2:2" },
        { threadId: "root-batch-reopen", title: "D1:2,D2:2" },
      ]);

      expect(yield* store.getOutbox(singleRow.commandId)).toMatchObject({
        state: "abandoned",
        lastError: "decision reopened",
      });
      expect(yield* store.getOutbox(rootBatch12.commandId)).toMatchObject({
        state: "abandoned",
        lastError: "decision reopened",
      });
      expect(yield* store.getOutbox(leadBatch12.commandId)).toMatchObject({
        state: "abandoned",
        lastError: "decision reopened",
      });
      expect(yield* store.getOutbox(rootBatch10.commandId)).toMatchObject({
        state: "pending",
      });
      expect(yield* store.getOutbox(otherPlanBatch.commandId)).toMatchObject({
        state: "pending",
      });
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "migrates a populated v18 file to v19 adding exclusive_resource, IX-resource, T-N18, and updated T-N8",
  () =>
    Effect.gen(function* () {
      const filename = yield* tempFile;
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* store.putMode("root-v19-act", { enabled: true, source: "owner" }, null);
        yield* store.putMode("root-v19-arch", { enabled: true, source: "owner" }, null);
        yield* store.plans.init({
          planId: "plan_v19_act",
          rootThreadId: "root-v19-act",
          title: "Active v18 Plan",
          createdBy: "root-v19-act",
          nodes: [
            { nodeId: "n-pend", title: "Pending", kind: "lane" },
            { nodeId: "n-done", title: "Done", kind: "build" },
          ],
        });
        yield* store.plans.transitionNodeStatus("plan_v19_act", "n-done", {
          status: "done",
          doneVia: "direct",
        });
        yield* store.plans.addDecision("plan_v19_act", {
          nodeId: "dec-1",
          title: "Decision 1",
          question: "Proceed?",
          createdBy: "root-v19-act",
        });
        yield* store.plans.init({
          planId: "plan_v19_arch",
          rootThreadId: "root-v19-arch",
          title: "Archived v18 Plan",
          createdBy: "root-v19-arch",
          nodes: [{ nodeId: "a-pend", title: "Archived Pending", kind: "build" }],
        });
        yield* store.plans.archive("plan_v19_arch", "owner_archive");
      }).pipe(Effect.provide(layerFile(filename)));

      const v18Db = new NodeSqlite.DatabaseSync(filename);
      try {
        v18Db.exec("PRAGMA foreign_keys = OFF;");
        for (const statement of V19_TO_V18_STATEMENTS) v18Db.exec(statement);
        v18Db.exec("PRAGMA foreign_keys = ON;");
        expect(
          (v18Db.prepare("PRAGMA user_version").get() as { user_version: number }).user_version,
        ).toBe(18);
        const cols = (
          v18Db.prepare("PRAGMA table_info(fork_orch_plan_nodes)").all() as Array<{ name: string }>
        ).map((col) => col.name);
        expect(cols).not.toContain("exclusive_resource");
      } finally {
        v18Db.close();
      }

      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        const pend = yield* store.plans.getNode("plan_v19_act", "n-pend");
        expect(pend?.exclusiveResource).toBeNull();
        const updated = yield* store.plans.updateNode("plan_v19_act", "n-pend", {
          exclusiveResource: "gpu-0",
        });
        expect(updated?.exclusiveResource).toBe("gpu-0");
        const view = yield* store.plans.getPlanView("root-v19-act");
        const decoded = yield* decodePlanView(view);
        expect(decoded.nodes.find((n) => n.nodeId === "n-pend")?.exclusiveResource).toBe("gpu-0");
        expect(decoded.nodes.find((n) => n.nodeId === "n-done")?.exclusiveResource).toBeNull();
      }).pipe(Effect.provide(layerFile(filename)));

      const postDb = new NodeSqlite.DatabaseSync(filename);
      try {
        postDb.exec("PRAGMA foreign_keys = ON; PRAGMA recursive_triggers = ON;");
        expect(
          (postDb.prepare("PRAGMA user_version").get() as { user_version: number }).user_version,
        ).toBe(KNOWN_VERSION);
        expect(postDb.prepare("PRAGMA foreign_key_check").all()).toEqual([]);
        expectSqlFailure(
          postDb,
          nodeSql("plan_v19_act", "n-done", "exclusive_resource = 'gpu-0'"),
          "T-N8",
        );
        expectSqlFailure(
          postDb,
          nodeSql("plan_v19_act", "dec-1", "exclusive_resource = 'gpu-0'"),
          "T-N18",
        );
        expectSqlFailure(
          postDb,
          nodeSql("plan_v19_arch", "a-pend", "exclusive_resource = 'gpu-0'"),
          "T-C1",
        );
      } finally {
        postDb.close();
      }
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect(
  "enforces exclusive_resource CHECK, per-plan running uniqueness, T-N18 on decisions, T-N8 on done nodes, and structural revision bumps",
  () =>
    withRawFile((_filename, store, db) =>
      Effect.gen(function* () {
        yield* store.putMode("root-res-a", { enabled: true, source: "owner" }, null);
        yield* store.putMode("root-res-b", { enabled: true, source: "owner" }, null);
        yield* store.plans.init({
          planId: "plan_res_a",
          rootThreadId: "root-res-a",
          title: "Resources A",
          createdBy: "root-res-a",
          nodes: [
            { nodeId: "n-seam", title: "Seam", kind: "seam", exclusiveResource: "gpu" },
            { nodeId: "n-lane", title: "Lane", kind: "lane", exclusiveResource: "gpu" },
            { nodeId: "n-build", title: "Build", kind: "build", exclusiveResource: "db" },
            {
              nodeId: "n-rev",
              title: "Review",
              kind: "review",
              reviewSlot: "rev-a",
              exclusiveResource: "gpu",
            },
          ],
        });
        yield* store.plans.init({
          planId: "plan_res_b",
          rootThreadId: "root-res-b",
          title: "Resources B",
          createdBy: "root-res-b",
          nodes: [{ nodeId: "b-lane", title: "Other GPU", kind: "lane", exclusiveResource: "gpu" }],
        });
        yield* store.plans.addDecision("plan_res_a", {
          nodeId: "dec-res",
          title: "Dec",
          question: "Ship?",
          createdBy: "root-res-a",
        });

        expect((yield* store.plans.getNode("plan_res_a", "n-seam"))?.exclusiveResource).toBe("gpu");
        expect((yield* store.plans.getNode("plan_res_a", "n-rev"))?.exclusiveResource).toBe("gpu");

        // CHECK rejects empty, uppercase, spaces, and >48 chars.
        expectSqlFailure(
          db,
          nodeSql("plan_res_a", "n-build", "exclusive_resource = ''"),
          "CHECK constraint",
        );
        expectSqlFailure(
          db,
          nodeSql("plan_res_a", "n-build", "exclusive_resource = 'GPU'"),
          "CHECK constraint",
        );
        expectSqlFailure(
          db,
          nodeSql("plan_res_a", "n-build", "exclusive_resource = 'gpu 1'"),
          "CHECK constraint",
        );
        expectSqlFailure(
          db,
          nodeSql("plan_res_a", "n-build", `exclusive_resource = '${"r".repeat(49)}'`),
          "CHECK constraint",
        );

        // T-N18 rejects exclusive_resource on decision nodes (insert and update).
        expectSqlFailure(
          db,
          `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, exclusive_resource, sort_key, revision, created_at, updated_at)
          VALUES ('plan_res_a', 'dec-bad', 'Bad', 'decision', 'pending', 'gpu', 9, 1, 'x', 'x')`,
          "T-N18",
        );
        expectSqlFailure(
          db,
          nodeSql("plan_res_a", "dec-res", "exclusive_resource = 'gpu'"),
          "T-N18",
        );
        const badDecAdd = yield* Effect.flip(
          store.plans.addNode("plan_res_a", {
            nodeId: "dec-bad-2",
            title: "Bad 2",
            kind: "decision",
            exclusiveResource: "gpu",
          }),
        );
        expect(badDecAdd._tag).toBe("OrchStoreError");
        const badDecUpd = yield* Effect.flip(
          store.plans.updateNode("plan_res_a", "dec-res", { exclusiveResource: "gpu" }),
        );
        expect(badDecUpd._tag).toBe("OrchStoreError");

        // Changing exclusiveResource via updateNode is structural.
        const beforePatch = (yield* store.plans.get("plan_res_a"))!;
        const patched = yield* store.plans.updateNode("plan_res_a", "n-build", {
          exclusiveResource: "cache:1",
        });
        expect(patched?.exclusiveResource).toBe("cache:1");
        const afterPatch = (yield* store.plans.get("plan_res_a"))!;
        expect(afterPatch.structuralRevision).toBe(beforePatch.structuralRevision + 1);
        const cleared = yield* store.plans.updateNode("plan_res_a", "n-build", {
          exclusiveResource: null,
        });
        expect(cleared?.exclusiveResource).toBeNull();
        expect((yield* store.plans.get("plan_res_a"))!.structuralRevision).toBe(
          afterPatch.structuralRevision + 1,
        );

        // Partial unique index enforces one running holder per plan, while another plan is independent.
        yield* store.plans.claimNode("plan_res_a", "n-seam", claimInput("la_res_1"));
        yield* store.plans.claimNode("plan_res_b", "b-lane", claimInput("la_res_b"));
        expectSqlFailure(
          db,
          rawRunning("plan_res_a", "n-lane", "la_res_2"),
          "UNIQUE constraint failed",
        );
        const raced = yield* Effect.flip(
          store.plans.claimNode("plan_res_a", "n-lane", claimInput("la_res_2")),
        );
        expect(raced._tag).toBe("OrchStoreError");

        // Completing the holder releases the resource for the next node; T-N8 freezes exclusive_resource on done.
        yield* store.plans.transitionNodeStatus("plan_res_a", "n-seam", {
          status: "done",
          doneVia: "report",
        });
        expectSqlFailure(db, nodeSql("plan_res_a", "n-seam", "exclusive_resource = NULL"), "T-N8");
        expectSqlFailure(
          db,
          nodeSql("plan_res_a", "n-seam", "exclusive_resource = 'other'"),
          "T-N8",
        );
        const doneNotes = yield* store.plans.updateNode("plan_res_a", "n-seam", {
          notes: "still editable",
        });
        expect(doneNotes?.exclusiveResource).toBe("gpu");

        const secondClaimed = yield* store.plans.claimNode(
          "plan_res_a",
          "n-lane",
          claimInput("la_res_3"),
        );
        expect(secondClaimed?.status).toBe("running");
      }),
    ),
);

it.effect(
  "applyShape executes ordered writes atomically with a single revision bump (structural vs non-structural) and prefixes trigger errors",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-shape", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_shape",
        rootThreadId: "root-shape",
        title: "Shape Plan",
        createdBy: "root-shape",
        nodes: [
          { nodeId: "keep", title: "Keep", kind: "lane", notes: "v0" },
          { nodeId: "gate", title: "Gate", kind: "build" },
          { nodeId: "drop", title: "Drop", kind: "lane" },
        ],
        edges: [{ nodeId: "gate", dependsOn: "drop" }],
      });
      yield* store.plans.addDecision("plan_shape", {
        nodeId: "dec-s",
        title: "Dec",
        question: "Go?",
        createdBy: "root-shape",
      });

      const approve = () =>
        Effect.gen(function* () {
          const plan = (yield* store.plans.get("plan_shape"))!;
          yield* store.plans.transitionReview("plan_shape", {
            from: ["unreviewed", "in_review", "approved", "owner_approved"],
            generation: plan.reviewGeneration,
            structuralRevision: plan.structuralRevision,
            to: "owner_approved",
            reason: null,
            note: null,
            reviewedAt: "now",
          });
        });

      // Empty writes are a no-op.
      const beforeEmpty = (yield* store.plans.get("plan_shape"))!;
      yield* store.plans.applyShape("plan_shape", { writes: [], structural: false });
      expect((yield* store.plans.get("plan_shape"))!.revision).toBe(beforeEmpty.revision);

      // Non-structural batch bumps plan.revision once, keeps structuralRevision & approval intact.
      yield* approve();
      const beforeNonStruct = (yield* store.plans.get("plan_shape"))!;
      const keepBefore = (yield* store.plans.getNode("plan_shape", "keep"))!;
      const gateBefore = (yield* store.plans.getNode("plan_shape", "gate"))!;
      yield* store.plans.applyShape("plan_shape", {
        structural: false,
        writes: [
          { kind: "patchNode", nodeId: "keep", patch: { notes: "note 1" }, opIndex: 0 },
          { kind: "patchNode", nodeId: "gate", patch: { notes: "note 2" }, opIndex: 1 },
        ],
      });
      const afterNonStruct = (yield* store.plans.get("plan_shape"))!;
      expect(afterNonStruct.revision).toBe(beforeNonStruct.revision + 1);
      expect(afterNonStruct.structuralRevision).toBe(beforeNonStruct.structuralRevision);
      expect(afterNonStruct.reviewState).toBe("owner_approved");
      expect(afterNonStruct.reviewGeneration).toBe(beforeNonStruct.reviewGeneration);
      expect(yield* store.plans.getNode("plan_shape", "keep")).toMatchObject({
        notes: "note 1",
        revision: keepBefore.revision + 1,
      });
      expect(yield* store.plans.getNode("plan_shape", "gate")).toMatchObject({
        notes: "note 2",
        revision: gateBefore.revision + 1,
      });

      // Structural batch of 4 writes bumps revision, structuralRevision, and reviewGeneration each by 1.
      const beforeStruct = afterNonStruct;
      const writes: ReadonlyArray<ShapeWrite> = [
        {
          kind: "insertNode",
          input: { nodeId: "p1", title: "P1", kind: "lane", exclusiveResource: "gpu" },
          deps: ["keep"],
          opIndex: 0,
          opPrefix: 'ops[0] add "p1"',
        },
        {
          kind: "insertNode",
          input: { nodeId: "p2", title: "P2", kind: "lane" },
          deps: ["p1"],
          opIndex: 1,
          opPrefix: 'ops[1] add "p2"',
        },
        {
          kind: "patchNode",
          nodeId: "gate",
          patch: { title: "Gate Updated", exclusiveResource: "gpu" },
          deps: ["p1", "p2"],
          opIndex: 2,
          opPrefix: 'ops[2] update "gate"',
        },
        {
          kind: "removeNode",
          nodeId: "drop",
          opIndex: 3,
          opPrefix: 'ops[3] remove "drop"',
        },
      ];
      yield* store.plans.applyShape("plan_shape", { writes, structural: true });
      const afterStruct = (yield* store.plans.get("plan_shape"))!;
      expect(afterStruct.revision).toBe(beforeStruct.revision + 1);
      expect(afterStruct.structuralRevision).toBe(beforeStruct.structuralRevision + 1);
      expect(afterStruct.reviewState).toBe("unreviewed");
      expect(afterStruct.reviewGeneration).toBe(beforeStruct.reviewGeneration + 1);
      expect(afterStruct.reviewReason).toBe("changed");
      const snapAfter = (yield* store.plans.getSnapshot("plan_shape"))!;
      expect(snapAfter.nodes.map((n) => n.nodeId)).toEqual(["keep", "gate", "dec-s", "p1", "p2"]);
      expect(snapAfter.nodes.find((n) => n.nodeId === "gate")).toMatchObject({
        title: "Gate Updated",
        exclusiveResource: "gpu",
        revision: gateBefore.revision + 2,
      });
      expect(snapAfter.edges).toEqual([
        { planId: "plan_shape", nodeId: "gate", dependsOn: "p1" },
        { planId: "plan_shape", nodeId: "gate", dependsOn: "p2" },
        { planId: "plan_shape", nodeId: "p1", dependsOn: "keep" },
        { planId: "plan_shape", nodeId: "p2", dependsOn: "p1" },
      ]);

      // Trigger abort at op 2 rolls back ops 0 and 1 and prefixes error message with opPrefix while preserving cause.
      const beforeAbortSnap = (yield* store.plans.getSnapshot("plan_shape"))!;
      const aborted = yield* Effect.flip(
        store.plans.applyShape("plan_shape", {
          structural: true,
          writes: [
            {
              kind: "insertNode",
              input: { nodeId: "ephemeral", title: "Temp", kind: "lane" },
              deps: ["p2"],
              opIndex: 0,
              opPrefix: 'ops[0] add "ephemeral"',
            },
            {
              kind: "patchNode",
              nodeId: "keep",
              patch: { title: "Should Roll Back" },
              opIndex: 1,
              opPrefix: 'ops[1] update "keep"',
            },
            {
              kind: "patchNode",
              nodeId: "dec-s",
              patch: { exclusiveResource: "gpu" },
              opIndex: 2,
              opPrefix: 'ops[2] update "dec-s"',
            },
          ],
        }),
      );
      expect(aborted).toBeInstanceOf(OrchStoreError);
      expect(aborted.message).toMatch(/^ops\[2\] update "dec-s": /);
      expect(aborted.cause).toBeInstanceOf(SqlError);
      expect(String((aborted.cause as SqlError).reason.cause)).toContain("T-N18");
      const afterAbortSnap = (yield* store.plans.getSnapshot("plan_shape"))!;
      expect(afterAbortSnap).toEqual(beforeAbortSnap);
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "shares one exclusive-resource namespace between ad-hoc reservations and plan nodes per tree",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const reserveInput = (key: string, rootThreadId: string, exclusiveResource: string) => ({
        id: `res-${key}`,
        rootThreadId,
        parentThreadId: rootThreadId,
        kind: "local_delegate" as const,
        requestKey: key,
        requestNamespace: "ns",
        clientRequestId: key,
        exclusiveResource,
      });
      yield* store.putMode("root-ns", { enabled: true, source: "owner" }, null);
      yield* store.putMode("root-ns-other", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_ns",
        rootThreadId: "root-ns",
        title: "Shared namespace",
        createdBy: "root-ns",
        nodes: [
          { nodeId: "cargo", title: "Cargo", kind: "build", exclusiveResource: "cargo-build" },
          { nodeId: "gpu", title: "GPU", kind: "build", exclusiveResource: "gpu-0" },
          { nodeId: "cargo-2", title: "Cargo 2", kind: "build", exclusiveResource: "cargo-build" },
        ],
      });

      yield* store.reserve(reserveInput("adhoc", "root-ns", "cargo-build"), null);
      yield* store.reserve(reserveInput("other-tree", "root-ns-other", "gpu-0"), null);
      expect(yield* store.plans.claimNode("plan_ns", "cargo", claimInput("la_ns_1"))).toBeNull();
      expect((yield* store.plans.getNode("plan_ns", "cargo"))?.status).toBe("pending");
      expect(
        (yield* store.plans.claimNode(
          "plan_ns",
          "gpu",
          claimInput("la_ns_gpu", { threadId: "t-gpu" }),
        ))?.status,
      ).toBe("running");

      yield* store.releaseReservation("res-adhoc", "terminal");
      expect(
        (yield* store.plans.claimNode(
          "plan_ns",
          "cargo",
          claimInput("la_ns_2", { threadId: "t-cargo" }),
        ))?.status,
      ).toBe("running");

      expect(yield* store.reserve(reserveInput("blocked", "root-ns", "cargo-build"), null)).toEqual(
        {
          resourceHeld: { kind: "node", nodeId: "cargo", threadId: "t-cargo" },
        },
      );
      expect(
        yield* store.reserve(
          reserveInput("other-tree-cargo", "root-ns-other", "cargo-build"),
          null,
        ),
      ).toMatchObject({ created: true });
      expect(yield* store.reserve(reserveInput("db", "root-ns", "db.main"), null)).toMatchObject({
        created: true,
      });

      yield* store.plans.transitionNodeStatus("plan_ns", "cargo", {
        status: "done",
        doneVia: "report",
      });
      expect(
        yield* store.reserve(reserveInput("blocked", "root-ns", "cargo-build"), null),
      ).toMatchObject({ created: true, row: { exclusiveResource: "cargo-build" } });
      yield* store.releaseReservation("res-blocked", "terminal");

      yield* store.plans.claimNode(
        "plan_ns",
        "cargo-2",
        claimInput("la_ns_3", { threadId: "t-2" }),
      );
      expect(
        yield* store.reserve(reserveInput("after-fail", "root-ns", "cargo-build"), null),
      ).toEqual({
        resourceHeld: { kind: "node", nodeId: "cargo-2", threadId: "t-2" },
      });
      yield* store.plans.transitionNodeStatus("plan_ns", "cargo-2", { status: "failed" });
      expect(
        yield* store.reserve(reserveInput("after-fail", "root-ns", "cargo-build"), null),
      ).toMatchObject({ created: true });
      yield* store.releaseReservation("res-after-fail", "terminal");

      yield* store.plans.claimNode(
        "plan_ns",
        "cargo-2",
        claimInput("la_ns_4", { threadId: "t-2", allowFromFailed: true }),
      );
      expect(
        yield* store.reserve(reserveInput("after-reset", "root-ns", "cargo-build"), null),
      ).toEqual({
        resourceHeld: { kind: "node", nodeId: "cargo-2", threadId: "t-2" },
      });
      yield* store.plans.transitionNodeToPending("plan_ns", "cargo-2");
      expect(
        yield* store.reserve(reserveInput("after-reset", "root-ns", "cargo-build"), null),
      ).toMatchObject({ created: true });
    }).pipe(Effect.provide(layerMemory)),
);
const markDone = (store: OrchStore["Service"], planId: string, nodeId: string) =>
  store.plans.transitionNodeStatus(planId, nodeId, {
    status: "done",
    doneVia: "direct",
    expectedStatus: "pending",
  });

const approvePlan = (store: OrchStore["Service"], planId: string) =>
  Effect.gen(function* () {
    const plan = (yield* store.plans.get(planId))!;
    return (yield* store.plans.transitionReview(planId, {
      from: ["unreviewed", "in_review", "approved", "owner_approved"],
      generation: plan.reviewGeneration,
      structuralRevision: plan.structuralRevision,
      to: "owner_approved",
      reason: null,
      note: null,
      reviewedAt: "now",
      nodeFlags: "clear",
    }))!;
  });

const reviewPendingOf = (store: OrchStore["Service"], planId: string) =>
  Effect.gen(function* () {
    const nodes = yield* store.plans.listNodes(planId);
    return Object.fromEntries(
      nodes.flatMap((node) =>
        node.compactedInto === null ? [[node.nodeId, node.reviewPending]] : [],
      ),
    );
  });

it.effect(
  "compactDone folds done nodes into one done milestone without touching review, running nodes or findings",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-c", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_c",
        rootThreadId: "root-c",
        title: "Compact",
        createdBy: "root-c",
        nodes: [
          { nodeId: "a", title: "A", kind: "lane", produces: ["IfaceA"] },
          { nodeId: "b", title: "B", kind: "lane", produces: ["IfaceB", "IfaceA"] },
          { nodeId: "c", title: "C", kind: "lane" },
          { nodeId: "d", title: "D", kind: "lane", consumes: ["IfaceA"] },
          { nodeId: "e", title: "E", kind: "lane" },
        ],
        edges: [
          { nodeId: "d", dependsOn: "a" },
          { nodeId: "d", dependsOn: "b" },
          { nodeId: "e", dependsOn: "c" },
        ],
      });
      for (const id of ["a", "b", "c"]) yield* markDone(store, "plan_c", id);
      yield* store.plans.claimNode("plan_c", "e", claimInput("la_e"));
      const finding = yield* store.plans.addFinding("plan_c", {
        source: "review",
        severity: "P1",
        summary: "Open plan-level issue",
        nodeId: null,
        createdBy: "root-c",
      });
      const approved = yield* approvePlan(store, "plan_c");
      expect(isPlanApproved(approved)).toBe(true);

      const invalid = yield* store.plans.compactDone("plan_c", { nodeIds: ["a", "zzz", "e", "d"] });
      expect(invalid).toEqual({
        milestone: null,
        compactedIds: [],
        compactedCount: 0,
        planRevision: approved.revision,
        invalidIds: ["d", "e", "zzz"],
      });
      expect((yield* store.plans.get("plan_c"))!.revision).toBe(approved.revision);
      expect(yield* store.plans.getNode("plan_c", "compacted")).toBeNull();

      const first = yield* store.plans.compactDone("plan_c", { nodeIds: ["a"] });
      expect(first).toMatchObject({
        milestone: { nodeId: "compacted", kind: "milestone", status: "done", doneVia: "direct" },
        compactedIds: ["a"],
        compactedCount: 1,
        planRevision: approved.revision + 1,
      });
      expect(first.invalidIds).toBeUndefined();

      const second = yield* store.plans.compactDone("plan_c", {});
      expect(second.milestone?.nodeId).toBe("compacted");
      expect(second.compactedIds).toEqual(["b", "c"]);
      expect(second.compactedCount).toBe(3);
      expect(second.milestone?.notes).toMatch(/^3 done nodes compacted; latest: /);

      const afterCompact = (yield* store.plans.get("plan_c"))!;
      expect(afterCompact.revision).toBe(approved.revision + 2);
      expect(afterCompact.structuralRevision).toBe(approved.structuralRevision);
      expect(afterCompact.reviewState).toBe("owner_approved");
      expect(afterCompact.reviewRevision).toBe(approved.reviewRevision);
      expect(afterCompact.reviewGeneration).toBe(approved.reviewGeneration);
      expect(isPlanApproved(afterCompact)).toBe(true);

      const noop = yield* store.plans.compactDone("plan_c", {});
      expect(noop).toMatchObject({ compactedIds: [], compactedCount: 3 });
      expect(noop.planRevision).toBe(afterCompact.revision);
      expect((yield* store.plans.get("plan_c"))!.revision).toBe(afterCompact.revision);

      const again = yield* store.plans.compactDone("plan_c", { nodeIds: ["a", "compacted"] });
      expect(again.invalidIds).toEqual(["a", "compacted"]);
      const noted = yield* store.plans.compactDone("plan_c", { nodeIds: [], note: "  unused  " });
      expect(noted.compactedIds).toEqual([]);

      expect(yield* store.plans.getNode("plan_c", "e")).toMatchObject({ status: "running" });
      expect(yield* store.plans.getFinding("plan_c", finding.findingId)).toMatchObject({
        status: "open",
        revision: finding.revision,
      });
      expect(yield* store.plans.getNode("plan_c", "b")).toMatchObject({
        status: "done",
        compactedInto: "compacted",
      });

      const snap = (yield* store.plans.getSnapshot("plan_c"))!;
      expect(snap.nodes.map((n) => n.nodeId)).toEqual(["compacted", "d", "e"]);
      expect(snap.edges).toEqual([
        { planId: "plan_c", nodeId: "d", dependsOn: "compacted" },
        { planId: "plan_c", nodeId: "e", dependsOn: "compacted" },
      ]);
      expect(snap.compactedCount).toBe(3);
      expect(snap.landedInterfaces).toEqual(["IfaceA"]);
      expect(snap.landedProducers).toEqual(new Map([["IfaceA", ["a", "b"]]]));
      expect(snap.findings.map((f) => f.findingId)).toEqual([finding.findingId]);

      expect(yield* store.plans.listCompactedAliases("plan_c")).toEqual(
        new Map([
          ["a", "compacted"],
          ["b", "compacted"],
          ["c", "compacted"],
        ]),
      );
      expect(yield* store.plans.listCompactedProducers("plan_c", ["IfaceB", "Nope"])).toEqual([
        { nodeId: "b", title: "B", produces: ["IfaceB", "IfaceA"], notes: null },
      ]);
      expect(yield* store.plans.listCompactedProducers("plan_c", ["IfaceA"])).toEqual([
        { nodeId: "a", title: "A", produces: ["IfaceA"], notes: null },
        { nodeId: "b", title: "B", produces: ["IfaceB", "IfaceA"], notes: null },
      ]);
      expect(yield* store.plans.listCompactedProducers("plan_c", [])).toEqual([]);

      const view = yield* decodePlanView(buildPlanView(snap));
      expect(view.counts).toMatchObject({
        done: 3,
        running: 1,
        pending: 1,
        compacted: 3,
        pendingReview: 0,
        complete: false,
      });
      expect(view.nodes.find((n) => n.nodeId === "compacted")).toMatchObject({
        kind: "milestone",
        compactedCount: 3,
      });
      expect(view.nodes.find((n) => n.nodeId === "d")?.compactedCount).toBeUndefined();
      expect(view.gate.errors).toEqual([]);
      expect(view.counts.ready).toBe(1);

      const reopen = yield* Effect.flip(store.plans.transitionNodeToPending("plan_c", "a"));
      expect(reopen).toBeInstanceOf(OrchStoreError);
    }).pipe(Effect.provide(layerMemory)),
);

it.effect("compactDone picks the first free milestone id and caps a caller note", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.putMode("root-m", { enabled: true, source: "owner" }, null);
    yield* store.plans.init({
      planId: "plan_m",
      rootThreadId: "root-m",
      title: "Milestone ids",
      createdBy: "root-m",
      nodes: [
        { nodeId: "compacted", title: "Taken", kind: "lane" },
        { nodeId: "compacted-2", title: "Taken 2", kind: "lane" },
        { nodeId: "x", title: "X", kind: "lane" },
      ],
      edges: [],
    });
    yield* markDone(store, "plan_m", "compacted");
    const result = yield* store.plans.compactDone("plan_m", {
      note: `  ${"n".repeat(1200)}  `,
      at: "2026-02-02T00:00:00.000Z",
    });
    expect(result.milestone).toMatchObject({
      nodeId: "compacted-3",
      title: "Compacted milestone",
      updatedAt: "2026-02-02T00:00:00.000Z",
      reviewPending: false,
    });
    expect(result.milestone?.notes).toBe("n".repeat(PLAN_LIMITS.maxNodeNotesStored));
    expect(result.milestone!.sortKey).toBeLessThan(0);
    expect(result.compactedIds).toEqual(["compacted"]);
    const view = buildPlanView((yield* store.plans.getSnapshot("plan_m"))!);
    expect(view.nodes.map((n) => n.nodeId)).toEqual(["compacted-3", "compacted-2", "x"]);
    expect(view.counts).toMatchObject({ done: 1, compacted: 1, pendingReview: 2 });
  }).pipe(Effect.provide(layerMemory)),
);

it.effect("T-N19 only lets compacted_into point at a done milestone", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root-t19", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_t19",
        rootThreadId: "root-t19",
        title: "T-N19",
        createdBy: "root-t19",
        nodes: [{ nodeId: "a", title: "A", kind: "lane" }],
        edges: [],
      });
      yield* markDone(store, "plan_t19", "a");
      db.exec(`INSERT INTO fork_orch_plan_nodes (
        plan_id, node_id, title, kind, status, sort_key, revision, created_at, updated_at
      ) VALUES ('plan_t19', 'ms', 'Milestone', 'milestone', 'pending', 9, 1, 'x', 'x')`);
      expectSqlFailure(db, nodeSql("plan_t19", "a", "compacted_into = 'ms'"), "T-N19");
      db.exec(doneSql("plan_t19", "ms", "direct"));
      db.exec(nodeSql("plan_t19", "a", "compacted_into = 'ms'"));
      expectSqlFailure(db, nodeSql("plan_t19", "a", "compacted_into = NULL"), "T-N19");
    }),
  ),
);

it.effect(
  "snapshot keeps every open finding ahead of the newest closed ones and listFindings pages all of them",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-f", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_f",
        rootThreadId: "root-f",
        title: "Findings",
        createdBy: "root-f",
        nodes: [
          { nodeId: "x", title: "X", kind: "lane" },
          { nodeId: "y", title: "Y", kind: "lane" },
        ],
        edges: [],
      });
      const add = (nodeId: string | null, severity: "P0" | "P1" | "P2" | "info" = "P2") =>
        store.plans.addFinding("plan_f", {
          source: "review",
          severity,
          summary: "Issue",
          nodeId,
          createdBy: "root-f",
        });
      const close = (findingId: string) =>
        store.plans.updateFinding("plan_f", findingId, {
          status: "verified_closed",
          note: "fixed",
          closedBy: "root-f",
        });
      const open = yield* add(null, "P0");
      const assigned = yield* add("y", "P1");
      const onX = yield* add("x");
      yield* close(onX.findingId);
      for (let i = 0; i < 125; i++) yield* close((yield* add(null)).findingId);
      yield* markDone(store, "plan_f", "x");
      yield* store.plans.compactDone("plan_f", {});

      const snap = (yield* store.plans.getSnapshot("plan_f"))!;
      const ids = snap.findings.map((f) => f.findingId);
      expect(ids).toHaveLength(PLAN_LIMITS.maxFindings);
      expect(ids.slice(0, 2)).toEqual([open.findingId, assigned.findingId]);
      expect(ids).not.toContain(onX.findingId);
      expect(ids).toContain("F128");
      expect(ids).not.toContain("F10");
      yield* decodePlanView(buildPlanView(snap));

      const firstPage = yield* store.plans.listFindings("plan_f", { limit: 1 });
      expect(firstPage.findings.map((f) => f.findingId)).toEqual([open.findingId]);
      expect(firstPage.hasMore).toBe(true);
      expect(firstPage.counts).toEqual({
        total: 128,
        open: 1,
        assigned: 1,
        resolved: 126,
        deferred: 0,
      });
      const secondPage = yield* store.plans.listFindings("plan_f", { limit: 1, afterNumber: 1 });
      expect(secondPage.findings.map((f) => f.findingId)).toEqual([assigned.findingId]);
      expect(secondPage.hasMore).toBe(false);
      const compactedNode = yield* store.plans.listFindings("plan_f", {
        statuses: ["verified_closed"],
        nodeId: "x",
        limit: 10,
      });
      expect(compactedNode.findings.map((f) => f.findingId)).toEqual([onX.findingId]);
      const p0 = yield* store.plans.listFindings("plan_f", {
        statuses: ["open", "assigned", "verified_closed"],
        severity: "P0",
        limit: 10,
      });
      expect(p0.findings.map((f) => f.findingId)).toEqual([open.findingId]);
      const closedPage = yield* store.plans.listFindings("plan_f", {
        statuses: ["verified_closed"],
        afterNumber: 120,
        limit: 5,
      });
      expect(closedPage.findings.map((f) => f.findingId)).toEqual([
        "F121",
        "F122",
        "F123",
        "F124",
        "F125",
      ]);
      expect(closedPage.hasMore).toBe(true);
      expect(yield* store.plans.listFindings("plan_f")).toHaveLength(128);
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "new plans start their non-done work nodes pending review and setTitle bumps revision",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-i", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_i",
        rootThreadId: "root-i",
        title: "Init",
        createdBy: "root-i",
        nodes: [
          { nodeId: "lane", title: "Lane", kind: "lane" },
          { nodeId: "fix", title: "Fix", kind: "hotfix" },
          { nodeId: "rv", title: "Review", kind: "review" },
          { nodeId: "old", title: "Old", kind: "lane", done: true },
        ],
        edges: [],
      });
      expect(yield* reviewPendingOf(store, "plan_i")).toEqual({
        lane: true,
        fix: false,
        rv: false,
        old: false,
      });
      const view = buildPlanView((yield* store.plans.getSnapshot("plan_i"))!);
      expect(view.nodes.find((n) => n.nodeId === "lane")?.reviewPending).toBe(true);
      expect(view.nodes.find((n) => n.nodeId === "fix")?.reviewPending).toBeUndefined();
      expect(view.counts).toMatchObject({ pendingReview: 1, compacted: 0, done: 0 });

      const before = (yield* store.plans.get("plan_i"))!;
      const renamed = yield* store.plans.setTitle("plan_i", "Renamed", "2026-03-03T00:00:00.000Z");
      expect(renamed).toMatchObject({
        title: "Renamed",
        revision: before.revision + 1,
        structuralRevision: before.structuralRevision,
        updatedAt: "2026-03-03T00:00:00.000Z",
      });
      yield* store.plans.archive("plan_i", "owner_archive");
      expect(yield* store.plans.setTitle("plan_i", "Late")).toBeNull();
    }).pipe(Effect.provide(layerMemory)),
);

it.effect("transitionReview clears or re-marks live node review flags only when asked", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.putMode("root-r", { enabled: true, source: "owner" }, null);
    yield* store.plans.init({
      planId: "plan_rf",
      rootThreadId: "root-r",
      title: "Flags",
      createdBy: "root-r",
      nodes: [
        { nodeId: "p", title: "P", kind: "lane" },
        { nodeId: "q", title: "Q", kind: "build" },
        { nodeId: "rv", title: "Review", kind: "review" },
        { nodeId: "fin", title: "Fin", kind: "lane" },
      ],
      edges: [],
    });
    yield* markDone(store, "plan_rf", "fin");
    yield* approvePlan(store, "plan_rf");
    expect(yield* reviewPendingOf(store, "plan_rf")).toEqual({
      p: false,
      q: false,
      rv: false,
      fin: false,
    });

    const transition = (to: "unreviewed" | "in_review", nodeFlags?: "markActive") =>
      Effect.gen(function* () {
        const plan = (yield* store.plans.get("plan_rf"))!;
        return yield* store.plans.transitionReview("plan_rf", {
          from: [plan.reviewState],
          generation: plan.reviewGeneration,
          structuralRevision: plan.structuralRevision,
          to,
          ...(to === "in_review" ? { reviewerThreadId: "reviewer" } : {}),
          ...(nodeFlags === undefined ? {} : { nodeFlags }),
        });
      });
    yield* transition("in_review");
    expect(Object.values(yield* reviewPendingOf(store, "plan_rf"))).not.toContain(true);
    yield* transition("unreviewed", "markActive");
    expect(yield* reviewPendingOf(store, "plan_rf")).toEqual({
      p: true,
      q: true,
      rv: false,
      fin: false,
    });
    const stale = yield* store.plans.transitionReview("plan_rf", {
      from: ["unreviewed"],
      generation: -1,
      structuralRevision: 0,
      to: "owner_approved",
      nodeFlags: "clear",
    });
    expect(stale).toBeNull();
    expect((yield* reviewPendingOf(store, "plan_rf")).p).toBe(true);
    yield* approvePlan(store, "plan_rf");
    expect(Object.values(yield* reviewPendingOf(store, "plan_rf"))).not.toContain(true);
  }).pipe(Effect.provide(layerMemory)),
);

it.effect("applyShape reviews only the delta and diffs dependencies through compacted nodes", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.putMode("root-d", { enabled: true, source: "owner" }, null);
    yield* store.plans.init({
      planId: "plan_d",
      rootThreadId: "root-d",
      title: "Delta",
      createdBy: "root-d",
      nodes: [
        { nodeId: "a", title: "A", kind: "lane" },
        { nodeId: "b", title: "B", kind: "lane" },
        { nodeId: "p", title: "P", kind: "lane" },
        { nodeId: "q", title: "Q", kind: "lane" },
        { nodeId: "t", title: "T", kind: "lane" },
      ],
      edges: [
        { nodeId: "t", dependsOn: "a" },
        { nodeId: "t", dependsOn: "b" },
      ],
    });
    yield* markDone(store, "plan_d", "a");
    yield* markDone(store, "plan_d", "b");
    yield* store.plans.compactDone("plan_d", {});
    const approved = yield* approvePlan(store, "plan_d");

    yield* store.plans.applyShape("plan_d", {
      structural: true,
      reviewDelta: new Set(),
      writes: [
        { kind: "patchNode", nodeId: "p", patch: { notes: "n" }, deps: ["q"], opIndex: 0 },
        { kind: "patchNode", nodeId: "t", patch: {}, deps: ["compacted"], opIndex: 1 },
      ],
    });
    const afterEmpty = (yield* store.plans.get("plan_d"))!;
    expect(afterEmpty.revision).toBe(approved.revision + 1);
    expect(afterEmpty.structuralRevision).toBe(approved.structuralRevision);
    expect(afterEmpty.reviewState).toBe("owner_approved");
    expect(isPlanApproved(afterEmpty)).toBe(true);
    expect((yield* store.plans.listEdges("plan_d")).filter((e) => e.nodeId === "t")).toMatchObject([
      { dependsOn: "a" },
      { dependsOn: "b" },
    ]);
    expect(Object.values(yield* reviewPendingOf(store, "plan_d"))).not.toContain(true);

    yield* store.plans.applyShape("plan_d", {
      structural: true,
      reviewDelta: new Set(),
      writes: [{ kind: "patchNode", nodeId: "t", patch: {}, deps: [], opIndex: 0 }],
    });
    expect((yield* store.plans.listEdges("plan_d")).filter((e) => e.nodeId === "t")).toEqual([]);
    yield* store.plans.applyShape("plan_d", {
      structural: true,
      reviewDelta: new Set(),
      writes: [{ kind: "patchNode", nodeId: "t", patch: {}, deps: ["compacted"], opIndex: 0 }],
    });
    expect((yield* store.plans.getSnapshot("plan_d"))!.edges).toContainEqual({
      planId: "plan_d",
      nodeId: "t",
      dependsOn: "compacted",
    });

    const beforeDelta = (yield* store.plans.get("plan_d"))!;
    yield* store.plans.applyShape("plan_d", {
      structural: true,
      reviewDelta: new Set(["q", "s", "h"]),
      writes: [
        { kind: "patchNode", nodeId: "q", patch: { title: "Q2" }, opIndex: 0 },
        {
          kind: "insertNode",
          input: { nodeId: "s", title: "S", kind: "lane" },
          deps: ["q"],
          opIndex: 1,
        },
        {
          kind: "insertNode",
          input: { nodeId: "h", title: "H", kind: "hotfix" },
          deps: [],
          opIndex: 2,
        },
      ],
    });
    const afterDelta = (yield* store.plans.get("plan_d"))!;
    expect(afterDelta.structuralRevision).toBe(beforeDelta.structuralRevision + 1);
    expect(afterDelta.reviewState).toBe("unreviewed");
    expect(afterDelta.reviewReason).toBe("changed");
    expect(yield* reviewPendingOf(store, "plan_d")).toMatchObject({
      compacted: false,
      p: false,
      q: true,
      s: true,
      h: false,
      t: false,
    });

    yield* approvePlan(store, "plan_d");
    yield* store.plans.applyShape("plan_d", {
      structural: true,
      writes: [
        { kind: "patchNode", nodeId: "p", patch: { title: "P2" }, opIndex: 0 },
        { kind: "patchNode", nodeId: "t", patch: { notes: "only notes" }, opIndex: 1 },
      ],
    });
    expect(yield* reviewPendingOf(store, "plan_d")).toMatchObject({ p: true, t: false });
    expect((yield* store.plans.get("plan_d"))!.reviewState).toBe("unreviewed");
  }).pipe(Effect.provide(layerMemory)),
);

const isSqlErrorValue = Schema.is(SqlError);

const sqlCauseText = (error: OrchStoreError) =>
  String(isSqlErrorValue(error.cause) ? error.cause.reason.cause : error.cause);

it.effect("T-N21 refuses to reopen a completed milestone through the store", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root-t21", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_t21",
        rootThreadId: "root-t21",
        title: "T-N21",
        createdBy: "root-t21",
        nodes: [{ nodeId: "a", title: "A", kind: "lane" }],
        edges: [],
      });
      yield* markDone(store, "plan_t21", "a");
      yield* store.plans.compactDone("plan_t21", {});
      const reset = yield* Effect.flip(
        store.plans.transitionNodeToPending("plan_t21", "compacted"),
      );
      expect(sqlCauseText(reset)).toContain("T-N21");
      const failed = yield* Effect.flip(
        store.plans.transitionNodeStatus("plan_t21", "compacted", { status: "failed" }),
      );
      expect(sqlCauseText(failed)).toContain("T-N21");
      expectSqlFailure(db, nodeSql("plan_t21", "compacted", "status = 'blocked'"), "T-N21");
      expect(yield* store.plans.getNode("plan_t21", "compacted")).toMatchObject({
        status: "done",
      });
    }),
  ),
);

it.effect("reopening a done work node flags it for review in the same write", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.putMode("root-ro", { enabled: true, source: "owner" }, null);
    yield* store.plans.init({
      planId: "plan_ro",
      rootThreadId: "root-ro",
      title: "Reopen",
      createdBy: "root-ro",
      nodes: [
        { nodeId: "w", title: "W", kind: "lane" },
        { nodeId: "f", title: "F", kind: "build" },
        { nodeId: "h", title: "H", kind: "hotfix" },
        { nodeId: "r", title: "R", kind: "lane" },
      ],
      edges: [],
    });
    yield* approvePlan(store, "plan_ro");
    for (const id of ["w", "f", "h"]) yield* markDone(store, "plan_ro", id);
    yield* store.plans.claimNode("plan_ro", "r", claimInput("la_r"));
    expect(Object.values(yield* reviewPendingOf(store, "plan_ro"))).not.toContain(true);

    const reset = yield* store.plans.transitionNodeToPending("plan_ro", "w");
    expect(reset).toMatchObject({ status: "pending", reviewPending: true });
    const failed = yield* store.plans.transitionNodeStatus("plan_ro", "f", {
      status: "failed",
      expectedStatus: "done",
    });
    expect(failed).toMatchObject({ status: "failed", reviewPending: true });
    yield* store.plans.transitionNodeToPending("plan_ro", "h");
    yield* store.plans.transitionNodeStatus("plan_ro", "r", {
      status: "failed",
      expectedStatus: "running",
    });
    expect(yield* reviewPendingOf(store, "plan_ro")).toEqual({
      w: true,
      f: true,
      h: false,
      r: false,
    });
    const view = buildPlanView((yield* store.plans.getSnapshot("plan_ro"))!);
    expect(view.counts.pendingReview).toBe(2);
  }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "compactDone keeps reopenable resolved decisions live and getDecision still reads compacted ones",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-dc", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_dc",
        rootThreadId: "root-dc",
        title: "Decisions",
        createdBy: "root-dc",
        nodes: [
          { nodeId: "w1", title: "W1", kind: "lane" },
          { nodeId: "w2", title: "W2", kind: "lane" },
          { nodeId: "w3", title: "W3", kind: "lane" },
          { nodeId: "w4", title: "W4", kind: "lane" },
          { nodeId: "x", title: "X", kind: "lane" },
        ],
        edges: [{ nodeId: "w4", dependsOn: "w3" }],
      });
      const decide = (
        nodeId: string,
        gates: ReadonlyArray<string>,
        deferred: ReadonlyArray<string> = [],
      ) =>
        Effect.gen(function* () {
          const { decision } = yield* store.plans.addDecision("plan_dc", {
            nodeId,
            title: nodeId,
            question: "Proceed?",
            gates,
            createdBy: "root-dc",
          });
          yield* store.plans.resolveDecision("plan_dc", decision.decisionId, {
            answer: "Yes",
            optionId: null,
            deferredFindingIds: deferred,
            resolvedBy: "owner",
          });
          return decision.decisionId;
        });
      const finding = yield* store.plans.addFinding("plan_dc", {
        source: "review",
        severity: "P2",
        summary: "Later",
        nodeId: "x",
        createdBy: "root-dc",
      });
      const pendingDownstream = yield* decide("d-pending", ["w1"]);
      const doneDownstream = yield* decide("d-done", ["w2"]);
      const transitive = yield* decide("d-deep", ["w3"]);
      const viaFinding = yield* decide("d-finding", [], [finding.findingId]);
      const isolated = yield* decide("d-alone", []);
      yield* markDone(store, "plan_dc", "w2");
      yield* markDone(store, "plan_dc", "x");

      const rejected = yield* store.plans.compactDone("plan_dc", {
        nodeIds: ["d-pending", "d-alone", "d-done", "d-deep"],
      });
      expect(rejected).toMatchObject({ compactedIds: [], invalidIds: ["d-deep", "d-pending"] });

      const compacted = yield* store.plans.compactDone("plan_dc", {});
      expect(compacted.compactedIds).toEqual(["d-alone", "d-done", "d-finding", "w2", "x"]);
      const snap = (yield* store.plans.getSnapshot("plan_dc"))!;
      expect(snap.decisions.map((d) => d.decisionId).toSorted()).toEqual(
        [pendingDownstream, transitive].toSorted(),
      );
      for (const decisionId of [doneDownstream, viaFinding, isolated]) {
        expect(yield* store.plans.getDecision("plan_dc", decisionId)).toMatchObject({
          decisionId,
          status: "resolved",
        });
      }
      expect(yield* store.plans.getDecision("plan_dc", "D99")).toBeNull();

      const reopened = yield* store.plans.reopenDecision("plan_dc", pendingDownstream);
      expect(reopened?.decision.status).toBe("pending");
    }).pipe(Effect.provide(layerMemory)),
);

const resolvedDecision = (
  store: OrchStore["Service"],
  planId: string,
  nodeId: string,
  gates: ReadonlyArray<string>,
) =>
  Effect.gen(function* () {
    const { decision } = yield* store.plans.addDecision(planId, {
      nodeId,
      title: nodeId,
      question: "Proceed?",
      gates,
      createdBy: "root",
    });
    yield* store.plans.resolveDecision(planId, decision.decisionId, {
      answer: "Yes",
      optionId: null,
      deferredFindingIds: [],
      resolvedBy: "owner",
    });
    return decision.decisionId;
  });

it.effect(
  "compactDone keeps a decision whose only progressed dependents failed or are running, so it reopens after reset",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-df", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_df",
        rootThreadId: "root-df",
        title: "Failed or running dependent",
        createdBy: "root-df",
        nodes: [
          { nodeId: "g", title: "G", kind: "lane" },
          { nodeId: "h", title: "H", kind: "lane" },
          { nodeId: "r", title: "R", kind: "lane" },
        ],
        edges: [],
      });
      const failedOnly = yield* resolvedDecision(store, "plan_df", "d-failed", ["g"]);
      const runningOnly = yield* resolvedDecision(store, "plan_df", "d-running", ["r"]);
      yield* resolvedDecision(store, "plan_df", "d-mixed", ["g", "h"]);
      yield* store.plans.transitionNodeStatus("plan_df", "g", {
        status: "failed",
        expectedStatus: "pending",
      });
      yield* store.plans.claimNode("plan_df", "r", claimInput("la_r", { threadId: "thr-r" }));
      yield* markDone(store, "plan_df", "h");

      const rejected = yield* store.plans.compactDone("plan_df", {
        nodeIds: ["d-failed", "d-running"],
      });
      expect(rejected).toMatchObject({ compactedIds: [], invalidIds: ["d-failed", "d-running"] });
      const compacted = yield* store.plans.compactDone("plan_df", {});
      expect(compacted.compactedIds).toEqual(["d-mixed", "h"]);
      expect(
        (yield* store.plans.getSnapshot("plan_df"))!.decisions.map((d) => d.decisionId).toSorted(),
      ).toEqual([failedOnly, runningOnly].toSorted());

      yield* store.plans.transitionNodeToPending("plan_df", "g", { expectedStatus: "failed" });
      const reopened = yield* store.plans.reopenDecision("plan_df", failedOnly);
      expect(reopened?.decision.status).toBe("pending");

      yield* store.plans.transitionNodeToPending("plan_df", "r", { expectedStatus: "running" });
      const reopenedRunning = yield* store.plans.reopenDecision("plan_df", runningOnly);
      expect(reopenedRunning?.decision.status).toBe("pending");
    }).pipe(Effect.provide(layerMemory)),
);

it.effect("compactDone compacts standalone resolved decisions and frees every decision slot", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.putMode("root-sd", { enabled: true, source: "owner" }, null);
    yield* store.plans.init({
      planId: "plan_sd",
      rootThreadId: "root-sd",
      title: "Standalone",
      createdBy: "root-sd",
      nodes: [],
      edges: [],
    });
    const nodeIds = Array.from({ length: PLAN_LIMITS.maxDecisions }, (_, i) => `d${i + 1}`);
    for (const nodeId of nodeIds) yield* resolvedDecision(store, "plan_sd", nodeId, []);
    expect((yield* store.plans.getSnapshot("plan_sd"))!.decisions).toHaveLength(
      PLAN_LIMITS.maxDecisions,
    );

    const compacted = yield* store.plans.compactDone("plan_sd", {});
    expect(compacted.compactedIds).toEqual(nodeIds.toSorted());
    expect((yield* store.plans.getSnapshot("plan_sd"))!.decisions).toEqual([]);
    yield* resolvedDecision(store, "plan_sd", "d-next", []);
    expect((yield* store.plans.getSnapshot("plan_sd"))!.decisions).toHaveLength(1);
  }).pipe(Effect.provide(layerMemory)),
);

it.effect("snapshot reads drive from live nodes and partial finding indexes", () =>
  withRawFile((_filename, store, db) =>
    Effect.gen(function* () {
      yield* store.putMode("root-qp", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_qp",
        rootThreadId: "root-qp",
        title: "Plans",
        createdBy: "root-qp",
        nodes: [{ nodeId: "n", title: "N", kind: "lane" }],
        edges: [],
      });
      const plan = (sql: string) =>
        db
          .prepare(`EXPLAIN QUERY PLAN ${sql}`)
          .all("plan_qp")
          .map((row) => String(row.detail));

      const edges = plan(`SELECT DISTINCT e.plan_id, e.node_id,
          COALESCE(dep.compacted_into, e.depends_on) AS depends_on
        FROM fork_orch_plan_nodes child
        CROSS JOIN fork_orch_plan_edges e
          ON e.plan_id = child.plan_id AND e.node_id = child.node_id
        JOIN fork_orch_plan_nodes dep ON dep.plan_id = e.plan_id AND dep.node_id = e.depends_on
        WHERE child.plan_id = ? AND child.compacted_into IS NULL
          AND e.node_id <> COALESCE(dep.compacted_into, e.depends_on)
        ORDER BY e.node_id, depends_on`);
      expect(edges[0]).toBe("SEARCH child USING INDEX fork_orch_plan_nodes_live (plan_id=?)");
      expect(edges[1]).toMatch(/SEARCH e USING PRIMARY KEY/);

      const active = plan(`SELECT * FROM fork_orch_plan_findings
        WHERE plan_id = ? AND status IN ('open', 'assigned')
        ORDER BY CAST(substr(finding_id, 2) AS INTEGER)`);
      expect(active.join("\n")).toContain("fork_orch_plan_findings_active");
      expect(active.join("\n")).not.toContain("TEMP B-TREE");

      const liveClosed = db
        .prepare(
          `EXPLAIN QUERY PLAN SELECT * FROM fork_orch_plan_findings
          WHERE plan_id = ? AND node_id = ? AND status NOT IN ('open', 'assigned')
          ORDER BY CAST(substr(finding_id, 2) AS INTEGER) DESC
          LIMIT 10`,
        )
        .all("plan_qp", "n")
        .map((row) => String(row.detail));
      expect(liveClosed.join("\n")).toContain("fork_orch_plan_findings_closed_node");
      expect(liveClosed.join("\n")).not.toContain("USE TEMP B-TREE FOR ORDER BY");

      const planClosed = plan(`SELECT * FROM fork_orch_plan_findings
        WHERE plan_id = ? AND node_id IS NULL AND status NOT IN ('open', 'assigned')
        ORDER BY CAST(substr(finding_id, 2) AS INTEGER) DESC
        LIMIT 10`);
      expect(planClosed.join("\n")).toContain("fork_orch_plan_findings_closed_node");
      expect(planClosed.join("\n")).not.toContain("USE TEMP B-TREE FOR ORDER BY");
    }),
  ),
);

it.effect(
  "snapshots keep the most recent closed findings of live nodes and the plan within the cap",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-cf", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_cf",
        rootThreadId: "root-cf",
        title: "Closed",
        createdBy: "root-cf",
        nodes: [
          { nodeId: "live", title: "Live", kind: "lane" },
          { nodeId: "gone", title: "Gone", kind: "lane" },
        ],
        edges: [],
      });
      const ids: Array<string> = [];
      for (let i = 0; i < PLAN_LIMITS.maxFindings + 2; i++) {
        const finding = yield* store.plans.addFinding("plan_cf", {
          source: "review",
          severity: "P2",
          summary: `Issue ${i}`,
          nodeId: [null, "live", "gone"][i % 3]!,
          createdBy: "root-cf",
        });
        yield* store.plans.updateFinding("plan_cf", finding.findingId, {
          status: "verified_closed",
          note: "fixed",
          closedBy: "root-cf",
        });
        ids.push(finding.findingId);
      }
      const open = yield* store.plans.addFinding("plan_cf", {
        source: "review",
        severity: "P2",
        summary: "Still open",
        nodeId: "live",
        createdBy: "root-cf",
      });
      yield* markDone(store, "plan_cf", "gone");
      yield* store.plans.compactDone("plan_cf", { nodeIds: ["gone"] });

      const kept = ids
        .filter((_, i) => i % 3 !== 2)
        .toReversed()
        .slice(0, PLAN_LIMITS.maxFindings - 1);
      const snap = (yield* store.plans.getSnapshot("plan_cf"))!;
      expect(snap.findings.map((f) => f.findingId)).toEqual([open.findingId, ...kept]);
    }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "buildPlanView flags a live producer that duplicates a compacted interface producer",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-lp", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_lp",
        rootThreadId: "root-lp",
        title: "Landed producers",
        createdBy: "root-lp",
        nodes: [
          { nodeId: "old", title: "Old", kind: "lane", produces: ["Api"] },
          { nodeId: "dup", title: "Dup", kind: "lane", produces: ["Api"] },
          { nodeId: "use", title: "Use", kind: "lane", consumes: ["Api"] },
        ],
        edges: [{ nodeId: "use", dependsOn: "dup" }],
      });
      yield* markDone(store, "plan_lp", "old");
      yield* store.plans.compactDone("plan_lp", { nodeIds: ["old"] });

      const view = buildPlanView((yield* store.plans.getSnapshot("plan_lp"))!);
      expect(view.gate.errors).toContainEqual(
        expect.objectContaining({
          code: "interface_multiple_producers",
          interface: "Api",
          nodeIds: ["dup", "old"],
        }),
      );
    }).pipe(Effect.provide(layerMemory)),
);

it.effect("finding reactivation and decision reopen never exceed the active findings cap", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.putMode("root-cap", { enabled: true, source: "owner" }, null);
    yield* store.plans.init({
      planId: "plan_cap",
      rootThreadId: "root-cap",
      title: "Cap",
      createdBy: "root-cap",
      nodes: [{ nodeId: "n", title: "N", kind: "lane" }],
      edges: [],
    });
    const add = () =>
      store.plans.addFinding("plan_cap", {
        source: "review",
        severity: "P2",
        summary: "Issue",
        nodeId: null,
        createdBy: "root-cap",
      });
    const close = (findingId: string) =>
      store.plans.updateFinding("plan_cap", findingId, {
        status: "verified_closed",
        note: "fixed",
        closedBy: "root-cap",
      });
    const activeCount = () =>
      store.plans
        .listFindings("plan_cap", { limit: 1 })
        .pipe(Effect.map((page) => page.counts.open + page.counts.assigned));
    const ids: Array<string> = [];
    for (let i = 0; i < PLAN_LIMITS.maxFindings + 1; i++) ids.push((yield* add()).findingId);
    yield* close(ids[0]!);
    expect(yield* activeCount()).toBe(PLAN_LIMITS.maxFindings);

    const tooMany = yield* Effect.flip(
      store.plans.updateFinding("plan_cap", ids[0]!, { status: "open", closedBy: null }),
    );
    expect(planFindingsLimitOf(tooMany)).toMatchObject({
      activeCount: PLAN_LIMITS.maxFindings,
      reactivatingCount: 1,
      limit: PLAN_LIMITS.maxFindings,
    });
    expect(yield* store.plans.getFinding("plan_cap", ids[0]!)).toMatchObject({
      status: "verified_closed",
    });
    expect(
      yield* store.plans.updateFinding("plan_cap", ids[1]!, { note: "still open" }),
    ).not.toBeNull();
    yield* close(ids[1]!);
    yield* store.plans.updateFinding("plan_cap", ids[0]!, { status: "open", closedBy: null });
    expect(yield* activeCount()).toBe(PLAN_LIMITS.maxFindings);

    const { decision } = yield* store.plans.addDecision("plan_cap", {
      nodeId: "dec",
      title: "Dec",
      question: "Defer two?",
      createdBy: "root-cap",
    });
    yield* store.plans.resolveDecision("plan_cap", decision.decisionId, {
      answer: "Defer",
      optionId: null,
      deferredFindingIds: [ids[2]!, ids[3]!],
      resolvedBy: "owner",
    });
    yield* add();
    yield* add();
    expect(yield* activeCount()).toBe(PLAN_LIMITS.maxFindings);
    const blocked = yield* Effect.flip(store.plans.reopenDecision("plan_cap", decision.decisionId));
    expect(planFindingsLimitOf(blocked)).toMatchObject({ reactivatingCount: 2 });
    expect(yield* store.plans.getDecision("plan_cap", decision.decisionId)).toMatchObject({
      status: "resolved",
    });
    expect(yield* store.plans.getFinding("plan_cap", ids[2]!)).toMatchObject({
      status: "owner_deferred",
    });
    expect(yield* activeCount()).toBe(PLAN_LIMITS.maxFindings);

    yield* close(ids[4]!);
    yield* close(ids[5]!);
    const reopened = yield* store.plans.reopenDecision("plan_cap", decision.decisionId);
    expect(reopened?.reopenedFindingIds).toEqual([ids[2], ids[3]]);
    expect(yield* activeCount()).toBe(PLAN_LIMITS.maxFindings);
    yield* decodePlanView(buildPlanView((yield* store.plans.getSnapshot("plan_cap"))!));
  }).pipe(Effect.provide(layerMemory)),
);

it.effect(
  "snapshots read compactedCount from the plan row and landed producers only for live interfaces",
  () =>
    withRawFile((_filename, store, db) =>
      Effect.gen(function* () {
        yield* store.putMode("root-li", { enabled: true, source: "owner" }, null);
        yield* store.plans.init({
          planId: "plan_li",
          rootThreadId: "root-li",
          title: "Landed",
          createdBy: "root-li",
          nodes: [
            { nodeId: "p1", title: "P1", kind: "lane", produces: ["Api", "Db"] },
            { nodeId: "p2", title: "P2", kind: "lane", produces: ["Unused"] },
            { nodeId: "c", title: "C", kind: "lane", consumes: ["Api"] },
          ],
          edges: [],
        });
        const empty = (yield* store.plans.getSnapshot("plan_li"))!;
        expect(empty).toMatchObject({ compactedCount: 0, landedInterfaces: [] });
        expect(empty.landedProducers).toEqual(new Map());

        yield* markDone(store, "plan_li", "p1");
        yield* markDone(store, "plan_li", "p2");
        yield* store.plans.compactDone("plan_li", {});
        expect(
          db
            .prepare(
              "SELECT interface_name, producer_node_id FROM fork_orch_plan_landed_interfaces WHERE plan_id = 'plan_li' ORDER BY 1, 2",
            )
            .all()
            .map((row) => ({ ...row })),
        ).toEqual([
          { interface_name: "Api", producer_node_id: "p1" },
          { interface_name: "Db", producer_node_id: "p1" },
          { interface_name: "Unused", producer_node_id: "p2" },
        ]);
        expect(
          db.prepare("SELECT compacted_count FROM fork_orch_plans WHERE plan_id = 'plan_li'").get(),
        ).toMatchObject({ compacted_count: 2 });

        const snap = (yield* store.plans.getSnapshot("plan_li"))!;
        expect(snap.compactedCount).toBe(2);
        expect(snap.landedInterfaces).toEqual(["Api"]);
        expect(snap.landedProducers).toEqual(new Map([["Api", ["p1"]]]));
        expect(
          yield* store.plans.listLandedProducers("plan_li", ["Unused", "Db", "Nope", "Db"]),
        ).toEqual(
          new Map([
            ["Db", ["p1"]],
            ["Unused", ["p2"]],
          ]),
        );
        expect(yield* store.plans.listLandedProducers("plan_li", [])).toEqual(new Map());

        db.exec("UPDATE fork_orch_plans SET compacted_count = 42 WHERE plan_id = 'plan_li'");
        db.exec(
          "INSERT INTO fork_orch_plan_landed_interfaces VALUES ('plan_li', 'Api', 'p0'), ('plan_li', 'Other', 'p0')",
        );
        const persisted = (yield* store.plans.getActiveSnapshot("root-li"))!;
        expect(persisted.compactedCount).toBe(42);
        expect(persisted.landedProducers).toEqual(new Map([["Api", ["p0", "p1"]]]));
        expect(buildPlanView(persisted).counts).toMatchObject({ compacted: 42, done: 42 });
        expect(yield* store.plans.listCompactedProducers("plan_li", ["Unused", "Db"])).toEqual([
          { nodeId: "p1", title: "P1", produces: ["Api", "Db"], notes: null },
          { nodeId: "p2", title: "P2", produces: ["Unused"], notes: null },
        ]);
      }),
    ),
);

it.effect("buildPlanView counts only review-approved ready nodes as ready", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.putMode("root-rd", { enabled: true, source: "owner" }, null);
    yield* store.plans.init({
      planId: "plan_rd",
      rootThreadId: "root-rd",
      title: "Ready",
      createdBy: "root-rd",
      nodes: [
        { nodeId: "unreviewed", title: "Unreviewed", kind: "lane" },
        { nodeId: "reviewed", title: "Reviewed", kind: "lane", reviewPending: false },
        { nodeId: "fix", title: "Fix", kind: "hotfix" },
      ],
      edges: [],
    });
    const snap = (yield* store.plans.getSnapshot("plan_rd"))!;
    expect(snap.nodes.find((n) => n.nodeId === "unreviewed")?.reviewPending).toBe(true);
    expect(buildPlanView(snap).counts).toMatchObject({ ready: 2, pending: 3, pendingReview: 1 });
    yield* approvePlan(store, "plan_rd");
    expect(buildPlanView((yield* store.plans.getSnapshot("plan_rd"))!).counts).toMatchObject({
      ready: 3,
      pendingReview: 0,
    });
  }).pipe(Effect.provide(layerMemory)),
);
