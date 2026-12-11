// @effect-diagnostics-next-line nodeBuiltinImport:off -- deterministic SHA-256 compaction for >64-byte actor and task IDs.
import * as NodeCrypto from "node:crypto";

import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";

import {
  compareUtf8,
  readySet,
  toGateView,
  validatePlanGate1,
  type GateEdgeInput,
  type GateFindingInput,
  type GateNodeInput,
} from "./planGate.ts";
import {
  emptyPlanView,
  PLAN_LIMITS,
  type DecisionOption,
  type DecisionPrerequisite,
  type DecisionView,
  type FindingView,
  type PlanArchiveReason,
  type PlanBaseSource,
  type PlanCounts,
  type PlanDecisionStatus,
  type PlanEdgeView,
  type PlanFindingSeverity,
  type PlanFindingStatus,
  type PlanNodeKind,
  type PlanNodeStatus,
  type PlanNodeView,
  type PlanReviewState,
  type PlanReviewView,
  type PlanState,
  type PlanView,
  type Policy,
  type StampView,
} from "./planWire.ts";
import type { OrchStoreError } from "./store.ts";

export const PLAN_MIGRATION: ReadonlyArray<string> = [
  `CREATE TABLE fork_orch_outbox_v5 (
    command_id       TEXT PRIMARY KEY,
    message_id       TEXT NOT NULL,
    thread_id        TEXT NOT NULL,
    kind             TEXT NOT NULL CHECK (kind IN ('unpark','bubble_up','quiet','silent_exit','ancestor_cancel','failover','achat','plan_decision')),
    dedupe_key       TEXT NOT NULL UNIQUE,
    subject_id       TEXT,
    from_revision    INTEGER,
    title            TEXT,
    text             TEXT NOT NULL,
    created_by       TEXT NOT NULL CHECK (created_by IN ('user','agent')),
    state            TEXT NOT NULL CHECK (state IN ('pending','sent','abandoned')),
    delivery         TEXT CHECK (delivery IN ('started','queued','steered','restarted')),
    last_error       TEXT,
    attempts         INTEGER NOT NULL DEFAULT 0,
    next_at          TEXT NOT NULL,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    binding_revision INTEGER,
    CHECK (kind <> 'unpark' OR (subject_id IS NOT NULL AND from_revision IS NOT NULL AND title IS NOT NULL)),
    CHECK (kind <> 'plan_decision' OR (subject_id IS NOT NULL AND from_revision IS NOT NULL))
  )`,
  `INSERT INTO fork_orch_outbox_v5 (
    command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title, text,
    created_by, state, delivery, last_error, attempts, next_at, created_at, updated_at, binding_revision
  ) SELECT
    command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title, text,
    created_by, state, delivery, last_error, attempts, next_at, created_at, updated_at, binding_revision
  FROM fork_orch_outbox`,
  `DROP TABLE fork_orch_outbox`,
  `ALTER TABLE fork_orch_outbox_v5 RENAME TO fork_orch_outbox`,
  `CREATE INDEX fork_orch_outbox_pending ON fork_orch_outbox (next_at) WHERE state = 'pending'`,
  `CREATE UNIQUE INDEX fork_orch_outbox_unpark ON fork_orch_outbox (thread_id, subject_id, from_revision) WHERE kind = 'unpark'`,
  `CREATE INDEX fork_orch_outbox_achat_pending ON fork_orch_outbox (thread_id) WHERE kind = 'achat' AND state = 'pending'`,
  `CREATE INDEX fork_orch_outbox_plan_pending ON fork_orch_outbox (subject_id) WHERE kind = 'plan_decision' AND state = 'pending'`,
  `CREATE TABLE fork_orch_plans (
    plan_id         TEXT PRIMARY KEY CHECK (plan_id GLOB 'plan_*' AND length(plan_id) <= 40),
    root_thread_id  TEXT NOT NULL,
    title           TEXT NOT NULL CHECK (length(title) BETWEEN 1 AND 80),
    state           TEXT NOT NULL CHECK (state IN ('active','archived')),
    archive_reason  TEXT CHECK (archive_reason IN ('agent_replace','owner_archive','root_deleted')),
    policy_json     TEXT NOT NULL DEFAULT '{"rules":[],"builtins":[]}' CHECK (length(policy_json) <= 60000),
    policy_revision INTEGER NOT NULL DEFAULT 1,
    next_finding    INTEGER NOT NULL DEFAULT 1,
    next_decision   INTEGER NOT NULL DEFAULT 1,
    revision        INTEGER NOT NULL,
    created_by      TEXT NOT NULL,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    archived_at     TEXT,
    CHECK ((state = 'archived') = (archived_at IS NOT NULL)),
    CHECK ((state = 'archived') = (archive_reason IS NOT NULL))
  )`,
  `CREATE UNIQUE INDEX fork_orch_plans_active ON fork_orch_plans (root_thread_id) WHERE state = 'active'`,
  `CREATE TABLE fork_orch_plan_stamps (
    plan_id           TEXT NOT NULL,
    node_id           TEXT NOT NULL,
    stamp_id          INTEGER NOT NULL,
    launch_attempt_id TEXT NOT NULL,
    worktree_path     TEXT NOT NULL,
    base_commit_sha   TEXT NOT NULL,
    verified_head_sha TEXT NOT NULL,
    diff_hash         TEXT NOT NULL CHECK (length(diff_hash) = 64 AND diff_hash NOT GLOB '*[^0-9a-f]*'),
    policy_revision   INTEGER NOT NULL,
    changed_count     INTEGER NOT NULL,
    stats_json        TEXT NOT NULL CHECK (length(stats_json) <= 2000),
    verified_by       TEXT NOT NULL,
    verified_at       TEXT NOT NULL,
    PRIMARY KEY (plan_id, node_id, stamp_id),
    UNIQUE (plan_id, node_id, launch_attempt_id, verified_head_sha, policy_revision),
    FOREIGN KEY (plan_id, node_id) REFERENCES fork_orch_plan_nodes (plan_id, node_id)
  ) WITHOUT ROWID`,
  `CREATE TABLE fork_orch_plan_nodes (
    plan_id              TEXT NOT NULL REFERENCES fork_orch_plans (plan_id),
    node_id              TEXT NOT NULL CHECK (node_id GLOB '[a-z0-9]*' AND node_id NOT GLOB '*[^a-z0-9-]*' AND length(node_id) <= 48),
    title                TEXT NOT NULL CHECK (length(title) BETWEEN 1 AND 80),
    kind                 TEXT NOT NULL CHECK (kind IN ('seam','lane','build','review','decision')),
    status               TEXT NOT NULL CHECK (status IN ('pending','running','done','failed','blocked')),
    allow_empty          INTEGER NOT NULL DEFAULT 0 CHECK (allow_empty IN (0,1)),
    owned_json           TEXT NOT NULL DEFAULT '[]' CHECK (length(owned_json) <= 24000),
    produces_json        TEXT NOT NULL DEFAULT '[]' CHECK (length(produces_json) <= 1400),
    consumes_json        TEXT NOT NULL DEFAULT '[]' CHECK (length(consumes_json) <= 1400),
    launch_attempt_id    TEXT CHECK (launch_attempt_id IS NULL OR (launch_attempt_id GLOB 'la_*' AND length(launch_attempt_id) <= 40)),
    launch_count         INTEGER NOT NULL DEFAULT 0 CHECK (launch_count BETWEEN 0 AND 20),
    dispatch_command_id  TEXT CHECK (dispatch_command_id IS NULL OR length(dispatch_command_id) <= 400),
    client_request_alias TEXT CHECK (client_request_alias IS NULL OR length(client_request_alias) <= 256),
    dispatch_epoch       INTEGER NOT NULL DEFAULT 0,
    claimed_at           TEXT,
    claim_root_head      TEXT CHECK (claim_root_head IS NULL OR (length(claim_root_head) IN (40,64) AND claim_root_head NOT GLOB '*[^0-9a-f]*')),
    thread_id            TEXT,
    task_id              TEXT,
    worktree_path        TEXT CHECK (worktree_path IS NULL OR length(worktree_path) <= 1024),
    base_commit_sha      TEXT CHECK (base_commit_sha IS NULL OR (length(base_commit_sha) IN (40,64) AND base_commit_sha NOT GLOB '*[^0-9a-f]*')),
    base_source          TEXT CHECK (base_source IN ('prepared','manual','unknown')),
    stamp_id             INTEGER,
    verified_head_sha    TEXT CHECK (verified_head_sha IS NULL OR (length(verified_head_sha) IN (40,64) AND verified_head_sha NOT GLOB '*[^0-9a-f]*')),
    artifact_path        TEXT CHECK (artifact_path IS NULL OR length(artifact_path) <= 100),
    notes                TEXT CHECK (notes IS NULL OR length(notes) <= 1000),
    sort_key             INTEGER NOT NULL,
    revision             INTEGER NOT NULL,
    created_at           TEXT NOT NULL,
    updated_at           TEXT NOT NULL,
    started_at           TEXT,
    finished_at          TEXT,
    PRIMARY KEY (plan_id, node_id),
    FOREIGN KEY (plan_id, node_id, stamp_id) REFERENCES fork_orch_plan_stamps (plan_id, node_id, stamp_id),
    CHECK (kind NOT IN ('review','decision') OR owned_json = '[]'),
    CHECK (kind <> 'decision' OR (status IN ('pending','done') AND launch_attempt_id IS NULL AND thread_id IS NULL)),
    CHECK (status <> 'running' OR launch_attempt_id IS NOT NULL),
    CHECK ((launch_attempt_id IS NULL) = (claimed_at IS NULL)),
    CHECK (launch_attempt_id IS NULL OR status IN ('running','done','failed','blocked')),
    CHECK (
      (base_source IS NULL AND base_commit_sha IS NULL)
      OR (base_source = 'unknown' AND base_commit_sha IS NULL)
      OR (base_source IN ('prepared','manual') AND base_commit_sha IS NOT NULL)
    ),
    CHECK ((stamp_id IS NULL) = (verified_head_sha IS NULL))
  )`,
  `CREATE INDEX fork_orch_plan_nodes_running ON fork_orch_plan_nodes (plan_id) WHERE status = 'running'`,
  `CREATE INDEX fork_orch_plan_nodes_thread ON fork_orch_plan_nodes (thread_id) WHERE thread_id IS NOT NULL`,
  `CREATE TABLE fork_orch_plan_edges (
    plan_id    TEXT NOT NULL,
    node_id    TEXT NOT NULL,
    depends_on TEXT NOT NULL,
    PRIMARY KEY (plan_id, node_id, depends_on),
    FOREIGN KEY (plan_id, node_id) REFERENCES fork_orch_plan_nodes (plan_id, node_id),
    FOREIGN KEY (plan_id, depends_on) REFERENCES fork_orch_plan_nodes (plan_id, node_id),
    CHECK (node_id <> depends_on)
  ) WITHOUT ROWID`,
  `CREATE INDEX fork_orch_plan_edges_target ON fork_orch_plan_edges (plan_id, depends_on)`,
  `CREATE TABLE fork_orch_plan_decisions (
    plan_id       TEXT NOT NULL REFERENCES fork_orch_plans (plan_id),
    decision_id   TEXT NOT NULL CHECK (decision_id GLOB 'D[1-9]*' AND decision_id NOT GLOB 'D*[^0-9]*' AND length(decision_id) <= 6),
    node_id       TEXT NOT NULL,
    question      TEXT NOT NULL CHECK (length(question) BETWEEN 1 AND 400),
    options_json  TEXT NOT NULL DEFAULT '[]' CHECK (length(options_json) <= 3200),
    linked_json   TEXT NOT NULL DEFAULT '[]' CHECK (length(linked_json) <= 200),
    status        TEXT NOT NULL CHECK (status IN ('pending','resolved')),
    answer        TEXT CHECK (answer IS NULL OR length(answer) BETWEEN 1 AND 2000),
    option_id     TEXT,
    deferred_json TEXT NOT NULL DEFAULT '[]',
    resolved_by   TEXT,
    resolved_at   TEXT,
    created_by    TEXT NOT NULL,
    revision      INTEGER NOT NULL,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    PRIMARY KEY (plan_id, decision_id),
    UNIQUE (plan_id, node_id),
    FOREIGN KEY (plan_id, node_id) REFERENCES fork_orch_plan_nodes (plan_id, node_id),
    CHECK ((status = 'resolved') = (answer IS NOT NULL AND resolved_by IS NOT NULL AND resolved_at IS NOT NULL)),
    CHECK (status = 'resolved' OR (option_id IS NULL AND deferred_json = '[]'))
  )`,
  `CREATE INDEX fork_orch_plan_decisions_pending ON fork_orch_plan_decisions (plan_id) WHERE status = 'pending'`,
  `CREATE TABLE fork_orch_plan_findings (
    plan_id      TEXT NOT NULL REFERENCES fork_orch_plans (plan_id),
    finding_id   TEXT NOT NULL CHECK (finding_id GLOB 'F[1-9]*' AND finding_id NOT GLOB 'F*[^0-9]*' AND length(finding_id) <= 6),
    source       TEXT NOT NULL CHECK (length(source) BETWEEN 1 AND 40 AND source NOT GLOB '*[^a-z0-9._:-]*'),
    severity     TEXT NOT NULL CHECK (severity IN ('P0','P1','P2','info')),
    summary      TEXT NOT NULL CHECK (length(summary) BETWEEN 1 AND 120),
    node_id      TEXT,
    status       TEXT NOT NULL CHECK (status IN ('open','assigned','verified_closed','owner_deferred')),
    deferred_by  TEXT,
    note         TEXT CHECK (note IS NULL OR length(note) <= 1000),
    created_by   TEXT NOT NULL,
    closed_by    TEXT,
    revision     INTEGER NOT NULL,
    created_at   TEXT NOT NULL,
    updated_at   TEXT NOT NULL,
    PRIMARY KEY (plan_id, finding_id),
    FOREIGN KEY (plan_id, node_id) REFERENCES fork_orch_plan_nodes (plan_id, node_id),
    FOREIGN KEY (plan_id, deferred_by) REFERENCES fork_orch_plan_decisions (plan_id, decision_id),
    CHECK (status <> 'assigned' OR node_id IS NOT NULL),
    CHECK ((status = 'owner_deferred') = (deferred_by IS NOT NULL)),
    CHECK (status <> 'verified_closed' OR (note IS NOT NULL AND closed_by IS NOT NULL))
  )`,
  `CREATE INDEX fork_orch_plan_findings_open ON fork_orch_plan_findings (plan_id, node_id) WHERE status IN ('open','assigned')`,
  `CREATE INDEX fork_orch_plan_findings_deferred ON fork_orch_plan_findings (plan_id, deferred_by) WHERE deferred_by IS NOT NULL`,
  `CREATE TRIGGER fork_orch_plans_tp1 BEFORE INSERT ON fork_orch_plans
  WHEN EXISTS (
    SELECT 1 FROM fork_orch_modes
    WHERE thread_id = NEW.root_thread_id AND deleted_at IS NOT NULL
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-P1 cannot create plan on deleted root');
  END`,
  `CREATE TRIGGER fork_orch_plans_tp2 BEFORE DELETE ON fork_orch_plans
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-P2 plans cannot be deleted');
  END`,
  `CREATE TRIGGER fork_orch_plans_tp3 BEFORE UPDATE OF plan_id, root_thread_id, created_by, created_at ON fork_orch_plans
  WHEN NEW.plan_id IS NOT OLD.plan_id
    OR NEW.root_thread_id IS NOT OLD.root_thread_id
    OR NEW.created_by IS NOT OLD.created_by
    OR NEW.created_at IS NOT OLD.created_at
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-P3 plan identity fields are immutable');
  END`,
  `CREATE TRIGGER fork_orch_plans_tp4 BEFORE UPDATE OF state ON fork_orch_plans
  WHEN OLD.state = 'active' AND NEW.state = 'archived'
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-P4 archive requires a reason')
    WHERE NEW.archive_reason IS NULL;
    SELECT RAISE(ABORT, 'plan invariant: T-P4 agent_replace refused while running nodes, pending decisions, or open findings exist')
    WHERE NEW.archive_reason = 'agent_replace' AND (
      EXISTS (SELECT 1 FROM fork_orch_plan_nodes WHERE plan_id = OLD.plan_id AND status = 'running')
      OR EXISTS (SELECT 1 FROM fork_orch_plan_decisions WHERE plan_id = OLD.plan_id AND status = 'pending')
      OR EXISTS (SELECT 1 FROM fork_orch_plan_findings WHERE plan_id = OLD.plan_id AND status IN ('open', 'assigned'))
    );
    SELECT RAISE(ABORT, 'plan invariant: T-P4 root_deleted requires deleted root mode row')
    WHERE NEW.archive_reason = 'root_deleted' AND NOT EXISTS (
      SELECT 1 FROM fork_orch_modes WHERE thread_id = OLD.root_thread_id AND deleted_at IS NOT NULL
    );
    SELECT RAISE(ABORT, 'plan invariant: T-P4 owner_archive refused while nodes are running')
    WHERE NEW.archive_reason = 'owner_archive' AND EXISTS (
      SELECT 1 FROM fork_orch_plan_nodes WHERE plan_id = OLD.plan_id AND status = 'running'
    );
  END`,
  `CREATE TRIGGER fork_orch_plans_tp5 BEFORE UPDATE ON fork_orch_plans
  WHEN OLD.state = 'archived'
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-P5 archived plans are immutable');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn1 BEFORE UPDATE OF plan_id, node_id, kind ON fork_orch_plan_nodes
  WHEN NEW.plan_id IS NOT OLD.plan_id
    OR NEW.node_id IS NOT OLD.node_id
    OR NEW.kind IS NOT OLD.kind
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N1 node identity and kind are immutable');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn2 BEFORE INSERT ON fork_orch_plan_nodes
  WHEN NEW.status <> 'pending'
    OR NEW.launch_attempt_id IS NOT NULL
    OR NEW.launch_count <> 0
    OR NEW.dispatch_command_id IS NOT NULL
    OR NEW.client_request_alias IS NOT NULL
    OR NEW.dispatch_epoch <> 0
    OR NEW.claimed_at IS NOT NULL
    OR NEW.claim_root_head IS NOT NULL
    OR NEW.thread_id IS NOT NULL
    OR NEW.task_id IS NOT NULL
    OR NEW.worktree_path IS NOT NULL
    OR NEW.base_commit_sha IS NOT NULL
    OR NEW.base_source IS NOT NULL
    OR NEW.stamp_id IS NOT NULL
    OR NEW.verified_head_sha IS NOT NULL
    OR NEW.started_at IS NOT NULL
    OR NEW.finished_at IS NOT NULL
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N2 inserted nodes must start pending with clean claim and binding fields');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn3 BEFORE UPDATE OF status ON fork_orch_plan_nodes
  WHEN NEW.kind <> 'decision' AND NEW.status = 'done'
    AND EXISTS (
      SELECT 1 FROM fork_orch_plan_findings
      WHERE plan_id = NEW.plan_id AND node_id = NEW.node_id AND status IN ('open', 'assigned')
    )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N3 cannot mark node done while findings are open or assigned');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn4 BEFORE UPDATE OF status ON fork_orch_plan_nodes
  WHEN NEW.kind = 'decision' AND NEW.status = 'done'
    AND NOT EXISTS (
      SELECT 1 FROM fork_orch_plan_decisions
      WHERE plan_id = NEW.plan_id AND node_id = NEW.node_id AND status = 'resolved'
    )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N4 decision node cannot be marked done until decision is resolved');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn5 BEFORE DELETE ON fork_orch_plan_nodes
  WHEN OLD.kind = 'decision'
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N5 decision nodes cannot be deleted');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn6 BEFORE DELETE ON fork_orch_plan_nodes
  WHEN OLD.status NOT IN ('pending', 'blocked', 'failed')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N6 running or done nodes cannot be deleted');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn7 BEFORE UPDATE OF status ON fork_orch_plan_nodes
  WHEN NEW.owned_json <> '[]' AND NEW.status = 'done'
    AND (
      NEW.stamp_id IS NULL
      OR NOT EXISTS (
        SELECT 1
        FROM fork_orch_plan_stamps s
        JOIN fork_orch_plans p ON p.plan_id = s.plan_id
        WHERE s.plan_id = NEW.plan_id
          AND s.node_id = NEW.node_id
          AND s.stamp_id = NEW.stamp_id
          AND s.launch_attempt_id = NEW.launch_attempt_id
          AND s.worktree_path = NEW.worktree_path
          AND s.base_commit_sha = NEW.base_commit_sha
          AND s.verified_head_sha = NEW.verified_head_sha
          AND s.policy_revision = p.policy_revision
      )
    )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N7 file-owning node requires matching verification stamp');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn8 BEFORE UPDATE ON fork_orch_plan_nodes
  WHEN OLD.status = 'done' AND NEW.status = 'done' AND (
    NEW.stamp_id IS NOT OLD.stamp_id
    OR NEW.verified_head_sha IS NOT OLD.verified_head_sha
    OR NEW.base_commit_sha IS NOT OLD.base_commit_sha
    OR NEW.base_source IS NOT OLD.base_source
    OR NEW.launch_attempt_id IS NOT OLD.launch_attempt_id
    OR NEW.thread_id IS NOT OLD.thread_id
    OR NEW.worktree_path IS NOT OLD.worktree_path
    OR NEW.owned_json IS NOT OLD.owned_json
    OR NEW.produces_json IS NOT OLD.produces_json
    OR NEW.consumes_json IS NOT OLD.consumes_json
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N8 done node evidence and contract fields are immutable');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn9 BEFORE UPDATE OF status ON fork_orch_plan_nodes
  WHEN OLD.status = 'running' AND NEW.status = 'blocked'
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N9 running node cannot transition directly to blocked');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn10 BEFORE DELETE ON fork_orch_plan_nodes
  WHEN EXISTS (
    SELECT 1 FROM fork_orch_plan_findings
    WHERE plan_id = OLD.plan_id AND node_id = OLD.node_id
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N10 cannot delete node referenced by findings');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn11 BEFORE INSERT ON fork_orch_plan_nodes
  WHEN NEW.kind = 'decision' AND EXISTS (
    SELECT 1 FROM fork_orch_plan_findings
    WHERE plan_id = NEW.plan_id AND node_id = NEW.node_id
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N11 cannot insert decision node where findings exist');
  END`,
  `CREATE TRIGGER fork_orch_plan_edges_te1 BEFORE DELETE ON fork_orch_plan_edges
  WHEN EXISTS (
    SELECT 1 FROM fork_orch_plan_nodes n
    WHERE n.plan_id = OLD.plan_id AND n.node_id = OLD.depends_on AND n.kind = 'decision'
  ) AND NOT EXISTS (
    SELECT 1 FROM fork_orch_plan_decisions d
    WHERE d.plan_id = OLD.plan_id AND d.node_id = OLD.depends_on AND d.status = 'resolved'
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-E1 cannot remove gate into unresolved decision');
  END`,
  `CREATE TRIGGER fork_orch_plan_edges_te2 BEFORE UPDATE ON fork_orch_plan_edges
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-E2 edges cannot be updated');
  END`,
  `CREATE TRIGGER fork_orch_plan_edges_te3_ins BEFORE INSERT ON fork_orch_plan_edges
  WHEN EXISTS (
    SELECT 1 FROM fork_orch_plan_nodes
    WHERE plan_id = NEW.plan_id AND node_id = NEW.node_id AND status IN ('running', 'done')
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-E3 cannot add edge on running or done node');
  END`,
  `CREATE TRIGGER fork_orch_plan_edges_te3_del BEFORE DELETE ON fork_orch_plan_edges
  WHEN EXISTS (
    SELECT 1 FROM fork_orch_plan_nodes
    WHERE plan_id = OLD.plan_id AND node_id = OLD.node_id AND status IN ('running', 'done')
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-E3 cannot delete edge on running or done node');
  END`,
  `CREATE TRIGGER fork_orch_plan_edges_te4_ins BEFORE INSERT ON fork_orch_plan_edges
  WHEN EXISTS (
    SELECT 1 FROM fork_orch_plan_nodes n
    JOIN fork_orch_plan_decisions d ON d.plan_id = n.plan_id AND d.node_id = n.node_id
    WHERE n.plan_id = NEW.plan_id AND n.node_id = NEW.node_id AND n.kind = 'decision' AND d.status = 'pending'
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-E4 cannot add prerequisite to pending decision');
  END`,
  `CREATE TRIGGER fork_orch_plan_edges_te4_del BEFORE DELETE ON fork_orch_plan_edges
  WHEN EXISTS (
    SELECT 1 FROM fork_orch_plan_nodes n
    JOIN fork_orch_plan_decisions d ON d.plan_id = n.plan_id AND d.node_id = n.node_id
    WHERE n.plan_id = OLD.plan_id AND n.node_id = OLD.node_id AND n.kind = 'decision' AND d.status = 'pending'
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-E4 cannot remove prerequisite from pending decision');
  END`,
  `CREATE TRIGGER fork_orch_plan_findings_tf1 BEFORE UPDATE OF plan_id, finding_id, created_by, created_at ON fork_orch_plan_findings
  WHEN NEW.plan_id IS NOT OLD.plan_id
    OR NEW.finding_id IS NOT OLD.finding_id
    OR NEW.created_by IS NOT OLD.created_by
    OR NEW.created_at IS NOT OLD.created_at
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-F1 finding identity fields are immutable');
  END`,
  `CREATE TRIGGER fork_orch_plan_findings_tf2 BEFORE INSERT ON fork_orch_plan_findings
  WHEN NOT (NEW.status = 'open' OR (NEW.status = 'assigned' AND NEW.node_id IS NOT NULL))
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-F2 findings must be inserted as open or assigned');
  END`,
  `CREATE TRIGGER fork_orch_plan_findings_tf3_ins BEFORE INSERT ON fork_orch_plan_findings
  WHEN NEW.status IN ('open', 'assigned') AND NEW.node_id IS NOT NULL
    AND EXISTS (
      SELECT 1 FROM fork_orch_plan_nodes
      WHERE plan_id = NEW.plan_id AND node_id = NEW.node_id AND status = 'done'
    )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-F3 cannot attach open finding to done node');
  END`,
  `CREATE TRIGGER fork_orch_plan_findings_tf3_upd BEFORE UPDATE OF node_id, status ON fork_orch_plan_findings
  WHEN NEW.status IN ('open', 'assigned') AND NEW.node_id IS NOT NULL
    AND EXISTS (
      SELECT 1 FROM fork_orch_plan_nodes
      WHERE plan_id = NEW.plan_id AND node_id = NEW.node_id AND status = 'done'
    )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-F3 cannot attach open finding to done node');
  END`,
  `CREATE TRIGGER fork_orch_plan_findings_tf4 BEFORE UPDATE OF node_id ON fork_orch_plan_findings
  WHEN OLD.node_id IS NOT NULL AND NEW.node_id IS NULL
    AND (OLD.status IN ('open', 'assigned') OR NEW.status IN ('open', 'assigned'))
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-F4 cannot clear node_id on open or assigned finding');
  END`,
  `CREATE TRIGGER fork_orch_plan_findings_tf5 BEFORE UPDATE OF status, deferred_by ON fork_orch_plan_findings
  WHEN NEW.status = 'owner_deferred'
    AND NOT EXISTS (
      SELECT 1 FROM fork_orch_plan_decisions d, json_each(d.deferred_json) j
      WHERE d.plan_id = NEW.plan_id
        AND d.decision_id = NEW.deferred_by
        AND d.status = 'resolved'
        AND j.type = 'text'
        AND j.value = NEW.finding_id
    )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-F5 owner_deferred requires resolved decision listing finding');
  END`,
  `CREATE TRIGGER fork_orch_plan_findings_tf6 BEFORE UPDATE ON fork_orch_plan_findings
  WHEN OLD.status = 'owner_deferred' AND NEW.status = 'owner_deferred' AND (
    NEW.deferred_by IS NOT OLD.deferred_by
    OR NEW.node_id IS NOT OLD.node_id
    OR NEW.summary IS NOT OLD.summary
    OR NEW.severity IS NOT OLD.severity
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-F6 owner_deferred finding core fields are immutable');
  END`,
  `CREATE TRIGGER fork_orch_plan_findings_tf7 BEFORE DELETE ON fork_orch_plan_findings
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-F7 findings cannot be deleted');
  END`,
  `CREATE TRIGGER fork_orch_plan_findings_tf8_ins BEFORE INSERT ON fork_orch_plan_findings
  WHEN NEW.node_id IS NOT NULL AND EXISTS (
    SELECT 1 FROM fork_orch_plan_nodes
    WHERE plan_id = NEW.plan_id AND node_id = NEW.node_id AND kind = 'decision'
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-F8 findings cannot be attached to decision nodes');
  END`,
  `CREATE TRIGGER fork_orch_plan_findings_tf8_upd BEFORE UPDATE OF node_id ON fork_orch_plan_findings
  WHEN NEW.node_id IS NOT NULL AND EXISTS (
    SELECT 1 FROM fork_orch_plan_nodes
    WHERE plan_id = NEW.plan_id AND node_id = NEW.node_id AND kind = 'decision'
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-F8 findings cannot be attached to decision nodes');
  END`,
  `CREATE TRIGGER fork_orch_plan_decisions_td1 BEFORE UPDATE OF plan_id, decision_id, node_id, question, options_json, linked_json, created_by, created_at ON fork_orch_plan_decisions
  WHEN NEW.plan_id IS NOT OLD.plan_id
    OR NEW.decision_id IS NOT OLD.decision_id
    OR NEW.node_id IS NOT OLD.node_id
    OR NEW.question IS NOT OLD.question
    OR NEW.options_json IS NOT OLD.options_json
    OR NEW.linked_json IS NOT OLD.linked_json
    OR NEW.created_by IS NOT OLD.created_by
    OR NEW.created_at IS NOT OLD.created_at
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-D1 decision definition fields are immutable');
  END`,
  `CREATE TRIGGER fork_orch_plan_decisions_td2 BEFORE UPDATE ON fork_orch_plan_decisions
  WHEN OLD.status = 'resolved' AND NEW.status = 'resolved' AND (
    NEW.answer IS NOT OLD.answer
    OR NEW.option_id IS NOT OLD.option_id
    OR NEW.deferred_json IS NOT OLD.deferred_json
    OR NEW.resolved_by IS NOT OLD.resolved_by
    OR NEW.resolved_at IS NOT OLD.resolved_at
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-D2 resolved decision evidence is immutable');
  END`,
  `CREATE TRIGGER fork_orch_plan_decisions_td3 BEFORE UPDATE OF status ON fork_orch_plan_decisions
  WHEN OLD.status = 'resolved' AND NEW.status = 'pending' AND (
    EXISTS (
      SELECT 1 FROM fork_orch_plan_nodes
      WHERE plan_id = OLD.plan_id AND node_id = OLD.node_id AND status = 'done'
    )
    OR EXISTS (
      SELECT 1 FROM fork_orch_plan_findings
      WHERE plan_id = OLD.plan_id AND deferred_by = OLD.decision_id AND status = 'owner_deferred'
    )
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-D3 cannot reopen decision while node is done or findings remain deferred');
  END`,
  `CREATE TRIGGER fork_orch_plan_decisions_td4 BEFORE INSERT ON fork_orch_plan_decisions
  WHEN NEW.status <> 'pending' OR NOT EXISTS (
    SELECT 1 FROM fork_orch_plan_nodes
    WHERE plan_id = NEW.plan_id AND node_id = NEW.node_id AND kind = 'decision' AND status = 'pending'
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-D4 decisions must be inserted pending for a pending decision node');
  END`,
  `CREATE TRIGGER fork_orch_plan_decisions_td5 BEFORE DELETE ON fork_orch_plan_decisions
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-D5 decisions cannot be deleted');
  END`,
  `CREATE TRIGGER fork_orch_plan_decisions_td6 BEFORE UPDATE OF status ON fork_orch_plan_decisions
  WHEN OLD.status = 'pending' AND NEW.status = 'resolved' AND EXISTS (
    SELECT 1
    FROM fork_orch_plan_edges e
    JOIN fork_orch_plan_nodes n ON n.plan_id = e.plan_id AND n.node_id = e.depends_on
    WHERE e.plan_id = OLD.plan_id AND e.node_id = OLD.node_id AND n.status <> 'done'
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-D6 cannot resolve decision while prerequisites are not done');
  END`,
  `CREATE TRIGGER fork_orch_plan_stamps_ts1_upd BEFORE UPDATE ON fork_orch_plan_stamps
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-S1 stamps are append-only');
  END`,
  `CREATE TRIGGER fork_orch_plan_stamps_ts1_del BEFORE DELETE ON fork_orch_plan_stamps
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-S1 stamps cannot be deleted');
  END`,
  `CREATE TRIGGER fork_orch_plan_stamps_ts2 BEFORE INSERT ON fork_orch_plan_stamps
  WHEN NOT EXISTS (
    SELECT 1
    FROM fork_orch_plans p
    JOIN fork_orch_plan_nodes n ON n.plan_id = p.plan_id
    WHERE p.plan_id = NEW.plan_id
      AND p.state = 'active'
      AND n.node_id = NEW.node_id
      AND n.status = 'running'
      AND n.launch_attempt_id IS NOT NULL
      AND n.worktree_path IS NOT NULL
      AND n.base_commit_sha IS NOT NULL
      AND n.launch_attempt_id = NEW.launch_attempt_id
      AND n.worktree_path = NEW.worktree_path
      AND n.base_commit_sha = NEW.base_commit_sha
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-S2 stamp requires active plan and matching running node');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tc1_ins BEFORE INSERT ON fork_orch_plan_nodes
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = NEW.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C1 cannot modify nodes of an archived plan');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tc1_upd BEFORE UPDATE ON fork_orch_plan_nodes
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = OLD.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C1 cannot modify nodes of an archived plan');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tc1_del BEFORE DELETE ON fork_orch_plan_nodes
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = OLD.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C1 cannot modify nodes of an archived plan');
  END`,
  `CREATE TRIGGER fork_orch_plan_edges_tc2_ins BEFORE INSERT ON fork_orch_plan_edges
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = NEW.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C2 cannot modify edges of an archived plan');
  END`,
  `CREATE TRIGGER fork_orch_plan_edges_tc2_upd BEFORE UPDATE ON fork_orch_plan_edges
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = OLD.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C2 cannot modify edges of an archived plan');
  END`,
  `CREATE TRIGGER fork_orch_plan_edges_tc2_del BEFORE DELETE ON fork_orch_plan_edges
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = OLD.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C2 cannot modify edges of an archived plan');
  END`,
  `CREATE TRIGGER fork_orch_plan_findings_tc3_ins BEFORE INSERT ON fork_orch_plan_findings
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = NEW.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C3 cannot modify findings of an archived plan');
  END`,
  `CREATE TRIGGER fork_orch_plan_findings_tc3_upd BEFORE UPDATE ON fork_orch_plan_findings
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = OLD.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C3 cannot modify findings of an archived plan');
  END`,
  `CREATE TRIGGER fork_orch_plan_findings_tc3_del BEFORE DELETE ON fork_orch_plan_findings
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = OLD.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C3 cannot modify findings of an archived plan');
  END`,
  `CREATE TRIGGER fork_orch_plan_decisions_tc4_ins BEFORE INSERT ON fork_orch_plan_decisions
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = NEW.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C4 cannot modify decisions of an archived plan');
  END`,
  `CREATE TRIGGER fork_orch_plan_decisions_tc4_upd BEFORE UPDATE ON fork_orch_plan_decisions
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = OLD.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C4 cannot modify decisions of an archived plan');
  END`,
  `CREATE TRIGGER fork_orch_plan_decisions_tc4_del BEFORE DELETE ON fork_orch_plan_decisions
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = OLD.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C4 cannot modify decisions of an archived plan');
  END`,
];

const shaColumnCheck = (column: string) =>
  `CHECK (${column} IS NULL OR (length(${column}) IN (40,64) AND ${column} NOT GLOB '*[^0-9a-f]*'))`;

const stampExistsForVerify = `NEW.stamp_id IS NOT NULL AND EXISTS (
  SELECT 1
  FROM fork_orch_plan_stamps s
  JOIN fork_orch_plans p ON p.plan_id = s.plan_id
  WHERE s.plan_id = NEW.plan_id
    AND s.node_id = NEW.node_id
    AND s.stamp_id = NEW.stamp_id
    AND s.launch_attempt_id = NEW.launch_attempt_id
    AND s.worktree_path = NEW.worktree_path
    AND s.base_commit_sha = NEW.base_commit_sha
    AND s.verified_head_sha = NEW.verified_head_sha
    AND s.policy_revision = p.policy_revision
    AND s.base_tree IS NEW.base_tree
    AND (
      (p.workspace_path IS NULL AND s.evidence_kind = 'commit')
      OR (p.workspace_path IS NOT NULL AND s.evidence_kind = 'tree' AND NEW.base_tree IS NOT NULL)
    )
)`;

export const PLAN_V2_MIGRATION: ReadonlyArray<string> = [
  `DROP TRIGGER fork_orch_plan_nodes_tc1_upd`,
  `ALTER TABLE fork_orch_plans ADD COLUMN workspace_path TEXT
    CHECK (workspace_path IS NULL OR length(workspace_path) BETWEEN 1 AND 1024)`,
  `ALTER TABLE fork_orch_plans ADD COLUMN workspace_common_dir TEXT
    CHECK (workspace_common_dir IS NULL OR length(workspace_common_dir) BETWEEN 1 AND 1024)`,
  `ALTER TABLE fork_orch_plans ADD COLUMN ambient_json TEXT NOT NULL DEFAULT '[]'
    CHECK (length(ambient_json) <= 4000)`,
  `ALTER TABLE fork_orch_plan_nodes ADD COLUMN done_via TEXT
    CHECK (done_via IS NULL OR done_via IN ('verify','report','direct','decision'))`,
  `ALTER TABLE fork_orch_plan_nodes ADD COLUMN attested_sha TEXT ${shaColumnCheck("attested_sha")}`,
  `ALTER TABLE fork_orch_plan_nodes ADD COLUMN review_slot TEXT
    CHECK (review_slot IS NULL OR (length(review_slot) BETWEEN 1 AND 48 AND review_slot NOT GLOB '*[^a-z0-9._:-]*'))`,
  `ALTER TABLE fork_orch_plan_nodes ADD COLUMN reuse_thread_id TEXT`,
  `ALTER TABLE fork_orch_plan_nodes ADD COLUMN base_tree TEXT ${shaColumnCheck("base_tree")}`,
  `ALTER TABLE fork_orch_plan_stamps ADD COLUMN evidence_kind TEXT NOT NULL DEFAULT 'commit'
    CHECK (evidence_kind IN ('commit','tree'))`,
  `ALTER TABLE fork_orch_plan_stamps ADD COLUMN base_tree TEXT`,
  `ALTER TABLE fork_orch_plan_stamps ADD COLUMN verified_commit_sha TEXT`,
  `CREATE TABLE fork_orch_plan_attempts (
    plan_id           TEXT NOT NULL REFERENCES fork_orch_plans (plan_id),
    node_id           TEXT NOT NULL,
    launch_attempt_id TEXT NOT NULL,
    owned_json        TEXT NOT NULL CHECK (length(owned_json) <= 24000),
    started_at        TEXT NOT NULL,
    ended_at          TEXT,
    PRIMARY KEY (plan_id, launch_attempt_id)
  ) WITHOUT ROWID`,
  `CREATE INDEX fork_orch_plan_attempts_node ON fork_orch_plan_attempts (plan_id, node_id)`,
  `UPDATE fork_orch_plan_nodes SET done_via = CASE
      WHEN kind = 'decision' THEN 'decision'
      WHEN stamp_id IS NOT NULL THEN 'verify'
      ELSE 'report' END
    WHERE status = 'done'`,
  `UPDATE fork_orch_plan_nodes SET reuse_thread_id = COALESCE(thread_id, last_thread_id)
    WHERE status = 'running' AND dispatch_command_id LIKE 'plan-reuse:%'`,
  `INSERT INTO fork_orch_plan_attempts (plan_id, node_id, launch_attempt_id, owned_json, started_at, ended_at)
    SELECT plan_id, node_id, launch_attempt_id, owned_json, claimed_at, NULL
    FROM fork_orch_plan_nodes WHERE status = 'running' AND launch_attempt_id IS NOT NULL`,
  `CREATE TRIGGER fork_orch_plan_nodes_tc1_upd BEFORE UPDATE ON fork_orch_plan_nodes
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = OLD.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C1 cannot modify nodes of an archived plan');
  END`,
  `DROP TRIGGER fork_orch_plan_nodes_tn7`,
  `DROP TRIGGER fork_orch_plan_nodes_tn8`,
  `DROP TRIGGER fork_orch_plan_stamps_ts2`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn7 BEFORE UPDATE OF status ON fork_orch_plan_nodes
  WHEN OLD.status <> 'done' AND NEW.status = 'done'
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N7 completion requires a legal done_via, prior status and evidence')
    WHERE NOT COALESCE((
      (NEW.kind = 'decision' AND NEW.done_via IS 'decision' AND OLD.status = 'pending')
      OR (NEW.kind <> 'decision' AND NEW.owned_json = '[]' AND (
        (NEW.done_via IS 'report' AND OLD.status = 'running')
        OR (NEW.done_via IS 'direct' AND OLD.status = 'pending')
      ))
      OR (NEW.kind <> 'decision' AND NEW.owned_json <> '[]' AND (
        (NEW.done_via IS 'verify' AND OLD.status = 'running' AND (${stampExistsForVerify}))
        OR (
          NEW.done_via IS 'direct' AND OLD.status = 'pending' AND OLD.launch_count = 0
          AND NOT EXISTS (
            SELECT 1 FROM fork_orch_plan_attempts a
            WHERE a.plan_id = NEW.plan_id AND a.node_id = NEW.node_id
          )
        )
      ))
    ), 0);
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn8 BEFORE UPDATE ON fork_orch_plan_nodes
  WHEN OLD.status = 'done' AND NEW.status = 'done' AND (
    NEW.stamp_id IS NOT OLD.stamp_id
    OR NEW.verified_head_sha IS NOT OLD.verified_head_sha
    OR NEW.base_commit_sha IS NOT OLD.base_commit_sha
    OR NEW.base_source IS NOT OLD.base_source
    OR NEW.launch_attempt_id IS NOT OLD.launch_attempt_id
    OR NEW.thread_id IS NOT OLD.thread_id
    OR NEW.worktree_path IS NOT OLD.worktree_path
    OR NEW.owned_json IS NOT OLD.owned_json
    OR NEW.produces_json IS NOT OLD.produces_json
    OR NEW.consumes_json IS NOT OLD.consumes_json
    OR NEW.done_via IS NOT OLD.done_via
    OR NEW.attested_sha IS NOT OLD.attested_sha
    OR NEW.review_slot IS NOT OLD.review_slot
    OR NEW.base_tree IS NOT OLD.base_tree
    OR NEW.reuse_thread_id IS NOT OLD.reuse_thread_id
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N8 done node evidence and contract fields are immutable');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn12 BEFORE UPDATE OF status, thread_id, reuse_thread_id ON fork_orch_plan_nodes
  WHEN NEW.status = 'running' AND (NEW.thread_id IS NOT NULL OR NEW.reuse_thread_id IS NOT NULL)
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N12 thread is already held or reserved by another running node')
    WHERE EXISTS (
      SELECT 1
      FROM fork_orch_plan_nodes o
      JOIN fork_orch_plans p ON p.plan_id = o.plan_id
      WHERE p.state = 'active'
        AND o.status = 'running'
        AND NOT (o.plan_id = NEW.plan_id AND o.node_id = NEW.node_id)
        AND (
          (NEW.thread_id IS NOT NULL AND (o.thread_id = NEW.thread_id OR o.reuse_thread_id = NEW.thread_id))
          OR (NEW.reuse_thread_id IS NOT NULL AND (o.thread_id = NEW.reuse_thread_id OR o.reuse_thread_id = NEW.reuse_thread_id))
        )
    );
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn13 BEFORE UPDATE OF thread_id, reuse_thread_id ON fork_orch_plan_nodes
  WHEN NEW.reuse_thread_id IS NOT NULL AND NEW.thread_id IS NOT NULL AND NEW.thread_id <> NEW.reuse_thread_id
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N13 a reuse claim can only bind the thread it reserved');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn14_ins BEFORE INSERT ON fork_orch_plan_nodes
  WHEN NEW.review_slot IS NOT NULL AND NEW.kind <> 'review'
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N14 review_slot is only valid on review nodes');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn14_upd BEFORE UPDATE OF review_slot ON fork_orch_plan_nodes
  WHEN NEW.review_slot IS NOT NULL AND NEW.kind <> 'review'
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N14 review_slot is only valid on review nodes');
  END`,
  `CREATE UNIQUE INDEX fork_orch_plan_nodes_running_slot ON fork_orch_plan_nodes (plan_id, review_slot)
    WHERE review_slot IS NOT NULL AND status = 'running'`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn15 BEFORE UPDATE OF status ON fork_orch_plan_nodes
  WHEN NEW.status = 'done' AND OLD.status <> 'done' AND EXISTS (
    SELECT 1
    FROM fork_orch_plan_edges e
    JOIN fork_orch_plan_nodes d ON d.plan_id = e.plan_id AND d.node_id = e.depends_on
    WHERE e.plan_id = NEW.plan_id AND e.node_id = NEW.node_id AND d.status <> 'done'
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N15 cannot complete a node while a prerequisite is not done');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn16 BEFORE UPDATE OF status ON fork_orch_plan_nodes
  WHEN OLD.status = 'done' AND NEW.status <> 'done' AND EXISTS (
    SELECT 1
    FROM fork_orch_plan_edges e
    JOIN fork_orch_plan_nodes d ON d.plan_id = e.plan_id AND d.node_id = e.node_id
    WHERE e.plan_id = OLD.plan_id AND e.depends_on = OLD.node_id AND d.status IN ('running', 'done')
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N16 cannot reopen a node while a dependent is running or done');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn17_ins BEFORE INSERT ON fork_orch_plan_nodes
  WHEN NEW.attested_sha IS NOT NULL AND NOT (NEW.status = 'done' AND COALESCE(NEW.done_via, '') IN ('direct', 'report'))
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N17 attested_sha only on direct or report completion');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn17_upd BEFORE UPDATE OF status, done_via, attested_sha ON fork_orch_plan_nodes
  WHEN NEW.attested_sha IS NOT NULL AND NOT (NEW.status = 'done' AND COALESCE(NEW.done_via, '') IN ('direct', 'report'))
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N17 attested_sha only on direct or report completion');
  END`,
  `CREATE TRIGGER fork_orch_plan_stamps_ts2 BEFORE INSERT ON fork_orch_plan_stamps
  WHEN NOT EXISTS (
    SELECT 1
    FROM fork_orch_plans p
    JOIN fork_orch_plan_nodes n ON n.plan_id = p.plan_id
    WHERE p.plan_id = NEW.plan_id
      AND p.state = 'active'
      AND n.node_id = NEW.node_id
      AND n.status = 'running'
      AND n.launch_attempt_id IS NOT NULL
      AND n.worktree_path IS NOT NULL
      AND n.base_commit_sha IS NOT NULL
      AND n.launch_attempt_id = NEW.launch_attempt_id
      AND n.worktree_path = NEW.worktree_path
      AND n.base_commit_sha = NEW.base_commit_sha
      AND (
        (p.workspace_path IS NULL
          AND NEW.evidence_kind = 'commit'
          AND NEW.base_tree IS NULL
          AND NEW.verified_commit_sha IS NULL)
        OR (p.workspace_path IS NOT NULL
          AND NEW.evidence_kind = 'tree'
          AND NEW.base_tree IS NOT NULL
          AND NEW.base_tree = n.base_tree
          AND NEW.verified_commit_sha IS NOT NULL)
      )
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-S2 stamp requires active plan, matching running node and workspace-mode evidence');
  END`,
  `CREATE TRIGGER fork_orch_plan_attempts_ta1_upd BEFORE UPDATE ON fork_orch_plan_attempts
  WHEN NOT (
    OLD.ended_at IS NULL AND NEW.ended_at IS NOT NULL
    AND NEW.plan_id = OLD.plan_id
    AND NEW.node_id = OLD.node_id
    AND NEW.launch_attempt_id = OLD.launch_attempt_id
    AND NEW.owned_json = OLD.owned_json
    AND NEW.started_at = OLD.started_at
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-A1 attempts are append-only except closing an open window');
  END`,
  `CREATE TRIGGER fork_orch_plan_attempts_ta1_del BEFORE DELETE ON fork_orch_plan_attempts
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-A1 attempts cannot be deleted');
  END`,
  `CREATE TRIGGER fork_orch_plan_attempts_tc5_ins BEFORE INSERT ON fork_orch_plan_attempts
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = NEW.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C5 cannot modify attempts of an archived plan');
  END`,
  `CREATE TRIGGER fork_orch_plan_attempts_tc5_upd BEFORE UPDATE ON fork_orch_plan_attempts
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = OLD.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C5 cannot modify attempts of an archived plan');
  END`,
  `CREATE TRIGGER fork_orch_plan_attempts_tc5_del BEFORE DELETE ON fork_orch_plan_attempts
  WHEN EXISTS (SELECT 1 FROM fork_orch_plans WHERE plan_id = OLD.plan_id AND state = 'archived')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-C5 cannot modify attempts of an archived plan');
  END`,
];

const REVIEW_ROW_OK = (r: "NEW") => `(
  (${r}.review_state = 'unreviewed' AND ${r}.review_revision IS NULL)
  OR (${r}.review_state IN ('in_review', 'approved', 'owner_approved')
    AND ${r}.review_revision IS NOT NULL AND ${r}.review_revision = ${r}.structural_revision
    AND (${r}.review_state = 'owner_approved' OR ${r}.reviewer_thread_id IS NOT NULL))
)`;

export const PLAN_REVIEW_MIGRATION: ReadonlyArray<string> = [
  `ALTER TABLE fork_orch_plans ADD COLUMN structural_revision INTEGER NOT NULL DEFAULT 1`,
  `ALTER TABLE fork_orch_plans ADD COLUMN review_state TEXT NOT NULL DEFAULT 'unreviewed'
    CHECK (review_state IN ('unreviewed', 'in_review', 'approved', 'owner_approved'))`,
  `ALTER TABLE fork_orch_plans ADD COLUMN review_revision INTEGER`,
  `ALTER TABLE fork_orch_plans ADD COLUMN review_generation INTEGER NOT NULL DEFAULT 0`,
  `ALTER TABLE fork_orch_plans ADD COLUMN reviewer_thread_id TEXT
    CHECK (reviewer_thread_id IS NULL OR length(CAST(reviewer_thread_id AS BLOB)) <= ${PLAN_LIMITS.maxThreadIdBytes})`,
  `ALTER TABLE fork_orch_plans ADD COLUMN review_reason TEXT
    CHECK (review_reason IS NULL OR review_reason IN ('rejected', 'changed', 'revoked'))`,
  `ALTER TABLE fork_orch_plans ADD COLUMN review_note TEXT
    CHECK (review_note IS NULL OR length(review_note) <= ${PLAN_LIMITS.maxReviewNote})`,
  `ALTER TABLE fork_orch_plans ADD COLUMN reviewed_at TEXT`,
  `ALTER TABLE fork_orch_modes ADD COLUMN require_reviewed_plan INTEGER NOT NULL DEFAULT 0
    CHECK (require_reviewed_plan IN (0, 1))`,
  `UPDATE fork_orch_plans SET review_state = 'owner_approved', review_revision = 1,
      review_generation = 1,
      review_note = 'Approved automatically: this plan predates plan review.',
      reviewed_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    WHERE state = 'active'`,
  `CREATE TRIGGER fork_orch_plans_review_ins BEFORE INSERT ON fork_orch_plans
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: R1 review state must match its pinned revision')
    WHERE NOT COALESCE(${REVIEW_ROW_OK("NEW")}, 0);
  END`,
  `CREATE TRIGGER fork_orch_plans_review_upd BEFORE UPDATE OF
    structural_revision, review_state, review_revision, reviewer_thread_id, review_generation
    ON fork_orch_plans
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: R1 review state must match its pinned revision')
    WHERE NOT COALESCE(${REVIEW_ROW_OK("NEW")}, 0)
      OR NEW.structural_revision < OLD.structural_revision
      OR NEW.review_generation < OLD.review_generation;
  END`,
];

export const PLAN_DECISION_PREREQ_MIGRATION: ReadonlyArray<string> = [
  `DROP TRIGGER IF EXISTS fork_orch_plan_decisions_td6`,
  `DROP TRIGGER IF EXISTS fork_orch_plan_nodes_tn15`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn15 BEFORE UPDATE OF status ON fork_orch_plan_nodes
  WHEN NEW.status = 'done' AND OLD.status <> 'done'
    AND NOT (NEW.kind = 'decision' AND NEW.done_via IS 'decision')
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N15 cannot complete a node while a prerequisite is not done')
    WHERE EXISTS (
      WITH RECURSIVE prereqs(node_id, kind, status) AS (
        SELECT d.node_id, d.kind, d.status
        FROM fork_orch_plan_edges e
        JOIN fork_orch_plan_nodes d ON d.plan_id = e.plan_id AND d.node_id = e.depends_on
        WHERE e.plan_id = NEW.plan_id AND e.node_id = NEW.node_id
        UNION
        SELECT d.node_id, d.kind, d.status
        FROM prereqs p
        JOIN fork_orch_plan_edges e ON e.plan_id = NEW.plan_id AND e.node_id = p.node_id
        JOIN fork_orch_plan_nodes d ON d.plan_id = e.plan_id AND d.node_id = e.depends_on
        WHERE p.kind = 'decision'
      )
      SELECT 1 FROM prereqs WHERE status <> 'done'
    );
  END`,
];

const findPlanDdl = (migration: ReadonlyArray<string>, prefix: string): string => {
  const statement = migration.find((item) => item.startsWith(prefix));
  if (statement === undefined) {
    throw new Error(`Missing plan DDL statement for ${prefix}`);
  }
  return statement;
};

const PLAN_NODES_V15_COLUMNS = `plan_id, node_id, title, kind, status, allow_empty,
  owned_json, produces_json, consumes_json,
  launch_attempt_id, launch_count, dispatch_command_id, client_request_alias, dispatch_epoch,
  claimed_at, claim_root_head, thread_id, task_id, worktree_path, base_commit_sha, base_source,
  stamp_id, verified_head_sha, artifact_path, notes, sort_key, revision,
  created_at, updated_at, started_at, finished_at,
  last_thread_id, last_head, done_via, attested_sha, review_slot, reuse_thread_id, base_tree`;

const CROSS_TABLE_NODE_TRIGGERS: ReadonlyArray<readonly [string, string]> = [
  ["fork_orch_plans_tp4", findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plans_tp4 ")],
  [
    "fork_orch_plan_edges_te1",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_edges_te1 "),
  ],
  [
    "fork_orch_plan_edges_te3_ins",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_edges_te3_ins "),
  ],
  [
    "fork_orch_plan_edges_te3_del",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_edges_te3_del "),
  ],
  [
    "fork_orch_plan_edges_te4_ins",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_edges_te4_ins "),
  ],
  [
    "fork_orch_plan_edges_te4_del",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_edges_te4_del "),
  ],
  [
    "fork_orch_plan_findings_tf3_ins",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_findings_tf3_ins "),
  ],
  [
    "fork_orch_plan_findings_tf3_upd",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_findings_tf3_upd "),
  ],
  [
    "fork_orch_plan_findings_tf8_ins",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_findings_tf8_ins "),
  ],
  [
    "fork_orch_plan_findings_tf8_upd",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_findings_tf8_upd "),
  ],
  [
    "fork_orch_plan_decisions_td3",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_td3 "),
  ],
  [
    "fork_orch_plan_decisions_td4",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_td4 "),
  ],
  [
    "fork_orch_plan_stamps_ts2",
    findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_stamps_ts2 "),
  ],
];

const ARCHIVED_CHILD_TRIGGERS: ReadonlyArray<readonly [string, string]> = [
  [
    "fork_orch_plan_edges_tc2_ins",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_edges_tc2_ins "),
  ],
  [
    "fork_orch_plan_edges_tc2_upd",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_edges_tc2_upd "),
  ],
  [
    "fork_orch_plan_edges_tc2_del",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_edges_tc2_del "),
  ],
  [
    "fork_orch_plan_findings_tc3_ins",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_findings_tc3_ins "),
  ],
  [
    "fork_orch_plan_findings_tc3_upd",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_findings_tc3_upd "),
  ],
  [
    "fork_orch_plan_findings_tc3_del",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_findings_tc3_del "),
  ],
  [
    "fork_orch_plan_decisions_tc4_ins",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_tc4_ins "),
  ],
  [
    "fork_orch_plan_decisions_tc4_upd",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_tc4_upd "),
  ],
  [
    "fork_orch_plan_decisions_tc4_del",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_tc4_del "),
  ],
];

export const PLAN_NODES_V15_MIGRATION: ReadonlyArray<string> = [
  ...CROSS_TABLE_NODE_TRIGGERS.map(([name]) => `DROP TRIGGER IF EXISTS ${name}`),
  ...ARCHIVED_CHILD_TRIGGERS.map(([name]) => `DROP TRIGGER IF EXISTS ${name}`),
  `CREATE TABLE fork_orch_plan_nodes_v15 (
    plan_id              TEXT NOT NULL REFERENCES fork_orch_plans (plan_id),
    node_id              TEXT NOT NULL CHECK (node_id GLOB '[a-z0-9]*' AND node_id NOT GLOB '*[^a-z0-9-]*' AND length(node_id) <= 48),
    title                TEXT NOT NULL CHECK (length(title) BETWEEN 1 AND 80),
    kind                 TEXT NOT NULL CHECK (kind IN ('seam','lane','build','review','decision')),
    status               TEXT NOT NULL CHECK (status IN ('pending','running','done','failed','blocked')),
    allow_empty          INTEGER NOT NULL DEFAULT 0 CHECK (allow_empty IN (0,1)),
    owned_json           TEXT NOT NULL DEFAULT '[]' CHECK (length(owned_json) <= 24000),
    produces_json        TEXT NOT NULL DEFAULT '[]' CHECK (length(produces_json) <= 6000),
    consumes_json        TEXT NOT NULL DEFAULT '[]' CHECK (length(consumes_json) <= 6000),
    launch_attempt_id    TEXT CHECK (launch_attempt_id IS NULL OR (launch_attempt_id GLOB 'la_*' AND length(launch_attempt_id) <= 40)),
    launch_count         INTEGER NOT NULL DEFAULT 0 CHECK (launch_count BETWEEN 0 AND 20),
    dispatch_command_id  TEXT CHECK (dispatch_command_id IS NULL OR length(dispatch_command_id) <= 400),
    client_request_alias TEXT CHECK (client_request_alias IS NULL OR length(client_request_alias) <= 256),
    dispatch_epoch       INTEGER NOT NULL DEFAULT 0,
    claimed_at           TEXT,
    claim_root_head      TEXT CHECK (claim_root_head IS NULL OR (length(claim_root_head) IN (40,64) AND claim_root_head NOT GLOB '*[^0-9a-f]*')),
    thread_id            TEXT,
    task_id              TEXT,
    worktree_path        TEXT CHECK (worktree_path IS NULL OR length(worktree_path) <= 1024),
    base_commit_sha      TEXT CHECK (base_commit_sha IS NULL OR (length(base_commit_sha) IN (40,64) AND base_commit_sha NOT GLOB '*[^0-9a-f]*')),
    base_source          TEXT CHECK (base_source IN ('prepared','manual','unknown')),
    stamp_id             INTEGER,
    verified_head_sha    TEXT CHECK (verified_head_sha IS NULL OR (length(verified_head_sha) IN (40,64) AND verified_head_sha NOT GLOB '*[^0-9a-f]*')),
    artifact_path        TEXT CHECK (artifact_path IS NULL OR length(artifact_path) <= 100),
    notes                TEXT CHECK (notes IS NULL OR length(notes) <= 1000),
    sort_key             INTEGER NOT NULL,
    revision             INTEGER NOT NULL,
    created_at           TEXT NOT NULL,
    updated_at           TEXT NOT NULL,
    started_at           TEXT,
    finished_at          TEXT,
    last_thread_id       TEXT,
    last_head            TEXT,
    done_via             TEXT CHECK (done_via IS NULL OR done_via IN ('verify','report','direct','decision')),
    attested_sha         TEXT ${shaColumnCheck("attested_sha")},
    review_slot          TEXT CHECK (review_slot IS NULL OR (length(review_slot) BETWEEN 1 AND 48 AND review_slot NOT GLOB '*[^a-z0-9._:-]*')),
    reuse_thread_id      TEXT,
    base_tree            TEXT ${shaColumnCheck("base_tree")},
    PRIMARY KEY (plan_id, node_id),
    FOREIGN KEY (plan_id, node_id, stamp_id) REFERENCES fork_orch_plan_stamps (plan_id, node_id, stamp_id),
    CHECK (kind NOT IN ('review','decision') OR owned_json = '[]'),
    CHECK (kind <> 'decision' OR (status IN ('pending','done') AND launch_attempt_id IS NULL AND thread_id IS NULL)),
    CHECK (status <> 'running' OR launch_attempt_id IS NOT NULL),
    CHECK ((launch_attempt_id IS NULL) = (claimed_at IS NULL)),
    CHECK (launch_attempt_id IS NULL OR status IN ('running','done','failed','blocked')),
    CHECK (
      (base_source IS NULL AND base_commit_sha IS NULL)
      OR (base_source = 'unknown' AND base_commit_sha IS NULL)
      OR (base_source IN ('prepared','manual') AND base_commit_sha IS NOT NULL)
    ),
    CHECK ((stamp_id IS NULL) = (verified_head_sha IS NULL))
  )`,
  `INSERT INTO fork_orch_plan_nodes_v15 (${PLAN_NODES_V15_COLUMNS})
    SELECT ${PLAN_NODES_V15_COLUMNS} FROM fork_orch_plan_nodes`,
  `DROP TABLE fork_orch_plan_nodes`,
  `ALTER TABLE fork_orch_plan_nodes_v15 RENAME TO fork_orch_plan_nodes`,
  findPlanDdl(PLAN_MIGRATION, "CREATE INDEX fork_orch_plan_nodes_running "),
  findPlanDdl(PLAN_MIGRATION, "CREATE INDEX fork_orch_plan_nodes_thread "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE UNIQUE INDEX fork_orch_plan_nodes_running_slot "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn1 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn2 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn3 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn4 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn5 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn6 "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn7 "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn8 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn10 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn11 "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn12 "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn13 "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn14_ins "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn14_upd "),
  findPlanDdl(PLAN_DECISION_PREREQ_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn15 "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn16 "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn17_ins "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn17_upd "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tc1_ins "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tc1_upd "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tc1_del "),
  ...CROSS_TABLE_NODE_TRIGGERS.map(([, ddl]) => ddl),
  ...ARCHIVED_CHILD_TRIGGERS.map(([, ddl]) => ddl),
];

const PLAN_DECISIONS_V15_COLUMNS = `plan_id, decision_id, node_id, question, options_json, linked_json, status,
  answer, option_id, deferred_json, resolved_by, resolved_at,
  created_by, revision, created_at, updated_at`;

const CROSS_TABLE_DECISION_TRIGGERS: ReadonlyArray<readonly [string, string]> = [
  ["fork_orch_plans_tp4", findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plans_tp4 ")],
  [
    "fork_orch_plan_nodes_tn4",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn4 "),
  ],
  [
    "fork_orch_plan_edges_te1",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_edges_te1 "),
  ],
  [
    "fork_orch_plan_edges_te4_ins",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_edges_te4_ins "),
  ],
  [
    "fork_orch_plan_edges_te4_del",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_edges_te4_del "),
  ],
  [
    "fork_orch_plan_findings_tf5",
    findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_findings_tf5 "),
  ],
];

export const PLAN_DECISIONS_V16_MIGRATION: ReadonlyArray<string> = [
  ...CROSS_TABLE_DECISION_TRIGGERS.map(([name]) => `DROP TRIGGER IF EXISTS ${name}`),
  `CREATE TABLE fork_orch_plan_decisions_v16 (
    plan_id                TEXT NOT NULL REFERENCES fork_orch_plans (plan_id),
    decision_id            TEXT NOT NULL CHECK (decision_id GLOB 'D[1-9]*' AND decision_id NOT GLOB 'D*[^0-9]*' AND length(decision_id) <= 6),
    node_id                TEXT NOT NULL,
    question               TEXT NOT NULL CHECK (length(question) BETWEEN 1 AND 800),
    options_json           TEXT NOT NULL DEFAULT '[]' CHECK (length(options_json) <= 6400),
    linked_json            TEXT NOT NULL DEFAULT '[]' CHECK (length(linked_json) <= 200),
    status                 TEXT NOT NULL CHECK (status IN ('pending','resolved')),
    answer                 TEXT CHECK (answer IS NULL OR length(answer) BETWEEN 1 AND 2000),
    option_id              TEXT,
    deferred_json          TEXT NOT NULL DEFAULT '[]',
    resolved_by            TEXT,
    resolved_at            TEXT,
    created_by             TEXT NOT NULL,
    revision               INTEGER NOT NULL,
    created_at             TEXT NOT NULL,
    updated_at             TEXT NOT NULL,
    context                TEXT CHECK (context IS NULL OR length(context) <= 1200),
    supersedes_decision_id TEXT,
    PRIMARY KEY (plan_id, decision_id),
    UNIQUE (plan_id, node_id),
    FOREIGN KEY (plan_id, node_id) REFERENCES fork_orch_plan_nodes (plan_id, node_id),
    FOREIGN KEY (plan_id, supersedes_decision_id) REFERENCES fork_orch_plan_decisions (plan_id, decision_id),
    CHECK ((status = 'resolved') = (answer IS NOT NULL AND resolved_by IS NOT NULL AND resolved_at IS NOT NULL)),
    CHECK (status = 'resolved' OR (option_id IS NULL AND deferred_json = '[]')),
    CHECK (supersedes_decision_id IS NULL OR supersedes_decision_id <> decision_id)
  )`,
  `INSERT INTO fork_orch_plan_decisions_v16 (${PLAN_DECISIONS_V15_COLUMNS})
    SELECT ${PLAN_DECISIONS_V15_COLUMNS} FROM fork_orch_plan_decisions`,
  `DROP TABLE fork_orch_plan_decisions`,
  `ALTER TABLE fork_orch_plan_decisions_v16 RENAME TO fork_orch_plan_decisions`,
  findPlanDdl(PLAN_MIGRATION, "CREATE INDEX fork_orch_plan_decisions_pending "),
  `CREATE TRIGGER fork_orch_plan_decisions_td1 BEFORE UPDATE OF plan_id, decision_id, node_id, question, options_json, linked_json, created_by, created_at, context, supersedes_decision_id ON fork_orch_plan_decisions
  WHEN NEW.plan_id IS NOT OLD.plan_id
    OR NEW.decision_id IS NOT OLD.decision_id
    OR NEW.node_id IS NOT OLD.node_id
    OR NEW.question IS NOT OLD.question
    OR NEW.options_json IS NOT OLD.options_json
    OR NEW.linked_json IS NOT OLD.linked_json
    OR NEW.created_by IS NOT OLD.created_by
    OR NEW.created_at IS NOT OLD.created_at
    OR NEW.context IS NOT OLD.context
    OR NEW.supersedes_decision_id IS NOT OLD.supersedes_decision_id
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-D1 decision definition fields are immutable');
  END`,
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_td2 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_td3 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_td4 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_td5 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_tc4_ins "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_tc4_upd "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_tc4_del "),
  ...CROSS_TABLE_DECISION_TRIGGERS.map(([, ddl]) => ddl),
  `ALTER TABLE fork_orch_plan_nodes ADD COLUMN spec TEXT CHECK (spec IS NULL OR length(spec) <= 1000)`,
  `DROP TRIGGER IF EXISTS fork_orch_plan_nodes_tc1_upd`,
  `DROP TRIGGER IF EXISTS fork_orch_plan_nodes_tn8`,
  `UPDATE fork_orch_plan_nodes SET spec = notes WHERE notes IS NOT NULL`,
  `UPDATE fork_orch_plan_nodes SET notes = NULL WHERE status IN ('pending', 'running') AND launch_count = 0`,
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tc1_upd "),
  `CREATE TRIGGER fork_orch_plan_nodes_tn8 BEFORE UPDATE ON fork_orch_plan_nodes
  WHEN OLD.status = 'done' AND NEW.status = 'done' AND (
    NEW.stamp_id IS NOT OLD.stamp_id
    OR NEW.verified_head_sha IS NOT OLD.verified_head_sha
    OR NEW.base_commit_sha IS NOT OLD.base_commit_sha
    OR NEW.base_source IS NOT OLD.base_source
    OR NEW.launch_attempt_id IS NOT OLD.launch_attempt_id
    OR NEW.thread_id IS NOT OLD.thread_id
    OR NEW.worktree_path IS NOT OLD.worktree_path
    OR NEW.owned_json IS NOT OLD.owned_json
    OR NEW.produces_json IS NOT OLD.produces_json
    OR NEW.consumes_json IS NOT OLD.consumes_json
    OR NEW.done_via IS NOT OLD.done_via
    OR NEW.attested_sha IS NOT OLD.attested_sha
    OR NEW.review_slot IS NOT OLD.review_slot
    OR NEW.base_tree IS NOT OLD.base_tree
    OR NEW.reuse_thread_id IS NOT OLD.reuse_thread_id
    OR NEW.spec IS NOT OLD.spec
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N8 done node evidence and contract fields are immutable');
  END`,
];

export const PLAN_EXCLUSIVE_RESOURCE_MIGRATION: ReadonlyArray<string> = [
  `ALTER TABLE fork_orch_plan_nodes ADD COLUMN exclusive_resource TEXT
    CHECK (exclusive_resource IS NULL OR (length(exclusive_resource) BETWEEN 1 AND 48 AND exclusive_resource NOT GLOB '*[^a-z0-9._:-]*'))`,
  `CREATE UNIQUE INDEX fork_orch_plan_nodes_running_resource ON fork_orch_plan_nodes (plan_id, exclusive_resource)
    WHERE exclusive_resource IS NOT NULL AND status = 'running'`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn18_ins BEFORE INSERT ON fork_orch_plan_nodes
  WHEN NEW.exclusive_resource IS NOT NULL AND NEW.kind = 'decision'
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N18 exclusive_resource is not valid on decision nodes');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn18_upd BEFORE UPDATE OF exclusive_resource ON fork_orch_plan_nodes
  WHEN NEW.exclusive_resource IS NOT NULL AND NEW.kind = 'decision'
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N18 exclusive_resource is not valid on decision nodes');
  END`,
  `DROP TRIGGER IF EXISTS fork_orch_plan_nodes_tn8`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn8 BEFORE UPDATE ON fork_orch_plan_nodes
  WHEN OLD.status = 'done' AND NEW.status = 'done' AND (
    NEW.stamp_id IS NOT OLD.stamp_id
    OR NEW.verified_head_sha IS NOT OLD.verified_head_sha
    OR NEW.base_commit_sha IS NOT OLD.base_commit_sha
    OR NEW.base_source IS NOT OLD.base_source
    OR NEW.launch_attempt_id IS NOT OLD.launch_attempt_id
    OR NEW.thread_id IS NOT OLD.thread_id
    OR NEW.worktree_path IS NOT OLD.worktree_path
    OR NEW.owned_json IS NOT OLD.owned_json
    OR NEW.produces_json IS NOT OLD.produces_json
    OR NEW.consumes_json IS NOT OLD.consumes_json
    OR NEW.done_via IS NOT OLD.done_via
    OR NEW.attested_sha IS NOT OLD.attested_sha
    OR NEW.review_slot IS NOT OLD.review_slot
    OR NEW.base_tree IS NOT OLD.base_tree
    OR NEW.reuse_thread_id IS NOT OLD.reuse_thread_id
    OR NEW.spec IS NOT OLD.spec
    OR NEW.exclusive_resource IS NOT OLD.exclusive_resource
  )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N8 done node evidence and contract fields are immutable');
  END`,
];

const PLAN_NODES_V22_COLUMNS = `${PLAN_NODES_V15_COLUMNS}, spec, exclusive_resource`;

export const PLAN_SCALE_V24_MIGRATION: ReadonlyArray<string> = [
  ...CROSS_TABLE_NODE_TRIGGERS.map(([name]) => `DROP TRIGGER IF EXISTS ${name}`),
  ...ARCHIVED_CHILD_TRIGGERS.map(([name]) => `DROP TRIGGER IF EXISTS ${name}`),
  `CREATE TABLE fork_orch_plan_nodes_v23 (
    plan_id              TEXT NOT NULL REFERENCES fork_orch_plans (plan_id),
    node_id              TEXT NOT NULL CHECK (node_id GLOB '[a-z0-9]*' AND node_id NOT GLOB '*[^a-z0-9-]*' AND length(node_id) <= 48),
    title                TEXT NOT NULL CHECK (length(title) BETWEEN 1 AND 80),
    kind                 TEXT NOT NULL CHECK (kind IN ('seam','lane','build','review','decision','hotfix','milestone')),
    status               TEXT NOT NULL CHECK (status IN ('pending','running','done','failed','blocked')),
    allow_empty          INTEGER NOT NULL DEFAULT 0 CHECK (allow_empty IN (0,1)),
    owned_json           TEXT NOT NULL DEFAULT '[]' CHECK (length(owned_json) <= 24000),
    produces_json        TEXT NOT NULL DEFAULT '[]' CHECK (length(produces_json) <= 6000),
    consumes_json        TEXT NOT NULL DEFAULT '[]' CHECK (length(consumes_json) <= 6000),
    launch_attempt_id    TEXT CHECK (launch_attempt_id IS NULL OR (launch_attempt_id GLOB 'la_*' AND length(launch_attempt_id) <= 40)),
    launch_count         INTEGER NOT NULL DEFAULT 0 CHECK (launch_count BETWEEN 0 AND 20),
    dispatch_command_id  TEXT CHECK (dispatch_command_id IS NULL OR length(dispatch_command_id) <= 400),
    client_request_alias TEXT CHECK (client_request_alias IS NULL OR length(client_request_alias) <= 256),
    dispatch_epoch       INTEGER NOT NULL DEFAULT 0,
    claimed_at           TEXT,
    claim_root_head      TEXT CHECK (claim_root_head IS NULL OR (length(claim_root_head) IN (40,64) AND claim_root_head NOT GLOB '*[^0-9a-f]*')),
    thread_id            TEXT,
    task_id              TEXT,
    worktree_path        TEXT CHECK (worktree_path IS NULL OR length(worktree_path) <= 1024),
    base_commit_sha      TEXT CHECK (base_commit_sha IS NULL OR (length(base_commit_sha) IN (40,64) AND base_commit_sha NOT GLOB '*[^0-9a-f]*')),
    base_source          TEXT CHECK (base_source IN ('prepared','manual','unknown')),
    stamp_id             INTEGER,
    verified_head_sha    TEXT CHECK (verified_head_sha IS NULL OR (length(verified_head_sha) IN (40,64) AND verified_head_sha NOT GLOB '*[^0-9a-f]*')),
    artifact_path        TEXT CHECK (artifact_path IS NULL OR length(artifact_path) <= 100),
    notes                TEXT CHECK (notes IS NULL OR length(notes) <= 1000),
    sort_key             INTEGER NOT NULL,
    revision             INTEGER NOT NULL,
    created_at           TEXT NOT NULL,
    updated_at           TEXT NOT NULL,
    started_at           TEXT,
    finished_at          TEXT,
    last_thread_id       TEXT,
    last_head            TEXT,
    done_via             TEXT CHECK (done_via IS NULL OR done_via IN ('verify','report','direct','decision')),
    attested_sha         TEXT ${shaColumnCheck("attested_sha")},
    review_slot          TEXT CHECK (review_slot IS NULL OR (length(review_slot) BETWEEN 1 AND 48 AND review_slot NOT GLOB '*[^a-z0-9._:-]*')),
    reuse_thread_id      TEXT,
    base_tree            TEXT ${shaColumnCheck("base_tree")},
    spec                 TEXT CHECK (spec IS NULL OR length(spec) <= 1000),
    exclusive_resource   TEXT CHECK (exclusive_resource IS NULL OR (length(exclusive_resource) BETWEEN 1 AND 48 AND exclusive_resource NOT GLOB '*[^a-z0-9._:-]*')),
    review_pending       INTEGER NOT NULL DEFAULT 0 CHECK (review_pending IN (0, 1)),
    compacted_into       TEXT,
    PRIMARY KEY (plan_id, node_id),
    FOREIGN KEY (plan_id, node_id, stamp_id) REFERENCES fork_orch_plan_stamps (plan_id, node_id, stamp_id),
    CHECK (kind NOT IN ('review','decision','milestone') OR owned_json = '[]'),
    CHECK (kind <> 'decision' OR (status IN ('pending','done') AND launch_attempt_id IS NULL AND thread_id IS NULL)),
    CHECK (kind <> 'milestone' OR (launch_attempt_id IS NULL AND thread_id IS NULL AND produces_json = '[]' AND consumes_json = '[]')),
    CHECK (compacted_into IS NULL OR (status = 'done' AND kind <> 'milestone')),
    CHECK (status <> 'running' OR launch_attempt_id IS NOT NULL),
    CHECK ((launch_attempt_id IS NULL) = (claimed_at IS NULL)),
    CHECK (launch_attempt_id IS NULL OR status IN ('running','done','failed','blocked')),
    CHECK (
      (base_source IS NULL AND base_commit_sha IS NULL)
      OR (base_source = 'unknown' AND base_commit_sha IS NULL)
      OR (base_source IN ('prepared','manual') AND base_commit_sha IS NOT NULL)
    ),
    CHECK ((stamp_id IS NULL) = (verified_head_sha IS NULL))
  )`,
  `INSERT INTO fork_orch_plan_nodes_v23 (${PLAN_NODES_V22_COLUMNS}, review_pending, compacted_into)
    SELECT ${PLAN_NODES_V22_COLUMNS},
      CASE WHEN n.kind IN ('seam','lane','build') AND n.status <> 'done' AND NOT EXISTS (
        SELECT 1 FROM fork_orch_plans p
        WHERE p.plan_id = n.plan_id AND p.review_state IN ('approved','owner_approved')
          AND p.review_revision = p.structural_revision
      ) THEN 1 ELSE 0 END,
      NULL
    FROM fork_orch_plan_nodes n`,
  `DROP TABLE fork_orch_plan_nodes`,
  `ALTER TABLE fork_orch_plan_nodes_v23 RENAME TO fork_orch_plan_nodes`,
  findPlanDdl(PLAN_MIGRATION, "CREATE INDEX fork_orch_plan_nodes_running "),
  findPlanDdl(PLAN_MIGRATION, "CREATE INDEX fork_orch_plan_nodes_thread "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE UNIQUE INDEX fork_orch_plan_nodes_running_slot "),
  findPlanDdl(
    PLAN_EXCLUSIVE_RESOURCE_MIGRATION,
    "CREATE UNIQUE INDEX fork_orch_plan_nodes_running_resource ",
  ),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn1 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn2 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn3 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn4 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn5 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn6 "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn7 "),
  findPlanDdl(PLAN_EXCLUSIVE_RESOURCE_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn8 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn10 "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn11 "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn12 "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn13 "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn14_ins "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn14_upd "),
  findPlanDdl(PLAN_DECISION_PREREQ_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn15 "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn16 "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn17_ins "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn17_upd "),
  findPlanDdl(PLAN_EXCLUSIVE_RESOURCE_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn18_ins "),
  findPlanDdl(PLAN_EXCLUSIVE_RESOURCE_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn18_upd "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tc1_ins "),
  findPlanDdl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tc1_upd "),
  findPlanDdl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tc1_del "),
  `CREATE UNIQUE INDEX fork_orch_plan_nodes_milestone ON fork_orch_plan_nodes (plan_id) WHERE kind = 'milestone'`,
  `CREATE INDEX fork_orch_plan_nodes_live ON fork_orch_plan_nodes (plan_id) WHERE compacted_into IS NULL`,
  `CREATE INDEX fork_orch_plan_findings_active
    ON fork_orch_plan_findings (plan_id, CAST(substr(finding_id, 2) AS INTEGER) ASC)
    WHERE status IN ('open', 'assigned')`,
  `CREATE INDEX fork_orch_plan_findings_closed_node
    ON fork_orch_plan_findings (plan_id, node_id, CAST(substr(finding_id, 2) AS INTEGER) DESC)
    WHERE status NOT IN ('open', 'assigned')`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn19 BEFORE UPDATE OF compacted_into ON fork_orch_plan_nodes
  WHEN OLD.compacted_into IS NOT NULL
    OR NEW.compacted_into IS NULL
    OR NOT EXISTS (
      SELECT 1 FROM fork_orch_plan_nodes m
      WHERE m.plan_id = NEW.plan_id AND m.node_id = NEW.compacted_into
        AND m.kind = 'milestone' AND m.status = 'done'
    )
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N19 compacted_into is set once, to a done milestone of the same plan');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn20 BEFORE INSERT ON fork_orch_plan_nodes
  WHEN NEW.compacted_into IS NOT NULL
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N20 cannot insert pre-compacted node');
  END`,
  `CREATE TRIGGER fork_orch_plan_nodes_tn21 BEFORE UPDATE OF status ON fork_orch_plan_nodes
  WHEN OLD.kind = 'milestone' AND OLD.status = 'done' AND NEW.status <> 'done'
  BEGIN
    SELECT RAISE(ABORT, 'plan invariant: T-N21 cannot reopen completed milestone');
  END`,
  `ALTER TABLE fork_orch_plans ADD COLUMN compacted_count INTEGER NOT NULL DEFAULT 0`,
  `CREATE TABLE fork_orch_plan_landed_interfaces (
    plan_id          TEXT NOT NULL REFERENCES fork_orch_plans (plan_id) ON DELETE CASCADE,
    interface_name   TEXT NOT NULL,
    producer_node_id TEXT NOT NULL,
    PRIMARY KEY (plan_id, interface_name, producer_node_id)
  )`,
  ...CROSS_TABLE_NODE_TRIGGERS.map(([, ddl]) => ddl),
  ...ARCHIVED_CHILD_TRIGGERS.map(([, ddl]) => ddl),
];

export const REVIEW_EXEMPT_KINDS: ReadonlySet<PlanNodeKind> = new Set([
  "review",
  "decision",
  "hotfix",
  "milestone",
]);

export function isNodeApproved(node: {
  readonly kind: PlanNodeKind;
  readonly reviewPending: boolean;
}): boolean {
  return REVIEW_EXEMPT_KINDS.has(node.kind) || !node.reviewPending;
}

export class PlanFindingsLimitExceeded extends Schema.TaggedError<PlanFindingsLimitExceeded>()(
  "PlanFindingsLimitExceeded",
  {
    activeCount: Schema.Int,
    reactivatingCount: Schema.Int,
    limit: Schema.Int,
  },
) {}

const isPlanFindingsLimitExceeded = Schema.is(PlanFindingsLimitExceeded);

export const planFindingsLimitOf = (error: OrchStoreError): PlanFindingsLimitExceeded | null =>
  isPlanFindingsLimitExceeded(error.cause) ? error.cause : null;

export type PlanDoneVia = "verify" | "report" | "direct" | "decision";

export type PlanEvidenceKind = "commit" | "tree";

export interface PlanRow {
  readonly planId: string;
  readonly rootThreadId: string;
  readonly title: string;
  readonly state: PlanState;
  readonly archiveReason: PlanArchiveReason | null;
  readonly policy: Policy;
  readonly policyRevision: number;
  readonly nextFinding: number;
  readonly nextDecision: number;
  readonly revision: number;
  readonly createdBy: string;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly archivedAt: string | null;
  readonly workspacePath: string | null;
  readonly workspaceCommonDir: string | null;
  readonly ambientFiles: ReadonlyArray<string>;
  readonly structuralRevision: number;
  readonly reviewState: PlanReviewState;
  readonly reviewRevision: number | null;
  readonly reviewGeneration: number;
  readonly reviewerThreadId: string | null;
  readonly reviewReason: PlanReviewReason | null;
  readonly reviewNote: string | null;
  readonly reviewedAt: string | null;
}

export type PlanReviewReason = NonNullable<PlanReviewView["reason"]>;

export const isPlanApproved = (
  plan: Pick<PlanRow, "reviewState" | "reviewRevision" | "structuralRevision">,
): boolean =>
  (plan.reviewState === "approved" || plan.reviewState === "owner_approved") &&
  plan.reviewRevision === plan.structuralRevision;

export const reviewViewOf = (plan: PlanRow): PlanReviewView => ({
  state: plan.reviewState,
  structuralRevision: plan.structuralRevision,
  reviewRevision: plan.reviewRevision,
  reviewGeneration: plan.reviewGeneration,
  reviewerThreadId: plan.reviewerThreadId,
  reason: plan.reviewReason,
  note: plan.reviewNote,
  reviewedAt: plan.reviewedAt,
});

export interface PlanNodeRow {
  readonly planId: string;
  readonly nodeId: string;
  readonly title: string;
  readonly kind: PlanNodeKind;
  readonly status: PlanNodeStatus;
  readonly allowEmpty: boolean;
  readonly ownedFiles: ReadonlyArray<string>;
  readonly produces: ReadonlyArray<string>;
  readonly consumes: ReadonlyArray<string>;
  readonly launchAttemptId: string | null;
  readonly launchCount: number;
  readonly dispatchCommandId: string | null;
  readonly clientRequestAlias: string | null;
  readonly dispatchEpoch: number;
  readonly claimedAt: string | null;
  readonly claimRootHead: string | null;
  readonly threadId: string | null;
  readonly lastThreadId: string | null;
  readonly lastHead: string | null;
  readonly taskId: string | null;
  readonly worktreePath: string | null;
  readonly baseCommitSha: string | null;
  readonly baseSource: PlanBaseSource | null;
  readonly stampId: number | null;
  readonly verifiedHeadSha: string | null;
  readonly doneVia: PlanDoneVia | null;
  readonly attestedSha: string | null;
  readonly reviewSlot: string | null;
  readonly exclusiveResource: string | null;
  readonly reuseThreadId: string | null;
  readonly baseTree: string | null;
  readonly artifactPath: string | null;
  readonly notes: string | null;
  readonly spec: string | null;
  readonly sortKey: number;
  readonly revision: number;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly startedAt: string | null;
  readonly finishedAt: string | null;
  readonly reviewPending: boolean;
  readonly compactedInto: string | null;
}

export interface PlanEdgeRow {
  readonly planId: string;
  readonly nodeId: string;
  readonly dependsOn: string;
}

export interface PlanFindingRow {
  readonly planId: string;
  readonly findingId: string;
  readonly source: string;
  readonly severity: PlanFindingSeverity;
  readonly summary: string;
  readonly nodeId: string | null;
  readonly status: PlanFindingStatus;
  readonly deferredBy: string | null;
  readonly note: string | null;
  readonly createdBy: string;
  readonly closedBy: string | null;
  readonly revision: number;
  readonly createdAt: string;
  readonly updatedAt: string;
}

export interface PlanDecisionRow {
  readonly planId: string;
  readonly decisionId: string;
  readonly nodeId: string;
  readonly question: string;
  readonly options: ReadonlyArray<DecisionOption>;
  readonly linkedFindingIds: ReadonlyArray<string>;
  readonly status: PlanDecisionStatus;
  readonly answer: string | null;
  readonly optionId: string | null;
  readonly deferredFindingIds: ReadonlyArray<string>;
  readonly resolvedBy: string | null;
  readonly resolvedAt: string | null;
  readonly createdBy: string;
  readonly revision: number;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly context: string | null;
  readonly supersedesDecisionId: string | null;
}

export interface PlanStampRow {
  readonly planId: string;
  readonly nodeId: string;
  readonly stampId: number;
  readonly launchAttemptId: string;
  readonly worktreePath: string;
  readonly baseCommitSha: string;
  readonly verifiedHeadSha: string;
  readonly diffHash: string;
  readonly policyRevision: number;
  readonly changedCount: number;
  readonly statsJson: string;
  readonly verifiedBy: string;
  readonly verifiedAt: string;
  readonly evidenceKind: PlanEvidenceKind;
  readonly baseTree: string | null;
  readonly verifiedCommitSha: string | null;
}

export interface PlanAttemptRow {
  readonly planId: string;
  readonly nodeId: string;
  readonly launchAttemptId: string;
  readonly ownedFiles: ReadonlyArray<string>;
  readonly startedAt: string;
  readonly endedAt: string | null;
}

export interface PendingDecisionHold {
  readonly planId: string;
  readonly decisionId: string;
  readonly nodeId: string;
  readonly rootThreadId: string;
  readonly question: string;
  readonly createdAt: string;
  readonly prerequisitesPending: number;
}

export interface PlanBoundThread {
  readonly planId: string;
  readonly nodeId: string;
  readonly rootThreadId: string;
  readonly threadId: string;
}

export interface PlanSnapshot {
  readonly plan: PlanRow;
  readonly nodes: ReadonlyArray<PlanNodeRow>;
  readonly edges: ReadonlyArray<PlanEdgeRow>;
  readonly findings: ReadonlyArray<PlanFindingRow>;
  readonly decisions: ReadonlyArray<PlanDecisionRow>;
  readonly stamps: ReadonlyArray<PlanStampRow>;
  readonly endedNodeIds: ReadonlySet<string>;
  readonly compactedCount: number;
  readonly landedInterfaces: ReadonlyArray<string>;
  readonly landedProducers: ReadonlyMap<string, ReadonlyArray<string>>;
}

export interface PlanNodeCreateInput {
  readonly nodeId: string;
  readonly title: string;
  readonly kind: PlanNodeKind;
  readonly allowEmpty?: boolean | undefined;
  readonly ownedFiles?: ReadonlyArray<string> | undefined;
  readonly produces?: ReadonlyArray<string> | undefined;
  readonly consumes?: ReadonlyArray<string> | undefined;
  readonly artifactPath?: string | null | undefined;
  readonly notes?: string | null | undefined;
  readonly spec?: string | null | undefined;
  readonly sortKey?: number | undefined;
  readonly reviewSlot?: string | null | undefined;
  readonly exclusiveResource?: string | null | undefined;
  readonly reviewPending?: boolean | undefined;
}

export interface PlanInitInput {
  readonly planId: string;
  readonly rootThreadId: string;
  readonly title: string;
  readonly createdBy: string;
  readonly policy?: Policy | undefined;
  readonly workspacePath?: string | null | undefined;
  readonly workspaceCommonDir?: string | null | undefined;
  readonly ambientFiles?: ReadonlyArray<string> | undefined;
  readonly nodes?:
    | ReadonlyArray<PlanNodeCreateInput & { readonly done?: boolean | undefined }>
    | undefined;
  readonly edges?:
    | ReadonlyArray<{ readonly nodeId: string; readonly dependsOn: string }>
    | undefined;
}

export interface PlanReplaceInput extends PlanInitInput {
  readonly abandonReason?: string | undefined;
}

export interface PlanNodePatchInput {
  readonly title?: string | undefined;
  readonly allowEmpty?: boolean | undefined;
  readonly ownedFiles?: ReadonlyArray<string> | undefined;
  readonly produces?: ReadonlyArray<string> | undefined;
  readonly consumes?: ReadonlyArray<string> | undefined;
  readonly artifactPath?: string | null | undefined;
  readonly notes?: string | null | undefined;
  readonly spec?: string | null | undefined;
  readonly sortKey?: number | undefined;
  readonly reviewSlot?: string | null | undefined;
  readonly exclusiveResource?: string | null | undefined;
  readonly amendAttemptId?: string | undefined;
  readonly expectedStatus?: PlanNodeStatus | undefined;
  readonly expectedAttemptId?: string | null | undefined;
  readonly expectedEpoch?: number | undefined;
}

export type ShapeWrite =
  | {
      readonly kind: "insertNode";
      readonly input: PlanNodeCreateInput;
      readonly deps: ReadonlyArray<string>;
      readonly opIndex: number;
      readonly opPrefix?: string | undefined;
    }
  | {
      readonly kind: "patchNode";
      readonly nodeId: string;
      readonly patch: PlanNodePatchInput;
      readonly deps?: ReadonlyArray<string> | undefined;
      readonly opIndex: number;
      readonly opPrefix?: string | undefined;
    }
  | {
      readonly kind: "removeNode";
      readonly nodeId: string;
      readonly opIndex: number;
      readonly opPrefix?: string | undefined;
    };

export interface ShapeApplyInput {
  readonly writes: ReadonlyArray<ShapeWrite>;
  readonly structural: boolean;
  readonly reviewDelta?: ReadonlySet<string> | undefined;
}

export interface PlanCompactInput {
  readonly nodeIds?: ReadonlyArray<string> | undefined;
  readonly note?: string | undefined;
  readonly at?: string | undefined;
}

export interface PlanCompactResult {
  readonly milestone: PlanNodeRow | null;
  readonly compactedIds: ReadonlyArray<string>;
  readonly compactedCount: number;
  readonly planRevision: number;
  readonly invalidIds?: ReadonlyArray<string>;
}

export interface PlanFindingsQuery {
  readonly statuses?: ReadonlyArray<PlanFindingStatus> | undefined;
  readonly nodeId?: string | undefined;
  readonly severity?: PlanFindingSeverity | undefined;
  readonly afterNumber?: number | undefined;
  readonly limit: number;
}

export interface PlanFindingsPage {
  readonly findings: ReadonlyArray<PlanFindingRow>;
  readonly hasMore: boolean;
  readonly counts: {
    readonly total: number;
    readonly open: number;
    readonly assigned: number;
    readonly resolved: number;
    readonly deferred: number;
  };
}

export interface PlanCompactedProducer {
  readonly nodeId: string;
  readonly title: string;
  readonly produces: ReadonlyArray<string>;
  readonly notes: string | null;
}

export interface PlanNodeClaimInput {
  readonly launchAttemptId: string;
  readonly dispatchCommandId: string;
  readonly clientRequestAlias: string | null;
  readonly claimRootHead: string | null;
  readonly threadId?: string | null | undefined;
  readonly taskId?: string | null | undefined;
  readonly worktreePath?: string | null | undefined;
  readonly baseCommitSha?: string | null | undefined;
  readonly baseSource?: PlanBaseSource | null | undefined;
  readonly reuseThreadId?: string | null | undefined;
  readonly baseTree?: string | null | undefined;
  readonly notes?: string | null | undefined;
  readonly allowFromFailed?: boolean | undefined;
  readonly allowFromBlocked?: boolean | undefined;
}

export interface PlanNodeBindInput {
  readonly launchAttemptId: string;
  readonly expectedEpoch?: number | undefined;
  readonly threadId: string;
  readonly taskId: string | null;
  readonly worktreePath?: string | null | undefined;
  readonly baseCommitSha?: string | null | undefined;
  readonly baseSource?: PlanBaseSource | null | undefined;
}

export interface PlanNodePinBaseInput {
  readonly launchAttemptId: string;
  readonly worktreePath?: string | null | undefined;
  readonly baseCommitSha: string | null;
  readonly baseSource: PlanBaseSource;
  readonly allowOverwriteUnknown?: boolean | undefined;
}

interface PlanNodeTransitionBase {
  readonly notes?: string | null | undefined;
  readonly stampId?: number | null | undefined;
  readonly verifiedHeadSha?: string | null | undefined;
  readonly expectedStatus?: PlanNodeStatus | undefined;
  readonly expectedAttemptId?: string | null | undefined;
  readonly expectedEpoch?: number | undefined;
}

export type PlanNodeTransitionInput = PlanNodeTransitionBase &
  (
    | {
        readonly status: "done";
        readonly doneVia: PlanDoneVia;
        readonly attestedSha?: string | null | undefined;
      }
    | { readonly status: Exclude<PlanNodeStatus, "running" | "done"> }
  );

export interface PlanFindingCreateInput {
  readonly source: string;
  readonly severity: PlanFindingSeverity;
  readonly summary: string;
  readonly nodeId: string | null;
  readonly status?: "open" | "assigned" | undefined;
  readonly note?: string | null | undefined;
  readonly createdBy: string;
}

export interface PlanFindingUpdateInput {
  readonly nodeId?: string | null | undefined;
  readonly status?: PlanFindingStatus | undefined;
  readonly deferredBy?: string | null | undefined;
  readonly note?: string | null | undefined;
  readonly closedBy?: string | null | undefined;
}

export interface PlanDecisionCreateInput {
  readonly nodeId: string;
  readonly title: string;
  readonly question: string;
  readonly options?: ReadonlyArray<DecisionOption> | undefined;
  readonly linkedFindingIds?: ReadonlyArray<string> | undefined;
  readonly dependsOn?: ReadonlyArray<string> | undefined;
  readonly gates?: ReadonlyArray<string> | undefined;
  readonly sortKey?: number | undefined;
  readonly createdBy: string;
  readonly context?: string | null | undefined;
  readonly supersedesDecisionId?: string | null | undefined;
}

export interface PlanDecisionResolveInput {
  readonly answer: string;
  readonly optionId: string | null;
  readonly deferredFindingIds: ReadonlyArray<string>;
  readonly resolvedBy: string;
}

export interface PlanStampAppendInput {
  readonly launchAttemptId: string;
  readonly worktreePath: string;
  readonly baseCommitSha: string;
  readonly verifiedHeadSha: string;
  readonly diffHash: string;
  readonly policyRevision: number;
  readonly changedCount: number;
  readonly statsJson: string;
  readonly verifiedBy: string;
  readonly evidenceKind?: PlanEvidenceKind | undefined;
  readonly baseTree?: string | null | undefined;
  readonly verifiedCommitSha?: string | null | undefined;
}

interface PlanDb {
  readonly plan_id: string;
  readonly root_thread_id: string;
  readonly title: string;
  readonly state: PlanState;
  readonly archive_reason: PlanArchiveReason | null;
  readonly policy_json: string;
  readonly policy_revision: number;
  readonly next_finding: number;
  readonly next_decision: number;
  readonly revision: number;
  readonly created_by: string;
  readonly created_at: string;
  readonly updated_at: string;
  readonly archived_at: string | null;
  readonly workspace_path: string | null;
  readonly workspace_common_dir: string | null;
  readonly ambient_json: string;
  readonly structural_revision: number;
  readonly review_state: PlanReviewState;
  readonly review_revision: number | null;
  readonly review_generation: number;
  readonly reviewer_thread_id: string | null;
  readonly review_reason: PlanReviewReason | null;
  readonly review_note: string | null;
  readonly reviewed_at: string | null;
  readonly compacted_count: number;
}

interface PlanNodeDb {
  readonly plan_id: string;
  readonly node_id: string;
  readonly title: string;
  readonly kind: PlanNodeKind;
  readonly status: PlanNodeStatus;
  readonly allow_empty: number;
  readonly owned_json: string;
  readonly produces_json: string;
  readonly consumes_json: string;
  readonly launch_attempt_id: string | null;
  readonly launch_count: number;
  readonly dispatch_command_id: string | null;
  readonly client_request_alias: string | null;
  readonly dispatch_epoch: number;
  readonly claimed_at: string | null;
  readonly claim_root_head: string | null;
  readonly thread_id: string | null;
  readonly last_thread_id: string | null;
  readonly last_head: string | null;
  readonly task_id: string | null;
  readonly worktree_path: string | null;
  readonly base_commit_sha: string | null;
  readonly base_source: PlanBaseSource | null;
  readonly stamp_id: number | null;
  readonly verified_head_sha: string | null;
  readonly done_via: PlanDoneVia | null;
  readonly attested_sha: string | null;
  readonly review_slot: string | null;
  readonly exclusive_resource: string | null;
  readonly reuse_thread_id: string | null;
  readonly base_tree: string | null;
  readonly artifact_path: string | null;
  readonly notes: string | null;
  readonly spec: string | null;
  readonly sort_key: number;
  readonly revision: number;
  readonly created_at: string;
  readonly updated_at: string;
  readonly started_at: string | null;
  readonly finished_at: string | null;
  readonly review_pending: number;
  readonly compacted_into: string | null;
}

interface PlanEdgeDb {
  readonly plan_id: string;
  readonly node_id: string;
  readonly depends_on: string;
}

interface PlanFindingDb {
  readonly plan_id: string;
  readonly finding_id: string;
  readonly source: string;
  readonly severity: PlanFindingSeverity;
  readonly summary: string;
  readonly node_id: string | null;
  readonly status: PlanFindingStatus;
  readonly deferred_by: string | null;
  readonly note: string | null;
  readonly created_by: string;
  readonly closed_by: string | null;
  readonly revision: number;
  readonly created_at: string;
  readonly updated_at: string;
}

interface PlanDecisionDb {
  readonly plan_id: string;
  readonly decision_id: string;
  readonly node_id: string;
  readonly question: string;
  readonly options_json: string;
  readonly linked_json: string;
  readonly status: PlanDecisionStatus;
  readonly answer: string | null;
  readonly option_id: string | null;
  readonly deferred_json: string;
  readonly resolved_by: string | null;
  readonly resolved_at: string | null;
  readonly created_by: string;
  readonly revision: number;
  readonly created_at: string;
  readonly updated_at: string;
  readonly context: string | null;
  readonly supersedes_decision_id: string | null;
}

interface PlanStampDb {
  readonly plan_id: string;
  readonly node_id: string;
  readonly stamp_id: number;
  readonly launch_attempt_id: string;
  readonly worktree_path: string;
  readonly base_commit_sha: string;
  readonly verified_head_sha: string;
  readonly diff_hash: string;
  readonly policy_revision: number;
  readonly changed_count: number;
  readonly stats_json: string;
  readonly verified_by: string;
  readonly verified_at: string;
  readonly evidence_kind: PlanEvidenceKind;
  readonly base_tree: string | null;
  readonly verified_commit_sha: string | null;
}

interface PlanAttemptDb {
  readonly plan_id: string;
  readonly node_id: string;
  readonly launch_attempt_id: string;
  readonly owned_json: string;
  readonly started_at: string;
  readonly ended_at: string | null;
}

interface PendingDecisionHoldDb {
  readonly plan_id: string;
  readonly decision_id: string;
  readonly node_id: string;
  readonly root_thread_id: string;
  readonly question: string;
  readonly created_at: string;
  readonly prerequisites_pending: number;
}

const DEFAULT_POLICY: Policy = { rules: [], builtins: [] };

const encodeJson = (value: unknown): string => JSON.stringify(value);

const parseJson = (text: string): unknown => {
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
};

const parseStringArray = (text: string): ReadonlyArray<string> => {
  const parsed = parseJson(text);
  return Array.isArray(parsed)
    ? parsed.filter((item): item is string => typeof item === "string")
    : [];
};

const parsePolicy = (text: string): Policy => {
  const parsed = parseJson(text);
  if (typeof parsed !== "object" || parsed === null) return DEFAULT_POLICY;
  const record = parsed as { readonly rules?: unknown; readonly builtins?: unknown };
  return {
    rules: Array.isArray(record.rules) ? (record.rules as Policy["rules"]) : [],
    builtins: Array.isArray(record.builtins) ? (record.builtins as Policy["builtins"]) : [],
  };
};

const parseOptions = (text: string): ReadonlyArray<DecisionOption> => {
  const parsed = parseJson(text);
  return Array.isArray(parsed) ? (parsed as ReadonlyArray<DecisionOption>) : [];
};

const toPlan = (row: PlanDb): PlanRow => ({
  planId: row.plan_id,
  rootThreadId: row.root_thread_id,
  title: row.title,
  state: row.state,
  archiveReason: row.archive_reason,
  policy: parsePolicy(row.policy_json),
  policyRevision: row.policy_revision,
  nextFinding: row.next_finding,
  nextDecision: row.next_decision,
  revision: row.revision,
  createdBy: row.created_by,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
  archivedAt: row.archived_at,
  workspacePath: row.workspace_path,
  workspaceCommonDir: row.workspace_common_dir,
  ambientFiles: parseStringArray(row.ambient_json),
  structuralRevision: row.structural_revision,
  reviewState: row.review_state,
  reviewRevision: row.review_revision,
  reviewGeneration: row.review_generation,
  reviewerThreadId: row.reviewer_thread_id,
  reviewReason: row.review_reason,
  reviewNote: row.review_note,
  reviewedAt: row.reviewed_at,
});

const toNode = (row: PlanNodeDb): PlanNodeRow => ({
  planId: row.plan_id,
  nodeId: row.node_id,
  title: row.title,
  kind: row.kind,
  status: row.status,
  allowEmpty: row.allow_empty === 1,
  ownedFiles: parseStringArray(row.owned_json),
  produces: parseStringArray(row.produces_json),
  consumes: parseStringArray(row.consumes_json),
  launchAttemptId: row.launch_attempt_id,
  launchCount: row.launch_count,
  dispatchCommandId: row.dispatch_command_id,
  clientRequestAlias: row.client_request_alias,
  dispatchEpoch: row.dispatch_epoch,
  claimedAt: row.claimed_at,
  claimRootHead: row.claim_root_head,
  threadId: row.thread_id,
  lastThreadId: row.last_thread_id,
  lastHead: row.last_head,
  taskId: row.task_id,
  worktreePath: row.worktree_path,
  baseCommitSha: row.base_commit_sha,
  baseSource: row.base_source,
  stampId: row.stamp_id,
  verifiedHeadSha: row.verified_head_sha,
  doneVia: row.done_via,
  attestedSha: row.attested_sha,
  reviewSlot: row.review_slot,
  exclusiveResource: row.exclusive_resource,
  reuseThreadId: row.reuse_thread_id,
  baseTree: row.base_tree,
  artifactPath: row.artifact_path,
  notes: row.notes,
  spec: row.spec,
  sortKey: row.sort_key,
  revision: row.revision,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
  startedAt: row.started_at,
  finishedAt: row.finished_at,
  reviewPending: row.review_pending === 1,
  compactedInto: row.compacted_into,
});

const toEdge = (row: PlanEdgeDb): PlanEdgeRow => ({
  planId: row.plan_id,
  nodeId: row.node_id,
  dependsOn: row.depends_on,
});

const toFinding = (row: PlanFindingDb): PlanFindingRow => ({
  planId: row.plan_id,
  findingId: row.finding_id,
  source: row.source,
  severity: row.severity,
  summary: row.summary,
  nodeId: row.node_id,
  status: row.status,
  deferredBy: row.deferred_by,
  note: row.note,
  createdBy: row.created_by,
  closedBy: row.closed_by,
  revision: row.revision,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
});

const toDecision = (row: PlanDecisionDb): PlanDecisionRow => ({
  planId: row.plan_id,
  decisionId: row.decision_id,
  nodeId: row.node_id,
  question: row.question,
  options: parseOptions(row.options_json),
  linkedFindingIds: parseStringArray(row.linked_json),
  status: row.status,
  answer: row.answer,
  optionId: row.option_id,
  deferredFindingIds: parseStringArray(row.deferred_json),
  resolvedBy: row.resolved_by,
  resolvedAt: row.resolved_at,
  createdBy: row.created_by,
  revision: row.revision,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
  context: row.context,
  supersedesDecisionId: row.supersedes_decision_id,
});

const toStamp = (row: PlanStampDb): PlanStampRow => ({
  planId: row.plan_id,
  nodeId: row.node_id,
  stampId: row.stamp_id,
  launchAttemptId: row.launch_attempt_id,
  worktreePath: row.worktree_path,
  baseCommitSha: row.base_commit_sha,
  verifiedHeadSha: row.verified_head_sha,
  diffHash: row.diff_hash,
  policyRevision: row.policy_revision,
  changedCount: row.changed_count,
  statsJson: row.stats_json,
  verifiedBy: row.verified_by,
  verifiedAt: row.verified_at,
  evidenceKind: row.evidence_kind,
  baseTree: row.base_tree,
  verifiedCommitSha: row.verified_commit_sha,
});

const toAttempt = (row: PlanAttemptDb): PlanAttemptRow => ({
  planId: row.plan_id,
  nodeId: row.node_id,
  launchAttemptId: row.launch_attempt_id,
  ownedFiles: parseStringArray(row.owned_json),
  startedAt: row.started_at,
  endedAt: row.ended_at,
});

const truncateCodeUnits = (
  text: string | null,
  limit: number,
): { readonly value: string | null; readonly truncated: boolean } => {
  if (text === null) return { value: null, truncated: false };
  if (text.length <= limit) return { value: text, truncated: false };
  let cut = limit;
  if (cut > 0) {
    const code = text.charCodeAt(cut - 1);
    if (code >= 0xd800 && code <= 0xdbff) cut -= 1;
  }
  return { value: text.slice(0, cut), truncated: true };
};

const PLAN_VIEW_ID_PATTERN = /^[\x21\x23-\x5b\x5d-\x7e]{1,64}$/;

const formatPlanViewActorId = (raw: string): string =>
  PLAN_VIEW_ID_PATTERN.test(raw)
    ? raw
    : `actor:${NodeCrypto.createHash("sha256").update(raw).digest("hex").slice(0, 16)}`;

const formatPlanViewTaskId = (raw: string): string =>
  PLAN_VIEW_ID_PATTERN.test(raw)
    ? raw
    : `task:${NodeCrypto.createHash("sha256").update(raw).digest("hex").slice(0, 16)}`;

const numericSuffix = (id: string): number => Number(id.slice(1));

export const findingViewOf = (finding: PlanFindingRow): FindingView => {
  const note = truncateCodeUnits(finding.note, PLAN_LIMITS.maxFindingNoteView);
  return {
    findingId: finding.findingId,
    source: finding.source,
    severity: finding.severity,
    summary: finding.summary,
    nodeId: finding.nodeId,
    status: finding.status,
    deferredBy: finding.deferredBy,
    note: note.value,
    noteTruncated: note.truncated,
    createdBy: formatPlanViewActorId(finding.createdBy),
    closedBy: finding.closedBy === null ? null : formatPlanViewActorId(finding.closedBy),
    revision: finding.revision,
    createdAt: finding.createdAt,
    updatedAt: finding.updatedAt,
  };
};

export const buildPlanView = (snapshot: PlanSnapshot | null): PlanView => {
  if (snapshot === null) return emptyPlanView();
  const { plan, nodes, edges, findings, decisions, stamps, endedNodeIds } = snapshot;

  const sortedNodes = [...nodes].toSorted((a, b) =>
    a.sortKey !== b.sortKey ? a.sortKey - b.sortKey : compareUtf8(a.nodeId, b.nodeId),
  );
  const sortedEdges = [...edges].toSorted((a, b) => {
    const first = compareUtf8(a.nodeId, b.nodeId);
    return first !== 0 ? first : compareUtf8(a.dependsOn, b.dependsOn);
  });
  const sortedFindings = [...findings].toSorted(
    (a, b) => numericSuffix(a.findingId) - numericSuffix(b.findingId),
  );
  const sortedDecisions = [...decisions].toSorted(
    (a, b) => numericSuffix(a.decisionId) - numericSuffix(b.decisionId),
  );

  const gateNodes: ReadonlyArray<GateNodeInput> = sortedNodes.map((node) => ({
    nodeId: node.nodeId,
    kind: node.kind,
    status: node.status,
    ownedFiles: node.ownedFiles,
    interfacesProduced: node.produces,
    interfacesConsumed: node.consumes,
    launchCount: node.launchCount,
    sortKey: node.sortKey,
    reviewSlot: node.reviewSlot,
    exclusiveResource: node.exclusiveResource,
  }));
  const gateEdges: ReadonlyArray<GateEdgeInput> = sortedEdges.map((edge) => ({
    nodeId: edge.nodeId,
    dependsOn: edge.dependsOn,
  }));
  const gateFindings: ReadonlyArray<GateFindingInput> = sortedFindings.map((finding) => ({
    findingId: finding.findingId,
    nodeId: finding.nodeId,
    status: finding.status,
  }));

  const gateResult = validatePlanGate1(gateNodes, gateEdges, gateFindings, {
    ambientFiles: plan.ambientFiles,
    landedInterfaces: snapshot.landedInterfaces,
    landedProducers: snapshot.landedProducers,
  });
  const gateReady = readySet(gateNodes, gateEdges, gateResult);

  const stampMap = new Map<string, StampView>();
  for (const stamp of stamps) {
    stampMap.set(`${stamp.nodeId}\u0000${stamp.stampId}`, {
      stampId: stamp.stampId,
      launchAttemptId: stamp.launchAttemptId,
      baseCommitSha: stamp.baseCommitSha,
      verifiedHeadSha: stamp.verifiedHeadSha,
      diffHash: stamp.diffHash,
      policyRevision: stamp.policyRevision,
      changedCount: stamp.changedCount,
      verifiedBy: formatPlanViewActorId(stamp.verifiedBy),
      verifiedAt: stamp.verifiedAt,
      ...(stamp.evidenceKind === "tree"
        ? {
            evidenceKind: stamp.evidenceKind,
            baseTree: stamp.baseTree,
            verifiedCommitSha: stamp.verifiedCommitSha,
          }
        : {}),
    });
  }

  const nodeById = new Map<string, PlanNodeRow>();
  for (const node of sortedNodes) nodeById.set(node.nodeId, node);
  const ready = gateReady.ready.filter((nodeId) => isNodeApproved(nodeById.get(nodeId)!));

  const depsByNode = new Map<string, Array<string>>();
  for (const edge of sortedEdges) {
    const list = depsByNode.get(edge.nodeId) ?? [];
    list.push(edge.dependsOn);
    depsByNode.set(edge.nodeId, list);
  }

  const nodeViews: Array<PlanNodeView> = sortedNodes.map((node) => {
    const notes = truncateCodeUnits(node.notes, PLAN_LIMITS.maxNodeNotesView);
    const stamp =
      node.stampId === null ? null : (stampMap.get(`${node.nodeId}\u0000${node.stampId}`) ?? null);
    return {
      nodeId: node.nodeId,
      title: node.title,
      kind: node.kind,
      status: node.status,
      allowEmpty: node.allowEmpty,
      ownedFiles: [...node.ownedFiles],
      produces: [...node.produces],
      consumes: [...node.consumes],
      launchAttemptId: node.launchAttemptId,
      launchCount: node.launchCount,
      threadId: node.threadId,
      taskId: node.taskId === null ? null : formatPlanViewTaskId(node.taskId),
      threadEnded: node.threadId !== null && endedNodeIds.has(node.nodeId),
      worktreeBound: node.worktreePath !== null,
      baseCommitSha: node.baseCommitSha,
      baseSource: node.baseSource,
      verifiedHeadSha: node.verifiedHeadSha,
      stamp,
      artifactPath: node.artifactPath,
      notes: notes.value,
      notesTruncated: notes.truncated,
      sortKey: node.sortKey,
      revision: node.revision,
      createdAt: node.createdAt,
      updatedAt: node.updatedAt,
      startedAt: node.startedAt,
      finishedAt: node.finishedAt,
      doneVia: node.doneVia,
      attestedSha: node.attestedSha,
      reviewSlot: node.reviewSlot,
      exclusiveResource: node.exclusiveResource,
      ...(node.reuseThreadId !== null && node.reuseThreadId !== node.threadId
        ? { reuseThreadId: node.reuseThreadId }
        : {}),
      ...(isNodeApproved(node) ? {} : { reviewPending: true }),
      ...(node.kind === "milestone" ? { compactedCount: snapshot.compactedCount } : {}),
    };
  });

  const edgeViews: Array<PlanEdgeView> = sortedEdges.map((edge) => ({
    nodeId: edge.nodeId,
    dependsOn: edge.dependsOn,
  }));

  const findingViews: Array<FindingView> = sortedFindings.map(findingViewOf);

  let decisionsAwaitingPrerequisites = 0;
  const decisionViews: Array<DecisionView> = sortedDecisions.map((decision) => {
    const answer = truncateCodeUnits(decision.answer, PLAN_LIMITS.maxDecisionAnswerView);
    const allPrerequisites: Array<DecisionPrerequisite> = [];
    const listed = new Set<string>();
    const walked = new Set<string>([decision.nodeId]);
    const decisionQueue: Array<string> = [];
    for (const depId of depsByNode.get(decision.nodeId) ?? []) {
      const depNode = nodeById.get(depId);
      if (!listed.has(depId)) {
        listed.add(depId);
        allPrerequisites.push({
          nodeId: depId,
          status: depNode?.status ?? "pending",
        });
      }
      if (depNode?.kind === "decision" && !walked.has(depId)) {
        walked.add(depId);
        decisionQueue.push(depId);
      }
    }
    while (decisionQueue.length > 0) {
      const currentId = decisionQueue.shift()!;
      for (const upId of depsByNode.get(currentId) ?? []) {
        const upNode = nodeById.get(upId);
        if (upNode !== undefined && upNode.status !== "done" && !listed.has(upId)) {
          listed.add(upId);
          allPrerequisites.push({
            nodeId: upId,
            status: upNode.status,
          });
        }
        if (upNode?.kind === "decision" && !walked.has(upId)) {
          walked.add(upId);
          decisionQueue.push(upId);
        }
      }
    }
    const hasIncompletePrerequisite = allPrerequisites.some(
      (prerequisite) => prerequisite.status !== "done",
    );
    // Keep the wire list within DecisionView's maxDependsOnPerNode cap; when transitive
    // prerequisites behind chained decisions would push past the cap, prioritize unfinished items.
    const prerequisites =
      allPrerequisites.length <= PLAN_LIMITS.maxDependsOnPerNode
        ? allPrerequisites
        : [
            ...allPrerequisites.filter((prerequisite) => prerequisite.status !== "done"),
            ...allPrerequisites.filter((prerequisite) => prerequisite.status === "done"),
          ].slice(0, PLAN_LIMITS.maxDependsOnPerNode);
    if (decision.status === "pending" && hasIncompletePrerequisite) {
      decisionsAwaitingPrerequisites += 1;
    }
    return {
      decisionId: decision.decisionId,
      nodeId: decision.nodeId,
      question: decision.question,
      options: [...decision.options],
      linkedFindingIds: [...decision.linkedFindingIds],
      deferredFindingIds: [...decision.deferredFindingIds],
      prerequisites,
      status: decision.status,
      answer: answer.value,
      answerTruncated: answer.truncated,
      optionId: decision.optionId,
      resolvedBy: decision.resolvedBy === null ? null : formatPlanViewActorId(decision.resolvedBy),
      resolvedAt: decision.resolvedAt,
      createdBy: formatPlanViewActorId(decision.createdBy),
      revision: decision.revision,
      createdAt: decision.createdAt,
      updatedAt: decision.updatedAt,
      context: decision.context,
      supersedesDecisionId: decision.supersedesDecisionId,
    };
  });

  let running = 0;
  let blocked = 0;
  let pending = 0;
  let liveDone = 0;
  let doneWork = 0;
  let failed = 0;
  let pendingReview = 0;
  for (const node of sortedNodes) {
    if (node.status === "running") running += 1;
    else if (node.status === "blocked") blocked += 1;
    else if (node.status === "pending") pending += 1;
    else if (node.status === "done") {
      liveDone += 1;
      if (node.kind !== "milestone") doneWork += 1;
    } else if (node.status === "failed") failed += 1;
    if (node.status !== "done" && !isNodeApproved(node)) pendingReview += 1;
  }

  let openTotal = 0;
  let openP0 = 0;
  let openUnassigned = 0;
  for (const finding of sortedFindings) {
    if (finding.status === "open" || finding.status === "assigned") {
      openTotal += 1;
      if (finding.severity === "P0") openP0 += 1;
      if (finding.nodeId === null) openUnassigned += 1;
    }
  }

  const pendingDecisions = sortedDecisions.filter((d) => d.status === "pending").length;
  const counts: PlanCounts = {
    running,
    ready: ready.length,
    blocked,
    pending,
    done: doneWork + snapshot.compactedCount,
    failed,
    pendingDecisions,
    decisionsAwaitingPrerequisites,
    openFindings: { total: openTotal, p0: openP0, unassigned: openUnassigned },
    complete:
      sortedNodes.length > 0 &&
      liveDone === sortedNodes.length &&
      openTotal === 0 &&
      pendingDecisions === 0,
    pendingReview,
    compacted: snapshot.compactedCount,
  };

  return {
    plan: {
      planId: plan.planId,
      rootThreadId: plan.rootThreadId,
      title: plan.title,
      state: plan.state,
      policy: plan.policy,
      policyRevision: plan.policyRevision,
      revision: plan.revision,
      createdBy: formatPlanViewActorId(plan.createdBy),
      createdAt: plan.createdAt,
      updatedAt: plan.updatedAt,
      ...(plan.workspacePath === null
        ? {}
        : {
            workspace: { mode: "shared" as const, path: plan.workspacePath },
            ...(plan.ambientFiles.length === 0 ? {} : { ambientFiles: [...plan.ambientFiles] }),
          }),
      review: reviewViewOf(plan),
    },
    nodes: nodeViews,
    edges: edgeViews,
    findings: findingViews,
    decisions: decisionViews,
    gate: toGateView(gateResult),
    counts,
  };
};

type StoreResult<A> = Effect.Effect<A, OrchStoreError>;

interface PlanStoreDeps {
  readonly sql: SqlClient.SqlClient;
  readonly now: Effect.Effect<string>;
  readonly query: <A>(message: string, effect: Effect.Effect<A, SqlError>) => StoreResult<A>;
  readonly guard: <A, E>(
    message: string,
    effect: Effect.Effect<A, E>,
  ) => Effect.Effect<A, Exclude<E, SqlError> | OrchStoreError>;
  readonly makeError: (message: string, cause?: unknown) => OrchStoreError;
}

export const planOutboxPrefixRange = (planId: string) => ({
  low: `${planId}/`,
  high: `${planId}0`,
});

const PLAN_BATCH_DECISION_ENTRY = /^(D[1-9][0-9]{0,4}):([1-9][0-9]*)$/;

export const parsePlanBatchDecisions = (
  title: string | null,
): ReadonlyArray<{ readonly decisionId: string; readonly revision: number }> | null => {
  if (title === null || title.length === 0) return null;
  const parts = title.split(",");
  const entries: Array<{ readonly decisionId: string; readonly revision: number }> = [];
  const seen = new Set<string>();
  for (const part of parts) {
    const match = PLAN_BATCH_DECISION_ENTRY.exec(part);
    if (match === null) return null;
    const decisionId = match[1]!;
    const revision = Number(match[2]!);
    if (!Number.isSafeInteger(revision) || seen.has(decisionId)) return null;
    seen.add(decisionId);
    entries.push({ decisionId, revision });
  }
  return entries.length > 0 ? entries : null;
};

// Reopening a done non-decision node invalidates plan review; runtime transitions and their notes do not.
const isStructuralTransition = (current: PlanNodeRow | null, status: PlanNodeStatus): boolean =>
  current !== null && current.status === "done" && status !== "done" && current.kind !== "decision";

export interface PlanReviewTransitionInput {
  readonly from: ReadonlyArray<PlanReviewState>;
  readonly generation: number;
  readonly structuralRevision: number;
  readonly to: PlanReviewState;
  readonly reviewerThreadId?: string | undefined;
  readonly reason?: PlanReviewReason | null | undefined;
  readonly note?: string | null | undefined;
  readonly reviewedAt?: "now" | null | undefined;
  readonly nodeFlags?: "clear" | "markActive" | undefined;
}

const REVIEW_EXEMPT_KINDS_JSON = encodeJson([...REVIEW_EXEMPT_KINDS]);
const OPEN_FINDING_STATUSES: ReadonlyArray<PlanFindingStatus> = ["open", "assigned"];
const isActiveFindingStatus = (status: PlanFindingStatus): boolean =>
  OPEN_FINDING_STATUSES.includes(status);
const COMPACTED_MILESTONE_TITLE = "Compacted milestone";

export const makePlanQueries = ({ sql, now, query, guard, makeError }: PlanStoreDeps) => {
  const readPlan = (planId: string) =>
    sql<PlanDb>`SELECT * FROM fork_orch_plans WHERE plan_id = ${planId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toPlan(rows[0]))),
    );

  const readActivePlan = (rootThreadId: string) =>
    sql<PlanDb>`SELECT * FROM fork_orch_plans WHERE root_thread_id = ${rootThreadId} AND state = 'active'`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toPlan(rows[0]))),
    );

  const readNode = (planId: string, nodeId: string) =>
    sql<PlanNodeDb>`SELECT * FROM fork_orch_plan_nodes WHERE plan_id = ${planId} AND node_id = ${nodeId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toNode(rows[0]))),
    );

  const readFinding = (planId: string, findingId: string) =>
    sql<PlanFindingDb>`SELECT * FROM fork_orch_plan_findings WHERE plan_id = ${planId} AND finding_id = ${findingId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toFinding(rows[0]))),
    );

  const readDecision = (planId: string, decisionId: string) =>
    sql<PlanDecisionDb>`SELECT * FROM fork_orch_plan_decisions WHERE plan_id = ${planId} AND decision_id = ${decisionId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toDecision(rows[0]))),
    );

  const readStamp = (planId: string, nodeId: string, stampId: number) =>
    sql<PlanStampDb>`SELECT * FROM fork_orch_plan_stamps
      WHERE plan_id = ${planId} AND node_id = ${nodeId} AND stamp_id = ${stampId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toStamp(rows[0]))),
    );

  const bumpPlanSql = (planId: string, at: string) =>
    sql<{ readonly revision: number }>`UPDATE fork_orch_plans
      SET revision = revision + 1, updated_at = ${at}
      WHERE plan_id = ${planId} AND state = 'active'
      RETURNING revision`.pipe(Effect.map((rows) => rows[0]?.revision ?? null));

  const structuralSetSql = (at: string) => sql`structural_revision = structural_revision + 1,
      review_generation = review_generation + (review_state <> 'unreviewed'),
      review_reason = CASE WHEN review_state <> 'unreviewed' THEN 'changed' ELSE review_reason END,
      review_note = CASE WHEN review_state <> 'unreviewed'
        THEN 'Plan changed at structural revision ' || (structural_revision + 1) || ' after review; request a new review.'
        ELSE review_note END,
      reviewed_at = CASE WHEN review_state <> 'unreviewed' THEN NULL ELSE reviewed_at END,
      review_revision = NULL,
      review_state = 'unreviewed',
      revision = revision + 1,
      updated_at = ${at}`;

  const reopenReviewPendingSql = () => sql`CASE
      WHEN status = 'done' AND kind NOT IN (SELECT value FROM json_each(${REVIEW_EXEMPT_KINDS_JSON}))
      THEN 1 ELSE review_pending END`;

  const markStructuralSql = (planId: string, at: string) =>
    sql<{ readonly revision: number }>`UPDATE fork_orch_plans SET ${structuralSetSql(at)}
      WHERE plan_id = ${planId} AND state = 'active'
      RETURNING revision`.pipe(Effect.map((rows) => rows[0]?.revision ?? null));

  const transitionReview = (
    planId: string,
    input: PlanReviewTransitionInput,
  ): StoreResult<PlanRow | null> =>
    query(
      "Could not update the plan review.",
      sql.withTransaction(
        Effect.gen(function* () {
          const at = yield* now;
          const pinned = input.to === "unreviewed" ? 0 : 1;
          const rows = yield* sql<PlanDb>`UPDATE fork_orch_plans SET
            review_state = ${input.to},
            review_revision = CASE WHEN ${pinned} = 1 THEN structural_revision ELSE NULL END,
            reviewer_thread_id = CASE WHEN ${input.reviewerThreadId === undefined ? 0 : 1} = 1
              THEN ${input.reviewerThreadId ?? null} ELSE reviewer_thread_id END,
            review_reason = CASE WHEN ${input.reason === undefined ? 0 : 1} = 1
              THEN ${input.reason ?? null} ELSE review_reason END,
            review_note = CASE WHEN ${input.note === undefined ? 0 : 1} = 1
              THEN ${input.note ?? null} ELSE review_note END,
            reviewed_at = CASE WHEN ${input.reviewedAt === undefined ? 0 : 1} = 1
              THEN ${input.reviewedAt === "now" ? at : null} ELSE reviewed_at END,
            review_generation = review_generation + 1,
            revision = revision + 1,
            updated_at = ${at}
          WHERE plan_id = ${planId} AND state = 'active'
            AND review_state IN (SELECT value FROM json_each(${encodeJson(input.from)}))
            AND review_generation = ${input.generation}
            AND structural_revision = ${input.structuralRevision}
          RETURNING *`;
          if (rows[0] === undefined) return null;
          if (input.nodeFlags === "clear") {
            yield* sql`UPDATE fork_orch_plan_nodes SET review_pending = 0
            WHERE plan_id = ${planId} AND compacted_into IS NULL AND review_pending = 1`;
          } else if (input.nodeFlags === "markActive") {
            yield* sql`UPDATE fork_orch_plan_nodes SET review_pending = 1
            WHERE plan_id = ${planId} AND compacted_into IS NULL AND review_pending = 0
              AND status <> 'done'
              AND kind NOT IN (SELECT value FROM json_each(${REVIEW_EXEMPT_KINDS_JSON}))`;
          }
          return toPlan(rows[0]);
        }),
      ),
    );

  const abandonDecisionOutboxSql = Effect.fn("PlanStore.abandonDecisionOutboxSql")(function* (
    planId: string,
    reason: string,
    at: string,
    decisionId?: string,
  ) {
    if (decisionId !== undefined) {
      const subjectId = `${planId}/${decisionId}`;
      const singleRows = yield* sql<{ readonly command_id: string }>`UPDATE fork_orch_outbox
        SET state = 'abandoned', last_error = ${reason}, updated_at = ${at}
        WHERE kind = 'plan_decision' AND state = 'pending' AND subject_id = ${subjectId}
        RETURNING command_id`;
      const batchLow = `${planId}/batch:`;
      const batchHigh = `${planId}/batch;`;
      const pendingBatches = yield* sql<{
        readonly command_id: string;
        readonly title: string | null;
      }>`SELECT command_id, title FROM fork_orch_outbox
        WHERE kind = 'plan_decision' AND state = 'pending'
          AND subject_id >= ${batchLow} AND subject_id < ${batchHigh}
        ORDER BY created_at, command_id`;
      const abandonedBatchRows: Array<{ readonly threadId: string; readonly title: string }> = [];
      for (const batchRow of pendingBatches) {
        const parsed = parsePlanBatchDecisions(batchRow.title);
        if (parsed === null || !parsed.some((entry) => entry.decisionId === decisionId)) {
          continue;
        }
        const updated = yield* sql<{
          readonly command_id: string;
          readonly thread_id: string;
          readonly title: string | null;
        }>`UPDATE fork_orch_outbox
          SET state = 'abandoned', last_error = ${reason}, updated_at = ${at}
          WHERE command_id = ${batchRow.command_id} AND state = 'pending'
          RETURNING command_id, thread_id, title`;
        for (const abandoned of updated) {
          if (abandoned.title !== null) {
            abandonedBatchRows.push({ threadId: abandoned.thread_id, title: abandoned.title });
          }
        }
      }
      return {
        count: singleRows.length + abandonedBatchRows.length,
        abandonedBatchRows: abandonedBatchRows as ReadonlyArray<{
          readonly threadId: string;
          readonly title: string;
        }>,
      };
    }
    const range = planOutboxPrefixRange(planId);
    const rows = yield* sql<{ readonly command_id: string }>`UPDATE fork_orch_outbox
      SET state = 'abandoned', last_error = ${reason}, updated_at = ${at}
      WHERE kind = 'plan_decision' AND state = 'pending'
        AND subject_id >= ${range.low} AND subject_id < ${range.high}
      RETURNING command_id`;
    return {
      count: rows.length,
      abandonedBatchRows: [] as ReadonlyArray<{
        readonly threadId: string;
        readonly title: string;
      }>,
    };
  });

  const insertNodeSql = (planId: string, input: PlanNodeCreateInput, sortKey: number, at: string) =>
    sql`INSERT INTO fork_orch_plan_nodes (
      plan_id, node_id, title, kind, status, allow_empty, owned_json, produces_json, consumes_json,
      artifact_path, notes, spec, review_slot, exclusive_resource, review_pending,
      sort_key, revision, created_at, updated_at
    ) VALUES (
      ${planId}, ${input.nodeId}, ${input.title}, ${input.kind}, 'pending',
      ${input.allowEmpty === true ? 1 : 0},
      ${encodeJson(input.ownedFiles ?? [])},
      ${encodeJson(input.produces ?? [])},
      ${encodeJson(input.consumes ?? [])},
      ${input.artifactPath ?? null}, ${input.notes ?? null}, ${input.spec ?? null},
      ${input.reviewSlot ?? null}, ${input.exclusiveResource ?? null},
      ${!REVIEW_EXEMPT_KINDS.has(input.kind) && input.reviewPending === true ? 1 : 0},
      ${sortKey}, 1, ${at}, ${at}
    )`;

  const nextNodeSortKeySql = (planId: string) =>
    sql<{ readonly next: number }>`SELECT coalesce(max(sort_key), -1) + 1 AS next
      FROM fork_orch_plan_nodes WHERE plan_id = ${planId}`.pipe(
      Effect.map((rows) => rows[0]?.next ?? 0),
    );

  const insertPlanGraphSql = Effect.fn("PlanStore.insertPlanGraph")(function* (
    input: PlanInitInput,
    at: string,
  ) {
    const policy = input.policy ?? DEFAULT_POLICY;
    yield* sql`INSERT INTO fork_orch_plans (
      plan_id, root_thread_id, title, state, archive_reason, policy_json, policy_revision,
      next_finding, next_decision, revision, created_by, created_at, updated_at, archived_at,
      workspace_path, workspace_common_dir, ambient_json
    ) VALUES (
      ${input.planId}, ${input.rootThreadId}, ${input.title}, 'active', NULL,
      ${encodeJson(policy)}, 1, 1, 1, 1, ${input.createdBy}, ${at}, ${at}, NULL,
      ${input.workspacePath ?? null}, ${input.workspaceCommonDir ?? null},
      ${encodeJson(input.ambientFiles ?? [])}
    )`;
    const nodes = input.nodes ?? [];
    for (let i = 0; i < nodes.length; i++) {
      const node = nodes[i]!;
      yield* insertNodeSql(
        input.planId,
        { ...node, reviewPending: node.reviewPending ?? node.done !== true },
        node.sortKey ?? i,
        at,
      );
    }
    for (const edge of input.edges ?? []) {
      yield* sql`INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on)
        VALUES (${input.planId}, ${edge.nodeId}, ${edge.dependsOn})`;
    }
    return (yield* readPlan(input.planId))!;
  });

  const closeAttemptsSql = (planId: string, nodeId: string, at: string) =>
    sql<{ readonly launch_attempt_id: string }>`UPDATE fork_orch_plan_attempts
      SET ended_at = ${at}
      WHERE plan_id = ${planId} AND node_id = ${nodeId} AND ended_at IS NULL
      RETURNING launch_attempt_id`.pipe(Effect.map((rows) => rows.length));

  const resetNodeToPendingSql = Effect.fn("PlanStore.resetNodeToPendingSql")(function* (
    planId: string,
    nodeId: string,
    at: string,
    options?: {
      readonly notes?: string | null | undefined;
      readonly expectedStatus?: PlanNodeStatus | undefined;
      readonly expectedAttemptId?: string | null | undefined;
      readonly expectedEpoch?: number | undefined;
    },
  ) {
    const setNotes = options !== undefined && options.notes !== undefined;
    const expectedStatus = options?.expectedStatus ?? null;
    const hasExpectedAttempt = options !== undefined && options.expectedAttemptId !== undefined;
    const expectedAttempt = options?.expectedAttemptId ?? null;
    const expectedEpoch = options?.expectedEpoch ?? null;
    const rows = yield* sql<PlanNodeDb>`UPDATE fork_orch_plan_nodes SET
        status = 'pending',
        launch_attempt_id = NULL,
        claimed_at = NULL,
        dispatch_command_id = NULL,
        client_request_alias = NULL,
        claim_root_head = NULL,
        last_thread_id = COALESCE(thread_id, last_thread_id),
        last_head = CASE WHEN thread_id IS NOT NULL THEN COALESCE(claim_root_head, last_head) ELSE last_head END,
        thread_id = NULL,
        task_id = NULL,
        worktree_path = NULL,
        base_commit_sha = NULL,
        base_source = NULL,
        stamp_id = NULL,
        verified_head_sha = NULL,
        done_via = NULL,
        attested_sha = NULL,
        reuse_thread_id = NULL,
        base_tree = NULL,
        started_at = NULL,
        finished_at = NULL,
        notes = CASE WHEN ${setNotes ? 1 : 0} = 1 THEN ${options?.notes ?? null} ELSE notes END,
        review_pending = ${reopenReviewPendingSql()},
        revision = revision + 1,
        updated_at = ${at}
      WHERE plan_id = ${planId}
        AND node_id = ${nodeId}
        AND (${expectedStatus} IS NULL OR status = ${expectedStatus})
        AND (${hasExpectedAttempt ? 1 : 0} = 0 OR launch_attempt_id IS ${expectedAttempt})
        AND (${expectedEpoch} IS NULL OR dispatch_epoch = ${expectedEpoch})
      RETURNING *`;
    if (rows[0] === undefined) return null;
    yield* closeAttemptsSql(planId, nodeId, at);
    return toNode(rows[0]);
  });

  const get = (planId: string): StoreResult<PlanRow | null> =>
    query("Could not read the plan.", readPlan(planId));

  const getActive = (rootThreadId: string): StoreResult<PlanRow | null> =>
    query("Could not read the active plan.", readActivePlan(rootThreadId));

  const hasActivePlan = (rootThreadId: string): StoreResult<boolean> =>
    query(
      "Could not check the active plan.",
      sql<{ readonly ok: number }>`SELECT 1 AS ok FROM fork_orch_plans
        WHERE root_thread_id = ${rootThreadId} AND state = 'active' LIMIT 1`.pipe(
        Effect.map((rows) => rows.length > 0),
      ),
    );

  const getPlanRoot = (planId: string): StoreResult<string | null> =>
    query(
      "Could not resolve the plan root.",
      sql<{ readonly root_thread_id: string }>`SELECT root_thread_id FROM fork_orch_plans
        WHERE plan_id = ${planId}`.pipe(Effect.map((rows) => rows[0]?.root_thread_id ?? null)),
    );

  const init = (input: PlanInitInput): StoreResult<PlanRow> =>
    query(
      "Could not initialize the plan.",
      Effect.flatMap(now, (at) => insertPlanGraphSql(input, at)),
    );

  const archive = (
    planId: string,
    reason: PlanArchiveReason,
    atOverride?: string,
  ): StoreResult<PlanRow | null> =>
    query(
      "Could not archive the plan.",
      Effect.gen(function* () {
        const at = atOverride ?? (yield* now);
        const rows = yield* sql<PlanDb>`UPDATE fork_orch_plans
          SET state = 'archived', archive_reason = ${reason}, archived_at = ${at},
            revision = revision + 1, updated_at = ${at}
          WHERE plan_id = ${planId} AND state = 'active'
          RETURNING *`;
        return rows[0] === undefined ? null : toPlan(rows[0]);
      }),
    );

  const replace = (
    input: PlanReplaceInput,
  ): StoreResult<{
    readonly archivedPlanId: string | null;
    readonly plan: PlanRow;
    readonly abandonedOutbox: number;
  }> =>
    query(
      "Could not replace the plan.",
      Effect.gen(function* () {
        const at = yield* now;
        const existing = yield* readActivePlan(input.rootThreadId);
        let archivedPlanId: string | null = null;
        let abandonedOutbox = 0;
        if (existing !== null) {
          yield* sql`UPDATE fork_orch_plans
            SET state = 'archived', archive_reason = 'agent_replace', archived_at = ${at},
              revision = revision + 1, updated_at = ${at}
            WHERE plan_id = ${existing.planId} AND state = 'active'`;
          abandonedOutbox = (yield* abandonDecisionOutboxSql(
            existing.planId,
            input.abandonReason ?? "plan replaced",
            at,
          )).count;
          archivedPlanId = existing.planId;
        }
        const plan = yield* insertPlanGraphSql(input, at);
        return { archivedPlanId, plan, abandonedOutbox };
      }),
    );

  const updatePolicy = (planId: string, policy: Policy): StoreResult<PlanRow | null> =>
    query(
      "Could not update the plan policy.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows = yield* sql<PlanDb>`UPDATE fork_orch_plans
          SET policy_json = ${encodeJson(policy)},
            policy_revision = policy_revision + 1,
            ${structuralSetSql(at)}
          WHERE plan_id = ${planId} AND state = 'active'
          RETURNING *`;
        return rows[0] === undefined ? null : toPlan(rows[0]);
      }),
    );

  const bumpPlan = (planId: string, atOverride?: string): StoreResult<number | null> =>
    query(
      "Could not bump the plan revision.",
      Effect.flatMap(atOverride === undefined ? now : Effect.succeed(atOverride), (at) =>
        bumpPlanSql(planId, at),
      ),
    );

  const getNode = (planId: string, nodeId: string): StoreResult<PlanNodeRow | null> =>
    query("Could not read the plan node.", readNode(planId, nodeId));

  const listNodes = (planId: string): StoreResult<ReadonlyArray<PlanNodeRow>> =>
    query(
      "Could not list plan nodes.",
      sql<PlanNodeDb>`SELECT * FROM fork_orch_plan_nodes WHERE plan_id = ${planId}
        ORDER BY sort_key, node_id`.pipe(Effect.map((rows) => rows.map(toNode))),
    );

  const listRunningNodes = (planId?: string): StoreResult<ReadonlyArray<PlanNodeRow>> =>
    query(
      "Could not list running plan nodes.",
      planId === undefined
        ? sql<PlanNodeDb>`SELECT n.* FROM fork_orch_plan_nodes n
            JOIN fork_orch_plans p ON p.plan_id = n.plan_id
            WHERE p.state = 'active' AND n.status = 'running'
            ORDER BY n.plan_id, n.sort_key, n.node_id`.pipe(Effect.map((rows) => rows.map(toNode)))
        : sql<PlanNodeDb>`SELECT * FROM fork_orch_plan_nodes
            WHERE plan_id = ${planId} AND status = 'running'
            ORDER BY sort_key, node_id`.pipe(Effect.map((rows) => rows.map(toNode))),
    );

  const listRunningBoundThreads = (): StoreResult<ReadonlyArray<PlanBoundThread>> =>
    query(
      "Could not list bound plan threads.",
      sql<{
        readonly plan_id: string;
        readonly node_id: string;
        readonly root_thread_id: string;
        readonly thread_id: string;
      }>`SELECT n.plan_id, n.node_id, p.root_thread_id, n.thread_id
        FROM fork_orch_plan_nodes n
        JOIN fork_orch_plans p ON p.plan_id = n.plan_id
        WHERE n.thread_id IS NOT NULL AND n.status = 'running' AND p.state = 'active'`.pipe(
        Effect.map((rows) =>
          rows.map((row) => ({
            planId: row.plan_id,
            nodeId: row.node_id,
            rootThreadId: row.root_thread_id,
            threadId: row.thread_id,
          })),
        ),
      ),
    );

  const findRunningNodeByThread = (threadId: string): StoreResult<PlanBoundThread | null> =>
    query(
      "Could not look up the plan node by thread.",
      sql<{
        readonly plan_id: string;
        readonly node_id: string;
        readonly root_thread_id: string;
        readonly thread_id: string;
      }>`SELECT n.plan_id, n.node_id, p.root_thread_id, n.thread_id
        FROM fork_orch_plan_nodes n
        JOIN fork_orch_plans p ON p.plan_id = n.plan_id
        WHERE n.thread_id = ${threadId} AND n.status = 'running' AND p.state = 'active'
        LIMIT 1`.pipe(
        Effect.map((rows) =>
          rows[0] === undefined
            ? null
            : {
                planId: rows[0].plan_id,
                nodeId: rows[0].node_id,
                rootThreadId: rows[0].root_thread_id,
                threadId: rows[0].thread_id,
              },
        ),
      ),
    );

  const addNode = (planId: string, input: PlanNodeCreateInput): StoreResult<PlanNodeRow> =>
    query(
      "Could not add the plan node.",
      Effect.gen(function* () {
        const at = yield* now;
        const sortKey = input.sortKey ?? (yield* nextNodeSortKeySql(planId));
        yield* insertNodeSql(planId, input, sortKey, at);
        yield* markStructuralSql(planId, at);
        return (yield* readNode(planId, input.nodeId))!;
      }),
    );

  const patchNodeSql = Effect.fn("PlanStore.patchNodeSql")(function* (
    planId: string,
    nodeId: string,
    patch: PlanNodePatchInput,
    at: string,
  ) {
    const current = yield* readNode(planId, nodeId);
    if (current === null) return null;
    const expectedStatus = patch.expectedStatus ?? null;
    const hasExpectedAttempt = patch.expectedAttemptId !== undefined;
    const expectedAttempt = patch.expectedAttemptId ?? null;
    const expectedEpoch = patch.expectedEpoch ?? null;
    const next = {
      title: patch.title ?? current.title,
      spec: patch.spec !== undefined ? patch.spec : current.spec,
      artifactPath: patch.artifactPath !== undefined ? patch.artifactPath : current.artifactPath,
      reviewSlot: patch.reviewSlot !== undefined ? patch.reviewSlot : current.reviewSlot,
      exclusiveResource:
        patch.exclusiveResource !== undefined ? patch.exclusiveResource : current.exclusiveResource,
      ownedFiles: patch.ownedFiles ?? current.ownedFiles,
      produces: patch.produces ?? current.produces,
      consumes: patch.consumes ?? current.consumes,
      allowEmpty: patch.allowEmpty ?? current.allowEmpty,
      sortKey: patch.sortKey ?? current.sortKey,
    };
    const structural =
      encodeJson(next) !==
      encodeJson({
        title: current.title,
        spec: current.spec,
        artifactPath: current.artifactPath,
        reviewSlot: current.reviewSlot,
        exclusiveResource: current.exclusiveResource,
        ownedFiles: current.ownedFiles,
        produces: current.produces,
        consumes: current.consumes,
        allowEmpty: current.allowEmpty,
        sortKey: current.sortKey,
      });
    const amendsRunningOwned =
      current.status === "running" &&
      patch.ownedFiles !== undefined &&
      encodeJson(next.ownedFiles) !== encodeJson(current.ownedFiles);
    if (amendsRunningOwned && patch.amendAttemptId === undefined) {
      return yield* Effect.die(
        new Error("updateNode: amendAttemptId is required to change ownedFiles while running."),
      );
    }
    const amendAttemptId = amendsRunningOwned ? patch.amendAttemptId : undefined;
    const rows = yield* sql<PlanNodeDb>`UPDATE fork_orch_plan_nodes SET
        title = ${next.title},
        allow_empty = ${next.allowEmpty ? 1 : 0},
        owned_json = ${encodeJson(next.ownedFiles)},
        produces_json = ${encodeJson(next.produces)},
        consumes_json = ${encodeJson(next.consumes)},
        artifact_path = ${next.artifactPath},
        notes = ${patch.notes !== undefined ? patch.notes : current.notes},
        spec = ${next.spec},
        sort_key = ${next.sortKey},
        review_slot = ${next.reviewSlot},
        exclusive_resource = ${next.exclusiveResource},
        revision = revision + 1,
        updated_at = ${at}
      WHERE plan_id = ${planId}
        AND node_id = ${nodeId}
        AND (${expectedStatus} IS NULL OR status = ${expectedStatus})
        AND (${hasExpectedAttempt ? 1 : 0} = 0 OR launch_attempt_id IS ${expectedAttempt})
        AND (${expectedEpoch} IS NULL OR dispatch_epoch = ${expectedEpoch})
      RETURNING *`;
    if (rows[0] === undefined) return null;
    if (amendAttemptId !== undefined) {
      // T-A1 keeps attempts append-only, so the amended ownedFiles open a new window instead.
      yield* closeAttemptsSql(planId, nodeId, at);
      yield* sql`INSERT INTO fork_orch_plan_attempts (
          plan_id, node_id, launch_attempt_id, owned_json, started_at, ended_at
        ) VALUES (
          ${planId}, ${nodeId}, ${amendAttemptId}, ${rows[0].owned_json}, ${at}, NULL
        )`;
    }
    return { node: toNode(rows[0]), structural };
  });

  const removeNodeSql = Effect.fn("PlanStore.removeNodeSql")(function* (
    planId: string,
    nodeId: string,
  ) {
    const existing = yield* readNode(planId, nodeId);
    if (existing === null) return false;
    yield* sql`DELETE FROM fork_orch_plan_edges WHERE plan_id = ${planId} AND node_id = ${nodeId}`;
    const rows = yield* sql<{ readonly node_id: string }>`DELETE FROM fork_orch_plan_nodes
      WHERE plan_id = ${planId} AND node_id = ${nodeId} RETURNING node_id`;
    return rows.length > 0;
  });

  const replaceDepsSql = Effect.fn("PlanStore.replaceDepsSql")(function* (
    planId: string,
    nodeId: string,
    dependsOn: ReadonlyArray<string>,
  ) {
    const existingRows = yield* sql<{
      readonly depends_on: string;
      readonly effective: string;
    }>`SELECT e.depends_on, COALESCE(d.compacted_into, e.depends_on) AS effective
      FROM fork_orch_plan_edges e
      JOIN fork_orch_plan_nodes d ON d.plan_id = e.plan_id AND d.node_id = e.depends_on
      WHERE e.plan_id = ${planId} AND e.node_id = ${nodeId}`;
    const desired = new Set(dependsOn);
    const covered = new Set<string>();
    let changed = false;
    for (const row of existingRows) {
      if (desired.has(row.effective) || desired.has(row.depends_on)) {
        covered.add(row.effective);
        covered.add(row.depends_on);
      } else {
        yield* sql`DELETE FROM fork_orch_plan_edges
          WHERE plan_id = ${planId} AND node_id = ${nodeId} AND depends_on = ${row.depends_on}`;
        changed = true;
      }
    }
    for (const dep of desired) {
      if (!covered.has(dep)) {
        yield* sql`INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on)
          VALUES (${planId}, ${nodeId}, ${dep})`;
        changed = true;
      }
    }
    return changed;
  });

  const updateNode = (
    planId: string,
    nodeId: string,
    patch: PlanNodePatchInput,
  ): StoreResult<PlanNodeRow | null> =>
    query(
      "Could not update the plan node.",
      Effect.gen(function* () {
        const at = yield* now;
        const updated = yield* patchNodeSql(planId, nodeId, patch, at);
        if (updated === null) return null;
        yield* updated.structural ? markStructuralSql(planId, at) : bumpPlanSql(planId, at);
        return updated.node;
      }),
    );

  const removeNode = (planId: string, nodeId: string): StoreResult<boolean> =>
    query(
      "Could not remove the plan node.",
      Effect.gen(function* () {
        const removed = yield* removeNodeSql(planId, nodeId);
        if (!removed) return false;
        yield* markStructuralSql(planId, yield* now);
        return true;
      }),
    );

  const applyShape = (planId: string, input: ShapeApplyInput): StoreResult<void> => {
    if (input.writes.length === 0) return Effect.void;
    return guard(
      "Could not apply the plan shape update.",
      sql.withTransaction(
        Effect.gen(function* () {
          const at = yield* now;
          const legacyDelta = new Set<string>();
          for (const write of input.writes) {
            const prefix = write.opPrefix;
            const wrap = <A>(
              baseMessage: string,
              effect: Effect.Effect<A, SqlError>,
            ): StoreResult<A> =>
              query(baseMessage, effect).pipe(
                Effect.mapError((err) =>
                  prefix === undefined ? err : makeError(`${prefix}: ${err.message}`, err.cause),
                ),
              );
            if (write.kind === "insertNode") {
              yield* wrap(
                "Could not add the plan node.",
                Effect.gen(function* () {
                  const sortKey = write.input.sortKey ?? (yield* nextNodeSortKeySql(planId));
                  yield* insertNodeSql(planId, write.input, sortKey, at);
                  for (const dep of new Set(write.deps)) {
                    yield* sql`INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on)
                      VALUES (${planId}, ${write.input.nodeId}, ${dep})`;
                  }
                }),
              );
              legacyDelta.add(write.input.nodeId);
            } else if (write.kind === "patchNode") {
              const patched = yield* wrap(
                "Could not update the plan node.",
                Effect.gen(function* () {
                  const updated = yield* patchNodeSql(planId, write.nodeId, write.patch, at);
                  if (updated === null) return null;
                  const depsChanged =
                    write.deps !== undefined &&
                    (yield* replaceDepsSql(planId, write.nodeId, write.deps));
                  if (updated.structural || depsChanged) legacyDelta.add(write.nodeId);
                  return updated;
                }),
              );
              if (patched === null) {
                return yield* makeError(
                  prefix === undefined
                    ? `Could not update the plan node "${write.nodeId}".`
                    : `${prefix}: Could not update the plan node "${write.nodeId}".`,
                );
              }
            } else {
              const removed = yield* wrap(
                "Could not remove the plan node.",
                removeNodeSql(planId, write.nodeId),
              );
              if (!removed) {
                return yield* makeError(
                  prefix === undefined
                    ? `Could not remove the plan node "${write.nodeId}".`
                    : `${prefix}: Could not remove the plan node "${write.nodeId}".`,
                );
              }
            }
          }
          const delta = input.reviewDelta ?? (input.structural ? legacyDelta : new Set<string>());
          const structural = input.reviewDelta === undefined ? input.structural : delta.size > 0;
          yield* query(
            "Could not bump the plan revision.",
            Effect.gen(function* () {
              if (delta.size > 0) {
                yield* sql`UPDATE fork_orch_plan_nodes SET review_pending = 1
                  WHERE plan_id = ${planId} AND compacted_into IS NULL AND review_pending = 0
                    AND status <> 'done'
                    AND kind NOT IN (SELECT value FROM json_each(${REVIEW_EXEMPT_KINDS_JSON}))
                    AND node_id IN (SELECT value FROM json_each(${encodeJson([...delta])}))`;
              }
              yield* structural ? markStructuralSql(planId, at) : bumpPlanSql(planId, at);
            }),
          );
        }),
      ),
    );
  };

  const transitionNodeToPending = (
    planId: string,
    nodeId: string,
    options?: {
      readonly notes?: string | null | undefined;
      readonly expectedStatus?: PlanNodeStatus | undefined;
      readonly expectedAttemptId?: string | null | undefined;
      readonly expectedEpoch?: number | undefined;
    },
  ): StoreResult<PlanNodeRow | null> =>
    query(
      "Could not reset the plan node to pending.",
      sql.withTransaction(
        Effect.gen(function* () {
          const at = yield* now;
          const current = yield* readNode(planId, nodeId);
          const updated = yield* resetNodeToPendingSql(planId, nodeId, at, options);
          if (updated !== null) {
            yield* isStructuralTransition(current, "pending")
              ? markStructuralSql(planId, at)
              : bumpPlanSql(planId, at);
          }
          return updated;
        }),
      ),
    );

  const transitionNodeStatus = (
    planId: string,
    nodeId: string,
    input: PlanNodeTransitionInput,
  ): StoreResult<PlanNodeRow | null> =>
    input.status === "pending"
      ? transitionNodeToPending(planId, nodeId, {
          notes: input.notes,
          expectedStatus: input.expectedStatus,
          expectedAttemptId: input.expectedAttemptId,
          expectedEpoch: input.expectedEpoch,
        })
      : query(
          "Could not update the plan node status.",
          sql.withTransaction(
            Effect.gen(function* () {
              const at = yield* now;
              const current = yield* readNode(planId, nodeId);
              const setNotes = input.notes !== undefined;
              const setStamp = input.stampId !== undefined;
              const setHead = input.verifiedHeadSha !== undefined;
              const isDone = input.status === "done";
              const doneVia = input.status === "done" ? input.doneVia : null;
              const attestedSha = input.status === "done" ? (input.attestedSha ?? null) : null;
              const setFinished =
                input.status === "done" ||
                input.status === "failed" ||
                (current?.status === "running" && input.status === "blocked");
              const expectedStatus = input.expectedStatus ?? null;
              const hasExpectedAttempt = input.expectedAttemptId !== undefined;
              const expectedAttempt = input.expectedAttemptId ?? null;
              const expectedEpoch = input.expectedEpoch ?? null;
              const rows = yield* sql<PlanNodeDb>`UPDATE fork_orch_plan_nodes SET
                status = ${input.status},
                notes = CASE WHEN ${setNotes ? 1 : 0} = 1 THEN ${input.notes ?? null} ELSE notes END,
                stamp_id = CASE WHEN ${setStamp ? 1 : 0} = 1 THEN ${input.stampId ?? null} ELSE stamp_id END,
                verified_head_sha = CASE WHEN ${setHead ? 1 : 0} = 1 THEN ${input.verifiedHeadSha ?? null} ELSE verified_head_sha END,
                done_via = CASE WHEN ${isDone ? 1 : 0} = 1 THEN ${doneVia} ELSE NULL END,
                attested_sha = CASE WHEN ${isDone ? 1 : 0} = 1 THEN ${attestedSha} ELSE NULL END,
                finished_at = CASE WHEN ${setFinished ? 1 : 0} = 1 THEN ${at} ELSE finished_at END,
                review_pending = CASE WHEN ${isDone ? 1 : 0} = 1 THEN review_pending ELSE ${reopenReviewPendingSql()} END,
                revision = revision + 1,
                updated_at = ${at}
              WHERE plan_id = ${planId}
                AND node_id = ${nodeId}
                AND (${expectedStatus} IS NULL OR status = ${expectedStatus})
                AND (${hasExpectedAttempt ? 1 : 0} = 0 OR launch_attempt_id IS ${expectedAttempt})
                AND (${expectedEpoch} IS NULL OR dispatch_epoch = ${expectedEpoch})
              RETURNING *`;
              if (rows[0] === undefined) return null;
              yield* closeAttemptsSql(planId, nodeId, at);
              yield* isStructuralTransition(current, input.status)
                ? markStructuralSql(planId, at)
                : bumpPlanSql(planId, at);
              return toNode(rows[0]);
            }),
          ),
        );

  const claimNode = (
    planId: string,
    nodeId: string,
    input: PlanNodeClaimInput,
  ): StoreResult<PlanNodeRow | null> =>
    query(
      "Could not claim the plan node.",
      Effect.gen(function* () {
        const at = yield* now;
        const setNotes = input.notes !== undefined;
        const rows = yield* sql<PlanNodeDb>`UPDATE fork_orch_plan_nodes SET
            status = 'running',
            notes = CASE WHEN ${setNotes ? 1 : 0} = 1 THEN ${input.notes ?? null} ELSE notes END,
            launch_attempt_id = ${input.launchAttemptId},
            launch_count = launch_count + 1,
            dispatch_command_id = ${input.dispatchCommandId},
            client_request_alias = ${input.clientRequestAlias},
            dispatch_epoch = dispatch_epoch + 1,
            claimed_at = ${at},
            claim_root_head = ${input.claimRootHead},
            thread_id = ${input.threadId ?? null},
            task_id = ${input.taskId ?? null},
            worktree_path = ${input.worktreePath ?? null},
            base_commit_sha = ${input.baseCommitSha ?? null},
            base_source = ${input.baseSource ?? null},
            reuse_thread_id = ${input.reuseThreadId ?? null},
            base_tree = ${input.baseTree ?? null},
            stamp_id = NULL,
            verified_head_sha = NULL,
            started_at = ${at},
            finished_at = NULL,
            revision = revision + 1,
            updated_at = ${at}
          WHERE plan_id = ${planId} AND node_id = ${nodeId}
            AND (
              status = 'pending'
              OR (${input.allowFromFailed ? 1 : 0} = 1 AND status = 'failed')
              OR (${input.allowFromBlocked ? 1 : 0} = 1 AND status = 'blocked')
            )
            AND (exclusive_resource IS NULL OR NOT EXISTS (
              SELECT 1
              FROM fork_orch_reservations r
              JOIN fork_orch_plans owner ON owner.root_thread_id = r.root_thread_id
              WHERE owner.plan_id = ${planId}
                AND r.exclusive_resource = fork_orch_plan_nodes.exclusive_resource
                AND r.state <> 'released'
            ))
            AND NOT EXISTS (
              WITH RECURSIVE prereq(node_id) AS (
                SELECT e.depends_on
                FROM fork_orch_plan_edges e
                WHERE e.plan_id = ${planId} AND e.node_id = ${nodeId}
                UNION
                SELECT e.depends_on
                FROM prereq p
                JOIN fork_orch_plan_nodes pn
                  ON pn.plan_id = ${planId} AND pn.node_id = p.node_id AND pn.kind = 'decision'
                JOIN fork_orch_plan_edges e
                  ON e.plan_id = ${planId} AND e.node_id = p.node_id
              )
              SELECT 1
              FROM prereq p
              JOIN fork_orch_plan_nodes d
                ON d.plan_id = ${planId} AND d.node_id = p.node_id
              WHERE d.status <> 'done'
            )
          RETURNING *`;
        if (rows[0] === undefined) return null;
        yield* sql`INSERT INTO fork_orch_plan_attempts (
            plan_id, node_id, launch_attempt_id, owned_json, started_at, ended_at
          ) VALUES (
            ${planId}, ${nodeId}, ${input.launchAttemptId}, ${rows[0].owned_json}, ${at}, NULL
          )`;
        yield* bumpPlanSql(planId, at);
        return toNode(rows[0]);
      }),
    );

  const bumpNodeDispatchEpoch = (
    planId: string,
    nodeId: string,
    launchAttemptId: string,
  ): StoreResult<PlanNodeRow | null> =>
    query(
      "Could not bump the dispatch epoch.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows = yield* sql<PlanNodeDb>`UPDATE fork_orch_plan_nodes SET
            dispatch_epoch = dispatch_epoch + 1,
            updated_at = ${at}
          WHERE plan_id = ${planId} AND node_id = ${nodeId}
            AND status = 'running' AND launch_attempt_id = ${launchAttemptId}
          RETURNING *`;
        return rows[0] === undefined ? null : toNode(rows[0]);
      }),
    );

  const bindNodeExecution = (
    planId: string,
    nodeId: string,
    input: PlanNodeBindInput,
  ): StoreResult<PlanNodeRow | null> =>
    query(
      "Could not bind execution to the plan node.",
      Effect.gen(function* () {
        const at = yield* now;
        const expectedEpoch = input.expectedEpoch ?? null;
        const hasBase = input.baseCommitSha !== undefined || input.baseSource !== undefined;
        const rows = yield* sql<PlanNodeDb>`UPDATE fork_orch_plan_nodes SET
            thread_id = ${input.threadId},
            task_id = ${input.taskId},
            worktree_path = COALESCE(worktree_path, ${input.worktreePath ?? null}),
            base_commit_sha = CASE
              WHEN base_source IN ('prepared', 'manual') THEN base_commit_sha
              WHEN ${hasBase ? 1 : 0} = 1 THEN ${input.baseCommitSha ?? null}
              ELSE base_commit_sha
            END,
            base_source = CASE
              WHEN base_source IN ('prepared', 'manual') THEN base_source
              WHEN ${hasBase ? 1 : 0} = 1 THEN ${input.baseSource ?? null}
              ELSE base_source
            END,
            revision = revision + 1,
            updated_at = ${at}
          WHERE plan_id = ${planId}
            AND node_id = ${nodeId}
            AND status = 'running'
            AND launch_attempt_id = ${input.launchAttemptId}
            AND (${expectedEpoch} IS NULL OR dispatch_epoch = ${expectedEpoch})
          RETURNING *`;
        if (rows[0] === undefined) return null;
        yield* bumpPlanSql(planId, at);
        return toNode(rows[0]);
      }),
    );

  const pinNodeBase = (
    planId: string,
    nodeId: string,
    input: PlanNodePinBaseInput,
  ): StoreResult<PlanNodeRow | null> =>
    query(
      "Could not pin the plan node base commit.",
      Effect.gen(function* () {
        const at = yield* now;
        const allowUnknown = input.allowOverwriteUnknown === true ? 1 : 0;
        const rows = yield* sql<PlanNodeDb>`UPDATE fork_orch_plan_nodes SET
            worktree_path = COALESCE(worktree_path, ${input.worktreePath ?? null}),
            base_commit_sha = ${input.baseCommitSha},
            base_source = ${input.baseSource},
            revision = revision + 1,
            updated_at = ${at}
          WHERE plan_id = ${planId}
            AND node_id = ${nodeId}
            AND status = 'running'
            AND launch_attempt_id = ${input.launchAttemptId}
            AND (base_source IS NULL OR (${allowUnknown} = 1 AND base_source = 'unknown'))
          RETURNING *`;
        if (rows[0] === undefined) return null;
        yield* bumpPlanSql(planId, at);
        return toNode(rows[0]);
      }),
    );

  const listEdges = (planId: string): StoreResult<ReadonlyArray<PlanEdgeRow>> =>
    query(
      "Could not list plan edges.",
      sql<PlanEdgeDb>`SELECT * FROM fork_orch_plan_edges WHERE plan_id = ${planId}
        ORDER BY node_id, depends_on`.pipe(Effect.map((rows) => rows.map(toEdge))),
    );

  const addEdge = (planId: string, nodeId: string, dependsOn: string): StoreResult<boolean> =>
    query(
      "Could not add the plan edge.",
      Effect.gen(function* () {
        const rows = yield* sql<{ readonly node_id: string }>`INSERT INTO fork_orch_plan_edges
          (plan_id, node_id, depends_on) VALUES (${planId}, ${nodeId}, ${dependsOn})
          ON CONFLICT (plan_id, node_id, depends_on) DO NOTHING
          RETURNING node_id`;
        if (rows.length === 0) return false;
        yield* markStructuralSql(planId, yield* now);
        return true;
      }),
    );

  const removeEdge = (planId: string, nodeId: string, dependsOn: string): StoreResult<boolean> =>
    query(
      "Could not remove the plan edge.",
      Effect.gen(function* () {
        const rows = yield* sql<{ readonly node_id: string }>`DELETE FROM fork_orch_plan_edges
          WHERE plan_id = ${planId} AND node_id = ${nodeId} AND depends_on = ${dependsOn}
          RETURNING node_id`;
        if (rows.length === 0) return false;
        yield* markStructuralSql(planId, yield* now);
        return true;
      }),
    );

  const replaceNodeDependencies = (
    planId: string,
    nodeId: string,
    dependsOn: ReadonlyArray<string>,
  ): StoreResult<void> =>
    query(
      "Could not update node dependencies.",
      Effect.gen(function* () {
        if (yield* replaceDepsSql(planId, nodeId, dependsOn)) {
          yield* markStructuralSql(planId, yield* now);
        }
      }),
    );

  const getFinding = (planId: string, findingId: string): StoreResult<PlanFindingRow | null> =>
    query("Could not read the plan finding.", readFinding(planId, findingId));

  function listFindings(planId: string): StoreResult<ReadonlyArray<PlanFindingRow>>;
  function listFindings(planId: string, opts: PlanFindingsQuery): StoreResult<PlanFindingsPage>;
  function listFindings(
    planId: string,
    opts?: PlanFindingsQuery,
  ): StoreResult<ReadonlyArray<PlanFindingRow> | PlanFindingsPage> {
    if (opts === undefined) {
      return query(
        "Could not list plan findings.",
        sql<PlanFindingDb>`SELECT * FROM fork_orch_plan_findings WHERE plan_id = ${planId}`.pipe(
          Effect.map((rows) =>
            rows
              .map(toFinding)
              .toSorted((a, b) => numericSuffix(a.findingId) - numericSuffix(b.findingId)),
          ),
        ),
      );
    }
    const limit = Math.max(1, Math.floor(opts.limit));
    const nodeId = opts.nodeId ?? null;
    const severity = opts.severity ?? null;
    return query(
      "Could not list plan findings.",
      Effect.gen(function* () {
        const rows = yield* sql<PlanFindingDb>`SELECT * FROM fork_orch_plan_findings
          WHERE plan_id = ${planId}
            AND status IN (SELECT value FROM json_each(${encodeJson(opts.statuses ?? OPEN_FINDING_STATUSES)}))
            AND (${nodeId} IS NULL OR node_id = ${nodeId})
            AND (${severity} IS NULL OR severity = ${severity})
            AND CAST(substr(finding_id, 2) AS INTEGER) > ${opts.afterNumber ?? 0}
          ORDER BY CAST(substr(finding_id, 2) AS INTEGER)
          LIMIT ${limit + 1}`;
        const [counts] = yield* sql<{
          readonly n_total: number;
          readonly n_open: number;
          readonly n_assigned: number;
          readonly n_resolved: number;
          readonly n_deferred: number;
        }>`SELECT count(*) AS n_total,
            coalesce(sum(status = 'open'), 0) AS n_open,
            coalesce(sum(status = 'assigned'), 0) AS n_assigned,
            coalesce(sum(status = 'verified_closed'), 0) AS n_resolved,
            coalesce(sum(status = 'owner_deferred'), 0) AS n_deferred
          FROM fork_orch_plan_findings WHERE plan_id = ${planId}`;
        return {
          findings: rows.slice(0, limit).map(toFinding),
          hasMore: rows.length > limit,
          counts: {
            total: counts?.n_total ?? 0,
            open: counts?.n_open ?? 0,
            assigned: counts?.n_assigned ?? 0,
            resolved: counts?.n_resolved ?? 0,
            deferred: counts?.n_deferred ?? 0,
          },
        } satisfies PlanFindingsPage;
      }),
    );
  }

  const addFinding = (planId: string, input: PlanFindingCreateInput): StoreResult<PlanFindingRow> =>
    query(
      "Could not add the plan finding.",
      Effect.gen(function* () {
        const at = yield* now;
        const [allocated] = yield* sql<{ readonly allocated: number }>`UPDATE fork_orch_plans
          SET next_finding = next_finding + 1, revision = revision + 1, updated_at = ${at}
          WHERE plan_id = ${planId} AND state = 'active'
          RETURNING next_finding - 1 AS allocated`;
        const findingId = `F${allocated?.allocated ?? 1}`;
        const status = input.status ?? (input.nodeId !== null ? "assigned" : "open");
        yield* sql`INSERT INTO fork_orch_plan_findings (
          plan_id, finding_id, source, severity, summary, node_id, status, deferred_by,
          note, created_by, closed_by, revision, created_at, updated_at
        ) VALUES (
          ${planId}, ${findingId}, ${input.source}, ${input.severity}, ${input.summary},
          ${input.nodeId}, ${status}, NULL, ${input.note ?? null}, ${input.createdBy},
          NULL, 1, ${at}, ${at}
        )`;
        return (yield* readFinding(planId, findingId))!;
      }),
    );

  const ensureFindingsCapacitySql = Effect.fn("PlanStore.ensureFindingsCapacity")(function* (
    planId: string,
    reactivatingCount: number,
  ) {
    if (reactivatingCount === 0) return;
    const [row] = yield* sql<{ readonly n: number }>`SELECT count(*) AS n
      FROM fork_orch_plan_findings
      WHERE plan_id = ${planId} AND status IN ('open', 'assigned')`;
    const activeCount = row?.n ?? 0;
    if (activeCount + reactivatingCount <= PLAN_LIMITS.maxFindings) return;
    return yield* makeError(
      `Plan already has ${activeCount} open or assigned findings; reopening ${reactivatingCount} more would exceed ${PLAN_LIMITS.maxFindings}. Close some first.`,
      new PlanFindingsLimitExceeded({
        activeCount,
        reactivatingCount,
        limit: PLAN_LIMITS.maxFindings,
      }),
    );
  });

  const updateFinding = (
    planId: string,
    findingId: string,
    patch: PlanFindingUpdateInput,
  ): StoreResult<PlanFindingRow | null> =>
    guard(
      "Could not update the plan finding.",
      sql.withTransaction(
        Effect.gen(function* () {
          const current = yield* readFinding(planId, findingId);
          if (current === null) return null;
          const at = yield* now;
          const nextNodeId = patch.nodeId !== undefined ? patch.nodeId : current.nodeId;
          const nextStatus = patch.status ?? current.status;
          yield* ensureFindingsCapacitySql(
            planId,
            isActiveFindingStatus(nextStatus) && !isActiveFindingStatus(current.status) ? 1 : 0,
          );
          const nextDeferredBy =
            patch.deferredBy !== undefined ? patch.deferredBy : current.deferredBy;
          const nextNote = patch.note !== undefined ? patch.note : current.note;
          const nextClosedBy = patch.closedBy !== undefined ? patch.closedBy : current.closedBy;
          const rows = yield* sql<PlanFindingDb>`UPDATE fork_orch_plan_findings SET
            node_id = ${nextNodeId},
            status = ${nextStatus},
            deferred_by = ${nextDeferredBy},
            note = ${nextNote},
            closed_by = ${nextClosedBy},
            revision = revision + 1,
            updated_at = ${at}
          WHERE plan_id = ${planId} AND finding_id = ${findingId}
          RETURNING *`;
          if (rows[0] === undefined) return null;
          yield* bumpPlanSql(planId, at);
          return toFinding(rows[0]);
        }),
      ),
    );

  const getDecision = (planId: string, decisionId: string): StoreResult<PlanDecisionRow | null> =>
    query("Could not read the plan decision.", readDecision(planId, decisionId));

  const getDecisionByNode = (planId: string, nodeId: string): StoreResult<PlanDecisionRow | null> =>
    query(
      "Could not read the plan decision by node.",
      sql<PlanDecisionDb>`SELECT * FROM fork_orch_plan_decisions
        WHERE plan_id = ${planId} AND node_id = ${nodeId}`.pipe(
        Effect.map((rows) => (rows[0] === undefined ? null : toDecision(rows[0]))),
      ),
    );

  const listDecisions = (planId: string): StoreResult<ReadonlyArray<PlanDecisionRow>> =>
    query(
      "Could not list plan decisions.",
      sql<PlanDecisionDb>`SELECT * FROM fork_orch_plan_decisions WHERE plan_id = ${planId}`.pipe(
        Effect.map((rows) =>
          rows
            .map(toDecision)
            .toSorted((a, b) => numericSuffix(a.decisionId) - numericSuffix(b.decisionId)),
        ),
      ),
    );

  const addDecision = (
    planId: string,
    input: PlanDecisionCreateInput,
  ): StoreResult<{ readonly decision: PlanDecisionRow; readonly node: PlanNodeRow }> =>
    query(
      "Could not add the plan decision.",
      Effect.gen(function* () {
        const at = yield* now;
        const [allocated] = yield* sql<{ readonly allocated: number }>`UPDATE fork_orch_plans
          SET next_decision = next_decision + 1, revision = revision + 1, updated_at = ${at}
          WHERE plan_id = ${planId} AND state = 'active'
          RETURNING next_decision - 1 AS allocated`;
        const decisionId = `D${allocated?.allocated ?? 1}`;
        const sortKey = input.sortKey ?? (yield* nextNodeSortKeySql(planId));
        yield* insertNodeSql(
          planId,
          { nodeId: input.nodeId, title: input.title, kind: "decision" },
          sortKey,
          at,
        );
        // Prerequisite edges must be inserted before the pending decision row so T-E4 permits creation.
        for (const dep of input.dependsOn ?? []) {
          yield* sql`INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on)
            VALUES (${planId}, ${input.nodeId}, ${dep})`;
        }
        yield* sql`INSERT INTO fork_orch_plan_decisions (
          plan_id, decision_id, node_id, question, options_json, linked_json, status,
          answer, option_id, deferred_json, resolved_by, resolved_at,
          created_by, revision, created_at, updated_at, context, supersedes_decision_id
        ) VALUES (
          ${planId}, ${decisionId}, ${input.nodeId}, ${input.question},
          ${encodeJson(input.options ?? [])},
          ${encodeJson(input.linkedFindingIds ?? [])},
          'pending', NULL, NULL, '[]', NULL, NULL,
          ${input.createdBy}, 1, ${at}, ${at},
          ${input.context ?? null}, ${input.supersedesDecisionId ?? null}
        )`;
        for (const gated of input.gates ?? []) {
          yield* sql`INSERT INTO fork_orch_plan_edges (plan_id, node_id, depends_on)
            VALUES (${planId}, ${gated}, ${input.nodeId})
            ON CONFLICT (plan_id, node_id, depends_on) DO NOTHING`;
        }
        return {
          decision: (yield* readDecision(planId, decisionId))!,
          node: (yield* readNode(planId, input.nodeId))!,
        };
      }),
    );

  const resolveDecision = (
    planId: string,
    decisionId: string,
    input: PlanDecisionResolveInput,
  ): StoreResult<{
    readonly decision: PlanDecisionRow;
    readonly node: PlanNodeRow;
    readonly deferredFindingIds: ReadonlyArray<string>;
  } | null> =>
    query(
      "Could not resolve the plan decision.",
      Effect.gen(function* () {
        const current = yield* readDecision(planId, decisionId);
        if (current === null) return null;
        const at = yield* now;
        const deferred = [...new Set(input.deferredFindingIds)];
        yield* sql`UPDATE fork_orch_plan_decisions SET
            status = 'resolved',
            answer = ${input.answer},
            option_id = ${input.optionId},
            deferred_json = ${encodeJson(deferred)},
            resolved_by = ${input.resolvedBy},
            resolved_at = ${at},
            revision = revision + 1,
            updated_at = ${at}
          WHERE plan_id = ${planId} AND decision_id = ${decisionId}`;
        const deferredActual: Array<string> = [];
        for (const findingId of deferred) {
          const rows = yield* sql<{ readonly finding_id: string }>`UPDATE fork_orch_plan_findings
            SET status = 'owner_deferred', deferred_by = ${decisionId},
              revision = revision + 1, updated_at = ${at}
            WHERE plan_id = ${planId} AND finding_id = ${findingId}
              AND status IN ('open', 'assigned')
            RETURNING finding_id`;
          if (rows.length > 0) deferredActual.push(findingId);
        }
        yield* sql`UPDATE fork_orch_plan_nodes SET
            status = 'done', done_via = 'decision', finished_at = ${at},
            revision = revision + 1, updated_at = ${at}
          WHERE plan_id = ${planId} AND node_id = ${current.nodeId}`;
        yield* bumpPlanSql(planId, at);
        return {
          decision: (yield* readDecision(planId, decisionId))!,
          node: (yield* readNode(planId, current.nodeId))!,
          deferredFindingIds: deferredActual,
        };
      }),
    );

  const reopenDecision = (
    planId: string,
    decisionId: string,
    outboxReason = "decision reopened",
  ): StoreResult<{
    readonly decision: PlanDecisionRow;
    readonly node: PlanNodeRow;
    readonly reopenedFindingIds: ReadonlyArray<string>;
    readonly abandonedOutbox: number;
    readonly abandonedBatchRows: ReadonlyArray<{
      readonly threadId: string;
      readonly title: string;
    }>;
  } | null> =>
    guard(
      "Could not reopen the plan decision.",
      sql.withTransaction(
        Effect.gen(function* () {
          const current = yield* readDecision(planId, decisionId);
          if (current === null) return null;
          const at = yield* now;
          const [deferred] = yield* sql<{ readonly n: number }>`SELECT count(*) AS n
          FROM fork_orch_plan_findings
          WHERE plan_id = ${planId} AND deferred_by = ${decisionId} AND status = 'owner_deferred'`;
          yield* ensureFindingsCapacitySql(planId, deferred?.n ?? 0);
          const reopenedRows = yield* sql<{
            readonly finding_id: string;
          }>`UPDATE fork_orch_plan_findings
          SET status = 'open', deferred_by = NULL, revision = revision + 1, updated_at = ${at}
          WHERE plan_id = ${planId} AND deferred_by = ${decisionId} AND status = 'owner_deferred'
          RETURNING finding_id`;
          yield* resetNodeToPendingSql(planId, current.nodeId, at);
          yield* sql`UPDATE fork_orch_plan_decisions SET
            status = 'pending',
            answer = NULL,
            option_id = NULL,
            deferred_json = '[]',
            resolved_by = NULL,
            resolved_at = NULL,
            revision = revision + 1,
            updated_at = ${at}
          WHERE plan_id = ${planId} AND decision_id = ${decisionId}`;
          const abandoned = yield* abandonDecisionOutboxSql(planId, outboxReason, at, decisionId);
          yield* bumpPlanSql(planId, at);
          return {
            decision: (yield* readDecision(planId, decisionId))!,
            node: (yield* readNode(planId, current.nodeId))!,
            reopenedFindingIds: reopenedRows
              .map((row) => row.finding_id)
              .toSorted((a, b) => numericSuffix(a) - numericSuffix(b)),
            abandonedOutbox: abandoned.count,
            abandonedBatchRows: abandoned.abandonedBatchRows,
          };
        }),
      ),
    );

  const listPendingDecisionHolds = (
    rootThreadId?: string,
  ): StoreResult<ReadonlyArray<PendingDecisionHold>> =>
    query(
      "Could not list pending plan decisions.",
      sql<PendingDecisionHoldDb>`SELECT
          d.plan_id,
          d.decision_id,
          d.node_id,
          p.root_thread_id,
          d.question,
          d.created_at,
          (WITH RECURSIVE prereq(node_id) AS (
              SELECT e.depends_on
              FROM fork_orch_plan_edges e
              WHERE e.plan_id = d.plan_id AND e.node_id = d.node_id
              UNION
              SELECT e.depends_on
              FROM prereq p
              JOIN fork_orch_plan_nodes pn
                ON pn.plan_id = d.plan_id AND pn.node_id = p.node_id AND pn.kind = 'decision'
              JOIN fork_orch_plan_edges e
                ON e.plan_id = d.plan_id AND e.node_id = p.node_id
            )
            SELECT count(*)
            FROM prereq p
            JOIN fork_orch_plan_nodes n ON n.plan_id = d.plan_id AND n.node_id = p.node_id
            WHERE n.status <> 'done'
          ) AS prerequisites_pending
        FROM fork_orch_plan_decisions d
        JOIN fork_orch_plans p ON p.plan_id = d.plan_id
        WHERE p.state = 'active'
          AND d.status = 'pending'
          AND (${rootThreadId ?? null} IS NULL OR p.root_thread_id = ${rootThreadId ?? null})
        ORDER BY d.created_at, d.decision_id`.pipe(
        Effect.map((rows) =>
          rows.map((row) => ({
            planId: row.plan_id,
            decisionId: row.decision_id,
            nodeId: row.node_id,
            rootThreadId: row.root_thread_id,
            question: row.question,
            createdAt: row.created_at,
            prerequisitesPending: row.prerequisites_pending,
          })),
        ),
      ),
    );

  const appendStamp = (
    planId: string,
    nodeId: string,
    input: PlanStampAppendInput,
  ): StoreResult<{ readonly stamp: PlanStampRow; readonly inserted: boolean }> =>
    query(
      "Could not append the verification stamp.",
      Effect.gen(function* () {
        const [existing] = yield* sql<PlanStampDb>`SELECT * FROM fork_orch_plan_stamps
          WHERE plan_id = ${planId}
            AND node_id = ${nodeId}
            AND launch_attempt_id = ${input.launchAttemptId}
            AND verified_head_sha = ${input.verifiedHeadSha}
            AND policy_revision = ${input.policyRevision}`;
        if (existing !== undefined) {
          return { stamp: toStamp(existing), inserted: false };
        }
        const at = yield* now;
        const [nextRow] = yield* sql<{
          readonly next: number;
        }>`SELECT coalesce(max(stamp_id), 0) + 1 AS next
          FROM fork_orch_plan_stamps WHERE plan_id = ${planId} AND node_id = ${nodeId}`;
        const stampId = nextRow?.next ?? 1;
        const inserted = yield* sql<{
          readonly stamp_id: number;
        }>`INSERT OR IGNORE INTO fork_orch_plan_stamps (
          plan_id, node_id, stamp_id, launch_attempt_id, worktree_path, base_commit_sha,
          verified_head_sha, diff_hash, policy_revision, changed_count, stats_json,
          verified_by, verified_at, evidence_kind, base_tree, verified_commit_sha
        ) VALUES (
          ${planId}, ${nodeId}, ${stampId}, ${input.launchAttemptId}, ${input.worktreePath},
          ${input.baseCommitSha}, ${input.verifiedHeadSha}, ${input.diffHash},
          ${input.policyRevision}, ${input.changedCount}, ${input.statsJson},
          ${input.verifiedBy}, ${at}, ${input.evidenceKind ?? "commit"}, ${input.baseTree ?? null},
          ${input.verifiedCommitSha ?? null}
        ) RETURNING stamp_id`;
        const [resolved] = yield* sql<PlanStampDb>`SELECT * FROM fork_orch_plan_stamps
          WHERE plan_id = ${planId}
            AND node_id = ${nodeId}
            AND launch_attempt_id = ${input.launchAttemptId}
            AND verified_head_sha = ${input.verifiedHeadSha}
            AND policy_revision = ${input.policyRevision}`;
        return { stamp: toStamp(resolved!), inserted: inserted.length > 0 };
      }),
    );

  const getStamp = (
    planId: string,
    nodeId: string,
    stampId: number,
  ): StoreResult<PlanStampRow | null> =>
    query("Could not read the verification stamp.", readStamp(planId, nodeId, stampId));

  const listStamps = (planId: string, nodeId?: string): StoreResult<ReadonlyArray<PlanStampRow>> =>
    query(
      "Could not list verification stamps.",
      nodeId === undefined
        ? sql<PlanStampDb>`SELECT * FROM fork_orch_plan_stamps WHERE plan_id = ${planId}
            ORDER BY node_id, stamp_id`.pipe(Effect.map((rows) => rows.map(toStamp)))
        : sql<PlanStampDb>`SELECT * FROM fork_orch_plan_stamps
            WHERE plan_id = ${planId} AND node_id = ${nodeId}
            ORDER BY stamp_id`.pipe(Effect.map((rows) => rows.map(toStamp))),
    );

  const countStamps = (planId: string, nodeId: string): StoreResult<number> =>
    query(
      "Could not count verification stamps.",
      sql<{ readonly n: number }>`SELECT count(*) AS n FROM fork_orch_plan_stamps
        WHERE plan_id = ${planId} AND node_id = ${nodeId}`.pipe(
        Effect.map((rows) => rows[0]?.n ?? 0),
      ),
    );

  const attachStampToNode = (
    planId: string,
    nodeId: string,
    stampId: number | null,
    verifiedHeadSha: string | null,
    markDone: boolean,
  ): StoreResult<PlanNodeRow | null> =>
    query(
      "Could not attach the verification stamp to the node.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows = markDone
          ? yield* sql<PlanNodeDb>`UPDATE fork_orch_plan_nodes SET
              stamp_id = ${stampId},
              verified_head_sha = ${verifiedHeadSha},
              status = 'done',
              done_via = 'verify',
              finished_at = ${at},
              revision = revision + 1,
              updated_at = ${at}
            WHERE plan_id = ${planId} AND node_id = ${nodeId}
            RETURNING *`
          : yield* sql<PlanNodeDb>`UPDATE fork_orch_plan_nodes SET
              stamp_id = ${stampId},
              verified_head_sha = ${verifiedHeadSha},
              revision = revision + 1,
              updated_at = ${at}
            WHERE plan_id = ${planId} AND node_id = ${nodeId}
            RETURNING *`;
        if (rows[0] === undefined) return null;
        if (markDone) yield* closeAttemptsSql(planId, nodeId, at);
        yield* bumpPlanSql(planId, at);
        return toNode(rows[0]);
      }),
    );

  const listAttempts = (
    planId: string,
    nodeId?: string,
  ): StoreResult<ReadonlyArray<PlanAttemptRow>> =>
    query(
      "Could not list plan attempts.",
      nodeId === undefined
        ? sql<PlanAttemptDb>`SELECT * FROM fork_orch_plan_attempts WHERE plan_id = ${planId}
            ORDER BY started_at, launch_attempt_id`.pipe(Effect.map((rows) => rows.map(toAttempt)))
        : sql<PlanAttemptDb>`SELECT * FROM fork_orch_plan_attempts
            WHERE plan_id = ${planId} AND node_id = ${nodeId}
            ORDER BY started_at, launch_attempt_id`.pipe(Effect.map((rows) => rows.map(toAttempt))),
    );

  const listOverlappingAttempts = (
    planId: string,
    window: {
      readonly excludeNodeId: string;
      readonly claimedAt: string;
      readonly verifyTime: string;
    },
  ): StoreResult<ReadonlyArray<PlanAttemptRow>> =>
    query(
      "Could not list overlapping plan attempts.",
      sql<PlanAttemptDb>`SELECT * FROM fork_orch_plan_attempts
        WHERE plan_id = ${planId}
          AND node_id <> ${window.excludeNodeId}
          AND started_at <= ${window.verifyTime}
          AND (ended_at IS NULL OR ended_at >= ${window.claimedAt})
        ORDER BY started_at, launch_attempt_id`.pipe(Effect.map((rows) => rows.map(toAttempt))),
    );

  const closeAttempts = (planId: string, nodeId: string): StoreResult<number> =>
    query(
      "Could not close plan attempts.",
      Effect.flatMap(now, (at) => closeAttemptsSql(planId, nodeId, at)),
    );

  const abandonDecisionOutbox = (
    planId: string,
    reason: string,
    decisionId?: string,
  ): StoreResult<number> =>
    query(
      "Could not abandon plan decision notes.",
      Effect.flatMap(now, (at) =>
        abandonDecisionOutboxSql(planId, reason, at, decisionId).pipe(
          Effect.map((result) => result.count),
        ),
      ),
    );

  const setTitle = (
    planId: string,
    title: string,
    atOverride?: string,
  ): StoreResult<PlanRow | null> =>
    query(
      "Could not rename the plan.",
      Effect.gen(function* () {
        const at = atOverride ?? (yield* now);
        const rows = yield* sql<PlanDb>`UPDATE fork_orch_plans
          SET title = ${title}, revision = revision + 1, updated_at = ${at}
          WHERE plan_id = ${planId} AND state = 'active'
          RETURNING *`;
        return rows[0] === undefined ? null : toPlan(rows[0]);
      }),
    );

  const readCompactedCountSql = (planId: string) =>
    sql<{ readonly compacted_count: number }>`SELECT compacted_count FROM fork_orch_plans
      WHERE plan_id = ${planId}`.pipe(Effect.map((rows) => rows[0]?.compacted_count ?? 0));

  // A resolved decision stays live while it gates nodes none of which is running or done; failed can still reset to pending.
  const reopenableDecisionNodesSql = (planId: string, decisionNodeIds: ReadonlyArray<string>) =>
    decisionNodeIds.length === 0
      ? Effect.succeed(new Set<string>() as ReadonlySet<string>)
      : sql<{ readonly origin: string }>`WITH RECURSIVE
          seed(origin) AS (SELECT value FROM json_each(${encodeJson(decisionNodeIds)})),
          down(origin, node_id) AS (
            SELECT s.origin, e.node_id FROM seed s
              JOIN fork_orch_plan_edges e ON e.plan_id = ${planId} AND e.depends_on = s.origin
            UNION
            SELECT d.origin, e.node_id FROM down d
              JOIN fork_orch_plan_edges e ON e.plan_id = ${planId} AND e.depends_on = d.node_id
          ),
          affected(origin, node_id) AS (
            SELECT origin, node_id FROM down
            UNION
            SELECT dec.node_id, f.node_id FROM fork_orch_plan_decisions dec
              JOIN fork_orch_plan_findings f
                ON f.plan_id = dec.plan_id AND f.deferred_by = dec.decision_id
              WHERE dec.plan_id = ${planId} AND dec.node_id IN (SELECT origin FROM seed)
                AND f.status = 'owner_deferred' AND f.node_id IS NOT NULL
          )
        SELECT a.origin FROM affected a
          JOIN fork_orch_plan_nodes n ON n.plan_id = ${planId} AND n.node_id = a.node_id
          GROUP BY a.origin
          HAVING sum(n.status = 'done') = 0`.pipe(
          Effect.map((rows) => new Set(rows.map((row) => row.origin)) as ReadonlySet<string>),
        );

  const listCompactedAliases = (planId: string): StoreResult<ReadonlyMap<string, string>> =>
    query(
      "Could not list compacted plan nodes.",
      sql<{
        readonly node_id: string;
        readonly compacted_into: string;
      }>`SELECT node_id, compacted_into
        FROM fork_orch_plan_nodes
        WHERE plan_id = ${planId} AND compacted_into IS NOT NULL`.pipe(
        Effect.map(
          (rows) =>
            new Map(rows.map((row) => [row.node_id, row.compacted_into])) as ReadonlyMap<
              string,
              string
            >,
        ),
      ),
    );

  const listCompactedProducers = (
    planId: string,
    interfaces: ReadonlyArray<string>,
  ): StoreResult<ReadonlyArray<PlanCompactedProducer>> =>
    interfaces.length === 0
      ? Effect.succeed([])
      : query(
          "Could not list compacted interface producers.",
          sql<{
            readonly node_id: string;
            readonly title: string;
            readonly produces_json: string;
            readonly notes: string | null;
          }>`SELECT n.node_id, n.title, n.produces_json, n.notes FROM fork_orch_plan_nodes n
            WHERE n.plan_id = ${planId}
              AND n.node_id IN (
                SELECT l.producer_node_id FROM fork_orch_plan_landed_interfaces l
                WHERE l.plan_id = ${planId}
                  AND l.interface_name IN (SELECT value FROM json_each(${encodeJson(interfaces)}))
              )
            ORDER BY n.sort_key, n.node_id`.pipe(
            Effect.map((rows) =>
              rows.map((row) => ({
                nodeId: row.node_id,
                title: row.title,
                produces: parseStringArray(row.produces_json),
                notes: row.notes,
              })),
            ),
          ),
        );

  const compactDone = (
    planId: string,
    input: PlanCompactInput = {},
  ): StoreResult<PlanCompactResult> =>
    guard(
      "Could not compact the plan.",
      sql.withTransaction(
        Effect.gen(function* () {
          const plan = yield* readPlan(planId);
          if (plan === null || plan.state !== "active") {
            return yield* makeError(`Plan "${planId}" is not active.`);
          }
          const milestoneRows = yield* sql<PlanNodeDb>`SELECT * FROM fork_orch_plan_nodes
            WHERE plan_id = ${planId} AND kind = 'milestone'`;
          const existingMilestone =
            milestoneRows[0] === undefined ? null : toNode(milestoneRows[0]);
          const requested = input.nodeIds === undefined ? null : [...new Set(input.nodeIds)];
          const requestedJson = requested === null ? null : encodeJson(requested);
          const doneRows = yield* sql<{
            readonly node_id: string;
            readonly title: string;
            readonly kind: PlanNodeKind;
          }>`SELECT n.node_id, n.title, n.kind FROM fork_orch_plan_nodes n
            WHERE n.plan_id = ${planId} AND n.compacted_into IS NULL
              AND n.status = 'done' AND n.kind <> 'milestone'
              AND (${requestedJson} IS NULL
                OR n.node_id IN (SELECT value FROM json_each(${requestedJson})))
            ORDER BY n.finished_at DESC, n.sort_key DESC, n.node_id DESC`;
          const decisionIds = doneRows
            .filter((row) => row.kind === "decision")
            .map((row) => row.node_id);
          const reopenableDecisions = yield* reopenableDecisionNodesSql(planId, decisionIds);
          const candidates = doneRows.filter((row) => !reopenableDecisions.has(row.node_id));
          const eligible = new Set(candidates.map((row) => row.node_id));
          const invalidIds = (requested ?? []).filter((id) => !eligible.has(id));
          if (invalidIds.length > 0 || candidates.length === 0) {
            return {
              milestone: existingMilestone,
              compactedIds: [],
              compactedCount: yield* readCompactedCountSql(planId),
              planRevision: plan.revision,
              ...(invalidIds.length > 0 ? { invalidIds: invalidIds.toSorted(compareUtf8) } : {}),
            } satisfies PlanCompactResult;
          }
          const at = input.at ?? (yield* now);
          let milestoneId = existingMilestone?.nodeId;
          if (milestoneId === undefined) {
            const taken = yield* sql<{ readonly node_id: string }>`SELECT node_id
              FROM fork_orch_plan_nodes
              WHERE plan_id = ${planId}
                AND (node_id = 'compacted' OR node_id GLOB 'compacted-[0-9]*')`;
            const takenIds = new Set(taken.map((row) => row.node_id));
            let freeId = "compacted";
            for (let suffix = 2; takenIds.has(freeId); suffix++) freeId = `compacted-${suffix}`;
            const [first] = yield* sql<{ readonly sort_key: number }>`SELECT
              coalesce(min(sort_key), 1) - 1 AS sort_key
              FROM fork_orch_plan_nodes WHERE plan_id = ${planId}`;
            yield* insertNodeSql(
              planId,
              { nodeId: freeId, title: COMPACTED_MILESTONE_TITLE, kind: "milestone" },
              first?.sort_key ?? 0,
              at,
            );
            yield* sql`UPDATE fork_orch_plan_nodes
              SET status = 'done', done_via = 'direct', finished_at = ${at},
                revision = revision + 1, updated_at = ${at}
              WHERE plan_id = ${planId} AND node_id = ${freeId}`;
            milestoneId = freeId;
          }
          const compacted = yield* sql<{ readonly node_id: string }>`UPDATE fork_orch_plan_nodes
            SET compacted_into = ${milestoneId}
            WHERE plan_id = ${planId} AND compacted_into IS NULL
              AND status = 'done' AND kind <> 'milestone'
              AND node_id IN (SELECT value FROM json_each(${encodeJson([...eligible])}))
            RETURNING node_id`;
          const compactedIdsJson = encodeJson(compacted.map((row) => row.node_id));
          yield* sql`INSERT OR IGNORE INTO fork_orch_plan_landed_interfaces
              (plan_id, interface_name, producer_node_id)
            SELECT n.plan_id, p.value, n.node_id
            FROM fork_orch_plan_nodes n, json_each(n.produces_json) p
            WHERE n.plan_id = ${planId}
              AND n.node_id IN (SELECT value FROM json_each(${compactedIdsJson}))`;
          const [counted] = yield* sql<{
            readonly revision: number;
            readonly compacted_count: number;
          }>`UPDATE fork_orch_plans
            SET compacted_count = compacted_count + ${compacted.length},
              revision = revision + 1, updated_at = ${at}
            WHERE plan_id = ${planId} AND state = 'active'
            RETURNING revision, compacted_count`;
          const compactedCount = counted?.compacted_count ?? 0;
          const latest = candidates
            .slice(0, 5)
            .map((row) => `${row.node_id} (${row.title})`)
            .join(", ");
          const more = candidates.length > 5 ? ", …" : "";
          const trimmedNote = input.note?.trim() ?? "";
          const notes = truncateCodeUnits(
            trimmedNote.length > 0
              ? trimmedNote
              : `${compactedCount} done nodes compacted; latest: ${latest}${more}`,
            PLAN_LIMITS.maxNodeNotesStored,
          ).value;
          const milestoneRow = yield* sql<PlanNodeDb>`UPDATE fork_orch_plan_nodes
            SET notes = ${notes}, revision = revision + 1, updated_at = ${at}
            WHERE plan_id = ${planId} AND node_id = ${milestoneId}
            RETURNING *`;
          return {
            milestone: milestoneRow[0] === undefined ? null : toNode(milestoneRow[0]),
            compactedIds: compacted.map((row) => row.node_id).toSorted(compareUtf8),
            compactedCount,
            planRevision: counted?.revision ?? plan.revision,
          } satisfies PlanCompactResult;
        }),
      ),
    );

  const landedProducersSql = (planId: string, interfaces: ReadonlyArray<string>) =>
    interfaces.length === 0
      ? Effect.succeed(new Map() as ReadonlyMap<string, ReadonlyArray<string>>)
      : sql<{
          readonly interface_name: string;
          readonly producer_node_id: string;
        }>`SELECT interface_name, producer_node_id FROM fork_orch_plan_landed_interfaces
          WHERE plan_id = ${planId}
            AND interface_name IN (SELECT value FROM json_each(${encodeJson(interfaces)}))
          ORDER BY interface_name, producer_node_id`.pipe(
          Effect.map((rows) => {
            const landed = new Map<string, Array<string>>();
            for (const row of rows) {
              const producers = landed.get(row.interface_name) ?? [];
              producers.push(row.producer_node_id);
              landed.set(row.interface_name, producers);
            }
            return new Map(
              [...landed.keys()]
                .toSorted(compareUtf8)
                .map((iface) => [iface, landed.get(iface)!.toSorted(compareUtf8)] as const),
            ) as ReadonlyMap<string, ReadonlyArray<string>>;
          }),
        );

  const listLandedProducers = (
    planId: string,
    interfaces: ReadonlyArray<string>,
  ): StoreResult<ReadonlyMap<string, ReadonlyArray<string>>> =>
    query(
      "Could not list landed interface producers.",
      landedProducersSql(planId, [...new Set(interfaces)]),
    );

  const recentLiveClosedFindingsSql = Effect.fn("PlanStore.recentLiveClosedFindings")(function* (
    planId: string,
    liveNodeIds: ReadonlyArray<string>,
    limit: number,
  ) {
    const planRows = yield* sql<PlanFindingDb>`SELECT * FROM fork_orch_plan_findings
      WHERE plan_id = ${planId} AND node_id IS NULL AND status NOT IN ('open', 'assigned')
      ORDER BY CAST(substr(finding_id, 2) AS INTEGER) DESC
      LIMIT ${limit}`;
    const combined: Array<PlanFindingDb> = [...planRows];
    for (const nodeId of liveNodeIds) {
      const nodeRows = yield* sql<PlanFindingDb>`SELECT * FROM fork_orch_plan_findings
        WHERE plan_id = ${planId} AND node_id = ${nodeId} AND status NOT IN ('open', 'assigned')
        ORDER BY CAST(substr(finding_id, 2) AS INTEGER) DESC
        LIMIT ${limit}`;
      for (const row of nodeRows) combined.push(row);
    }
    return combined
      .toSorted((a, b) => numericSuffix(b.finding_id) - numericSuffix(a.finding_id))
      .slice(0, limit);
  });

  const loadSnapshotSql = Effect.fn("PlanStore.loadSnapshot")(function* (planRow: PlanDb) {
    const plan = toPlan(planRow);
    const planId = plan.planId;
    const [nodeRows, edgeRows, openFindingRows, decisionRows, stampRows, endedRows] =
      yield* Effect.all([
        sql<PlanNodeDb>`SELECT * FROM fork_orch_plan_nodes
          WHERE plan_id = ${planId} AND compacted_into IS NULL
          ORDER BY sort_key, node_id`,
        sql<PlanEdgeDb>`SELECT DISTINCT e.plan_id, e.node_id,
            COALESCE(dep.compacted_into, e.depends_on) AS depends_on
          FROM fork_orch_plan_nodes child
          CROSS JOIN fork_orch_plan_edges e
            ON e.plan_id = child.plan_id AND e.node_id = child.node_id
          JOIN fork_orch_plan_nodes dep ON dep.plan_id = e.plan_id AND dep.node_id = e.depends_on
          WHERE child.plan_id = ${planId} AND child.compacted_into IS NULL
            AND e.node_id <> COALESCE(dep.compacted_into, e.depends_on)
          ORDER BY e.node_id, depends_on`,
        sql<PlanFindingDb>`SELECT * FROM fork_orch_plan_findings
          WHERE plan_id = ${planId} AND status IN ('open', 'assigned')
          ORDER BY CAST(substr(finding_id, 2) AS INTEGER)`,
        sql<PlanDecisionDb>`SELECT d.* FROM fork_orch_plan_decisions d
          JOIN fork_orch_plan_nodes n ON n.plan_id = d.plan_id AND n.node_id = d.node_id
          WHERE d.plan_id = ${planId} AND n.compacted_into IS NULL`,
        sql<PlanStampDb>`SELECT s.* FROM fork_orch_plan_stamps s
          JOIN fork_orch_plan_nodes n
            ON n.plan_id = s.plan_id AND n.node_id = s.node_id AND n.stamp_id = s.stamp_id
          WHERE s.plan_id = ${planId} AND n.compacted_into IS NULL`,
        sql<{ readonly node_id: string }>`SELECT n.node_id FROM fork_orch_members m
          JOIN fork_orch_plan_nodes n ON n.thread_id = m.thread_id
          WHERE n.plan_id = ${planId} AND n.compacted_into IS NULL
            AND m.ended_at IS NOT NULL AND m.ended_at >= n.claimed_at`,
      ]);
    const remaining = Math.max(0, PLAN_LIMITS.maxFindings - openFindingRows.length);
    const closedFindingRows =
      remaining === 0
        ? []
        : yield* recentLiveClosedFindingsSql(
            planId,
            nodeRows.map((row) => row.node_id),
            remaining,
          );
    const nodes = nodeRows.map(toNode);
    const referenced = new Set<string>();
    for (const node of nodes) {
      for (const iface of node.produces) referenced.add(iface);
      for (const iface of node.consumes) referenced.add(iface);
    }
    const landedProducers =
      planRow.compacted_count === 0
        ? (new Map() as ReadonlyMap<string, ReadonlyArray<string>>)
        : yield* landedProducersSql(planId, [...referenced]);
    return {
      plan,
      nodes,
      edges: edgeRows.map(toEdge),
      findings: [...openFindingRows, ...closedFindingRows].map(toFinding),
      decisions: decisionRows.map(toDecision),
      stamps: stampRows.map(toStamp),
      endedNodeIds: new Set(endedRows.map((row) => row.node_id)),
      compactedCount: planRow.compacted_count,
      landedInterfaces: [...landedProducers.keys()],
      landedProducers,
    } satisfies PlanSnapshot;
  });

  const getSnapshot = (planId: string): StoreResult<PlanSnapshot | null> =>
    query(
      "Could not read the plan snapshot.",
      sql.withTransaction(
        Effect.gen(function* () {
          const rows = yield* sql<PlanDb>`SELECT * FROM fork_orch_plans WHERE plan_id = ${planId}`;
          return rows[0] === undefined ? null : yield* loadSnapshotSql(rows[0]);
        }),
      ),
    );

  const getActiveSnapshot = (rootThreadId: string): StoreResult<PlanSnapshot | null> =>
    query(
      "Could not read the active plan snapshot.",
      sql.withTransaction(
        Effect.gen(function* () {
          const rows = yield* sql<PlanDb>`SELECT * FROM fork_orch_plans
            WHERE root_thread_id = ${rootThreadId} AND state = 'active'`;
          return rows[0] === undefined ? null : yield* loadSnapshotSql(rows[0]);
        }),
      ),
    );

  const getPlanView = (rootThreadId: string): StoreResult<PlanView> =>
    getActiveSnapshot(rootThreadId).pipe(Effect.map(buildPlanView));

  return {
    get,
    getActive,
    hasActivePlan,
    getPlanRoot,
    init,
    archive,
    replace,
    updatePolicy,
    transitionReview,
    bumpPlan,
    getNode,
    listNodes,
    listRunningNodes,
    listRunningBoundThreads,
    findRunningNodeByThread,
    addNode,
    updateNode,
    removeNode,
    applyShape,
    transitionNodeToPending,
    transitionNodeStatus,
    claimNode,
    bumpNodeDispatchEpoch,
    bindNodeExecution,
    pinNodeBase,
    listEdges,
    addEdge,
    removeEdge,
    replaceNodeDependencies,
    getFinding,
    listFindings,
    addFinding,
    updateFinding,
    getDecision,
    getDecisionByNode,
    listDecisions,
    addDecision,
    resolveDecision,
    reopenDecision,
    listPendingDecisionHolds,
    appendStamp,
    getStamp,
    listStamps,
    countStamps,
    attachStampToNode,
    listAttempts,
    listOverlappingAttempts,
    closeAttempts,
    abandonDecisionOutbox,
    setTitle,
    listCompactedAliases,
    listCompactedProducers,
    listLandedProducers,
    compactDone,
    getSnapshot,
    getActiveSnapshot,
    getPlanView,
  };
};

export type PlanQueries = ReturnType<typeof makePlanQueries>;
