import * as NodeSqlite from "node:sqlite";

export type MembershipKind = "root" | "subagent" | "script_worker";

export interface Membership {
  readonly rootThreadId: string;
  readonly depth: number;
  readonly kind: MembershipKind;
  readonly parentThreadId: string | null;
  readonly roleSlug: string | null;
}

export interface RootMode {
  readonly enabledAt: string;
  readonly maxDepth: number;
  readonly maxActive: number;
  readonly scriptsForLeads: boolean;
  readonly unassignedCanDelegate: boolean;
  readonly quietAfterMs: number;
}

export interface WorkerOrigin {
  readonly callerThreadId: string;
  readonly scriptRunId: string;
  readonly callName: string;
  readonly attempt: number;
}

export interface FallbackUpsert {
  readonly threadId: string;
  readonly rootThreadId: string;
  readonly parentThreadId: string;
  readonly depth: number;
  readonly kind: "subagent" | "script_worker";
  readonly taskId: string | null;
  readonly childRunId: string | null;
  readonly origin: WorkerOrigin | null;
}

const NEGATIVE_CACHE_LIMIT = 10_000;
export const MAX_WALK_HOPS = 64;

export interface BoundRoot {
  readonly identity: string;
  readonly revision: number;
}

const members = new Map<string, Membership>();
const roots = new Map<string, RootMode>();
const boundRoots = new Map<string, BoundRoot>();
const negative = new Map<string, true>();
const admittedWorkers = new Map<string, WorkerOrigin>();
const workerRows = new Map<string, WorkerOrigin>();
const pendingUpserts: Array<FallbackUpsert> = [];
const handles: {
  projection: NodeSqlite.DatabaseSync | undefined;
  workflows: NodeSqlite.DatabaseSync | undefined;
} = { projection: undefined, workflows: undefined };
const warnings: Array<string> = [];
let lastWarnAt = -Infinity;

export const membershipOf = (threadId: string): Membership | undefined => {
  const known = members.get(threadId);
  if (known !== undefined) return known;
  if (negative.has(threadId)) return undefined;
  const found = fallbackMembership(threadId);
  if (found === undefined) rememberNegative(threadId);
  return found;
};

let environmentId: string | undefined;

export const setEnvironmentId = (id: string | undefined): void => {
  environmentId = id;
};

export const environmentIdOf = (): string | undefined => environmentId;

export const rootModeOf = (rootThreadId: string): RootMode | undefined => roots.get(rootThreadId);

export const activeBindingOf = (rootThreadId: string): BoundRoot | undefined =>
  boundRoots.get(rootThreadId);

export const setBoundRoot = (rootThreadId: string, binding: BoundRoot): void => {
  boundRoots.set(rootThreadId, binding);
};

export const deleteBoundRoot = (rootThreadId: string): void => {
  boundRoots.delete(rootThreadId);
};

export const replaceBoundRoots = (next: ReadonlyArray<readonly [string, BoundRoot]>): void => {
  boundRoots.clear();
  for (const [rootThreadId, binding] of next) boundRoots.set(rootThreadId, binding);
};

export const replaceCache = (
  nextRoots: ReadonlyArray<readonly [string, RootMode]>,
  nextMembers: ReadonlyArray<readonly [string, Membership]>,
  nextWorkers: ReadonlyArray<readonly [string, WorkerOrigin]> = [],
): void => {
  roots.clear();
  members.clear();
  workerRows.clear();
  for (const [id, mode] of nextRoots) {
    roots.set(id, mode);
    members.set(id, {
      rootThreadId: id,
      depth: 0,
      kind: "root",
      parentThreadId: null,
      roleSlug: null,
    });
  }
  for (const [id, membership] of nextMembers) members.set(id, withPendingRole(id, membership));
  for (const [runId, origin] of nextWorkers) workerRows.set(runId, origin);
  negative.clear();
};

/** Roles of local delegations launching now, by the child thread id its command derives. */
const pendingRoles = new Map<string, string>();
/** Roles of children whose delegation is stored, for a first lookup before the member row exists. */
let reservedRoles: ReadonlyMap<string, string> = new Map();

export const replaceReservedRoles = (next: ReadonlyMap<string, string>): void => {
  reservedRoles = next;
};

export const clearReservedRole = (threadId: string): void => {
  if (!reservedRoles.has(threadId)) return;
  const next = new Map(reservedRoles);
  next.delete(threadId);
  reservedRoles = next;
};

/** Lets the child's first lookup see its role before the follower or the delegate binds it. */
export const bindPendingRole = (threadId: string, roleSlug: string | null): void => {
  if (roleSlug === null) return;
  pendingRoles.set(threadId, roleSlug);
  reservedRoles = new Map(reservedRoles).set(threadId, roleSlug);
  const known = members.get(threadId);
  if (known !== undefined && known.kind !== "root") {
    members.set(threadId, { ...known, roleSlug });
  }
};

export const clearPendingRole = (threadId: string): void => {
  pendingRoles.delete(threadId);
};

const withPendingRole = (threadId: string, membership: Membership): Membership => {
  if (membership.kind !== "subagent" || membership.roleSlug !== null) return membership;
  const role = pendingRoles.get(threadId) ?? reservedRoles.get(threadId);
  return role === undefined ? membership : { ...membership, roleSlug: role };
};

export const putMember = (threadId: string, membership: Membership): void => {
  members.set(threadId, withPendingRole(threadId, membership));
  negative.delete(threadId);
};

export const setMemberRole = (threadId: string, roleSlug: string | null): void => {
  const known = members.get(threadId);
  if (known === undefined || known.kind === "root") return;
  members.set(threadId, withPendingRole(threadId, { ...known, roleSlug }));
};

export const putRoot = (rootThreadId: string, mode: RootMode): void => {
  roots.set(rootThreadId, mode);
  members.set(rootThreadId, {
    rootThreadId,
    depth: 0,
    kind: "root",
    parentThreadId: null,
    roleSlug: null,
  });
  negative.clear();
};

export const evictThread = (threadId: string): void => {
  members.delete(threadId);
  roots.delete(threadId);
};

export const evictTree = (rootThreadId: string): ReadonlyArray<string> => {
  const evicted: Array<string> = [];
  for (const [id, value] of members) {
    if (value.rootThreadId === rootThreadId || id === rootThreadId) {
      members.delete(id);
      evicted.push(id);
    }
  }
  roots.delete(rootThreadId);
  boundRoots.delete(rootThreadId);
  return evicted;
};

export const registerAdmittedWorker = (childRunId: string, origin: WorkerOrigin): void => {
  admittedWorkers.set(childRunId, origin);
};

export const registerWorkerRow = (childRunId: string, origin: WorkerOrigin): void => {
  workerRows.set(childRunId, origin);
};

export const admittedWorkerOf = (childRunId: string): WorkerOrigin | undefined =>
  admittedWorkers.get(childRunId) ?? workerRows.get(childRunId);

export const cachedMembership = (threadId: string): Membership | undefined => members.get(threadId);

export const drainFallbackUpserts = (): ReadonlyArray<FallbackUpsert> =>
  pendingUpserts.splice(0, pendingUpserts.length);

const rememberNegative = (threadId: string): void => {
  negative.set(threadId, true);
  if (negative.size > NEGATIVE_CACHE_LIMIT) {
    const oldest = negative.keys().next().value;
    if (oldest !== undefined) negative.delete(oldest);
  }
};

export const negativeSize = (): number => negative.size;

export const openFallback = (paths: {
  readonly projectionPath: string;
  readonly workflowsPath: string | undefined;
}): (() => void) => {
  const open = (path: string) => {
    const db = new NodeSqlite.DatabaseSync(path, { readOnly: true });
    db.exec("PRAGMA busy_timeout = 50");
    return db;
  };
  try {
    handles.projection = open(paths.projectionPath);
  } catch (cause) {
    warnOnce("The orchestration membership fallback could not open the projection.", cause);
  }
  if (paths.workflowsPath !== undefined) {
    try {
      handles.workflows = open(paths.workflowsPath);
    } catch {
      handles.workflows = undefined;
    }
  }
  return () => {
    for (const db of [handles.projection, handles.workflows]) {
      try {
        db?.close();
      } catch {
        // already closed
      }
    }
    handles.projection = undefined;
    handles.workflows = undefined;
  };
};

const warnOnce = (message: string, cause: unknown): void => {
  const at = performance.now();
  if (at - lastWarnAt < 60_000) return;
  lastWarnAt = at;
  warnings.push(`${message} ${cause instanceof Error ? cause.message : String(cause)}`);
};

export const drainWarnings = (): ReadonlyArray<string> => warnings.splice(0, warnings.length);

export interface ThreadFacts {
  readonly deleted: boolean;
  readonly parent: string | null;
  readonly relationship: string | null;
  readonly sideChat: boolean;
  readonly workflowStep: boolean;
  readonly runId: string | null;
  readonly nodeId: string | null;
  readonly rootThreadId: string | null;
}

interface FactsRow {
  readonly deleted_at: string | null;
  readonly parent: string | null;
  readonly rel: string | null;
  readonly side: number | null;
  readonly wf: number | null;
  readonly run_id: string | null;
  readonly node_id: string | null;
  readonly root: string | null;
}

export const isTopLevel = (facts: ThreadFacts): boolean =>
  facts.relationship !== "subagent" && !facts.sideChat && !facts.workflowStep;

export const readThreadFacts = (threadId: string): ThreadFacts | undefined => {
  const db = handles.projection;
  if (db === undefined) return undefined;
  const row = db
    .prepare(
      `SELECT deleted_at,
        json_extract(payload_json, '$.lineage.parentThreadId') AS parent,
        json_extract(payload_json, '$.lineage.relationshipToParent') AS rel,
        json_extract(payload_json, '$.lineage.sideChat') AS side,
        json_extract(payload_json, '$.lineage.workflowStep') AS wf,
        json_extract(payload_json, '$.workflowRun.runId') AS run_id,
        json_extract(payload_json, '$.forkedFrom.nodeId') AS node_id,
        json_extract(payload_json, '$.lineage.rootThreadId') AS root
      FROM orchestration_v2_projection_threads WHERE thread_id = ?`,
    )
    .get(threadId) as FactsRow | undefined;
  if (row === undefined) return undefined;
  return {
    deleted: row.deleted_at !== null,
    parent: row.parent,
    relationship: row.rel,
    sideChat: row.side === 1,
    workflowStep: row.wf === 1,
    runId: row.run_id,
    nodeId: row.node_id,
    rootThreadId: row.root,
  };
};

export const readRunThreadMap = (): ReadonlyMap<string, string> => {
  const found = new Map<string, string>();
  const db = handles.projection;
  if (db === undefined) return found;
  const rows = db
    .prepare(
      `SELECT thread_id, json_extract(payload_json, '$.workflowRun.runId') AS run_id
       FROM orchestration_v2_projection_threads
       WHERE json_extract(payload_json, '$.workflowRun.runId') IS NOT NULL AND deleted_at IS NULL`,
    )
    .all() as Array<{ thread_id: string; run_id: string }>;
  for (const row of rows) found.set(row.run_id, row.thread_id);
  return found;
};

export const readLatestSequence = (): number | undefined => {
  const db = handles.projection;
  if (db === undefined) return undefined;
  const row = db.prepare("SELECT MAX(sequence) AS latest FROM orchestration_v2_events").get() as
    | { latest: number | null }
    | undefined;
  return row?.latest ?? 0;
};

export const readWorkerOrigin = (childRunId: string): WorkerOrigin | undefined => {
  const admitted = admittedWorkers.get(childRunId) ?? workerRows.get(childRunId);
  if (admitted !== undefined) return admitted;
  const db = handles.workflows;
  if (db === undefined) return undefined;
  try {
    const attempt = db
      .prepare(
        `SELECT j.caller_thread_id AS caller, a.run_id AS run_id, a.call_name AS call_name, a.attempt_index AS attempt
         FROM fork_wf_attempts a JOIN fork_wf_jobs j ON j.run_id = a.run_id
         WHERE a.child_run_id = ? LIMIT 1`,
      )
      .get(childRunId) as
      | { caller: string; run_id: string; call_name: string; attempt: number }
      | undefined;
    if (attempt !== undefined) {
      return {
        callerThreadId: attempt.caller,
        scriptRunId: attempt.run_id,
        callName: attempt.call_name,
        attempt: attempt.attempt,
      };
    }
  } catch {
    // The attempts table appears with workflows.sqlite v5; fall through to call events.
  }
  try {
    const event = db
      .prepare(
        `SELECT j.caller_thread_id AS caller, e.run_id AS run_id, e.call_name AS call_name
         FROM fork_wf_events e JOIN fork_wf_jobs j ON j.run_id = e.run_id
         WHERE e.kind = 'call' AND e.child_run_id = ? LIMIT 1`,
      )
      .get(childRunId) as { caller: string; run_id: string; call_name: string } | undefined;
    return event === undefined
      ? undefined
      : {
          callerThreadId: event.caller,
          scriptRunId: event.run_id,
          callName: event.call_name,
          attempt: 0,
        };
  } catch (cause) {
    warnOnce("The orchestration membership fallback could not read workflows.sqlite.", cause);
    return undefined;
  }
};

interface ChainNode {
  readonly id: string;
  readonly parent: string;
  readonly kind: "subagent" | "script_worker";
  readonly taskId: string | null;
  readonly childRunId: string | null;
  readonly origin: WorkerOrigin | null;
}

/** Walks `subagent` and workflow-step edges to a live enabled root, at most 64 hops, stopping on a cycle. */
export const walkToRoot = (
  start: string,
  facts: (id: string) => ThreadFacts | undefined,
  worker: (runId: string) => WorkerOrigin | undefined,
): { readonly chain: ReadonlyArray<ChainNode>; readonly base: Membership } | undefined => {
  const chain: Array<ChainNode> = [];
  const visited = new Set<string>();
  let current = start;
  for (let hops = 0; hops <= MAX_WALK_HOPS; hops++) {
    if (visited.has(current)) return undefined;
    visited.add(current);
    const known = members.get(current);
    if (known !== undefined && chain.length > 0) {
      const rootId = known.kind === "root" ? current : known.rootThreadId;
      if (!roots.has(rootId)) return undefined;
      const live = facts(rootId);
      return live === undefined || live.deleted ? undefined : { chain, base: known };
    }
    const found = facts(current);
    if (found === undefined || found.deleted) return undefined;
    if (roots.has(current) && isTopLevel(found)) {
      if (chain.length === 0) return undefined;
      return {
        chain,
        base: {
          rootThreadId: current,
          depth: 0,
          kind: "root",
          parentThreadId: null,
          roleSlug: null,
        },
      };
    }
    if (found.workflowStep && found.runId !== null) {
      const origin = worker(found.runId);
      if (origin === undefined) return undefined;
      chain.push({
        id: current,
        parent: origin.callerThreadId,
        kind: "script_worker",
        taskId: null,
        childRunId: found.runId,
        origin,
      });
      current = origin.callerThreadId;
      continue;
    }
    if (found.relationship === "subagent" && found.parent !== null) {
      chain.push({
        id: current,
        parent: found.parent,
        kind: "subagent",
        taskId: found.nodeId,
        childRunId: null,
        origin: null,
      });
      current = found.parent;
      continue;
    }
    return undefined;
  }
  return undefined;
};

export const adoptChain = (
  chain: ReadonlyArray<ChainNode>,
  base: Membership,
): ReadonlyArray<FallbackUpsert> => {
  const upserts: Array<FallbackUpsert> = [];
  let depth = base.depth;
  for (let index = chain.length - 1; index >= 0; index--) {
    const node = chain[index]!;
    depth += 1;
    putMember(node.id, {
      rootThreadId: base.rootThreadId,
      depth,
      kind: node.kind,
      parentThreadId: node.parent,
      roleSlug: members.get(node.id)?.roleSlug ?? null,
    });
    upserts.push({
      threadId: node.id,
      rootThreadId: base.rootThreadId,
      parentThreadId: node.parent,
      depth,
      kind: node.kind,
      taskId: node.taskId,
      childRunId: node.childRunId,
      origin: node.origin,
    });
  }
  return upserts;
};

const fallbackMembership = (threadId: string): Membership | undefined => {
  try {
    const walked = walkToRoot(threadId, readThreadFacts, readWorkerOrigin);
    if (walked === undefined) return undefined;
    const upserts = adoptChain(walked.chain, walked.base);
    pendingUpserts.push(...upserts);
    return members.get(threadId);
  } catch (cause) {
    warnOnce("The orchestration membership fallback failed.", cause);
    return undefined;
  }
};

export interface StopReceiptInfo {
  readonly aggregateKind: string;
  readonly threadId: string;
  readonly commandType: string;
  readonly status: string;
  readonly acceptedAt?: string | null | undefined;
}

/** Reads an orchestration command receipt from statev2.sqlite for Stop validation. */
export const readStopReceipt = (commandId: string): StopReceiptInfo | null => {
  const db = handles.projection;
  if (db === undefined) return null;
  try {
    const row = db
      .prepare(
        `SELECT aggregate_kind, aggregate_id, command_type, status, accepted_at FROM orchestration_command_receipts
         WHERE command_id = ? LIMIT 1`,
      )
      .get(commandId) as
      | {
          readonly aggregate_kind: string;
          readonly aggregate_id: string;
          readonly command_type: string;
          readonly status: string;
          readonly accepted_at: string | null;
        }
      | undefined;
    return row === undefined
      ? null
      : {
          aggregateKind: row.aggregate_kind,
          threadId: row.aggregate_id,
          commandType: row.command_type,
          status: row.status,
          acceptedAt: row.accepted_at,
        };
  } catch (cause) {
    if (cause instanceof Error && cause.message.includes("no such table")) return null;
    throw cause;
  }
};

export const resetForTests = (): void => {
  members.clear();
  roots.clear();
  boundRoots.clear();
  negative.clear();
  admittedWorkers.clear();
  workerRows.clear();
  pendingRoles.clear();
  reservedRoles = new Map();
  pendingUpserts.length = 0;
};
