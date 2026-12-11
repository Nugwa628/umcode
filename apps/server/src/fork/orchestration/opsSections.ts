import { ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { resolveIdentity } from "../achat/identities.ts";
import { listenerStatusOf } from "../achat/listener.ts";
import { publicNotifyError } from "../fronts/notify.ts";
import { WorkflowsJobStore, type WorkflowsStoreError } from "../workflows/store.ts";
import { num } from "./bloat.ts";
import { computeHolds } from "./holds.ts";
import { cachedMembership } from "./membershipCache.ts";
import { viewOf } from "./questions.ts";
import { cooldownView } from "./roles/cooldowns.ts";
import { loadRoles, roleViewOf } from "./roles/store.ts";
import {
  type AChatBindingRow,
  type ModeRow,
  OrchStore,
  type OrchStoreError,
  type PromotionRow,
} from "./store.ts";
import { isOpenTodo, type FlagRow, type TodoRow } from "./todoStore.ts";
import { recheckSet, todoView } from "./todos.ts";
import { buildTree } from "./tree.ts";
import {
  type AChatBindingInfo,
  type CooldownView,
  type FlagView,
  MODES_MEMBER_LIMIT,
  type ModesResponse,
  type ModeView,
  type OpsSection,
  type OpsSections,
  ORCH_API_VERSION,
  type TreeNode,
  type PromotionView,
  QUESTION_OPEN_PER_ROOT,
  type Summary,
  type TodoItem,
  type UndeliveredUnpark,
} from "./wire.ts";

type Since = { readonly sinceAt?: number; readonly sinceMs?: number };

/** Adds the relative `sinceMs` beside the absolute `sinceAt` the stream carries. */
const sinceMsOf = <T extends Since>(value: T, nowMs: number): T =>
  value.sinceAt === undefined || value.sinceMs !== undefined
    ? value
    : { ...value, sinceMs: Math.max(0, nowMs - value.sinceAt) };

/** Older desktop clients still read the relative `sinceMs`; the stream carries only `sinceAt`. */
export const withLegacySinceMs = (sections: OpsSections, nowMs: number): OpsSections => ({
  ...sections,
  ...(sections.tree === undefined
    ? {}
    : {
        tree: sections.tree.map((node) => ({
          ...node,
          flags: node.flags.map((flag) => sinceMsOf(flag, nowMs)),
        })),
      }),
  ...(sections.flags === undefined
    ? {}
    : {
        flags: sections.flags.map((flag) => ({ ...flag, detail: sinceMsOf(flag.detail, nowMs) })),
      }),
});

/** Tree flags as models read them: relative `sinceMs` only, no absolute `sinceAt`. */
export const withRelativeSinceMs = <T extends Pick<TreeNode, "flags">>(
  node: T,
  nowMs: number,
): T => ({
  ...node,
  flags: node.flags.map((flag) => {
    const { sinceAt: _sinceAt, ...rest } = sinceMsOf(flag, nowMs);
    return rest;
  }),
});

export const OPS_TODO_LIMIT = 500;
export const OPS_TODO_ROOT_LIMIT = 1_500;
const OPS_CLOSED_WINDOW_MS = 7 * 24 * 60 * 60_000;

export const OPS_SECTIONS: ReadonlyArray<OpsSection> = [
  "mode",
  "summary",
  "tree",
  "roles",
  "burn",
  "todos",
  "holds",
  "flags",
  "achat",
  "plan",
  "questions",
];

export const toModeView = (mode: ModeRow): ModeView => ({
  threadId: ThreadId.make(mode.threadId),
  enabled: mode.enabled,
  maxDepth: mode.maxDepth,
  maxActive: mode.maxActive,
  scriptsForLeads: mode.scriptsForLeads,
  unassignedCanDelegate: mode.unassignedCanDelegate,
  requireReviewedPlan: mode.requireReviewedPlan,
  quietAfterMs: mode.quietAfterMs,
  source: mode.source,
  revision: mode.revision,
});

export const toPromotionView = (row: PromotionRow): PromotionView => ({
  state: row.state,
  updatedAt: row.updatedAt,
});

export const bindingInfoOf = (binding: AChatBindingRow, api: string | null): AChatBindingInfo => {
  const status = listenerStatusOf(binding);
  return {
    identity: binding.identity,
    api,
    listenerEnabled: binding.listenerEnabled,
    listenerState: status.state,
    blockedDetail: status.blockedDetail,
    storageHosts: [...binding.storageHosts],
    revision: binding.revision,
    boundAt: binding.boundAt,
  };
};

export const readAChatInfo = Effect.fn("orchestration.http.achatInfo")(function* (
  rootThreadId: string,
) {
  const store = yield* OrchStore;
  const binding = yield* store.getAChatBinding(rootThreadId);
  if (binding === null) return null;
  const resolved = yield* Effect.promise(() => resolveIdentity(binding.identity).catch(() => null));
  return bindingInfoOf(binding, resolved?.api ?? null);
});

const flagViewOf = (flag: FlagRow): FlagView => {
  const since = flag.kind === "quiet" ? Number(flag.episode) : Date.parse(flag.raisedAt);
  const tokens = num(flag.detail.tokens);
  const items = num(flag.detail.items);
  return {
    threadId: ThreadId.make(flag.threadId),
    kind: flag.kind,
    episode: flag.episode,
    detail: {
      ...(Number.isFinite(since) ? { sinceAt: since } : {}),
      ...(flag.detail.bgUnknown === true ? { bgUnknown: true as const } : {}),
      ...(flag.detail.count === undefined ? {} : { count: flag.detail.count }),
      ...(flag.detail.todoId === undefined ? {} : { todoId: flag.detail.todoId }),
      ...(flag.detail.message === undefined ? {} : { message: flag.detail.message }),
      ...(tokens === undefined ? {} : { tokens }),
      ...(items === undefined ? {} : { items }),
    },
    raisedAt: flag.raisedAt,
  };
};

// Root-wide ceiling matches the legacy 1,500-row cap: open todos across lists first (root then members), then recent closed.
export const todosAndFlags = Effect.fn("orchestration.http.todosAndFlags")(function* (
  rootThreadId: string,
  perListLimit: number = OPS_TODO_LIMIT,
  rootLimit: number = OPS_TODO_ROOT_LIMIT,
) {
  const store = yield* OrchStore;
  const members = yield* store.membersOfRoot(rootThreadId);
  const listIds = [...new Set([rootThreadId, ...members.map((row) => row.threadId)])];
  const now = yield* DateTime.now;
  const closedSince = DateTime.formatIso(
    DateTime.subtract(now, { milliseconds: OPS_CLOSED_WINDOW_MS }),
  );
  const flags = yield* store.todos.openFlags(listIds);
  const recheck = recheckSet(flags);
  const perThread = new Map<string, Array<TodoRow>>();
  let remaining: ReadonlyArray<string> = listIds;
  while (remaining.length > 0) {
    const cap = remaining.length * perListLimit;
    const batch = yield* store.todos.listForThreads(remaining, closedSince, cap);
    for (const id of remaining) perThread.set(id, []);
    for (const row of batch) {
      const bucket = perThread.get(row.threadId);
      if (bucket !== undefined && bucket.length < perListLimit) bucket.push(row);
    }
    if (batch.length < cap) break;
    const nextRemaining = remaining.filter((id) => (perThread.get(id)?.length ?? 0) < perListLimit);
    if (nextRemaining.length >= remaining.length) break;
    remaining = nextRemaining;
  }
  const todos: Array<TodoItem> = [];
  for (const id of listIds) {
    for (const row of perThread.get(id) ?? []) {
      if (todos.length >= rootLimit) break;
      if (isOpenTodo(row)) todos.push(todoView(row, recheck));
    }
    if (todos.length >= rootLimit) break;
  }
  if (todos.length < rootLimit) {
    for (const id of listIds) {
      for (const row of perThread.get(id) ?? []) {
        if (todos.length >= rootLimit) break;
        if (!isOpenTodo(row)) todos.push(todoView(row, recheck));
      }
      if (todos.length >= rootLimit) break;
    }
  }
  const undelivered: Array<UndeliveredUnpark> = [];
  for (const row of yield* store.todos.pendingUnparksForThreads(listIds)) {
    if (row.subjectId === null || row.title === null || row.fromRevision === null) continue;
    undelivered.push({
      threadId: ThreadId.make(row.threadId),
      todoId: row.subjectId,
      title: row.title,
      fromRevision: row.fromRevision,
      attempts: row.attempts,
      error: publicNotifyError(row.lastError),
    });
  }
  return {
    todos,
    undelivered,
    flags: flags.map(flagViewOf),
  };
});

export const summaryOf = Effect.fn("orchestration.http.summary")(function* (
  rootThreadId: string,
  holdsTotal?: number | null,
) {
  const store = yield* OrchStore;
  const jobs = yield* Effect.serviceOption(WorkflowsJobStore);
  const active = yield* store.activeCount(rootThreadId);
  let activeScripts = 0;
  if (Option.isSome(jobs)) {
    const open = yield* jobs.value.openJobs();
    for (const job of open) {
      if (cachedMembership(job.callerThreadId)?.rootThreadId === rootThreadId) activeScripts += 1;
    }
  }
  const holds =
    holdsTotal !== undefined
      ? (holdsTotal ?? undefined)
      : yield* computeHolds(rootThreadId).pipe(
          Effect.map((view) => view.total),
          Effect.orElseSucceed(() => undefined),
        );
  const binding = yield* store.getAChatBinding(rootThreadId);
  const listener = binding === null ? undefined : listenerStatusOf(binding).state;
  return {
    active,
    activeScripts,
    ...(holds === undefined ? {} : { holds }),
    ...(listener === undefined ? {} : { listener }),
  } satisfies Summary;
});

export type ModesBody = ModesResponse & { readonly cooldowns: ReadonlyArray<CooldownView> };

export const modesOf = Effect.fn("orchestration.http.modes")(function* (
  summaryFor?: (
    rootThreadId: string,
  ) => Effect.Effect<
    Summary,
    OrchStoreError | WorkflowsStoreError,
    OrchStore | ThreadManagementService.ThreadManagementService
  >,
) {
  const store = yield* OrchStore;
  const roots = (yield* store.listModes()).filter(
    (mode) => mode.enabled && mode.deletedAt === null,
  );
  const rows = (yield* Effect.forEach(roots, (root) =>
    store.membersOfRoot(root.threadId, { limit: MODES_MEMBER_LIMIT + 1 }),
  )).flat();
  rows.sort((a, b) => (a.createdAt < b.createdAt ? 1 : a.createdAt > b.createdAt ? -1 : 0));
  const members = rows.slice(0, MODES_MEMBER_LIMIT);
  const summaries = yield* Effect.forEach(
    roots,
    (root) => (summaryFor === undefined ? summaryOf(root.threadId) : summaryFor(root.threadId)),
    { concurrency: 4 },
  );
  const roles = yield* loadRoles();
  const now = DateTime.formatIso(yield* DateTime.now);
  const cooldowns = yield* store.listCooldowns(now);
  return {
    version: ORCH_API_VERSION,
    roots: roots.map((root, index) => ({
      threadId: ThreadId.make(root.threadId),
      maxDepth: root.maxDepth,
      maxActive: root.maxActive,
      revision: root.revision,
      summary: summaries[index]!,
    })),
    members: members.map((row) => ({
      threadId: ThreadId.make(row.threadId),
      rootThreadId: ThreadId.make(row.rootThreadId),
      roleSlug: row.roleSlug,
    })),
    roles: roles.map(roleViewOf),
    cooldowns: cooldowns.map(cooldownView),
    truncated: rows.length > MODES_MEMBER_LIMIT,
  } satisfies ModesBody;
});

export const readTreeSection = (rootThreadId: string) =>
  buildTree({
    rootThreadId,
    scopeThreadId: rootThreadId,
    focus: "all",
    progress: true,
  });

export const readPlanSection = Effect.fnUntraced(function* (rootThreadId: string) {
  const store = yield* OrchStore;
  return yield* store.plans.getPlanView(rootThreadId);
});

export const readQuestionsSection = Effect.fnUntraced(function* (rootThreadId: string) {
  const store = yield* OrchStore;
  const rows = yield* store.questions.openForRoot(rootThreadId, QUESTION_OPEN_PER_ROOT);
  return rows.map(viewOf);
});
