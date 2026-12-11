import { ThreadId } from "@t3tools/contracts";
import {
  type ForkOrchBound,
  type ForkOrchDelta,
  type ForkOrchFlagKey,
  type ForkOrchFlagsPatch,
  type ForkOrchHoldsPatch,
  type ForkOrchModes,
  type ForkOrchModesSnapshot,
  type ForkOrchPlanPatch,
  type ForkOrchSnapshot,
  ForkOrchStreamError,
  type ForkOrchStreamItem,
  type ForkOrchSubscribeInput,
  type ForkOrchTodoKey,
  type ForkOrchTodosPatch,
  type ForkOrchTreePatch,
} from "@t3tools/contracts/fork/orchestrationStream";
import { emptyPlanView, type PlanView } from "@t3tools/contracts/fork/planWire";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProviderInstanceRegistry from "../../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettingsService from "../../serverSettings.ts";
import { WorkflowsJobStore, storeLayer as workflowsStoreLayer } from "../workflows/store.ts";
import * as Bus from "./bus.ts";
import { computeHolds } from "./holds.ts";
import { resolveMembership } from "./membership.ts";
import { cachedMembership } from "./membershipCache.ts";
import {
  modesOf,
  OPS_SECTIONS,
  OPS_TODO_LIMIT,
  OPS_TODO_ROOT_LIMIT,
  readAChatInfo,
  readPlanSection,
  readQuestionsSection,
  readTreeSection,
  summaryOf,
  todosAndFlags,
  toModeView,
  toPromotionView,
} from "./opsSections.ts";
import { cooldownView } from "./roles/cooldowns.ts";
import { computeRootRoles } from "./roles/live.ts";
import { loadRoles, roleViewOf } from "./roles/store.ts";
import { OrchStore, storeLayer } from "./store.ts";
import { treeBurn } from "./usage/burn.ts";
import {
  type AChatBindingInfo,
  type CooldownView,
  type FlagView,
  type HoldItem,
  type HoldsView,
  type MemberEntry,
  MODES_MEMBER_LIMIT,
  type ModesResponse,
  type ModeView,
  type OpsSection,
  type OpsSections,
  type OpsTreeNode,
  ORCH_API_VERSION,
  type PromotionView,
  type QuestionView,
  type RoleView,
  type RootEntry,
  type RootRoles,
  type Summary,
  type TodoItem,
  type TreeBurn,
  type UndeliveredUnpark,
} from "./wire.ts";

// 64 deltas covers ~20s-several minutes of reconnect/interest bursts while bounding per-root memory.
const DEFAULT_RING_SIZE = 64;
const DEFAULT_SUBSCRIBER_BUFFER_SIZE = 64;
const DEFAULT_IDLE_TTL = Duration.seconds(60);
const RETRY_BASE_MS = 1_000;
const RETRY_CAP_MS = 30_000;

const retryDelayMs = (attempts: number): number =>
  Math.min(RETRY_CAP_MS, RETRY_BASE_MS * 2 ** Math.max(0, attempts - 1));

const VALID_SECTIONS: ReadonlySet<string> = new Set(OPS_SECTIONS);
const EMPTY_HOLDS: HoldsView = { total: 0, running: [], waiting: [] };

export class ForkOrchNotMemberError extends Schema.TaggedError<ForkOrchNotMemberError>()(
  "ForkOrchNotMemberError",
  { threadId: Schema.String },
) {
  override get message(): string {
    return "That thread is not in an orchestration.";
  }
}

export const isForkOrchNotMemberError = Schema.is(ForkOrchNotMemberError);

export class ForkOrchHubError extends Schema.TaggedError<ForkOrchHubError>()("ForkOrchHubError", {
  operation: Schema.String,
  cause: Schema.Defect(),
}) {
  override get message(): string {
    return `Orchestration hub ${this.operation} failed.`;
  }
}

export interface OpsSnapshot {
  readonly rootThreadId: ThreadId;
  readonly rev: number;
  readonly sections: OpsSections;
}

export interface ForkOrchHubOptions {
  readonly ringSize?: number;
  readonly subscriberBufferSize?: number;
  readonly idleTtl?: Duration.Input;
  readonly todoPerListLimit?: number;
  readonly todoRootLimit?: number;
  readonly onSectionBuild?: (
    rootThreadId: string,
    section: OpsSection,
  ) => Effect.Effect<void, ForkOrchHubError>;
  readonly onAfterRootRead?: (
    rootThreadId: string,
    sections: ReadonlySet<OpsSection>,
  ) => Effect.Effect<void>;
  readonly onModesBuild?: () => Effect.Effect<void, ForkOrchHubError>;
  readonly onAfterModesRead?: () => Effect.Effect<void>;
}

export class ForkOrchHub extends Context.Service<
  ForkOrchHub,
  {
    readonly markDirty: (
      rootThreadId: string,
      sections: Iterable<OpsSection>,
    ) => Effect.Effect<void>;
    readonly snapshot: (
      viewerThreadId: string,
      sections: Iterable<OpsSection>,
    ) => Effect.Effect<OpsSnapshot, ForkOrchNotMemberError | ForkOrchHubError>;
    readonly modesSnapshot: Effect.Effect<ModesResponse, ForkOrchHubError>;
    readonly subscribe: (
      input: ForkOrchSubscribeInput,
    ) => Stream.Stream<ForkOrchStreamItem, ForkOrchStreamError>;
  }
>()("t3/fork/orchestration/opsHub/ForkOrchHub") {}

type HubServices =
  | OrchStore
  | ThreadManagementService.ThreadManagementService
  | ProviderRegistry.ProviderRegistry
  | ProjectService.ProjectService
  | ServerSettingsService.ServerSettingsService;

interface RootSectionsState {
  mode?: ModeView;
  promotion?: PromotionView | null;
  summary?: Summary;
  tree?: ReadonlyArray<OpsTreeNode>;
  roles?: RootRoles;
  burn?: TreeBurn;
  todos?: ReadonlyArray<TodoItem>;
  undelivered?: ReadonlyArray<UndeliveredUnpark>;
  holds?: HoldsView;
  flags?: ReadonlyArray<FlagView>;
  achat?: AChatBindingInfo | null;
  plan?: PlanView;
  questions?: ReadonlyArray<QuestionView>;
}

interface SectionRetryState {
  attempts: number;
  nextRetryAtMs: number;
  logged: boolean;
}

interface RootWaiter {
  readonly wanted: ReadonlySet<OpsSection>;
  readonly minPass: ReadonlyMap<OpsSection, number>;
  readonly failedSections: Set<OpsSection>;
}

interface RootSubscription {
  readonly interests: ReadonlySet<OpsSection>;
  readonly push: (delta: ForkOrchDelta) => void;
  readonly onUpdated: () => void;
}

interface RootModel {
  readonly rootThreadId: string;
  cold: boolean;
  rev: number;
  passCount: number;
  readonly built: Set<OpsSection>;
  readonly builtPass: Map<OpsSection, number>;
  readonly building: Set<OpsSection>;
  readonly dirty: Set<OpsSection>;
  readonly sections: RootSectionsState;
  readonly ring: Array<ForkOrchDelta>;
  readonly subscribers: Set<RootSubscription>;
  interests: Set<OpsSection>;
  readonly waiters: Set<RootWaiter>;
  inFlight: Deferred.Deferred<void> | null;
  readonly sectionErrors: Map<OpsSection, unknown>;
  readonly sectionRetry: Map<OpsSection, SectionRetryState>;
  retryFiber: Fiber.Fiber<void, never> | null;
  retryTargetMs: number | null;
  lastAccessMs: number;
  evictFiber: Fiber.Fiber<void, never> | null;
}

interface ModesState {
  readonly roots: ReadonlyArray<RootEntry>;
  readonly members: ReadonlyArray<MemberEntry>;
  readonly roles: ReadonlyArray<RoleView>;
  readonly cooldowns: ReadonlyArray<CooldownView>;
  readonly truncated: boolean;
}

interface ModesWaiter {
  failed: boolean;
}

interface ModesSubscription {
  readonly push: (delta: ForkOrchModes) => void;
  readonly onUpdated: () => void;
}

interface ModesModel {
  built: boolean;
  building: boolean;
  rev: number;
  passCount: number;
  state: ModesState;
  readonly ring: Array<ForkOrchModes>;
  dirtyFull: boolean;
  dirtyMembers: boolean;
  dirtyRoles: boolean;
  dirtyCooldowns: boolean;
  readonly dirtySummaries: Set<string>;
  readonly subscribers: Set<ModesSubscription>;
  readonly waiters: Set<ModesWaiter>;
  inFlight: Deferred.Deferred<void> | null;
  lastError: unknown;
  retryAttempts: number;
  nextRetryAtMs: number;
  failureLogged: boolean;
  retryFiber: Fiber.Fiber<void, never> | null;
  retryTargetMs: number | null;
  lastAccessMs: number;
  evictFiber: Fiber.Fiber<void, never> | null;
}

interface GroupedRoot {
  readonly interests: Set<OpsSection>;
  afterRev: number | undefined;
  hasNoCursor: boolean;
}

interface SubscriberMailbox {
  readonly maxBuffer: number;
  readonly buffer: Array<ForkOrchStreamItem>;
  readonly pendingInitRoots: Map<string, GroupedRoot>;
  pendingInitModes: boolean;
  readonly resyncRoots: Set<string>;
  resyncModes: boolean;
  readonly sentRev: Map<string, number>;
  sentModesRev: number | undefined;
  closed: boolean;
  readonly wake: Queue.Queue<void>;
}

const EMPTY_MODES: ModesState = {
  roots: [],
  members: [],
  roles: [],
  cooldowns: [],
  truncated: false,
};

const deepEqual = (a: unknown, b: unknown): boolean => {
  if (Object.is(a, b)) return true;
  if (typeof a !== "object" || typeof b !== "object" || a === null || b === null) return false;
  if (Array.isArray(a)) {
    if (!Array.isArray(b) || a.length !== b.length) return false;
    for (let i = 0; i < a.length; i += 1) {
      if (!deepEqual(a[i], b[i])) return false;
    }
    return true;
  }
  if (Array.isArray(b)) return false;
  const recA = a as Record<string, unknown>;
  const recB = b as Record<string, unknown>;
  let countA = 0;
  for (const key in recA) {
    if (!Object.prototype.hasOwnProperty.call(recA, key)) continue;
    const valA = recA[key];
    if (valA === undefined) continue;
    countA += 1;
    if (!Object.prototype.hasOwnProperty.call(recB, key) || !deepEqual(valA, recB[key])) {
      return false;
    }
  }
  let countB = 0;
  for (const key in recB) {
    if (Object.prototype.hasOwnProperty.call(recB, key) && recB[key] !== undefined) countB += 1;
  }
  return countA === countB;
};

const sameBurnData = (prev: TreeBurn | undefined, next: TreeBurn): boolean =>
  prev !== undefined &&
  deepEqual(prev.total, next.total) &&
  deepEqual(prev.byModel, next.byModel) &&
  deepEqual(prev.byRole, next.byRole) &&
  deepEqual(prev.scripts, next.scripts);

const diffKeyed = <T, K extends string>(
  prev: ReadonlyArray<T>,
  next: ReadonlyArray<T>,
  keyOf: (item: T) => K,
): { readonly upsert: ReadonlyArray<T>; readonly remove: ReadonlyArray<K> } | null => {
  const prevByKey = new Map<K, T>();
  for (const item of prev) prevByKey.set(keyOf(item), item);
  const nextKeys = new Set<K>();
  const upsert: Array<T> = [];
  for (const item of next) {
    const key = keyOf(item);
    nextKeys.add(key);
    const before = prevByKey.get(key);
    if (before === undefined || !deepEqual(before, item)) upsert.push(item);
  }
  const remove: Array<K> = [];
  for (const key of prevByKey.keys()) {
    if (!nextKeys.has(key)) remove.push(key);
  }
  return upsert.length === 0 && remove.length === 0 ? null : { upsert, remove };
};

interface OrderSplice<Id> {
  readonly at: number;
  readonly remove: number;
  readonly insert: ReadonlyArray<Id>;
}

const SPLICE_OVERHEAD_BYTES = 30;
const spliceBytes = <Id>(splices: ReadonlyArray<OrderSplice<Id>>) =>
  splices.reduce(
    (total, splice) =>
      total +
      SPLICE_OVERHEAD_BYTES +
      splice.insert.reduce((sum, id) => sum + String(id).length + 3, 0),
    0,
  );

/** Splices that turn `prev` into `next`: removal runs (highest first), then insertion runs, when the common ids keep their order; else one prefix/suffix trim. */
export const diffOrder = <Id>(
  prev: ReadonlyArray<Id>,
  next: ReadonlyArray<Id>,
): ReadonlyArray<OrderSplice<Id>> | undefined => {
  const shortest = Math.min(prev.length, next.length);
  let head = 0;
  while (head < shortest && prev[head] === next[head]) head += 1;
  if (head === prev.length && head === next.length) return undefined;
  let tail = 0;
  while (tail < shortest - head && prev[prev.length - 1 - tail] === next[next.length - 1 - tail]) {
    tail += 1;
  }
  const trimmed: ReadonlyArray<OrderSplice<Id>> = [
    { at: head, remove: prev.length - head - tail, insert: next.slice(head, next.length - tail) },
  ];

  const inPrev = new Set(prev);
  const inNext = new Set(next);
  const kept = prev.filter((id) => inNext.has(id));
  const nextKept = next.filter((id) => inPrev.has(id));
  if (kept.length !== nextKept.length || kept.some((id, index) => id !== nextKept[index])) {
    return trimmed;
  }

  const removals: Array<OrderSplice<Id>> = [];
  for (let index = prev.length - 1; index >= 0; index -= 1) {
    if (inNext.has(prev[index]!)) continue;
    let start = index;
    while (start > 0 && !inNext.has(prev[start - 1]!)) start -= 1;
    removals.push({ at: start, remove: index - start + 1, insert: [] });
    index = start;
  }
  const insertions: Array<OrderSplice<Id>> = [];
  for (let index = 0; index < next.length; index += 1) {
    if (inPrev.has(next[index]!)) continue;
    let end = index;
    while (end + 1 < next.length && !inPrev.has(next[end + 1]!)) end += 1;
    insertions.push({ at: index, remove: 0, insert: next.slice(index, end + 1) });
    index = end;
  }
  const spliced = [...removals, ...insertions];
  return spliceBytes(spliced) < spliceBytes(trimmed) ? spliced : trimmed;
};

const diffTree = (
  prev: ReadonlyArray<OpsTreeNode>,
  next: ReadonlyArray<OpsTreeNode>,
  forceEmit: boolean,
): ForkOrchTreePatch | null => {
  const prevById = new Map<ThreadId, OpsTreeNode>();
  for (const node of prev) prevById.set(node.threadId, node);
  const nextIds = new Set<ThreadId>();
  const upsert: Array<OpsTreeNode> = [];
  for (const node of next) {
    nextIds.add(node.threadId);
    const before = prevById.get(node.threadId);
    if (before === undefined || !deepEqual(before, node)) upsert.push(node);
  }
  const remove: Array<ThreadId> = [];
  for (const node of prev) {
    if (!nextIds.has(node.threadId)) remove.push(node.threadId);
  }
  const orderSplices = diffOrder(
    prev.map((node) => node.threadId),
    next.map((node) => node.threadId),
  );
  if (!forceEmit && upsert.length === 0 && remove.length === 0 && orderSplices === undefined) {
    return null;
  }
  return { upsert, remove, ...(orderSplices === undefined ? {} : { orderSplices }) };
};

const diffHolds = (
  prev: HoldsView,
  next: HoldsView,
  forceEmit: boolean,
): ForkOrchHoldsPatch | null => {
  const prevFlat: ReadonlyArray<HoldItem> = [...prev.running, ...prev.waiting];
  const nextFlat: ReadonlyArray<HoldItem> = [...next.running, ...next.waiting];
  const prevById = new Map<string, HoldItem>();
  for (const item of prevFlat) prevById.set(item.id, item);
  const nextIds = new Set<string>();
  const upsert: Array<HoldItem> = [];
  for (const item of nextFlat) {
    nextIds.add(item.id);
    const before = prevById.get(item.id);
    if (before === undefined || !deepEqual(before, item)) upsert.push(item);
  }
  const remove: Array<string> = [];
  for (const item of prevFlat) {
    if (!nextIds.has(item.id)) remove.push(item.id);
  }
  const orderSplices = diffOrder(
    prevFlat.map((item) => item.id),
    nextFlat.map((item) => item.id),
  );
  if (
    !forceEmit &&
    upsert.length === 0 &&
    remove.length === 0 &&
    orderSplices === undefined &&
    prev.total === next.total
  ) {
    return null;
  }
  return {
    total: next.total,
    upsert,
    remove,
    ...(orderSplices === undefined ? {} : { orderSplices }),
  };
};

const flagKeyStr = (item: ForkOrchFlagKey) =>
  `${item.threadId}\u0000${item.kind}\u0000${item.episode}`;

const diffFlags = (
  prev: ReadonlyArray<FlagView>,
  next: ReadonlyArray<FlagView>,
  forceEmit: boolean,
): ForkOrchFlagsPatch | null => {
  const prevByKey = new Map<string, FlagView>();
  for (const item of prev) prevByKey.set(flagKeyStr(item), item);
  const nextKeys = new Set<string>();
  const upsert: Array<FlagView> = [];
  for (const item of next) {
    const key = flagKeyStr(item);
    nextKeys.add(key);
    const before = prevByKey.get(key);
    if (before === undefined || !deepEqual(before, item)) upsert.push(item);
  }
  const remove: Array<ForkOrchFlagKey> = [];
  for (const item of prev) {
    if (!nextKeys.has(flagKeyStr(item))) {
      remove.push({ threadId: item.threadId, kind: item.kind, episode: item.episode });
    }
  }
  if (!forceEmit && upsert.length === 0 && remove.length === 0) return null;
  return { upsert, remove };
};

const todoKeyStr = (item: Pick<TodoItem, "threadId" | "id">) => `${item.threadId}\u0000${item.id}`;

const diffTodos = (
  prev: ReadonlyArray<TodoItem>,
  next: ReadonlyArray<TodoItem>,
  forceEmit: boolean,
): ForkOrchTodosPatch | null => {
  const prevByKey = new Map<string, TodoItem>();
  for (const item of prev) prevByKey.set(todoKeyStr(item), item);
  const nextKeys = new Set<string>();
  const upsert: Array<TodoItem> = [];
  for (const item of next) {
    const key = todoKeyStr(item);
    nextKeys.add(key);
    const before = prevByKey.get(key);
    if (before === undefined || !deepEqual(before, item)) upsert.push(item);
  }
  const remove: Array<ForkOrchTodoKey> = [];
  for (const item of prev) {
    if (!nextKeys.has(todoKeyStr(item))) remove.push({ threadId: item.threadId, id: item.id });
  }
  if (!forceEmit && upsert.length === 0 && remove.length === 0) return null;
  return { upsert, remove };
};

const diffPlan = (prev: PlanView, next: PlanView, forceEmit: boolean): ForkOrchPlanPatch | null => {
  const rev = next.plan?.revision ?? 0;
  const prevRev = prev.plan?.revision ?? 0;
  const replaced = (prev.plan?.planId ?? null) !== (next.plan?.planId ?? null);
  const planChanged = forceEmit || replaced || !deepEqual(prev.plan, next.plan);
  // Keep upsert and remove disjoint even on replacement so upsert-then-remove clients never delete reused ids.
  const nodesPatch = diffKeyed(prev.nodes, next.nodes, (node) => node.nodeId);
  const edgesChanged = forceEmit || replaced || !deepEqual(prev.edges, next.edges);
  const findingsPatch = diffKeyed(prev.findings, next.findings, (finding) => finding.findingId);
  const decisionsPatch = diffKeyed(
    prev.decisions,
    next.decisions,
    (decision) => decision.decisionId,
  );
  const gateChanged = forceEmit || !deepEqual(prev.gate, next.gate);
  const countsChanged = forceEmit || !deepEqual(prev.counts, next.counts);
  if (
    !forceEmit &&
    rev === prevRev &&
    !planChanged &&
    nodesPatch === null &&
    !edgesChanged &&
    findingsPatch === null &&
    decisionsPatch === null &&
    !gateChanged &&
    !countsChanged
  ) {
    return null;
  }
  return {
    rev,
    ...(planChanged ? { plan: next.plan } : {}),
    ...(nodesPatch !== null
      ? { nodes: nodesPatch }
      : forceEmit
        ? { nodes: { upsert: next.nodes, remove: [] } }
        : {}),
    ...(edgesChanged ? { edges: next.edges } : {}),
    ...(findingsPatch !== null
      ? { findings: findingsPatch }
      : forceEmit
        ? { findings: { upsert: next.findings, remove: [] } }
        : {}),
    ...(decisionsPatch !== null
      ? { decisions: decisionsPatch }
      : forceEmit
        ? { decisions: { upsert: next.decisions, remove: [] } }
        : {}),
    ...(gateChanged ? { gate: next.gate } : {}),
    ...(countsChanged ? { counts: next.counts } : {}),
  };
};

const pickSections = (
  state: RootSectionsState,
  interests: ReadonlySet<OpsSection>,
): OpsSections => ({
  ...(interests.has("mode") && state.mode !== undefined ? { mode: state.mode } : {}),
  ...(interests.has("mode") && state.promotion !== undefined && state.promotion !== null
    ? { promotion: state.promotion }
    : {}),
  ...(interests.has("summary") && state.summary !== undefined ? { summary: state.summary } : {}),
  ...(interests.has("tree") && state.tree !== undefined ? { tree: state.tree } : {}),
  ...(interests.has("roles") && state.roles !== undefined ? { roles: state.roles } : {}),
  ...(interests.has("burn") && state.burn !== undefined ? { burn: state.burn } : {}),
  ...(interests.has("todos") && state.todos !== undefined ? { todos: state.todos } : {}),
  ...(interests.has("todos") && state.undelivered !== undefined
    ? { undelivered: state.undelivered }
    : {}),
  ...(interests.has("holds") && state.holds !== undefined ? { holds: state.holds } : {}),
  ...(interests.has("flags") && state.flags !== undefined ? { flags: state.flags } : {}),
  ...(interests.has("achat") && state.achat !== undefined ? { achat: state.achat } : {}),
  ...(interests.has("plan") && state.plan !== undefined ? { plan: state.plan } : {}),
  ...(interests.has("questions") && state.questions !== undefined
    ? { questions: state.questions }
    : {}),
});

const filterDelta = (delta: ForkOrchDelta, interests: ReadonlySet<OpsSection>): ForkOrchDelta => ({
  _tag: "delta",
  rootThreadId: delta.rootThreadId,
  rev: delta.rev,
  ...(interests.has("mode") && delta.mode !== undefined ? { mode: delta.mode } : {}),
  ...(interests.has("mode") && delta.promotion !== undefined ? { promotion: delta.promotion } : {}),
  ...(interests.has("summary") && delta.summary !== undefined ? { summary: delta.summary } : {}),
  ...(interests.has("tree") && delta.tree !== undefined ? { tree: delta.tree } : {}),
  ...(interests.has("roles") && delta.roles !== undefined ? { roles: delta.roles } : {}),
  ...(interests.has("burn") && delta.burn !== undefined ? { burn: delta.burn } : {}),
  ...(interests.has("todos") && delta.todos !== undefined ? { todos: delta.todos } : {}),
  ...(interests.has("todos") && delta.undelivered !== undefined
    ? { undelivered: delta.undelivered }
    : {}),
  ...(interests.has("holds") && delta.holds !== undefined ? { holds: delta.holds } : {}),
  ...(interests.has("flags") && delta.flags !== undefined ? { flags: delta.flags } : {}),
  ...(interests.has("achat") && delta.achat !== undefined ? { achat: delta.achat } : {}),
  ...(interests.has("plan") && delta.plan !== undefined ? { plan: delta.plan } : {}),
  ...(interests.has("questions") && delta.questions !== undefined
    ? { questions: delta.questions }
    : {}),
});

const diffModes = (
  prev: ModesState,
  next: ModesState,
): Omit<ForkOrchModes, "_tag" | "rev"> | null => {
  const prevRoots = new Map(prev.roots.map((root) => [root.threadId, root] as const));
  const nextRootIds = new Set<ThreadId>();
  const rootUpsert: Array<RootEntry> = [];
  const summaries: Array<{ readonly threadId: ThreadId; readonly summary: Summary }> = [];
  for (const root of next.roots) {
    nextRootIds.add(root.threadId);
    const before = prevRoots.get(root.threadId);
    if (
      before === undefined ||
      before.maxDepth !== root.maxDepth ||
      before.maxActive !== root.maxActive ||
      before.revision !== root.revision
    ) {
      rootUpsert.push(root);
    } else if (!deepEqual(before.summary, root.summary)) {
      summaries.push({ threadId: root.threadId, summary: root.summary });
    }
  }
  const rootRemove: Array<ThreadId> = [];
  for (const root of prev.roots) {
    if (!nextRootIds.has(root.threadId)) rootRemove.push(root.threadId);
  }
  const rootsPatch =
    rootUpsert.length === 0 && rootRemove.length === 0
      ? undefined
      : { upsert: rootUpsert, remove: rootRemove };
  const membersPatch = diffKeyed(prev.members, next.members, (member) => member.threadId);
  const rolesChanged = !deepEqual(prev.roles, next.roles);
  const cooldownsChanged = !deepEqual(prev.cooldowns, next.cooldowns);
  const truncatedChanged = prev.truncated !== next.truncated;
  if (
    rootsPatch === undefined &&
    membersPatch === null &&
    !rolesChanged &&
    !cooldownsChanged &&
    summaries.length === 0 &&
    !truncatedChanged
  ) {
    return null;
  }
  return {
    ...(rootsPatch === undefined ? {} : { roots: rootsPatch }),
    ...(membersPatch === null ? {} : { members: membersPatch }),
    ...(rolesChanged ? { roles: next.roles } : {}),
    ...(cooldownsChanged ? { cooldowns: next.cooldowns } : {}),
    ...(summaries.length === 0 ? {} : { summaries }),
    ...(truncatedChanged ? { truncated: next.truncated } : {}),
  };
};

// Monotonic across evictions and restarts so a stale client cursor never replays a new instance's ring.
let highRev = 0;
const nextRevBase = (now: number): number => {
  highRev = Math.max(highRev + 1, now * 1_000);
  return highRev;
};
const bumpRev = (current: number): number => {
  const next = current + 1;
  if (next > highRev) highRev = next;
  return next;
};

const isRevInRing = (
  afterRev: number | undefined,
  currentRev: number,
  ring: ReadonlyArray<{ readonly rev: number }>,
  cold: boolean,
): boolean => {
  if (cold || afterRev === undefined || afterRev < 1 || afterRev > currentRev) return false;
  if (afterRev === currentRev) return true;
  if (ring.length === 0) return false;
  return afterRev >= ring[0]!.rev - 1;
};

const toValidSections = (sections: Iterable<string>): ReadonlyArray<OpsSection> => {
  const out: Array<OpsSection> = [];
  for (const section of sections) {
    if (VALID_SECTIONS.has(section)) out.push(section as OpsSection);
  }
  return out;
};

const encodeJsonUnknown = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const jsonBytes = (value: unknown): number => Buffer.byteLength(encodeJsonUnknown(value));

const make = Effect.fn("ForkOrchHub.make")(function* (options: ForkOrchHubOptions = {}) {
  const ringSize = Math.max(1, options.ringSize ?? DEFAULT_RING_SIZE);
  const subscriberBufferSize = Math.max(
    1,
    options.subscriberBufferSize ?? DEFAULT_SUBSCRIBER_BUFFER_SIZE,
  );
  const idleTtl = Duration.fromInputUnsafe(options.idleTtl ?? DEFAULT_IDLE_TTL);
  const idleTtlMs = Duration.toMillis(idleTtl);
  const todoPerListLimit = options.todoPerListLimit ?? OPS_TODO_LIMIT;
  const todoRootLimit = options.todoRootLimit ?? OPS_TODO_ROOT_LIMIT;

  const hubScope = yield* Scope.Scope;
  const store = yield* OrchStore;
  let services = yield* Effect.context<HubServices>();
  const workflows = yield* Effect.serviceOption(WorkflowsJobStore);
  if (Option.isSome(workflows)) {
    services = Context.add(services, WorkflowsJobStore, workflows.value) as typeof services;
  }
  const adapters = yield* Effect.serviceOption(ProviderAdapterRegistry.ProviderAdapterRegistryV2);
  if (Option.isSome(adapters)) {
    services = Context.add(
      services,
      ProviderAdapterRegistry.ProviderAdapterRegistryV2,
      adapters.value,
    ) as typeof services;
  }
  const instances = yield* Effect.serviceOption(ProviderInstanceRegistry.ProviderInstanceRegistry);
  if (Option.isSome(instances)) {
    services = Context.add(
      services,
      ProviderInstanceRegistry.ProviderInstanceRegistry,
      instances.value,
    ) as typeof services;
  }

  const nowMs = Clock.currentTimeMillis;
  const initialNow = yield* nowMs;

  const roots = new Map<string, RootModel>();
  const pendingRoots = new Set<string>();
  const resolveFailureLogged = new Set<string>();
  let pendingModes = false;
  const dispatchWake = yield* Queue.sliding<void>(1);
  const modes: ModesModel = {
    built: false,
    building: false,
    rev: nextRevBase(initialNow),
    passCount: 0,
    state: EMPTY_MODES,
    ring: [],
    dirtyFull: false,
    dirtyMembers: false,
    dirtyRoles: false,
    dirtyCooldowns: false,
    dirtySummaries: new Set(),
    subscribers: new Set(),
    waiters: new Set(),
    inFlight: null,
    lastError: null,
    retryAttempts: 0,
    nextRetryAtMs: 0,
    failureLogged: false,
    retryFiber: null,
    retryTargetMs: null,
    lastAccessMs: 0,
    evictFiber: null,
  };

  const cancelEviction = (target: { evictFiber: Fiber.Fiber<void, never> | null }) => {
    const fiber = target.evictFiber;
    if (fiber === null) return Effect.void;
    target.evictFiber = null;
    return Fiber.interrupt(fiber);
  };

  const cancelRetry = (target: {
    retryFiber: Fiber.Fiber<void, never> | null;
    retryTargetMs: number | null;
  }) => {
    const fiber = target.retryFiber;
    target.retryFiber = null;
    target.retryTargetMs = null;
    return fiber === null ? Effect.void : Fiber.interrupt(fiber);
  };

  const hasAllBuilt = (model: RootModel, interests: ReadonlySet<OpsSection>): boolean => {
    for (const section of interests) {
      if (!model.built.has(section)) return false;
    }
    return true;
  };

  const earliestRootRetryAtMs = (model: RootModel): number | null => {
    let earliest: number | null = null;
    for (const section of model.interests) {
      if (model.built.has(section) && !model.dirty.has(section)) continue;
      const retry = model.sectionRetry.get(section);
      if (retry === undefined) continue;
      if (earliest === null || retry.nextRetryAtMs < earliest) earliest = retry.nextRetryAtMs;
    }
    return earliest;
  };

  // Internal timer helpers: untraced to avoid per-retry scheduling spans.
  const scheduleRootRetry = Effect.fnUntraced(function* (model: RootModel) {
    if (model.subscribers.size === 0) {
      yield* cancelRetry(model);
      return;
    }
    const targetMs = earliestRootRetryAtMs(model);
    if (targetMs === null) {
      yield* cancelRetry(model);
      return;
    }
    if (model.retryFiber !== null) {
      if (model.retryTargetMs !== null && targetMs >= model.retryTargetMs) return;
      yield* cancelRetry(model);
    }
    model.retryTargetMs = targetMs;
    const fiber = yield* Effect.forkIn(
      Effect.gen(function* () {
        for (;;) {
          if (model.subscribers.size === 0) return;
          const nextTarget = earliestRootRetryAtMs(model);
          if (nextTarget === null) return;
          model.retryTargetMs = nextTarget;
          const now = yield* nowMs;
          const remaining = nextTarget - now;
          if (remaining > 0) {
            yield* Effect.sleep(Duration.millis(remaining));
            continue;
          }
          if (model.inFlight !== null) {
            yield* Deferred.await(model.inFlight);
            continue;
          }
          if (model.retryFiber === fiber) {
            model.retryFiber = null;
            model.retryTargetMs = null;
          }
          pendingRoots.add(model.rootThreadId);
          Queue.offerUnsafe(dispatchWake, undefined);
          return;
        }
      }).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            if (model.retryFiber === fiber) {
              model.retryFiber = null;
              model.retryTargetMs = null;
            }
          }),
        ),
      ),
      hubScope,
    );
    model.retryFiber = fiber;
  });

  const scheduleModesRetry = Effect.fnUntraced(function* () {
    if (modes.subscribers.size === 0 || modes.retryAttempts === 0 || !hasModesDirty()) {
      yield* cancelRetry(modes);
      return;
    }
    const targetMs = modes.nextRetryAtMs;
    if (modes.retryFiber !== null) {
      if (modes.retryTargetMs !== null && targetMs >= modes.retryTargetMs) return;
      yield* cancelRetry(modes);
    }
    modes.retryTargetMs = targetMs;
    const fiber = yield* Effect.forkIn(
      Effect.gen(function* () {
        for (;;) {
          if (modes.subscribers.size === 0 || modes.retryAttempts === 0 || !hasModesDirty()) {
            return;
          }
          const nextTarget = modes.nextRetryAtMs;
          modes.retryTargetMs = nextTarget;
          const now = yield* nowMs;
          const remaining = nextTarget - now;
          if (remaining > 0) {
            yield* Effect.sleep(Duration.millis(remaining));
            continue;
          }
          if (modes.inFlight !== null) {
            yield* Deferred.await(modes.inFlight);
            continue;
          }
          if (modes.retryFiber === fiber) {
            modes.retryFiber = null;
            modes.retryTargetMs = null;
          }
          pendingModes = true;
          Queue.offerUnsafe(dispatchWake, undefined);
          return;
        }
      }).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            if (modes.retryFiber === fiber) {
              modes.retryFiber = null;
              modes.retryTargetMs = null;
            }
          }),
        ),
      ),
      hubScope,
    );
    modes.retryFiber = fiber;
  });

  const scheduleRootEviction = (model: RootModel) => {
    if (model.subscribers.size > 0 || model.evictFiber !== null) return Effect.void;
    return Effect.gen(function* () {
      const fiber = yield* Effect.forkIn(
        Effect.gen(function* () {
          for (;;) {
            if (model.subscribers.size > 0) return;
            const now = yield* nowMs;
            const remaining = model.lastAccessMs + idleTtlMs - now;
            if (remaining > 0) {
              yield* Effect.sleep(Duration.millis(remaining));
              continue;
            }
            if (model.inFlight !== null) {
              yield* Deferred.await(model.inFlight);
              continue;
            }
            if (model.subscribers.size === 0 && model.waiters.size === 0) {
              if (roots.get(model.rootThreadId) === model) roots.delete(model.rootThreadId);
            }
            return;
          }
        }).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              if (model.evictFiber === fiber) model.evictFiber = null;
            }),
          ),
        ),
        hubScope,
      );
      model.evictFiber = fiber;
    });
  };

  const scheduleModesEviction = () => {
    if (modes.subscribers.size > 0 || modes.evictFiber !== null || !modes.built) {
      return Effect.void;
    }
    return Effect.gen(function* () {
      const fiber = yield* Effect.forkIn(
        Effect.gen(function* () {
          for (;;) {
            if (modes.subscribers.size > 0 || !modes.built) return;
            const now = yield* nowMs;
            const remaining = modes.lastAccessMs + idleTtlMs - now;
            if (remaining > 0) {
              yield* Effect.sleep(Duration.millis(remaining));
              continue;
            }
            if (modes.inFlight !== null) {
              yield* Deferred.await(modes.inFlight);
              continue;
            }
            if (modes.subscribers.size === 0 && modes.waiters.size === 0) {
              modes.built = false;
              modes.rev = nextRevBase(now);
              modes.passCount = 0;
              modes.state = EMPTY_MODES;
              modes.ring.length = 0;
              modes.dirtyFull = false;
              modes.dirtyMembers = false;
              modes.dirtyRoles = false;
              modes.dirtyCooldowns = false;
              modes.dirtySummaries.clear();
              modes.lastError = null;
              modes.retryAttempts = 0;
              modes.nextRetryAtMs = 0;
              modes.failureLogged = false;
            }
            return;
          }
        }).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              if (modes.evictFiber === fiber) modes.evictFiber = null;
            }),
          ),
        ),
        hubScope,
      );
      modes.evictFiber = fiber;
    });
  };

  const getOrCreateRoot = (rootThreadId: string, now: number): RootModel => {
    let model = roots.get(rootThreadId);
    if (model === undefined) {
      model = {
        rootThreadId,
        cold: true,
        rev: nextRevBase(now),
        passCount: 0,
        built: new Set(),
        builtPass: new Map(),
        building: new Set(),
        dirty: new Set(),
        sections: {},
        ring: [],
        subscribers: new Set(),
        interests: new Set(),
        waiters: new Set(),
        inFlight: null,
        sectionErrors: new Map(),
        sectionRetry: new Map(),
        retryFiber: null,
        retryTargetMs: null,
        lastAccessMs: now,
        evictFiber: null,
      };
      roots.set(rootThreadId, model);
    } else {
      model.lastAccessMs = now;
    }
    return model;
  };

  const recomputeInterests = (model: RootModel): void => {
    const next = new Set<OpsSection>();
    for (const sub of model.subscribers) {
      for (const section of sub.interests) next.add(section);
    }
    model.interests = next;
  };

  const computeNeededRootSections = (model: RootModel, now: number): Set<OpsSection> => {
    const needed = new Set<OpsSection>();
    for (const section of model.interests) {
      if (!model.built.has(section) || model.dirty.has(section)) {
        const retry = model.sectionRetry.get(section);
        if (retry === undefined || now >= retry.nextRetryAtMs) needed.add(section);
      }
    }
    for (const waiter of model.waiters) {
      for (const section of waiter.wanted) {
        if (waiter.failedSections.has(section)) continue;
        const minPass = waiter.minPass.get(section) ?? 0;
        const havePass = model.builtPass.get(section) ?? 0;
        if (!model.built.has(section) || model.dirty.has(section) || havePass < minPass) {
          needed.add(section);
        }
      }
    }
    return needed;
  };

  const hasModesDirty = (): boolean =>
    !modes.built ||
    modes.dirtyFull ||
    modes.dirtyMembers ||
    modes.dirtyRoles ||
    modes.dirtyCooldowns ||
    modes.dirtySummaries.size > 0;

  const hasPendingModesWaiter = (): boolean => {
    for (const waiter of modes.waiters) {
      if (!waiter.failed) return true;
    }
    return false;
  };

  const shouldRunModes = (now: number): boolean => {
    if (!hasModesDirty()) return false;
    if (hasPendingModesWaiter()) return true;
    return modes.subscribers.size > 0 && (modes.retryAttempts === 0 || now >= modes.nextRetryAtMs);
  };

  const summaryForModes = (rootThreadId: string) => {
    const warm = roots.get(rootThreadId);
    if (
      warm !== undefined &&
      warm.built.has("summary") &&
      !warm.dirty.has("summary") &&
      warm.sections.summary !== undefined
    ) {
      return Effect.succeed(warm.sections.summary);
    }
    const warmHolds =
      warm !== undefined &&
      warm.built.has("holds") &&
      !warm.dirty.has("holds") &&
      warm.sections.holds !== undefined
        ? warm.sections.holds.total
        : undefined;
    return summaryOf(rootThreadId, warmHolds);
  };

  // Untraced wrapper: only initial/healthy passes emit a span so failing retries never cause a span storm.
  const executeModesPass = Effect.fnUntraced(function* () {
    const full = !modes.built || modes.dirtyFull;
    const dirtyMembers = modes.dirtyMembers;
    const dirtyRoles = modes.dirtyRoles;
    const dirtyCooldowns = modes.dirtyCooldowns;
    const dirtySummaries = [...modes.dirtySummaries];
    const dirtyLabels: Array<string> = [];
    if (full) dirtyLabels.push("full");
    else {
      if (dirtyMembers) dirtyLabels.push("members");
      if (dirtyRoles) dirtyLabels.push("roles");
      if (dirtyCooldowns) dirtyLabels.push("cooldowns");
      if (dirtySummaries.length > 0) dirtyLabels.push("summaries");
    }
    modes.dirtyFull = false;
    modes.dirtyMembers = false;
    modes.dirtyRoles = false;
    modes.dirtyCooldowns = false;
    modes.dirtySummaries.clear();

    const isRetryPass = modes.retryAttempts > 0;
    const buildBody = Effect.gen(function* () {
      if (options.onModesBuild !== undefined) yield* options.onModesBuild();

      let nextState: ModesState;
      if (full) {
        const body = yield* modesOf(summaryForModes);
        nextState = {
          roots: body.roots,
          members: body.members,
          roles: body.roles,
          cooldowns: body.cooldowns,
          truncated: body.truncated,
        };
      } else {
        let nextRoots = modes.state.roots;
        let nextMembers = modes.state.members;
        let nextTruncated = modes.state.truncated;
        let nextRoles = modes.state.roles;
        let nextCooldowns = modes.state.cooldowns;

        if (dirtyMembers) {
          const rows = (yield* Effect.forEach(nextRoots, (root) =>
            store.membersOfRoot(root.threadId, { limit: MODES_MEMBER_LIMIT + 1 }),
          )).flat();
          rows.sort((a, b) => (a.createdAt < b.createdAt ? 1 : a.createdAt > b.createdAt ? -1 : 0));
          nextMembers = rows.slice(0, MODES_MEMBER_LIMIT).map((row) => ({
            threadId: ThreadId.make(row.threadId),
            rootThreadId: ThreadId.make(row.rootThreadId),
            roleSlug: row.roleSlug,
          }));
          nextTruncated = rows.length > MODES_MEMBER_LIMIT;
        }
        if (dirtyRoles) {
          nextRoles = (yield* loadRoles()).map(roleViewOf);
        }
        if (dirtyCooldowns) {
          const now = DateTime.formatIso(yield* DateTime.now);
          nextCooldowns = (yield* store.listCooldowns(now)).map(cooldownView);
        }
        if (dirtySummaries.length > 0) {
          const dirtySet = new Set(dirtySummaries);
          const targets = nextRoots.filter((root) => dirtySet.has(root.threadId));
          if (targets.length > 0) {
            const updated = new Map<string, Summary>();
            const computed = yield* Effect.forEach(
              targets,
              (root) =>
                summaryForModes(root.threadId).pipe(
                  Effect.map((summary) => [root.threadId as string, summary] as const),
                ),
              { concurrency: 4 },
            );
            for (const [id, summary] of computed) updated.set(id, summary);
            nextRoots = nextRoots.map((root) => {
              const summary = updated.get(root.threadId);
              return summary === undefined ? root : { ...root, summary };
            });
          }
        }
        nextState = {
          roots: nextRoots,
          members: nextMembers,
          roles: nextRoles,
          cooldowns: nextCooldowns,
          truncated: nextTruncated,
        };
      }

      if (options.onAfterModesRead !== undefined) yield* options.onAfterModesRead();

      modes.passCount += 1;
      const cold = !modes.built;
      let changed = false;
      let patchBytes = 0;

      if (cold) {
        modes.state = nextState;
        modes.built = true;
      } else {
        const patch = diffModes(modes.state, nextState);
        modes.state = nextState;
        if (patch !== null) {
          modes.rev = bumpRev(modes.rev);
          const delta: ForkOrchModes = { _tag: "modes", rev: modes.rev, ...patch };
          modes.ring.push(delta);
          if (modes.ring.length > ringSize) modes.ring.shift();
          for (const sub of modes.subscribers) sub.push(delta);
          changed = true;
          patchBytes = jsonBytes(delta);
        }
      }
      modes.lastError = null;
      modes.retryAttempts = 0;
      modes.nextRetryAtMs = 0;
      modes.failureLogged = false;
      for (const sub of modes.subscribers) sub.onUpdated();
      if (!isRetryPass) {
        yield* Effect.annotateCurrentSpan({
          dirty: dirtyLabels.join(","),
          roots: modes.state.roots.length,
          members: modes.state.members.length,
          changed,
          patchBytes,
        });
      }
    });

    const exit = yield* (
      isRetryPass ? buildBody : buildBody.pipe(Effect.withSpan("ForkOrchHub.recomputeModes"))
    ).pipe(Effect.provideContext(services), Effect.exit);

    if (Exit.isFailure(exit)) {
      if (Cause.hasInterruptsOnly(exit.cause)) return yield* Effect.interrupt;
      if (full) modes.dirtyFull = true;
      if (dirtyMembers) modes.dirtyMembers = true;
      if (dirtyRoles) modes.dirtyRoles = true;
      if (dirtyCooldowns) modes.dirtyCooldowns = true;
      for (const id of dirtySummaries) modes.dirtySummaries.add(id);
      const now = yield* nowMs;
      modes.retryAttempts += 1;
      modes.nextRetryAtMs = now + retryDelayMs(modes.retryAttempts);
      modes.lastError = Cause.squash(exit.cause);
      for (const waiter of modes.waiters) waiter.failed = true;
      if (!modes.failureLogged) {
        modes.failureLogged = true;
        yield* Effect.logWarning("ForkOrchHub modes recompute failed.", {
          cause: Cause.pretty(exit.cause),
        });
      }
    }
  });

  const startModesLoopIfNeeded = Effect.fnUntraced(function* () {
    const initialNowMs = yield* nowMs;
    if (modes.inFlight !== null || !shouldRunModes(initialNowMs)) return;
    const done = Deferred.makeUnsafe<void>();
    modes.inFlight = done;
    const program = Effect.gen(function* () {
      for (;;) {
        const now = yield* nowMs;
        if (!shouldRunModes(now)) break;
        modes.building = true;
        yield* executeModesPass().pipe(
          Effect.ensuring(
            Effect.sync(() => {
              modes.building = false;
            }),
          ),
        );
      }
    }).pipe(
      Effect.ensuring(
        Effect.gen(function* () {
          modes.building = false;
          modes.inFlight = null;
          Deferred.doneUnsafe(done, Exit.void);
          const now = yield* nowMs;
          if (shouldRunModes(now)) {
            pendingModes = true;
            Queue.offerUnsafe(dispatchWake, undefined);
          } else {
            yield* scheduleModesRetry();
          }
        }),
      ),
    );
    yield* Effect.forkIn(program, hubScope);
  });

  const markModesDirtySync = (change: {
    readonly full?: boolean;
    readonly members?: boolean;
    readonly roles?: boolean;
    readonly cooldowns?: boolean;
    readonly summaryRoot?: string;
  }): void => {
    if (!modes.built && modes.subscribers.size === 0 && modes.waiters.size === 0) return;
    if (change.full) modes.dirtyFull = true;
    if (change.members) modes.dirtyMembers = true;
    if (change.roles) modes.dirtyRoles = true;
    if (change.cooldowns) modes.dirtyCooldowns = true;
    if (change.summaryRoot !== undefined) modes.dirtySummaries.add(change.summaryRoot);
    // A fresh dirty ping retries right away without resetting failure logging or backoff attempts.
    modes.nextRetryAtMs = 0;
    if (
      modes.inFlight === null &&
      (modes.subscribers.size > 0 || modes.waiters.size > 0) &&
      hasModesDirty()
    ) {
      pendingModes = true;
      Queue.offerUnsafe(dispatchWake, undefined);
    }
  };

  type SectionOutcome<A> =
    | { readonly ok: true; readonly value: A }
    | { readonly ok: false; readonly cause: Cause.Cause<unknown> };

  const runSection = Effect.fnUntraced(function* <A, E>(
    rootThreadId: string,
    section: OpsSection,
    effect: Effect.Effect<A, E, HubServices>,
  ): Effect.fn.Return<SectionOutcome<A>, never, HubServices> {
    const exit = yield* (
      options.onSectionBuild !== undefined
        ? options.onSectionBuild(rootThreadId, section).pipe(Effect.andThen(effect))
        : effect
    ).pipe(Effect.exit);
    if (Exit.isSuccess(exit)) return { ok: true, value: exit.value };
    if (Cause.hasInterruptsOnly(exit.cause)) return yield* Effect.interrupt;
    return { ok: false, cause: exit.cause };
  });

  // Untraced wrapper: pure retry passes skip span creation so failing sections never cause a span storm.
  const executeRootPass = Effect.fnUntraced(function* (
    model: RootModel,
    toBuild: ReadonlySet<OpsSection>,
  ) {
    const rootThreadId = model.rootThreadId;
    const isRetryPass = [...toBuild].every((section) => model.sectionRetry.has(section));

    const runBody = Effect.gen(function* () {
      const failed = new Map<OpsSection, Cause.Cause<unknown>>();
      const recordOutcome = <A>(
        section: OpsSection,
        outcome: SectionOutcome<A> | undefined,
      ): A | undefined => {
        if (outcome === undefined) return undefined;
        if (outcome.ok) return outcome.value;
        failed.set(section, outcome.cause);
        return undefined;
      };

      const holdsOutcome = toBuild.has("holds")
        ? yield* runSection(rootThreadId, "holds", computeHolds(rootThreadId))
        : undefined;
      const holdsResult = recordOutcome("holds", holdsOutcome);
      const holdsTotalChanged =
        holdsResult !== undefined &&
        model.built.has("holds") &&
        model.sections.holds !== undefined &&
        model.sections.holds.total !== holdsResult.total;
      const buildSummary =
        toBuild.has("summary") ||
        (holdsTotalChanged && (model.interests.has("summary") || model.built.has("summary")));
      if (buildSummary) model.building.add("summary");

      const skip = Effect.undefined;
      const summaryHoldsTotal =
        holdsResult !== undefined
          ? holdsResult.total
          : model.built.has("holds") &&
              !model.dirty.has("holds") &&
              model.sections.holds !== undefined
            ? model.sections.holds.total
            : undefined;

      const runLists = Effect.gen(function* () {
        const wantTodos = toBuild.has("todos");
        const wantFlags = toBuild.has("flags");
        let todosHookFail: Cause.Cause<unknown> | null = null;
        let flagsHookFail: Cause.Cause<unknown> | null = null;
        if (options.onSectionBuild !== undefined) {
          if (wantTodos) {
            const exit = yield* Effect.exit(options.onSectionBuild(rootThreadId, "todos"));
            if (Exit.isFailure(exit)) {
              if (Cause.hasInterruptsOnly(exit.cause)) return yield* Effect.interrupt;
              todosHookFail = exit.cause;
            }
          }
          if (wantFlags) {
            const exit = yield* Effect.exit(options.onSectionBuild(rootThreadId, "flags"));
            if (Exit.isFailure(exit)) {
              if (Cause.hasInterruptsOnly(exit.cause)) return yield* Effect.interrupt;
              flagsHookFail = exit.cause;
            }
          }
        }
        const needTodos = wantTodos && todosHookFail === null;
        const needFlags = wantFlags && flagsHookFail === null;
        if (!needTodos && !needFlags) {
          return {
            todosHookFail,
            flagsHookFail,
            listsOutcome: null,
          };
        }
        const exit = yield* Effect.exit(
          todosAndFlags(rootThreadId, todoPerListLimit, todoRootLimit),
        );
        if (Exit.isSuccess(exit)) {
          return {
            todosHookFail,
            flagsHookFail,
            listsOutcome: { ok: true as const, value: exit.value },
          };
        }
        if (Cause.hasInterruptsOnly(exit.cause)) return yield* Effect.interrupt;
        return {
          todosHookFail,
          flagsHookFail,
          listsOutcome: { ok: false as const, cause: exit.cause },
        };
      });

      const built = yield* Effect.all(
        {
          mode: toBuild.has("mode")
            ? runSection(
                rootThreadId,
                "mode",
                Effect.all({
                  modeRow: store.getMode(rootThreadId),
                  promotionRow: store.getPromotion(rootThreadId),
                }),
              )
            : skip,
          tree: toBuild.has("tree")
            ? runSection(rootThreadId, "tree", readTreeSection(rootThreadId))
            : skip,
          summary: buildSummary
            ? runSection(rootThreadId, "summary", summaryOf(rootThreadId, summaryHoldsTotal))
            : skip,
          roles: toBuild.has("roles")
            ? runSection(rootThreadId, "roles", computeRootRoles(rootThreadId))
            : skip,
          burn: toBuild.has("burn")
            ? runSection(rootThreadId, "burn", treeBurn(rootThreadId))
            : skip,
          lists: toBuild.has("todos") || toBuild.has("flags") ? runLists : skip,
          achat: toBuild.has("achat")
            ? runSection(rootThreadId, "achat", readAChatInfo(rootThreadId))
            : skip,
          plan: toBuild.has("plan")
            ? runSection(rootThreadId, "plan", readPlanSection(rootThreadId))
            : skip,
          questions: toBuild.has("questions")
            ? runSection(rootThreadId, "questions", readQuestionsSection(rootThreadId))
            : skip,
        },
        { concurrency: 4 },
      );

      if (options.onAfterRootRead !== undefined)
        yield* options.onAfterRootRead(rootThreadId, toBuild);

      const modeValue = recordOutcome("mode", built.mode);
      const treeValue = recordOutcome("tree", built.tree);
      const summaryValue = recordOutcome("summary", built.summary);
      const rolesValue = recordOutcome("roles", built.roles);
      const burnValue = recordOutcome("burn", built.burn);
      const achatValue = recordOutcome("achat", built.achat);
      const planValue = recordOutcome("plan", built.plan);
      const questionsValue = recordOutcome("questions", built.questions);

      let todosLists:
        | {
            readonly todos: ReadonlyArray<TodoItem>;
            readonly undelivered: ReadonlyArray<UndeliveredUnpark>;
          }
        | undefined;
      let flagsLists: ReadonlyArray<FlagView> | undefined;
      if (built.lists !== undefined) {
        if (toBuild.has("todos")) {
          if (built.lists.todosHookFail !== null) failed.set("todos", built.lists.todosHookFail);
          else if (built.lists.listsOutcome !== null) {
            if (built.lists.listsOutcome.ok) todosLists = built.lists.listsOutcome.value;
            else failed.set("todos", built.lists.listsOutcome.cause);
          }
        }
        if (toBuild.has("flags")) {
          if (built.lists.flagsHookFail !== null) failed.set("flags", built.lists.flagsHookFail);
          else if (built.lists.listsOutcome !== null) {
            if (built.lists.listsOutcome.ok) flagsLists = built.lists.listsOutcome.value.flags;
            else failed.set("flags", built.lists.listsOutcome.cause);
          }
        }
      }

      const succeededCount =
        (modeValue !== undefined ? 1 : 0) +
        (holdsResult !== undefined ? 1 : 0) +
        (summaryValue !== undefined ? 1 : 0) +
        (treeValue !== undefined ? 1 : 0) +
        (rolesValue !== undefined ? 1 : 0) +
        (burnValue !== undefined ? 1 : 0) +
        (todosLists !== undefined ? 1 : 0) +
        (flagsLists !== undefined ? 1 : 0) +
        (achatValue !== undefined ? 1 : 0) +
        (planValue !== undefined ? 1 : 0) +
        (questionsValue !== undefined ? 1 : 0);

      let changed = false;
      let patchBytes = 0;

      if (succeededCount > 0) {
        model.passCount += 1;
        const cold = model.cold;
        const deltaFields: {
          mode?: ModeView;
          promotion?: PromotionView | null;
          summary?: Summary;
          tree?: ForkOrchTreePatch;
          roles?: RootRoles;
          burn?: TreeBurn;
          todos?: ForkOrchTodosPatch;
          undelivered?: ReadonlyArray<UndeliveredUnpark>;
          holds?: ForkOrchHoldsPatch;
          flags?: ForkOrchFlagsPatch;
          achat?: AChatBindingInfo | null;
          plan?: ForkOrchPlanPatch;
          questions?: ReadonlyArray<QuestionView>;
        } = {};

        const markSucceeded = (section: OpsSection) => {
          model.built.add(section);
          model.builtPass.set(section, model.passCount);
          model.sectionRetry.delete(section);
          model.sectionErrors.delete(section);
        };

        if (modeValue !== undefined) {
          const wasBuilt = model.built.has("mode");
          if (modeValue.modeRow !== null) {
            const nextMode = toModeView(modeValue.modeRow);
            const nextPromo =
              modeValue.promotionRow !== null ? toPromotionView(modeValue.promotionRow) : null;
            if (!wasBuilt || !deepEqual(model.sections.mode, nextMode)) {
              deltaFields.mode = nextMode;
            }
            if (wasBuilt) {
              if (!deepEqual(model.sections.promotion ?? null, nextPromo)) {
                deltaFields.promotion = nextPromo;
              }
            } else if (nextPromo !== null) {
              deltaFields.promotion = nextPromo;
            }
            model.sections.mode = nextMode;
            model.sections.promotion = nextPromo;
          }
          markSucceeded("mode");
        }

        if (holdsResult !== undefined) {
          const wasBuilt = model.built.has("holds");
          const patch = diffHolds(
            wasBuilt && model.sections.holds !== undefined ? model.sections.holds : EMPTY_HOLDS,
            holdsResult,
            !cold && !wasBuilt,
          );
          if (patch !== null) deltaFields.holds = patch;
          model.sections.holds = holdsResult;
          markSucceeded("holds");
        }

        let summaryChanged = false;
        if (summaryValue !== undefined) {
          const wasBuilt = model.built.has("summary");
          if (!wasBuilt || !deepEqual(model.sections.summary, summaryValue)) {
            deltaFields.summary = summaryValue;
            summaryChanged = true;
          }
          model.sections.summary = summaryValue;
          markSucceeded("summary");
        }

        if (treeValue !== undefined) {
          const wasBuilt = model.built.has("tree");
          const patch = diffTree(
            wasBuilt && model.sections.tree !== undefined ? model.sections.tree : [],
            treeValue.nodes,
            !cold && !wasBuilt,
          );
          if (patch !== null) deltaFields.tree = patch;
          model.sections.tree = treeValue.nodes;
          markSucceeded("tree");
        }

        if (rolesValue !== undefined) {
          const wasBuilt = model.built.has("roles");
          if (!wasBuilt || !deepEqual(model.sections.roles, rolesValue)) {
            deltaFields.roles = rolesValue;
          }
          model.sections.roles = rolesValue;
          markSucceeded("roles");
        }

        if (burnValue !== undefined) {
          const wasBuilt = model.built.has("burn");
          if (!wasBuilt || !sameBurnData(model.sections.burn, burnValue)) {
            deltaFields.burn = burnValue;
            model.sections.burn = burnValue;
          }
          markSucceeded("burn");
        }

        if (todosLists !== undefined) {
          const wasBuilt = model.built.has("todos");
          const patch = diffTodos(
            wasBuilt && model.sections.todos !== undefined ? model.sections.todos : [],
            todosLists.todos,
            !cold && !wasBuilt,
          );
          if (patch !== null) deltaFields.todos = patch;
          if (!wasBuilt || !deepEqual(model.sections.undelivered, todosLists.undelivered)) {
            deltaFields.undelivered = todosLists.undelivered;
          }
          model.sections.todos = todosLists.todos;
          model.sections.undelivered = todosLists.undelivered;
          markSucceeded("todos");
        }

        if (flagsLists !== undefined) {
          const wasBuilt = model.built.has("flags");
          const patch = diffFlags(
            wasBuilt && model.sections.flags !== undefined ? model.sections.flags : [],
            flagsLists,
            !cold && !wasBuilt,
          );
          if (patch !== null) deltaFields.flags = patch;
          model.sections.flags = flagsLists;
          markSucceeded("flags");
        }

        if (achatValue !== undefined) {
          const wasBuilt = model.built.has("achat");
          if (!wasBuilt || !deepEqual(model.sections.achat, achatValue)) {
            deltaFields.achat = achatValue;
          }
          model.sections.achat = achatValue;
          markSucceeded("achat");
        }

        if (planValue !== undefined) {
          const wasBuilt = model.built.has("plan");
          const patch = diffPlan(
            wasBuilt && model.sections.plan !== undefined ? model.sections.plan : emptyPlanView(),
            planValue,
            !cold && !wasBuilt,
          );
          if (patch !== null) deltaFields.plan = patch;
          model.sections.plan = planValue;
          markSucceeded("plan");
        }

        if (questionsValue !== undefined) {
          const wasBuilt = model.built.has("questions");
          if (!wasBuilt || !deepEqual(model.sections.questions, questionsValue)) {
            deltaFields.questions = questionsValue;
          }
          model.sections.questions = questionsValue;
          markSucceeded("questions");
        }

        if (cold) {
          model.cold = false;
        } else if (Object.keys(deltaFields).length > 0) {
          model.rev = bumpRev(model.rev);
          const delta: ForkOrchDelta = {
            _tag: "delta",
            rootThreadId: ThreadId.make(rootThreadId),
            rev: model.rev,
            ...deltaFields,
          };
          model.ring.push(delta);
          if (model.ring.length > ringSize) model.ring.shift();
          for (const sub of model.subscribers) sub.push(filterDelta(delta, sub.interests));
          changed = true;
          patchBytes = jsonBytes(delta);
        }

        if (summaryChanged || holdsTotalChanged) {
          markModesDirtySync({ summaryRoot: rootThreadId });
        }
        for (const sub of model.subscribers) sub.onUpdated();
      }

      if (failed.size > 0) {
        const now = yield* nowMs;
        for (const [section, cause] of failed) {
          model.dirty.add(section);
          model.sectionErrors.set(section, Cause.squash(cause));
          const prev = model.sectionRetry.get(section);
          const attempts = (prev?.attempts ?? 0) + 1;
          const logged = prev?.logged ?? false;
          model.sectionRetry.set(section, {
            attempts,
            nextRetryAtMs: now + retryDelayMs(attempts),
            logged: true,
          });
          for (const waiter of model.waiters) waiter.failedSections.add(section);
          if (!logged) {
            yield* Effect.logWarning("ForkOrchHub root section recompute failed.", {
              rootThreadId,
              section,
              cause: Cause.pretty(cause),
            });
          }
        }
      }

      if (!isRetryPass) {
        yield* Effect.annotateCurrentSpan({
          root: rootThreadId,
          dirty: [...toBuild].toSorted().join(","),
          nodes: model.sections.tree?.length ?? 0,
          changed,
          patchBytes,
        });
      }
    });

    return yield* (
      isRetryPass ? runBody : runBody.pipe(Effect.withSpan("ForkOrchHub.recompute"))
    ).pipe(Effect.provideContext(services));
  });

  const startRootLoopIfNeeded = Effect.fnUntraced(function* (model: RootModel) {
    const initialNowMs = yield* nowMs;
    if (model.inFlight !== null) return;
    if (computeNeededRootSections(model, initialNowMs).size === 0) return;
    const done = Deferred.makeUnsafe<void>();
    model.inFlight = done;
    const program = Effect.gen(function* () {
      for (;;) {
        const now = yield* nowMs;
        const toBuild = computeNeededRootSections(model, now);
        if (toBuild.size === 0) break;
        for (const section of toBuild) {
          model.dirty.delete(section);
          model.building.add(section);
        }
        yield* executeRootPass(model, toBuild).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              model.building.clear();
            }),
          ),
        );
      }
    }).pipe(
      Effect.ensuring(
        Effect.gen(function* () {
          model.building.clear();
          model.inFlight = null;
          Deferred.doneUnsafe(done, Exit.void);
          const now = yield* nowMs;
          if (computeNeededRootSections(model, now).size > 0) {
            pendingRoots.add(model.rootThreadId);
            Queue.offerUnsafe(dispatchWake, undefined);
          }
          yield* scheduleRootRetry(model);
        }),
      ),
    );
    yield* Effect.forkIn(program, hubScope);
  });

  const markDirtySync = (rootThreadId: string, sections: Iterable<OpsSection>): void => {
    const list = [...sections];
    if (list.length === 0) return;
    const model = roots.get(rootThreadId);
    if (model !== undefined) {
      for (const section of list) {
        model.dirty.add(section);
        // A fresh dirty ping retries right away without resetting failure logging or backoff attempts.
        const retry = model.sectionRetry.get(section);
        if (retry !== undefined) retry.nextRetryAtMs = 0;
      }
      if (model.inFlight === null && (model.interests.size > 0 || model.waiters.size > 0)) {
        pendingRoots.add(rootThreadId);
        Queue.offerUnsafe(dispatchWake, undefined);
      }
    }
    let modesSummary = false;
    let modesCooldowns = false;
    let modesFull = false;
    for (const section of list) {
      if (section === "summary") modesSummary = true;
      else if (section === "roles") modesCooldowns = true;
      else if (section === "mode") modesFull = true;
    }
    if (modesFull || modesSummary || modesCooldowns) {
      markModesDirtySync({
        ...(modesFull ? { full: true } : {}),
        ...(modesSummary ? { summaryRoot: rootThreadId } : {}),
        ...(modesCooldowns ? { cooldowns: true } : {}),
      });
    }
  };

  yield* Effect.forkScoped(
    Effect.forever(
      Queue.take(dispatchWake).pipe(
        Effect.andThen(
          Effect.gen(function* () {
            const rootIds = [...pendingRoots];
            pendingRoots.clear();
            for (const rootId of rootIds) {
              const model = roots.get(rootId);
              if (model !== undefined) yield* startRootLoopIfNeeded(model);
            }
            if (pendingModes) {
              pendingModes = false;
              yield* startModesLoopIfNeeded();
            }
          }),
        ),
      ),
    ),
  );

  const handleBusEvent = (event: Bus.BusEvent): void => {
    switch (event.type) {
      case "mode":
        markDirtySync(event.threadId, ["mode", "summary"]);
        markModesDirtySync({ full: true });
        return;
      case "members":
        markDirtySync(event.rootThreadId, ["tree", "holds", "summary"]);
        markModesDirtySync({ members: true });
        return;
      case "summary":
        markDirtySync(event.rootThreadId, ["summary"]);
        return;
      case "achat_revoked":
        markDirtySync(event.rootThreadId, ["achat", "summary"]);
        return;
      case "roles":
        if (event.rootThreadId === undefined) {
          for (const rootId of roots.keys()) markDirtySync(rootId, ["roles", "tree"]);
          markModesDirtySync({ roles: true, cooldowns: true });
        } else {
          markDirtySync(event.rootThreadId, ["roles", "tree"]);
        }
        return;
      case "ops": {
        const valid = toValidSections(event.sections);
        if (valid.length > 0) markDirtySync(event.rootThreadId, valid);
        return;
      }
    }
  };

  yield* Effect.acquireRelease(
    Effect.sync(() => Bus.addListener(handleBusEvent)),
    (unsubscribe) => Effect.sync(unsubscribe),
  );

  const resolveRootThreadId = Effect.fnUntraced(function* (viewerThreadId: string) {
    const membership =
      cachedMembership(viewerThreadId) ?? (yield* resolveMembership(viewerThreadId));
    if (membership === null) return null;
    const mode = yield* store.getMode(membership.rootThreadId);
    if (mode === null) return null;
    return membership.rootThreadId;
  });

  const ensureRootSections = Effect.fnUntraced(function* (
    model: RootModel,
    wanted: ReadonlySet<OpsSection>,
  ) {
    if (wanted.size === 0) {
      model.cold = false;
      return;
    }
    const minPass = new Map<OpsSection, number>();
    let needsWait = false;
    const passActive = model.building.size > 0;
    for (const section of wanted) {
      const isDirty = model.dirty.has(section);
      const isBuilding = model.building.has(section);
      const isUnbuilt = !model.built.has(section);
      if (isDirty) {
        minPass.set(section, model.passCount + (passActive ? 2 : 1));
        needsWait = true;
      } else if (isBuilding) {
        minPass.set(section, model.passCount + 1);
        needsWait = true;
      } else if (isUnbuilt) {
        minPass.set(section, model.passCount + (passActive ? 2 : 1));
        needsWait = true;
      }
    }
    if (!needsWait) return;

    const waiter: RootWaiter = { wanted, minPass, failedSections: new Set() };
    model.waiters.add(waiter);
    return yield* Effect.gen(function* () {
      for (;;) {
        let satisfied = true;
        for (const section of wanted) {
          const target = minPass.get(section) ?? 0;
          const have = model.builtPass.get(section) ?? 0;
          if (!model.built.has(section) || have < target) {
            satisfied = false;
            break;
          }
        }
        if (satisfied) return;
        for (const section of wanted) {
          if (waiter.failedSections.has(section)) {
            return yield* new ForkOrchHubError({
              operation: "snapshot",
              cause: model.sectionErrors.get(section) ?? new Error(`Section ${section} failed`),
            });
          }
        }
        if (model.inFlight === null) yield* startRootLoopIfNeeded(model);
        const inFlight = model.inFlight;
        if (inFlight === null) return;
        yield* Deferred.await(inFlight);
      }
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          model.waiters.delete(waiter);
        }),
      ),
    );
  });

  const ensureModes = Effect.fnUntraced(function* () {
    const dirty = hasModesDirty();
    if (modes.built && !dirty && !modes.building) return;
    const targetPass = modes.passCount + (modes.building && dirty ? 2 : 1);
    const waiter: ModesWaiter = { failed: false };
    modes.waiters.add(waiter);
    return yield* Effect.gen(function* () {
      for (;;) {
        if (modes.built && modes.passCount >= targetPass) return;
        if (waiter.failed) {
          return yield* new ForkOrchHubError({
            operation: "modesSnapshot",
            cause: modes.lastError ?? new Error("Modes recompute failed"),
          });
        }
        if (modes.inFlight === null) yield* startModesLoopIfNeeded();
        const inFlight = modes.inFlight;
        if (inFlight === null) return;
        yield* Deferred.await(inFlight);
      }
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          modes.waiters.delete(waiter);
        }),
      ),
    );
  });

  const currentModesSnapshotItem = (): ForkOrchModesSnapshot => ({
    _tag: "modesSnapshot",
    rev: modes.rev,
    roots: modes.state.roots,
    members: modes.state.members,
    roles: modes.state.roles,
    cooldowns: modes.state.cooldowns,
    truncated: modes.state.truncated,
  });

  const initialRootItemsFor = (
    rootThreadId: string,
    model: RootModel,
    group: GroupedRoot,
  ): Array<ForkOrchStreamItem> => {
    const afterRev = group.hasNoCursor ? undefined : group.afterRev;
    if (isRevInRing(afterRev, model.rev, model.ring, model.cold)) {
      const items: Array<ForkOrchStreamItem> = [];
      for (const delta of model.ring) {
        if (delta.rev > afterRev!) items.push(filterDelta(delta, group.interests));
      }
      return items;
    }
    return [
      {
        _tag: "snapshot",
        rootThreadId: ThreadId.make(rootThreadId),
        rev: model.rev,
        sections: pickSections(model.sections, group.interests),
      },
    ];
  };

  const initialModesItemsFor = (modesAfterRev: number | undefined): Array<ForkOrchStreamItem> => {
    if (isRevInRing(modesAfterRev, modes.rev, modes.ring, !modes.built)) {
      const items: Array<ForkOrchStreamItem> = [];
      for (const delta of modes.ring) {
        if (delta.rev > modesAfterRev!) items.push(delta);
      }
      return items;
    }
    return [currentModesSnapshotItem()];
  };

  const markDirty: ForkOrchHub["Service"]["markDirty"] = (rootThreadId, sections) =>
    Effect.sync(() => markDirtySync(rootThreadId, sections));

  const snapshot: ForkOrchHub["Service"]["snapshot"] = Effect.fn("ForkOrchHub.snapshot")(
    function* (viewerThreadId, sections) {
      const rootThreadId = yield* resolveRootThreadId(viewerThreadId).pipe(
        Effect.provideContext(services),
        Effect.mapError((cause) => new ForkOrchHubError({ operation: "snapshot", cause })),
      );
      if (rootThreadId === null) {
        return yield* new ForkOrchNotMemberError({ threadId: viewerThreadId });
      }
      const wanted = new Set(sections);
      const now = yield* nowMs;
      const model = getOrCreateRoot(rootThreadId, now);
      return yield* ensureRootSections(model, wanted).pipe(
        Effect.map((): OpsSnapshot => ({
          rootThreadId: ThreadId.make(rootThreadId),
          rev: model.rev,
          sections: pickSections(model.sections, wanted),
        })),
        Effect.ensuring(scheduleRootEviction(model)),
      );
    },
  );

  const modesSnapshot: ForkOrchHub["Service"]["modesSnapshot"] = Effect.gen(function* () {
    modes.lastAccessMs = yield* nowMs;
    return yield* ensureModes().pipe(
      Effect.map((): ModesResponse => ({
        version: ORCH_API_VERSION,
        roots: modes.state.roots,
        members: modes.state.members,
        roles: modes.state.roles,
        cooldowns: modes.state.cooldowns,
        truncated: modes.state.truncated,
      })),
      Effect.ensuring(scheduleModesEviction()),
    );
  }).pipe(Effect.withSpan("ForkOrchHub.modesSnapshot"));

  const subscribe: ForkOrchHub["Service"]["subscribe"] = (input) =>
    Stream.unwrap(
      Effect.gen(function* () {
        const mailbox: SubscriberMailbox = {
          maxBuffer: subscriberBufferSize,
          buffer: [],
          pendingInitRoots: new Map(),
          pendingInitModes: false,
          resyncRoots: new Set(),
          resyncModes: false,
          sentRev: new Map(),
          sentModesRev: undefined,
          closed: false,
          wake: yield* Queue.sliding<void>(1),
        };

        const wakeMailbox = (): void => {
          if (!mailbox.closed) Queue.offerUnsafe(mailbox.wake, undefined);
        };

        const pushRootDelta = (delta: ForkOrchDelta): void => {
          if (
            mailbox.closed ||
            mailbox.pendingInitRoots.has(delta.rootThreadId) ||
            mailbox.resyncRoots.has(delta.rootThreadId)
          ) {
            return;
          }
          if (mailbox.buffer.length >= mailbox.maxBuffer) {
            mailbox.resyncRoots.add(delta.rootThreadId);
            for (let i = mailbox.buffer.length - 1; i >= 0; i -= 1) {
              const queued = mailbox.buffer[i]!;
              if (
                (queued._tag === "delta" || queued._tag === "snapshot") &&
                queued.rootThreadId === delta.rootThreadId
              ) {
                mailbox.buffer.splice(i, 1);
              }
            }
            Queue.offerUnsafe(mailbox.wake, undefined);
            return;
          }
          mailbox.buffer.push(delta);
          Queue.offerUnsafe(mailbox.wake, undefined);
        };

        const pushModesDelta = (delta: ForkOrchModes): void => {
          if (mailbox.closed || mailbox.pendingInitModes || mailbox.resyncModes) return;
          if (mailbox.buffer.length >= mailbox.maxBuffer) {
            mailbox.resyncModes = true;
            for (let i = mailbox.buffer.length - 1; i >= 0; i -= 1) {
              const queued = mailbox.buffer[i]!;
              if (queued._tag === "modes" || queued._tag === "modesSnapshot") {
                mailbox.buffer.splice(i, 1);
              }
            }
            Queue.offerUnsafe(mailbox.wake, undefined);
            return;
          }
          mailbox.buffer.push(delta);
          Queue.offerUnsafe(mailbox.wake, undefined);
        };

        const boundItems: Array<ForkOrchBound> = [];
        const groupedRoots = new Map<string, GroupedRoot>();

        for (const entry of input.roots) {
          const resolved = yield* resolveRootThreadId(entry.threadId).pipe(
            Effect.provideContext(services),
            Effect.exit,
          );
          if (Exit.isFailure(resolved)) {
            if (Cause.hasInterruptsOnly(resolved.cause)) return yield* Effect.interrupt;
            if (!resolveFailureLogged.has(entry.threadId)) {
              resolveFailureLogged.add(entry.threadId);
              yield* Effect.logWarning(
                "ForkOrchHub could not resolve viewer membership; skipping.",
                {
                  threadId: entry.threadId,
                  cause: Cause.pretty(resolved.cause),
                },
              );
            }
            // Skip without emitting `bound: null`, which the client treats as "not in an orchestration".
            continue;
          }
          resolveFailureLogged.delete(entry.threadId);
          const rootThreadId = resolved.value;
          boundItems.push({
            _tag: "bound",
            threadId: entry.threadId,
            rootThreadId: rootThreadId === null ? null : ThreadId.make(rootThreadId),
          });
          if (rootThreadId === null) continue;
          let group = groupedRoots.get(rootThreadId);
          if (group === undefined) {
            group = {
              interests: new Set(entry.interests),
              afterRev: entry.afterRev,
              hasNoCursor: entry.afterRev === undefined,
            };
            groupedRoots.set(rootThreadId, group);
          } else {
            for (const section of entry.interests) group.interests.add(section);
            if (entry.afterRev === undefined) {
              group.hasNoCursor = true;
              group.afterRev = undefined;
            } else if (!group.hasNoCursor) {
              group.afterRev =
                group.afterRev === undefined
                  ? entry.afterRev
                  : Math.min(group.afterRev, entry.afterRev);
            }
          }
        }

        const rootInterests = new Map<string, ReadonlySet<OpsSection>>();
        const registeredRoots: Array<readonly [RootModel, RootSubscription]> = [];
        let registeredModes: ModesSubscription | null = null;

        // Register subscriptions BEFORE building initial snapshots so live deltas are never missed.
        yield* Effect.addFinalizer(() =>
          Effect.gen(function* () {
            const now = yield* nowMs;
            mailbox.closed = true;
            Queue.offerUnsafe(mailbox.wake, undefined);
            for (const [model, sub] of registeredRoots) {
              model.subscribers.delete(sub);
              model.lastAccessMs = now;
              recomputeInterests(model);
              if (model.subscribers.size === 0) {
                yield* cancelRetry(model);
                yield* scheduleRootEviction(model);
              } else {
                yield* scheduleRootRetry(model);
              }
            }
            if (registeredModes !== null) {
              modes.subscribers.delete(registeredModes);
              modes.lastAccessMs = now;
              if (modes.subscribers.size === 0) {
                yield* cancelRetry(modes);
                yield* scheduleModesEviction();
              }
            }
          }),
        );

        const now = yield* nowMs;
        for (const [rootThreadId, group] of groupedRoots) {
          const model = getOrCreateRoot(rootThreadId, now);
          yield* cancelEviction(model);
          const sub: RootSubscription = {
            interests: group.interests,
            push: pushRootDelta,
            onUpdated: () => {
              if (
                mailbox.pendingInitRoots.has(rootThreadId) ||
                mailbox.resyncRoots.has(rootThreadId)
              ) {
                wakeMailbox();
              }
            },
          };
          model.subscribers.add(sub);
          registeredRoots.push([model, sub]);
          rootInterests.set(rootThreadId, group.interests);
          recomputeInterests(model);
        }

        if (input.modes) {
          modes.lastAccessMs = now;
          yield* cancelEviction(modes);
          registeredModes = {
            push: pushModesDelta,
            onUpdated: () => {
              if (mailbox.pendingInitModes || mailbox.resyncModes) wakeMailbox();
            },
          };
          modes.subscribers.add(registeredModes);
        }

        const initialItems: Array<ForkOrchStreamItem> = [...boundItems];

        for (const [rootThreadId, group] of groupedRoots) {
          const model = roots.get(rootThreadId)!;
          const nowCheck = yield* nowMs;
          const inBackoff = [...group.interests].some((section) => {
            const retry = model.sectionRetry.get(section);
            return retry !== undefined && nowCheck < retry.nextRetryAtMs;
          });
          if (!inBackoff) {
            yield* ensureRootSections(model, group.interests).pipe(Effect.ignore);
          }
          if (hasAllBuilt(model, group.interests)) {
            initialItems.push(...initialRootItemsFor(rootThreadId, model, group));
            mailbox.sentRev.set(rootThreadId, model.rev);
          } else {
            mailbox.pendingInitRoots.set(rootThreadId, group);
            yield* scheduleRootRetry(model);
          }
        }

        if (input.modes) {
          const nowCheck = yield* nowMs;
          const modesInBackoff = modes.retryAttempts > 0 && nowCheck < modes.nextRetryAtMs;
          if (!modesInBackoff) {
            yield* ensureModes().pipe(Effect.ignore);
          }
          if (modes.built) {
            initialItems.push(...initialModesItemsFor(input.modesAfterRev));
            mailbox.sentModesRev = modes.rev;
          } else {
            mailbox.pendingInitModes = true;
            yield* scheduleModesRetry();
          }
        }

        const hasReadyPending = (): boolean => {
          for (const [rootId, group] of mailbox.pendingInitRoots) {
            const model = roots.get(rootId);
            if (model !== undefined && hasAllBuilt(model, group.interests)) return true;
          }
          for (const resyncRoot of mailbox.resyncRoots) {
            const interests = rootInterests.get(resyncRoot);
            const model = roots.get(resyncRoot);
            if (interests !== undefined && model !== undefined && hasAllBuilt(model, interests)) {
              return true;
            }
          }
          if (mailbox.pendingInitModes && modes.built) return true;
          if (mailbox.resyncModes && modes.built) return true;
          return false;
        };

        const pullNext = Effect.fnUntraced(function* (): Effect.fn.Return<
          ReadonlyArray<ForkOrchStreamItem>,
          ForkOrchStreamError
        > {
          for (;;) {
            if (mailbox.closed) return [];
            for (const [rootId, group] of mailbox.pendingInitRoots) {
              const model = roots.get(rootId);
              if (model === undefined || !hasAllBuilt(model, group.interests)) continue;
              mailbox.pendingInitRoots.delete(rootId);
              const items = initialRootItemsFor(rootId, model, group);
              mailbox.sentRev.set(rootId, model.rev);
              if (items.length > 0) return items;
            }
            for (const resyncRoot of mailbox.resyncRoots) {
              const interests = rootInterests.get(resyncRoot);
              if (interests === undefined) {
                mailbox.resyncRoots.delete(resyncRoot);
                continue;
              }
              const model = roots.get(resyncRoot);
              if (model === undefined || !hasAllBuilt(model, interests)) continue;
              mailbox.resyncRoots.delete(resyncRoot);
              const snap: ForkOrchSnapshot = {
                _tag: "snapshot",
                rootThreadId: ThreadId.make(resyncRoot),
                rev: model.rev,
                sections: pickSections(model.sections, interests),
              };
              mailbox.sentRev.set(resyncRoot, snap.rev);
              return [{ _tag: "resync", rootThreadId: snap.rootThreadId }, snap];
            }
            if (mailbox.pendingInitModes && modes.built) {
              mailbox.pendingInitModes = false;
              const items = initialModesItemsFor(input.modesAfterRev);
              mailbox.sentModesRev = modes.rev;
              if (items.length > 0) return items;
            }
            if (mailbox.resyncModes && modes.built) {
              mailbox.resyncModes = false;
              const snap = currentModesSnapshotItem();
              mailbox.sentModesRev = snap.rev;
              return [snap];
            }
            while (mailbox.buffer.length > 0) {
              const item = mailbox.buffer.shift()!;
              if (item._tag === "delta") {
                const sent = mailbox.sentRev.get(item.rootThreadId);
                if (
                  (sent !== undefined && item.rev <= sent) ||
                  mailbox.pendingInitRoots.has(item.rootThreadId) ||
                  mailbox.resyncRoots.has(item.rootThreadId)
                ) {
                  continue;
                }
                if (sent !== undefined && item.rev !== sent + 1) {
                  mailbox.resyncRoots.add(item.rootThreadId);
                  break;
                }
                mailbox.sentRev.set(item.rootThreadId, item.rev);
                return [item];
              }
              if (item._tag === "modes") {
                if (
                  (mailbox.sentModesRev !== undefined && item.rev <= mailbox.sentModesRev) ||
                  mailbox.pendingInitModes ||
                  mailbox.resyncModes
                ) {
                  continue;
                }
                if (mailbox.sentModesRev !== undefined && item.rev !== mailbox.sentModesRev + 1) {
                  mailbox.resyncModes = true;
                  break;
                }
                mailbox.sentModesRev = item.rev;
                return [item];
              }
              return [item];
            }
            if (hasReadyPending()) continue;
            yield* Queue.take(mailbox.wake);
          }
        });

        const live = Stream.unfold(
          undefined,
          Effect.fnUntraced(function* () {
            const batch = yield* pullNext();
            if (batch.length === 0) return;
            return [batch, undefined] as const;
          }),
        ).pipe(Stream.flattenIterable);

        return Stream.fromIterable(initialItems).pipe(Stream.concat(live));
      }),
    );

  return ForkOrchHub.of({
    markDirty,
    snapshot,
    modesSnapshot,
    subscribe,
  });
});

export const layer = Layer.effect(ForkOrchHub, make());

export const makeLayer = (options?: ForkOrchHubOptions) => Layer.effect(ForkOrchHub, make(options));

/** One memoized hub shared across WS RPC, fork HTTP routes, daemons and MCP. */
export const serverLayer = layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      storeLayer,
      workflowsStoreLayer,
      ProviderAdapterRegistry.layerFromProviderInstanceRegistry,
    ),
  ),
);
