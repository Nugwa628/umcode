import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import type {
  ForkOrchDelta,
  ForkOrchModes,
  ForkOrchModesSnapshot,
  ForkOrchSnapshot,
  ForkOrchStreamItem,
  ForkOrchSubscribeInput,
} from "@t3tools/contracts/fork/orchestrationStream";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import { readyModes, sameMember, sameRole, sameRoot, type ReadyModes } from "./client";
import { forkOrchTransport, type ForkOrchTransport } from "./opsTransport";
import type {
  PlanDecisionId,
  PlanEdgeView,
  PlanFindingId,
  PlanHeader,
  PlanNodeId,
  PlanView,
  DecisionView,
  FindingView,
  PlanNodeView,
} from "./planWire";
import type {
  AChatBindingInfo,
  FlagView,
  HoldItem,
  HoldsView,
  ModeView,
  OpsSection,
  OpsTreeNode,
  PromotionView,
  QuestionView,
  RootEntry,
  RootRoles,
  Summary,
  TodoItem,
  TreeBurn,
  UndeliveredUnpark,
} from "./wire";

export interface TreeState {
  readonly nodes: ReadonlyMap<ThreadId, OpsTreeNode>;
  readonly order: ReadonlyArray<ThreadId>;
  readonly list: ReadonlyArray<OpsTreeNode>;
}

export interface TodosState {
  readonly items: ReadonlyMap<string, TodoItem>;
  readonly list: ReadonlyArray<TodoItem>;
}

export interface HoldsState {
  readonly items: ReadonlyMap<string, HoldItem>;
  readonly order: ReadonlyArray<string>;
  readonly view: HoldsView;
}

export interface PlanSectionState {
  readonly nodes: ReadonlyMap<PlanNodeId, PlanNodeView>;
  readonly findings: ReadonlyMap<PlanFindingId, FindingView>;
  readonly decisions: ReadonlyMap<PlanDecisionId, DecisionView>;
  readonly view: PlanView;
}

export interface RootSections {
  readonly mode: ModeView | undefined;
  readonly promotion: PromotionView | undefined;
  readonly summary: Summary | undefined;
  readonly tree: TreeState | undefined;
  readonly roles: RootRoles | undefined;
  readonly burn: TreeBurn | undefined;
  readonly todos: TodosState | undefined;
  readonly undelivered: ReadonlyArray<UndeliveredUnpark> | undefined;
  readonly holds: HoldsState | undefined;
  readonly flags: ReadonlyArray<FlagView> | undefined;
  readonly achat: AChatBindingInfo | null | undefined;
  readonly plan: PlanSectionState | undefined;
  readonly questions: ReadonlyArray<QuestionView> | undefined;
}

/** One root's state: the revision cursor and every section, replaced together. */
export interface RootOpsState extends RootSections {
  readonly rootThreadId: ThreadId;
  readonly rev: number;
}

const EMPTY_SECTIONS: RootSections = {
  mode: undefined,
  promotion: undefined,
  summary: undefined,
  tree: undefined,
  roles: undefined,
  burn: undefined,
  todos: undefined,
  undelivered: undefined,
  holds: undefined,
  flags: undefined,
  achat: undefined,
  plan: undefined,
  questions: undefined,
};

const SECTION_KEYS = Object.keys(EMPTY_SECTIONS) as ReadonlyArray<keyof RootSections>;

const SECTION_FIELDS: Record<OpsSection, ReadonlyArray<keyof RootSections>> = {
  mode: ["mode", "promotion"],
  summary: ["summary"],
  tree: ["tree"],
  roles: ["roles"],
  burn: ["burn"],
  todos: ["todos", "undelivered"],
  holds: ["holds"],
  flags: ["flags"],
  achat: ["achat"],
  plan: ["plan"],
  questions: ["questions"],
};

const isSectionHeld = (root: RootOpsState, section: OpsSection) =>
  root[SECTION_FIELDS[section][0]!] !== undefined;

const keep = <A>(held: A | undefined, next: A): A =>
  held !== undefined && Equal.equals(held, next) ? held : next;

const sameList = <A>(a: ReadonlyArray<A>, b: ReadonlyArray<A>) =>
  a.length === b.length && a.every((entry, index) => entry === b[index]);

const keepList = <A>(
  held: ReadonlyArray<A> | undefined,
  next: ReadonlyArray<A>,
): ReadonlyArray<A> => (held !== undefined && sameList(held, next) ? held : next);

const keepEntries = <K, A>(
  held: ReadonlyMap<K, A> | undefined,
  entries: ReadonlyArray<A>,
  key: (entry: A) => K,
): Map<K, A> => new Map(entries.map((entry) => [key(entry), keep(held?.get(key(entry)), entry)]));

const consistent = <K>(order: ReadonlyArray<K>, items: ReadonlyMap<K, unknown>) =>
  order.length === items.size && order.every((id) => items.has(id));

// Without splices, appended keys keep upsert order and the previous order loses removed keys; a splice that overruns the order it indexes is a corrupt base (null).
const patchedOrder = <K, A>(
  held: ReadonlyArray<K>,
  splices:
    | ReadonlyArray<{
        readonly at: number;
        readonly remove: number;
        readonly insert: ReadonlyArray<K>;
      }>
    | undefined,
  previous: ReadonlyMap<K, A>,
  next: ReadonlyMap<K, A>,
): ReadonlyArray<K> | null => {
  if (splices === undefined) {
    const appended = [...next.keys()].filter((id) => !previous.has(id));
    return keepList(held, [...held.filter((id) => next.has(id)), ...appended]);
  }
  let order = held;
  for (const splice of splices) {
    if (splice.at < 0 || splice.remove < 0 || splice.at + splice.remove > order.length) {
      return null;
    }
    order = order.toSpliced(splice.at, splice.remove, ...splice.insert);
  }
  return keepList(held, order);
};

const buildTree = (
  held: TreeState | undefined,
  nodes: Map<ThreadId, OpsTreeNode>,
  order: ReadonlyArray<ThreadId>,
): TreeState | null => {
  if (!consistent(order, nodes)) return null;
  const list = keepList(
    held?.list,
    order.map((id) => nodes.get(id)!),
  );
  if (held !== undefined && list === held.list && order === held.order) return held;
  return { nodes, order, list };
};

const treeFromList = (held: TreeState | undefined, list: ReadonlyArray<OpsTreeNode>): TreeState => {
  const nodes = keepEntries(held?.nodes, list, (node) => node.threadId);
  return buildTree(held, nodes, keepList(held?.order, [...nodes.keys()]))!;
};

const patchTree = (held: TreeState, patch: ForkOrchDelta["tree"] & {}): TreeState | null => {
  const nodes = new Map(held.nodes);
  for (const node of patch.upsert)
    nodes.set(node.threadId, keep(held.nodes.get(node.threadId), node));
  for (const id of patch.remove) nodes.delete(id);
  const order = patchedOrder(held.order, patch.orderSplices, held.nodes, nodes);
  return order === null ? null : buildTree(held, nodes, order);
};

const todoKey = (todo: { readonly threadId: string; readonly id: string }) =>
  `${todo.threadId}\u0000${todo.id}`;

const buildTodos = (held: TodosState | undefined, items: Map<string, TodoItem>): TodosState => {
  const list = keepList(held?.list, [...items.values()]);
  return held !== undefined && list === held.list ? held : { items, list };
};

const todosFromList = (held: TodosState | undefined, list: ReadonlyArray<TodoItem>) =>
  buildTodos(held, keepEntries(held?.items, list, todoKey));

const patchTodos = (held: TodosState, patch: NonNullable<ForkOrchDelta["todos"]>): TodosState => {
  const items = new Map(held.items);
  for (const key of patch.remove) items.delete(todoKey(key));
  for (const todo of patch.upsert)
    items.set(todoKey(todo), keep(held.items.get(todoKey(todo)), todo));
  return buildTodos(held, items);
};

const buildHolds = (
  held: HoldsState | undefined,
  total: number,
  items: Map<string, HoldItem>,
  order: ReadonlyArray<string>,
): HoldsState | null => {
  if (!consistent(order, items)) return null;
  const inSection = (section: HoldItem["section"]) =>
    order.map((id) => items.get(id)!).filter((item) => item.section === section);
  const running = keepList(held?.view.running, inSection("running"));
  const waiting = keepList(held?.view.waiting, inSection("waiting"));
  const sameView =
    held !== undefined &&
    held.view.total === total &&
    held.view.running === running &&
    held.view.waiting === waiting;
  const keptOrder = keepList(held?.order, order);
  if (sameView && keptOrder === held.order) return held;
  return { items, order: keptOrder, view: sameView ? held.view : { total, running, waiting } };
};

const holdsFromView = (held: HoldsState | undefined, view: HoldsView) => {
  const all = [...view.running, ...view.waiting];
  const items = keepEntries(held?.items, all, (item) => item.id);
  return buildHolds(held, view.total, items, [...items.keys()])!;
};

const patchHolds = (held: HoldsState, patch: NonNullable<ForkOrchDelta["holds"]>) => {
  const items = new Map(held.items);
  for (const item of patch.upsert) items.set(item.id, keep(held.items.get(item.id), item));
  for (const id of patch.remove) items.delete(id);
  const order = patchedOrder(held.order, patch.orderSplices, held.items, items);
  return order === null ? null : buildHolds(held, patch.total, items, order);
};

const flagKey = (flag: {
  readonly threadId: string;
  readonly kind: string;
  readonly episode: string;
}) => `${flag.threadId}\u0000${flag.kind}\u0000${flag.episode}`;

// Upserts replace in place and new keys append, matching how the server lists open flags by raise time.
const patchFlags = (
  held: ReadonlyArray<FlagView>,
  patch: NonNullable<ForkOrchDelta["flags"]>,
): ReadonlyArray<FlagView> => {
  const removed = new Set(patch.remove.map(flagKey));
  const upserts = new Map(patch.upsert.map((flag) => [flagKey(flag), flag] as const));
  const seen = new Set<string>();
  const next: Array<FlagView> = [];
  for (const flag of held) {
    const key = flagKey(flag);
    if (removed.has(key)) continue;
    seen.add(key);
    const upserted = upserts.get(key);
    next.push(upserted === undefined ? flag : keep(flag, upserted));
  }
  for (const [key, flag] of upserts) if (!seen.has(key) && !removed.has(key)) next.push(flag);
  return keepList(held, next);
};

const planSectionFromView = (
  held: PlanSectionState | undefined,
  view: PlanView,
): PlanSectionState =>
  buildPlan(held, {
    plan: view.plan,
    nodes: keepEntries(held?.nodes, view.nodes, (node) => node.nodeId),
    edges: view.edges,
    findings: keepEntries(held?.findings, view.findings, (finding) => finding.findingId),
    decisions: keepEntries(held?.decisions, view.decisions, (decision) => decision.decisionId),
    gate: view.gate,
    counts: view.counts,
  });

const buildPlan = (
  held: PlanSectionState | undefined,
  parts: {
    readonly plan: PlanHeader | null;
    readonly nodes: Map<PlanNodeId, PlanNodeView>;
    readonly edges: ReadonlyArray<PlanEdgeView>;
    readonly findings: Map<PlanFindingId, FindingView>;
    readonly decisions: Map<PlanDecisionId, DecisionView>;
    readonly gate: PlanView["gate"];
    readonly counts: PlanView["counts"];
  },
): PlanSectionState => {
  const before = held?.view;
  const view: PlanView = {
    plan: parts.plan === null ? null : keep(before?.plan ?? undefined, parts.plan),
    nodes: keepList(before?.nodes, [...parts.nodes.values()]),
    edges: keep(before?.edges, parts.edges),
    findings: keepList(before?.findings, [...parts.findings.values()]),
    decisions: keepList(before?.decisions, [...parts.decisions.values()]),
    gate: keep(before?.gate, parts.gate),
    counts: keep(before?.counts, parts.counts),
  };
  const same =
    before !== undefined &&
    (Object.keys(view) as ReadonlyArray<keyof PlanView>).every((key) => view[key] === before[key]);
  return held !== undefined && same
    ? held
    : { nodes: parts.nodes, findings: parts.findings, decisions: parts.decisions, view };
};

const patchPlan = (
  held: PlanSectionState,
  patch: NonNullable<ForkOrchDelta["plan"]>,
): PlanSectionState => {
  const keyed = <K, A>(
    previous: ReadonlyMap<K, A>,
    keyedPatch:
      | { readonly upsert: ReadonlyArray<A>; readonly remove: ReadonlyArray<K> }
      | undefined,
    key: (entry: A) => K,
  ) => {
    if (keyedPatch === undefined) return new Map(previous);
    const next = new Map(previous);
    for (const entry of keyedPatch.upsert)
      next.set(key(entry), keep(previous.get(key(entry)), entry));
    for (const id of keyedPatch.remove) next.delete(id);
    return next;
  };
  const view = held.view;
  return buildPlan(held, {
    plan: patch.plan === undefined ? view.plan : patch.plan,
    nodes: keyed(held.nodes, patch.nodes, (node) => node.nodeId),
    edges: patch.edges ?? view.edges,
    findings: keyed(held.findings, patch.findings, (finding) => finding.findingId),
    decisions: keyed(held.decisions, patch.decisions, (decision) => decision.decisionId),
    gate: patch.gate ?? view.gate,
    counts: patch.counts ?? view.counts,
  });
};

const settle = (held: RootOpsState | undefined, next: RootOpsState): RootOpsState => {
  if (held === undefined) return next;
  const same = SECTION_KEYS.every((key) => held[key] === next[key]);
  if (same) return held.rev === next.rev ? held : { ...held, rev: next.rev };
  return next;
};

export const rootFromSnapshot = (
  snapshot: ForkOrchSnapshot,
  held: RootOpsState | undefined,
): RootOpsState => {
  const s = snapshot.sections;
  return settle(held, {
    rootThreadId: snapshot.rootThreadId,
    rev: snapshot.rev,
    mode: s.mode === undefined ? undefined : keep(held?.mode, s.mode),
    promotion: s.promotion === undefined ? undefined : keep(held?.promotion, s.promotion),
    summary: s.summary === undefined ? undefined : keep(held?.summary, s.summary),
    tree: s.tree === undefined ? undefined : treeFromList(held?.tree, s.tree),
    roles: s.roles === undefined ? undefined : keep(held?.roles, s.roles),
    burn: s.burn === undefined ? undefined : keep(held?.burn, s.burn),
    todos: s.todos === undefined ? undefined : todosFromList(held?.todos, s.todos),
    undelivered: s.undelivered === undefined ? undefined : keep(held?.undelivered, s.undelivered),
    holds: s.holds === undefined ? undefined : holdsFromView(held?.holds, s.holds),
    flags: s.flags === undefined ? undefined : keep(held?.flags, s.flags),
    achat:
      s.achat === undefined
        ? undefined
        : s.achat === null
          ? null
          : keep(held?.achat ?? undefined, s.achat),
    plan: s.plan === undefined ? undefined : planSectionFromView(held?.plan, s.plan),
    questions: s.questions === undefined ? undefined : keep(held?.questions, s.questions),
  });
};

/** `null` when the patch cannot apply to the held state, so the caller takes a fresh snapshot. */
export const applyDelta = (
  held: RootOpsState,
  delta: ForkOrchDelta,
): { readonly state: RootOpsState; readonly changed: boolean } | null => {
  let unappliable = false;
  // A keyed patch needs the base it was cut against; without one, or when it is inconsistent, the root takes a snapshot.
  const patched = <S, P>(
    base: S | undefined,
    patch: P | undefined,
    apply: (base: S, patch: P) => S | null,
  ) => {
    if (patch === undefined) return base;
    const next = base === undefined ? null : apply(base, patch);
    if (next === null) unappliable = true;
    return next ?? base;
  };
  const tree = patched(held.tree, delta.tree, patchTree);
  const todos = patched(held.todos, delta.todos, patchTodos);
  const holds = patched(held.holds, delta.holds, patchHolds);
  const plan = patched(held.plan, delta.plan, patchPlan);
  const flags = patched(held.flags, delta.flags, patchFlags);
  if (unappliable) return null;
  const next: RootOpsState = {
    rootThreadId: held.rootThreadId,
    rev: delta.rev,
    mode: delta.mode === undefined ? held.mode : keep(held.mode, delta.mode),
    promotion:
      delta.promotion === undefined
        ? held.promotion
        : delta.promotion === null
          ? undefined
          : keep(held.promotion, delta.promotion),
    summary: delta.summary === undefined ? held.summary : keep(held.summary, delta.summary),
    tree,
    roles: delta.roles === undefined ? held.roles : keep(held.roles, delta.roles),
    burn: delta.burn === undefined ? held.burn : keep(held.burn, delta.burn),
    todos,
    undelivered:
      delta.undelivered === undefined
        ? held.undelivered
        : keep(held.undelivered, delta.undelivered),
    holds,
    flags,
    achat:
      delta.achat === undefined
        ? held.achat
        : delta.achat === null
          ? null
          : keep(held.achat ?? undefined, delta.achat),
    plan,
    questions:
      delta.questions === undefined ? held.questions : keep(held.questions, delta.questions),
  };
  const state = settle(held, next);
  return { state, changed: SECTION_KEYS.some((key) => state[key] !== held[key]) };
};

const applyModesSnapshot = (
  held: ReadyModes | null,
  snapshot: ForkOrchModesSnapshot,
): ReadyModes => {
  const next = readyModes(
    {
      roots: snapshot.roots,
      members: snapshot.members,
      roles: snapshot.roles,
      cooldowns: snapshot.cooldowns,
      truncated: snapshot.truncated,
    },
    held,
  );
  const added = held !== null && [...next.roots.keys()].some((id) => !held.roots.has(id));
  const sameAll =
    held !== null &&
    !added &&
    next.truncated === held.truncated &&
    next.cooldowns === held.cooldowns &&
    next.roots.size === held.roots.size &&
    next.members.size === held.members.size &&
    next.roles.size === held.roles.size &&
    [...next.roots].every(([id, root]) => held.roots.get(id) === root) &&
    [...next.members].every(([id, member]) => held.members.get(id) === member) &&
    [...next.roles].every(([slug, role]) => held.roles.get(slug) === role);
  if (sameAll) return held;
  return added ? { ...next, epoch: next.epoch + 1 } : next;
};

/** `held` itself when the delta changes nothing. */
export const applyModes = (held: ReadyModes, delta: ForkOrchModes): ReadyModes => {
  let roots = held.roots;
  let members = held.members;
  let roles = held.roles;
  let epoch = held.epoch;
  let memberEpochs = held.memberEpochs;
  if (delta.roots !== undefined) {
    const next = new Map(held.roots);
    for (const root of delta.roots.upsert) {
      const old = held.roots.get(root.threadId);
      if (old === undefined) epoch += 1;
      next.set(root.threadId, old !== undefined && sameRoot(old, root) ? old : root);
    }
    for (const id of delta.roots.remove) next.delete(id);
    roots = next;
  }
  if (delta.members !== undefined) {
    const next = new Map(held.members);
    const bumped = new Map(held.memberEpochs);
    const bump = (id: string) => bumped.set(id, (bumped.get(id) ?? 0) + 1);
    for (const member of delta.members.upsert) {
      const old = held.members.get(member.threadId);
      if (old !== undefined && sameMember(old, member)) continue;
      next.set(member.threadId, member);
      bump(member.threadId);
    }
    for (const id of delta.members.remove) {
      if (next.delete(id)) bump(id);
    }
    members = next;
    memberEpochs = bumped;
  }
  if (delta.roles !== undefined) {
    const next = new Map(
      delta.roles.map((role) => {
        const old = held.roles.get(role.slug);
        return [role.slug, old !== undefined && sameRole(old, role) ? old : role] as const;
      }),
    );
    const same =
      next.size === held.roles.size &&
      [...next].every(([slug, role]) => held.roles.get(slug) === role);
    roles = same ? held.roles : next;
  }
  if (delta.summaries !== undefined) {
    let touched: Map<string, RootEntry> | null = null;
    for (const { threadId, summary } of delta.summaries) {
      const root = (touched ?? roots).get(threadId);
      if (root === undefined || Equal.equals(root.summary, summary)) continue;
      touched ??= new Map(roots);
      touched.set(threadId, { ...root, summary });
    }
    if (touched !== null) roots = touched;
  }
  const cooldowns =
    delta.cooldowns === undefined || Equal.equals(held.cooldowns, delta.cooldowns)
      ? held.cooldowns
      : delta.cooldowns;
  const truncated = delta.truncated ?? held.truncated;
  const unchanged =
    roots === held.roots &&
    members === held.members &&
    roles === held.roles &&
    cooldowns === held.cooldowns &&
    truncated === held.truncated;
  if (unchanged) return held;
  // Summary and key-only patches that equal what is held keep the Map identity too.
  const keptRoots =
    roots !== held.roots &&
    roots.size === held.roots.size &&
    [...roots].every(([id, root]) => held.roots.get(id) === root)
      ? held.roots
      : roots;
  const keptMembers =
    members !== held.members &&
    members.size === held.members.size &&
    [...members].every(([id, member]) => held.members.get(id) === member)
      ? held.members
      : members;
  if (
    keptRoots === held.roots &&
    keptMembers === held.members &&
    roles === held.roles &&
    cooldowns === held.cooldowns &&
    truncated === held.truncated &&
    epoch === held.epoch &&
    memberEpochs === held.memberEpochs
  ) {
    return held;
  }
  return {
    ...held,
    roots: keptRoots,
    members: keptMembers,
    roles,
    cooldowns,
    truncated,
    epoch,
    memberEpochs,
  };
};

/** The viewer's own list first, then the root's, then the rest, each in the order the root holds them. */
export const orderTodosForViewer = (
  todos: ReadonlyArray<TodoItem>,
  viewerThreadId: string,
  rootThreadId: string,
): ReadonlyArray<TodoItem> => {
  const rank = (todo: TodoItem) =>
    todo.threadId === viewerThreadId ? 0 : todo.threadId === rootThreadId ? 1 : 2;
  const ranked = todos.map((todo) => [rank(todo), todo] as const);
  if (ranked.every(([value], index) => index === 0 || ranked[index - 1]![0] <= value)) return todos;
  return [0, 1, 2].flatMap((value) =>
    ranked.filter(([entry]) => entry === value).map(([, todo]) => todo),
  );
};

export type OpsConnection = "idle" | "connecting" | "live" | "offline" | "unsupported";

export interface ModesSlice {
  readonly rev: number;
  readonly ready: ReadyModes;
}

export interface OpsStoreState {
  readonly connection: OpsConnection;
  readonly bound: ReadonlyMap<ThreadId, ThreadId | null>;
  readonly roots: ReadonlyMap<ThreadId, RootOpsState>;
  readonly modes: ModesSlice | null;
  readonly fronts: ReadonlyMap<ThreadId, number>;
}

const INITIAL_STATE: OpsStoreState = {
  connection: "idle",
  bound: new Map(),
  roots: new Map(),
  modes: null,
  fronts: new Map(),
};

export const rootOf = (state: OpsStoreState, viewer: ThreadId): RootOpsState | undefined => {
  const root = state.bound.get(viewer);
  return root === undefined || root === null ? undefined : state.roots.get(root);
};

interface ViewerInterest {
  refs: number;
  readonly sections: Map<OpsSection, number>;
  readonly grace: Map<OpsSection, ReturnType<typeof setTimeout>>;
}

const viewerSections = (interest: ViewerInterest): Array<OpsSection> => [
  ...interest.sections.keys(),
  ...interest.grace.keys(),
];

const release = <K>(counts: Map<K, number>, key: K) => {
  const left = (counts.get(key) ?? 1) - 1;
  if (left <= 0) counts.delete(key);
  else counts.set(key, left);
};

export interface OpsStore {
  readonly getState: () => OpsStoreState;
  readonly subscribe: (listener: () => void) => () => void;
  /** Registers `viewer` (and its sections) in the one subscription; returns the idempotent release. */
  readonly acquire: (viewer: ThreadId, sections: ReadonlyArray<OpsSection>) => () => void;
  readonly acquireModes: () => () => void;
  readonly acquireFronts: (threadId: ThreadId) => () => void;
  /** Revisions announced for a thread while the stream is held; the current one first once known. */
  readonly frontsRevisions: (threadId: ThreadId) => Stream.Stream<number>;
}

// Matches FORK_ORCH_SUBSCRIBE_LIST_LIMIT in orchestrationStream.ts.
const SUBSCRIBE_LIST_LIMIT = 64;
export const SECTION_GRACE_MS = 30_000;

const isErrorTag = (error: unknown, tag: string) =>
  typeof error === "object" && error !== null && "_tag" in error && error._tag === tag;

interface ManagedOpsStore extends OpsStore {
  readonly reset: (restart: boolean) => boolean;
}

function createManagedOpsStore(options: {
  readonly environmentId: EnvironmentId;
  readonly transport?: ForkOrchTransport;
  readonly sectionGraceMs?: number;
}): ManagedOpsStore {
  const transport = options.transport ?? forkOrchTransport;
  const sectionGraceMs = options.sectionGraceMs ?? SECTION_GRACE_MS;
  let state = INITIAL_STATE;
  const listeners = new Set<() => void>();
  const viewers = new Map<ThreadId, ViewerInterest>();
  const fronts = new Map<ThreadId, number>();
  let modesRefs = 0;
  let activeSignature = "";
  let scheduled = false;
  let generation = 0;
  let interrupt: (() => void) | null = null;
  let resubscribeQueue: Queue.Queue<void> | null = null;
  let resubscribePending = false;
  let currentInput: ForkOrchSubscribeInput | null = null;
  let loggedRootsCap = false;
  let loggedFrontsCap = false;
  const snapshotRoots = new Set<ThreadId>();
  let modesNeedSnapshot = false;

  const commit = (next: OpsStoreState, notify: boolean) => {
    state = next;
    if (notify) for (const listener of listeners) listener();
  };

  const hasInterest = () => viewers.size > 0 || modesRefs > 0 || fronts.size > 0;

  const cappedViewers = () => [...viewers].slice(0, SUBSCRIBE_LIST_LIMIT);
  const cappedFronts = () => [...fronts.keys()].slice(0, SUBSCRIBE_LIST_LIMIT);

  const signature = () =>
    JSON.stringify([
      cappedViewers()
        .map(([id, v]) => [id, viewerSections(v).sort()])
        .sort(),
      modesRefs > 0,
      cappedFronts().sort(),
    ]);

  const buildInput = (): ForkOrchSubscribeInput => {
    if (viewers.size > SUBSCRIBE_LIST_LIMIT && !loggedRootsCap) {
      loggedRootsCap = true;
      console.warn("Fork ops subscribe root list exceeded cap; dropping excess interests.", {
        limit: SUBSCRIBE_LIST_LIMIT,
        requested: viewers.size,
      });
    }
    if (fronts.size > SUBSCRIBE_LIST_LIMIT && !loggedFrontsCap) {
      loggedFrontsCap = true;
      console.warn("Fork ops subscribe fronts list exceeded cap; dropping excess interests.", {
        limit: SUBSCRIBE_LIST_LIMIT,
        requested: fronts.size,
      });
    }
    const frontsIds = cappedFronts();
    const built: ForkOrchSubscribeInput = {
      roots: cappedViewers().map(([threadId, viewer]) => {
        const interests = viewerSections(viewer);
        const root = rootOf(state, threadId);
        const resumable =
          root !== undefined &&
          !snapshotRoots.has(root.rootThreadId) &&
          interests.every((section) => isSectionHeld(root, section));
        return { threadId, interests, ...(resumable ? { afterRev: root.rev } : {}) };
      }),
      modes: modesRefs > 0,
      ...(modesRefs > 0 && state.modes !== null && !modesNeedSnapshot
        ? { modesAfterRev: state.modes.rev }
        : {}),
      ...(frontsIds.length > 0 ? { frontsThreadIds: frontsIds } : {}),
    };
    resubscribePending = false;
    currentInput = built;
    return built;
  };

  // Sections nobody wants stop receiving deltas, so a later resume from the held rev would skip their changes.
  const prune = () => {
    const needed = new Map<ThreadId, Set<OpsSection>>();
    for (const [viewer, interest] of cappedViewers()) {
      const root = state.bound.get(viewer);
      if (root === undefined || root === null) continue;
      const sections = needed.get(root) ?? new Set<OpsSection>();
      for (const section of viewerSections(interest)) sections.add(section);
      needed.set(root, sections);
    }
    let roots: Map<ThreadId, RootOpsState> | null = null;
    for (const [rootId, held] of state.roots) {
      const wanted = needed.get(rootId);
      if (wanted === undefined) {
        roots ??= new Map(state.roots);
        roots.delete(rootId);
        snapshotRoots.delete(rootId);
        continue;
      }
      let trimmed: RootOpsState | null = null;
      for (const section of Object.keys(SECTION_FIELDS) as ReadonlyArray<OpsSection>) {
        if (wanted.has(section) || !isSectionHeld(trimmed ?? held, section)) continue;
        trimmed = {
          ...(trimmed ?? held),
          ...Object.fromEntries(SECTION_FIELDS[section].map((field) => [field, undefined])),
        };
      }
      if (trimmed !== null) {
        roots ??= new Map(state.roots);
        roots.set(rootId, trimmed);
      }
    }
    if (roots !== null) commit({ ...state, roots }, true);
  };

  const stop = () => {
    generation += 1;
    currentInput = null;
    resubscribePending = false;
    resubscribeQueue = null;
    interrupt?.();
    interrupt = null;
  };

  const requestResubscribe = () => {
    currentInput = null;
    if (resubscribePending || resubscribeQueue === null) return;
    resubscribePending = true;
    Queue.offerUnsafe(resubscribeQueue, undefined);
  };

  const start = () => {
    stop();
    const gen = generation;
    let running = true;
    const queue = Effect.runSync(Queue.unbounded<void>());
    resubscribeQueue = queue;
    if (state.connection !== "live") commit({ ...state, connection: "connecting" }, true);
    const interruptor = Effect.runCallback(
      Effect.suspend(() =>
        Stream.runForEach(
          transport(options.environmentId, {
            buildInput,
            resubscribe: Stream.fromQueue(queue),
            onUnauthorized: () => {
              if (gen === generation && state.connection !== "offline") {
                commit({ ...state, connection: "offline" }, true);
              }
            },
          }),
          ([input, item]) => Effect.sync(() => handle(gen, input, item)),
        ),
      ),
      {
        onExit: (exit) => {
          running = false;
          if (gen !== generation) return;
          interrupt = null;
          resubscribeQueue = null;
          currentInput = null;
          resubscribePending = false;
          const error = Exit.isFailure(exit)
            ? Option.getOrUndefined(Exit.findErrorOption(exit))
            : undefined;
          const nextConnection: OpsConnection = isErrorTag(error, "ForkStreamNotBound")
            ? "unsupported"
            : "offline";
          if (state.connection !== nextConnection) {
            commit({ ...state, connection: nextConnection }, true);
          }
        },
      },
    );
    // A synchronous transport may already have exited; only an active current generation owns the interruptor.
    if (gen === generation && running) interrupt = interruptor;
    else interruptor();
  };

  const handle = (gen: number, input: ForkOrchSubscribeInput, item: ForkOrchStreamItem) => {
    if (gen !== generation || input !== currentInput) return;
    let next = state.connection === "live" ? state : { ...state, connection: "live" as const };
    let changed = next !== state;
    let restart = false;
    switch (item._tag) {
      case "bound": {
        if (next.bound.get(item.threadId) === item.rootThreadId) break;
        next = { ...next, bound: new Map(next.bound).set(item.threadId, item.rootThreadId) };
        changed = true;
        break;
      }
      case "snapshot": {
        snapshotRoots.delete(item.rootThreadId);
        const held = next.roots.get(item.rootThreadId);
        const root = rootFromSnapshot(item, held);
        if (root === held) break;
        next = { ...next, roots: new Map(next.roots).set(item.rootThreadId, root) };
        changed ||= held === undefined || SECTION_KEYS.some((key) => held[key] !== root[key]);
        break;
      }
      case "delta": {
        const held = next.roots.get(item.rootThreadId);
        if (held === undefined || snapshotRoots.has(item.rootThreadId) || item.rev <= held.rev) {
          break;
        }
        if (item.rev !== held.rev + 1) {
          restart = true;
          break;
        }
        let applied: ReturnType<typeof applyDelta>;
        try {
          applied = applyDelta(held, item);
        } catch {
          applied = null;
        }
        if (applied === null) {
          snapshotRoots.add(item.rootThreadId);
          restart = true;
          break;
        }
        next = { ...next, roots: new Map(next.roots).set(item.rootThreadId, applied.state) };
        changed ||= applied.changed;
        break;
      }
      case "resync": {
        // Keep held nodes as the identity source for the following snapshot while blocking deltas and afterRev.
        snapshotRoots.add(item.rootThreadId);
        break;
      }
      case "modesSnapshot": {
        modesNeedSnapshot = false;
        const heldModes = next.modes;
        const ready = applyModesSnapshot(heldModes?.ready ?? null, item);
        if (heldModes !== null && heldModes.ready === ready && heldModes.rev === item.rev) break;
        next = { ...next, modes: { rev: item.rev, ready } };
        changed ||= heldModes === null || heldModes.ready !== ready;
        break;
      }
      case "modes": {
        const held = next.modes;
        if (held === null || modesNeedSnapshot || item.rev <= held.rev) break;
        if (item.rev !== held.rev + 1) {
          restart = true;
          break;
        }
        let ready: ReadyModes | null;
        try {
          ready = applyModes(held.ready, item);
        } catch {
          ready = null;
        }
        if (ready === null) {
          modesNeedSnapshot = true;
          restart = true;
          break;
        }
        next = { ...next, modes: { rev: item.rev, ready } };
        changed ||= ready !== held.ready;
        break;
      }
      case "fronts": {
        if ((next.fronts.get(item.threadId) ?? -1) >= item.revision) break;
        next = { ...next, fronts: new Map(next.fronts).set(item.threadId, item.revision) };
        changed = true;
        break;
      }
    }
    commit(next, changed);
    if (restart) requestResubscribe();
  };

  const reconcile = () => {
    if (!hasInterest()) {
      if (activeSignature === "" && interrupt === null && state.connection === "idle") return;
      activeSignature = "";
      stop();
      commit({ ...state, connection: "idle" }, true);
      return;
    }
    const wanted = signature();
    if (interrupt === null) {
      if (state.connection === "unsupported") {
        activeSignature = wanted;
        prune();
        return;
      }
      activeSignature = wanted;
      prune();
      start();
      return;
    }
    if (wanted === activeSignature) return;
    activeSignature = wanted;
    prune();
    requestResubscribe();
  };

  const schedule = () => {
    if (scheduled) return;
    scheduled = true;
    queueMicrotask(() => {
      scheduled = false;
      reconcile();
    });
  };

  const once = (done: () => void) => {
    let released = false;
    return () => {
      if (released) return;
      released = true;
      done();
      schedule();
    };
  };

  const subscribe = (listener: () => void) => {
    listeners.add(listener);
    return () => {
      listeners.delete(listener);
    };
  };

  const acquire = (viewer: ThreadId, sections: ReadonlyArray<OpsSection>) => {
    const interest = viewers.get(viewer) ?? {
      refs: 0,
      sections: new Map<OpsSection, number>(),
      grace: new Map<OpsSection, ReturnType<typeof setTimeout>>(),
    };
    interest.refs += 1;
    for (const section of sections) {
      const timer = interest.grace.get(section);
      if (timer !== undefined) {
        clearTimeout(timer);
        interest.grace.delete(section);
      }
      interest.sections.set(section, (interest.sections.get(section) ?? 0) + 1);
    }
    viewers.set(viewer, interest);
    schedule();
    return once(() => {
      interest.refs -= 1;
      if (interest.refs <= 0) {
        for (const timer of interest.grace.values()) clearTimeout(timer);
        interest.grace.clear();
        viewers.delete(viewer);
        return;
      }
      for (const section of sections) {
        const left = (interest.sections.get(section) ?? 1) - 1;
        if (left > 0) {
          interest.sections.set(section, left);
          continue;
        }
        interest.sections.delete(section);
        if (sectionGraceMs > 0 && !interest.grace.has(section)) {
          const timer = setTimeout(() => {
            if (interest.grace.get(section) !== timer) return;
            interest.grace.delete(section);
            schedule();
          }, sectionGraceMs);
          interest.grace.set(section, timer);
        }
      }
    });
  };

  const acquireModes = () => {
    modesRefs += 1;
    schedule();
    return once(() => {
      modesRefs -= 1;
    });
  };

  const acquireFronts = (threadId: ThreadId) => {
    fronts.set(threadId, (fronts.get(threadId) ?? 0) + 1);
    schedule();
    return once(() => release(fronts, threadId));
  };

  const frontsRevisions = (threadId: ThreadId) =>
    Stream.callback<number>((queue) =>
      Effect.acquireRelease(
        Effect.sync(() => {
          const releaseInterest = acquireFronts(threadId);
          let last: number | undefined;
          const push = () => {
            const revision = state.fronts.get(threadId);
            if (revision === undefined || revision === last) return;
            last = revision;
            Queue.offerUnsafe(queue, revision);
          };
          const off = subscribe(push);
          push();
          return () => {
            off();
            releaseInterest();
          };
        }),
        (cleanup) => Effect.sync(cleanup),
      ),
    );

  const reset = (restart: boolean): boolean => {
    stop();
    for (const interest of viewers.values()) {
      for (const timer of interest.grace.values()) clearTimeout(timer);
      interest.grace.clear();
    }
    snapshotRoots.clear();
    modesNeedSnapshot = false;
    loggedRootsCap = false;
    loggedFrontsCap = false;
    activeSignature = "";
    commit(INITIAL_STATE, true);
    if (!hasInterest()) return false;
    if (restart) {
      activeSignature = signature();
      start();
    }
    return true;
  };

  return {
    getState: () => state,
    subscribe,
    acquire,
    acquireModes,
    acquireFronts,
    frontsRevisions,
    reset,
  };
}

export function createOpsStore(options: {
  readonly environmentId: EnvironmentId;
  readonly transport?: ForkOrchTransport;
  readonly sectionGraceMs?: number;
}): OpsStore {
  return createManagedOpsStore(options);
}

const stores = new Map<EnvironmentId, ManagedOpsStore>();

/** The environment's single store; the app shares one subscription per environment through it. */
export const opsStoreFor = (environmentId: EnvironmentId): OpsStore => {
  const held = stores.get(environmentId);
  if (held !== undefined) return held;
  const created = createManagedOpsStore({ environmentId });
  stores.set(environmentId, created);
  return created;
};

/** Test hook: resets every store's cached state and timers, restarting any still-mounted ones onto the current transport. */
export const resetOpsStores = (options?: { readonly restart?: boolean }) => {
  const restart = options?.restart ?? true;
  for (const [environmentId, store] of stores) {
    if (!store.reset(restart)) stores.delete(environmentId);
  }
};
