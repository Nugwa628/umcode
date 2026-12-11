import * as Schema from "effect/Schema";
import * as Struct from "effect/Struct";
import * as Rpc from "effect/rpc/Rpc";
import * as RpcGroup from "effect/rpc/RpcGroup";

import { EnvironmentAuthorizationError } from "../auth.ts";
import { ThreadId } from "../baseSchemas.ts";
import {
  AChatBindingInfo,
  CooldownView,
  FlagKind,
  FlagView,
  HoldItem,
  MemberEntry,
  ModesResponse,
  ModeView,
  OpsSection,
  OpsSections,
  OpsTreeNode,
  PromotionView,
  QuestionView,
  RoleView,
  RootEntry,
  RootRoles,
  Summary,
  TodoId,
  TodoItem,
  TreeBurn,
  UndeliveredUnpark,
} from "./opsWire.ts";
import {
  DecisionView,
  FindingView,
  GateView,
  PlanCounts,
  PlanDecisionId,
  PlanEdgeView,
  PlanFindingId,
  PlanHeader,
  PlanNodeId,
  PlanNodeView,
} from "./planWire.ts";

export const FORK_ORCH_WS_METHODS = {
  subscribe: "fork.orchestration.subscribe",
} as const;

export const ForkOrchSection = OpsSection;
export type ForkOrchSection = OpsSection;

const keyedPatch = <Value extends Schema.Top, Key extends Schema.Top>(value: Value, key: Key) =>
  Schema.Struct({ upsert: Schema.Array(value), remove: Schema.Array(key) });

const FORK_ORCH_SUBSCRIBE_LIST_LIMIT = 64;

// An interest change is a resubscribe with the held `afterRev` cursors; the server replays from its ring.
export const ForkOrchSubscribeInput = Schema.Struct({
  roots: Schema.Array(
    Schema.Struct({
      threadId: ThreadId,
      interests: Schema.Array(ForkOrchSection),
      afterRev: Schema.optionalKey(Schema.Int),
    }),
  ).check(Schema.isMaxLength(FORK_ORCH_SUBSCRIBE_LIST_LIMIT)),
  modes: Schema.Boolean,
  modesAfterRev: Schema.optionalKey(Schema.Int),
  frontsThreadIds: Schema.optionalKey(
    Schema.Array(ThreadId).check(Schema.isMaxLength(FORK_ORCH_SUBSCRIBE_LIST_LIMIT)),
  ),
});
export type ForkOrchSubscribeInput = typeof ForkOrchSubscribeInput.Type;

/** Sent once per subscribed viewer thread: the root its items arrive under, or null when it is not in an orchestration. */
export const ForkOrchBound = Schema.TaggedStruct("bound", {
  threadId: ThreadId,
  rootThreadId: Schema.NullOr(ThreadId),
});
export type ForkOrchBound = typeof ForkOrchBound.Type;

// Every section is root-scoped: todos carry every list in the root, each capped on its own, and the client picks a list by `TodoItem.threadId`.
export const ForkOrchSnapshot = Schema.TaggedStruct("snapshot", {
  rootThreadId: ThreadId,
  rev: Schema.Int,
  sections: OpsSections,
});
export type ForkOrchSnapshot = typeof ForkOrchSnapshot.Type;

/** Applied in sequence to the held order: each splice removes `remove` ids from index `at`, then inserts `insert` there, and the next one indexes the result. */
const orderSplices = <Id extends Schema.Top>(id: Id) =>
  Schema.Array(Schema.Struct({ at: Schema.Int, remove: Schema.Int, insert: Schema.Array(id) }));

export const ForkOrchTreePatch = Schema.Struct({
  upsert: Schema.Array(OpsTreeNode),
  remove: Schema.Array(ThreadId),
  orderSplices: Schema.optionalKey(orderSplices(ThreadId)),
});
export type ForkOrchTreePatch = typeof ForkOrchTreePatch.Type;

/** Holds keyed by `HoldItem.id`; `orderSplices` edit the display order when it changed. */
export const ForkOrchHoldsPatch = Schema.Struct({
  total: Schema.Int,
  upsert: Schema.Array(HoldItem),
  remove: Schema.Array(Schema.String),
  orderSplices: Schema.optionalKey(orderSplices(Schema.String)),
});
export type ForkOrchHoldsPatch = typeof ForkOrchHoldsPatch.Type;

export const ForkOrchTodoKey = Schema.Struct({ threadId: ThreadId, id: TodoId });
export type ForkOrchTodoKey = typeof ForkOrchTodoKey.Type;

export const ForkOrchTodosPatch = keyedPatch(TodoItem, ForkOrchTodoKey);
export type ForkOrchTodosPatch = typeof ForkOrchTodosPatch.Type;

/** Flags are keyed by their primary key (thread, kind, episode); new keys append after the held ones. */
export const ForkOrchFlagKey = Schema.Struct({
  threadId: ThreadId,
  kind: FlagKind,
  episode: Schema.String,
});
export type ForkOrchFlagKey = typeof ForkOrchFlagKey.Type;

export const ForkOrchFlagsPatch = keyedPatch(FlagView, ForkOrchFlagKey);
export type ForkOrchFlagsPatch = typeof ForkOrchFlagsPatch.Type;

/** `rev` is the plan header revision after the patch, 0 without a plan; a replaced plan removes only old keys it no longer has (ids are reused). */
export const ForkOrchPlanPatch = Schema.Struct({
  rev: Schema.Int,
  plan: Schema.optionalKey(Schema.NullOr(PlanHeader)),
  nodes: Schema.optionalKey(keyedPatch(PlanNodeView, PlanNodeId)),
  edges: Schema.optionalKey(Schema.Array(PlanEdgeView)),
  findings: Schema.optionalKey(keyedPatch(FindingView, PlanFindingId)),
  decisions: Schema.optionalKey(keyedPatch(DecisionView, PlanDecisionId)),
  gate: Schema.optionalKey(GateView),
  counts: Schema.optionalKey(PlanCounts),
});
export type ForkOrchPlanPatch = typeof ForkOrchPlanPatch.Type;

/** An absent key is unchanged; other sections replace whole. Applies only on top of `rev - 1`. */
export const ForkOrchDelta = Schema.TaggedStruct("delta", {
  rootThreadId: ThreadId,
  rev: Schema.Int,
  mode: Schema.optionalKey(ModeView),
  promotion: Schema.optionalKey(Schema.NullOr(PromotionView)),
  summary: Schema.optionalKey(Summary),
  tree: Schema.optionalKey(ForkOrchTreePatch),
  roles: Schema.optionalKey(RootRoles),
  burn: Schema.optionalKey(TreeBurn),
  todos: Schema.optionalKey(ForkOrchTodosPatch),
  undelivered: Schema.optionalKey(Schema.Array(UndeliveredUnpark)),
  holds: Schema.optionalKey(ForkOrchHoldsPatch),
  flags: Schema.optionalKey(ForkOrchFlagsPatch),
  achat: Schema.optionalKey(Schema.NullOr(AChatBindingInfo)),
  plan: Schema.optionalKey(ForkOrchPlanPatch),
  questions: Schema.optionalKey(Schema.Array(QuestionView)),
});
export type ForkOrchDelta = typeof ForkOrchDelta.Type;

/** The client drops its state for the root; the next item for it is a snapshot. */
export const ForkOrchResync = Schema.TaggedStruct("resync", { rootThreadId: ThreadId });
export type ForkOrchResync = typeof ForkOrchResync.Type;

export const ForkOrchModesSnapshot = Schema.TaggedStruct("modesSnapshot", {
  rev: Schema.Int,
  ...ModesResponse.mapFields(Struct.omit(["version"])).fields,
  cooldowns: Schema.Array(CooldownView),
});
export type ForkOrchModesSnapshot = typeof ForkOrchModesSnapshot.Type;

export const ForkOrchModes = Schema.TaggedStruct("modes", {
  rev: Schema.Int,
  roots: Schema.optionalKey(keyedPatch(RootEntry, ThreadId)),
  members: Schema.optionalKey(keyedPatch(MemberEntry, ThreadId)),
  roles: Schema.optionalKey(Schema.Array(RoleView)),
  cooldowns: Schema.optionalKey(Schema.Array(CooldownView)),
  summaries: Schema.optionalKey(
    Schema.Array(Schema.Struct({ threadId: ThreadId, summary: Summary })),
  ),
  truncated: Schema.optionalKey(Schema.Boolean),
});
export type ForkOrchModes = typeof ForkOrchModes.Type;

/** A revision hint: the client refetches `GET fronts` once per revision. */
export const ForkOrchFronts = Schema.TaggedStruct("fronts", {
  threadId: ThreadId,
  revision: Schema.Int,
});
export type ForkOrchFronts = typeof ForkOrchFronts.Type;

export const ForkOrchStreamItem = Schema.Union([
  ForkOrchBound,
  ForkOrchSnapshot,
  ForkOrchDelta,
  ForkOrchResync,
  ForkOrchModesSnapshot,
  ForkOrchModes,
  ForkOrchFronts,
]);
export type ForkOrchStreamItem = typeof ForkOrchStreamItem.Type;

export class ForkOrchStreamError extends Schema.TaggedError<ForkOrchStreamError>()(
  "ForkOrchStreamError",
  { message: Schema.String },
) {}

export const ForkOrchSubscribeRpc = Rpc.make(FORK_ORCH_WS_METHODS.subscribe, {
  payload: ForkOrchSubscribeInput,
  success: ForkOrchStreamItem,
  error: Schema.Union([ForkOrchStreamError, EnvironmentAuthorizationError]),
  stream: true,
});

export const ForkOrchRpcGroup = RpcGroup.make(ForkOrchSubscribeRpc);
