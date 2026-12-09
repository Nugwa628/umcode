import { ThreadId } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

import { DecisionPrerequisite, PlanConflictReason, PlanNodeId, PlanView } from "./planWire";
import { ROLE_GLYPH_KEYS, ROLE_TINT_KEYS } from "./roles/catalog";

const ORCHESTRATION_API_VERSION = 1;

export const RoleView = Schema.Struct({
  slug: Schema.String,
  label: Schema.String,
  kind: Schema.Literals(["core", "preset", "custom"]),
  glyph: Schema.Literals(ROLE_GLYPH_KEYS),
  tint: Schema.Literals(ROLE_TINT_KEYS),
});
export type RoleView = typeof RoleView.Type;

export const AChatListenerState = Schema.Literals(["off", "on", "blocked"]);
export type AChatListenerState = typeof AChatListenerState.Type;

export const Summary = Schema.Struct({
  active: Schema.Int,
  activeScripts: Schema.Int,
  holds: Schema.optionalKey(Schema.Int),
  listener: Schema.optionalKey(AChatListenerState),
});
export type Summary = typeof Summary.Type;

export const AChatBindingInfo = Schema.Struct({
  identity: Schema.String,
  api: Schema.NullOr(Schema.String),
  listenerEnabled: Schema.Boolean,
  listenerState: AChatListenerState,
  blockedDetail: Schema.NullOr(Schema.String),
  storageHosts: Schema.Array(Schema.String),
  revision: Schema.Int,
  boundAt: Schema.String,
});
export type AChatBindingInfo = typeof AChatBindingInfo.Type;

export const PutAChatBindingRequest = Schema.Struct({
  identity: Schema.NullOr(Schema.String),
  listenerEnabled: Schema.Boolean,
  storageHosts: Schema.Array(Schema.String),
  expectedRevision: Schema.Int,
});
export type PutAChatBindingRequest = typeof PutAChatBindingRequest.Type;

export const PutAChatBindingResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  achat: Schema.NullOr(AChatBindingInfo),
  revision: Schema.Int,
});
export type PutAChatBindingResponse = typeof PutAChatBindingResponse.Type;

export const ModeSettings = Schema.Struct({
  maxDepth: Schema.Int,
  maxActive: Schema.Int,
  quietAfterMs: Schema.Int,
  scriptsForLeads: Schema.Boolean,
  unassignedCanDelegate: Schema.optionalKey(Schema.Boolean),
  requireReviewedPlan: Schema.optionalKey(Schema.Boolean),
});
export type ModeSettings = typeof ModeSettings.Type;

export const Mode = Schema.Struct({
  threadId: ThreadId,
  enabled: Schema.Boolean,
  revision: Schema.Int,
  source: Schema.Literals(["owner", "migration"]),
  ...ModeSettings.fields,
});
export type Mode = typeof Mode.Type;

export const RootEntry = Schema.Struct({
  threadId: ThreadId,
  maxDepth: Schema.Int,
  maxActive: Schema.Int,
  revision: Schema.Int,
  summary: Summary,
});
export type RootEntry = typeof RootEntry.Type;

export const MemberEntry = Schema.Struct({
  threadId: ThreadId,
  rootThreadId: ThreadId,
  roleSlug: Schema.NullOr(Schema.String),
});
export type MemberEntry = typeof MemberEntry.Type;

const COOLDOWN_REASONS = ["usage_limit", "rate_limit", "capacity", "owner"] as const;

export const CooldownView = Schema.Struct({
  providerInstanceId: Schema.String,
  model: Schema.String,
  reason: Schema.Literals(COOLDOWN_REASONS),
  sourceThreadId: Schema.NullOr(Schema.String),
  detail: Schema.NullOr(Schema.String),
  startedAt: Schema.String,
  until: Schema.String,
});
export type CooldownView = typeof CooldownView.Type;

export const ModesResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  roots: Schema.Array(RootEntry),
  members: Schema.Array(MemberEntry),
  roles: Schema.Array(RoleView),
  truncated: Schema.Boolean,
  /**
   * A server before cooldowns joined the snapshot omits it. Rows stay unknown here so a
   * reason this bundle predates drops that row in `readyModes`, not the whole snapshot.
   */
  cooldowns: Schema.optionalKey(Schema.Array(Schema.Unknown)),
});
export type ModesResponse = typeof ModesResponse.Type;

export const MemberResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  threadId: ThreadId,
  rootThreadId: ThreadId,
  depth: Schema.Int,
  kind: Schema.Literals(["root", "subagent", "script_worker"]),
  role: Schema.NullOr(RoleView),
});
export type MemberResponse = typeof MemberResponse.Type;

export const TreeStatus = Schema.Literals([
  "starting",
  "working",
  "waiting",
  "input",
  "idle",
  "completed",
  "failed",
  "cancelled",
  "interrupted",
]);
export type TreeStatus = typeof TreeStatus.Type;

export const FlagKind = Schema.Literals(["silent_exit", "quiet", "needs_recheck", "worker_bloat"]);
export type FlagKind = typeof FlagKind.Type;

export const TreeFlag = Schema.Struct({
  kind: FlagKind,
  sinceMs: Schema.optionalKey(Schema.Number),
  bgUnknown: Schema.optionalKey(Schema.Literal(true)),
  tokens: Schema.optionalKey(Schema.Int),
  items: Schema.optionalKey(Schema.Int),
});
export type TreeFlag = typeof TreeFlag.Type;

const TODO_ID_PATTERN = /^[a-z0-9][a-z0-9-]{0,47}$/;
const TodoId = Schema.String.check(Schema.isPattern(TODO_ID_PATTERN));

const TodoStatus = Schema.Literals(["pending", "in_progress", "done", "dropped"]);

const TodoActor = Schema.Literals(["agent", "owner", "system"]);

const TodoFront = Schema.Struct({
  state: Schema.Literals(["parked", "needs_owner"]),
  why: Schema.String,
  unparkCondition: Schema.String,
});

export const TodoItem = Schema.Struct({
  threadId: ThreadId,
  id: TodoId,
  title: Schema.String,
  status: TodoStatus,
  front: Schema.NullOr(TodoFront),
  doneCondition: Schema.NullOr(Schema.String),
  ref: Schema.NullOr(Schema.String),
  ownerThreadId: Schema.NullOr(ThreadId),
  originThreadId: ThreadId,
  checklist: Schema.Array(
    Schema.Struct({ id: Schema.String, text: Schema.String, done: Schema.Boolean }),
  ),
  journal: Schema.Array(Schema.Struct({ at: Schema.String, by: TodoActor, text: Schema.String })),
  sortKey: Schema.Int,
  revision: Schema.Int,
  createdAt: Schema.String,
  updatedAt: Schema.String,
  closedAt: Schema.NullOr(Schema.String),
  closedBy: Schema.NullOr(TodoActor),
  handedUpFrom: Schema.NullOr(ThreadId),
  needsRecheck: Schema.optionalKey(Schema.Literal(true)),
});
export type TodoItem = typeof TodoItem.Type;

export const FlagView = Schema.Struct({
  threadId: ThreadId,
  kind: FlagKind,
  episode: Schema.String,
  detail: Schema.Struct({
    sinceMs: Schema.optionalKey(Schema.Number),
    bgUnknown: Schema.optionalKey(Schema.Literal(true)),
    count: Schema.optionalKey(Schema.Int),
    todoId: Schema.optionalKey(Schema.String),
    message: Schema.optionalKey(Schema.String),
    tokens: Schema.optionalKey(Schema.Int),
    items: Schema.optionalKey(Schema.Int),
  }),
  raisedAt: Schema.String,
});
export type FlagView = typeof FlagView.Type;

const HOLD_KINDS = [
  "descendant_working",
  "script_run",
  "background_task",
  "remote_delegate",
  "pending_request",
  "watched_pr",
  "todo",
  "front",
  "script_paused",
  "script_held",
  "flag",
  "plan_decision",
] as const;

export const HoldItem = Schema.Struct({
  id: Schema.String,
  section: Schema.Literals(["running", "waiting"]),
  kind: Schema.Literals(HOLD_KINDS),
  title: Schema.String,
  detail: Schema.NullOr(Schema.String),
  threadId: Schema.NullOr(ThreadId),
  scriptRunId: Schema.optionalKey(Schema.String),
  url: Schema.optionalKey(Schema.String),
  todoId: Schema.optionalKey(Schema.String),
  planDecisionId: Schema.optionalKey(Schema.String),
  flagKind: Schema.optionalKey(FlagKind),
  flagEpisode: Schema.optionalKey(Schema.String),
  needsRecheck: Schema.optionalKey(Schema.Literal(true)),
});
export type HoldItem = typeof HoldItem.Type;

export const HoldsView = Schema.Struct({
  total: Schema.Int,
  running: Schema.Array(HoldItem),
  waiting: Schema.Array(HoldItem),
});
export type HoldsView = typeof HoldsView.Type;

export const TreeNodeRole = Schema.Struct({
  slug: Schema.String,
  label: Schema.String,
  glyph: Schema.Literals(ROLE_GLYPH_KEYS),
  tint: Schema.Literals(ROLE_TINT_KEYS),
});
export type TreeNodeRole = typeof TreeNodeRole.Type;

export const RoleOption = Schema.Struct({
  id: Schema.String,
  value: Schema.Union([Schema.String, Schema.Number, Schema.Boolean]),
});
export type RoleOption = typeof RoleOption.Type;

export const RoleChainEntry = Schema.Struct({
  providerInstanceId: Schema.String,
  model: Schema.String,
  options: Schema.optionalKey(Schema.Array(RoleOption)),
  disabled: Schema.optionalKey(Schema.Literal(true)),
});
export type RoleChainEntry = typeof RoleChainEntry.Type;

const SKIP_REASONS = [
  "disabled_entry",
  "instance_missing",
  "not_orchestration_capable",
  "instance_disabled",
  "project_disabled",
  "not_ready",
  "model_missing",
  "options_invalid",
  "usage_exhausted",
  "cooldown",
  "excluded_by_caller",
  "start_refused",
] as const;
export const SkipReason = Schema.Literals(SKIP_REASONS);
export type SkipReason = typeof SkipReason.Type;

export const RoleTarget = Schema.Struct({
  providerInstanceId: Schema.String,
  model: Schema.String,
  options: Schema.optionalKey(Schema.Array(RoleOption)),
  effort: Schema.optionalKey(Schema.NullOr(Schema.String)),
});
export type RoleTarget = typeof RoleTarget.Type;

export const RoleSkip = Schema.Struct({
  entry: RoleTarget,
  from: Schema.String,
  reason: SkipReason,
  until: Schema.optionalKey(Schema.String),
  detail: Schema.optionalKey(Schema.String),
});
export type RoleSkip = typeof RoleSkip.Type;

export const RoleRoute = Schema.Struct({
  roleSlug: Schema.String,
  via: Schema.String,
  entryIndex: Schema.Int,
  target: Schema.NullOr(RoleTarget),
  skipped: Schema.Array(RoleSkip),
});
export type RoleRoute = typeof RoleRoute.Type;

export const EffectiveChainEntry = Schema.Struct({
  entry: RoleChainEntry,
  from: Schema.String,
  inherited: Schema.Boolean,
});
export type EffectiveChainEntry = typeof EffectiveChainEntry.Type;

export const BASE_ROLE_SLUGS = ["implementer", "speccer", "reviewer"] as const;
export type BaseRoleSlug = (typeof BASE_ROLE_SLUGS)[number];

const UPSTREAM_ROLES = [
  "implementation",
  "research",
  "review",
  "design",
  "test",
  "general",
] as const;
export type UpstreamRole = (typeof UPSTREAM_ROLES)[number];

export const GuidelineLayer = Schema.Literals(["repo", "global", "root"]);
export type GuidelineLayer = typeof GuidelineLayer.Type;

export const GuidelineStatus = Schema.Literals([
  "ok",
  "missing",
  "too_large",
  "symlink",
  "outside_root",
  "unreadable",
  "not_utf8",
  "remote",
  "no_checkout",
  "duplicate",
  "dropped",
  "truncated",
]);
export type GuidelineStatus = typeof GuidelineStatus.Type;

export const GuidelinesSummary = Schema.Struct({
  bytes: Schema.Int,
  sources: Schema.Array(GuidelineLayer),
});
export type GuidelinesSummary = typeof GuidelinesSummary.Type;

/** The roles list's per-role view; `revision` moves on any edit behind it, even at equal size. */
export const RoleGuidelinesState = Schema.Struct({
  ...GuidelinesSummary.fields,
  revision: Schema.Int,
});
export type RoleGuidelinesState = typeof RoleGuidelinesState.Type;

export const GuidelineSection = Schema.Struct({
  layer: GuidelineLayer,
  applies: Schema.String,
  inherited: Schema.Boolean,
  path: Schema.NullOr(Schema.String),
  status: GuidelineStatus,
  bytes: Schema.Int,
  text: Schema.NullOr(Schema.String),
  revision: Schema.Int,
});
export type GuidelineSection = typeof GuidelineSection.Type;

export const RoleGuidelinesPreview = Schema.Struct({
  slug: Schema.String,
  checkoutRoot: Schema.NullOr(Schema.String),
  sections: Schema.Array(GuidelineSection),
  rendered: Schema.String,
  bytes: Schema.Int,
  approxTokens: Schema.Int,
  budget: Schema.Int,
  defaultText: Schema.optionalKey(Schema.NullOr(Schema.String)),
});
export type RoleGuidelinesPreview = typeof RoleGuidelinesPreview.Type;

export const RoleGuidelinesSaveRequest = Schema.Struct({
  text: Schema.String,
  expectedRevision: Schema.Int,
});
export type RoleGuidelinesSaveRequest = typeof RoleGuidelinesSaveRequest.Type;

export const RoleGuidelinesPreviewResponse = Schema.Struct({
  version: Schema.Literal(1),
  preview: RoleGuidelinesPreview,
});
export type RoleGuidelinesPreviewResponse = typeof RoleGuidelinesPreviewResponse.Type;

export const RoleGuidelinesSaveResponse = Schema.Struct({
  version: Schema.Literal(1),
  revision: Schema.Int,
  bytes: Schema.Int,
});
export type RoleGuidelinesSaveResponse = typeof RoleGuidelinesSaveResponse.Type;

export const SharedGuideline = Schema.Struct({ bytes: Schema.Int, revision: Schema.Int });
export type SharedGuideline = typeof SharedGuideline.Type;

export const SharedRepoGuideline = Schema.Struct({
  bytes: Schema.Int,
  fingerprint: Schema.NullOr(Schema.String),
});
export type SharedRepoGuideline = typeof SharedRepoGuideline.Type;

export const RoleConfigView = Schema.Struct({
  slug: Schema.String,
  label: Schema.String,
  kind: Schema.Literals(["core", "preset", "custom"]),
  glyph: Schema.Literals(ROLE_GLYPH_KEYS),
  tint: Schema.Literals(ROLE_TINT_KEYS),
  inheritsFrom: Schema.NullOr(Schema.Literals(BASE_ROLE_SLUGS)),
  upstreamRole: Schema.Literals(UPSTREAM_ROLES),
  chain: Schema.Array(RoleChainEntry),
  effectiveChain: Schema.Array(EffectiveChainEntry),
  overridden: Schema.Boolean,
  rootChain: Schema.NullOr(Schema.Array(RoleChainEntry)),
  rootRevision: Schema.Int,
  maxConcurrent: Schema.NullOr(Schema.Int),
  poolName: Schema.NullOr(Schema.String),
  canDelegate: Schema.optionalKey(Schema.Boolean),
  batchCompletions: Schema.optionalKey(Schema.Boolean),
  ownedBy: Schema.optionalKey(Schema.NullOr(Schema.String)),
  sortKey: Schema.Number,
  revision: Schema.Int,
  guidelines: Schema.optionalKey(RoleGuidelinesState),
});

/** A server before the delegation setting omits `canDelegate`, and the setting stays off-limits. */
export type RoleConfigView = typeof RoleConfigView.Type;

export const RootRoles = Schema.Struct({
  roles: Schema.Array(RoleConfigView),
  routes: Schema.Record(Schema.String, RoleRoute),
  cooldowns: Schema.Array(CooldownView),
  shared: Schema.optionalKey(
    Schema.Struct({
      global: SharedGuideline,
      root: SharedGuideline,
      repo: Schema.optionalKey(SharedRepoGuideline),
    }),
  ),
});
export type RootRoles = typeof RootRoles.Type;

export const TreeBurn = Schema.Struct({
  version: Schema.Literal(1),
  computedAt: Schema.String,
  total: Schema.Struct({
    tokens: Schema.Number,
    unknownThreads: Schema.Number,
    threads: Schema.Number,
  }),
  byModel: Schema.Array(
    Schema.Struct({
      providerInstanceId: Schema.NullOr(Schema.String),
      driver: Schema.NullOr(Schema.String),
      model: Schema.NullOr(Schema.String),
      tokens: Schema.Number,
      threads: Schema.Number,
      unknown: Schema.Boolean,
    }),
  ),
  byRole: Schema.Array(
    Schema.Struct({
      roleSlug: Schema.NullOr(Schema.String),
      isRoot: Schema.Boolean,
      tokens: Schema.Number,
      threads: Schema.Number,
      unknown: Schema.Boolean,
    }),
  ),
  scripts: Schema.Struct({
    tokens: Schema.Number,
    unknown: Schema.Boolean,
    threads: Schema.Number,
  }),
});
export type TreeBurn = typeof TreeBurn.Type;

const QuestionOption = Schema.Struct({
  label: Schema.String,
  detail: Schema.optionalKey(Schema.String),
});

export const QuestionView = Schema.Struct({
  questionId: Schema.String,
  askerThreadId: ThreadId,
  targetThreadId: ThreadId,
  depth: Schema.Int,
  blocking: Schema.Boolean,
  escalatedAs: Schema.NullOr(Schema.String),
  createdAt: Schema.String,
  preview: Schema.String,
});
export type QuestionView = typeof QuestionView.Type;

export const QuestionDetail = Schema.Struct({
  ...QuestionView.fields,
  rootThreadId: ThreadId,
  status: Schema.Literals(["open", "answered", "cancelled", "unanswerable"]),
  question: Schema.String,
  context: Schema.NullOr(Schema.String),
  options: Schema.Array(QuestionOption),
  escalatedFrom: Schema.NullOr(Schema.String),
  answer: Schema.NullOr(Schema.String),
  answeredBy: Schema.NullOr(Schema.String),
  closeReason: Schema.NullOr(Schema.String),
  closedAt: Schema.NullOr(Schema.String),
});
export type QuestionDetail = typeof QuestionDetail.Type;

export const QuestionDetailResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  question: QuestionDetail,
});
export type QuestionDetailResponse = typeof QuestionDetailResponse.Type;

export const PendingRequestKind = Schema.Literals(["user_input", "approval"]);
export type PendingRequestKind = typeof PendingRequestKind.Type;

const TreeOpenQuestion = Schema.Struct({
  questionId: Schema.String,
  toThreadId: ThreadId,
  blocking: Schema.Boolean,
  createdAt: Schema.String,
});

export const TreeProgress = Schema.Struct({
  done: Schema.Int,
  total: Schema.Int,
  ownDone: Schema.Int,
  ownTotal: Schema.Int,
  childrenDone: Schema.Int,
  childrenTotal: Schema.Int,
});
export type TreeProgress = typeof TreeProgress.Type;

export const TreeNode = Schema.Struct({
  threadId: ThreadId,
  taskId: Schema.NullOr(Schema.String),
  parentThreadId: Schema.NullOr(ThreadId),
  depth: Schema.Int,
  kind: Schema.Literals(["root", "subagent", "script_worker"]),
  title: Schema.String,
  link: Schema.String,
  status: TreeStatus,
  providerInstanceId: Schema.String,
  model: Schema.NullOr(Schema.String),
  effort: Schema.NullOr(Schema.String),
  tokens: Schema.Struct({ total: Schema.Number, unknown: Schema.Boolean }),
  role: Schema.NullOr(TreeNodeRole),
  failedOver: Schema.Boolean,
  route: Schema.optionalKey(Schema.NullOr(RoleRoute)),
  todo: Schema.NullOr(
    Schema.Struct({ id: Schema.String, title: Schema.String, status: Schema.String }),
  ),
  flags: Schema.Array(TreeFlag),
  activeBackground: Schema.Int,
  pendingQuestion: Schema.Boolean,
  pendingRequestKind: Schema.optionalKey(Schema.NullOr(PendingRequestKind)),
  openQuestion: Schema.optionalKey(Schema.NullOr(TreeOpenQuestion)),
  questionsToAnswer: Schema.optionalKey(Schema.Int),
  scriptRunId: Schema.optionalKey(Schema.String),
  callName: Schema.optionalKey(Schema.String),
  attempt: Schema.optionalKey(Schema.Int),
  label: Schema.optionalKey(Schema.String),
  startedAt: Schema.NullOr(Schema.String),
  endedAt: Schema.NullOr(Schema.String),
  progress: Schema.optionalKey(Schema.NullOr(TreeProgress)),
});
export type TreeNode = typeof TreeNode.Type;

export const UndeliveredUnpark = Schema.Struct({
  threadId: ThreadId,
  todoId: TodoId,
  title: Schema.String,
  fromRevision: Schema.Int,
  attempts: Schema.Int,
  error: Schema.NullOr(Schema.String),
});
export type UndeliveredUnpark = typeof UndeliveredUnpark.Type;

export const PromotionState = Schema.Literals([
  "stopping",
  "notified",
  "pending_passive",
  "delivered",
  "abandoned",
]);
export type PromotionState = typeof PromotionState.Type;

/** Absent on a server that predates promotion, and for a root that never had one. */
export const PromotionView = Schema.Struct({
  state: PromotionState,
  updatedAt: Schema.String,
});
export type PromotionView = typeof PromotionView.Type;

export const OpsResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  mode: Mode,
  promotion: Schema.optionalKey(PromotionView),
  summary: Summary,
  tree: Schema.Array(TreeNode),
  roles: Schema.optionalKey(RootRoles),
  burn: Schema.optionalKey(TreeBurn),
  todos: Schema.optionalKey(Schema.Array(TodoItem)),
  undelivered: Schema.optionalKey(Schema.Array(UndeliveredUnpark)),
  holds: Schema.optionalKey(HoldsView),
  flags: Schema.optionalKey(Schema.Array(FlagView)),
  achat: Schema.optionalKey(Schema.NullOr(AChatBindingInfo)),
  plan: Schema.optionalKey(PlanView),
});
export type OpsResponse = typeof OpsResponse.Type;

export const OpsPartialResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  mode: Schema.optionalKey(Mode),
  promotion: Schema.optionalKey(PromotionView),
  summary: Schema.optionalKey(Summary),
  tree: Schema.optionalKey(Schema.Array(TreeNode)),
  roles: Schema.optionalKey(RootRoles),
  burn: Schema.optionalKey(TreeBurn),
  todos: Schema.optionalKey(Schema.Array(TodoItem)),
  undelivered: Schema.optionalKey(Schema.Array(UndeliveredUnpark)),
  holds: Schema.optionalKey(HoldsView),
  flags: Schema.optionalKey(Schema.Array(FlagView)),
  achat: Schema.optionalKey(Schema.NullOr(AChatBindingInfo)),
  plan: Schema.optionalKey(PlanView),
  questions: Schema.optionalKey(Schema.Array(QuestionView)),
});
export type OpsPartialResponse = typeof OpsPartialResponse.Type;

export const TodoActionRequest = Schema.Struct({
  action: Schema.Literals(["unpark", "retire", "reopen", "done"]),
  expectedRevision: Schema.Int,
  notify: Schema.optionalKey(Schema.Boolean),
});
export type TodoActionRequest = typeof TodoActionRequest.Type;

export const TodoActionResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  todo: TodoItem,
  replayed: Schema.Boolean,
  notify: Schema.optionalKey(
    Schema.Struct({
      state: Schema.Literals(["pending", "sent", "abandoned"]),
      delivery: Schema.optionalKey(Schema.Literals(["started", "queued", "steered", "restarted"])),
      error: Schema.optionalKey(Schema.String),
    }),
  ),
});
export type TodoActionResponse = typeof TodoActionResponse.Type;

export const FlagDismissResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  dismissed: Schema.Boolean,
});

export const RoleSaveRequest = Schema.Struct({
  label: Schema.optionalKey(Schema.String),
  glyph: Schema.optionalKey(Schema.Literals(ROLE_GLYPH_KEYS)),
  tint: Schema.optionalKey(Schema.Literals(ROLE_TINT_KEYS)),
  inheritsFrom: Schema.optionalKey(Schema.NullOr(Schema.Literals(BASE_ROLE_SLUGS))),
  upstreamRole: Schema.optionalKey(Schema.Literals(UPSTREAM_ROLES)),
  chain: Schema.Array(RoleChainEntry),
  maxConcurrent: Schema.optionalKey(Schema.NullOr(Schema.Int)),
  poolName: Schema.optionalKey(Schema.NullOr(Schema.String)),
  canDelegate: Schema.optionalKey(Schema.Boolean),
  batchCompletions: Schema.optionalKey(Schema.Boolean),
  expectedRevision: Schema.Int,
});
export type RoleSaveRequest = typeof RoleSaveRequest.Type;

export const RoleSaveResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  role: RoleConfigView,
});
export type RoleSaveResponse = typeof RoleSaveResponse.Type;

export const RoleDeleteResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  deleted: Schema.Literal(true),
});

export const RoleOrderResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  ok: Schema.Literal(true),
});

export const RootOverrideRequest = Schema.Struct({
  chain: Schema.NullOr(Schema.Array(RoleChainEntry)),
  expectedRevision: Schema.Int,
});
export type RootOverrideRequest = typeof RootOverrideRequest.Type;

export const RootOverrideResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  overridden: Schema.Boolean,
  revision: Schema.Int,
});

const COOLDOWN_DURATIONS = ["15m", "1h", "until_reset"] as const;
export type CooldownDuration = (typeof COOLDOWN_DURATIONS)[number];

export const CooldownRequest = Schema.Struct({
  providerInstanceId: Schema.String,
  model: Schema.String,
  for: Schema.Literals(COOLDOWN_DURATIONS),
});
export type CooldownRequest = typeof CooldownRequest.Type;

export const CooldownResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  cooldown: CooldownView,
});

export const CooldownClearResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  deleted: Schema.Boolean,
});

export const ModeRequest = Schema.Struct({
  enabled: Schema.Boolean,
  expectedRevision: Schema.Int,
  maxDepth: Schema.optionalKey(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 4 }))),
  maxActive: Schema.optionalKey(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 64 }))),
  quietAfterMs: Schema.optionalKey(
    Schema.Int.check(Schema.isBetween({ minimum: 300_000, maximum: 1_800_000 })),
  ),
  scriptsForLeads: Schema.optionalKey(Schema.Boolean),
  unassignedCanDelegate: Schema.optionalKey(Schema.Boolean),
  requireReviewedPlan: Schema.optionalKey(Schema.Boolean),
});
export type ModeRequest = typeof ModeRequest.Type;

export const ModeResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  mode: Mode,
  promotion: Schema.optionalKey(PromotionView),
});
export type ModeResponse = typeof ModeResponse.Type;

export const OrchErrorCode = Schema.Literals([
  "unauthorized",
  "forbidden",
  "insufficient_scope",
  "conflict",
  "thread_not_found",
  "member_not_found",
  "not_top_level",
  "stale",
  "irreversible_mode",
  "limit_reached",
  "not_found",
  "bad_request",
  "too_large",
  "unsupported_media_type",
  "internal",
]);

export const ResumeConflictReason = Schema.Literals([
  "already_running",
  "pending_request",
  "not_resumable",
]);
export type ResumeConflictReason = typeof ResumeConflictReason.Type;

export const ResumeRequest = Schema.Struct({ clientRequestId: Schema.String });
export type ResumeRequest = typeof ResumeRequest.Type;

export const ResumeResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  ok: Schema.Literal(true),
});
export type ResumeResponse = typeof ResumeResponse.Type;

export const StopAllRequest = Schema.Struct({ clientRequestId: Schema.String });
export type StopAllRequest = typeof StopAllRequest.Type;

export const StopAllResponse = Schema.Struct({
  version: Schema.Literal(ORCHESTRATION_API_VERSION),
  ok: Schema.Literal(true),
  replay: Schema.Boolean,
  scriptsCancelled: Schema.Int,
  scriptsLeft: Schema.NullOr(Schema.Int),
  linkedStopping: Schema.Int,
  overflow: Schema.Boolean,
});
export type StopAllResponse = typeof StopAllResponse.Type;

export const OrchestrationErrorResponse = Schema.Struct({
  error: OrchErrorCode,
  message: Schema.String,
  currentRevision: Schema.optionalKey(Schema.Int),
  currentPlanId: Schema.optionalKey(Schema.NullOr(Schema.String)),
  reason: Schema.optionalKey(Schema.Union([PlanConflictReason, ResumeConflictReason])),
  affected: Schema.optionalKey(Schema.Array(PlanNodeId)),
  prerequisites: Schema.optionalKey(Schema.Array(DecisionPrerequisite)),
});
export type OrchestrationErrorResponse = typeof OrchestrationErrorResponse.Type;

export const ModesEvent = Schema.Union([
  Schema.Struct({ type: Schema.Literal("ready") }),
  Schema.Struct({ type: Schema.Literal("changed"), threadId: ThreadId, enabled: Schema.Boolean }),
  Schema.Struct({
    type: Schema.Literal("members"),
    rootThreadId: ThreadId,
    threadIds: Schema.Array(ThreadId),
  }),
  Schema.Struct({ type: Schema.Literal("summary"), threadId: ThreadId, summary: Summary }),
  Schema.Struct({ type: Schema.Literal("roles") }),
]);
export type ModesEvent = typeof ModesEvent.Type;

export const OpsSection = Schema.Literals([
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
]);
export type OpsSection = typeof OpsSection.Type;

export const OpsEvent = Schema.Union([
  Schema.Struct({ type: Schema.Literal("ready") }),
  Schema.Struct({ type: Schema.Literal("changed"), sections: Schema.Array(OpsSection) }),
]);
export type OpsEvent = typeof OpsEvent.Type;
