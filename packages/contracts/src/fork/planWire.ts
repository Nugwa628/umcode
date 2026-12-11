import * as Schema from "effect/Schema";
import * as Struct from "effect/Struct";

import { NonNegativeInt } from "../baseSchemas.ts";

/** @public */
export const PLAN_API_VERSION = 1;
/** @public */
export const PLAN_VIEW_MAX_BYTES = 4 * 1024 * 1024;
const PLAN_VIEW_JSON_EXPANSION = 6;

/** @public */
export const PLAN_LIMITS = {
  maxNodes: 250,
  maxPlanTitle: 80,
  maxNodeTitle: 80,
  maxNodeNotesStored: 1000,
  maxNodeSpecStored: 1000,
  maxNodeNotesView: 80,
  maxArtifactPath: 100,
  maxDependsOnPerNode: 64,
  maxEdges: 1024,
  maxOwnedFilesPerNode: 128,
  maxOwnedFilesPerPlan: 1024,
  maxPatternLength: 120,
  maxPatternSegments: 16,
  maxWildcardsPerPattern: 6,
  maxLeadingWildcardPatterns: 16,
  maxPathLength: 256,
  maxInterfacesPerList: 64,
  maxInterfaceRefsPerPlan: 512,
  maxInterfaceName: 80,
  maxFindings: 120,
  maxFindingSummary: 120,
  maxFindingNoteStored: 1000,
  maxFindingNoteView: 80,
  maxFindingSource: 40,
  maxDecisions: 24,
  maxPendingDecisionsAgent: 20,
  maxDecisionQuestion: 800,
  maxDecisionContext: 1200,
  maxDecisionOptions: 6,
  maxDecisionOptionLabel: 120,
  maxDecisionOptionId: 48,
  maxDecisionLinkedFindings: 20,
  maxDecisionAnswerStored: 2000,
  maxDecisionAnswerView: 200,
  maxDecisionAnswerNote: 1000,
  maxPolicyRules: 20,
  maxPolicyRuleId: 48,
  maxPolicyRuleDescription: 120,
  maxPolicyRulePattern: 200,
  maxPolicyRulePathGlob: 120,
  maxGateErrors: 40,
  maxGateWarnings: 20,
  maxGateIssueNodeIds: 8,
  maxGateCollisionPatterns: 3,
  maxGateIssueKey: 240,
  maxGateIssueDetail: 240,
  maxStampsPerNode: 100,
  maxLaunchesPerNode: 20,
  maxPlanTreeBytes: 8192,
  maxPlanBriefChars: 8000,
  maxConflictItems: 50,
  maxViewIdBytes: 64,
  maxThreadIdBytes: 4096,
  maxPlanNodeThreadIdBytesTotal: 54_000,
  maxTimestampLength: 32,
  maxVerifyListItems: 200,
  maxVerifyFileBytes: 524_288,
  maxPolicyViolations: 500,
  maxPolicyViolationText: 200,
  maxGateDpCells: 8_000_000,
  maxAmbientFiles: 16,
  maxWorkspacePath: 1024,
  maxReviewNote: 1000,
  maxPlanFullPageBytes: 1536 * 1024,
  maxMutateOps: 64,
} as const;

/** @public */
export const PLAN_FULL_PAGE_MAX_BYTES = PLAN_LIMITS.maxPlanFullPageBytes;

const PLAN_ID_PATTERN = /^plan_[A-Za-z0-9_-]{1,35}$/;
const PLAN_NODE_ID_PATTERN = /^[a-z0-9][a-z0-9-]{0,47}$/;
const PLAN_FINDING_ID_PATTERN = /^F[1-9][0-9]{0,4}$/;
const PLAN_FINDING_SOURCE_PATTERN = /^[a-z0-9._:-]{1,40}$/;
const PLAN_DECISION_ID_PATTERN = /^D[1-9][0-9]{0,4}$/;
/** @public */
export const PLAN_INTERFACE_PATTERN = /^[A-Za-z][A-Za-z0-9_.:/-]{0,79}$/;
const PLAN_OPTION_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,47}$/;
const PLAN_POLICY_RULE_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,47}$/;
const PLAN_LAUNCH_ATTEMPT_ID_PATTERN = /^la_[A-Za-z0-9_-]{1,37}$/;
/** @public */
export const PLAN_BASE_REF_PATTERN = /^[A-Za-z0-9._/@^~][A-Za-z0-9._/@^~-]{0,199}$/;
/** @public */
export const PLAN_COMMIT_SHA_PATTERN = /^([0-9a-f]{40}|[0-9a-f]{64})$/;
const PLAN_DIFF_HASH_PATTERN = /^[0-9a-f]{64}$/;
const PLAN_ASCII_ID_PATTERN = /^[\x21\x23-\x5b\x5d-\x7e]{1,64}$/;
const PLAN_THREAD_ID_PATTERN = /^[\x21\x23-\x5b\x5d-\x7e]{1,4096}$/;

export const PlanId = Schema.String.check(Schema.isPattern(PLAN_ID_PATTERN));
export type PlanId = typeof PlanId.Type;

export const PlanNodeId = Schema.String.check(Schema.isPattern(PLAN_NODE_ID_PATTERN));
export type PlanNodeId = typeof PlanNodeId.Type;

export const PlanFindingId = Schema.String.check(Schema.isPattern(PLAN_FINDING_ID_PATTERN));
export type PlanFindingId = typeof PlanFindingId.Type;

export const PlanFindingSource = Schema.String.check(Schema.isPattern(PLAN_FINDING_SOURCE_PATTERN));
export type PlanFindingSource = typeof PlanFindingSource.Type;

export const PlanDecisionId = Schema.String.check(Schema.isPattern(PLAN_DECISION_ID_PATTERN));
export type PlanDecisionId = typeof PlanDecisionId.Type;

export const PlanInterfaceName = Schema.String.check(Schema.isPattern(PLAN_INTERFACE_PATTERN));
export type PlanInterfaceName = typeof PlanInterfaceName.Type;

export const PlanOptionId = Schema.String.check(Schema.isPattern(PLAN_OPTION_ID_PATTERN));
export type PlanOptionId = typeof PlanOptionId.Type;

export const PlanPolicyRuleId = Schema.String.check(Schema.isPattern(PLAN_POLICY_RULE_ID_PATTERN));
export type PlanPolicyRuleId = typeof PlanPolicyRuleId.Type;

export const PlanLaunchAttemptId = Schema.String.check(
  Schema.isPattern(PLAN_LAUNCH_ATTEMPT_ID_PATTERN),
);
export type PlanLaunchAttemptId = typeof PlanLaunchAttemptId.Type;

export const PlanBaseRef = Schema.String.check(Schema.isPattern(PLAN_BASE_REF_PATTERN));
export type PlanBaseRef = typeof PlanBaseRef.Type;

export const PlanCommitSha = Schema.String.check(Schema.isPattern(PLAN_COMMIT_SHA_PATTERN));
export type PlanCommitSha = typeof PlanCommitSha.Type;

export const PlanCommitShaInput = Schema.String.check(Schema.isPattern(/^[0-9a-f]{7,64}$/));
export type PlanCommitShaInput = typeof PlanCommitShaInput.Type;

export const PlanDiffHash = Schema.String.check(Schema.isPattern(PLAN_DIFF_HASH_PATTERN));
export type PlanDiffHash = typeof PlanDiffHash.Type;

export const PlanViewId = Schema.String.check(Schema.isPattern(PLAN_ASCII_ID_PATTERN));
export type PlanViewId = typeof PlanViewId.Type;

/** @public */
export const PlanThreadId = Schema.String.check(Schema.isPattern(PLAN_THREAD_ID_PATTERN));
/** @public */
export type PlanThreadId = typeof PlanThreadId.Type;

const PlanTimestamp = Schema.String.check(
  Schema.isMinLength(1),
  Schema.isMaxLength(PLAN_LIMITS.maxTimestampLength),
);

export const PlanState = Schema.Literals(["active", "archived"]);
export type PlanState = typeof PlanState.Type;

export const PlanArchiveReason = Schema.Literals([
  "agent_replace",
  "owner_archive",
  "root_deleted",
]);
export type PlanArchiveReason = typeof PlanArchiveReason.Type;

export const PlanNodeKind = Schema.Literals([
  "seam",
  "lane",
  "build",
  "review",
  "decision",
  "hotfix",
  "milestone",
]);
export type PlanNodeKind = typeof PlanNodeKind.Type;

const PlanCreatableNodeKind = Schema.Literals(["seam", "lane", "build", "review", "hotfix"]);

export const PlanNodeStatus = Schema.Literals(["pending", "running", "done", "failed", "blocked"]);
export type PlanNodeStatus = typeof PlanNodeStatus.Type;

export const PlanBaseSource = Schema.Literals(["prepared", "manual", "unknown"]);
export type PlanBaseSource = typeof PlanBaseSource.Type;

export const PlanDoneVia = Schema.Literals(["verify", "report", "direct", "decision"]);
export type PlanDoneVia = typeof PlanDoneVia.Type;

const PLAN_REVIEW_SLOT_PATTERN = /^[a-z0-9._:-]{1,48}$/;
export const PlanReviewSlot = Schema.String.check(Schema.isPattern(PLAN_REVIEW_SLOT_PATTERN));
export type PlanReviewSlot = typeof PlanReviewSlot.Type;

const PLAN_EXCLUSIVE_RESOURCE_PATTERN = /^[a-z0-9._:-]{1,48}$/;
export const PlanExclusiveResource = Schema.String.check(
  Schema.isPattern(PLAN_EXCLUSIVE_RESOURCE_PATTERN),
);
export type PlanExclusiveResource = typeof PlanExclusiveResource.Type;

export const PlanFindingSeverity = Schema.Literals(["P0", "P1", "P2", "info"]);
export type PlanFindingSeverity = typeof PlanFindingSeverity.Type;

export const PlanFindingStatus = Schema.Literals([
  "open",
  "assigned",
  "verified_closed",
  "owner_deferred",
]);
export type PlanFindingStatus = typeof PlanFindingStatus.Type;

export const PlanDecisionStatus = Schema.Literals(["pending", "resolved"]);
export type PlanDecisionStatus = typeof PlanDecisionStatus.Type;

export const PlanPolicyScope = Schema.Literals(["added_lines", "all_lines"]);
export type PlanPolicyScope = typeof PlanPolicyScope.Type;

export const PlanPolicyBuiltin = Schema.Literals(["no_multiline_comments"]);
export type PlanPolicyBuiltin = typeof PlanPolicyBuiltin.Type;

const PLAN_GATE_ERROR_CODES = [
  "missing_dependency",
  "cycle",
  "unreachable",
  "file_collision",
  "interface_no_producer",
  "interface_multiple_producers",
  "interface_consumer_not_downstream",
  "kind_owns_files",
  "gate_budget_exceeded",
] as const;
export const PlanGateErrorCode = Schema.Literals(PLAN_GATE_ERROR_CODES);
export type PlanGateErrorCode = typeof PlanGateErrorCode.Type;

const PLAN_GATE_WARNING_CODES = [
  "review_without_target",
  "decision_gates_nothing",
  "isolated",
  "interface_unused",
] as const;
export const PlanGateWarningCode = Schema.Literals(PLAN_GATE_WARNING_CODES);
export type PlanGateWarningCode = typeof PlanGateWarningCode.Type;

export const PlanGateIssueCode = Schema.Literals([
  ...PLAN_GATE_ERROR_CODES,
  ...PLAN_GATE_WARNING_CODES,
]);
export type PlanGateIssueCode = typeof PlanGateIssueCode.Type;

export const PlanConflictReason = Schema.Literals([
  "already_resolved",
  "not_resolved",
  "prerequisites",
  "downstream_progressed",
  "running",
]);
export type PlanConflictReason = typeof PlanConflictReason.Type;

export const PlanVerifyFailureCode = Schema.Literals([
  "shared_checkout",
  "base_unknown",
  "lane_active",
  "checkout_moved",
  "not_a_repository",
  "base_not_ancestor",
  "dirty",
  "empty_diff",
  "scan_incomplete",
  "unsafe_path",
  "symlink_escape",
  "checkout_changed",
  "unparseable_patch",
  "policy_timeout",
  "policy_crash",
  "workspace_invalid",
  "baseline_lost",
  "foreign_idle",
  "submodule_dirty",
]);
export type PlanVerifyFailureCode = typeof PlanVerifyFailureCode.Type;

export const PlanToolAction = Schema.Literals([
  "plan_init",
  "plan_add_node",
  "plan_update_node",
  "plan_remove_node",
  "plan_mutate",
  "plan_policy",
  "plan_tree",
  "plan_ready",
  "plan_validate",
  "plan_brief",
  "plan_coverage",
  "plan_decisions",
  "plan_verify_lane",
  "plan_full",
  "plan_request_review",
  "plan_approve",
  "plan_reject",
  "finding_add",
  "finding_update",
  "decision_add",
  "plan_compact",
  "plan_findings",
  "plan_adopt_run",
]);
export type PlanToolAction = typeof PlanToolAction.Type;

export const PolicyRule = Schema.Struct({
  id: PlanPolicyRuleId,
  description: Schema.String.check(
    Schema.isMinLength(1),
    Schema.isMaxLength(PLAN_LIMITS.maxPolicyRuleDescription),
  ),
  pattern: Schema.String.check(
    Schema.isMinLength(1),
    Schema.isMaxLength(PLAN_LIMITS.maxPolicyRulePattern),
  ),
  flags: Schema.optionalKey(Schema.Literal("i")),
  pathGlob: Schema.optionalKey(
    Schema.String.check(
      Schema.isMinLength(1),
      Schema.isMaxLength(PLAN_LIMITS.maxPolicyRulePathGlob),
    ),
  ),
  scope: PlanPolicyScope,
});
export type PolicyRule = typeof PolicyRule.Type;

export const Policy = Schema.Struct({
  rules: Schema.Array(PolicyRule).check(Schema.isMaxLength(PLAN_LIMITS.maxPolicyRules)),
  builtins: Schema.Array(PlanPolicyBuiltin).check(Schema.isMaxLength(8)),
});
export type Policy = typeof Policy.Type;

const OwnedPattern = Schema.String.check(
  Schema.isMinLength(1),
  Schema.isMaxLength(PLAN_LIMITS.maxPatternLength),
);

export const PlanWorkspace = Schema.Union([
  Schema.Struct({ mode: Schema.Literal("worktree") }),
  Schema.Struct({
    mode: Schema.Literal("shared"),
    path: Schema.String.check(
      Schema.isMinLength(1),
      Schema.isMaxLength(PLAN_LIMITS.maxWorkspacePath),
    ),
  }),
]);
export type PlanWorkspace = typeof PlanWorkspace.Type;

export const PlanEvidenceKind = Schema.Literals(["commit", "tree"]);
export type PlanEvidenceKind = typeof PlanEvidenceKind.Type;

export const NodeInput = Schema.Struct({
  nodeId: PlanNodeId,
  title: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxNodeTitle)),
  kind: PlanCreatableNodeKind,
  dependsOn: Schema.optionalKey(
    Schema.Array(PlanNodeId).check(Schema.isMaxLength(PLAN_LIMITS.maxDependsOnPerNode)),
  ),
  ownedFiles: Schema.optionalKey(
    Schema.Array(OwnedPattern).check(Schema.isMaxLength(PLAN_LIMITS.maxOwnedFilesPerNode)),
  ),
  produces: Schema.optionalKey(
    Schema.Array(PlanInterfaceName).check(Schema.isMaxLength(PLAN_LIMITS.maxInterfacesPerList)),
  ),
  consumes: Schema.optionalKey(
    Schema.Array(PlanInterfaceName).check(Schema.isMaxLength(PLAN_LIMITS.maxInterfacesPerList)),
  ),
  allowEmpty: Schema.optionalKey(Schema.Boolean),
  artifactPath: Schema.optionalKey(
    Schema.NullOr(
      Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxArtifactPath)),
    ),
  ),
  notes: Schema.optionalKey(
    Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxNodeNotesStored))),
  ),
  spec: Schema.optionalKey(
    Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxNodeSpecStored))),
  ),
  sortKey: Schema.optionalKey(Schema.Int),
  status: Schema.optionalKey(Schema.Literals(["pending", "done"])),
  attestedSha: Schema.optionalKey(PlanCommitShaInput),
  reviewSlot: Schema.optionalKey(PlanReviewSlot),
  exclusiveResource: Schema.optionalKey(PlanExclusiveResource),
});
export type NodeInput = typeof NodeInput.Type;

const ShapePatchFields = {
  title: Schema.optionalKey(
    Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxNodeTitle)),
  ),
  dependsOn: Schema.optionalKey(
    Schema.Array(PlanNodeId).check(Schema.isMaxLength(PLAN_LIMITS.maxDependsOnPerNode)),
  ),
  ownedFiles: Schema.optionalKey(
    Schema.Array(OwnedPattern).check(Schema.isMaxLength(PLAN_LIMITS.maxOwnedFilesPerNode)),
  ),
  produces: Schema.optionalKey(
    Schema.Array(PlanInterfaceName).check(Schema.isMaxLength(PLAN_LIMITS.maxInterfacesPerList)),
  ),
  consumes: Schema.optionalKey(
    Schema.Array(PlanInterfaceName).check(Schema.isMaxLength(PLAN_LIMITS.maxInterfacesPerList)),
  ),
  allowEmpty: Schema.optionalKey(Schema.Boolean),
  artifactPath: Schema.optionalKey(
    Schema.NullOr(
      Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxArtifactPath)),
    ),
  ),
  notes: Schema.optionalKey(
    Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxNodeNotesStored))),
  ),
  spec: Schema.optionalKey(
    Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxNodeSpecStored))),
  ),
  sortKey: Schema.optionalKey(Schema.Int),
  reviewSlot: Schema.optionalKey(Schema.NullOr(PlanReviewSlot)),
  exclusiveResource: Schema.optionalKey(Schema.NullOr(PlanExclusiveResource)),
};

export const PlanMutateOp = Schema.Union([
  Schema.Struct({
    op: Schema.Literal("add"),
    node: NodeInput.mapFields(Struct.omit(["status", "attestedSha"])),
  }),
  Schema.Struct({
    op: Schema.Literal("update"),
    nodeId: PlanNodeId,
    ...ShapePatchFields,
  }),
  Schema.Struct({
    op: Schema.Literal("remove"),
    nodeId: PlanNodeId,
  }),
]);
export type PlanMutateOp = typeof PlanMutateOp.Type;

export const PatternPair = Schema.Tuple([Schema.Int, Schema.Int]);
export type PatternPair = typeof PatternPair.Type;

export const ValidationIssue = Schema.Struct({
  code: PlanGateIssueCode,
  key: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxGateIssueKey)),
  nodeIds: Schema.Array(PlanNodeId).check(Schema.isMaxLength(PLAN_LIMITS.maxGateIssueNodeIds)),
  patterns: Schema.optionalKey(
    Schema.Array(PatternPair).check(Schema.isMaxLength(PLAN_LIMITS.maxGateCollisionPatterns)),
  ),
  interface: Schema.optionalKey(PlanInterfaceName),
  detail: Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxGateIssueDetail)),
});
export type ValidationIssue = typeof ValidationIssue.Type;

export const GateView = Schema.Struct({
  valid: Schema.Boolean,
  totalErrors: Schema.Int,
  totalWarnings: Schema.Int,
  errors: Schema.Array(ValidationIssue).check(Schema.isMaxLength(PLAN_LIMITS.maxGateErrors)),
  warnings: Schema.Array(ValidationIssue).check(Schema.isMaxLength(PLAN_LIMITS.maxGateWarnings)),
  truncated: Schema.Boolean,
});
export type GateView = typeof GateView.Type;

export const PlanOpenFindingsCount = Schema.Struct({
  total: Schema.Int,
  p0: Schema.Int,
  unassigned: Schema.Int,
});
export type PlanOpenFindingsCount = typeof PlanOpenFindingsCount.Type;

export const PlanCounts = Schema.Struct({
  running: Schema.Int,
  ready: Schema.Int,
  blocked: Schema.Int,
  pending: Schema.Int,
  done: Schema.Int,
  failed: Schema.Int,
  pendingDecisions: Schema.Int,
  decisionsAwaitingPrerequisites: Schema.Int,
  openFindings: PlanOpenFindingsCount,
  complete: Schema.Boolean,
  pendingReview: Schema.optionalKey(NonNegativeInt),
  compacted: Schema.optionalKey(NonNegativeInt),
});
export type PlanCounts = typeof PlanCounts.Type;

export const StampView = Schema.Struct({
  stampId: Schema.Int,
  launchAttemptId: PlanLaunchAttemptId,
  baseCommitSha: PlanCommitSha,
  verifiedHeadSha: PlanCommitSha,
  diffHash: PlanDiffHash,
  policyRevision: Schema.Int,
  changedCount: Schema.Int,
  verifiedBy: PlanViewId,
  verifiedAt: PlanTimestamp,
  evidenceKind: Schema.optionalKey(PlanEvidenceKind),
  baseTree: Schema.optionalKey(Schema.NullOr(PlanCommitSha)),
  verifiedCommitSha: Schema.optionalKey(Schema.NullOr(PlanCommitSha)),
});
export type StampView = typeof StampView.Type;

export const PlanNodeView = Schema.Struct({
  nodeId: PlanNodeId,
  title: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxNodeTitle)),
  kind: PlanNodeKind,
  status: PlanNodeStatus,
  allowEmpty: Schema.Boolean,
  ownedFiles: Schema.Array(OwnedPattern).check(
    Schema.isMaxLength(PLAN_LIMITS.maxOwnedFilesPerNode),
  ),
  produces: Schema.Array(PlanInterfaceName).check(
    Schema.isMaxLength(PLAN_LIMITS.maxInterfacesPerList),
  ),
  consumes: Schema.Array(PlanInterfaceName).check(
    Schema.isMaxLength(PLAN_LIMITS.maxInterfacesPerList),
  ),
  launchAttemptId: Schema.NullOr(PlanLaunchAttemptId),
  launchCount: Schema.Int,
  threadId: Schema.NullOr(PlanThreadId),
  taskId: Schema.NullOr(PlanViewId),
  threadEnded: Schema.Boolean,
  worktreeBound: Schema.Boolean,
  baseCommitSha: Schema.NullOr(PlanCommitSha),
  baseSource: Schema.NullOr(PlanBaseSource),
  verifiedHeadSha: Schema.NullOr(PlanCommitSha),
  stamp: Schema.NullOr(StampView),
  artifactPath: Schema.NullOr(
    Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxArtifactPath)),
  ),
  notes: Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxNodeNotesView))),
  notesTruncated: Schema.Boolean,
  sortKey: Schema.Int,
  revision: Schema.Int,
  createdAt: PlanTimestamp,
  updatedAt: PlanTimestamp,
  startedAt: Schema.NullOr(PlanTimestamp),
  finishedAt: Schema.NullOr(PlanTimestamp),
  doneVia: Schema.optionalKey(Schema.NullOr(PlanDoneVia)),
  attestedSha: Schema.optionalKey(Schema.NullOr(PlanCommitSha)),
  reviewSlot: Schema.optionalKey(Schema.NullOr(PlanReviewSlot)),
  exclusiveResource: Schema.optionalKey(Schema.NullOr(PlanExclusiveResource)),
  reuseThreadId: Schema.optionalKey(Schema.NullOr(PlanThreadId)),
  reviewPending: Schema.optionalKey(Schema.Boolean),
  compactedCount: Schema.optionalKey(NonNegativeInt),
});
export type PlanNodeView = typeof PlanNodeView.Type;

export const PlanEdgeView = Schema.Struct({
  nodeId: PlanNodeId,
  dependsOn: PlanNodeId,
});
export type PlanEdgeView = typeof PlanEdgeView.Type;

export const FindingView = Schema.Struct({
  findingId: PlanFindingId,
  source: PlanFindingSource,
  severity: PlanFindingSeverity,
  summary: Schema.String.check(
    Schema.isMinLength(1),
    Schema.isMaxLength(PLAN_LIMITS.maxFindingSummary),
  ),
  nodeId: Schema.NullOr(PlanNodeId),
  status: PlanFindingStatus,
  deferredBy: Schema.NullOr(PlanDecisionId),
  note: Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxFindingNoteView))),
  noteTruncated: Schema.Boolean,
  createdBy: PlanViewId,
  closedBy: Schema.NullOr(PlanViewId),
  revision: Schema.Int,
  createdAt: PlanTimestamp,
  updatedAt: PlanTimestamp,
});
export type FindingView = typeof FindingView.Type;

export const DecisionOption = Schema.Struct({
  id: PlanOptionId,
  label: Schema.String.check(
    Schema.isMinLength(1),
    Schema.isMaxLength(PLAN_LIMITS.maxDecisionOptionLabel),
  ),
});
export type DecisionOption = typeof DecisionOption.Type;

export const DecisionPrerequisite = Schema.Struct({
  nodeId: PlanNodeId,
  status: PlanNodeStatus,
});
export type DecisionPrerequisite = typeof DecisionPrerequisite.Type;

export const DecisionView = Schema.Struct({
  decisionId: PlanDecisionId,
  nodeId: PlanNodeId,
  question: Schema.String.check(
    Schema.isMinLength(1),
    Schema.isMaxLength(PLAN_LIMITS.maxDecisionQuestion),
  ),
  options: Schema.Array(DecisionOption).check(Schema.isMaxLength(PLAN_LIMITS.maxDecisionOptions)),
  linkedFindingIds: Schema.Array(PlanFindingId).check(
    Schema.isMaxLength(PLAN_LIMITS.maxDecisionLinkedFindings),
  ),
  deferredFindingIds: Schema.Array(PlanFindingId).check(
    Schema.isMaxLength(PLAN_LIMITS.maxDecisionLinkedFindings),
  ),
  prerequisites: Schema.Array(DecisionPrerequisite).check(
    Schema.isMaxLength(PLAN_LIMITS.maxDependsOnPerNode),
  ),
  status: PlanDecisionStatus,
  answer: Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxDecisionAnswerView))),
  answerTruncated: Schema.Boolean,
  optionId: Schema.NullOr(PlanOptionId),
  resolvedBy: Schema.NullOr(PlanViewId),
  resolvedAt: Schema.NullOr(PlanTimestamp),
  createdBy: PlanViewId,
  revision: Schema.Int,
  createdAt: PlanTimestamp,
  updatedAt: PlanTimestamp,
  context: Schema.optionalKey(
    Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxDecisionContext))),
  ),
  supersedesDecisionId: Schema.optionalKey(Schema.NullOr(PlanDecisionId)),
});
export type DecisionView = typeof DecisionView.Type;

export const PlanReviewState = Schema.Literals([
  "unreviewed",
  "in_review",
  "approved",
  "owner_approved",
]);
export type PlanReviewState = typeof PlanReviewState.Type;

export const PlanReviewView = Schema.Struct({
  state: PlanReviewState,
  structuralRevision: Schema.Int,
  reviewRevision: Schema.NullOr(Schema.Int),
  reviewGeneration: Schema.Int,
  reviewerThreadId: Schema.NullOr(PlanThreadId),
  reason: Schema.NullOr(Schema.Literals(["rejected", "changed", "revoked"])),
  note: Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxReviewNote))),
  reviewedAt: Schema.NullOr(PlanTimestamp),
});
export type PlanReviewView = typeof PlanReviewView.Type;

export const PlanHeader = Schema.Struct({
  planId: PlanId,
  rootThreadId: PlanThreadId,
  title: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxPlanTitle)),
  state: PlanState,
  policy: Policy,
  policyRevision: Schema.Int,
  revision: Schema.Int,
  createdBy: PlanViewId,
  createdAt: PlanTimestamp,
  updatedAt: PlanTimestamp,
  workspace: Schema.optionalKey(PlanWorkspace),
  ambientFiles: Schema.optionalKey(
    Schema.Array(OwnedPattern).check(Schema.isMaxLength(PLAN_LIMITS.maxAmbientFiles)),
  ),
  review: Schema.optionalKey(PlanReviewView),
});
export type PlanHeader = typeof PlanHeader.Type;

export const PlanView = Schema.Struct({
  plan: Schema.NullOr(PlanHeader),
  nodes: Schema.Array(PlanNodeView).check(Schema.isMaxLength(PLAN_LIMITS.maxNodes)),
  edges: Schema.Array(PlanEdgeView).check(Schema.isMaxLength(PLAN_LIMITS.maxEdges)),
  findings: Schema.Array(FindingView).check(Schema.isMaxLength(PLAN_LIMITS.maxFindings)),
  decisions: Schema.Array(DecisionView).check(Schema.isMaxLength(PLAN_LIMITS.maxDecisions)),
  gate: GateView,
  counts: PlanCounts,
}).check(
  Schema.makeFilter(
    (view) =>
      view.nodes.reduce(
        (sum, node) => sum + (node.threadId?.length ?? 0) + (node.reuseThreadId?.length ?? 0),
        0,
      ) <= PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal,
  ),
);
export type PlanView = typeof PlanView.Type;

export const PlanFullNode = Schema.Struct({
  nodeId: PlanNodeId,
  title: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxNodeTitle)),
  kind: PlanNodeKind,
  status: PlanNodeStatus,
  dependsOn: Schema.Array(PlanNodeId).check(Schema.isMaxLength(PLAN_LIMITS.maxDependsOnPerNode)),
  ownedFiles: Schema.Array(OwnedPattern).check(
    Schema.isMaxLength(PLAN_LIMITS.maxOwnedFilesPerNode),
  ),
  produces: Schema.Array(PlanInterfaceName).check(
    Schema.isMaxLength(PLAN_LIMITS.maxInterfacesPerList),
  ),
  consumes: Schema.Array(PlanInterfaceName).check(
    Schema.isMaxLength(PLAN_LIMITS.maxInterfacesPerList),
  ),
  allowEmpty: Schema.Boolean,
  artifactPath: Schema.NullOr(
    Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxArtifactPath)),
  ),
  notes: Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxNodeNotesStored))),
  spec: Schema.optionalKey(
    Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxNodeSpecStored))),
  ),
  doneVia: Schema.NullOr(PlanDoneVia),
  attestedSha: Schema.NullOr(PlanCommitSha),
  reviewSlot: Schema.NullOr(PlanReviewSlot),
  exclusiveResource: Schema.NullOr(PlanExclusiveResource),
  sortKey: Schema.Int,
  reviewPending: Schema.optionalKey(Schema.Boolean),
});
export type PlanFullNode = typeof PlanFullNode.Type;

export const PlanFullMeta = Schema.Struct({
  title: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxPlanTitle)),
  policy: Policy,
  workspace: Schema.optionalKey(PlanWorkspace),
  ambientFiles: Schema.optionalKey(
    Schema.Array(OwnedPattern).check(Schema.isMaxLength(PLAN_LIMITS.maxAmbientFiles)),
  ),
});
export type PlanFullMeta = typeof PlanFullMeta.Type;

export const PlanFullDecision = Schema.Struct({
  decisionId: PlanDecisionId,
  nodeId: PlanNodeId,
  question: Schema.String.check(
    Schema.isMinLength(1),
    Schema.isMaxLength(PLAN_LIMITS.maxDecisionQuestion),
  ),
  options: Schema.Array(DecisionOption).check(Schema.isMaxLength(PLAN_LIMITS.maxDecisionOptions)),
  status: PlanDecisionStatus,
  answer: Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxDecisionAnswerView))),
  context: Schema.optionalKey(
    Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxDecisionContext))),
  ),
  supersedesDecisionId: Schema.optionalKey(Schema.NullOr(PlanDecisionId)),
});
export type PlanFullDecision = typeof PlanFullDecision.Type;

export const PlanFullFinding = Schema.Struct({
  findingId: PlanFindingId,
  severity: PlanFindingSeverity,
  summary: Schema.String.check(
    Schema.isMinLength(1),
    Schema.isMaxLength(PLAN_LIMITS.maxFindingSummary),
  ),
  nodeId: Schema.NullOr(PlanNodeId),
  status: PlanFindingStatus,
  note: Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxFindingNoteStored))),
});
export type PlanFullFinding = typeof PlanFullFinding.Type;

export const PlanFullView = Schema.Struct({
  meta: Schema.optionalKey(PlanFullMeta),
  decisions: Schema.optionalKey(
    Schema.Array(PlanFullDecision).check(Schema.isMaxLength(PLAN_LIMITS.maxDecisions)),
  ),
  openFindings: Schema.optionalKey(
    Schema.Array(PlanFullFinding).check(Schema.isMaxLength(PLAN_LIMITS.maxFindings)),
  ),
  nodes: Schema.Array(PlanFullNode).check(Schema.isMaxLength(100)),
  page: Schema.Struct({
    structuralRevision: Schema.Int,
    offset: Schema.Int,
    total: Schema.Int,
  }),
});
export type PlanFullView = typeof PlanFullView.Type;

export const PlanPolicyViolation = Schema.Struct({
  ruleId: Schema.String,
  path: Schema.String,
  line: Schema.Int,
  text: Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxPolicyViolationText)),
});
export type PlanPolicyViolation = typeof PlanPolicyViolation.Type;

export const PlanVerifyError = Schema.Struct({
  code: PlanVerifyFailureCode,
  detail: Schema.String,
  path: Schema.optionalKey(Schema.String),
  size: Schema.optionalKey(Schema.Int),
  totalBytes: Schema.optionalKey(Schema.Int),
  files: Schema.optionalKey(Schema.Int),
});
export type PlanVerifyError = typeof PlanVerifyError.Type;

export const PlanVerifyStats = Schema.Struct({
  changedCount: Schema.Int,
  scannedFiles: Schema.Int,
  totalBytes: Schema.Int,
  unscanned: Schema.Array(Schema.String).check(Schema.isMaxLength(PLAN_LIMITS.maxVerifyListItems)),
  unscannedCount: Schema.Int,
  binary: Schema.Array(Schema.String).check(Schema.isMaxLength(PLAN_LIMITS.maxVerifyListItems)),
  binaryCount: Schema.Int,
  violationsTruncated: Schema.optionalKey(Schema.Boolean),
});
export type PlanVerifyStats = typeof PlanVerifyStats.Type;

export const PlanVerifyResult = Schema.Struct({
  ok: Schema.Boolean,
  nodeId: PlanNodeId,
  launchAttemptId: Schema.NullOr(PlanLaunchAttemptId),
  base: Schema.NullOr(PlanCommitSha),
  baseSource: Schema.NullOr(PlanBaseSource),
  head: Schema.NullOr(PlanCommitSha),
  diffHash: Schema.NullOr(PlanDiffHash),
  changed: Schema.Array(Schema.String).check(Schema.isMaxLength(PLAN_LIMITS.maxVerifyListItems)),
  changedCount: Schema.Int,
  strays: Schema.Array(Schema.String).check(Schema.isMaxLength(PLAN_LIMITS.maxVerifyListItems)),
  straysCount: Schema.Int,
  dirty: Schema.Array(Schema.String).check(Schema.isMaxLength(PLAN_LIMITS.maxVerifyListItems)),
  dirtyCount: Schema.Int,
  violations: Schema.Array(PlanPolicyViolation).check(
    Schema.isMaxLength(PLAN_LIMITS.maxVerifyListItems),
  ),
  violationsCount: Schema.Int,
  policyErrors: Schema.Array(PlanVerifyError),
  policyErrorsCount: Schema.optionalKey(Schema.Int),
  stats: PlanVerifyStats,
  stamped: Schema.Boolean,
  done: Schema.Boolean,
  stampId: Schema.optionalKey(Schema.NullOr(Schema.Int)),
  blockedBy: Schema.optionalKey(Schema.Struct({ findings: Schema.Array(PlanFindingId) })),
  mode: Schema.optionalKey(Schema.Literals(["worktree", "shared"])),
  foreign: Schema.optionalKey(
    Schema.Array(Schema.String).check(Schema.isMaxLength(PLAN_LIMITS.maxVerifyListItems)),
  ),
  foreignCount: Schema.optionalKey(Schema.Int),
  ambientCount: Schema.optionalKey(Schema.Int),
});
export type PlanVerifyResult = typeof PlanVerifyResult.Type;

export const PlanToolInput = Schema.Struct({
  action: PlanToolAction,
  planId: Schema.optionalKey(PlanId),
  expectedRevision: Schema.optionalKey(Schema.Int),
  replace: Schema.optionalKey(Schema.Boolean),
  title: Schema.optionalKey(
    Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxPlanTitle)),
  ),
  nodes: Schema.optionalKey(
    Schema.Array(NodeInput).check(Schema.isMaxLength(PLAN_LIMITS.maxNodes)),
  ),
  ops: Schema.optionalKey(
    Schema.Array(PlanMutateOp).check(
      Schema.isMinLength(1),
      Schema.isMaxLength(PLAN_LIMITS.maxMutateOps),
    ),
  ),
  nodeId: Schema.optionalKey(PlanNodeId),
  kind: Schema.optionalKey(PlanCreatableNodeKind),
  status: Schema.optionalKey(Schema.Union([PlanNodeStatus, PlanFindingStatus])),
  dependsOn: Schema.optionalKey(
    Schema.Array(PlanNodeId).check(Schema.isMaxLength(PLAN_LIMITS.maxDependsOnPerNode)),
  ),
  gates: Schema.optionalKey(
    Schema.Array(PlanNodeId).check(Schema.isMaxLength(PLAN_LIMITS.maxDependsOnPerNode)),
  ),
  ownedFiles: Schema.optionalKey(
    Schema.Array(OwnedPattern).check(Schema.isMaxLength(PLAN_LIMITS.maxOwnedFilesPerNode)),
  ),
  produces: Schema.optionalKey(
    Schema.Array(PlanInterfaceName).check(Schema.isMaxLength(PLAN_LIMITS.maxInterfacesPerList)),
  ),
  consumes: Schema.optionalKey(
    Schema.Array(PlanInterfaceName).check(Schema.isMaxLength(PLAN_LIMITS.maxInterfacesPerList)),
  ),
  allowEmpty: Schema.optionalKey(Schema.Boolean),
  artifactPath: Schema.optionalKey(
    Schema.NullOr(
      Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxArtifactPath)),
    ),
  ),
  notes: Schema.optionalKey(
    Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxNodeNotesStored))),
  ),
  spec: Schema.optionalKey(
    Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxNodeSpecStored))),
  ),
  sortKey: Schema.optionalKey(Schema.Int),
  threadId: Schema.optionalKey(PlanThreadId),
  baseRef: Schema.optionalKey(PlanBaseRef),
  attestedSha: Schema.optionalKey(PlanCommitShaInput),
  reviewSlot: Schema.optionalKey(Schema.NullOr(PlanReviewSlot)),
  exclusiveResource: Schema.optionalKey(Schema.NullOr(PlanExclusiveResource)),
  workspace: Schema.optionalKey(PlanWorkspace),
  ambientFiles: Schema.optionalKey(
    Schema.Array(OwnedPattern).check(Schema.isMaxLength(PLAN_LIMITS.maxAmbientFiles)),
  ),
  markDone: Schema.optionalKey(Schema.Boolean),
  policy: Schema.optionalKey(Policy),
  findingId: Schema.optionalKey(PlanFindingId),
  source: Schema.optionalKey(PlanFindingSource),
  severity: Schema.optionalKey(PlanFindingSeverity),
  summary: Schema.optionalKey(
    Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxFindingSummary)),
  ),
  note: Schema.optionalKey(
    Schema.NullOr(Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxFindingNoteStored))),
  ),
  question: Schema.optionalKey(
    Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxDecisionQuestion)),
  ),
  context: Schema.optionalKey(
    Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxDecisionContext)),
  ),
  supersedesDecisionId: Schema.optionalKey(PlanDecisionId),
  options: Schema.optionalKey(
    Schema.Array(DecisionOption).check(Schema.isMaxLength(PLAN_LIMITS.maxDecisionOptions)),
  ),
  linkedFindingIds: Schema.optionalKey(
    Schema.Array(PlanFindingId).check(Schema.isMaxLength(PLAN_LIMITS.maxDecisionLinkedFindings)),
  ),
  reviewRevision: Schema.optionalKey(Schema.Int),
  reviewGeneration: Schema.optionalKey(Schema.Int),
  cursor: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(200))),
  limit: Schema.optionalKey(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 100 }))),
  includeDone: Schema.optionalKey(Schema.Boolean),
  statuses: Schema.optionalKey(
    Schema.Array(PlanNodeStatus).check(Schema.isMinLength(1), Schema.isMaxLength(5)),
  ),
  nodeIds: Schema.optionalKey(
    Schema.Array(PlanNodeId).check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxNodes)),
  ),
  carryOverActive: Schema.optionalKey(Schema.Boolean),
});
export type PlanToolInput = typeof PlanToolInput.Type;

export const PlanToolResult = Schema.Struct({
  action: PlanToolAction,
  planId: Schema.NullOr(PlanId),
  planRevision: Schema.optionalKey(Schema.Int),
  tree: Schema.optionalKey(Schema.String),
  brief: Schema.optionalKey(Schema.String),
  view: Schema.optionalKey(PlanView),
  ready: Schema.optionalKey(Schema.Array(PlanNodeView)),
  held: Schema.optionalKey(
    Schema.Array(
      Schema.Struct({
        nodeId: PlanNodeId,
        heldBy: PlanNodeId,
        reason: Schema.Literals(["files", "slot", "resource"]),
        key: Schema.optionalKey(Schema.String),
      }),
    ),
  ),
  gate: Schema.optionalKey(GateView),
  counts: Schema.optionalKey(PlanCounts),
  node: Schema.optionalKey(PlanNodeView),
  nodes: Schema.optionalKey(Schema.Array(PlanNodeView)),
  finding: Schema.optionalKey(FindingView),
  findings: Schema.optionalKey(Schema.Array(FindingView)),
  findingCounts: Schema.optionalKey(
    Schema.Struct({
      total: Schema.Int,
      open: Schema.Int,
      assigned: Schema.Int,
      resolved: Schema.Int,
      deferred: Schema.Int,
    }),
  ),
  decision: Schema.optionalKey(DecisionView),
  decisions: Schema.optionalKey(Schema.Array(DecisionView)),
  policy: Schema.optionalKey(Policy),
  policyRevision: Schema.optionalKey(Schema.Int),
  verify: Schema.optionalKey(PlanVerifyResult),
  removedNodeId: Schema.optionalKey(PlanNodeId),
  removedNodeIds: Schema.optionalKey(Schema.Array(PlanNodeId)),
  review: Schema.optionalKey(PlanReviewView),
  full: Schema.optionalKey(Schema.NullOr(PlanFullView)),
  nextCursor: Schema.optionalKey(Schema.NullOr(Schema.String)),
  warning: Schema.optionalKey(Schema.String),
});
export type PlanToolResult = typeof PlanToolResult.Type;

export const DecisionAnswerOption = Schema.Struct({
  kind: Schema.Literal("option"),
  optionId: PlanOptionId,
  note: Schema.optionalKey(
    Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxDecisionAnswerNote)),
  ),
});
export type DecisionAnswerOption = typeof DecisionAnswerOption.Type;

// Preserve optional `note` through decode so step 12 can reject custom+note with 422 instead of stripping it.
export const DecisionAnswerCustom = Schema.Struct({
  kind: Schema.Literal("custom"),
  text: Schema.String.check(
    Schema.isMinLength(1),
    Schema.isMaxLength(PLAN_LIMITS.maxDecisionAnswerStored),
  ),
  note: Schema.optionalKey(
    Schema.String.check(Schema.isMaxLength(PLAN_LIMITS.maxDecisionAnswerNote)),
  ),
});
export type DecisionAnswerCustom = typeof DecisionAnswerCustom.Type;

export const DecisionAnswerInput = Schema.Union([DecisionAnswerOption, DecisionAnswerCustom]);
export type DecisionAnswerInput = typeof DecisionAnswerInput.Type;

export const ResolveDecisionRequest = Schema.Struct({
  expectedRevision: Schema.Int,
  answer: DecisionAnswerInput,
  deferLinkedFindings: Schema.Boolean,
});
export type ResolveDecisionRequest = typeof ResolveDecisionRequest.Type;

export const ResolveDecisionResponse = Schema.Struct({
  version: Schema.Literal(PLAN_API_VERSION),
  planRevision: Schema.Int,
  decision: DecisionView,
  newlyReady: Schema.Array(PlanNodeId),
  notified: Schema.Array(PlanThreadId),
});
export type ResolveDecisionResponse = typeof ResolveDecisionResponse.Type;

export const ResolveDecisionsBatchItem = Schema.Struct({
  decisionId: PlanDecisionId,
  expectedRevision: Schema.Int,
  answer: DecisionAnswerInput,
  deferLinkedFindings: Schema.optionalKey(Schema.Boolean),
});
export type ResolveDecisionsBatchItem = typeof ResolveDecisionsBatchItem.Type;

export const ResolveDecisionsBatchRequest = Schema.Struct({
  items: Schema.Array(ResolveDecisionsBatchItem)
    .check(Schema.isMinLength(1), Schema.isMaxLength(PLAN_LIMITS.maxDecisions))
    .check(
      Schema.makeFilter(
        (items) =>
          new Set(items.map((item) => item.decisionId)).size === items.length ||
          "Decision IDs in a batch resolve request must be unique.",
      ),
    ),
});
export type ResolveDecisionsBatchRequest = typeof ResolveDecisionsBatchRequest.Type;

export const ResolveDecisionsBatchResponse = Schema.Struct({
  version: Schema.Literal(PLAN_API_VERSION),
  planRevision: Schema.Int,
  resolvedDecisionIds: Schema.Array(PlanDecisionId),
  deferredFindingIds: Schema.Array(PlanFindingId),
  newlyReady: Schema.Array(PlanNodeId),
  notified: Schema.Array(PlanThreadId),
  view: PlanView,
});
export type ResolveDecisionsBatchResponse = typeof ResolveDecisionsBatchResponse.Type;

export const ReopenDecisionRequest = Schema.Struct({
  expectedRevision: Schema.Int,
});
export type ReopenDecisionRequest = typeof ReopenDecisionRequest.Type;

export const ReopenDecisionResponse = Schema.Struct({
  version: Schema.Literal(PLAN_API_VERSION),
  planRevision: Schema.Int,
  decision: DecisionView,
  reopenedFindings: Schema.Array(PlanFindingId),
});
export type ReopenDecisionResponse = typeof ReopenDecisionResponse.Type;

export const ArchivePlanRequest = Schema.Struct({
  expectedRevision: Schema.Int,
});
export type ArchivePlanRequest = typeof ArchivePlanRequest.Type;

export const ArchivePlanResponse = Schema.Struct({
  version: Schema.Literal(PLAN_API_VERSION),
  planId: PlanId,
  archivedAt: PlanTimestamp,
});
export type ArchivePlanResponse = typeof ArchivePlanResponse.Type;

/** For POST /plans/:planId/review, 409 stale `currentRevision` carries the plan's structural revision. */
export const SetPlanReviewRequest = Schema.Struct({
  action: Schema.Literals(["approve", "revoke"]),
  expectedStructuralRevision: Schema.Int,
  expectedReviewGeneration: Schema.Int,
});
export type SetPlanReviewRequest = typeof SetPlanReviewRequest.Type;

export const SetPlanReviewResponse = Schema.Struct({
  version: Schema.Literal(PLAN_API_VERSION),
  planId: PlanId,
  planRevision: Schema.Int,
  review: PlanReviewView,
});
export type SetPlanReviewResponse = typeof SetPlanReviewResponse.Type;

export const PlanConflict = Schema.Struct({
  reason: PlanConflictReason,
  affected: Schema.optionalKey(
    Schema.Array(PlanNodeId).check(Schema.isMaxLength(PLAN_LIMITS.maxConflictItems)),
  ),
  prerequisites: Schema.optionalKey(
    Schema.Array(DecisionPrerequisite).check(Schema.isMaxLength(PLAN_LIMITS.maxConflictItems)),
  ),
});
export type PlanConflict = typeof PlanConflict.Type;

export const emptyPlanView = (): PlanView => ({
  plan: null,
  nodes: [],
  edges: [],
  findings: [],
  decisions: [],
  gate: {
    valid: true,
    totalErrors: 0,
    totalWarnings: 0,
    errors: [],
    warnings: [],
    truncated: false,
  },
  counts: {
    running: 0,
    ready: 0,
    blocked: 0,
    pending: 0,
    done: 0,
    failed: 0,
    pendingDecisions: 0,
    decisionsAwaitingPrerequisites: 0,
    openFindings: { total: 0, p0: 0, unassigned: 0 },
    complete: false,
  },
});

/** @public */
export const computePlanViewMaxBytes = (
  limits: Readonly<Record<keyof typeof PLAN_LIMITS, number>> = PLAN_LIMITS,
) => {
  const freeTextUnits =
    limits.maxPlanTitle +
    limits.maxWorkspacePath +
    limits.maxReviewNote +
    limits.maxThreadIdBytes +
    limits.maxAmbientFiles * limits.maxPatternLength +
    limits.maxNodes * limits.maxNodeTitle +
    limits.maxNodes * limits.maxNodeNotesView +
    limits.maxNodes * limits.maxArtifactPath +
    limits.maxOwnedFilesPerPlan * limits.maxPatternLength +
    limits.maxFindings * limits.maxFindingSummary +
    limits.maxFindings * limits.maxFindingNoteView +
    limits.maxDecisions * limits.maxDecisionQuestion +
    limits.maxDecisions * limits.maxDecisionContext +
    limits.maxDecisions * limits.maxDecisionOptions * limits.maxDecisionOptionLabel +
    limits.maxDecisions * limits.maxDecisionAnswerView +
    limits.maxPolicyRules *
      (limits.maxPolicyRuleDescription +
        limits.maxPolicyRulePattern +
        limits.maxPolicyRulePathGlob);

  const asciiStructureBytes =
    256 +
    760 +
    110 +
    limits.maxNodes * 260 +
    limits.maxThreadIdBytes +
    limits.maxViewIdBytes +
    limits.maxPlanNodeThreadIdBytesTotal +
    limits.maxNodes * (1240 + 184 + 2 * limits.maxViewIdBytes) +
    limits.maxEdges * 126 +
    limits.maxOwnedFilesPerPlan * 4 +
    limits.maxInterfaceRefsPerPlan * 84 +
    limits.maxFindings * (392 + 2 * limits.maxViewIdBytes) +
    limits.maxDecisions * (1264 + limits.maxDependsOnPerNode * 84 + 2 * limits.maxViewIdBytes) +
    (limits.maxGateErrors + limits.maxGateWarnings) * 1100 +
    limits.maxPolicyRules * 140;

  return {
    freeTextUnits,
    freeTextBytes: freeTextUnits * PLAN_VIEW_JSON_EXPANSION,
    asciiStructureBytes,
    totalBytes: freeTextUnits * PLAN_VIEW_JSON_EXPANSION + asciiStructureBytes,
  };
};

/** @public */
export const computePlanFullPageMaxBytes = (
  limits: Readonly<Record<keyof typeof PLAN_LIMITS, number>> = PLAN_LIMITS,
) => {
  const policyUnits =
    limits.maxPolicyRules *
    (limits.maxPolicyRuleDescription + limits.maxPolicyRulePattern + limits.maxPolicyRulePathGlob);
  const metaUnits =
    limits.maxPlanTitle +
    limits.maxWorkspacePath +
    limits.maxReviewNote +
    limits.maxAmbientFiles * limits.maxPatternLength +
    policyUnits +
    limits.maxDecisions *
      (limits.maxDecisionQuestion +
        limits.maxDecisionContext +
        limits.maxDecisionOptions * limits.maxDecisionOptionLabel +
        limits.maxDecisionAnswerView) +
    limits.maxFindings * (limits.maxFindingSummary + limits.maxFindingNoteStored);
  const metaStructure =
    512 +
    limits.maxPolicyRules * 140 +
    limits.maxDecisions * (198 + 48 + limits.maxDecisionOptions * (40 + 48)) +
    limits.maxFindings * (150 + 48) +
    256 +
    limits.maxThreadIdBytes;
  const nodeUnits =
    limits.maxNodeTitle +
    limits.maxNodeNotesStored +
    limits.maxNodeSpecStored +
    limits.maxArtifactPath +
    limits.maxOwnedFilesPerNode * limits.maxPatternLength;
  const nodeStructure =
    608 +
    limits.maxDependsOnPerNode * (limits.maxViewIdBytes + 4) +
    limits.maxOwnedFilesPerNode * 4 +
    2 * limits.maxInterfacesPerList * (limits.maxInterfaceName + 4);
  const metaBytes = metaUnits * PLAN_VIEW_JSON_EXPANSION + metaStructure;
  const nodeBytes = nodeUnits * PLAN_VIEW_JSON_EXPANSION + nodeStructure;
  return { metaBytes, nodeBytes, total: metaBytes + nodeBytes };
};

export type PlanExclusiveHold = { readonly kind: "slot" | "resource"; readonly key: string };

type ExclusiveNodeRef = {
  readonly nodeId: string;
  readonly kind: string;
  readonly reviewSlot?: string | null | undefined;
  readonly exclusiveResource?: string | null | undefined;
};

/** @public */
export const exclusiveHolds = (n: {
  readonly kind: string;
  readonly reviewSlot?: string | null | undefined;
  readonly exclusiveResource?: string | null | undefined;
}): ReadonlyArray<PlanExclusiveHold> => [
  ...(n.kind === "review" && n.reviewSlot ? [{ kind: "slot" as const, key: n.reviewSlot }] : []),
  ...(n.exclusiveResource ? [{ kind: "resource" as const, key: n.exclusiveResource }] : []),
];

/** First running node (other than `node`) holding any of `node`'s holds. */
export const findExclusiveHolder = <
  N extends ExclusiveNodeRef & { readonly status?: string | undefined },
>(
  nodes: ReadonlyArray<N>,
  node: ExclusiveNodeRef,
): { readonly hold: PlanExclusiveHold; readonly holder: N } | null => {
  const holds = exclusiveHolds(node);
  if (holds.length === 0) return null;
  for (const other of nodes) {
    if (other.nodeId === node.nodeId || other.status !== "running") continue;
    for (const hold of holds) {
      if (
        (hold.kind === "slot" && other.kind === "review" && other.reviewSlot === hold.key) ||
        (hold.kind === "resource" && other.exclusiveResource === hold.key)
      ) {
        return { hold, holder: other };
      }
    }
  }
  return null;
};

/** @public */
export const exclusiveHoldText = (h: PlanExclusiveHold): string =>
  h.kind === "slot" ? `review slot "${h.key}"` : `resource "${h.key}"`;
