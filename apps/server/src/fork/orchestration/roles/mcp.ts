import {
  NodeId,
  OrchestratorMcpDelegateTaskInput,
  OrchestratorMcpDelegateTaskResult,
  OrchestratorMcpFailure,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import * as McpInvocationContext from "../../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../../mcp/McpToolAccess.ts";
import * as OrchestratorMcpService from "../../../mcp/OrchestratorMcpService.ts";
import * as ProviderAdapterRegistry from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import * as ServerSettingsService from "../../../serverSettings.ts";
import { delegateRequestKey } from "../admission.ts";
import { delegationRefusal, liveDelegation } from "../agentPolicy.ts";
import { delegateRouted } from "../delegate.ts";
import { requireMember } from "../gate.ts";
import { MEMBER_TASK_LIMIT } from "../instructions.ts";
import { launchPlanNode, type PlanError } from "../plan.ts";
import { PlanExclusiveResource, PlanId, PlanNodeId, PlanThreadId } from "../planWire.ts";
import {
  normalizeReason,
  normalizeSubject,
  REASON_MAX,
  SUBJECT_MAX,
  type ReviewOptions,
} from "../reviewContinuity.ts";
import { OrchStale, OrchStore, type RoleGuidelineRow } from "../store.ts";
import { orchestrationMembersOnly, refusalText } from "../visibility.ts";
import {
  EXCLUDE_MODELS_LIMIT,
  GuidelineLayer,
  GuidelinesDelivery,
  GuidelineStatus,
  GuidelinesSummary,
  RoleRoute,
  SkipReason,
  UPSTREAM_ROLES,
} from "../wire.ts";
import { defaultRoleGuideline } from "./catalog.ts";
import { roleGuidelinesPreview } from "./guidelines.ts";
import { computeRootRoles, rootLaunchOf } from "./live.ts";
import { effortOptionValue } from "./modelMatch.ts";
import { partLaunchRefusal, visibleTo } from "./parts.ts";
import {
  loadRoles,
  RoleInvalid,
  RoleNotFound,
  ROLE_SLUG_PATTERN,
  saveRoleGuideline,
} from "./store.ts";

const RouteTargetView = Schema.Struct({
  providerInstanceId: Schema.String,
  model: Schema.String,
  effort: Schema.NullOr(Schema.String),
});

const OrchRolesResult = Schema.Struct({
  rootThreadId: ThreadId,
  roles: Schema.Array(
    Schema.Struct({
      slug: Schema.String,
      label: Schema.String,
      kind: Schema.Literals(["core", "preset", "custom"]),
      base: Schema.NullOr(Schema.String),
      ownedBy: Schema.optionalKey(Schema.String),
      upstreamRole: Schema.Literals(UPSTREAM_ROLES),
      chain: Schema.Array(
        Schema.Struct({
          providerInstanceId: Schema.String,
          model: Schema.String,
          effort: Schema.NullOr(Schema.String),
          disabled: Schema.optionalKey(Schema.Literal(true)),
        }),
      ),
      overridden: Schema.Boolean,
      guidelines: GuidelinesSummary,
      route: Schema.Struct({
        target: Schema.NullOr(RouteTargetView),
        via: Schema.String,
        skipped: Schema.Array(
          Schema.Struct({
            providerInstanceId: Schema.String,
            model: Schema.String,
            reason: SkipReason,
            until: Schema.optionalKey(Schema.String),
          }),
        ),
      }),
    }),
  ),
});
type OrchRolesResult = typeof OrchRolesResult.Type;

const fields = OrchestratorMcpDelegateTaskInput.fields;

const OrchDelegateInput = Schema.Struct({
  role: Schema.String.check(Schema.isPattern(ROLE_SLUG_PATTERN)).annotate({
    description: "A role slug from t3_orch_roles or the roles note.",
  }),
  task: fields.task.check(Schema.isMaxLength(MEMBER_TASK_LIMIT)),
  title: fields.title,
  isolation: fields.isolation,
  mode: fields.mode,
  timeoutMs: fields.timeoutMs,
  clientRequestId: fields.clientRequestId,
  runtimeMode: fields.runtimeMode,
  interactionMode: fields.interactionMode,
  excludeModels: Schema.optional(
    Schema.Array(Schema.String).check(Schema.isMaxLength(EXCLUDE_MODELS_LIMIT)).annotate({
      description:
        "Models this task must not run on, as a model slug or providerInstanceId/model; for a reviewer that must differ from the author.",
    }),
  ),
  planNodeId: Schema.optional(
    PlanNodeId.annotate({
      description:
        "Launches a ready plan node in the plan's workspace (its own worktree, or the shared checkout when the plan is shared) with its deterministic brief prepended.",
    }),
  ),
  planId: Schema.optional(
    PlanId.annotate({
      description: "Optional active plan id guard when launching planNodeId.",
    }),
  ),
  expectedRevision: Schema.optional(
    Schema.Int.annotate({
      description: "Optional node revision guard when launching planNodeId.",
    }),
  ),
  subject: Schema.optional(
    Schema.String.check(
      Schema.isMinLength(1),
      Schema.isMaxLength(SUBJECT_MAX),
      Schema.isPattern(/^[A-Za-z0-9#._:/ -]+$/),
    ).annotate({
      description:
        "Reviewer roles: what is reviewed, such as pr-123 or lane:auth. Give the same subject only for a related follow-up review: its reviewer is reused with t3_orch_send, at most 3 reviews in all (1 + 2 re-checks), then a new reviewer starts. A new subject, or none, starts a new reviewer.",
    }),
  ),
  freshReview: Schema.optional(
    Schema.Literal(true).annotate({
      description:
        "Reviewer roles: start a new reviewer although one already reviews this subject. Needs `reason`.",
    }),
  ),
  reason: Schema.optional(
    Schema.String.check(Schema.isMaxLength(REASON_MAX)).annotate({
      description: "Why a second reviewer is wanted; required with freshReview.",
    }),
  ),
  exclusiveResource: Schema.optional(
    PlanExclusiveResource.annotate({
      description:
        'Ad-hoc only (cannot combine with planNodeId): at most one live delegate or running plan node in this tree may hold this resource at a time (e.g. "cargo-build").',
    }),
  ),
  reviewerThreadId: Schema.optional(
    PlanThreadId.annotate({
      description:
        "With planNodeId on a review node: send the node to this existing reviewer thread of the tree instead of a new one. Without it, a node with a reviewSlot reuses the slot's last reviewer. A reviewer is reused for related reviews only, at most 3 reviews in all; after that the node starts a fresh one. Rejected while another running node holds the thread, slot, or exclusiveResource.",
    }),
  ),
});
type OrchDelegateInput = typeof OrchDelegateInput.Type;

const OrchDelegateResult = Schema.Struct({
  ...OrchestratorMcpDelegateTaskResult.fields,
  route: RoleRoute,
  guidelines: Schema.NullOr(GuidelinesDelivery),
  note: Schema.optional(Schema.String),
  reused: Schema.optional(Schema.Struct({ previousThreadId: ThreadId, round: Schema.Int })),
});
type OrchDelegateOut = typeof OrchDelegateResult.Type;

const GuidelineSlug = Schema.String.check(Schema.isPattern(/^(\*|[a-z][a-z0-9-]{1,39})$/)).annotate(
  {
    description:
      "`*` (all roles) or a role slug from t3_orch_roles. Required for `get`, `set`, and `reset_default`; ignored by `list`.",
  },
);

const GUIDELINE_ACTIONS = ["list", "get", "set", "reset_default"] as const;

const OrchGuidelinesInput = Schema.Struct({
  action: Schema.Literals(GUIDELINE_ACTIONS).annotate({
    description:
      '`list`: summary metadata for all live roles (no bodies). `get`: stored global/root texts, built-in default text, and local effective preview for `slug`. `set`: write `text` (or `""` to clear) at `scope` (`root` or `global`) with `expectedRevision`. `reset_default`: restore global built-in default for `slug` with `expectedRevision`.',
  }),
  slug: Schema.optional(GuidelineSlug),
  scope: Schema.optional(
    Schema.Literals(["global", "root"]).annotate({
      description:
        "Required for `set`: `root` (this tree only; preferred) or `global` (all future trees; requires full-access default-mode caller, not fenced-link). For `reset_default`, omit or pass `global` (`root` is refused). Ignored by `list` and `get`.",
    }),
  ),
  text: Schema.optional(
    Schema.String.check(Schema.isMaxLength(4096)).annotate({
      description:
        'Required for `set` (UTF-8 <= 4,096 bytes, no NUL; pass `""` to clear). Ignored by `list`, `get`, and `reset_default`.',
    }),
  ),
  expectedRevision: Schema.optional(
    Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)).annotate({
      description:
        "Required for `set` and `reset_default`: the current revision of the target scope from `list` or `get` (0 if never set). Ignored by `list` and `get`.",
    }),
  ),
});
type OrchGuidelinesInput = typeof OrchGuidelinesInput.Type;

const StoredGuidelineMeta = Schema.Struct({
  bytes: Schema.Int,
  revision: Schema.Int,
  cleared: Schema.Boolean,
});

const StoredGuidelineDetail = Schema.Struct({
  ...StoredGuidelineMeta.fields,
  text: Schema.String,
});

const GuidelineListEntry = Schema.Struct({
  slug: Schema.String,
  global: StoredGuidelineMeta,
  root: StoredGuidelineMeta,
  builtInDefault: Schema.NullOr(
    Schema.Struct({ bytes: Schema.Int, matchesGlobal: Schema.Boolean }),
  ),
});

const GuidelineDetailEntry = Schema.Struct({
  slug: Schema.String,
  global: StoredGuidelineDetail,
  root: StoredGuidelineDetail,
  builtInDefault: Schema.NullOr(
    Schema.Struct({ bytes: Schema.Int, matchesGlobal: Schema.Boolean, text: Schema.String }),
  ),
});

const GuidelinesPreviewView = Schema.Struct({
  role: Schema.String,
  rendered: Schema.String,
  bytes: Schema.Int,
  budget: Schema.Int,
  sections: Schema.Array(
    Schema.Struct({
      layer: GuidelineLayer,
      applies: Schema.String,
      inherited: Schema.Boolean,
      path: Schema.NullOr(Schema.String),
      status: GuidelineStatus,
      bytes: Schema.Int,
      revision: Schema.Int,
    }),
  ),
});

const GuidelineWriteOutcome = Schema.Struct({
  scope: Schema.Literals(["global", "root"]),
  slug: Schema.String,
  bytes: Schema.Int,
  revision: Schema.Int,
});

const OrchGuidelinesResult = Schema.Struct({
  action: Schema.Literals(GUIDELINE_ACTIONS),
  rootThreadId: ThreadId,
  entries: Schema.optionalKey(Schema.Array(GuidelineListEntry)),
  entry: Schema.optionalKey(GuidelineDetailEntry),
  written: Schema.optionalKey(GuidelineWriteOutcome),
  preview: Schema.optionalKey(GuidelinesPreviewView),
});
type OrchGuidelinesResult = typeof OrchGuidelinesResult.Type;

const routingDependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
  OrchStore,
  ProviderRegistry.ProviderRegistry,
  ProviderAdapterRegistry.ProviderAdapterRegistryV2,
  ProjectService.ProjectService,
  ServerSettingsService.ServerSettingsService,
];

const OrchRolesTool = Tool.make("t3_orch_roles", {
  description:
    "The owner's roles for this orchestration tree: each role's model chain and the target t3_orch_delegate would pick now, with skipped models and why. Read-only.",
  success: OrchRolesResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: routingDependencies,
})
  .annotate(Tool.Title, "Show orchestration roles")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, orchestrationMembersOnly);

const OrchDelegateTool = Tool.make("t3_orch_delegate", {
  description:
    "Start one child agent by role: the owner's model chain for that role picks the provider and model, skipping limited ones. Same task rules as delegate_task; keep `taskId` for task_status and task_cancel. No secrets in `task`. Role guidelines are attached to the task for you; don't restate them. `planNodeId` launches a ready plan node in the plan's workspace (own worktree, or the shared checkout) with its brief. A node with exclusiveResource waits while another running node of the plan holds the same resource. An ad-hoc delegate may pass exclusiveResource too, in the same resource namespace as plan nodes.",
  parameters: OrchDelegateInput,
  success: OrchDelegateResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [...routingDependencies, OrchestratorMcpService.OrchestratorMcpService],
})
  .annotate(Tool.Title, "Delegate a child task by role")
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, orchestrationMembersOnly);

const OrchGuidelinesTool = Tool.make("t3_orch_guidelines", {
  description:
    'Inspect or edit standing role guidelines that attach automatically to delegated children. Repo files live at `.umcode/roles/<slug>.md` and `.umcode/roles/_all.md` (for `*`, all roles). `list` returns metadata, revisions, and default-match flags for all live roles (no bodies). `get` returns stored global/root texts, built-in default text, and a preview for a local delegation from this tree\'s root checkout (including the `repo` layer; for `*`, all wildcard layers). `set` writes `text` (`""` clears) at `scope` `root` (this tree; preferred) or `global` (all future trees; full-access default-mode only). `reset_default` restores a built-in global default. `set` and `reset_default` require `expectedRevision` for the target scope from `list`/`get`.',
  parameters: OrchGuidelinesInput,
  success: OrchGuidelinesResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    OrchStore,
    ProjectService.ProjectService,
  ],
})
  .annotate(Tool.Title, "Read or edit role guidelines")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, true)
  .annotate(Tool.Idempotent, false)
  .annotate(McpSchema.EnabledWhen, orchestrationMembersOnly);

export const OrchRolesToolkit = Toolkit.make(OrchRolesTool, OrchDelegateTool, OrchGuidelinesTool);

const isFailure = Schema.is(OrchestratorMcpFailure);

const asFailure = (
  error:
    | PlanError
    | OrchestratorMcpFailure
    | OrchStale
    | RoleInvalid
    | RoleNotFound
    | { readonly message: string },
) => {
  if (isFailure(error)) return error;
  if ("_tag" in error) {
    switch (error._tag) {
      case "OrchStale":
        return new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `stale: current revision ${error.currentRevision}; call get and reapply your edit.`,
        });
      case "RoleInvalid":
        return new OrchestratorMcpFailure({ code: "invalid_request", message: error.message });
      case "RoleNotFound":
        return new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `Unknown role ${error.slug}.`,
        });
      case "PlanStale":
        return new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `stale: ${error.message}`,
        });
      case "PlanNotFound":
      case "PlanConflictError":
      case "PlanInvalid":
      case "PlanForbidden":
        return new OrchestratorMcpFailure({ code: "invalid_request", message: error.message });
    }
  }
  return new OrchestratorMcpFailure({
    code: "orchestration_error",
    message: String(error.message),
  });
};

const handleRoles = Effect.fn("orchestration.roles")(function* () {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  const caller = yield* requireMember(scope, "t3_orch_roles");
  const root = caller.membership.rootThreadId;
  const computed = yield* computeRootRoles(root);
  return {
    rootThreadId: ThreadId.make(root),
    roles: computed.roles.filter(visibleTo(caller.membership.roleSlug)).map((role) => {
      const route = computed.routes[role.slug];
      return {
        slug: role.slug,
        label: role.label,
        kind: role.kind,
        base: role.inheritsFrom,
        ...(role.ownedBy === null ? {} : { ownedBy: role.ownedBy }),
        upstreamRole: role.upstreamRole,
        chain: role.effectiveChain.map(({ entry }) => ({
          providerInstanceId: entry.providerInstanceId,
          model: entry.model,
          effort: effortOptionValue(entry.options),
          ...(entry.disabled === true ? { disabled: true as const } : {}),
        })),
        overridden: role.overridden,
        guidelines: role.guidelines,
        route: {
          target:
            route?.target == null
              ? null
              : {
                  providerInstanceId: route.target.providerInstanceId,
                  model: route.target.model,
                  effort: route.target.effort ?? null,
                },
          via: route?.via ?? "unconfigured",
          skipped: (route?.skipped ?? []).map((skip) => ({
            providerInstanceId: skip.entry.providerInstanceId,
            model: skip.entry.model,
            reason: skip.reason,
            ...(skip.until === undefined ? {} : { until: skip.until }),
          })),
        },
      };
    }),
  } satisfies OrchRolesResult;
}, Effect.mapError(asFailure));

/** A plan review node's re-check: one queued message to its previous reviewer, shaped like a delegate result. */
const sendRecheck = Effect.fn("orchestration.planRecheck")(function* (
  service: OrchestratorMcpService.OrchestratorMcpServiceShape,
  planScope: McpInvocationContext.McpInvocationScope,
  input: {
    readonly threadId: string;
    readonly round: number;
    readonly message: string;
    readonly clientRequestId: string;
    readonly roleSlug: string;
  },
): Effect.fn.Return<
  { readonly childThreadId: string; readonly taskId: string; readonly raw: OrchDelegateOut },
  OrchestratorMcpFailure,
  ThreadManagementService.ThreadManagementService
> {
  const sent = yield* service.sendToThread(planScope, {
    threadId: ThreadId.make(input.threadId),
    message: input.message,
    mode: "queue",
    clientRequestId: input.clientRequestId as never,
  });
  if (sent.taskId == null) {
    return yield* new OrchestratorMcpFailure({
      code: "orchestration_error",
      message: `The re-check reached ${input.threadId} but did not create a follow-up task.`,
    });
  }
  const status = yield* service.taskStatus(planScope, NodeId.make(sent.taskId));
  return {
    childThreadId: ThreadId.make(input.threadId),
    taskId: status.taskId,
    raw: {
      ...status,
      guidelines: null,
      route: {
        roleSlug: input.roleSlug,
        via: "reused" as const,
        entryIndex: -1,
        target: null,
        skipped: [],
      },
      reused: { previousThreadId: ThreadId.make(input.threadId), round: input.round },
    },
  };
});

const handleDelegate = Effect.fn("orchestration.delegateByRole")(function* (
  input: OrchDelegateInput,
) {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  const caller = yield* requireMember(scope, "t3_orch_delegate");
  const service = yield* OrchestratorMcpService.OrchestratorMcpService;
  const roles = yield* loadRoles();
  const callerRoleSlug = caller.membership.roleSlug;
  const role = roles.find((candidate) => candidate.slug === input.role);
  if (role === undefined) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: `Unknown role ${input.role}. Roles: ${roles
        .filter(visibleTo(callerRoleSlug))
        .map((candidate) => candidate.slug)
        .join(", ")}.`,
    });
  }
  const store = yield* OrchStore;
  const originKey =
    input.clientRequestId !== undefined && input.planNodeId === undefined
      ? delegateRequestKey(scope.requestNamespace, input.clientRequestId, false)
      : null;
  const recorded =
    originKey === null
      ? false
      : (yield* store.getRoute(originKey)) !== null ||
        (yield* store.reservationByKey("local_delegate", originKey)) !== null;
  const mode = recorded ? null : yield* store.getMode(caller.membership.rootThreadId);
  const refusal =
    mode === null
      ? null
      : partLaunchRefusal({
          callerRoleSlug,
          target: role,
          roles,
          childDepth: caller.membership.depth + 1,
          maxDepth: mode.maxDepth,
        });
  if (refusal !== null) {
    return yield* new OrchestratorMcpFailure({ code: "invalid_request", message: refusal });
  }
  const {
    role: _slug,
    excludeModels,
    planNodeId,
    planId,
    expectedRevision,
    subject: rawSubject,
    freshReview,
    reason: rawReason,
    reviewerThreadId,
    exclusiveResource,
    ...rest
  } = input;
  if (exclusiveResource !== undefined && planNodeId !== undefined) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message:
        "exclusiveResource cannot be combined with planNodeId; declare exclusiveResource on the plan node instead.",
    });
  }
  if (reviewerThreadId !== undefined) {
    if (planNodeId === undefined) {
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "reviewerThreadId requires planNodeId of a review node.",
      });
    }
    if (freshReview === true) {
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "reviewerThreadId cannot be combined with freshReview.",
      });
    }
  }
  const subject = rawSubject === undefined ? null : normalizeSubject(rawSubject);
  if (subject === undefined) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: `subject must be 1-${SUBJECT_MAX} characters of letters, digits and # . _ : / space -.`,
    });
  }
  const reason = rawReason === undefined ? undefined : normalizeReason(rawReason);
  if (freshReview === true && reason === undefined) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: `freshReview needs a reason of 1-${REASON_MAX} characters.`,
    });
  }
  const fresh = freshReview === true && reason !== undefined ? { reason } : null;
  const upstreamRole = UPSTREAM_ROLES.find((candidate) => candidate === role.upstreamRole);
  const reviewOf = (reviewSubject: string | null, skipCheck: boolean): ReviewOptions | undefined =>
    role.upstreamRole === "review" ? { subject: reviewSubject, fresh, skipCheck } : undefined;
  const formatDelegated = (
    delegated: Effect.Success<ReturnType<typeof delegateRouted>>,
  ): OrchDelegateOut => ({
    ...delegated.result,
    guidelines: delegated.guidelines,
    route: delegated.route ?? {
      roleSlug: role.slug,
      via: "unconfigured" as const,
      entryIndex: -1,
      target: null,
      skipped: [],
    },
    ...(delegated.note === undefined ? {} : { note: delegated.note }),
  });
  if (planNodeId !== undefined) {
    return yield* launchPlanNode({
      scope,
      rootThreadId: caller.membership.rootThreadId,
      callerKind: caller.membership.kind,
      planNodeId,
      planId,
      expectedRevision,
      task: rest.task,
      isolation: rest.isolation,
      clientRequestId: rest.clientRequestId,
      freshReview: fresh !== null,
      reviewerThreadId,
      reviewer: {
        roleSlug: role.slug,
        excludeModels,
        runtimeMode: rest.runtimeMode,
        interactionMode: rest.interactionMode,
      },
      dispatch: (launch) =>
        launch.reuse !== undefined
          ? sendRecheck(service, launch.planScope, {
              threadId: launch.reuse.threadId,
              round: launch.reuse.round,
              message: launch.task,
              clientRequestId: launch.clientRequestId,
              roleSlug: role.slug,
            })
          : delegateRouted(
              launch.planScope,
              {
                ...rest,
                task: launch.task,
                ...(launch.isolation === undefined ? {} : { isolation: launch.isolation }),
                clientRequestId: launch.clientRequestId,
                ...(upstreamRole === undefined ? {} : { role: upstreamRole }),
              },
              (next) =>
                service.delegateTask(
                  launch.planScope,
                  next,
                  launch.workspace === undefined ? undefined : { planWorkspace: launch.workspace },
                ),
              {
                roleSlug: role.slug,
                excludeModels,
                review: reviewOf(launch.subject, true),
              },
            ).pipe(
              Effect.map((delegated) => {
                const raw = formatDelegated(delegated);
                return {
                  childThreadId: delegated.result.childThreadId,
                  taskId: delegated.result.taskId,
                  raw:
                    launch.note === undefined || raw.note !== undefined
                      ? raw
                      : { ...raw, note: launch.note },
                } as { childThreadId: string | null; taskId: string; raw: OrchDelegateOut };
              }),
            ),
    });
  }
  const delegated = yield* delegateRouted(
    scope,
    { ...rest, ...(upstreamRole === undefined ? {} : { role: upstreamRole }) },
    (next) => service.delegateTask(scope, next),
    { roleSlug: role.slug, excludeModels, review: reviewOf(subject, false), exclusiveResource },
  );
  return formatDelegated(delegated);
}, Effect.mapError(asFailure));

const encoder = new TextEncoder();
const byteLength = (text: string): number => encoder.encode(text).length;

const invalidRequest = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

const guidelineMeta = (row: RoleGuidelineRow | undefined) => {
  const bytes = row === undefined ? 0 : byteLength(row.text);
  const revision = row?.revision ?? 0;
  return { bytes, revision, cleared: revision > 0 && bytes === 0 };
};

interface GuidelineRowIndex {
  readonly global: ReadonlyMap<string, RoleGuidelineRow>;
  readonly root: ReadonlyMap<string, RoleGuidelineRow>;
}

const indexGuidelineRows = (rows: ReadonlyArray<RoleGuidelineRow>): GuidelineRowIndex => {
  const global = new Map<string, RoleGuidelineRow>();
  const root = new Map<string, RoleGuidelineRow>();
  for (const row of rows) {
    if (row.layer === "global") global.set(row.slug, row);
    else root.set(row.slug, row);
  }
  return { global, root };
};

const guidelineDetail = (index: GuidelineRowIndex, slug: string) => {
  const global = index.global.get(slug);
  const root = index.root.get(slug);
  const defaultText = defaultRoleGuideline(slug);
  return {
    slug,
    global: { ...guidelineMeta(global), text: global?.text ?? "" },
    root: { ...guidelineMeta(root), text: root?.text ?? "" },
    builtInDefault:
      defaultText === null
        ? null
        : {
            bytes: byteLength(defaultText),
            matchesGlobal: global?.text === defaultText,
            text: defaultText,
          },
  } satisfies typeof GuidelineDetailEntry.Type;
};

const guidelineListEntry = (index: GuidelineRowIndex, slug: string) => {
  const { global, root, builtInDefault } = guidelineDetail(index, slug);
  const { text: _globalText, ...globalMeta } = global;
  const { text: _rootText, ...rootMeta } = root;
  return {
    slug,
    global: globalMeta,
    root: rootMeta,
    builtInDefault:
      builtInDefault === null
        ? null
        : { bytes: builtInDefault.bytes, matchesGlobal: builtInDefault.matchesGlobal },
  } satisfies typeof GuidelineListEntry.Type;
};

const handleGuidelines = Effect.fn("orchestration.guidelines")(function* (
  input: OrchGuidelinesInput,
) {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  const caller = yield* requireMember(scope, "t3_orch_guidelines");
  const store = yield* OrchStore;
  const live = yield* liveDelegation(store, caller.membership);
  if (live === null) return yield* invalidRequest(refusalText("t3_orch_guidelines"));
  if (!live.canDelegate) return yield* invalidRequest(delegationRefusal(caller.membership));
  const root = caller.membership.rootThreadId;
  const rootThreadId = ThreadId.make(root);
  const roles = yield* loadRoles();
  if (input.action === "list") {
    const index = indexGuidelineRows(yield* store.listRoleGuidelines(root));
    return {
      action: "list",
      rootThreadId,
      entries: [
        "*",
        ...roles.filter(visibleTo(caller.membership.roleSlug)).map((role) => role.slug),
      ].map((slug) => guidelineListEntry(index, slug)),
    } satisfies OrchGuidelinesResult;
  }
  const { slug } = input;
  if (slug === undefined) {
    return yield* invalidRequest(`slug is required for ${input.action}.`);
  }
  const role = roles.find((candidate) => candidate.slug === slug);
  if (slug !== "*" && role === undefined) {
    return yield* invalidRequest(
      `Unknown role ${slug}. Roles: ${["*", ...roles.map((candidate) => candidate.slug)].join(", ")}.`,
    );
  }
  const reread = store.listRoleGuidelines(root).pipe(
    Effect.tapError((error) =>
      Effect.logWarning("Could not reread role guidelines after a write.", { error }),
    ),
    Effect.option,
    Effect.map(Option.map((rows) => guidelineDetail(indexGuidelineRows(rows), slug))),
  );
  if (input.action === "get") {
    const rows = yield* store.listRoleGuidelines(root);
    const launch = yield* rootLaunchOf(root).pipe(Effect.orElseSucceed(() => null));
    const preview = yield* roleGuidelinesPreview({
      root,
      cwd: launch?.cwd ?? null,
      rows,
      role: { slug, base: slug === "*" ? null : (role?.inheritsFrom ?? null) },
    }).pipe(
      Effect.map((rendered): typeof GuidelinesPreviewView.Type => ({
        role: rendered.slug,
        rendered: rendered.rendered,
        bytes: rendered.bytes,
        budget: rendered.budget,
        sections: rendered.sections.map(
          ({ layer, applies, inherited, path, status, bytes, revision }) => ({
            layer,
            applies,
            inherited,
            path,
            status,
            bytes,
            revision,
          }),
        ),
      })),
      Effect.tapError((error) =>
        Effect.logWarning("Could not preview role guidelines.", { error }),
      ),
      Effect.option,
    );
    return {
      action: "get",
      rootThreadId,
      entry: guidelineDetail(indexGuidelineRows(rows), slug),
      ...(Option.isSome(preview) ? { preview: preview.value } : {}),
    } satisfies OrchGuidelinesResult;
  }
  if (input.action === "set") {
    if (
      input.scope === undefined ||
      input.text === undefined ||
      input.expectedRevision === undefined
    ) {
      return yield* invalidRequest(
        'set requires scope, text (use "" to clear), and expectedRevision from list or get.',
      );
    }
    const written = yield* saveRoleGuideline(input.scope === "global" ? null : root, slug, {
      text: input.text,
      expectedRevision: input.expectedRevision,
    });
    const entry = yield* reread;
    return {
      action: "set",
      rootThreadId,
      written: { scope: input.scope, slug, bytes: written.bytes, revision: written.revision },
      ...(Option.isSome(entry) ? { entry: entry.value } : {}),
    } satisfies OrchGuidelinesResult;
  }
  if (input.scope === "root") {
    return yield* invalidRequest(
      'reset_default restores the global default; to clear this tree\'s override call set with scope "root" and text "".',
    );
  }
  if (input.expectedRevision === undefined) {
    return yield* invalidRequest(
      "reset_default requires expectedRevision (the global revision from list or get).",
    );
  }
  const defaultText = defaultRoleGuideline(slug);
  if (defaultText === null) {
    return yield* invalidRequest(
      `Role ${slug} has no built-in default (*, implementer, tester, speccer, reviewer, lead, researcher).`,
    );
  }
  const written = yield* saveRoleGuideline(null, slug, {
    text: defaultText,
    expectedRevision: input.expectedRevision,
  });
  const entry = yield* reread;
  return {
    action: "reset_default",
    rootThreadId,
    written: { scope: "global", slug, bytes: written.bytes, revision: written.revision },
    ...(Option.isSome(entry) ? { entry: entry.value } : {}),
  } satisfies OrchGuidelinesResult;
}, Effect.mapError(asFailure));

const isGuidelinesRead = (input: OrchGuidelinesInput): boolean =>
  input.action === "list" || input.action === "get";

const isGlobalGuidelinesWrite = (input: OrchGuidelinesInput): boolean =>
  (input.action === "set" && input.scope === "global") ||
  (input.action === "reset_default" && input.scope !== "root");

export const rolesHandlersLayer = McpToolAccess.toLayer(OrchRolesToolkit, {
  t3_orch_roles: McpToolAccess.readsAsCaller(handleRoles),
  t3_orch_delegate: McpToolAccess.actsAsCaller(handleDelegate),
  t3_orch_guidelines: McpToolAccess.either(
    isGuidelinesRead,
    McpToolAccess.readsAsCaller(handleGuidelines),
    McpToolAccess.either(
      isGlobalGuidelinesWrite,
      McpToolAccess.writesEnvironment((input: OrchGuidelinesInput) => handleGuidelines(input)),
      McpToolAccess.actsAsCaller(handleGuidelines),
    ),
  ),
});
