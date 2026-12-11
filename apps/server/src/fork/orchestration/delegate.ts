import {
  CommandId,
  OrchestratorMcpFailure,
  ThreadId,
  type OrchestratorMcpDelegateTaskInput,
  type OrchestratorMcpDelegateTaskResult,
} from "@t3tools/contracts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as OrchestratorMcpService from "../../mcp/OrchestratorMcpService.ts";
import * as PeerForwarding from "../../peer/PeerForwarding.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettingsService from "../../serverSettings.ts";
import { withOpenFronts } from "../fronts/delegateNote.ts";
import { sha256 } from "../workflows/names.ts";
import {
  barrierOver,
  bindSlot,
  delegateRequestKey,
  newId,
  refuseRouteSlot,
  releaseRefusedSlot,
  releaseSlot,
  reserveSlot,
  resourceHeldText,
  roleFullText,
  whileDispatching,
} from "./admission.ts";
import { linkOf } from "./context.ts";
import {
  briefLine,
  hasBriefLine,
  hasRoleGuidelines,
  MEMBER_TASK_LIMIT,
  TASK_RESERVE_TEXT,
} from "./instructions.ts";
import { resolveMembership } from "./membership.ts";
import { delegationRefusal, memberCanDelegate } from "./agentPolicy.ts";
import {
  bindPendingRole,
  cachedMembership,
  clearPendingRole,
  clearReservedRole,
  membershipOf,
  putMember,
  rootModeOf,
} from "./membershipCache.ts";
import {
  checkReviewLine,
  isReviewRole,
  lineKeyOf,
  type ReviewOptions,
} from "./reviewContinuity.ts";
import { roleSlugFromUpstream } from "./roles/catalog.ts";
import { routeOf } from "./roles/intake.ts";
import { rootLaunchOf } from "./roles/live.ts";
import { providerSnapshot } from "./roles/cache.ts";
import { roleGuidelinesOrNull } from "./roles/guidelines.ts";
import { canonicalModel } from "./roles/modelMatch.ts";
import { partLaunchRefusal } from "./roles/parts.ts";
import { roleRow, rolesSnapshot } from "./roles/store.ts";
import {
  type FailedTarget,
  inheritedExclusionText,
  launchProviders,
  noTargetText,
  resolveRoleTarget,
} from "./roles/resolve.ts";
import { admitReviewedPlan, isPlanNodeNamespace } from "./planReview.ts";
import { replayCommitted } from "./replay.ts";
import { OrchStore, type RequestRoute, type ReservationRow, type RoleSource } from "./store.ts";
import { RoleTarget, SkipReason, type GuidelinesDelivery, type RoleRoute } from "./wire.ts";

export { forkCancelTask } from "./cancel.ts";

const refuse = (
  message: string,
  code: "invalid_request" | "orchestration_error" = "invalid_request",
) => new OrchestratorMcpFailure({ code, message });

const REFUSED_CODES: ReadonlySet<string> = new Set([
  "provider_unavailable",
  "model_unavailable",
  "invalid_request",
  "capability_denied",
  "parent_not_active",
  "runtime_mode_escalation_denied",
  "interaction_mode_escalation_denied",
  "target_required",
]);

const TERMINAL_TASK: ReadonlySet<string> = new Set([
  "completed",
  "failed",
  "cancelled",
  "interrupted",
]);

const isRemote = (
  scope: McpInvocationContext.McpInvocationScope,
  input: OrchestratorMcpDelegateTaskInput,
) => PeerForwarding.remoteTarget(scope, input.target?.environmentId) !== undefined;

const FAILOVER_CODES: ReadonlySet<string> = new Set(["provider_unavailable", "model_unavailable"]);

const jsonOf = (value: unknown): string => JSON.stringify(value);

const decodeTarget = Schema.decodeUnknownOption(Schema.fromJsonString(RoleTarget));

const FailedTargets = Schema.Array(
  Schema.Struct({
    providerInstanceId: Schema.String,
    model: Schema.String,
    reason: SkipReason,
    until: Schema.optionalKey(Schema.String),
    detail: Schema.optionalKey(Schema.String),
  }),
);
const decodeFailed = Schema.decodeUnknownOption(Schema.fromJsonString(FailedTargets));

const LAST_ATTEMPT = 5;

/** A failed-over attempt's request id is derived, never random, so a replay finds the same command. */
export const failoverClientRequestId = (originCommandId: string, attempt: number): string =>
  `umcode-fo${attempt}-${sha256(originCommandId).slice(0, 32)}`;

const afterRun = Effect.fn("OrchDelegate.afterRun")(function* (input: {
  readonly row: ReservationRow;
  readonly commandId: string;
  readonly parentThreadId: string;
  readonly rootThreadId: string;
  readonly depth: number;
  readonly remote: boolean;
  readonly roleSlug: string | null;
  readonly roleSource: RoleSource | null;
  readonly exit: Exit.Exit<OrchestratorMcpDelegateTaskResult, OrchestratorMcpFailure>;
  readonly owned?: {
    readonly originKey: string;
    readonly attempt: number;
    readonly target: RoleTarget;
    readonly failed: ReadonlyArray<FailedTarget>;
    readonly canonicalModel: Effect.Effect<string>;
  };
}) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const { exit, row } = input;
  if (Exit.isSuccess(exit)) {
    const result = exit.value;
    if (input.remote && TERMINAL_TASK.has(result.status)) {
      yield* releaseSlot(row, "terminal");
      return;
    }
    yield* bindSlot(row, { taskId: result.taskId, childThreadId: result.childThreadId });
    if (result.childThreadId !== null) {
      const childThreadId = result.childThreadId;
      yield* store.upsertMember({
        threadId: childThreadId,
        rootThreadId: input.rootThreadId,
        parentThreadId: input.parentThreadId,
        depth: input.depth,
        kind: "subagent",
        taskId: result.taskId,
        source: "delegate",
        preserveExistingTask: true,
        reservationId: row.id,
        roleSlug: input.roleSlug,
        roleSource: input.roleSource,
        routeJson: row.routeJson,
        reviewSubject: row.reviewSubject,
      });
      putMember(childThreadId, {
        rootThreadId: input.rootThreadId,
        depth: input.depth,
        kind: "subagent",
        parentThreadId: input.parentThreadId,
        roleSlug: input.roleSlug,
      });
      clearReservedRole(childThreadId);
    }
    return;
  }
  const receipt = yield* threads.hasReceipt(CommandId.make(input.commandId));
  if (receipt) return;
  if (input.remote) return;
  clearReservedRole(derive.delegatedTaskThread({ commandId: CommandId.make(input.commandId) }));
  const failure = Exit.isFailure(exit) ? Exit.findErrorOption(exit) : Option.none();
  const code = Option.isSome(failure) ? failure.value.code : undefined;
  if (input.owned !== undefined && Option.isSome(failure) && FAILOVER_CODES.has(code!)) {
    const { owned } = input;
    const refused: FailedTarget = {
      providerInstanceId: owned.target.providerInstanceId,
      model: yield* owned.canonicalModel,
      reason: "start_refused",
      detail: failure.value.message.slice(0, 300),
    };
    yield* refuseRouteSlot(row, owned.originKey, owned.attempt, jsonOf([...owned.failed, refused]));
  }
  yield* releaseSlot(
    row,
    code === undefined ? "interrupted" : REFUSED_CODES.has(code) ? "refused" : "failed",
  );
});

/** `t3_orch_delegate` names the role itself; `delegate_task` maps upstream's `role`. */
export interface DelegateRole {
  readonly roleSlug: string;
  readonly excludeModels?: ReadonlyArray<string> | undefined;
  readonly review?: ReviewOptions | undefined;
  readonly exclusiveResource?: string | undefined;
}

export interface Delegated {
  readonly result: OrchestratorMcpDelegateTaskResult;
  readonly route: RoleRoute | null;
  readonly guidelines: GuidelinesDelivery | null;
  readonly note?: string | undefined;
}

/** A reviewer delegation's line: its subject, why it skips the continuity check, and what the check noted. */
interface ReviewCall {
  readonly subject: string | null;
  readonly freshReason: string | null;
  readonly note: string | null;
}

type Run = (
  input: OrchestratorMcpDelegateTaskInput,
) => Effect.Effect<OrchestratorMcpDelegateTaskResult, OrchestratorMcpFailure>;

const explicitTarget = (input: OrchestratorMcpDelegateTaskInput) =>
  input.target !== undefined &&
  (input.target.providerInstanceId !== undefined ||
    input.target.driverKind !== undefined ||
    input.target.model !== undefined);

const withTarget = (
  input: OrchestratorMcpDelegateTaskInput,
  target: RoleTarget,
): OrchestratorMcpDelegateTaskInput => ({
  ...input,
  target: {
    ...input.target,
    providerInstanceId: target.providerInstanceId as never,
    model: target.model,
    ...(target.options === undefined
      ? {}
      : {
          options: target.options.map((option) => ({
            id: option.id,
            value: typeof option.value === "number" ? String(option.value) : option.value,
          })),
        }),
  },
});

/** Routing services exist in the server; a caller without them launches unrouted. */
const routingServices = Effect.gen(function* () {
  const registry = yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry);
  const adapters = yield* Effect.serviceOption(ProviderAdapterRegistry.ProviderAdapterRegistryV2);
  const projects = yield* Effect.serviceOption(ProjectService.ProjectService);
  const settings = yield* Effect.serviceOption(ServerSettingsService.ServerSettingsService);
  if (
    Option.isNone(registry) ||
    Option.isNone(adapters) ||
    Option.isNone(projects) ||
    Option.isNone(settings)
  ) {
    return undefined;
  }
  return <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(
      Effect.provideService(ProviderRegistry.ProviderRegistry, registry.value),
      Effect.provideService(ProviderAdapterRegistry.ProviderAdapterRegistryV2, adapters.value),
      Effect.provideService(ProjectService.ProjectService, projects.value),
      Effect.provideService(ServerSettingsService.ServerSettingsService, settings.value),
    );
});

const unconfigured = (roleSlug: string): RoleRoute => ({
  roleSlug,
  via: "unconfigured",
  entryIndex: -1,
  target: null,
  skipped: [],
});

/** The checked inherited selection as an explicit target, the caller's options over its own. */
const pinnedTarget = (
  selection: {
    readonly instanceId: string;
    readonly model: string;
    readonly options?: ReadonlyArray<{ readonly id: string; readonly value: string | boolean }>;
  },
  callerOptions:
    | ReadonlyArray<{ readonly id: string; readonly value: string | boolean }>
    | undefined,
): RoleTarget => {
  const options = new Map((selection.options ?? []).map((option) => [option.id, option] as const));
  for (const option of callerOptions ?? []) options.set(option.id, option);
  return {
    providerInstanceId: selection.instanceId,
    model: selection.model,
    ...(options.size === 0 ? {} : { options: [...options.values()] }),
  };
};

/** The attempt a routed call dispatches; `claim` is the CAS that makes this call its owner, null on a replay of the recorded attempt. */
interface Owner {
  readonly attempt: number;
  readonly failed: ReadonlyArray<FailedTarget>;
  readonly claim: { readonly refusedAttempt: number | null } | null;
}

/** The guarded, routed delegate: depth, brief line, routing, admission, synchronous failover and binding around upstream's call. */
export const delegateRouted = Effect.fn("OrchDelegate.routed")(function* (
  scope: McpInvocationContext.McpInvocationScope,
  input: OrchestratorMcpDelegateTaskInput,
  run: Run,
  role?: DelegateRole,
) {
  const plain = (next: OrchestratorMcpDelegateTaskInput) =>
    run(next).pipe(
      Effect.flatMap((result) => withOpenFronts(scope, result)),
      Effect.map((result): Delegated => ({ result, route: null, guidelines: null })),
    );
  const store = yield* Effect.serviceOption(OrchStore);
  const threads = yield* Effect.serviceOption(ThreadManagementService.ThreadManagementService);
  const mcp = yield* Effect.serviceOption(OrchestratorMcpService.OrchestratorMcpService);
  if (scope.thread === undefined || Option.isNone(store) || Option.isNone(threads)) {
    return yield* plain(input);
  }
  const services = <A, E>(
    effect: Effect.Effect<A, E, OrchStore | ThreadManagementService.ThreadManagementService>,
  ) =>
    effect.pipe(
      Effect.provideService(OrchStore, store.value),
      Effect.provideService(ThreadManagementService.ThreadManagementService, threads.value),
    );
  const storeError = Effect.mapError((error: { readonly message: string }) =>
    refuse(error.message, "orchestration_error"),
  );
  const callerId = scope.thread.threadId;
  const remote = isRemote(scope, input);
  const originRequestId = input.clientRequestId ?? `umcode-${yield* newId}`;
  const originKey = delegateRequestKey(scope.requestNamespace, originRequestId, remote);
  const keyed = input.clientRequestId !== undefined && !remote;
  const dispatch = Effect.fn("OrchDelegate.dispatch")(function* (at: {
    readonly recorded: RequestRoute | null;
    readonly root: string;
    readonly depth: number;
    readonly maxDepth: number | undefined;
    readonly review: ReviewCall | null;
  }) {
    const root = at.root;
    const review = at.review;
    const childDepth = at.depth + 1;
    const roleSlug =
      role?.roleSlug ??
      roleSlugFromUpstream(input.role) ??
      (at.recorded === null ? null : (routeOf(at.recorded.routeJson)?.roleSlug ?? null));
    const roleSource: RoleSource | null =
      role !== undefined ? "orch_delegate" : roleSlug === null ? null : "delegate_role";
    const replayed =
      at.recorded !== null ||
      (keyed &&
        (yield* services(store.value.reservationByKey("local_delegate", originKey)).pipe(
          storeError,
        )) !== null);
    const target = replayed ? undefined : roleRow(roleSlug);
    if (target !== undefined && at.maxDepth !== undefined) {
      const refusal = partLaunchRefusal({
        callerRoleSlug: membershipOf(callerId)?.roleSlug ?? null,
        target,
        roles: rolesSnapshot(),
        childDepth,
        maxDepth: at.maxDepth,
      });
      if (refusal !== null) return yield* refuse(refusal);
    }
    const routing = yield* routingServices;
    const guidelines =
      roleSlug === null || hasRoleGuidelines(input.task)
        ? null
        : yield* Effect.gen(function* () {
            const cwd =
              remote || routing === undefined
                ? null
                : yield* rootLaunchOf(callerId).pipe(
                    (effect) => routing(effect),
                    Effect.map((launch) => launch.cwd),
                    Effect.orElseSucceed(() => null),
                  );
            return yield* roleGuidelinesOrNull({
              root,
              cwd,
              remote,
              role: { slug: roleSlug, base: roleRow(roleSlug)?.inheritsFrom ?? null },
            });
          }).pipe(services);
    const body =
      guidelines === null || guidelines.text === ""
        ? input.task
        : `${guidelines.text}\n\n${input.task}`;
    const task =
      at.maxDepth === undefined || hasBriefLine(input.task)
        ? body
        : `${body}${briefLine({
            childDepth,
            maxDepth: at.maxDepth,
            canDelegate: memberCanDelegate({
              rootThreadId: root,
              kind: "subagent",
              depth: childDepth,
              roleSlug,
            }),
          })}`;
    const routed =
      at.recorded !== null ||
      (roleSlug !== null && !remote && !explicitTarget(input) && routing !== undefined);
    const resolve = (failed: ReadonlyArray<FailedTarget>) =>
      routing === undefined || roleSlug === null
        ? Effect.fail(refuse("This request can no longer be routed.", "orchestration_error"))
        : Effect.gen(function* () {
            const launch = yield* rootLaunchOf(callerId);
            return yield* resolveRoleTarget(root, roleSlug, {
              projectId: launch.projectId,
              cwd: launch.cwd,
              callerRuntimeMode: launch.runtimeMode,
              callerOptions: input.target?.options,
              excludeModels: role?.excludeModels,
              failed,
              refresh: true,
            });
          }).pipe(
            (effect) => routing(effect),
            services,
            Effect.mapError((error) => refuse(error.message, "orchestration_error")),
          );
    const catalogProvider = (instanceId: string) =>
      routing === undefined
        ? Effect.sync(() => providerSnapshot(instanceId))
        : Effect.gen(function* () {
            const launch = yield* rootLaunchOf(callerId);
            const providers = yield* launchProviders(launch.cwd);
            return providers.find((provider) => provider.instanceId === instanceId);
          }).pipe((effect) => routing(effect), services);
    const attempt = Effect.fn("OrchDelegate.attempt")(function* (
      clientRequestId: string,
      route: RoleRoute | null,
      pinned: RoleTarget | undefined,
      owner?: Owner,
    ) {
      const base: OrchestratorMcpDelegateTaskInput = { ...input, task, clientRequestId };
      const launchTarget = routed && route?.target != null ? route.target : pinned;
      const next = launchTarget === undefined ? base : withTarget(base, launchTarget);
      const requestKey = delegateRequestKey(scope.requestNamespace, clientRequestId, remote);
      const dispatchSlug = route?.roleSlug ?? roleSlug;
      const admission = yield* services(
        admitReviewedPlan({
          root,
          slug: dispatchSlug,
          upstream: input.role,
          commandId: requestKey,
          namespace: scope.requestNamespace,
        }),
      ).pipe(storeError);
      if (admission._tag === "Refused") return yield* refuse(admission.message);
      const shown =
        route === null || review?.freshReason == null
          ? route
          : { ...route, freshReview: { reason: review.freshReason } };
      const routeJson = shown === null ? null : jsonOf(shown);
      const kind = remote ? "remote_delegate" : "local_delegate";
      const committed =
        input.clientRequestId !== undefined &&
        (yield* threads.value.hasReceipt(CommandId.make(requestKey)));
      const launch =
        committed && !remote && Option.isSome(mcp)
          ? replayCommitted(
              mcp.value,
              scope as McpInvocationContext.McpThreadInvocationScope,
              next,
              requestKey,
              run,
            ).pipe(
              Effect.provideService(ThreadManagementService.ThreadManagementService, threads.value),
            )
          : run(next);
      if (committed) {
        const held = yield* services(store.value.reservationByKey(kind, requestKey)).pipe(
          storeError,
        );
        if (held === null || held.state === "released") {
          return { _tag: "Done", delegated: { result: yield* launch, route: shown } } as const;
        }
      }
      const childThreadId = remote
        ? null
        : derive.delegatedTaskThread({ commandId: CommandId.make(requestKey) });
      const slot = yield* services(
        reserveSlot({
          rootThreadId: root,
          parentThreadId: callerId,
          kind,
          requestKey,
          requestNamespace: scope.requestNamespace,
          clientRequestId,
          ...(remote && input.target?.environmentId !== undefined
            ? { environmentId: input.target.environmentId }
            : {}),
          roleSlug,
          roleSource,
          routeJson,
          reviewSubject: review === null ? null : review.subject,
          exclusiveResource: role?.exclusiveResource,
          ...(childThreadId === null ? {} : { childThreadId }),
        }),
      ).pipe(storeError);
      if (slot._tag === "Terminal") {
        return { _tag: "Done", delegated: { result: yield* launch, route: shown } } as const;
      }
      if (slot._tag === "Full") {
        return yield* refuse(
          `This orchestration tree already runs ${slot.active} agents (limit ${slot.limit}); wait for one to finish or cancel one.`,
        );
      }
      if (slot._tag === "RoleFull") return yield* refuse(roleFullText(slot.cap));
      if (slot._tag === "ResourceHeld") {
        return yield* refuse(resourceHeldText(slot.resource, slot.holder));
      }
      const target = route?.target ?? null;
      const owned = owner === undefined || target === null ? undefined : { ...owner, target };
      if (owned?.claim != null) {
        const claimed = yield* services(
          store.value.claimRoute(
            {
              originCommandId: originKey,
              rootThreadId: root,
              activeAttempt: owned.attempt,
              activeClientRequestId: clientRequestId,
              activeCommandId: requestKey,
              activeReservationId: slot.row.id,
              targetJson: jsonOf(target),
              routeJson: routeJson!,
            },
            owned.claim.refusedAttempt,
          ),
        ).pipe(storeError);
        if (!claimed) {
          if (!slot.replay) yield* services(releaseSlot(slot.row, "replayed")).pipe(Effect.ignore);
          return { _tag: "Moved" } as const;
        }
      }
      const blocked = committed ? undefined : barrierOver(callerId);
      if (blocked !== undefined) {
        yield* services(releaseSlot(slot.row, "cancelling")).pipe(Effect.ignore);
        return yield* refuse(
          `${linkOf(blocked)} is being cancelled; this delegation was not started.`,
        );
      }
      const exit = yield* Effect.acquireUseRelease(
        Effect.sync(() => {
          if (childThreadId !== null) bindPendingRole(childThreadId, roleSlug);
        }),
        () =>
          Effect.exit(
            whileDispatching(
              slot.row,
              launch.pipe(
                Effect.onExit((done) =>
                  services(
                    afterRun({
                      row: slot.row,
                      commandId: requestKey,
                      parentThreadId: callerId,
                      rootThreadId: root,
                      depth: childDepth,
                      remote,
                      roleSlug,
                      roleSource,
                      exit: done,
                      ...(owned === undefined
                        ? {}
                        : {
                            owned: {
                              originKey,
                              attempt: owned.attempt,
                              target: owned.target,
                              failed: owned.failed,
                              canonicalModel: catalogProvider(owned.target.providerInstanceId).pipe(
                                Effect.map((provider) =>
                                  provider === undefined
                                    ? owned.target.model
                                    : canonicalModel(provider, owned.target.model),
                                ),
                              ),
                            },
                          }),
                    }),
                  ).pipe(
                    Effect.catch((error) =>
                      Effect.logWarning("Could not settle an orchestration reservation.", {
                        message: String(error),
                      }),
                    ),
                  ),
                ),
              ),
            ).pipe(
              services,
              Effect.catchTags({
                OrchStoreError: (error) =>
                  Effect.fail(refuse(error.message, "orchestration_error")),
              }),
            ),
          ),
        () =>
          Effect.sync(() => {
            if (childThreadId !== null) clearPendingRole(childThreadId);
          }),
      );
      if (Exit.isSuccess(exit)) {
        if (Option.isNone(exit.value)) return { _tag: "Moved" } as const;
        return { _tag: "Done", delegated: { result: exit.value.value, route: shown } } as const;
      }
      if (owned !== undefined) {
        const after = yield* services(store.value.getRoute(originKey)).pipe(storeError);
        if (after?.state === "refused" && after.activeAttempt === owned.attempt) {
          return { _tag: "Refused" } as const;
        }
      }
      return yield* Effect.failCause(exit.cause);
    });
    const finish = (delegated: Pick<Delegated, "result" | "route">) =>
      withOpenFronts(scope, delegated.result).pipe(
        Effect.map((result): Delegated => ({
          result,
          route: delegated.route,
          guidelines: guidelines?.delivery ?? null,
          ...(review?.note == null ? {} : { note: review.note }),
        })),
      );
    // An unconfigured role keeps the inherited target, which excludeModels must pass; the launch pins the target it checked.
    const inherited = Effect.fn("OrchDelegate.inherited")(function* (route: RoleRoute | null) {
      const exclude = role?.excludeModels;
      if (
        route === null ||
        route.target !== null ||
        exclude === undefined ||
        exclude.length === 0
      ) {
        return {} as const;
      }
      const shell = yield* threads.value
        .getThreadShell(ThreadId.make(callerId))
        .pipe(Effect.orElseSucceed(() => null));
      const selection = shell == null ? null : shell.modelSelection;
      const provider =
        selection === null ? undefined : yield* catalogProvider(selection.instanceId);
      const refusal = inheritedExclusionText(route.roleSlug, exclude, selection, provider);
      if (refusal !== undefined) return { refusal } as const;
      if (selection === null || remote || explicitTarget(input)) return {} as const;
      return { pinned: pinnedTarget(selection, input.target?.options) } as const;
    });
    if (!routed) {
      const route: RoleRoute | null =
        roleSlug === null
          ? null
          : remote
            ? { ...unconfigured(roleSlug), via: "linked" }
            : explicitTarget(input)
              ? { ...unconfigured(roleSlug), via: "explicit" }
              : unconfigured(roleSlug);
      const checked = yield* inherited(route);
      if (checked.refusal !== undefined) return yield* refuse(checked.refusal);
      const done = yield* attempt(originRequestId, route, checked.pinned);
      if (done._tag !== "Done")
        return yield* refuse("The delegation was not started.", "orchestration_error");
      return yield* finish(done.delegated);
    }
    for (;;) {
      const row = yield* services(store.value.getRoute(originKey)).pipe(storeError);
      let route: RoleRoute;
      let owner: Owner;
      let clientRequestId: string;
      if (row === null) {
        route = yield* resolve([]);
        owner = { attempt: 0, failed: [], claim: { refusedAttempt: null } };
        clientRequestId = originRequestId;
      } else {
        const failed = Option.getOrElse(decodeFailed(row.failedJson), () => []);
        if (row.state === "dispatching") {
          const recordedRoute = routeOf(row.routeJson);
          const target = decodeTarget(row.targetJson);
          if (recordedRoute === undefined || target._tag === "None") {
            return yield* refuse(
              "The recorded route of this request is unreadable.",
              "orchestration_error",
            );
          }
          route = { ...recordedRoute, target: target.value };
          owner = { attempt: row.activeAttempt, failed, claim: null };
          clientRequestId = row.activeClientRequestId;
        } else {
          yield* services(releaseRefusedSlot(originKey)).pipe(storeError);
          route = yield* resolve(failed);
          if (route.target === null || row.activeAttempt >= LAST_ATTEMPT) {
            return yield* refuse(noTargetText({ ...route, target: null }));
          }
          owner = {
            attempt: row.activeAttempt + 1,
            failed,
            claim: { refusedAttempt: row.activeAttempt },
          };
          clientRequestId = failoverClientRequestId(originKey, owner.attempt);
        }
      }
      let pinned: RoleTarget | undefined;
      if (route.target === null) {
        if (route.via !== "unconfigured") return yield* refuse(noTargetText(route));
        const checked = yield* inherited(route);
        if (checked.refusal !== undefined) return yield* refuse(checked.refusal);
        pinned = checked.pinned;
      }
      const done = yield* attempt(clientRequestId, route, pinned, owner);
      if (done._tag === "Done") return yield* finish(done.delegated);
    }
  });
  const guarded = Effect.gen(function* () {
    // A request that already has a route record replays it, even after Orchestration Mode was turned off.
    const recorded = keyed ? yield* store.value.getRoute(originKey).pipe(storeError) : null;
    const membership = yield* services(resolveMembership(callerId)).pipe(
      Effect.catch((error) =>
        cachedMembership(callerId) === undefined
          ? Effect.succeed(null)
          : Effect.fail(refuse(error.message, "orchestration_error")),
      ),
    );
    const mode = membership === null ? undefined : rootModeOf(membership.rootThreadId);
    if (recorded === null && (membership === null || mode === undefined)) {
      // Disabling Orchestration Mode evicts the tree cache; plan launches still obey the hard gate.
      if (isPlanNodeNamespace(scope.requestNamespace)) {
        const admission = yield* services(
          admitReviewedPlan({
            root: membership?.rootThreadId ?? callerId,
            slug: role?.roleSlug ?? roleSlugFromUpstream(input.role),
            upstream: input.role,
            commandId: originKey,
            namespace: scope.requestNamespace,
          }),
        ).pipe(storeError);
        if (admission._tag === "Refused") return yield* refuse(admission.message);
      }
      return yield* plain(input);
    }
    if (recorded === null && membership !== null && mode !== undefined) {
      if (membership.depth + 1 > mode.maxDepth) {
        return yield* refuse(
          `Orchestration depth limit ${mode.maxDepth} reached (you are depth ${membership.depth}); do this work yourself.`,
        );
      }
      if (!memberCanDelegate(membership)) {
        return yield* refuse(delegationRefusal(membership));
      }
      if (input.task.length > MEMBER_TASK_LIMIT) {
        return yield* refuse(TASK_RESERVE_TEXT);
      }
    }
    const at = {
      recorded,
      root: recorded?.rootThreadId ?? membership!.rootThreadId,
      depth: membership?.depth ?? 0,
      maxDepth: mode?.maxDepth,
    };
    const reviewSlug =
      role?.roleSlug ??
      roleSlugFromUpstream(input.role) ??
      (recorded === null ? null : (routeOf(recorded.routeJson)?.roleSlug ?? null));
    if (remote || !isReviewRole(reviewSlug)) return yield* dispatch({ ...at, review: null });
    const review: ReviewCall = {
      subject: role?.review?.subject ?? null,
      freshReason: role?.review?.fresh?.reason ?? null,
      note: null,
    };
    if (
      recorded !== null ||
      review.subject === null ||
      review.freshReason !== null ||
      role?.review?.skipCheck === true
    ) {
      return yield* dispatch({ ...at, review });
    }
    const line = {
      rootThreadId: at.root,
      parentThreadId: callerId,
      roleSlug: reviewSlug,
      subject: review.subject,
    };
    return yield* store.value.withRequestLock(
      `review:${lineKeyOf(line)}`,
      Effect.gen(function* () {
        const replay =
          keyed &&
          ((yield* store.value.reservationByKey("local_delegate", originKey).pipe(storeError)) !==
            null ||
            (yield* threads.value.hasReceipt(CommandId.make(originKey))));
        const verdict = replay ? null : yield* services(checkReviewLine(line)).pipe(storeError);
        if (verdict?._tag === "Refuse") return yield* refuse(verdict.message);
        return yield* dispatch({ ...at, review: { ...review, note: verdict?.note ?? null } });
      }),
    );
  });
  return yield* keyed ? store.value.withRequestLock(originKey, guarded) : guarded;
});

/** Members get depth, brief-line, routing and admission guards around upstream's delegate; everyone else gets the plain call. */
export const forkDelegate = (
  scope: McpInvocationContext.McpInvocationScope,
  input: OrchestratorMcpDelegateTaskInput,
  run: Run,
  role?: DelegateRole,
) => delegateRouted(scope, input, run, role).pipe(Effect.map((delegated) => delegated.result));
