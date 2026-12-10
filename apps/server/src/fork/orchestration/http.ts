import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthRelayConfigureScope,
  AuthSettingsWriteScope,
  NodeId,
  ThreadId,
} from "@t3tools/contracts";
import type {
  ForkOrchDelta,
  ForkOrchStreamItem,
} from "@t3tools/contracts/fork/orchestrationStream";
import * as ByteSize from "effect/ByteSize";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import { eventStreamResponse } from "../../eventStreamResponse.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProviderInstanceRegistry from "../../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettingsService from "../../serverSettings.ts";
import { resolveIdentity } from "../achat/identities.ts";
import { clearListenerBlockPersistent } from "../achat/listener.ts";
import { ACHAT_IDENTITY_PATTERN } from "../achat/wire.ts";
import { publicNotifyError } from "../fronts/notify.ts";
import { storeLayer as workflowsStoreLayer } from "../workflows/store.ts";
import * as Bus from "./bus.ts";
import { cancelTaskAsThread } from "./cancel.ts";
import { resumeTreeMember } from "./resume.ts";
import { stopAllUnderRoot } from "./stopAll.ts";
import { daemonsLayer } from "./mcp.ts";
import { deliver } from "./outbox.ts";
import {
  ForkOrchHub,
  type ForkOrchHubError,
  type ForkOrchNotMemberError,
  isForkOrchNotMemberError,
} from "./opsHub.ts";
import {
  bindingInfoOf,
  OPS_SECTIONS,
  toModeView,
  toPromotionView,
  withLegacySinceMs,
} from "./opsSections.ts";
import { detailOf } from "./questions.ts";
import { raiseBarrier } from "./admission.ts";
import { applyMode, bootScan, resolveMembership, shellFacts } from "./membership.ts";
import { cachedMembership, isTopLevel } from "./membershipCache.ts";
import { planRoutesLayer } from "./planHttp.ts";
import { kickPromotion, promotionBarrierToken } from "./promotion.ts";
import { clearCooldown, cooldownView, ownerCooldown, putCooldown } from "./roles/cooldowns.ts";
import { providerSnapshot } from "./roles/cache.ts";
import { ALL_ROLES, roleGuidelinesPreview } from "./roles/guidelines.ts";
import { liveRolesLayer, rootLaunchOf } from "./roles/live.ts";
import {
  deleteRole,
  liveRoleView,
  loadRoles,
  reorderRoles,
  saveRoleGuideline,
  saveRole,
  setRootOverride,
} from "./roles/store.ts";
import { type OrchStale, OrchStore, storeLayer, type OutboxRow } from "./store.ts";
import { ownerTodoAction, publishTodoChange, recheckSet, todoView } from "./todos.ts";
import { burnLayer } from "./usage/burn.ts";
import {
  CooldownRequest,
  FlagKind,
  ModesEvent,
  OpsEvent,
  ORCH_API_VERSION,
  ORCH_ROUTE,
  PutAChatBindingRequest,
  type PutAChatBindingResponse,
  RoleOrderRequest,
  RoleGuidelinesSaveRequest,
  RoleSaveRequest,
  RootOverrideRequest,
  SetModeRequest,
  TODO_ID_PATTERN,
  TodoActionRequest,
  type CooldownView,
  type FlagDismissResponse,
  type MemberResponse,
  type ModeResponse,
  type ModesResponse,
  type OpsPartialResponse,
  type OpsSection,
  type OpsResponse,
  type OrchErrorResponse,
  type QuestionDetailResponse,
  type RoleConfigView,
  type RoleGuidelinesPreviewResponse,
  type RoleGuidelinesSaveResponse,
  type NotifyStatus,
  ResumeRequest,
  StopAllRequest,
  type StopAllResponse,
  type TodoActionResponse,
} from "./wire.ts";

const BODY_LIMIT_BYTES = 16 * 1024;
const NO_STORE = { "cache-control": "no-store" };
const OPS_COALESCE = Duration.millis(250);

const fail = (
  status: number,
  error: OrchErrorResponse["error"],
  message: string,
  currentRevision?: number,
) =>
  HttpServerResponse.jsonUnsafe(
    { error, message, ...(currentRevision === undefined ? {} : { currentRevision }) },
    { status, headers: NO_STORE },
  );

type Ok =
  | ModesResponse
  | MemberResponse
  | ModeResponse
  | OpsResponse
  | OpsPartialResponse
  | { readonly version: 1; readonly role: RoleConfigView }
  | { readonly version: 1; readonly deleted: boolean }
  | { readonly version: 1; readonly ok: true }
  | StopAllResponse
  | { readonly version: 1; readonly overridden: boolean; readonly revision: number }
  | { readonly version: 1; readonly cooldown: CooldownView }
  | RoleGuidelinesPreviewResponse
  | RoleGuidelinesSaveResponse
  | TodoActionResponse
  | QuestionDetailResponse
  | FlagDismissResponse
  | PutAChatBindingResponse;

const ok = (body: Ok) => HttpServerResponse.jsonUnsafe(body, { headers: NO_STORE });

const internal = (message: string) => () => fail(500, "internal", message);

const encodeModesEvent = Schema.encodeEffect(Schema.fromJsonString(ModesEvent));
const encodeOpsEvent = Schema.encodeEffect(Schema.fromJsonString(OpsEvent));
const decodeMode = Schema.decodeUnknownEffect(SetModeRequest);
const decodeThreadId = Schema.decodeUnknownEffect(ThreadId);
const decodeFlagKind = Schema.decodeUnknownEffect(FlagKind);

type RequiredScope =
  | typeof AuthOrchestrationReadScope
  | typeof AuthOrchestrationOperateScope
  | typeof AuthRelayConfigureScope
  | typeof AuthSettingsWriteScope;

const authorize = Effect.fn("orchestration.http.authorize")(function* (
  ...scopes: ReadonlyArray<RequiredScope>
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const auth = yield* EnvironmentAuth.EnvironmentAuth;
  const session = yield* auth.authenticateHttpRequest(request).pipe(
    Effect.catchIf(EnvironmentAuth.isServerAuthCredentialError, () =>
      Effect.fail(fail(401, "unauthorized", "Sign in again.")),
    ),
    Effect.catchIf(EnvironmentAuth.isServerAuthInternalError, () =>
      Effect.fail(fail(500, "internal", "Could not check the session.")),
    ),
  );
  for (const scope of scopes) {
    if (!session.scopes.includes(scope)) {
      return yield* Effect.fail(fail(403, "insufficient_scope", `This session lacks ${scope}.`));
    }
  }
  return session;
});

const pathThreadId = Effect.fn("orchestration.http.pathThreadId")(function* () {
  const raw = (yield* HttpRouter.params).threadId;
  return yield* decodeThreadId(raw).pipe(
    Effect.mapError(() => fail(400, "bad_request", "threadId is required.")),
  );
});

const readBody = Effect.fn("orchestration.http.readBody")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  if (!/^application\/json\s*(;|$)/i.test(request.headers["content-type"] ?? "")) {
    return yield* Effect.fail(
      fail(415, "unsupported_media_type", "Send the body as application/json."),
    );
  }
  const tooLarge = fail(413, "too_large", "The request body is too large.");
  if (Number(request.headers["content-length"] ?? "0") > BODY_LIMIT_BYTES) {
    return yield* Effect.fail(tooLarge);
  }
  return yield* request.json.pipe(
    Effect.provideService(HttpIncomingMessage.MaxBodySize, ByteSize.bytes(BODY_LIMIT_BYTES)),
    Effect.mapError((error) =>
      error.reason._tag === "RequestParseError" && error.reason.reason === "BodyTooLarge"
        ? tooLarge
        : fail(400, "bad_request", "The body is not valid JSON."),
    ),
  );
});

const decodedBody = <S extends Schema.Top & { readonly DecodingServices: never }>(schema: S) => {
  const decode = Schema.decodeUnknownEffect(schema);
  return readBody().pipe(
    Effect.flatMap((raw) =>
      decode(raw).pipe(
        Effect.mapError(() => fail(400, "bad_request", "The body does not match the request.")),
      ),
    ),
  );
};

const pathParam = Effect.fn("orchestration.http.pathParam")(function* (name: string) {
  const raw = (yield* HttpRouter.params)[name];
  if (raw === undefined || raw.length === 0) {
    return yield* Effect.fail(fail(400, "bad_request", `${name} is required.`));
  }
  return yield* Effect.try({
    try: () => decodeURIComponent(raw),
    catch: () => fail(400, "bad_request", `${name} is not valid.`),
  });
});

type RoleFailure =
  | { readonly _tag: "RoleInvalid"; readonly field: string; readonly message: string }
  | { readonly _tag: "RoleNotFound"; readonly slug: string }
  | { readonly _tag: "OrchStale"; readonly currentRevision: number }
  | { readonly _tag: "OrchStoreError" };

const roleFailure = (action: string) => (error: RoleFailure) => {
  switch (error._tag) {
    case "RoleInvalid":
      return fail(422, "bad_request", `${error.field}: ${error.message}`);
    case "RoleNotFound":
      return fail(404, "not_found", `There is no role ${error.slug}.`);
    case "OrchStale":
      return fail(409, "stale", "This role changed since you opened it.", error.currentRevision);
    case "OrchStoreError":
      return fail(500, "internal", `Could not ${action}.`);
  }
};

type RouteServices =
  | ForkOrchHub
  | OrchStore
  | ThreadManagementService.ThreadManagementService
  | ProviderRegistry.ProviderRegistry
  | ProjectService.ProjectService
  | ServerSettingsService.ServerSettingsService;

type Services = Context.Context<RouteServices>;

const guarded =
  (services: Services) =>
  <R>(
    handler: Effect.Effect<
      HttpServerResponse.HttpServerResponse,
      HttpServerResponse.HttpServerResponse,
      R
    >,
  ) =>
    handler.pipe(
      Effect.provideContext(services),
      Effect.catch((response) => Effect.succeed(response)),
    );

const hubFailure = (message: string) => (error: ForkOrchNotMemberError | ForkOrchHubError) =>
  isForkOrchNotMemberError(error)
    ? fail(404, "member_not_found", error.message)
    : fail(500, "internal", message);

const rootOf = Effect.fn("orchestration.http.rootOf")(function* (threadId: string) {
  const membership =
    cachedMembership(threadId) ??
    (yield* resolveMembership(threadId).pipe(
      Effect.mapError(internal("Could not read the thread.")),
    ));
  return membership === null
    ? yield* Effect.fail(fail(404, "member_not_found", "That thread is not in an orchestration."))
    : membership;
});

const modesRoute = (services: Services) =>
  HttpRouter.add(
    "GET",
    `${ORCH_ROUTE}/modes`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationReadScope);
        const hub = yield* ForkOrchHub;
        return ok(
          yield* hub.modesSnapshot.pipe(Effect.mapError(internal("Could not read modes."))),
        );
      }),
    ),
  );

const memberRoute = (services: Services) =>
  HttpRouter.add(
    "GET",
    `${ORCH_ROUTE}/members/:threadId`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationReadScope);
        const threadId = yield* pathThreadId();
        const store = yield* OrchStore;
        const threads = yield* ThreadManagementService.ThreadManagementService;
        const rootIsLive = (id: string) =>
          threads.getThreadShell(ThreadId.make(id)).pipe(
            Effect.map((shell) => shell !== null && shell.deletedAt === null),
            Effect.mapError(internal("Could not read the member.")),
          );
        const mode = yield* store
          .getMode(threadId)
          .pipe(Effect.mapError(internal("Could not read the member.")));
        if (mode !== null && mode.enabled && mode.deletedAt === null) {
          if (!(yield* rootIsLive(threadId))) {
            return yield* Effect.fail(fail(404, "member_not_found", "That member does not exist."));
          }
          return ok({
            version: ORCH_API_VERSION,
            threadId,
            rootThreadId: threadId,
            depth: 0,
            kind: "root",
            role: null,
          });
        }
        const row = yield* store
          .getMember(threadId)
          .pipe(Effect.mapError(internal("Could not read the member.")));
        const rootMode =
          row === null
            ? null
            : yield* store
                .getMode(row.rootThreadId)
                .pipe(Effect.mapError(internal("Could not read the member.")));
        if (
          row === null ||
          row.deletedAt !== null ||
          rootMode === null ||
          !rootMode.enabled ||
          rootMode.deletedAt !== null ||
          !(yield* rootIsLive(row.rootThreadId))
        ) {
          return yield* Effect.fail(fail(404, "member_not_found", "That member does not exist."));
        }
        return ok({
          version: ORCH_API_VERSION,
          threadId,
          rootThreadId: ThreadId.make(row.rootThreadId),
          depth: row.depth,
          kind: row.kind,
          role: liveRoleView(row.roleSlug),
        });
      }),
    ),
  );

const modeRoute = (services: Services) =>
  HttpRouter.add(
    "PUT",
    `${ORCH_ROUTE}/threads/:threadId/mode`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const threadId = yield* pathThreadId();
        const body = yield* readBody().pipe(
          Effect.flatMap((raw) =>
            decodeMode(raw).pipe(
              Effect.mapError(() =>
                fail(400, "bad_request", "The body does not match the request."),
              ),
            ),
          ),
        );
        const threads = yield* ThreadManagementService.ThreadManagementService;
        const store = yield* OrchStore;
        const shell = yield* threads
          .getThreadShell(threadId)
          .pipe(Effect.mapError(internal("Could not read the thread.")));
        if (shell === null || shell.deletedAt !== null) {
          return yield* Effect.fail(fail(404, "thread_not_found", "That thread does not exist."));
        }
        if (!isTopLevel(shellFacts(shell))) {
          return yield* Effect.fail(
            fail(422, "not_top_level", "Only a top-level thread can run in orchestration mode."),
          );
        }
        const existing = yield* store
          .getMode(threadId)
          .pipe(Effect.mapError(internal("Could not read the mode.")));
        if (existing !== null && existing.deletedAt === null && existing.enabled && !body.enabled) {
          if (body.expectedRevision !== existing.revision) {
            return yield* Effect.fail(
              fail(409, "stale", "This mode changed since you opened it.", existing.revision),
            );
          }
          return yield* Effect.fail(
            fail(
              409,
              "irreversible_mode",
              "Orchestration mode is one-way and cannot be switched back to standard chat.",
              existing.revision,
            ),
          );
        }
        const { mode, promotion } = yield* store
          .putModeWithPromotion(
            threadId,
            {
              enabled: body.enabled,
              maxDepth: body.maxDepth,
              maxActive: body.maxActive,
              quietAfterMs: body.quietAfterMs,
              scriptsForLeads: body.scriptsForLeads,
              unassignedCanDelegate: body.unassignedCanDelegate,
              requireReviewedPlan: body.requireReviewedPlan,
              source: "owner",
            },
            body.expectedRevision,
          )
          .pipe(
            Effect.catchTags({
              OrchStale: (error: OrchStale) =>
                Effect.fail(
                  fail(
                    409,
                    "stale",
                    "This mode changed since you opened it.",
                    error.currentRevision,
                  ),
                ),
              OrchStoreError: () => Effect.fail(fail(500, "internal", "Could not save the mode.")),
            }),
          );
        if (promotion !== null) raiseBarrier([threadId], promotionBarrierToken(threadId));
        const evicted = applyMode(mode);
        if (mode.enabled) {
          yield* bootScan("boot", [threadId]).pipe(
            Effect.catch((error) =>
              Effect.logWarning("Scanning an enabled root failed.", { message: String(error) }),
            ),
          );
        }
        Bus.publish({ type: "mode", threadId, enabled: mode.enabled });
        if (evicted.length > 0)
          Bus.publish({ type: "members", rootThreadId: threadId, threadIds: evicted });
        if (promotion !== null) kickPromotion(threadId);
        return ok({
          version: ORCH_API_VERSION,
          mode: toModeView(mode),
          ...(promotion === null ? {} : { promotion: toPromotionView(promotion) }),
        });
      }),
    ),
  );

const STORAGE_HOST_PATTERN = /^[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?$/;
const MAX_STORAGE_HOSTS = 32;

const OPT_IN_SECTIONS: ReadonlySet<string> = new Set(["plan", "questions"]);

const requestedSections = Effect.fn("orchestration.http.sections")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const raw = new URL(request.url, "http://localhost").searchParams.get("sections");
  if (raw === null) return undefined;
  const names = raw.split(",").map((name) => name.trim());
  const valid = names.filter((name): name is (typeof OPS_SECTIONS)[number] =>
    (OPS_SECTIONS as ReadonlyArray<string>).includes(name),
  );
  if (names.length === 0 || valid.length !== names.length) {
    return yield* Effect.fail(
      fail(400, "bad_request", `sections must be a list of ${OPS_SECTIONS.join(", ")}.`),
    );
  }
  return new Set(valid);
});

const opsRoute = (services: Services) =>
  HttpRouter.add(
    "GET",
    `${ORCH_ROUTE}/threads/:threadId/ops`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationReadScope);
        const threadId = yield* pathThreadId();
        const sections = yield* requestedSections();
        const hub = yield* ForkOrchHub;
        const wanted = OPS_SECTIONS.filter((name) =>
          sections === undefined ? !OPT_IN_SECTIONS.has(name) : sections.has(name),
        );
        const snapshot = yield* hub
          .snapshot(threadId, wanted)
          .pipe(Effect.mapError(hubFailure("Could not read the orchestration.")));
        const nowMs = yield* Clock.currentTimeMillis;
        return ok({
          version: ORCH_API_VERSION,
          ...withLegacySinceMs(snapshot.sections, nowMs),
        } as OpsPartialResponse);
      }),
    ),
  );

const QUESTION_ID_MAX = 64;

const questionRoute = (services: Services) =>
  HttpRouter.add(
    "GET",
    `${ORCH_ROUTE}/threads/:threadId/questions/:questionId`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationReadScope);
        const threadId = yield* pathThreadId();
        const questionId = yield* pathParam("questionId");
        const membership = yield* rootOf(threadId);
        const store = yield* OrchStore;
        const row =
          questionId.length > QUESTION_ID_MAX
            ? null
            : yield* store.questions
                .getForRoot(membership.rootThreadId, questionId)
                .pipe(Effect.mapError(internal("Could not read the question.")));
        if (row === null) {
          return yield* Effect.fail(fail(404, "not_found", "That question does not exist."));
        }
        return ok({ version: ORCH_API_VERSION, question: detailOf(row) });
      }),
    ),
  );

const notifyStatusOf = (row: OutboxRow): NotifyStatus => ({
  state: row.state,
  ...(row.delivery === null
    ? {}
    : { delivery: row.delivery === "inline" ? "queued" : row.delivery }),
  ...(row.state !== "sent" && row.lastError !== null
    ? { error: publicNotifyError(row.lastError)! }
    : {}),
});

const todoActionRoute = (services: Services) =>
  HttpRouter.add(
    "POST",
    `${ORCH_ROUTE}/threads/:threadId/todos/:todoId/actions`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const threadId = yield* pathThreadId();
        const todoId = yield* pathParam("todoId");
        if (!TODO_ID_PATTERN.test(todoId)) {
          return yield* Effect.fail(fail(400, "bad_request", "todoId is not valid."));
        }
        const body = yield* decodedBody(TodoActionRequest);
        yield* rootOf(threadId);
        const store = yield* OrchStore;
        const outcome = yield* ownerTodoAction(
          store,
          threadId,
          todoId,
          body.expectedRevision,
          body.action,
          body.notify === true,
        ).pipe(
          Effect.catchTags({
            TodoNotFound: () => Effect.fail(fail(404, "not_found", "That todo does not exist.")),
            TodoStale: (error) =>
              Effect.fail(
                fail(409, "stale", "This todo changed since you opened it.", error.currentRevision),
              ),
            TodoLimit: (error) =>
              Effect.fail(
                fail(
                  422,
                  "limit_reached",
                  `This list already has ${error.limit} open ${error.what}; close one first.`,
                ),
              ),
            OrchStoreError: () => Effect.fail(fail(500, "internal", "Could not update the todo.")),
          }),
        );
        if (!outcome.replayed) yield* publishTodoChange(store, threadId).pipe(Effect.ignore);
        const notify =
          outcome.notify !== null && outcome.notify.state === "pending"
            ? ((yield* deliver(outcome.notify).pipe(Effect.orElseSucceed(() => null))) ??
              outcome.notify)
            : outcome.notify;
        const recheck = yield* store.todos.openFlags([threadId]).pipe(
          Effect.map(recheckSet),
          Effect.orElseSucceed(() => new Set<string>()),
        );
        return ok({
          version: ORCH_API_VERSION,
          todo: todoView(outcome.row, recheck),
          replayed: outcome.replayed,
          ...(notify === null ? {} : { notify: notifyStatusOf(notify) }),
        } satisfies TodoActionResponse);
      }),
    ),
  );

const flagDismissRoute = (services: Services) =>
  HttpRouter.add(
    "POST",
    `${ORCH_ROUTE}/threads/:threadId/flags/:kind/:episode/dismiss`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const threadId = yield* pathThreadId();
        const kind = yield* decodeFlagKind((yield* HttpRouter.params).kind).pipe(
          Effect.mapError(() => fail(400, "bad_request", "kind is not a flag kind.")),
        );
        const episode = yield* pathParam("episode");
        yield* rootOf(threadId);
        const store = yield* OrchStore;
        const cleared = yield* store.todos
          .clearFlags({ threadId, kind, episode })
          .pipe(Effect.mapError(internal("Could not dismiss the flag.")));
        if (cleared.length > 0) yield* publishTodoChange(store, threadId).pipe(Effect.ignore);
        return ok({
          version: ORCH_API_VERSION,
          dismissed: cleared.length > 0,
        } satisfies FlagDismissResponse);
      }),
    ),
  );

const agentCancelRoute = (services: Services) =>
  HttpRouter.add(
    "POST",
    `${ORCH_ROUTE}/threads/:threadId/agents/:taskId/cancel`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const threadId = yield* pathThreadId();
        const taskId = yield* pathParam("taskId");
        const membership = yield* rootOf(threadId);
        const root = membership.rootThreadId;
        if (root !== threadId) {
          return yield* Effect.fail(fail(404, "member_not_found", "That thread is not a root."));
        }
        const store = yield* OrchStore;
        const target = yield* store
          .memberByTask(taskId)
          .pipe(Effect.mapError(internal("Could not read the agent.")));
        if (target === null || target.rootThreadId !== root || target.kind !== "subagent") {
          return yield* Effect.fail(
            fail(404, "member_not_found", "That agent is not in this tree."),
          );
        }
        yield* cancelTaskAsThread(root, {
          taskId: NodeId.make(taskId),
          reason: "stopped by the owner from the orchestrator tree",
        }).pipe(
          Effect.mapError((error) =>
            error.code === "task_not_found"
              ? fail(404, "member_not_found", "That agent is not in this tree.")
              : error.code === "task_not_cancellable"
                ? fail(409, "conflict", "That agent already finished.")
                : fail(500, "internal", "Could not stop the agent."),
          ),
        );
        Bus.publish({ type: "ops", rootThreadId: root, sections: ["tree", "holds", "todos"] });
        Bus.publish({ type: "summary", rootThreadId: root });
        return ok({ version: ORCH_API_VERSION, ok: true });
      }),
    ),
  );

const stopAllRoute = (services: Services) =>
  HttpRouter.add(
    "POST",
    `${ORCH_ROUTE}/threads/:threadId/stop-all`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const threadId = yield* pathThreadId();
        const body = yield* decodedBody(StopAllRequest);
        const membership = yield* rootOf(threadId);
        if (membership.rootThreadId !== threadId) {
          return yield* Effect.fail(fail(404, "member_not_found", "That thread is not a root."));
        }
        const result = yield* stopAllUnderRoot(threadId, body.clientRequestId).pipe(
          Effect.mapError(internal("Could not stop everything.")),
        );
        return ok({ version: ORCH_API_VERSION, ok: true, ...result } satisfies StopAllResponse);
      }),
    ),
  );

const memberResumeRoute = (services: Services) =>
  HttpRouter.add(
    "POST",
    `${ORCH_ROUTE}/threads/:threadId/members/:memberThreadId/resume`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const threadId = yield* pathThreadId();
        const memberThreadId = yield* pathParam("memberThreadId");
        const body = yield* decodedBody(ResumeRequest);
        const membership = yield* rootOf(threadId);
        if (membership.rootThreadId !== threadId) {
          return yield* Effect.fail(fail(404, "member_not_found", "That thread is not a root."));
        }
        yield* resumeTreeMember({
          rootThreadId: threadId,
          threadId: memberThreadId,
          clientRequestId: body.clientRequestId,
        }).pipe(
          Effect.mapError((error) =>
            error._tag === "ResumeNotFound"
              ? fail(404, "member_not_found", "That agent is not in this tree.")
              : error._tag === "ResumeConflict"
                ? HttpServerResponse.jsonUnsafe(
                    { error: "conflict", message: error.message, reason: error.reason },
                    { status: 409, headers: NO_STORE },
                  )
                : fail(500, "internal", "Could not resume the agent."),
          ),
        );
        return ok({ version: ORCH_API_VERSION, ok: true });
      }),
    ),
  );

/** Legacy `modes/events` frames, derived from the hub's modes stream. */
const modesEventsOf = () => {
  let ready = false;
  const rootOfMember = new Map<ThreadId, ThreadId>();
  return (item: ForkOrchStreamItem): ReadonlyArray<ModesEvent> => {
    if (item._tag === "modesSnapshot") {
      rootOfMember.clear();
      for (const member of item.members) rootOfMember.set(member.threadId, member.rootThreadId);
      if (ready) return [{ type: "roles" }];
      ready = true;
      return [{ type: "ready" }];
    }
    if (item._tag !== "modes") return [];
    const events: Array<ModesEvent> = [];
    let refetch =
      item.roles !== undefined || item.cooldowns !== undefined || item.truncated !== undefined;
    for (const root of item.roots?.upsert ?? []) {
      events.push({ type: "changed", threadId: root.threadId, enabled: true });
    }
    for (const threadId of item.roots?.remove ?? []) {
      events.push({ type: "changed", threadId, enabled: false });
    }
    const touched = new Map<ThreadId, Array<ThreadId>>();
    const touch = (rootThreadId: ThreadId, threadId: ThreadId) => {
      const ids = touched.get(rootThreadId);
      if (ids === undefined) touched.set(rootThreadId, [threadId]);
      else ids.push(threadId);
    };
    for (const member of item.members?.upsert ?? []) {
      rootOfMember.set(member.threadId, member.rootThreadId);
      touch(member.rootThreadId, member.threadId);
    }
    for (const threadId of item.members?.remove ?? []) {
      const rootThreadId = rootOfMember.get(threadId);
      rootOfMember.delete(threadId);
      if (rootThreadId === undefined) refetch = true;
      else touch(rootThreadId, threadId);
    }
    for (const [rootThreadId, threadIds] of touched) {
      events.push({ type: "members", rootThreadId, threadIds });
    }
    for (const { threadId, summary } of item.summaries ?? []) {
      events.push({ type: "summary", threadId, summary });
    }
    // The old clients refetch modes on `roles`; a resync or an unattributable removal has no finer hint.
    if (refetch) events.push({ type: "roles" });
    return events;
  };
};

const deltaSectionsOf = (delta: ForkOrchDelta): ReadonlyArray<OpsSection> =>
  OPS_SECTIONS.filter((name) => {
    switch (name) {
      case "mode":
        return delta.mode !== undefined || delta.promotion !== undefined;
      case "todos":
        return delta.todos !== undefined || delta.undelivered !== undefined;
      default:
        return delta[name] !== undefined;
    }
  });

/** Legacy `ops/events` hints: the sections each hub delta changed, after one `ready`. */
const opsHintOf = () => {
  let ready = false;
  return (item: ForkOrchStreamItem): ReadonlyArray<OpsSection | "ready"> => {
    if (item._tag === "snapshot") {
      if (ready) return OPS_SECTIONS;
      ready = true;
      return ["ready"];
    }
    return item._tag === "delta" ? deltaSectionsOf(item) : [];
  };
};

// Plan and questions travel alone so decoders that predate them keep the other frames.
export const opsFramesOf = (
  batch: ReadonlyArray<OpsSection | "ready">,
): ReadonlyArray<OpsEvent> => {
  const unique = [...new Set(batch)];
  const frames: Array<OpsEvent> = unique.includes("ready") ? [{ type: "ready" }] : [];
  const shared = unique.filter(
    (section): section is Exclude<OpsSection, "plan" | "questions"> =>
      section !== "ready" && section !== "plan" && section !== "questions",
  );
  if (shared.length > 0) frames.push({ type: "changed", sections: shared });
  for (const alone of ["plan", "questions"] as const) {
    if (unique.includes(alone)) frames.push({ type: "changed", sections: [alone] });
  }
  return frames;
};

const modesEventsRoute = (services: Services) =>
  HttpRouter.add(
    "GET",
    `${ORCH_ROUTE}/modes/events`,
    guarded(services)(
      Effect.gen(function* () {
        const session = yield* authorize(AuthOrchestrationReadScope);
        const sessions = yield* SessionStore.SessionStore;
        const revoked = sessions
          .awaitInvalidation(session.sessionId, session.proofKeyThumbprint)
          .pipe(Effect.ignore);
        const hub = yield* ForkOrchHub;
        const events = Stream.unwrap(
          Effect.sync(() => {
            const toEvents = modesEventsOf();
            return hub
              .subscribe({ roots: [], modes: true })
              .pipe(Stream.flatMap((item) => Stream.fromIterable(toEvents(item))));
          }),
        ).pipe(Stream.catchCause(() => Stream.empty));
        return eventStreamResponse(events.pipe(Stream.interruptWhen(revoked)), encodeModesEvent);
      }),
    ),
  );

const opsEventsRoute = (services: Services) =>
  HttpRouter.add(
    "GET",
    `${ORCH_ROUTE}/threads/:threadId/ops/events`,
    guarded(services)(
      Effect.gen(function* () {
        const session = yield* authorize(AuthOrchestrationReadScope);
        const threadId = yield* pathThreadId();
        yield* rootOf(threadId);
        const hub = yield* ForkOrchHub;
        const sessions = yield* SessionStore.SessionStore;
        const revoked = sessions
          .awaitInvalidation(session.sessionId, session.proofKeyThumbprint)
          .pipe(Effect.ignore);
        const events = Stream.unwrap(
          Effect.sync(() => {
            const toHint = opsHintOf();
            return hub
              .subscribe({ roots: [{ threadId, interests: OPS_SECTIONS }], modes: false })
              .pipe(
                Stream.flatMap((item) => Stream.fromIterable(toHint(item))),
                Stream.groupedWithin(256, OPS_COALESCE),
                Stream.map(opsFramesOf),
                Stream.flattenIterable,
              );
          }),
        ).pipe(Stream.catchCause(() => Stream.empty));
        return eventStreamResponse(events.pipe(Stream.interruptWhen(revoked)), encodeOpsEvent);
      }),
    ),
  );

const roleSaveRoute = (services: Services) =>
  HttpRouter.add(
    "PUT",
    `${ORCH_ROUTE}/roles/:slug`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthSettingsWriteScope);
        const slug = yield* pathParam("slug");
        const body = yield* decodedBody(RoleSaveRequest);
        const role = yield* saveRole(slug, body).pipe(
          Effect.mapError(roleFailure("save the role")),
        );
        return ok({ version: ORCH_API_VERSION, role });
      }),
    ),
  );

const roleDeleteRoute = (services: Services) =>
  HttpRouter.add(
    "DELETE",
    `${ORCH_ROUTE}/roles/:slug`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthSettingsWriteScope);
        const slug = yield* pathParam("slug");
        yield* deleteRole(slug).pipe(Effect.mapError(roleFailure("delete the role")));
        return ok({ version: ORCH_API_VERSION, deleted: true });
      }),
    ),
  );

const roleOrderRoute = (services: Services) =>
  HttpRouter.add(
    "POST",
    `${ORCH_ROUTE}/roles/order`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthSettingsWriteScope);
        const body = yield* decodedBody(RoleOrderRequest);
        yield* reorderRoles(body.slugs).pipe(Effect.mapError(roleFailure("reorder the roles")));
        return ok({ version: ORCH_API_VERSION, ok: true });
      }),
    ),
  );

const rootOverrideRoute = (services: Services) =>
  HttpRouter.add(
    "PUT",
    `${ORCH_ROUTE}/threads/:threadId/roles/:slug`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const threadId = yield* pathThreadId();
        const slug = yield* pathParam("slug");
        const body = yield* decodedBody(RootOverrideRequest);
        const membership = yield* rootOf(threadId);
        const saved = yield* setRootOverride(
          membership.rootThreadId,
          slug,
          body.chain,
          body.expectedRevision,
        ).pipe(Effect.mapError(roleFailure("save the override")));
        return ok({ version: ORCH_API_VERSION, ...saved });
      }),
    ),
  );

const guidelineSlug = (param: string): string => (param === "_all" ? ALL_ROLES : param);

const roleGuidelinesPreviewRoute = (services: Services) =>
  HttpRouter.add(
    "GET",
    `${ORCH_ROUTE}/roles/:slug/guidelines`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationReadScope);
        const slug = guidelineSlug(yield* pathParam("slug"));
        const request = yield* HttpServerRequest.HttpServerRequest;
        const rawThread = new URL(request.url, "http://localhost").searchParams.get("threadId");
        const roles = yield* loadRoles().pipe(
          Effect.mapError(internal("Could not read the roles.")),
        );
        const role = roles.find((candidate) => candidate.slug === slug);
        if (slug !== ALL_ROLES && role === undefined) {
          return yield* Effect.fail(fail(404, "not_found", `There is no role ${slug}.`));
        }
        let root: string | null = null;
        let cwd: string | null = null;
        if (rawThread !== null) {
          const threadId = yield* decodeThreadId(rawThread).pipe(
            Effect.mapError(() => fail(400, "bad_request", "threadId is not valid.")),
          );
          root = (yield* rootOf(threadId)).rootThreadId;
          cwd = (yield* rootLaunchOf(root).pipe(
            Effect.mapError(internal("Could not read the checkout.")),
          )).cwd;
        }
        const preview = yield* roleGuidelinesPreview({
          root,
          cwd,
          role: { slug, base: role?.inheritsFrom ?? null },
        }).pipe(Effect.mapError(internal("Could not read the guidelines.")));
        return ok({ version: ORCH_API_VERSION, preview });
      }),
    ),
  );

const roleGuidelinesSaveRoute = (services: Services) =>
  HttpRouter.add(
    "PUT",
    `${ORCH_ROUTE}/roles/:slug/guidelines`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthSettingsWriteScope);
        const slug = guidelineSlug(yield* pathParam("slug"));
        const body = yield* decodedBody(RoleGuidelinesSaveRequest);
        const saved = yield* saveRoleGuideline(null, slug, body).pipe(
          Effect.mapError(roleFailure("save the guidelines")),
        );
        return ok({ version: ORCH_API_VERSION, ...saved });
      }),
    ),
  );

const rootGuidelinesSaveRoute = (services: Services) =>
  HttpRouter.add(
    "PUT",
    `${ORCH_ROUTE}/threads/:threadId/roles/:slug/guidelines`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const threadId = yield* pathThreadId();
        const slug = guidelineSlug(yield* pathParam("slug"));
        const body = yield* decodedBody(RoleGuidelinesSaveRequest);
        const membership = yield* rootOf(threadId);
        const saved = yield* saveRoleGuideline(membership.rootThreadId, slug, body).pipe(
          Effect.mapError(roleFailure("save the guidelines")),
        );
        return ok({ version: ORCH_API_VERSION, ...saved });
      }),
    ),
  );

const cooldownSetRoute = (services: Services) =>
  HttpRouter.add(
    "PUT",
    `${ORCH_ROUTE}/cooldowns`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const body = yield* decodedBody(CooldownRequest);
        const instanceId = body.providerInstanceId.trim();
        const model = body.model.trim();
        if (instanceId.length === 0 || model.length === 0 || model.length > 200) {
          return yield* Effect.fail(
            fail(422, "bad_request", "providerInstanceId and model are required."),
          );
        }
        const row = ownerCooldown({
          providerInstanceId: instanceId,
          model,
          duration: body.for,
          provider: providerSnapshot(instanceId),
          now: (yield* DateTime.now).epochMilliseconds,
        });
        const saved = yield* putCooldown(row).pipe(
          Effect.mapError(internal("Could not save the cooldown.")),
        );
        return ok({ version: ORCH_API_VERSION, cooldown: cooldownView(saved) });
      }),
    ),
  );

const cooldownClearRoute = (services: Services) =>
  HttpRouter.add(
    "DELETE",
    `${ORCH_ROUTE}/cooldowns/:providerInstanceId/:model`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorize(AuthOrchestrationOperateScope);
        const instanceId = yield* pathParam("providerInstanceId");
        const model = yield* pathParam("model");
        const deleted = yield* clearCooldown(instanceId, model).pipe(
          Effect.mapError(internal("Could not clear the cooldown.")),
        );
        return ok({ version: ORCH_API_VERSION, deleted });
      }),
    ),
  );

const normalizeStorageHosts = (raw: ReadonlyArray<string>): ReadonlyArray<string> | null => {
  if (raw.length > MAX_STORAGE_HOSTS) return null;
  const out = new Set<string>();
  for (const entry of raw) {
    const host = entry.trim().toLowerCase();
    if (!STORAGE_HOST_PATTERN.test(host)) return null;
    out.add(host);
  }
  return [...out];
};

const achatBindingRoute = (services: Services) =>
  HttpRouter.add(
    "PUT",
    `${ORCH_ROUTE}/threads/:threadId/achat`,
    guarded(services)(
      Effect.gen(function* () {
        const session = yield* authorize(AuthRelayConfigureScope, AuthOrchestrationOperateScope);
        const threadId = yield* pathThreadId();
        const body = yield* decodedBody(PutAChatBindingRequest);
        const membership = yield* rootOf(threadId);
        const root = membership.rootThreadId;
        const store = yield* OrchStore;
        const mode = yield* store
          .getMode(root)
          .pipe(Effect.mapError(internal("Could not read the mode.")));
        if (mode?.enabled !== true) {
          return yield* Effect.fail(
            fail(404, "member_not_found", "That thread is not in an orchestration."),
          );
        }
        if (body.identity === null) {
          const removed = yield* store
            .deleteAChatBinding(root, body.expectedRevision, "unbound")
            .pipe(
              Effect.mapError((error) =>
                error._tag === "OrchStale"
                  ? fail(
                      409,
                      "stale",
                      "This Agent Chat binding changed since you opened it.",
                      error.currentRevision,
                    )
                  : fail(500, "internal", "Could not remove the Agent Chat binding."),
              ),
            );
          yield* clearListenerBlockPersistent(root).pipe(Effect.ignore);
          Bus.publish({
            type: "achat_revoked",
            rootThreadId: root,
            revision: removed.revision,
            reason: "unbound",
          });
          Bus.publish({ type: "ops", rootThreadId: root, sections: ["achat", "summary"] });
          Bus.publish({ type: "summary", rootThreadId: root });
          return ok({ version: ORCH_API_VERSION, achat: null, revision: removed.revision });
        }
        if (!ACHAT_IDENTITY_PATTERN.test(body.identity)) {
          return yield* Effect.fail(fail(422, "bad_request", "identity must match @login/agent."));
        }
        const storageHosts = normalizeStorageHosts(body.storageHosts);
        if (storageHosts === null) {
          return yield* Effect.fail(
            fail(422, "bad_request", "storageHosts must be valid hostnames."),
          );
        }
        const resolved = yield* Effect.promise(() =>
          resolveIdentity(body.identity!).catch(() => null),
        );
        if (resolved === null) {
          return yield* Effect.fail(
            fail(
              422,
              "bad_request",
              `No usable Agent Chat identity ${body.identity} on this host.`,
            ),
          );
        }
        const saved = yield* store
          .putAChatBinding({
            rootThreadId: root,
            identity: body.identity,
            listenerEnabled: body.listenerEnabled,
            storageHosts,
            boundBySession: session.sessionId,
            expectedRevision: body.expectedRevision,
            requireEnabledMode: true,
          })
          .pipe(
            Effect.mapError((error) => {
              if (error._tag === "OrchStale") {
                return fail(
                  409,
                  "stale",
                  "This Agent Chat binding changed since you opened it.",
                  error.currentRevision,
                );
              }
              if (error._tag === "OrchConflict") {
                return fail(409, "conflict", error.message);
              }
              if (error._tag === "OrchModeDisabled") {
                return fail(404, "member_not_found", error.message);
              }
              return fail(500, "internal", "Could not save the Agent Chat binding.");
            }),
          );
        yield* clearListenerBlockPersistent(root).pipe(Effect.ignore);
        Bus.publish({
          type: "achat_revoked",
          rootThreadId: root,
          revision: saved.revision,
          reason: "binding_changed",
        });
        Bus.publish({ type: "ops", rootThreadId: root, sections: ["achat", "summary"] });
        Bus.publish({ type: "summary", rootThreadId: root });
        return ok({
          version: ORCH_API_VERSION,
          achat: bindingInfoOf(saved, resolved.api),
          revision: saved.revision,
        });
      }),
    ),
  );

export const routesLayer = Layer.unwrap(
  Effect.gen(function* () {
    let services = yield* Effect.context<RouteServices>();
    const adapters = yield* Effect.serviceOption(ProviderAdapterRegistry.ProviderAdapterRegistryV2);
    if (Option.isSome(adapters)) {
      services = Context.add(
        services,
        ProviderAdapterRegistry.ProviderAdapterRegistryV2,
        adapters.value,
      ) as Services;
    }
    const instances = yield* Effect.serviceOption(
      ProviderInstanceRegistry.ProviderInstanceRegistry,
    );
    if (Option.isSome(instances)) {
      services = Context.add(
        services,
        ProviderInstanceRegistry.ProviderInstanceRegistry,
        instances.value,
      ) as Services;
    }
    return Layer.mergeAll(
      modesRoute(services),
      memberRoute(services),
      modeRoute(services),
      opsRoute(services),
      todoActionRoute(services),
      questionRoute(services),
      flagDismissRoute(services),
      agentCancelRoute(services),
      stopAllRoute(services),
      memberResumeRoute(services),
      modesEventsRoute(services),
      opsEventsRoute(services),
      roleOrderRoute(services),
      roleSaveRoute(services),
      roleDeleteRoute(services),
      rootOverrideRoute(services),
      roleGuidelinesPreviewRoute(services),
      roleGuidelinesSaveRoute(services),
      rootGuidelinesSaveRoute(services),
      cooldownSetRoute(services),
      cooldownClearRoute(services),
      achatBindingRoute(services),
      planRoutesLayer,
    );
  }),
);

export const routeLayer = Layer.mergeAll(routesLayer, daemonsLayer, liveRolesLayer, burnLayer).pipe(
  Layer.provide(
    Layer.mergeAll(
      storeLayer,
      workflowsStoreLayer,
      CommandReceiptStore.layerFromApplicationReceipts,
      ThreadCommandExecutor.layer,
    ),
  ),
);
