import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthRelayConfigureScope,
  AuthSettingsWriteScope,
  NodeId,
  ThreadId,
} from "@t3tools/contracts";
import * as ByteSize from "effect/ByteSize";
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
import { clearListenerBlockPersistent, listenerStatusOf } from "../achat/listener.ts";
import { ACHAT_IDENTITY_PATTERN } from "../achat/wire.ts";
import { publicNotifyError } from "../fronts/notify.ts";
import { WorkflowsJobStore, storeLayer as workflowsStoreLayer } from "../workflows/store.ts";
import { num } from "./bloat.ts";
import * as Bus from "./bus.ts";
import { cancelTaskAsThread } from "./cancel.ts";
import { resumeTreeMember } from "./resume.ts";
import { stopAllUnderRoot } from "./stopAll.ts";
import { computeHolds } from "./holds.ts";
import { daemonsLayer } from "./mcp.ts";
import { deliver } from "./outbox.ts";
import { detailOf, viewOf } from "./questions.ts";
import { raiseBarrier } from "./admission.ts";
import { applyMode, bootScan, resolveMembership, shellFacts } from "./membership.ts";
import { cachedMembership, isTopLevel } from "./membershipCache.ts";
import { planRoutesLayer } from "./planHttp.ts";
import { kickPromotion, promotionBarrierToken } from "./promotion.ts";
import { clearCooldown, cooldownView, ownerCooldown, putCooldown } from "./roles/cooldowns.ts";
import { providerSnapshot } from "./roles/cache.ts";
import { ALL_ROLES, roleGuidelinesPreview } from "./roles/guidelines.ts";
import { computeRootRoles, liveRolesLayer, rootLaunchOf } from "./roles/live.ts";
import {
  deleteRole,
  liveRoleView,
  loadRoles,
  reorderRoles,
  saveRoleGuideline,
  roleViewOf,
  saveRole,
  setRootOverride,
} from "./roles/store.ts";
import {
  type AChatBindingRow,
  type OrchStale,
  OrchStore,
  storeLayer,
  type ModeRow,
  type OutboxRow,
  type PromotionRow,
} from "./store.ts";
import type { FlagRow, TodoRow } from "./todoStore.ts";
import { ownerTodoAction, publishTodoChange, recheckSet, todoView } from "./todos.ts";
import { buildTree } from "./tree.ts";
import { burnLayer, treeBurn } from "./usage/burn.ts";
import {
  type AChatBindingInfo,
  CooldownRequest,
  FlagKind,
  MODES_MEMBER_LIMIT,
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
  type UndeliveredUnpark,
  type CooldownView,
  type FlagDismissResponse,
  type FlagView,
  type MemberResponse,
  type ModeResponse,
  type ModesResponse,
  type ModeView,
  type OpsPartialResponse,
  type OpsResponse,
  type OrchErrorResponse,
  type PromotionView,
  type QuestionDetailResponse,
  QUESTION_OPEN_PER_ROOT,
  type RoleConfigView,
  type RoleGuidelinesPreviewResponse,
  type RoleGuidelinesSaveResponse,
  type NotifyStatus,
  ResumeRequest,
  StopAllRequest,
  type StopAllResponse,
  type Summary,
  type TodoActionResponse,
} from "./wire.ts";

const BODY_LIMIT_BYTES = 16 * 1024;
const NO_STORE = { "cache-control": "no-store" };
const SUMMARY_COALESCE = Duration.seconds(1);
const OPS_TODO_LIMIT = 500;
const OPS_CLOSED_WINDOW_MS = 7 * 24 * 60 * 60_000;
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

const toModeView = (mode: ModeRow): ModeView => ({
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

const toPromotionView = (row: PromotionRow): PromotionView => ({
  state: row.state,
  updatedAt: row.updatedAt,
});

const summaryOf = Effect.fn("orchestration.http.summary")(function* (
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

const modesOf = Effect.fn("orchestration.http.modes")(function* () {
  const store = yield* OrchStore;
  const roots = (yield* store.listModes()).filter(
    (mode) => mode.enabled && mode.deletedAt === null,
  );
  const rows = (yield* Effect.forEach(roots, (root) =>
    store.membersOfRoot(root.threadId, { limit: MODES_MEMBER_LIMIT + 1 }),
  )).flat();
  rows.sort((a, b) => (a.createdAt < b.createdAt ? 1 : a.createdAt > b.createdAt ? -1 : 0));
  const members = rows.slice(0, MODES_MEMBER_LIMIT);
  const summaries = yield* Effect.forEach(roots, (root) => summaryOf(root.threadId), {
    concurrency: 4,
  });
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
  } satisfies ModesResponse;
});

type RouteServices =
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
        return ok(yield* modesOf().pipe(Effect.mapError(internal("Could not read modes."))));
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

const OPS_SECTIONS: ReadonlyArray<
  | "mode"
  | "summary"
  | "tree"
  | "roles"
  | "burn"
  | "todos"
  | "holds"
  | "flags"
  | "achat"
  | "plan"
  | "questions"
> = [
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

const STORAGE_HOST_PATTERN = /^[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?$/;
const MAX_STORAGE_HOSTS = 32;

const bindingInfoOf = (binding: AChatBindingRow, api: string | null): AChatBindingInfo => {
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

const readAChatInfo = Effect.fn("orchestration.http.achatInfo")(function* (rootThreadId: string) {
  const store = yield* OrchStore;
  const binding = yield* store.getAChatBinding(rootThreadId);
  if (binding === null) return null;
  const resolved = yield* Effect.promise(() => resolveIdentity(binding.identity).catch(() => null));
  return bindingInfoOf(binding, resolved?.api ?? null);
});

const flagViewOf = (flag: FlagRow, nowMs: number): FlagView => {
  const since = flag.kind === "quiet" ? Number(flag.episode) : Date.parse(flag.raisedAt);
  const tokens = num(flag.detail.tokens);
  const items = num(flag.detail.items);
  return {
    threadId: ThreadId.make(flag.threadId),
    kind: flag.kind,
    episode: flag.episode,
    detail: {
      ...(Number.isFinite(since) ? { sinceMs: Math.max(0, nowMs - since) } : {}),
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

/** Todos of every list in the tree (recently closed ones too, for reopen), never cutting the requested or root list, plus open flags and undelivered unpark notes. */
const todosAndFlags = Effect.fn("orchestration.http.todosAndFlags")(function* (
  rootThreadId: string,
  threadId: string,
) {
  const store = yield* OrchStore;
  const members = yield* store.membersOfRoot(rootThreadId);
  const listIds = [rootThreadId, ...members.map((row) => row.threadId)];
  const now = yield* DateTime.now;
  const nowMs = DateTime.toEpochMillis(now);
  const closedSince = DateTime.formatIso(
    DateTime.subtract(now, { milliseconds: OPS_CLOSED_WINDOW_MS }),
  );
  const flags = yield* store.todos.openFlags(listIds);
  const recheck = recheckSet(flags);
  const rows = new Map<string, TodoRow>();
  for (const listId of new Set([threadId, rootThreadId])) {
    for (const row of yield* store.todos.listForThreads([listId], closedSince, OPS_TODO_LIMIT)) {
      rows.set(`${row.threadId}\u0000${row.id}`, row);
    }
  }
  for (const row of yield* store.todos.listForThreads(listIds, closedSince, OPS_TODO_LIMIT)) {
    const key = `${row.threadId}\u0000${row.id}`;
    if (!rows.has(key)) rows.set(key, row);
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
    todos: [...rows.values()].map((row) => todoView(row, recheck)),
    undelivered,
    flags: flags.map((flag) => flagViewOf(flag, nowMs)),
  };
});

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
        const membership = yield* rootOf(threadId);
        const store = yield* OrchStore;
        const mode = yield* store
          .getMode(membership.rootThreadId)
          .pipe(Effect.mapError(internal("Could not read the mode.")));
        if (mode === null) {
          return yield* Effect.fail(
            fail(404, "member_not_found", "That thread is not in an orchestration."),
          );
        }
        const wants = (name: (typeof OPS_SECTIONS)[number]) =>
          name === "plan" || name === "questions"
            ? sections !== undefined && sections.has(name)
            : sections === undefined || sections.has(name);
        const rootThreadId = membership.rootThreadId;
        const skip = Effect.undefined;
        // Holds feed the summary too, so one computation serves both sections.
        const holds = wants("holds")
          ? yield* computeHolds(rootThreadId).pipe(
              Effect.mapError(internal("Could not read the holds.")),
            )
          : wants("summary")
            ? yield* computeHolds(rootThreadId).pipe(Effect.orElseSucceed(() => undefined))
            : undefined;
        const { tree, summary, roles, burn, lists, achat, plan, questions, promotion } =
          yield* Effect.all(
            {
              tree: wants("tree")
                ? buildTree({
                    rootThreadId,
                    scopeThreadId: rootThreadId,
                    focus: "all",
                    progress: true,
                  }).pipe(Effect.mapError(internal("Could not read the tree.")))
                : skip,
              summary: wants("summary")
                ? summaryOf(rootThreadId, holds?.total ?? null).pipe(
                    Effect.mapError(internal("Could not read the summary.")),
                  )
                : skip,
              roles: wants("roles")
                ? computeRootRoles(rootThreadId).pipe(
                    Effect.mapError(internal("Could not read the roles.")),
                  )
                : skip,
              burn: wants("burn")
                ? treeBurn(rootThreadId).pipe(Effect.mapError(internal("Could not read the burn.")))
                : skip,
              lists:
                wants("todos") || wants("flags")
                  ? todosAndFlags(rootThreadId, threadId).pipe(
                      Effect.mapError(internal("Could not read the todos.")),
                    )
                  : skip,
              achat: wants("achat")
                ? readAChatInfo(rootThreadId).pipe(
                    Effect.mapError(internal("Could not read the Agent Chat binding.")),
                  )
                : skip,
              plan: wants("plan")
                ? store.plans
                    .getPlanView(rootThreadId)
                    .pipe(Effect.mapError(internal("Could not read the plan.")))
                : skip,
              questions: wants("questions")
                ? store.questions.openForRoot(rootThreadId, QUESTION_OPEN_PER_ROOT).pipe(
                    Effect.map((rows) => rows.map(viewOf)),
                    Effect.mapError(internal("Could not read the questions.")),
                  )
                : skip,
              promotion: wants("mode")
                ? store
                    .getPromotion(rootThreadId)
                    .pipe(Effect.mapError(internal("Could not read the promotion.")))
                : Effect.succeed(null),
            },
            { concurrency: 4 },
          );
        return ok({
          version: ORCH_API_VERSION,
          ...(wants("mode") ? { mode: toModeView(mode) } : {}),
          ...(promotion === null ? {} : { promotion: toPromotionView(promotion) }),
          ...(summary === undefined ? {} : { summary }),
          ...(tree === undefined ? {} : { tree: tree.nodes }),
          ...(roles === undefined ? {} : { roles }),
          ...(burn === undefined ? {} : { burn }),
          ...(lists !== undefined && wants("todos")
            ? { todos: lists.todos, undelivered: lists.undelivered }
            : {}),
          ...(holds !== undefined && wants("holds") ? { holds } : {}),
          ...(lists !== undefined && wants("flags") ? { flags: lists.flags } : {}),
          ...(wants("achat") ? { achat: achat ?? null } : {}),
          ...(plan === undefined ? {} : { plan }),
          ...(questions === undefined ? {} : { questions }),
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
        const events = Stream.unwrap(
          Effect.gen(function* () {
            const direct = yield* Bus.subscribe;
            const summaries = yield* Bus.subscribe;
            const immediate: Stream.Stream<ModesEvent> = direct.pipe(
              Stream.flatMap((event) => {
                if (event.type === "mode") {
                  return Stream.make<[ModesEvent]>({
                    type: "changed",
                    threadId: ThreadId.make(event.threadId),
                    enabled: event.enabled,
                  });
                }
                if (event.type === "members") {
                  return Stream.make<[ModesEvent]>({
                    type: "members",
                    rootThreadId: ThreadId.make(event.rootThreadId),
                    threadIds: event.threadIds.map((id) => ThreadId.make(id)),
                  });
                }
                if (event.type === "roles" && event.rootThreadId === undefined) {
                  return Stream.make<[ModesEvent]>({ type: "roles" });
                }
                return Stream.empty;
              }),
            );
            const coalesced: Stream.Stream<ModesEvent> = summaries.pipe(
              Stream.flatMap((event) =>
                event.type === "summary" ? Stream.make(event.rootThreadId) : Stream.empty,
              ),
              Stream.groupedWithin(64, SUMMARY_COALESCE),
              Stream.mapEffect((roots) =>
                Effect.forEach([...new Set(roots)], (root) =>
                  summaryOf(root).pipe(
                    Effect.provideContext(services),
                    Effect.map((summary): ModesEvent => ({
                      type: "summary",
                      threadId: ThreadId.make(root),
                      summary,
                    })),
                  ),
                ),
              ),
              Stream.flattenIterable,
              Stream.catchCause(() => Stream.empty),
            );
            return Stream.make<[ModesEvent]>({ type: "ready" }).pipe(
              Stream.concat(Stream.merge(immediate, coalesced)),
            );
          }),
        );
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
        const membership = yield* rootOf(threadId);
        const root = membership.rootThreadId;
        const sessions = yield* SessionStore.SessionStore;
        const revoked = sessions
          .awaitInvalidation(session.sessionId, session.proofKeyThumbprint)
          .pipe(Effect.ignore);
        const events = Stream.unwrap(
          Effect.gen(function* () {
            const feed = yield* Bus.subscribe;
            const changed = feed.pipe(
              Stream.flatMap((event) => {
                if (event.type === "mode") {
                  return event.threadId === root ? Stream.make(["mode" as const]) : Stream.empty;
                }
                if (event.type === "roles") {
                  return event.rootThreadId === undefined || event.rootThreadId === root
                    ? Stream.make(["roles" as const, "tree" as const])
                    : Stream.empty;
                }
                if (event.rootThreadId !== root) return Stream.empty;
                if (event.type === "summary") return Stream.make(["summary" as const]);
                if (event.type === "members") return Stream.make(["tree" as const]);
                if (event.type === "achat_revoked") {
                  return Stream.make(["achat" as const, "summary" as const]);
                }
                return Stream.make(event.sections);
              }),
              Stream.groupedWithin(256, OPS_COALESCE),
              Stream.map((batches): ReadonlyArray<OpsEvent> => {
                const unique = [...new Set(batches.flat())];
                const shared = unique.filter(
                  (section) => section !== "plan" && section !== "questions",
                );
                const frames: Array<OpsEvent> = [];
                if (shared.length > 0) {
                  frames.push({ type: "changed", sections: shared as never });
                }
                for (const alone of ["plan", "questions"] as const) {
                  if (unique.includes(alone)) frames.push({ type: "changed", sections: [alone] });
                }
                return frames;
              }),
              Stream.flattenIterable,
            );
            return Stream.make<[OpsEvent]>({ type: "ready" }).pipe(Stream.concat(changed));
          }),
        );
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
