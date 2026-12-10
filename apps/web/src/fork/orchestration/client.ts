/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { HttpClient, HttpClientError, HttpClientRequest } from "effect/http";

import {
  type ArchivePlanRequest,
  ArchivePlanResponse,
  type DecisionPrerequisite,
  type PlanConflictReason,
  type PlanNodeId,
  type ReopenDecisionRequest,
  ReopenDecisionResponse,
  type ResolveDecisionRequest,
  ResolveDecisionResponse,
  type ResolveDecisionsBatchRequest,
  ResolveDecisionsBatchResponse,
  type SetPlanReviewRequest,
  SetPlanReviewResponse,
} from "./planWire";
import {
  type MemberEntry,
  MemberResponse,
  CooldownClearResponse,
  type CooldownRequest,
  CooldownResponse,
  CooldownView,
  FlagDismissResponse,
  type ModeRequest,
  ModeResponse,
  ModesResponse,
  OpsPartialResponse,
  type OpsSection,
  OrchestrationErrorResponse,
  QuestionDetailResponse,
  RoleDeleteResponse,
  type RoleGuidelinesSaveRequest,
  RoleGuidelinesPreviewResponse,
  RoleGuidelinesSaveResponse,
  type ResumeRequest,
  RoleOrderResponse,
  type StopAllRequest,
  StopAllResponse,
  type RoleSaveRequest,
  RoleSaveResponse,
  type RootEntry,
  type RootOverrideRequest,
  RootOverrideResponse,
  type RootRoles,
  type RoleView,
  type Summary,
  type Mode,
  type TodoActionRequest,
  TodoActionResponse,
} from "./wire";

export type Fetched<A> =
  | { readonly _tag: "Ok"; readonly data: A }
  | { readonly _tag: "Unsupported" }
  | { readonly _tag: "NotFound" }
  | { readonly _tag: "Failed"; readonly message: string; readonly retryable?: true };

export type ModeMutation =
  | { readonly _tag: "Done"; readonly mode: Mode }
  | { readonly _tag: "Stale"; readonly currentRevision: number | undefined }
  | { readonly _tag: "Failed"; readonly message: string };

const UNSUPPORTED = { _tag: "Unsupported" } as const;

const decodeError = Schema.decodeUnknownEffect(Schema.fromJsonString(OrchestrationErrorResponse));

const isJson = (contentType: string | undefined) => /^application\/json/i.test(contentType ?? "");

const failed = (status: number): Fetched<never> => ({
  _tag: "Failed",
  message: `The server answered ${status}.`,
  ...(status >= 500 ? { retryable: true as const } : {}),
});

/** One read. A server without the fork routes is Unsupported, never an error. */
const fetchJsonAt = Effect.fn("orchestration.fetch")(function* <S extends Schema.Top>(
  url: string,
  schema: S,
): Effect.fn.Return<
  Fetched<S["Type"]>,
  HttpClientError.HttpClientError,
  HttpClient.HttpClient | S["DecodingServices"]
> {
  const decode = Schema.decodeUnknownEffect(Schema.fromJsonString(schema));
  const client = yield* HttpClient.HttpClient;
  const response = yield* client.get(url);
  if (response.status >= 500) return failed(response.status);
  if (!isJson(response.headers["content-type"])) return UNSUPPORTED;
  const text = yield* response.text;
  if (response.status === 200) {
    return yield* decode(text).pipe(
      Effect.map((data): Fetched<S["Type"]> => ({ _tag: "Ok", data })),
      Effect.orElseSucceed((): Fetched<S["Type"]> => UNSUPPORTED),
    );
  }
  const error = yield* decodeError(text).pipe(Effect.option);
  // Only the fork's own error body proves the routes exist; a bare 404 is a stock server.
  if (Option.isNone(error)) return response.status === 404 ? UNSUPPORTED : failed(response.status);
  if (response.status === 404) return { _tag: "NotFound" };
  return { _tag: "Failed", message: error.value.message };
});

export const fetchMemberAt = (url: string) => fetchJsonAt(url, MemberResponse);
export const fetchQuestionDetailAt = (url: string) => fetchJsonAt(url, QuestionDetailResponse);

export interface ReadyModes {
  readonly _tag: "Ready";
  readonly roots: ReadonlyMap<string, RootEntry>;
  readonly members: ReadonlyMap<string, MemberEntry>;
  readonly roles: ReadonlyMap<string, RoleView>;
  readonly truncated: boolean;
  readonly cooldowns: ReadonlyArray<CooldownView>;
  /** Bumped when a root is switched on, which can turn a cached non-member into a member. */
  readonly epoch: number;
  /** Bumped per thread named by a `members` event. */
  readonly memberEpochs: ReadonlyMap<string, number>;
}

export type ModesState = { readonly _tag: "Unsupported" } | ReadyModes;

export const UNSUPPORTED_STATE: ModesState = UNSUPPORTED;

export const sameRoot = (a: RootEntry, b: RootEntry) =>
  a.maxDepth === b.maxDepth &&
  a.maxActive === b.maxActive &&
  a.revision === b.revision &&
  sameSummary(a.summary, b.summary);

export const sameMember = (a: MemberEntry, b: MemberEntry) =>
  a.rootThreadId === b.rootThreadId && a.roleSlug === b.roleSlug;

export const sameRole = (a: RoleView, b: RoleView) =>
  a.label === b.label && a.kind === b.kind && a.glyph === b.glyph && a.tint === b.tint;

// Unchanged entries keep their identity, so a refetch re-renders only what changed.
const keepIdentity = <A extends { readonly threadId?: string; readonly slug?: string }>(
  entries: ReadonlyArray<A>,
  key: (entry: A) => string,
  previous: ReadonlyMap<string, A> | undefined,
  same: (a: A, b: A) => boolean,
): ReadonlyMap<string, A> =>
  new Map(
    entries.map((entry) => {
      const old = previous?.get(key(entry));
      return [key(entry), old !== undefined && same(old, entry) ? old : entry];
    }),
  );

const NO_COOLDOWNS: ReadonlyArray<CooldownView> = [];
const isCooldownView = Schema.is(CooldownView);

const sameCooldowns = (a: ReadonlyArray<CooldownView>, b: ReadonlyArray<CooldownView>) =>
  a.length === b.length &&
  a.every((row, index) => {
    const other = b[index]!;
    return (
      row.providerInstanceId === other.providerInstanceId &&
      row.model === other.model &&
      row.until === other.until &&
      row.reason === other.reason &&
      row.detail === other.detail
    );
  });

export function readyModes(
  response: Omit<ModesResponse, "version">,
  previous: ReadyModes | null,
): ReadyModes {
  const cooldowns = response.cooldowns?.filter(isCooldownView) ?? NO_COOLDOWNS;
  return {
    _tag: "Ready",
    roots: keepIdentity(response.roots, (root) => root.threadId, previous?.roots, sameRoot),
    members: keepIdentity(
      response.members,
      (member) => member.threadId,
      previous?.members,
      sameMember,
    ),
    roles: keepIdentity(response.roles, (role) => role.slug, previous?.roles, sameRole),
    truncated: response.truncated,
    cooldowns:
      previous !== null && sameCooldowns(previous.cooldowns, cooldowns)
        ? previous.cooldowns
        : cooldowns,
    epoch: previous?.epoch ?? 0,
    memberEpochs: previous?.memberEpochs ?? new Map(),
  };
}

const sectionsUrl = (url: string, sections: ReadonlyArray<OpsSection>) =>
  `${url}${url.includes("?") ? "&" : "?"}sections=${sections.join(",")}`;

const decodeMode = Schema.decodeUnknownEffect(Schema.fromJsonString(ModeResponse));

export const putModeAt = Effect.fn("orchestration.mode.put")(
  function* (url: string, body: ModeRequest) {
    const client = yield* HttpClient.HttpClient;
    const response = yield* client.execute(
      HttpClientRequest.put(url).pipe(HttpClientRequest.bodyJsonUnsafe(body)),
    );
    const text = yield* response.text;
    if (response.status === 200) {
      return yield* decodeMode(text).pipe(
        Effect.map((decoded): ModeMutation => ({ _tag: "Done", mode: decoded.mode })),
      );
    }
    const error = yield* decodeError(text).pipe(Effect.option);
    if (response.status === 409 && Option.isSome(error) && error.value.error === "stale") {
      return { _tag: "Stale", currentRevision: error.value.currentRevision } satisfies ModeMutation;
    }
    return {
      _tag: "Failed",
      message: Option.isSome(error)
        ? error.value.message
        : `The server answered ${response.status}.`,
    } satisfies ModeMutation;
  },
  Effect.catch((error) => Effect.succeed<ModeMutation>({ _tag: "Failed", message: error.message })),
);

/** A stale revision is read from the 409 and tried once more. */
export const putModeWithRetry = Effect.fn("orchestration.mode.putWithRetry")(function* (
  url: string,
  body: ModeRequest,
) {
  const first = yield* putModeAt(url, body);
  if (first._tag !== "Stale" || first.currentRevision === undefined) return first;
  return yield* putModeAt(url, { ...body, expectedRevision: first.currentRevision });
});

export type Mutated<A> =
  | { readonly _tag: "Done"; readonly value: A; readonly retried?: true }
  | {
      readonly _tag: "Stale";
      readonly currentRevision: number | undefined;
      readonly message?: string | undefined;
      readonly reason?: string | undefined;
    }
  | { readonly _tag: "Failed"; readonly message: string };

const mutateAt = Effect.fn("orchestration.mutate")(
  function* <S extends Schema.Top>(request: HttpClientRequest.HttpClientRequest, schema: S) {
    const client = yield* HttpClient.HttpClient;
    const response = yield* client.execute(request);
    const text = yield* response.text;
    if (response.status === 200) {
      const value = yield* Schema.decodeEffect(Schema.fromJsonString(schema))(text);
      return { _tag: "Done", value } as Mutated<S["Type"]>;
    }
    const error = yield* decodeError(text).pipe(Effect.option);
    if (response.status === 409) {
      return {
        _tag: "Stale",
        currentRevision: Option.isSome(error) ? error.value.currentRevision : undefined,
        ...(Option.isSome(error) && error.value.error === "conflict"
          ? { message: error.value.message, reason: error.value.reason }
          : {}),
      } as Mutated<S["Type"]>;
    }
    return {
      _tag: "Failed",
      message: Option.isSome(error)
        ? error.value.message
        : `The server answered ${response.status}.`,
    } as Mutated<S["Type"]>;
  },
  Effect.catch((error) =>
    Effect.succeed<Mutated<never>>({ _tag: "Failed", message: String(error.message) }),
  ),
);

const del = HttpClientRequest.make("DELETE");

const withBody = <B>(request: HttpClientRequest.HttpClientRequest, body: B) =>
  request.pipe(HttpClientRequest.bodyJsonUnsafe(body));

export const putRoleAt = (url: string, body: RoleSaveRequest) =>
  mutateAt(withBody(HttpClientRequest.put(url), body), RoleSaveResponse);

export const deleteRoleAt = (url: string) => mutateAt(del(url), RoleDeleteResponse);

export const putRoleOrderAt = (url: string, slugs: ReadonlyArray<string>) =>
  mutateAt(withBody(HttpClientRequest.post(url), { slugs }), RoleOrderResponse);

export const putRootOverrideAt = (url: string, body: RootOverrideRequest) =>
  mutateAt(withBody(HttpClientRequest.put(url), body), RootOverrideResponse);

export const fetchRoleGuidelinesPreviewAt = (url: string) =>
  fetchJsonAt(url, RoleGuidelinesPreviewResponse);

export const putGlobalRoleGuidelinesAt = (url: string, body: RoleGuidelinesSaveRequest) =>
  mutateAt(withBody(HttpClientRequest.put(url), body), RoleGuidelinesSaveResponse);

export const putRootRoleGuidelinesAt = (url: string, body: RoleGuidelinesSaveRequest) =>
  mutateAt(withBody(HttpClientRequest.put(url), body), RoleGuidelinesSaveResponse);

export const putCooldownAt = (url: string, body: CooldownRequest) =>
  mutateAt(withBody(HttpClientRequest.put(url), body), CooldownResponse);

export const deleteCooldownAt = (url: string) => mutateAt(del(url), CooldownClearResponse);

export const postTodoActionAt = (url: string, body: TodoActionRequest) =>
  mutateAt(withBody(HttpClientRequest.post(url), body), TodoActionResponse);

export const postFlagDismissAt = (url: string) =>
  mutateAt(HttpClientRequest.post(url), FlagDismissResponse);

export const postAgentCancelAt = (url: string) =>
  mutateAt(HttpClientRequest.post(url), RoleOrderResponse);

export const postStopAllAt = (url: string, body: StopAllRequest) =>
  mutateAt(withBody(HttpClientRequest.post(url), body), StopAllResponse);

export const postMemberResumeAt = (url: string, body: ResumeRequest) =>
  mutateAt(withBody(HttpClientRequest.post(url), body), RoleOrderResponse);

export type PlanMutation<A> =
  | { readonly _tag: "Done"; readonly value: A }
  | {
      readonly _tag: "Stale";
      readonly message: string;
      readonly currentRevision: number | undefined;
      readonly currentPlanId: string | null | undefined;
    }
  | {
      readonly _tag: "Conflict";
      readonly message: string;
      readonly reason: PlanConflictReason | undefined;
      readonly affected: ReadonlyArray<PlanNodeId> | undefined;
      readonly prerequisites: ReadonlyArray<DecisionPrerequisite> | undefined;
    }
  | { readonly _tag: "Invalid"; readonly message: string }
  | { readonly _tag: "Forbidden"; readonly message: string }
  | { readonly _tag: "NotFound"; readonly message: string }
  | { readonly _tag: "Failed"; readonly message: string };

const mutatePlanAt = Effect.fn("orchestration.plan.mutate")(
  function* <S extends Schema.Top>(request: HttpClientRequest.HttpClientRequest, schema: S) {
    const client = yield* HttpClient.HttpClient;
    const response = yield* client.execute(request);
    const text = yield* response.text;
    if (response.status === 200) {
      const value = yield* Schema.decodeEffect(Schema.fromJsonString(schema))(text);
      return { _tag: "Done", value } as PlanMutation<S["Type"]>;
    }
    const error = yield* decodeError(text).pipe(Effect.option);
    const message = Option.isSome(error)
      ? error.value.message
      : `The server answered ${response.status}.`;
    if (response.status === 401 || response.status === 403) {
      return { _tag: "Forbidden", message } as PlanMutation<S["Type"]>;
    }
    if (response.status === 404) {
      return { _tag: "NotFound", message } as PlanMutation<S["Type"]>;
    }
    if (response.status === 400 || response.status === 422) {
      return { _tag: "Invalid", message } as PlanMutation<S["Type"]>;
    }
    if (response.status === 409 && Option.isSome(error)) {
      if (error.value.error === "conflict") {
        return {
          _tag: "Conflict",
          message,
          reason: error.value.reason,
          affected: error.value.affected,
          prerequisites: error.value.prerequisites,
        } as PlanMutation<S["Type"]>;
      }
      if (error.value.error === "stale") {
        return {
          _tag: "Stale",
          message,
          currentRevision: error.value.currentRevision,
          currentPlanId: error.value.currentPlanId,
        } as PlanMutation<S["Type"]>;
      }
    }
    return { _tag: "Failed", message } as PlanMutation<S["Type"]>;
  },
  Effect.catch((error) =>
    Effect.succeed<PlanMutation<never>>({ _tag: "Failed", message: String(error.message) }),
  ),
);

export const resolvePlanDecisionAt = (url: string, body: ResolveDecisionRequest) =>
  mutatePlanAt(withBody(HttpClientRequest.post(url), body), ResolveDecisionResponse);

export const resolvePlanDecisionsBatchAt = (url: string, body: ResolveDecisionsBatchRequest) =>
  mutatePlanAt(withBody(HttpClientRequest.post(url), body), ResolveDecisionsBatchResponse);

export const reopenPlanDecisionAt = (url: string, body: ReopenDecisionRequest) =>
  mutatePlanAt(withBody(HttpClientRequest.post(url), body), ReopenDecisionResponse);

export const archivePlanAt = (url: string, body: ArchivePlanRequest) =>
  mutatePlanAt(withBody(HttpClientRequest.post(url), body), ArchivePlanResponse);

export const setPlanReviewAt = (url: string, body: SetPlanReviewRequest) =>
  mutatePlanAt(withBody(HttpClientRequest.post(url), body), SetPlanReviewResponse);

/** Fresh roles for rebasing; null when unreadable, so the edit is reported rather than guessed. */
const fetchRolesAt = (opsUrl: string) =>
  fetchJsonAt(sectionsUrl(opsUrl, ["roles"]), OpsPartialResponse).pipe(
    Effect.map((fetched) => (fetched._tag === "Ok" ? (fetched.data.roles ?? null) : null)),
    Effect.orElseSucceed(() => null),
  );

/** A stale write is never replayed: fresh roles are read and the edit re-applied to them once, else the Stale stands. */
export const saveRebased = Effect.fn("orchestration.saveRebased")(function* <W, R>(input: {
  readonly opsUrl: string;
  readonly first: W;
  readonly send: (write: W) => Effect.Effect<Mutated<unknown>, never, R>;
  readonly rebase: (fresh: RootRoles) => W | null;
}) {
  const first = yield* input.send(input.first);
  if (first._tag !== "Stale") return first;
  const fresh = yield* fetchRolesAt(input.opsUrl);
  const next = fresh === null ? null : input.rebase(fresh);
  if (next === null) return first;
  const second = yield* input.send(next);
  return second._tag === "Done" ? { ...second, retried: true as const } : second;
});

const sameSummary = (a: Summary | null, b: Summary | null) =>
  a === b ||
  (a !== null &&
    b !== null &&
    a.active === b.active &&
    a.activeScripts === b.activeScripts &&
    a.holds === b.holds &&
    a.listener === b.listener);
