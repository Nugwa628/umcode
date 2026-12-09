/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Latch from "effect/Latch";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Sse from "effect/encoding/Sse";
import { HttpClient, HttpClientError, HttpClientRequest } from "effect/http";

import {
  type ArchivePlanRequest,
  ArchivePlanResponse,
  type DecisionPrerequisite,
  type PlanConflictReason,
  type PlanNodeId,
  type PlanView,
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
  ModesEvent,
  ModesResponse,
  OpsEvent,
  OpsPartialResponse,
  OpsResponse,
  type OpsSection,
  OrchestrationErrorResponse,
  QuestionDetailResponse,
  type QuestionView,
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

export const fetchModesAt = (url: string) => fetchJsonAt(url, ModesResponse);
const fetchOpsAt = (url: string) => fetchJsonAt(url, OpsResponse);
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

const sameRoot = (a: RootEntry, b: RootEntry) =>
  a.maxDepth === b.maxDepth &&
  a.maxActive === b.maxActive &&
  a.revision === b.revision &&
  sameSummary(a.summary, b.summary);

const sameMember = (a: MemberEntry, b: MemberEntry) =>
  a.rootThreadId === b.rootThreadId && a.roleSlug === b.roleSlug;

const sameRole = (a: RoleView, b: RoleView) =>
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

export function readyModes(response: ModesResponse, previous: ReadyModes | null): ReadyModes {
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

export type ModesStep =
  | { readonly state: ModesState; readonly refetch: boolean }
  | { readonly state: null; readonly refetch: false };

/** What an event does to the snapshot, and whether the snapshot must be read again. */
export function applyModesEvent(state: ReadyModes, event: ModesEvent): ModesStep {
  switch (event.type) {
    case "summary": {
      const root = state.roots.get(event.threadId);
      if (root === undefined) return { state: null, refetch: false };
      if (sameSummary(root.summary, event.summary)) return { state: null, refetch: false };
      const roots = new Map(state.roots).set(event.threadId, { ...root, summary: event.summary });
      return { state: { ...state, roots }, refetch: false };
    }
    case "changed":
      return {
        state: event.enabled ? { ...state, epoch: state.epoch + 1 } : state,
        refetch: true,
      };
    case "members": {
      const memberEpochs = new Map(state.memberEpochs);
      for (const threadId of event.threadIds) {
        memberEpochs.set(threadId, (memberEpochs.get(threadId) ?? 0) + 1);
      }
      return { state: { ...state, memberEpochs }, refetch: true };
    }
    case "roles":
    case "ready":
      return { state, refetch: true };
  }
}

class Disconnected extends Schema.TaggedError<Disconnected>()("OrchestrationDisconnected", {}) {}

const parseEvent = <A>(schema: Schema.Decoder<A>) => {
  const decode = Schema.decodeUnknownOption(schema);
  return (event: { readonly event: string; readonly data: string }): Option.Option<A> => {
    try {
      const parsed: unknown = JSON.parse(event.data);
      if (typeof parsed !== "object" || parsed === null) return Option.none();
      const named =
        "type" in parsed || event.event === "message" ? parsed : { ...parsed, type: event.event };
      return decode(named);
    } catch {
      return Option.none();
    }
  };
};

/** Decoded events of one SSE stream. Ends without failing when the routes are absent; fails when the server closes it. */
const eventsAt = <A>(url: string, schema: Schema.Decoder<A>) => {
  const decode = parseEvent(schema);
  return Stream.unwrap(
    Effect.gen(function* () {
      const client = yield* HttpClient.HttpClient;
      const response = yield* client
        .get(url, { headers: { accept: "text/event-stream" } })
        .pipe(Effect.mapError(() => new Disconnected()));
      if (response.status >= 500) return yield* new Disconnected();
      if (
        response.status !== 200 ||
        !/^text\/event-stream/i.test(response.headers["content-type"] ?? "")
      ) {
        return Stream.empty;
      }
      return response.stream.pipe(
        Stream.decodeText,
        Stream.pipeThroughChannel(Sse.decode()),
        Stream.mapError(() => new Disconnected()),
        Stream.filterMap((event) => {
          const decoded = decode(event);
          return Option.isSome(decoded) ? Result.succeed(decoded.value) : Result.failVoid;
        }),
        Stream.concat(Stream.fail(new Disconnected())),
      );
    }),
  );
};

export interface Timing {
  readonly read: Schedule.Schedule<unknown, unknown>;
  readonly reconnect: Schedule.Schedule<unknown, unknown>;
}

const DEFAULT_TIMING: Timing = {
  read: Schedule.exponential("500 millis"),
  reconnect: Schedule.min([Schedule.exponential("1 second"), Schedule.spaced("30 seconds")]),
};
const READ_RETRIES = 3;

class Unavailable extends Schema.TaggedError<Unavailable>()("OrchestrationUnavailable", {}) {}

export interface OpsDirty {
  readonly reload: boolean;
  readonly sections: ReadonlyArray<OpsSection>;
}

/** Coalesces ops SSE events into a bounded dirty state (a ready bit + wanted section set) between consumer pulls. */
export const coalesceDirtyOps = <E, R>(
  events: Stream.Stream<OpsEvent, E, R>,
  wanted: ReadonlyArray<OpsSection>,
): Stream.Stream<OpsDirty, E, R> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const wantedSet = new Set<OpsSection>(wanted);
      let reload = false;
      const dirty = new Set<OpsSection>();
      let done = false;
      let failure: Cause.Cause<E> | null = null;
      const wakeup = Latch.makeUnsafe(false);

      const record = (batch: ReadonlyArray<OpsEvent>) => {
        let changed = false;
        for (const event of batch) {
          if (event.type === "ready") {
            if (!reload) {
              reload = true;
              dirty.clear();
              changed = true;
            }
          } else if (!reload) {
            for (const section of event.sections) {
              if (wantedSet.has(section) && !dirty.has(section)) {
                dirty.add(section);
                changed = true;
              }
            }
          }
        }
        if (changed) wakeup.openUnsafe();
      };

      const takeDirty = (): OpsDirty | null => {
        if (reload) {
          reload = false;
          dirty.clear();
          return { reload: true, sections: [] };
        }
        if (dirty.size === 0) return null;
        const sections = wanted.filter((section) => dirty.has(section));
        dirty.clear();
        return { reload: false, sections };
      };

      yield* events.pipe(
        Stream.chunks,
        Stream.runForEach((batch) => Effect.sync(() => record(batch))),
        Effect.onExit((exit) =>
          Effect.sync(() => {
            if (exit._tag === "Failure") failure = exit.cause;
            done = true;
            wakeup.openUnsafe();
          }),
        ),
        Effect.forkScoped,
      );

      return Stream.unfold(undefined, () =>
        Effect.gen(function* () {
          for (;;) {
            const next = takeDirty();
            if (next !== null) return [next, undefined] as const;
            if (done) {
              if (failure !== null) return yield* Effect.failCause(failure);
              return undefined;
            }
            wakeup.closeUnsafe();
            if (reload || dirty.size > 0 || done) {
              wakeup.openUnsafe();
              continue;
            }
            yield* wakeup.await;
          }
        }),
      );
    }),
  );

// A 5xx or a network error is retried a few times before the stream reconnects.
const readWithRetry = <A>(
  read: Effect.Effect<Fetched<A>, HttpClientError.HttpClientError, HttpClient.HttpClient>,
  schedule: Schedule.Schedule<unknown, unknown>,
) =>
  read.pipe(
    Effect.filterOrFail(
      (result) => !(result._tag === "Failed" && result.retryable === true),
      () => new Unavailable(),
    ),
    Effect.mapError(() => new Unavailable()),
    Effect.retry({ schedule, times: READ_RETRIES }),
    Effect.mapError(() => new Disconnected()),
  );

/** The modes snapshot, kept current by the modes event stream. Ends after one Unsupported on a stock server. */
export const modesStreamAt = (
  urls: { readonly snapshot: string; readonly events: string },
  timing: Timing = DEFAULT_TIMING,
): Stream.Stream<ModesState, never, HttpClient.HttpClient> =>
  Stream.unwrap(
    Effect.sync(() => {
      // Outlives reconnects, so a reconnect keeps the last snapshot until the new one lands.
      let current: ReadyModes | null = null;
      const load = Effect.fn("orchestration.modes.load")(function* () {
        const result = yield* readWithRetry(fetchModesAt(urls.snapshot), timing.read);
        if (result._tag === "Ok") return (current = readyModes(result.data, current));
        if (result._tag === "Unsupported") return UNSUPPORTED_STATE;
        return current ?? null;
      });
      const events = eventsAt(urls.events, ModesEvent).pipe(
        Stream.mapEffect((event) =>
          Effect.gen(function* () {
            if (current === null) return null;
            const step = applyModesEvent(current, event);
            if (step.state?._tag === "Ready") current = step.state;
            if (!step.refetch) return step.state;
            return yield* load();
          }),
        ),
        Stream.filterMap((state) => (state === null ? Result.failVoid : Result.succeed(state))),
      );
      return Stream.unwrap(
        load().pipe(
          Effect.map((first) =>
            first === null
              ? Stream.fail(new Disconnected())
              : first._tag === "Unsupported"
                ? Stream.make(first)
                : Stream.concat(Stream.make(first), events),
          ),
        ),
      ).pipe(Stream.retry(timing.reconnect), Stream.orDie);
    }),
  );

export type OpsState = Exclude<Fetched<OpsResponse>, { readonly _tag: "Failed" }>;

export const SNAPSHOT_SECTIONS: ReadonlyArray<OpsSection> = [
  "mode",
  "summary",
  "tree",
  "roles",
  "burn",
];

const CORE_SECTIONS: ReadonlyArray<OpsSection> = ["mode", "summary", "tree"];

/** The dock reads roles, todos/holds/flags and any Agent Chat binding. */
export const DOCK_SECTIONS: ReadonlyArray<OpsSection> = [
  ...CORE_SECTIONS,
  "roles",
  "todos",
  "holds",
  "flags",
  "achat",
];

/** Burn is costly, so only the mounted Burn view asks for it. */
export const BURN_SECTIONS: ReadonlyArray<OpsSection> = [...CORE_SECTIONS, "burn"];

const sectionsUrl = (url: string, sections: ReadonlyArray<OpsSection>) =>
  `${url}${url.includes("?") ? "&" : "?"}sections=${sections.join(",")}`;

/** The sections a partial read named, laid over the snapshot already held. */
export const mergeOps = (current: OpsResponse, partial: OpsPartialResponse): OpsResponse => {
  const roles = partial.roles ?? current.roles;
  const burn = partial.burn ?? current.burn;
  const todos = partial.todos ?? current.todos;
  const undelivered = partial.undelivered ?? current.undelivered;
  const holds = partial.holds ?? current.holds;
  const flags = partial.flags ?? current.flags;
  const achat = partial.achat === undefined ? current.achat : partial.achat;
  const plan = partial.plan === undefined ? current.plan : partial.plan;
  const promotion = partial.promotion ?? current.promotion;
  return {
    version: current.version,
    mode: partial.mode ?? current.mode,
    ...(promotion === undefined ? {} : { promotion }),
    summary: partial.summary ?? current.summary,
    tree: partial.tree ?? current.tree,
    ...(roles === undefined ? {} : { roles }),
    ...(burn === undefined ? {} : { burn }),
    ...(todos === undefined ? {} : { todos }),
    ...(undelivered === undefined ? {} : { undelivered }),
    ...(holds === undefined ? {} : { holds }),
    ...(flags === undefined ? {} : { flags }),
    ...(achat === undefined ? {} : { achat }),
    ...(plan === undefined ? {} : { plan }),
  };
};

/** One shown thread's ops snapshot; an announced change reads only the wanted sections it names. */
export const opsStreamAt = (
  urls: { readonly snapshot: string; readonly events: string },
  timing: Timing = DEFAULT_TIMING,
  wanted: ReadonlyArray<OpsSection> = CORE_SECTIONS,
): Stream.Stream<OpsState, never, HttpClient.HttpClient> =>
  Stream.unwrap(
    Effect.sync(() => {
      const snapshotUrl =
        wanted === CORE_SECTIONS ? urls.snapshot : sectionsUrl(urls.snapshot, wanted);
      let last: OpsState | null = null;
      const load = Effect.fn("orchestration.ops.load")(function* () {
        const result = yield* readWithRetry(fetchOpsAt(snapshotUrl), timing.read);
        if (result._tag === "Failed") return last;
        return (last = result);
      });
      const loadSections = Effect.fn("orchestration.ops.loadSections")(function* (
        sections: ReadonlyArray<OpsSection>,
      ) {
        const held = last;
        if (held?._tag !== "Ok") return yield* load();
        const result = yield* readWithRetry(
          fetchJsonAt(sectionsUrl(urls.snapshot, sections), OpsPartialResponse),
          timing.read,
        );
        if (result._tag === "Failed") return last;
        if (result._tag !== "Ok") return (last = result);
        return (last = { _tag: "Ok", data: mergeOps(held.data, result.data) });
      });
      const events = coalesceDirtyOps(eventsAt(urls.events, OpsEvent), wanted).pipe(
        Stream.mapEffect((dirty) => (dirty.reload ? load() : loadSections(dirty.sections))),
        Stream.filterMap((state) => (state === null ? Result.failVoid : Result.succeed(state))),
      );
      return Stream.unwrap(
        load().pipe(
          Effect.map((first) =>
            first === null
              ? Stream.fail(new Disconnected())
              : first._tag === "Ok"
                ? Stream.concat(Stream.make(first), events)
                : Stream.make(first),
          ),
        ),
      ).pipe(Stream.retry(timing.reconnect), Stream.orDie);
    }),
  );

export type PlanState = Exclude<Fetched<PlanView>, { readonly _tag: "Failed" }>;

/** One section read alone; an older server rejects an unknown section with 400, which is terminal Unsupported. */
const fetchSectionAt = Effect.fn("orchestration.section.fetch")(function* <A>(
  url: string,
  pick: (data: OpsPartialResponse) => A | undefined,
) {
  const decode = Schema.decodeUnknownEffect(Schema.fromJsonString(OpsPartialResponse));
  const client = yield* HttpClient.HttpClient;
  const response = yield* client.get(url);
  if (response.status >= 500) return failed(response.status);
  if (response.status === 400) return UNSUPPORTED;
  if (!isJson(response.headers["content-type"])) return UNSUPPORTED;
  const text = yield* response.text;
  if (response.status === 200) {
    return yield* decode(text).pipe(
      Effect.map((data): Fetched<A> => {
        const picked = pick(data);
        return picked === undefined ? UNSUPPORTED : { _tag: "Ok", data: picked };
      }),
      Effect.orElseSucceed((): Fetched<A> => UNSUPPORTED),
    );
  }
  const error = yield* decodeError(text).pipe(Effect.option);
  if (Option.isNone(error)) return response.status === 404 ? UNSUPPORTED : failed(response.status);
  if (response.status === 404) return { _tag: "NotFound" } as Fetched<A>;
  return { _tag: "Failed", message: error.value.message } as Fetched<A>;
});

export const fetchPlanAt = (url: string) => fetchSectionAt(url, (data) => data.plan);

export type QuestionsState = Exclude<
  Fetched<ReadonlyArray<QuestionView>>,
  { readonly _tag: "Failed" }
>;

export const fetchQuestionsAt = (url: string) => fetchSectionAt(url, (data) => data.questions);

const sectionStreamAt = <A>(
  section: OpsSection,
  fetchAt: (
    url: string,
  ) => Effect.Effect<Fetched<A>, HttpClientError.HttpClientError, HttpClient.HttpClient>,
  urls: { readonly snapshot: string; readonly events: string },
  timing: Timing,
): Stream.Stream<Exclude<Fetched<A>, { readonly _tag: "Failed" }>, never, HttpClient.HttpClient> =>
  Stream.unwrap(
    Effect.sync(() => {
      const sectionUrl = sectionsUrl(urls.snapshot, [section]);
      let last: Exclude<Fetched<A>, { readonly _tag: "Failed" }> | null = null;
      const load = Effect.fn("orchestration.section.load")(function* () {
        const result = yield* readWithRetry(fetchAt(sectionUrl), timing.read);
        if (result._tag === "Failed") return last;
        return (last = result);
      });
      const events = coalesceDirtyOps(eventsAt(urls.events, OpsEvent), [section]).pipe(
        Stream.mapEffect(() => load()),
        Stream.filterMap((state) => (state === null ? Result.failVoid : Result.succeed(state))),
      );
      return Stream.unwrap(
        load().pipe(
          Effect.map((first) =>
            first === null
              ? Stream.fail(new Disconnected())
              : first._tag === "Ok"
                ? Stream.concat(Stream.make(first), events)
                : Stream.make(first),
          ),
        ),
      ).pipe(Stream.retry(timing.reconnect), Stream.orDie);
    }),
  );

export const planStreamAt = (
  urls: { readonly snapshot: string; readonly events: string },
  timing: Timing = DEFAULT_TIMING,
) => sectionStreamAt("plan", fetchPlanAt, urls, timing);

/** Questions are read alone so an older server's 400 on the unknown section never costs the dock snapshot. */
export const questionsStreamAt = (
  urls: { readonly snapshot: string; readonly events: string },
  timing: Timing = DEFAULT_TIMING,
) => sectionStreamAt("questions", fetchQuestionsAt, urls, timing);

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
