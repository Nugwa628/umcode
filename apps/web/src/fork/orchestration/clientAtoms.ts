/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomValue } from "@effect/atom-react";
import { parseThreadKey } from "@t3tools/client-runtime/state/entities";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { AsyncResult, Atom } from "effect/reactivity";

import * as PrimaryEnvironmentHttpLayer from "../../environments/primary/httpLayer";
import { usePrimaryEnvironmentId } from "../../state/environments";
import { primaryEnvironmentIdAtom } from "../../state/primaryEnvironment";
import { resolvePrimaryEnvironmentHttpUrl } from "../../environments/primary/target";
import {
  archivePlanAt,
  setPlanReviewAt,
  deleteCooldownAt,
  deleteRoleAt,
  fetchMemberAt,
  fetchQuestionDetailAt,
  fetchRoleGuidelinesPreviewAt,
  type Mutated,
  type ModeMutation,
  type PlanMutation,
  postAgentCancelAt,
  postFlagDismissAt,
  postMemberResumeAt,
  postStopAllAt,
  postTodoActionAt,
  putCooldownAt,
  putGlobalRoleGuidelinesAt,
  putModeAt,
  putModeWithRetry,
  putRoleAt,
  putRoleOrderAt,
  putRootOverrideAt,
  putRootRoleGuidelinesAt,
  reopenPlanDecisionAt,
  resolvePlanDecisionAt,
  resolvePlanDecisionsBatchAt,
  saveRebased,
  UNSUPPORTED_STATE,
  type ModesState,
} from "./client";
import { frontsAtomFamily } from "../fronts/clientAtoms";
import {
  opsStoreFor,
  orderTodosForViewer,
  rootOf,
  type OpsStore,
  type OpsStoreState,
  type RootOpsState,
} from "./opsStore";
import type { FrontItem } from "../fronts/wire";
import type {
  ArchivePlanRequest,
  PlanView,
  ReopenDecisionRequest,
  ResolveDecisionRequest,
  ResolveDecisionsBatchRequest,
  SetPlanReviewRequest,
} from "./planWire";
import type {
  CooldownRequest,
  CooldownView,
  FlagKind,
  ModeRequest,
  OpsSection,
  RoleConfigView,
  RoleGuidelinesSaveRequest,
  RoleGuidelinesSaveResponse,
  RoleSaveRequest,
  QuestionView,
  RoleView,
  RootEntry,
  TodoActionRequest,
  TodoItem,
} from "./wire";
import { applyRoleEdit, type ChainScope, type RoleEdit } from "./roles/rolesLogic";

const API = "/api/fork/orchestration";

const orchestrationRuntime = Atom.runtime(PrimaryEnvironmentHttpLayer.layer);

const threadUrl = (threadId: string, suffix: string) =>
  resolvePrimaryEnvironmentHttpUrl(`${API}/threads/${encodeURIComponent(threadId)}/${suffix}`);

// An atom over the environment's ops store: it holds its interest while mounted and re-reads on each store commit.
const storeAtom = <A>(
  environmentId: EnvironmentId,
  register: (store: OpsStore) => () => void,
  select: (state: OpsStoreState) => A,
) =>
  Atom.make((get): A => {
    const store = opsStoreFor(environmentId);
    get.addFinalizer(register(store));
    let current = select(store.getState());
    get.addFinalizer(
      store.subscribe(() => {
        const next = select(store.getState());
        if (next === current) return;
        current = next;
        get.setSelf(next);
      }),
    );
    return current;
  });

const modesStoreAtomFamily = Atom.family((environmentId: EnvironmentId) =>
  storeAtom(
    environmentId,
    (store) => store.acquireModes(),
    (state): ModesState | null =>
      state.modes?.ready ?? (state.connection === "unsupported" ? UNSUPPORTED_STATE : null),
  ).pipe(Atom.withLabel(`fork-orchestration:modes-store:${environmentId}`)),
);

/** The primary environment's modes, or null until the first snapshot. Read it with `appAtomRegistry.get` outside React. */
export const modesAtom = Atom.make((get): ModesState | null => {
  const environmentId = get(primaryEnvironmentIdAtom);
  return environmentId === null ? UNSUPPORTED_STATE : get(modesStoreAtomFamily(environmentId));
}).pipe(Atom.keepAlive, Atom.withLabel("fork-orchestration:modes"));

const NO_COOLDOWNS: ReadonlyArray<CooldownView> = [];

/** The snapshot's live cooldowns across providers; `readyModes` keeps the array identity while they are unchanged. */
export const cooldownsAtom = Atom.make((get): ReadonlyArray<CooldownView> => {
  const state = get(modesAtom);
  return state?._tag === "Ready" ? state.cooldowns : NO_COOLDOWNS;
}).pipe(Atom.keepAlive, Atom.withLabel("fork-orchestration:cooldowns"));

/** One root's entry; `readyModes` keeps an unchanged entry's identity, so only a changed root re-renders. */
export const rootEntryAtomFamily = Atom.family((threadId: string) =>
  Atom.make((get): RootEntry | undefined => {
    const state = get(modesAtom);
    return state?._tag === "Ready" ? state.roots.get(threadId) : undefined;
  }).pipe(Atom.withLabel(`fork-orchestration:root:${threadId}`)),
);

export const NO_ROOT_ATOM = Atom.make<RootEntry | undefined>(undefined).pipe(
  Atom.withLabel("fork-orchestration:no-root"),
);

export type OrchestrationRootState = "root" | "plain" | "unknown";

const rootStateAtomFamily = Atom.family((threadId: string) =>
  Atom.make((get): OrchestrationRootState => {
    const state = get(modesAtom);
    if (state === null) return "unknown";
    return state._tag === "Ready" && state.roots.has(threadId) ? "root" : "plain";
  }).pipe(Atom.withLabel(`fork-orchestration:root-state:${threadId}`)),
);

const PLAIN_ROOT_STATE_ATOM = Atom.make<OrchestrationRootState>("plain").pipe(
  Atom.withLabel("fork-orchestration:plain-root-state"),
);

/** Whether a thread is an orchestration root; "unknown" until the modes snapshot loads. */
export const useOrchestrationRootState = (
  threadRef:
    | { readonly environmentId: EnvironmentId; readonly threadId: string }
    | null
    | undefined,
): OrchestrationRootState => {
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  return useAtomValue(
    threadRef != null && threadRef.environmentId === primaryEnvironmentId
      ? rootStateAtomFamily(threadRef.threadId)
      : PLAIN_ROOT_STATE_ATOM,
  );
};

export interface MemberRole {
  readonly rootThreadId: ThreadId;
  readonly role: RoleView | null;
}

const NOT_FOUND_URL = "primary environment off" as const;

const UNSUPPORTED = { _tag: "Unsupported" } as const;
const NOT_FOUND = { _tag: "NotFound" } as const;

const memberFetchAtomFamily = Atom.family((stamp: string) => {
  const [threadId = ""] = stamp.split("|");
  return orchestrationRuntime
    .atom(
      Effect.try({
        try: () =>
          resolvePrimaryEnvironmentHttpUrl(`${API}/members/${encodeURIComponent(threadId)}`),
        catch: () => NOT_FOUND_URL,
      }).pipe(
        Effect.flatMap(fetchMemberAt),
        Effect.orElseSucceed(() => ({ _tag: "Unsupported" }) as const),
      ),
    )
    .pipe(Atom.withLabel(`fork-orchestration:member-fetch:${stamp}`));
});

export const NO_MEMBER_ATOM = Atom.make<MemberRole | undefined>(undefined).pipe(
  Atom.withLabel("fork-orchestration:no-member"),
);

// A snapshot answers first; a truncated one asks once per stamp, so a root switched on or a `members` event ends a cached answer.
export const memberRoleAtomFamily = Atom.family((key: string) => {
  const { threadId } = parseThreadKey(key);
  let previous: MemberRole | undefined;
  // Keeps the previous answer when root and role are unchanged, so a summary-only modes update does not re-render the chrome.
  const keep = (next: MemberRole): MemberRole => {
    if (
      previous !== undefined &&
      previous.rootThreadId === next.rootThreadId &&
      previous.role === next.role
    ) {
      return previous;
    }
    previous = next;
    return next;
  };
  return Atom.make((get): MemberRole | undefined => {
    const state = get(modesAtom);
    if (state?._tag !== "Ready" || state.roots.has(threadId)) return undefined;
    const hit = state.members.get(threadId);
    if (hit !== undefined) {
      return keep({
        rootThreadId: hit.rootThreadId,
        role: hit.roleSlug === null ? null : (state.roles.get(hit.roleSlug) ?? null),
      });
    }
    // A snapshot that lists every member makes a miss final.
    if (!state.truncated) return undefined;
    const stamp = `${threadId}|${state.epoch}|${state.memberEpochs.get(threadId) ?? 0}`;
    const fetched = Option.getOrUndefined(AsyncResult.value(get(memberFetchAtomFamily(stamp))));
    if (fetched?._tag !== "Ok") return undefined;
    return keep({ rootThreadId: fetched.data.rootThreadId, role: fetched.data.role });
  }).pipe(Atom.withLabel(`fork-orchestration:member:${key}`));
});

const viewerAtomFamily = <A>(
  label: string,
  sections: ReadonlyArray<OpsSection>,
  makeSelect: (viewer: ThreadId) => (state: OpsStoreState) => A,
) =>
  Atom.family((key: string) => {
    const { environmentId, threadId } = parseThreadKey(key);
    return storeAtom(
      environmentId,
      (store) => store.acquire(threadId, sections),
      makeSelect(threadId),
    ).pipe(Atom.withLabel(`fork-orchestration:${label}:${key}`));
  });

/** One section of the viewer's root; undefined until its snapshot lands. Each atom registers interest in its own section only. */
const sectionAtomFamily = <A>(
  label: string,
  sections: ReadonlyArray<OpsSection>,
  makePick: (viewer: ThreadId) => (root: RootOpsState) => A | undefined,
) =>
  viewerAtomFamily(label, sections, (viewer) => {
    const pick = makePick(viewer);
    return (state): A | undefined => {
      const root = rootOf(state, viewer);
      return root === undefined ? undefined : pick(root);
    };
  });

const plain =
  <A>(read: (root: RootOpsState) => A | undefined) =>
  () =>
    read;

export type RootAvailability =
  | { readonly _tag: "Loading" }
  | { readonly _tag: "Unsupported" }
  | { readonly _tag: "NotFound" }
  | { readonly _tag: "Ready"; readonly rootThreadId: ThreadId };

const LOADING: RootAvailability = { _tag: "Loading" };
const UNSUPPORTED_AVAILABILITY: RootAvailability = UNSUPPORTED;
const NOT_FOUND_AVAILABILITY: RootAvailability = NOT_FOUND;

/** Which root a thread belongs to and whether the stream can answer, without asking for any section. */
export const rootOpsAtom = viewerAtomFamily("root", [], (viewer) => {
  let ready: { readonly _tag: "Ready"; readonly rootThreadId: ThreadId } | undefined;
  return (state): RootAvailability => {
    const bound = state.bound.get(viewer);
    if (bound === null) return NOT_FOUND_AVAILABILITY;
    if (bound === undefined) {
      return state.connection === "unsupported" ? UNSUPPORTED_AVAILABILITY : LOADING;
    }
    if (ready?.rootThreadId !== bound) ready = { _tag: "Ready", rootThreadId: bound };
    return ready;
  };
});

export const opsModeAtom = sectionAtomFamily(
  "ops-mode",
  ["mode"],
  plain((root) => root.mode),
);
export const opsPromotionAtom = sectionAtomFamily(
  "ops-promotion",
  ["mode"],
  plain((root) => root.promotion),
);
export const opsSummaryAtom = sectionAtomFamily(
  "ops-summary",
  ["summary"],
  plain((root) => root.summary),
);
export const opsTreeAtom = sectionAtomFamily(
  "ops-tree",
  ["tree"],
  plain((root) => root.tree?.list),
);
export const opsRolesAtom = sectionAtomFamily(
  "ops-roles",
  ["roles"],
  plain((root) => root.roles),
);
export const burnAtom = sectionAtomFamily(
  "ops-burn",
  ["burn"],
  plain((root) => root.burn),
);
export const opsHoldsAtom = sectionAtomFamily(
  "ops-holds",
  ["holds"],
  plain((root) => root.holds?.view),
);
export const opsFlagsAtom = sectionAtomFamily(
  "ops-flags",
  ["flags"],
  plain((root) => root.flags),
);
export const opsAchatAtom = sectionAtomFamily(
  "ops-achat",
  ["achat"],
  plain((root) => root.achat),
);
export const opsUndeliveredAtom = sectionAtomFamily(
  "ops-undelivered",
  ["todos"],
  plain((root) => root.undelivered),
);

/** The root's todos with the viewer's own list first, then the root's, then the rest. */
export const opsTodosAtom = sectionAtomFamily("ops-todos", ["todos"], (viewer) => {
  let source: ReadonlyArray<TodoItem> | undefined;
  let ordered: ReadonlyArray<TodoItem> = [];
  return (root) => {
    const list = root.todos?.list;
    if (list === undefined) return undefined;
    if (list !== source) {
      source = list;
      ordered = orderTodosForViewer(list, viewer, root.rootThreadId);
    }
    return ordered;
  };
});

type Held<A> =
  | { readonly _tag: "Ok"; readonly data: A }
  | { readonly _tag: "Unsupported" }
  | { readonly _tag: "NotFound" };

// Plan and questions are read alone, so each answers Ok, Unsupported or NotFound, and null while loading.
const heldSectionAtomFamily = <A extends object>(
  label: string,
  section: OpsSection,
  read: (root: RootOpsState) => A | undefined,
) =>
  viewerAtomFamily(label, [section], (viewer) => {
    let data: A | undefined;
    let ok: Held<A> | undefined;
    return (state): Held<A> | null => {
      const bound = state.bound.get(viewer);
      if (bound === null) return NOT_FOUND;
      const root = bound === undefined ? undefined : state.roots.get(bound);
      const next = root === undefined ? undefined : read(root);
      if (next === undefined) return state.connection === "unsupported" ? UNSUPPORTED : null;
      if (next !== data || ok === undefined) {
        data = next;
        ok = { _tag: "Ok", data: next };
      }
      return ok;
    };
  });

export const planAtom = heldSectionAtomFamily<PlanView>(
  "ops-plan",
  "plan",
  (root) => root.plan?.view,
);
export const questionsAtom = heldSectionAtomFamily<ReadonlyArray<QuestionView>>(
  "ops-questions",
  "questions",
  (root) => root.questions,
);

const decodeKeys = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Array(Schema.String)));

export interface SideChatFronts {
  readonly threadId: string;
  readonly items: ReadonlyArray<FrontItem>;
}

/** Open fronts of the side chats named by `JSON.stringify(threadKeys)`; side chats with none are left out. */
export const sideChatFrontsAtomFamily = Atom.family((key: string) => {
  const threadKeys = decodeKeys(key);
  return Atom.make((get): ReadonlyArray<SideChatFronts> =>
    threadKeys.flatMap((sideChatKey) => {
      const data = Option.getOrUndefined(AsyncResult.value(get(frontsAtomFamily(sideChatKey))));
      return data === undefined || data.items.length === 0
        ? []
        : [{ threadId: parseThreadKey(sideChatKey).threadId, items: data.items }];
    }),
  ).pipe(Atom.withLabel(`fork-orchestration:side-chat-fronts:${key}`));
});

export interface SetModeInput {
  readonly threadId: string;
  readonly request: ModeRequest;
}

const setModeEffect = ({ threadId, request }: SetModeInput) =>
  Effect.try({
    try: () => threadUrl(threadId, "mode"),
    catch: () => NOT_FOUND_URL,
  }).pipe(
    Effect.flatMap((url) => putModeWithRetry(url, request)),
    Effect.orElseSucceed((): ModeMutation => ({
      _tag: "Failed",
      message: "The primary environment is off.",
    })),
  );

const saveModeOnceEffect = ({ threadId, request }: SetModeInput) =>
  Effect.try({
    try: () => threadUrl(threadId, "mode"),
    catch: () => NOT_FOUND_URL,
  }).pipe(
    Effect.flatMap((url) => putModeAt(url, request)),
    Effect.orElseSucceed((): ModeMutation => ({
      _tag: "Failed",
      message: "The primary environment is off.",
    })),
  );

/** Settings edits are checked against the revision the form loaded and never replayed on a stale one. */
export const saveModeOnceAtom = orchestrationRuntime.fn<SetModeInput>()(saveModeOnceEffect);

/** For handlers outside React, such as the thread context menu. */
export const setModeNow = (input: SetModeInput): Promise<ModeMutation> =>
  Effect.runPromise(setModeEffect(input).pipe(Effect.provide(PrimaryEnvironmentHttpLayer.layer)));

const urlOrOff = <U, A, R>(build: () => U, run: (urls: U) => Effect.Effect<Mutated<A>, never, R>) =>
  Effect.try({ try: build, catch: () => NOT_FOUND_URL }).pipe(
    Effect.flatMap(run),
    Effect.orElseSucceed((): Mutated<A> => ({
      _tag: "Failed",
      message: "The primary environment is off.",
    })),
  );

const roleUrl = (slug: string) =>
  resolvePrimaryEnvironmentHttpUrl(`${API}/roles/${encodeURIComponent(slug)}`);

export interface RoleCreateInput {
  readonly slug: string;
  readonly request: Omit<RoleSaveRequest, "expectedRevision">;
}

/** Revision 0 only: a 409 means the slug exists now, and it is never overwritten. */
export const roleCreateAtom = orchestrationRuntime.fn<RoleCreateInput>()(({ slug, request }) =>
  urlOrOff(
    () => roleUrl(slug),
    (url) => putRoleAt(url, { ...request, expectedRevision: 0 }),
  ),
);

export interface RoleEditInput {
  readonly threadId: string;
  readonly role: RoleConfigView;
  readonly scope: ChainScope;
  readonly edit: RoleEdit;
}

/** The edit is sent on the shown role; when stale it is re-applied once to freshly read roles. */
export const roleEditAtom = orchestrationRuntime.fn<RoleEditInput>()(({
  threadId,
  role,
  scope,
  edit,
}) => {
  const first = applyRoleEdit(role, scope, edit);
  if (first === null)
    return Effect.succeed<Mutated<never>>({ _tag: "Stale", currentRevision: undefined });
  return urlOrOff(
    () => ({
      write:
        scope === "global"
          ? roleUrl(role.slug)
          : threadUrl(threadId, `roles/${encodeURIComponent(role.slug)}`),
      ops: threadUrl(threadId, "ops"),
    }),
    (urls) =>
      saveRebased({
        opsUrl: urls.ops,
        first,
        send: (write) =>
          write.scope === "global"
            ? putRoleAt(urls.write, { ...write.request, expectedRevision: write.revision })
            : putRootOverrideAt(urls.write, { ...write.request, expectedRevision: write.revision }),
        rebase: (fresh) => {
          const found = fresh.roles.find((candidate) => candidate.slug === role.slug);
          return found === undefined ? null : applyRoleEdit(found, scope, edit, true);
        },
      }),
  );
});

/** `_all` is the wire name of the every-role row. */
export const ALL_ROLES_SLUG = "_all";

const guidelinesPath = (slug: string) => `roles/${encodeURIComponent(slug)}/guidelines`;

export interface GuidelinesPreviewKey {
  readonly threadId: string;
  readonly slug: string;
  /** Anything that should read the preview again: summaries, revisions, a local save. */
  readonly stamp: string;
}

/** On demand: only a mounted Guidelines panel subscribes, so a closed card costs no fetch. */
export const roleGuidelinesPreviewAtomFamily = Atom.family((key: string) => {
  const { threadId, slug }: GuidelinesPreviewKey = JSON.parse(key);
  return orchestrationRuntime
    .atom(
      Effect.try({
        try: () =>
          `${resolvePrimaryEnvironmentHttpUrl(`${API}/${guidelinesPath(slug)}`)}?threadId=${encodeURIComponent(threadId)}`,
        catch: () => NOT_FOUND_URL,
      }).pipe(
        Effect.flatMap(fetchRoleGuidelinesPreviewAt),
        Effect.orElseSucceed(() => ({ _tag: "Unsupported" }) as const),
      ),
    )
    .pipe(Atom.withLabel(`fork-orchestration:guidelines-preview:${key}`));
});

/** On demand: only an expanded question row subscribes, so a collapsed list costs no text fetch. */
export const questionDetailAtomFamily = Atom.family((key: string) => {
  const { threadId, questionId }: { threadId: string; questionId: string } = JSON.parse(key);
  return orchestrationRuntime
    .atom(
      Effect.try({
        try: () => threadUrl(threadId, `questions/${encodeURIComponent(questionId)}`),
        catch: () => NOT_FOUND_URL,
      }).pipe(
        Effect.flatMap(fetchQuestionDetailAt),
        Effect.orElseSucceed(() => ({ _tag: "Unsupported" }) as const),
      ),
    )
    .pipe(Atom.withLabel(`fork-orchestration:question-detail:${key}`));
});

export const questionDetailKey = (threadId: string, questionId: string) =>
  JSON.stringify({ threadId, questionId });

export const guidelinesPreviewKey = (key: GuidelinesPreviewKey) => JSON.stringify(key);

export interface RoleGuidelinesSaveInput {
  readonly threadId: string;
  readonly slug: string;
  readonly scope: ChainScope;
  readonly request: RoleGuidelinesSaveRequest;
}

const saveRoleGuidelinesEffect = ({ threadId, slug, scope, request }: RoleGuidelinesSaveInput) =>
  scope === "global"
    ? urlOrOff(
        () => resolvePrimaryEnvironmentHttpUrl(`${API}/${guidelinesPath(slug)}`),
        (url) => putGlobalRoleGuidelinesAt(url, request),
      )
    : urlOrOff(
        () => threadUrl(threadId, guidelinesPath(slug)),
        (url) => putRootRoleGuidelinesAt(url, request),
      );

/** One run per call, so overlapping saves each settle with their own result; a stale revision is never replayed. */
export const saveRoleGuidelinesNow = (
  input: RoleGuidelinesSaveInput,
): Promise<Mutated<RoleGuidelinesSaveResponse>> =>
  Effect.runPromise(
    saveRoleGuidelinesEffect(input).pipe(
      Effect.provide(PrimaryEnvironmentHttpLayer.layer),
      Effect.catchCause(() =>
        Effect.succeed<Mutated<RoleGuidelinesSaveResponse>>({
          _tag: "Failed",
          message: "Could not reach the server.",
        }),
      ),
    ),
  );

export const roleDeleteAtom = orchestrationRuntime.fn<string>()((slug) =>
  urlOrOff(() => roleUrl(slug), deleteRoleAt),
);

export const roleOrderAtom = orchestrationRuntime.fn<ReadonlyArray<string>>()((slugs) =>
  urlOrOff(
    () => resolvePrimaryEnvironmentHttpUrl(`${API}/roles/order`),
    (url) => putRoleOrderAt(url, slugs),
  ),
);

export const cooldownSetAtom = orchestrationRuntime.fn<CooldownRequest>()((request) =>
  urlOrOff(
    () => resolvePrimaryEnvironmentHttpUrl(`${API}/cooldowns`),
    (url) => putCooldownAt(url, request),
  ),
);

export interface TodoActionInput {
  readonly threadId: string;
  readonly todoId: string;
  readonly request: TodoActionRequest;
}

/** One revision-checked owner action; a stale one is never replayed. */
export const todoActionAtom = orchestrationRuntime.fn<TodoActionInput>()(
  ({ threadId, todoId, request }) =>
    urlOrOff(
      () => threadUrl(threadId, `todos/${encodeURIComponent(todoId)}/actions`),
      (url) => postTodoActionAt(url, request),
    ),
);

export interface FlagDismissInput {
  readonly threadId: string;
  readonly kind: FlagKind;
  readonly episode: string;
}

export const flagDismissAtom = orchestrationRuntime.fn<FlagDismissInput>()(
  ({ threadId, kind, episode }) =>
    urlOrOff(
      () => threadUrl(threadId, `flags/${kind}/${encodeURIComponent(episode)}/dismiss`),
      postFlagDismissAt,
    ),
);

export interface AgentCancelInput {
  readonly threadId: string;
  readonly taskId: string;
}

/** One run per call, so Stops on different agents never interrupt each other; a 409 (Stale) means it already finished. */
export const cancelAgentNow = ({ threadId, taskId }: AgentCancelInput) =>
  Effect.runPromise(
    urlOrOff(
      () => threadUrl(threadId, `agents/${encodeURIComponent(taskId)}/cancel`),
      postAgentCancelAt,
    ).pipe(
      Effect.provide(PrimaryEnvironmentHttpLayer.layer),
      Effect.catchCause(() =>
        Effect.succeed({ _tag: "Failed", message: "Could not reach the server." } as const),
      ),
    ),
  );

export interface StopAllInput {
  readonly rootThreadId: string;
  readonly clientRequestId: string;
}

export const stopAllNow = ({ rootThreadId, clientRequestId }: StopAllInput) =>
  Effect.runPromise(
    urlOrOff(
      () => threadUrl(rootThreadId, "stop-all"),
      (url) => postStopAllAt(url, { clientRequestId }),
    ).pipe(
      Effect.provide(PrimaryEnvironmentHttpLayer.layer),
      Effect.catchCause(() =>
        Effect.succeed({ _tag: "Failed", message: "Could not reach the server." } as const),
      ),
    ),
  );

export interface MemberResumeInput {
  readonly rootThreadId: string;
  readonly threadId: string;
  readonly clientRequestId: string;
}

/** Strict T3 Resume on one thread of the tree; a 409 (Stale) carries the server's reason. */
export const resumeMemberNow = ({ rootThreadId, threadId, clientRequestId }: MemberResumeInput) =>
  Effect.runPromise(
    urlOrOff(
      () => threadUrl(rootThreadId, `members/${encodeURIComponent(threadId)}/resume`),
      (url) => postMemberResumeAt(url, { clientRequestId }),
    ).pipe(
      Effect.provide(PrimaryEnvironmentHttpLayer.layer),
      Effect.catchCause(() =>
        Effect.succeed({ _tag: "Failed", message: "Could not reach the server." } as const),
      ),
    ),
  );

export interface CooldownClearInput {
  readonly providerInstanceId: string;
  readonly model: string;
}

export const cooldownClearAtom = orchestrationRuntime.fn<CooldownClearInput>()(
  ({ providerInstanceId, model }) =>
    urlOrOff(
      () =>
        resolvePrimaryEnvironmentHttpUrl(
          `${API}/cooldowns/${encodeURIComponent(providerInstanceId)}/${encodeURIComponent(model)}`,
        ),
      deleteCooldownAt,
    ),
);

const planUrlOrOff = <U, A, R>(
  build: () => U,
  run: (urls: U) => Effect.Effect<PlanMutation<A>, never, R>,
) =>
  Effect.try({ try: build, catch: () => NOT_FOUND_URL }).pipe(
    Effect.flatMap(run),
    Effect.orElseSucceed((): PlanMutation<A> => ({
      _tag: "Failed",
      message: "The primary environment is off.",
    })),
  );

export interface ResolvePlanDecisionInput {
  readonly threadId: string;
  readonly planId: string;
  readonly decisionId: string;
  readonly request: ResolveDecisionRequest;
}

// One run per call so concurrent decision resolves across plans or revisions never interrupt each other.
export const resolvePlanDecisionNow = ({
  threadId,
  planId,
  decisionId,
  request,
}: ResolvePlanDecisionInput) =>
  Effect.runPromise(
    planUrlOrOff(
      () =>
        threadUrl(
          threadId,
          `plans/${encodeURIComponent(planId)}/decisions/${encodeURIComponent(decisionId)}/resolve`,
        ),
      (url) => resolvePlanDecisionAt(url, request),
    ).pipe(
      Effect.provide(PrimaryEnvironmentHttpLayer.layer),
      Effect.catchCause(() =>
        Effect.succeed({ _tag: "Failed", message: "Could not reach the server." } as const),
      ),
    ),
  );

export interface ResolvePlanDecisionsBatchInput {
  readonly threadId: string;
  readonly planId: string;
  readonly request: ResolveDecisionsBatchRequest;
}

// One run per call so concurrent batch submits across plans never interrupt each other.
export const resolvePlanDecisionsBatchNow = ({
  threadId,
  planId,
  request,
}: ResolvePlanDecisionsBatchInput) =>
  Effect.runPromise(
    planUrlOrOff(
      () => threadUrl(threadId, `plans/${encodeURIComponent(planId)}/decisions/resolve-batch`),
      (url) => resolvePlanDecisionsBatchAt(url, request),
    ).pipe(
      Effect.provide(PrimaryEnvironmentHttpLayer.layer),
      Effect.catchCause(() =>
        Effect.succeed({ _tag: "Failed", message: "Could not reach the server." } as const),
      ),
    ),
  );

export interface ReopenPlanDecisionInput {
  readonly threadId: string;
  readonly planId: string;
  readonly decisionId: string;
  readonly request: ReopenDecisionRequest;
}

export const reopenPlanDecisionAtom = orchestrationRuntime.fn<ReopenPlanDecisionInput>()(
  ({ threadId, planId, decisionId, request }) =>
    planUrlOrOff(
      () =>
        threadUrl(
          threadId,
          `plans/${encodeURIComponent(planId)}/decisions/${encodeURIComponent(decisionId)}/reopen`,
        ),
      (url) => reopenPlanDecisionAt(url, request),
    ),
);

export interface ArchivePlanInput {
  readonly threadId: string;
  readonly planId: string;
  readonly request: ArchivePlanRequest;
}

export const archivePlanAtom = orchestrationRuntime.fn<ArchivePlanInput>()(
  ({ threadId, planId, request }) =>
    planUrlOrOff(
      () => threadUrl(threadId, `plans/${encodeURIComponent(planId)}/archive`),
      (url) => archivePlanAt(url, request),
    ),
);

export interface SetPlanReviewInput {
  readonly threadId: string;
  readonly planId: string;
  readonly request: SetPlanReviewRequest;
}

export const setPlanReviewAtom = orchestrationRuntime.fn<SetPlanReviewInput>()(
  ({ threadId, planId, request }) =>
    planUrlOrOff(
      () => threadUrl(threadId, `plans/${encodeURIComponent(planId)}/review`),
      (url) => setPlanReviewAt(url, request),
    ),
);
