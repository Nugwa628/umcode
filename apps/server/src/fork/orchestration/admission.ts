import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettingsService from "../../serverSettings.ts";
import { forkParked } from "../../serverActivation.ts";
import { onJobChange } from "../workflows/changes.ts";
import { jsonText, splitAttemptKey } from "../workflows/names.ts";
import { WorkflowsJobStore } from "../workflows/store.ts";
import {
  capacityFreed,
  expectScriptHooks,
  holdScriptHooks,
  installScriptHooks,
  openScriptHooksAfter,
  type ScriptAttempt,
  type ScriptHooks,
  type ScriptRoute,
} from "../workflows/scriptHooks.ts";
import { requestBubble } from "./bubbleUp.ts";
import * as Bus from "./bus.ts";
import { barrierOver } from "./barrier.ts";
import { setPlanMetadataListener } from "./membership.ts";
import { cachedMembership, registerAdmittedWorker, rootModeOf } from "./membershipCache.ts";
import { bootPlanRecover, handlePlanMetadataUpdate } from "./plan.ts";
import { putCooldown } from "./roles/cooldowns.ts";
import {
  OrchStore,
  OrchStoreError,
  type ReservationKind,
  type ReservationRow,
  type ResourceHolder,
  type RoleRow,
} from "./store.ts";
import { linkOf } from "./context.ts";
import { exclusiveHoldText } from "./planWire.ts";
import { partLaunchRefusal, visibleTo } from "./roles/parts.ts";
import { isPreExecutionFailure, limitReasonOf, cooldownFromFailure } from "./roles/cooldowns.ts";
import { providerSnapshot } from "./roles/cache.ts";
import {
  inheritedExclusionText,
  launchProviders,
  noTargetText,
  resolveRoleTarget,
} from "./roles/resolve.ts";
import { effectiveChain, loadRoles, roleRow, rolesSnapshot } from "./roles/store.ts";
import { resolveWorkerTerminalState, terminalSourcesFromContext } from "./workerTerminal.ts";
import { CommandId, ThreadId } from "@t3tools/contracts";

const LEASE_MS = 2 * 60 * 60 * 1000;
const ABANDON_AFTER_MS = 2 * 60 * 1000;
const PRUNE_AFTER_MS = 7 * 24 * 60 * 60 * 1000;
const SWEEP_EVERY = Duration.minutes(1);

export const delegateRequestKey = (
  namespace: string,
  clientRequestId: string,
  remote: boolean,
): string =>
  `command:mcp:${encodeURIComponent(namespace)}:${remote ? "remote-delegate" : "delegate-task"}:${encodeURIComponent(clientRequestId)}`;

export const scriptRequestKey = (scriptRunId: string, attemptKey: string): string =>
  `${scriptRunId}/${attemptKey}`;

export { barrierOver, lowerBarrier, raiseBarrier, resetBarriers } from "./barrier.ts";

export type Slot =
  | { readonly _tag: "Reserved"; readonly row: ReservationRow; readonly replay: boolean }
  | { readonly _tag: "Terminal"; readonly row: ReservationRow }
  | { readonly _tag: "Full"; readonly active: number; readonly limit: number }
  | { readonly _tag: "RoleFull"; readonly cap: RoleCapView }
  | { readonly _tag: "ResourceHeld"; readonly resource: string; readonly holder: ResourceHolder };

export interface RoleCapView {
  readonly name: string;
  readonly pool: boolean;
  readonly limit: number;
}

export interface SlotRequest {
  readonly rootThreadId: string;
  readonly parentThreadId: string;
  readonly kind: ReservationKind;
  readonly requestKey: string;
  readonly requestNamespace?: string | undefined;
  readonly clientRequestId?: string | undefined;
  readonly environmentId?: string | undefined;
  readonly roleSlug?: string | null | undefined;
  readonly roleSource?: string | null | undefined;
  readonly routeJson?: string | null | undefined;
  readonly reviewSubject?: string | null | undefined;
  readonly exclusiveResource?: string | null | undefined;
  readonly childThreadId?: string | undefined;
}

export const newId = Effect.sync(() => SecureRandom.uuidV4Unsafe());

const publishSummary = (rootThreadId: string) => {
  Bus.publish({ type: "summary", rootThreadId });
  Bus.publish({ type: "ops", rootThreadId, sections: ["summary"] });
};

/** The cap a role launches under: its pool (every role sharing the name) or the role alone. */
const roleCapOf = (slug: string | null) => {
  const row = roleRow(slug);
  if (row === undefined) return undefined;
  if (row.poolName !== null) {
    const pooled = rolesSnapshot().filter((role) => role.poolName === row.poolName);
    const limits = pooled.flatMap((role) =>
      role.maxConcurrent === null ? [] : [role.maxConcurrent],
    );
    if (limits.length === 0) return undefined;
    return {
      slugs: pooled.map((role) => role.slug),
      view: { name: row.poolName, pool: true, limit: Math.min(...limits) },
    };
  }
  if (row.maxConcurrent === null) return undefined;
  return { slugs: [row.slug], view: { name: row.slug, pool: false, limit: row.maxConcurrent } };
};

export const roleFullText = (cap: RoleCapView): string =>
  cap.pool
    ? `Pool ${cap.name} already runs ${cap.limit} agents (its limit); wait for one to finish or cancel one.`
    : `Role ${cap.name} already runs ${cap.limit} agents (its limit); wait for one to finish or cancel one.`;

export const resourceHeldText = (
  resource: string,
  holder: ResourceHolder,
  formatLink: (threadId: string) => string = linkOf,
): string => {
  const held = `${exclusiveHoldText({ kind: "resource", key: resource })} is held by`;
  const by =
    holder.kind === "node"
      ? `running plan node "${holder.nodeId}"${holder.threadId === null ? "" : ` (${formatLink(holder.threadId)})`}`
      : holder.threadId === null
        ? "another delegation that is still starting"
        : `delegation ${formatLink(holder.threadId)}`;
  return `The ${held} ${by}; wait until it finishes, then delegate again.`;
};

/** Takes the root lock only for the count and one insert; the launch runs after it is released. */
export const reserveSlot = Effect.fn("OrchAdmission.reserve")(function* (input: SlotRequest) {
  const store = yield* OrchStore;
  const limit = rootModeOf(input.rootThreadId)?.maxActive ?? 24;
  const leaseUntil =
    input.kind === "remote_delegate"
      ? DateTime.formatIso(DateTime.add(yield* DateTime.now, { milliseconds: LEASE_MS }))
      : undefined;
  const id = yield* newId;
  const slot = yield* store.withRootLock(
    input.rootThreadId,
    Effect.gen(function* () {
      const cap = roleCapOf(input.roleSlug ?? null);
      const owned = roleRow(input.roleSlug ?? null)?.ownedBy != null;
      const reserved = yield* store.reserve(
        { ...input, id, leaseUntil },
        owned ? null : limit,
        cap === undefined ? null : { slugs: cap.slugs, limit: cap.view.limit },
      );
      if (reserved === "role_full") return { _tag: "RoleFull", cap: cap!.view } as Slot;
      if (reserved === "full") {
        return {
          _tag: "Full",
          active: yield* store.activeCount(input.rootThreadId, { treeCapped: true }),
          limit,
        } as Slot;
      }
      if ("resourceHeld" in reserved) {
        return {
          _tag: "ResourceHeld",
          resource: input.exclusiveResource!,
          holder: reserved.resourceHeld,
        } as Slot;
      }
      if (reserved.row.state === "released") return { _tag: "Terminal", row: reserved.row } as Slot;
      return { _tag: "Reserved", row: reserved.row, replay: !reserved.created } as Slot;
    }),
  );
  if (slot._tag === "Reserved" && !slot.replay) publishSummary(input.rootThreadId);
  return slot;
});

export const bindSlot = Effect.fn("OrchAdmission.bind")(function* (
  row: ReservationRow,
  fields: { readonly taskId?: string | null; readonly childThreadId?: string | null },
) {
  const store = yield* OrchStore;
  yield* store.bindReservation(row.id, fields);
  publishSummary(row.rootThreadId);
});

export const releaseSlot = Effect.fn("OrchAdmission.release")(function* (
  row: ReservationRow,
  reason: Parameters<OrchStore["Service"]["releaseReservation"]>[1],
) {
  const store = yield* OrchStore;
  if (yield* store.releaseReservation(row.id, reason)) publishSummary(row.rootThreadId);
});

/** Records a routed attempt's start refusal and frees its slot in one write. */
export const refuseRouteSlot = Effect.fn("OrchAdmission.refuseRoute")(function* (
  row: ReservationRow,
  originCommandId: string,
  attempt: number,
  failedJson: string,
) {
  const store = yield* OrchStore;
  if (yield* store.refuseRoute(originCommandId, attempt, failedJson)) {
    publishSummary(row.rootThreadId);
  }
});

/** Frees a slot a refused attempt still holds, so the next attempt never waits on it. */
export const releaseRefusedSlot = Effect.fn("OrchAdmission.releaseRefused")(function* (
  originCommandId: string,
) {
  const store = yield* OrchStore;
  const root = yield* store.releaseRefusedReservation(originCommandId);
  if (root !== null) publishSummary(root);
});

const dispatching = new Map<string, { readonly root: string; n: number }>();
let dispatchWaiters: Array<() => void> = [];

/** Waits until no delegation under this root is mid-dispatch. */
export const awaitDispatchesDrained = (rootThreadId: string): Effect.Effect<void> => {
  const drained: Effect.Effect<void> = Effect.suspend(() =>
    [...dispatching.values()].some((entry) => entry.root === rootThreadId)
      ? Effect.callback<void>((resume) => {
          const wake = () => resume(Effect.void);
          dispatchWaiters.push(wake);
          return Effect.sync(
            () => void (dispatchWaiters = dispatchWaiters.filter((waiter) => waiter !== wake)),
          );
        }).pipe(Effect.andThen(drained))
      : Effect.void,
  );
  return drained;
};

export const isDispatching = (reservationId: string): boolean => dispatching.has(reservationId);

/** Marks a live reservation as dispatching under its root lock, the lock a sweep abandons under; none when it was released first. */
export const whileDispatching = Effect.fn("OrchAdmission.whileDispatching")(function* <A, E, R>(
  row: ReservationRow,
  effect: Effect.Effect<A, E, R>,
) {
  const store = yield* OrchStore;
  return yield* Effect.acquireUseRelease(
    store.withRootLock(
      row.rootThreadId,
      store.getReservation(row.id).pipe(
        Effect.map((current) => current !== null && current.state !== "released"),
        Effect.tap((live) =>
          Effect.sync(() => {
            if (!live) return;
            const entry = dispatching.get(row.id);
            if (entry === undefined) dispatching.set(row.id, { root: row.rootThreadId, n: 1 });
            else entry.n++;
          }),
        ),
      ),
    ),
    (live) => (live ? Effect.asSome(effect) : Effect.succeed(Option.none<A>())),
    (live) =>
      Effect.sync(() => {
        if (!live) return;
        const entry = dispatching.get(row.id);
        if (entry !== undefined && --entry.n > 0) return;
        dispatching.delete(row.id);
        const waiting = dispatchWaiters;
        dispatchWaiters = [];
        for (const resume of waiting) resume();
      }),
  );
});

const ageMs = (iso: string, now: number) => now - Date.parse(iso);

/** Stamps the worker thread of a finished script attempt as ended, so it stops counting against the tree. */
const endWorkerOf = Effect.fn("OrchAdmission.endWorker")(function* (childRunId: string | null) {
  if (childRunId === null) return;
  const store = yield* OrchStore;
  const member = yield* store.memberByChildRun(childRunId);
  if (member === null) return;
  const at = DateTime.formatIso(yield* DateTime.now);
  const ended = yield* store.transaction(
    Effect.gen(function* () {
      const flipped = member.endedAt === null ? yield* store.markEnded(member.threadId, at) : false;
      yield* store.questions.cancelAsked([member.threadId], "asker settled", "non_blocking");
      return flipped;
    }),
  );
  if (ended) {
    publishSummary(member.rootThreadId);
    Bus.publish({ type: "ops", rootThreadId: member.rootThreadId, sections: ["tree"] });
    if (
      yield* store.plans.hasActivePlan(member.rootThreadId).pipe(Effect.orElseSucceed(() => false))
    ) {
      Bus.publish({ type: "ops", rootThreadId: member.rootThreadId, sections: ["plan"] });
    }
    requestBubble(member.parentThreadId);
  }
});

const releaseScriptRow = Effect.fn("OrchAdmission.releaseScriptRow")(function* (
  row: ReservationRow,
  childRunId: string | null,
  reason: Parameters<OrchStore["Service"]["releaseReservation"]>[1],
) {
  const store = yield* OrchStore;
  if (yield* store.releaseReservation(row.id, reason)) publishSummary(row.rootThreadId);
  yield* endWorkerOf(childRunId ?? row.childRunId);
});

/** The §3.10 crash table: unjournaled → `interrupted`, held → `held`, admitted without a child → kept for `repair`, child found → bound; a failed probe leaves it. */
const reconcileScriptAttempt = Effect.fn("OrchAdmission.reconcileScript")(function* (
  row: ReservationRow,
) {
  const store = yield* OrchStore;
  const sources = yield* terminalSourcesFromContext;
  const separator = row.requestKey.indexOf("/");
  if (sources.jobs === undefined || separator < 0) return;
  const state = yield* resolveWorkerTerminalState(sources, {
    scriptRunId: row.requestKey.slice(0, separator),
    ...splitAttemptKey(row.requestKey.slice(separator + 1)),
  });
  if (state.probe === "failed") {
    return yield* new ProbeFailed({
      message: `Could not probe child run ${state.childRunId}: ${state.failure ?? "unknown error"}`,
    });
  }
  if (state.probe === "terminal" || (state.probe === "missing" && state.childRunId !== null)) {
    return yield* releaseScriptRow(row, state.childRunId, "terminal");
  }
  if (state.childRunId !== null) {
    yield* store.bindReservation(row.id, { childRunId: state.childRunId });
    return;
  }
  if (state.attempt?.status === "admitted") return;
  yield* releaseSlot(row, state.attempt?.status === "held" ? "held" : "interrupted");
});

class ProbeFailed extends Schema.TaggedError<ProbeFailed>()("OrchProbeFailed", {
  message: Schema.String,
}) {}

const reconcileOne = Effect.fn("OrchAdmission.reconcileOne")(function* (row: ReservationRow) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const now = (yield* DateTime.now).epochMilliseconds;
  if (row.kind === "script_attempt") return yield* reconcileScriptAttempt(row);
  if (row.state !== "reserved" || dispatching.has(row.id)) return;
  // Dispatch leaves `dispatching` only after its receipt is committed, so the receipt is read under the same lock.
  const abandoned = yield* store.withRootLock(
    row.rootThreadId,
    Effect.gen(function* () {
      if (dispatching.has(row.id)) return false;
      if (yield* threads.hasReceipt(CommandId.make(row.requestKey))) {
        yield* store.bindReservation(row.id, {});
        return false;
      }
      if (row.kind !== "local_delegate" || ageMs(row.createdAt, now) <= ABANDON_AFTER_MS) {
        return false;
      }
      return yield* store.abandonReservation(row.id, row.createdAt);
    }),
  );
  if (abandoned) publishSummary(row.rootThreadId);
});

/** The boot reconciler: each kind's probe decides whether a stranded reservation is a child or a hole; an unanswered probe fails the pass so it is retried. */
export const reconcile = Effect.fn("OrchAdmission.reconcile")(function* () {
  const store = yield* OrchStore;
  const unprobed: Array<string> = [];
  for (const row of yield* store.liveReservations()) {
    yield* reconcileOne(row).pipe(
      Effect.catch((error) =>
        error._tag === "OrchProbeFailed"
          ? Effect.sync(() => void unprobed.push(`${row.requestKey} (${error.message})`))
          : Effect.logWarning("Could not reconcile an orchestration reservation.", {
              requestKey: row.requestKey,
              message: String(error),
            }),
      ),
    );
  }
  if (unprobed.length > 0) {
    return yield* new OrchStoreError({
      message: `Left ${unprobed.length} script reservation(s) unreconciled: ${unprobed.join("; ")}`,
    });
  }
});

/** A local reservation younger than two minutes at boot is judged on a later pass, not never. */
const abandonStaleLocal = Effect.fn("OrchAdmission.abandonStale")(function* () {
  const store = yield* OrchStore;
  for (const row of yield* store.liveReservations()) {
    if (row.kind !== "local_delegate" || row.state !== "reserved") continue;
    yield* reconcileOne(row).pipe(
      Effect.catch((error) =>
        Effect.logWarning("Could not judge a local orchestration reservation.", {
          requestKey: row.requestKey,
          message: String(error),
        }),
      ),
    );
  }
});

export const sweep = Effect.fn("OrchAdmission.sweep")(function* () {
  const store = yield* OrchStore;
  const at = yield* DateTime.now;
  for (const root of yield* store.expireLeases(DateTime.formatIso(at))) publishSummary(root);
  yield* abandonStaleLocal();
  yield* store.pruneReleased(
    DateTime.formatIso(DateTime.subtract(at, { milliseconds: PRUNE_AFTER_MS })),
  );
  yield* store.pruneOrphanRoutes();
});

const rootOfCaller = (callerThreadId: string) => {
  const membership = cachedMembership(callerThreadId);
  return membership === undefined ? undefined : membership.rootThreadId;
};

const CANCELLING_REASON = "this subtree is being cancelled; the agent was not started.";
const UNRESERVED_REASON =
  "its slot in the orchestration tree was released; the agent was not started.";

/** Dispatch is allowed only while no cancel is over the caller and the attempt's own reservation is still live. */
export const checkFence = Effect.fn("OrchAdmission.checkFence")(function* (
  attempt: ScriptAttempt,
  reservationId: string | null,
) {
  const store = yield* OrchStore;
  if (barrierOver(attempt.callerThreadId) !== undefined) {
    const row =
      reservationId === null
        ? yield* store.reservationByKey(
            "script_attempt",
            scriptRequestKey(attempt.scriptRunId, attempt.attemptKey),
          )
        : yield* store.getReservation(reservationId);
    if (row !== null && (yield* store.releaseReservation(row.id, "cancelling"))) {
      publishSummary(row.rootThreadId);
    }
    return { ok: false, reason: CANCELLING_REASON, cancelling: true } as const;
  }
  if (reservationId === null) return { ok: true } as const;
  const row = yield* store.getReservation(reservationId);
  if (row?.state === "released" && row.releaseReason === "cancelling") {
    return { ok: false, reason: CANCELLING_REASON, cancelling: true } as const;
  }
  if (row === null || row.state !== "reserved") {
    return { ok: false, reason: UNRESERVED_REASON } as const;
  }
  return { ok: true } as const;
});

const scriptPartRefusal = (
  callerThreadId: string,
  target: RoleRow,
  roles: ReadonlyArray<RoleRow>,
  maxDepth: number,
): string | null =>
  partLaunchRefusal({
    callerRoleSlug: cachedMembership(callerThreadId)?.roleSlug ?? null,
    target,
    roles,
    childDepth: maxDepth,
    maxDepth,
  });

const makeScriptHooks = Effect.gen(function* () {
  const store = yield* OrchStore;
  const jobs = Option.getOrUndefined(yield* Effect.serviceOption(WorkflowsJobStore));
  const admit = Effect.fn("OrchAdmission.admit")(
    function* (attempt: Parameters<ScriptHooks["admit"]>[0]) {
      const root = rootOfCaller(attempt.callerThreadId);
      if (root === undefined) return { ok: true } as const;
      if (barrierOver(attempt.callerThreadId) !== undefined) {
        return { ok: false, reason: CANCELLING_REASON } as const;
      }
      if (attempt.roleSlug != null) {
        const roles = yield* loadRoles();
        const target = roles.find((candidate) => candidate.slug === attempt.roleSlug);
        if (target !== undefined) {
          const mode = rootModeOf(root) ?? (yield* store.getMode(root));
          const refusal = scriptPartRefusal(
            attempt.callerThreadId,
            target,
            roles,
            mode?.maxDepth ?? 1,
          );
          if (refusal !== null) return { ok: false, reason: refusal } as const;
        }
      }
      const slot = yield* reserveSlot({
        rootThreadId: root,
        parentThreadId: attempt.callerThreadId,
        kind: "script_attempt",
        requestKey: scriptRequestKey(attempt.scriptRunId, attempt.attemptKey),
        roleSlug: attempt.roleSlug ?? null,
        roleSource: attempt.roleSlug == null ? null : "script_opt",
        routeJson: attempt.roleSlug == null ? null : (attempt.routeJson ?? null),
      });
      if (slot._tag === "Full") {
        return {
          ok: false,
          hold: "capacity",
          reason: `This orchestration tree already runs ${slot.active} agents (limit ${slot.limit}); the agent waits for a slot.`,
        } as const;
      }
      if (slot._tag === "RoleFull") {
        return { ok: false, hold: "capacity", reason: roleFullText(slot.cap) } as const;
      }
      if (slot._tag === "ResourceHeld") {
        return {
          ok: false,
          hold: "capacity",
          reason: resourceHeldText(slot.resource, slot.holder),
        } as const;
      }
      if (slot._tag === "Terminal") {
        return { ok: false, reason: "this attempt already ran." } as const;
      }
      if (barrierOver(attempt.callerThreadId) !== undefined) {
        if (yield* store.releaseReservation(slot.row.id, "cancelling")) publishSummary(root);
        return { ok: false, reason: CANCELLING_REASON } as const;
      }
      return { ok: true, reservationId: slot.row.id } as const;
    },
    Effect.catch((error) =>
      Effect.logWarning("Script admission failed open.", { message: String(error) }).pipe(
        Effect.as({ ok: true } as const),
      ),
    ),
    Effect.provideService(OrchStore, store),
  );
  const fence: ScriptHooks["fence"] = (attempt, reservationId) =>
    checkFence(attempt, reservationId ?? null).pipe(
      Effect.provideService(OrchStore, store),
      Effect.orElseSucceed(() => ({ ok: false, reason: CANCELLING_REASON }) as const),
    );
  const bind: ScriptHooks["bind"] = (attempt, childRunId) =>
    Effect.sync(() =>
      registerAdmittedWorker(childRunId, {
        callerThreadId: attempt.callerThreadId,
        scriptRunId: attempt.scriptRunId,
        ...splitAttemptKey(attempt.attemptKey),
      }),
    ).pipe(
      Effect.andThen(
        store
          .reservationByKey(
            "script_attempt",
            scriptRequestKey(attempt.scriptRunId, attempt.attemptKey),
          )
          .pipe(
            Effect.flatMap((row) =>
              row === null || row.state === "released"
                ? Effect.void
                : store.bindReservation(row.id, { childRunId }).pipe(Effect.asVoid),
            ),
            Effect.ignore,
          ),
      ),
    );
  const release: ScriptHooks["release"] = Effect.fn("OrchAdmission.releaseHook")(
    function* (
      attempt: Parameters<ScriptHooks["release"]>[0],
      reason: Parameters<ScriptHooks["release"]>[1],
    ) {
      const row = yield* store.reservationByKey(
        "script_attempt",
        scriptRequestKey(attempt.scriptRunId, attempt.attemptKey),
      );
      const recorded =
        jobs === undefined
          ? null
          : (yield* resolveWorkerTerminalState(
              { jobs, workflows: undefined },
              { scriptRunId: attempt.scriptRunId, ...splitAttemptKey(attempt.attemptKey) },
            )).childRunId;
      if (row === null) return yield* endWorkerOf(recorded);
      yield* releaseScriptRow(row, row.childRunId ?? recorded, reason);
    },
    Effect.provideService(OrchStore, store),
  );
  const threads = Option.getOrUndefined(
    yield* Effect.serviceOption(ThreadManagementService.ThreadManagementService),
  );
  const routing = yield* scriptRouting;
  const route: ScriptHooks["route"] =
    routing === undefined
      ? undefined
      : Effect.fn("OrchAdmission.route")(
          function* (request: Parameters<NonNullable<ScriptHooks["route"]>>[0]) {
            const roles = yield* loadRoles();
            const callerRoleSlug = cachedMembership(request.callerThreadId)?.roleSlug ?? null;
            const role = roles.find((candidate) => candidate.slug === request.roleSlug);
            if (role === undefined) {
              return {
                kind: "refused",
                message: `Unknown role ${request.roleSlug}; roles: ${roles
                  .filter(visibleTo(callerRoleSlug))
                  .map((candidate) => candidate.slug)
                  .join(", ")}.`,
              } satisfies ScriptRoute;
            }
            const root = rootOfCaller(request.callerThreadId) ?? null;
            const mode = root === null ? null : (rootModeOf(root) ?? (yield* store.getMode(root)));
            const partRefusal = scriptPartRefusal(
              request.callerThreadId,
              role,
              roles,
              mode?.maxDepth ?? 1,
            );
            if (partRefusal !== null) {
              return { kind: "refused", message: partRefusal } satisfies ScriptRoute;
            }
            const projects = yield* ProjectService.ProjectService;
            const project = yield* projects.getById(request.projectId as never).pipe(
              Effect.map(Option.getOrUndefined),
              Effect.orElseSucceed(() => undefined),
            );
            const chain = yield* effectiveChain(root, request.roleSlug);
            const cwd = project?.workspaceRoot ?? null;
            const resolved = yield* resolveRoleTarget(root, request.roleSlug, {
              projectId: request.projectId,
              cwd,
              callerRuntimeMode: request.runtimeMode as never,
              excludeModels: request.excludeModels,
              failed: request.failed,
              refresh: true,
            });
            if (resolved.target === null && resolved.via !== "unconfigured") {
              return { kind: "refused", message: noTargetText(resolved) } satisfies ScriptRoute;
            }
            const inherited = request.inherited ?? null;
            const excluded =
              resolved.target === null
                ? inheritedExclusionText(
                    request.roleSlug,
                    request.excludeModels,
                    inherited,
                    inherited === null
                      ? undefined
                      : (yield* launchProviders(cwd)).find(
                          (provider) => provider.instanceId === inherited.instanceId,
                        ),
                  )
                : undefined;
            if (excluded !== undefined)
              return { kind: "refused", message: excluded } satisfies ScriptRoute;
            const target = resolved.target;
            return {
              kind: "routed",
              routeJson: jsonText(resolved),
              chainLength: chain.length,
              target:
                target === null
                  ? null
                  : {
                      instanceId: target.providerInstanceId,
                      model: target.model,
                      ...(target.options === undefined
                        ? {}
                        : {
                            options: target.options.map((option) => ({
                              id: option.id,
                              value:
                                typeof option.value === "number"
                                  ? String(option.value)
                                  : option.value,
                            })),
                          }),
                    },
            } satisfies ScriptRoute;
          },
          (effect) => routing(effect),
          Effect.provideService(OrchStore, store),
          Effect.catch((error) =>
            Effect.succeed({ kind: "refused", message: error.message } satisfies ScriptRoute),
          ),
        );
  const classify: ScriptHooks["classify"] =
    threads === undefined
      ? undefined
      : Effect.fn("OrchAdmission.classify")(
          function* (workerThreadId: string) {
            const id = ThreadId.make(workerThreadId);
            const records = yield* threads.getThreadRecords(id, ["turnItems", "providerTurns"]);
            const last = records.turnItems?.findLast((item) => item.type === "error");
            if (last?.type !== "error") return { preExecution: false };
            const shell = yield* threads.getThreadShell(id).pipe(Effect.orElseSucceed(() => null));
            const instanceId = shell?.modelSelection.instanceId ?? null;
            const provider = instanceId === null ? undefined : providerSnapshot(instanceId);
            if (shell != null && limitReasonOf(last.failure) !== undefined) {
              const now = (yield* DateTime.now).epochMilliseconds;
              const row = cooldownFromFailure({
                failure: last.failure,
                providerInstanceId: shell.modelSelection.instanceId,
                model: shell.modelSelection.model,
                provider,
                sourceThreadId: workerThreadId,
                now,
              });
              if (row !== undefined) yield* putCooldown(row);
            }
            return {
              preExecution: isPreExecutionFailure(
                last.failure,
                records.providerTurns?.length ?? 0,
                provider?.driver ?? null,
              ),
              detail: last.failure.message.slice(0, 300),
            };
          },
          Effect.provideService(OrchStore, store),
          Effect.orElseSucceed(() => ({ preExecution: false })),
        );
  return {
    admit,
    fence,
    bind,
    release,
    ...(route === undefined ? {} : { route }),
    ...(classify === undefined ? {} : { classify }),
  } satisfies ScriptHooks;
});

/** Routing needs the provider, project and settings services; a layer built without them leaves scripts unrouted. */
const scriptRouting = Effect.gen(function* () {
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

const onJobChanged = (callerThreadId: string) => {
  const root = cachedMembership(callerThreadId)?.rootThreadId;
  if (root === undefined) return;
  publishSummary(root);
  Bus.publish({ type: "ops", rootThreadId: root, sections: ["tree", "holds"] });
};

expectScriptHooks("membership", "admission");

/** Installs script admission for the driver and runs the reconciler and the lease sweep. */
export const admissionLayer = Layer.effectDiscard(
  Effect.gen(function* () {
    const hooks = yield* makeScriptHooks;
    holdScriptHooks("admission");
    installScriptHooks(hooks);
    const fsOpt = yield* Effect.serviceOption(FileSystem.FileSystem);
    const projectsOpt = yield* Effect.serviceOption(ProjectService.ProjectService);
    setPlanMetadataListener((update) =>
      handlePlanMetadataUpdate(update).pipe(
        Option.isSome(fsOpt)
          ? Effect.provideService(FileSystem.FileSystem, fsOpt.value)
          : (effect) => effect,
        Option.isSome(projectsOpt)
          ? Effect.provideService(ProjectService.ProjectService, projectsOpt.value)
          : (effect) => effect,
        Effect.ignore,
      ),
    );
    const stopListening = onJobChange(onJobChanged);
    const wakes = yield* Bus.subscribeSummary;
    yield* Effect.forkScoped(Stream.runForEach(wakes, () => Effect.sync(capacityFreed)));
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        stopListening();
        installScriptHooks(undefined);
        setPlanMetadataListener(null);
      }),
    );
    yield* forkParked(
      openScriptHooksAfter(
        "admission",
        reconcile().pipe(
          Effect.andThen(
            bootPlanRecover().pipe(
              Effect.catch((error) =>
                Effect.logWarning("Plan claim recovery at boot failed.", {
                  message: String(error),
                }),
              ),
            ),
          ),
        ),
        (cause, failures) =>
          Effect.logWarning("The orchestration reconciler failed; retrying.", {
            cause: Cause.pretty(cause),
            failures,
          }),
      ).pipe(
        Effect.andThen(
          Effect.forever(
            Effect.sleep(SWEEP_EVERY).pipe(
              Effect.andThen(sweep()),
              Effect.catch((error) =>
                Effect.logWarning("The orchestration sweep failed.", { message: String(error) }),
              ),
            ),
          ),
        ),
      ),
    );
  }),
);
