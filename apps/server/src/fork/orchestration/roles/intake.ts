import { ThreadId, type OrchestrationV2ProviderFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import { linkOf } from "../context.ts";
import { cachedMembership } from "../membershipCache.ts";
import { OrchStore, type MemberRow } from "../store.ts";
import { RoleRoute } from "../wire.ts";
import { cooldownFromFailure, isPreExecutionFailure, limitReasonOf } from "./cooldowns.ts";
import { cachedRootRoles, providerSnapshot } from "./cache.ts";
import { canonicalModel, effortOptionValue } from "./modelMatch.ts";
import { publishRoles, roleRow } from "./store.ts";

const decodeRoute = Schema.decodeUnknownOption(Schema.fromJsonString(RoleRoute));

const NOT_ROUTED: ReadonlySet<string> = new Set(["explicit", "linked", "unconfigured"]);

export const routeOf = (routeJson: string | null): RoleRoute | undefined => {
  if (routeJson === null) return undefined;
  const decoded = decodeRoute(routeJson);
  return decoded._tag === "Some" ? decoded.value : undefined;
};

/** A member's turn error that is a limit cools its model down, inside the follower's transaction; standard threads never write. */
export const intakeTurnError = Effect.fn("OrchCooldowns.intake")(function* (
  threadId: string,
  failure: OrchestrationV2ProviderFailure,
  now: number,
  defer: (effect: Effect.Effect<void>) => void,
) {
  if (cachedMembership(threadId) === undefined || limitReasonOf(failure) === undefined) return;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const store = yield* OrchStore;
  const shell = yield* threads
    .getThreadShell(ThreadId.make(threadId))
    .pipe(Effect.orElseSucceed(() => null));
  if (shell === null || shell === undefined) return;
  const selection = shell.modelSelection;
  const row = cooldownFromFailure({
    failure,
    providerInstanceId: selection.instanceId,
    model: selection.model,
    provider: providerSnapshot(selection.instanceId),
    sourceThreadId: threadId,
    now,
  });
  if (row === undefined) return;
  yield* store.putCooldown(row);
  defer(Effect.sync(() => publishRoles()));
});

const nextTargetText = (rootThreadId: string, route: RoleRoute, failedModel: string) => {
  const roles = cachedRootRoles(rootThreadId);
  const role = roles?.roles.find((candidate) => candidate.slug === route.roleSlug);
  const skipped = roles?.routes[route.roleSlug]?.skipped ?? [];
  const next = role?.effectiveChain.find(
    ({ entry }) =>
      entry.disabled !== true &&
      !(
        entry.providerInstanceId === route.target?.providerInstanceId && entry.model === failedModel
      ) &&
      !skipped.some(
        (skip) =>
          skip.entry.providerInstanceId === entry.providerInstanceId &&
          skip.entry.model === entry.model,
      ),
  );
  if (next === undefined) return "none left";
  const effort = effortOptionValue(next.entry.options);
  return `${next.entry.providerInstanceId}/${next.entry.model} (${effort ?? "default effort"})`;
};

/** One note to the parent when a routed child stops on a limit; the parent decides whether to re-delegate. */
export const enqueueFailoverNote = Effect.fn("OrchCooldowns.failoverNote")(function* (
  member: MemberRow,
  taskId: string,
  nowIso: string,
) {
  const route = routeOf(member.routeJson);
  if (route === undefined || route.target === null || NOT_ROUTED.has(route.via)) return;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const store = yield* OrchStore;
  const records = yield* threads
    .getThreadRecords(ThreadId.make(member.threadId), ["turnItems", "providerTurns"])
    .pipe(Effect.orElseSucceed(() => undefined));
  const lastError = records?.turnItems?.findLast((item) => item.type === "error");
  const failure = lastError?.type === "error" ? lastError.failure : undefined;
  if (failure === undefined) return;
  const reason = limitReasonOf(failure);
  if (reason === undefined) return;
  const target = route.target;
  const provider = providerSnapshot(target.providerInstanceId);
  const cooledModel =
    provider === undefined ? target.model : canonicalModel(provider, target.model);
  const cooled = yield* store.listCooldowns(nowIso);
  const until =
    cooled.find(
      (row) =>
        row.providerInstanceId === target.providerInstanceId &&
        (row.model === cooledModel || row.model === "*"),
    )?.untilAt ?? "unknown";
  const label = roleRow(route.roleSlug)?.label ?? route.roleSlug;
  const driver = provider?.driver ?? null;
  const pre = isPreExecutionFailure(failure, records?.providerTurns?.length ?? 0, driver);
  const child = linkOf(member.threadId);
  const head = `[Umcode] ${child} (role ${label}, ${target.model})`;
  const cools = `${target.providerInstanceId}/${target.model} cools down until ${until}`;
  const next = nextTargetText(member.rootThreadId, route, target.model);
  const why = reason.replace("_", " ");
  const text = pre
    ? `${head} was refused with a ${why} before its task reached the provider; ${cools}. The role's next target is ${next}. Re-delegate with t3_orch_delegate role=${route.roleSlug} if the task still matters.`
    : `${head} stopped on a ${why} after it started, so it may have done part of the task; ${cools}. Check its thread before you re-delegate; the role's next target is ${next}.`;
  const stable = `${encodeURIComponent(member.threadId)}:${encodeURIComponent(taskId)}`;
  yield* store.enqueueOutbox({
    commandId: `command:umcode-orch:failover:${stable}`,
    messageId: `message:umcode-orch:failover:${stable}`,
    threadId: member.parentThreadId,
    kind: "failover",
    dedupeKey: `failover:${member.threadId}:${taskId}`,
    text,
    createdBy: "agent",
  });
});
