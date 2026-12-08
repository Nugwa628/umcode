import { makeAgentPolicy, type AgentPolicy } from "@t3tools/provider-core/server/agentPolicy";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { AgentPolicyService } from "../../orchestration-v2/AgentPolicy.ts";
import { membershipOf, rootModeOf, type Membership } from "./membershipCache.ts";
import { ownedParts } from "./roles/parts.ts";
import { roleRow, rolesSnapshot } from "./roles/store.ts";
import type { OrchStore } from "./store.ts";

export interface DelegationSubject {
  readonly rootThreadId: string;
  readonly kind: Membership["kind"];
  readonly depth: number;
  readonly roleSlug: string | null;
}

export interface DelegationMode {
  readonly maxDepth: number;
  readonly unassignedCanDelegate: boolean;
}

/** No enabled mode means no tree, so nothing is granted, not even to the root. A spec-reviewer never delegates, whatever its role settings say. */
export const canDelegateWith = (
  subject: DelegationSubject,
  mode: DelegationMode | undefined,
  role: { readonly canDelegate: boolean } | undefined,
): boolean => {
  if (mode === undefined) return false;
  if (subject.kind === "root") return true;
  if (
    subject.kind === "script_worker" ||
    subject.roleSlug === "spec-reviewer" ||
    subject.depth >= mode.maxDepth
  ) {
    return false;
  }
  return role === undefined ? mode.unassignedCanDelegate : role.canDelegate;
};

export const canAskUserWith = (
  subject: DelegationSubject,
  mode: DelegationMode | undefined,
  canDelegate: boolean,
): boolean =>
  mode !== undefined && (subject.kind === "root" || (subject.depth === 1 && canDelegate));

/** Cached and best-effort; a cold mode cache never refuses the root. Roles that no longer exist fall back to the role-less rule. */
export const memberCanDelegate = (subject: DelegationSubject): boolean =>
  subject.kind === "root"
    ? true
    : canDelegateWith(subject, rootModeOf(subject.rootThreadId), roleRow(subject.roleSlug));

/** Authoritative: reads the live mode and role rows; null means no enabled tree. */
export const liveDelegation = Effect.fn("OrchPolicy.liveDelegation")(function* (
  store: OrchStore["Service"],
  subject: DelegationSubject,
) {
  const row = yield* store.getMode(subject.rootThreadId);
  if (row === null || !row.enabled || row.deletedAt !== null) return null;
  const role =
    subject.roleSlug === null
      ? undefined
      : (yield* store.listRoles()).find((candidate) => candidate.slug === subject.roleSlug);
  const canDelegate = canDelegateWith(subject, row, role);
  return { canDelegate, canAskUser: canAskUserWith(subject, row, canDelegate), mode: row };
});

export const delegationRefusal = (subject: DelegationSubject): string =>
  subject.kind === "script_worker"
    ? "Workflow workers do not delegate; do this work yourself."
    : subject.roleSlug !== null && roleRow(subject.roleSlug) !== undefined
      ? `Your role (${subject.roleSlug}) does not delegate; do this work yourself.`
      : "You have no role, and role-less agents do not delegate in this tree; do this work yourself.";

/** Threads outside a tree are never restricted. */
export const effectiveCanDelegate = (threadId: string): boolean => {
  const member = membershipOf(threadId);
  return member === undefined ? true : memberCanDelegate(member);
};

export const completionBatchFor = (threadId: string): boolean => {
  const member = membershipOf(threadId);
  if (member === undefined || rootModeOf(member.rootThreadId) === undefined) return false;
  return roleRow(member.roleSlug)?.batchCompletions === true;
};

export const agentPolicyOf = (threadId: string): AgentPolicy | null => {
  const member = membershipOf(threadId);
  if (member === undefined) return null;
  const mode = rootModeOf(member.rootThreadId);
  if (mode === undefined) return null;
  const kind = member.kind === "root" ? "root" : memberCanDelegate(member) ? "lead" : "worker";
  const workerPart =
    kind === "lead" && member.roleSlug !== null
      ? ownedParts(rolesSnapshot(), member.roleSlug)[0]?.slug
      : undefined;
  return makeAgentPolicy({
    kind,
    depth: member.depth,
    maxDepth: mode.maxDepth,
    scriptsForLeads: mode.scriptsForLeads,
    nativeTodos: kind === "worker",
    planReviewer: kind === "worker" && member.roleSlug === "spec-reviewer",
    workerPart,
  });
};

export const layer = Layer.succeed(AgentPolicyService, {
  forThread: (threadId) => agentPolicyOf(threadId),
});
