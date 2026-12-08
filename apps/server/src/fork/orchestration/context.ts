import { formatThreadLink } from "@t3tools/shared/threadLinks";
import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import { memberCanDelegate } from "./agentPolicy.ts";
import {
  activeBindingOf,
  environmentIdOf,
  membershipOf,
  rootModeOf,
  type Membership,
} from "./membershipCache.ts";
import {
  memberNote,
  NOTE_KEY,
  ROLES_NOTE_KEY,
  rolesNote,
  type RolesNoteLine,
  rootNote,
} from "./instructions.ts";
import { ROLE_HINTS } from "./roles/catalog.ts";
import { cachedRootRoles } from "./roles/cache.ts";
import { ownedParts, visibleTo } from "./roles/parts.ts";
import { rolesSnapshot } from "./roles/store.ts";
import type { RootRoles } from "./wire.ts";

export interface ContextNote {
  readonly key: string;
  readonly text: string;
  readonly updatedAt: string;
}

type StatusHook = (threadId: string) => Effect.Effect<ContextNote | null>;

let statusHook: StatusHook | undefined;

/** The orchestration daemon installs the status note's reader; with none, no status note is sent. */
export const installStatusHook = (hook: StatusHook | undefined): void => {
  statusHook = hook;
};

const passiveNotes = new Map<string, ContextNote>();

/** The promotion daemon keeps this in step with the store; `forkOrchestrationNotes` only reads memory. */
export const setPassivePromotionNote = (
  rootThreadId: string,
  note: ContextNote | undefined,
): void => {
  if (note === undefined) passiveNotes.delete(rootThreadId);
  else passiveNotes.set(rootThreadId, note);
};

export const resetPassivePromotionNotes = (): void => passiveNotes.clear();

export const linkOf = (threadId: string): string => {
  const environment = environmentIdOf();
  return environment === undefined
    ? `thread ${threadId}`
    : formatThreadLink({
        environmentId: EnvironmentId.make(environment),
        threadId: ThreadId.make(threadId),
      });
};

/** A caller sees free roles and its own parts; an owner is hidden where its child could not delegate. */
const rolesNoteOf = (
  roles: RootRoles,
  membership: Membership,
  mode: { readonly enabledAt: string; readonly maxDepth: number },
): ContextNote => {
  const { enabledAt } = mode;
  const ownerUnlaunchable = membership.depth + 1 >= mode.maxDepth;
  const visible = roles.roles.filter(
    (role) =>
      visibleTo(membership.roleSlug)(role) &&
      !(ownerUnlaunchable && ownedParts(roles.roles, role.slug).length > 0),
  );
  const lines: Array<RolesNoteLine> = visible.flatMap((role) => {
    const route = roles.routes[role.slug];
    if (route === undefined || route.via === "unconfigured") return [];
    return [
      {
        slug: role.slug,
        label: role.label,
        hint: ROLE_HINTS[role.slug],
        available: route.target !== null,
        custom: role.kind === "custom",
      },
    ];
  });
  const hasUnavailable = lines.some((line) => !line.available);
  const times = [
    enabledAt,
    ...rolesSnapshot().map((row) => row.updatedAt),
    ...(hasUnavailable ? roles.cooldowns.map((cooldown) => cooldown.startedAt) : []),
  ].filter((at) => at !== "");
  return {
    key: ROLES_NOTE_KEY,
    text: rolesNote(
      lines,
      visible.filter((role) => role.guidelines.bytes > 0).map((role) => role.slug),
    ),
    updatedAt: times.reduce((latest, at) => (at > latest ? at : latest), enabledAt),
  };
};

/** Never fails the turn: a non-member, a missing cache or any error yields no notes. */
export const forkOrchestrationNotes = Effect.fn("OrchContext.notes")(function* (threadId: string) {
  return yield* Effect.gen(function* () {
    const membership = membershipOf(threadId);
    if (membership === undefined) return [] as ReadonlyArray<ContextNote>;
    const mode = rootModeOf(membership.rootThreadId);
    if (mode === undefined) return [] as ReadonlyArray<ContextNote>;
    const text =
      membership.kind === "root"
        ? rootNote({
            ...mode,
            achatIdentity: activeBindingOf(membership.rootThreadId)?.identity,
          })
        : memberNote({
            depth: membership.depth,
            maxDepth: mode.maxDepth,
            rootLink: linkOf(membership.rootThreadId),
            roleSlug: membership.roleSlug,
          });
    const notes: Array<ContextNote> = [{ key: NOTE_KEY, text, updatedAt: mode.enabledAt }];
    const roles = cachedRootRoles(membership.rootThreadId);
    if (roles !== undefined && memberCanDelegate(membership)) {
      notes.push(rolesNoteOf(roles, membership, mode));
    }
    const promotion = membership.kind === "root" ? passiveNotes.get(threadId) : undefined;
    if (promotion !== undefined) notes.push(promotion);
    const status = statusHook === undefined ? null : yield* statusHook(threadId);
    if (status !== null) notes.push(status);
    return notes as ReadonlyArray<ContextNote>;
  }).pipe(
    Effect.catchCause((cause) =>
      Effect.logWarning("Orchestration notes failed; sending none.", { cause }).pipe(
        Effect.as([] as ReadonlyArray<ContextNote>),
      ),
    ),
  );
});
