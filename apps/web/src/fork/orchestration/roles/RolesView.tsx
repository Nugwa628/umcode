/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomSet } from "@effect/atom-react";
import {
  AuthOrchestrationOperateScope,
  AuthSettingsWriteScope,
  type EnvironmentId,
  type ScopedThreadRef,
} from "@t3tools/contracts";
import type * as Exit from "effect/Exit";
import { ChevronRightIcon, LockIcon, PlusIcon } from "lucide-react";
import { useState } from "react";

import { Button } from "~/components/ui/button";
import { useNowMinute } from "~/hooks/useNowMinute";
import { usePrimarySettings } from "~/hooks/useSettings";
import { getCustomModelOptionsByInstance } from "~/modelSelection";
import { providerInstanceEntriesFor } from "~/providerInstances";
import { useEnvironmentProviders } from "~/state/environments";
import { useEnvironmentScope } from "~/state/session";
import { cn } from "~/lib/utils";
import {
  cooldownClearAtom,
  cooldownSetAtom,
  roleCreateAtom,
  roleDeleteAtom,
  roleEditAtom,
  roleOrderAtom,
  saveRoleGuidelinesNow,
} from "../clientAtoms";
import type { Mutated } from "../client";
import type { RoleChainEntry, RoleConfigView, RootRoles } from "../wire";
import { AddRoleForm, type NewRole } from "./AddRoleForm";
import { AllRolesCard } from "./AllRolesCard";
import type { GuidelinesSaveOutcome } from "./GuidelinesPanel";
import { RoleCard, type RoleCardActions } from "./RoleCard";
import { RoleGroupCard } from "./RoleGroupCard";
import { type ChainScope, sharedStamp, splitRoles } from "./rolesLogic";

const NO_PROVIDERS: ReadonlyArray<never> = [];
const CHANGED_ELSEWHERE = "Changed elsewhere; reloaded.";

const SCOPES: ReadonlyArray<{ readonly id: ChainScope; readonly label: string }> = [
  { id: "global", label: "Global defaults" },
  { id: "root", label: "This root" },
];

export function RolesView({
  environmentId,
  root,
  data,
  onChanged,
}: {
  readonly environmentId: EnvironmentId;
  readonly root: ScopedThreadRef;
  readonly data: RootRoles;
  readonly onChanged: () => void;
}) {
  const [scope, setScope] = useState<ChainScope>("global");
  const [otherOpen, setOtherOpen] = useState(false);
  const [adding, setAdding] = useState(false);
  const [message, setMessage] = useState<string | null>(null);
  const providers = useEnvironmentProviders().get(environmentId) ?? NO_PROVIDERS;
  const settings = usePrimarySettings();
  const canGlobal = useEnvironmentScope(environmentId, AuthSettingsWriteScope);
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const nowMinute = useNowMinute();
  const now = Date.parse(`${nowMinute}:00Z`);

  const createRole = useAtomSet(roleCreateAtom, { mode: "promiseExit" });
  const editRole = useAtomSet(roleEditAtom, { mode: "promiseExit" });
  const deleteRole = useAtomSet(roleDeleteAtom, { mode: "promiseExit" });
  const orderRoles = useAtomSet(roleOrderAtom, { mode: "promiseExit" });
  const setCooldown = useAtomSet(cooldownSetAtom, { mode: "promiseExit" });
  const clearCooldown = useAtomSet(cooldownClearAtom, { mode: "promiseExit" });

  const entries = providerInstanceEntriesFor(providers, settings, null);
  const modelOptions = getCustomModelOptionsByInstance(settings, providers);
  const canEdit = scope === "global" ? canGlobal : canOperate;
  const { core, other, partsOf } = splitRoles(data.roles);

  const settleResult = (result: Mutated<unknown>): boolean => {
    if (result._tag !== "Failed") onChanged();
    if (result._tag === "Done") {
      setMessage(result.retried === true ? CHANGED_ELSEWHERE : null);
      return true;
    }
    setMessage(result._tag === "Stale" ? CHANGED_ELSEWHERE : result.message);
    return false;
  };

  const settle = (exit: Exit.Exit<Mutated<unknown>, unknown>): boolean => {
    if (exit._tag === "Success") return settleResult(exit.value);
    setMessage("Could not reach the server.");
    return false;
  };

  const actions: RoleCardActions = {
    edit: async (role, edit) =>
      settle(await editRole({ threadId: root.threadId, role, scope, edit })),
    remove: async (role) => settle(await deleteRole(role.slug)),
    move: (role, direction) => {
      const slugs = other.map((candidate) => candidate.slug);
      const from = slugs.indexOf(role.slug);
      const to = from + direction;
      if (from < 0 || to < 0 || to >= slugs.length) return;
      const next = [...slugs];
      next.splice(to, 0, ...next.splice(from, 1));
      void orderRoles(next).then(settle);
    },
    cooldown: (entry: RoleChainEntry, duration) =>
      void setCooldown({
        providerInstanceId: entry.providerInstanceId,
        model: entry.model,
        for: duration,
      }).then(settle),
    clearCooldown: async (rows) => {
      for (const row of rows) {
        const exit = await clearCooldown({
          providerInstanceId: row.providerInstanceId,
          model: row.model,
        });
        if (!settle(exit)) return;
      }
    },
    saveGuidelines: async ({ slug, text, expectedRevision }): Promise<GuidelinesSaveOutcome> => {
      const result = await saveRoleGuidelinesNow({
        threadId: root.threadId,
        slug,
        scope,
        request: { text, expectedRevision },
      });
      if (settleResult(result)) return "done";
      return result._tag === "Stale" ? "stale" : "failed";
    },
  };

  const create = async ({ slug, request }: NewRole) => settle(await createRole({ slug, request }));

  const card = (role: RoleConfigView) => {
    const shared = {
      roles: data.roles,
      scope,
      cooldowns: data.cooldowns,
      now,
      environmentId,
      threadId: root.threadId,
      sharedStamp: data.shared === undefined ? "" : sharedStamp(data.shared),
      providers,
      entries,
      modelOptions,
      canEdit,
      canCool: canOperate,
      actions,
    };
    const parts = partsOf.get(role.slug) ?? [];
    return parts.length > 0 ? (
      <RoleGroupCard key={role.slug} owner={role} parts={parts} routes={data.routes} {...shared} />
    ) : (
      <RoleCard key={role.slug} role={role} route={data.routes[role.slug]} {...shared} />
    );
  };

  return (
    <div className="flex min-w-0 flex-col gap-3 overflow-x-hidden">
      <div role="group" aria-label="Role scope" className="flex flex-wrap gap-1">
        {SCOPES.map((option) => (
          <button
            key={option.id}
            type="button"
            aria-pressed={scope === option.id}
            className={cn(
              "rounded-md px-2 py-0.5 text-xs",
              scope === option.id
                ? "bg-accent text-accent-foreground"
                : "text-muted-foreground hover:bg-accent/50",
            )}
            onClick={() => setScope(option.id)}
          >
            {option.label}
          </button>
        ))}
      </div>
      {canEdit ? null : (
        <p role="note" className="flex items-center gap-1.5 text-muted-foreground text-xs">
          <LockIcon aria-hidden className="size-3" />
          {scope === "global"
            ? "Read-only: editing global defaults needs settings access."
            : "Read-only: editing this root's roles needs operate access."}
        </p>
      )}
      {message === null ? null : (
        <p role="status" className="text-warning-foreground text-xs">
          {message}
        </p>
      )}
      <div className="flex min-w-0 flex-col gap-2">
        {data.shared === undefined ? null : (
          <AllRolesCard
            threadId={root.threadId}
            scope={scope}
            canEdit={canEdit}
            shared={data.shared}
            roles={data.roles}
            onSave={actions.saveGuidelines}
          />
        )}
        {core.map(card)}
      </div>
      <div className="flex min-w-0 flex-col gap-2">
        <button
          type="button"
          aria-expanded={otherOpen}
          className="flex items-center gap-1 text-muted-foreground text-xs"
          onClick={() => setOtherOpen((open) => !open)}
        >
          <ChevronRightIcon
            aria-hidden
            className={cn("size-3.5 transition-transform", otherOpen && "rotate-90")}
          />
          Specialized & custom roles ({other.length})
        </button>
        {otherOpen ? (
          <>
            {other.map(card)}
            {scope === "global" && canGlobal ? (
              adding ? (
                <AddRoleForm
                  existing={data.roles.map((role) => role.slug)}
                  canDelegateSupported={data.roles.some((role) => role.canDelegate !== undefined)}
                  onCreate={create}
                  onCancel={() => setAdding(false)}
                />
              ) : (
                <Button
                  size="compact"
                  variant="outline"
                  className="self-start"
                  onClick={() => setAdding(true)}
                >
                  <PlusIcon aria-hidden />
                  Add role
                </Button>
              )
            ) : null}
          </>
        ) : null}
      </div>
    </div>
  );
}
