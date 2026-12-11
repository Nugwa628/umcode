/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomSet, useAtomValue } from "@effect/atom-react";
import { AuthOrchestrationOperateScope, type EnvironmentId } from "@t3tools/contracts";
import { useState } from "react";

import { useNowMinute } from "~/hooks/useNowMinute";
import { deriveProviderInstanceEntries } from "~/providerInstances";
import { useEnvironmentProviders, usePrimaryEnvironmentId } from "~/state/environments";
import { useEnvironmentScope } from "~/state/session";
import { cooldownClearAtom, cooldownsAtom } from "../clientAtoms";
import type { CooldownView } from "../wire";
import { CooldownList } from "./CooldownList";

const NO_PROVIDERS: ReadonlyArray<never> = [];

function CooldownsPanel({
  environmentId,
  cooldowns,
  now,
}: {
  readonly environmentId: EnvironmentId;
  readonly cooldowns: ReadonlyArray<CooldownView>;
  readonly now: number;
}) {
  const providers = useEnvironmentProviders().get(environmentId) ?? NO_PROVIDERS;
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const clear = useAtomSet(cooldownClearAtom, { mode: "promiseExit" });
  const [message, setMessage] = useState<string | null>(null);

  const names = new Map<string, string>(
    deriveProviderInstanceEntries(providers).map((entry) => [entry.instanceId, entry.displayName]),
  );

  const onClear = async (cooldown: CooldownView) => {
    setMessage(null);
    const exit = await clear({
      providerInstanceId: cooldown.providerInstanceId,
      model: cooldown.model,
    });
    if (exit._tag !== "Success") return setMessage("Could not reach the server.");
    const result = exit.value;
    if (result._tag === "Failed") return setMessage(result.message);
    if (result._tag === "Done" && !result.value.deleted) setMessage("Already cleared.");
  };

  return (
    <section className="flex flex-col gap-3" aria-label="Cooldowns" data-umcode-usage-cooldowns="">
      <h2 className="text-sm font-medium text-foreground">Cooldowns</h2>
      {canOperate ? null : (
        <p className="text-muted-foreground text-xs">
          Read-only: clearing cooldowns needs operate access.
        </p>
      )}
      {message === null ? null : (
        <p role="status" className="text-destructive-foreground text-xs">
          {message}
        </p>
      )}
      <CooldownList
        cooldowns={cooldowns}
        now={now}
        canOperate={canOperate}
        nameOf={(instanceId) => names.get(instanceId) ?? instanceId}
        onClear={(cooldown) => void onClear(cooldown)}
      />
    </section>
  );
}

/** Orchestration cooldowns on the main Usage page; they belong to the primary environment only. */
export function UsageCooldowns({
  selectedEnvironmentIds,
}: {
  readonly selectedEnvironmentIds: ReadonlySet<EnvironmentId> | null;
}) {
  const primaryId = usePrimaryEnvironmentId();
  const cooldowns = useAtomValue(cooldownsAtom);
  const nowMinute = useNowMinute();
  const now = Date.parse(`${nowMinute}:00Z`);

  if (primaryId === null) return null;
  if (selectedEnvironmentIds !== null && !selectedEnvironmentIds.has(primaryId)) return null;
  const live = cooldowns.filter((cooldown) => Date.parse(cooldown.until) > now);
  if (live.length === 0) return null;
  return <CooldownsPanel environmentId={primaryId} cooldowns={live} now={now} />;
}
