/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomSet } from "@effect/atom-react";
import {
  AuthOrchestrationOperateScope,
  type EnvironmentId,
  type UsageLimitSourceSnapshots,
} from "@t3tools/contracts";
import { ChevronRightIcon } from "lucide-react";
import { useState } from "react";

import { ProviderInstanceIcon } from "~/components/chat/ProviderInstanceIcon";
import { ThreadDetailsUsage } from "~/components/chat/ThreadDetailsUsage";
import {
  resolveThreadDetailsLimits,
  resolveThreadHttpQuotas,
} from "~/components/chat/ThreadDetailsUsage.logic";
import { Badge } from "~/components/ui/badge";
import { useNowMinute } from "~/hooks/useNowMinute";
import { cn } from "~/lib/utils";
import { deriveProviderInstanceEntries, type ProviderInstanceEntry } from "~/providerInstances";
import { useEnvironmentProviders, usePrimaryEnvironment } from "~/state/environments";
import { useEnvironmentScope } from "~/state/session";
import { cooldownClearAtom } from "../clientAtoms";
import type { CooldownView, RootRoles } from "../wire";
import { CooldownChip, CooldownList } from "./CooldownList";
import { cooldownsOf, isLive, orderInstances, usedByInstance, usedByText } from "./limits";

const NO_PROVIDERS: ReadonlyArray<never> = [];
const NO_SOURCES: UsageLimitSourceSnapshots = [];

type Health = {
  readonly text: string;
  readonly variant: "success" | "warning" | "error" | "outline";
};

function healthOf(entry: ProviderInstanceEntry): Health {
  if (entry.status === "error") return { text: "Error", variant: "error" };
  if (entry.snapshot.auth.status === "unauthenticated") {
    return { text: "Needs sign-in", variant: "warning" };
  }
  if (entry.status === "warning") return { text: "Warning", variant: "warning" };
  if (entry.status === "ready") return { text: "Ready", variant: "success" };
  return { text: "Unavailable", variant: "outline" };
}

function InstanceCard({
  entry,
  environmentId,
  providers,
  sources,
  data,
  now,
  canOperate,
  onClear,
}: {
  readonly entry: ProviderInstanceEntry;
  readonly environmentId: EnvironmentId;
  readonly providers: ReadonlyArray<ProviderInstanceEntry["snapshot"]>;
  readonly sources: UsageLimitSourceSnapshots;
  readonly data: RootRoles;
  readonly now: number;
  readonly canOperate: boolean;
  readonly onClear: (cooldown: CooldownView) => void;
}) {
  const health = healthOf(entry);
  const cooldowns = cooldownsOf(data.cooldowns, entry.instanceId, now);
  const usedBy = usedByInstance(entry.instanceId, data.roles);
  const hasLimits =
    resolveThreadDetailsLimits(entry.instanceId, null, providers, sources, now) !== null ||
    resolveThreadHttpQuotas(entry.instanceId, sources).length > 0;
  return (
    <section
      aria-label={entry.displayName}
      data-umcode-limits-card
      className="flex flex-col gap-2 rounded-lg border bg-background p-3"
    >
      <header className="flex items-center gap-2">
        <ProviderInstanceIcon
          driverKind={entry.driverKind}
          displayName={entry.displayName}
          accentColor={entry.accentColor}
          acpRegistryAgentId={entry.acpRegistryAgentId}
          acpRegistryIconUrl={entry.acpRegistryIconUrl}
          size="compact"
        />
        <h3 className="min-w-0 flex-1 truncate font-medium text-sm">{entry.displayName}</h3>
        <Badge size="sm" variant={health.variant}>
          {health.text}
        </Badge>
      </header>
      {cooldowns.length === 0 ? null : (
        <div className="flex flex-wrap items-center gap-2">
          {cooldowns.map((cooldown) => (
            <CooldownChip
              key={cooldown.model}
              cooldown={cooldown}
              now={now}
              canOperate={canOperate}
              onClear={onClear}
            />
          ))}
        </div>
      )}
      {hasLimits ? (
        <ThreadDetailsUsage
          environmentId={environmentId}
          providerInstanceId={entry.instanceId}
          model={null}
          providers={providers}
          sources={sources}
        />
      ) : (
        <p className="text-muted-foreground text-xs">No limits reported</p>
      )}
      {usedBy.length === 0 ? null : (
        <p className="text-muted-foreground text-xs">Used by: {usedByText(usedBy)}</p>
      )}
    </section>
  );
}

export function LimitsView({
  environmentId,
  data,
  onChanged,
}: {
  readonly environmentId: EnvironmentId;
  readonly data: RootRoles;
  readonly onChanged: () => void;
}) {
  const providers = useEnvironmentProviders().get(environmentId) ?? NO_PROVIDERS;
  const sources = usePrimaryEnvironment()?.serverConfig?.usageLimitSources ?? NO_SOURCES;
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const nowMinute = useNowMinute();
  const now = Date.parse(`${nowMinute}:00Z`);
  const clear = useAtomSet(cooldownClearAtom, { mode: "promiseExit" });
  const [disabledOpen, setDisabledOpen] = useState(false);
  const [message, setMessage] = useState<string | null>(null);

  const entries = deriveProviderInstanceEntries(providers);
  const ordered = orderInstances(
    entries.map((entry) => ({
      instanceId: entry.instanceId,
      displayName: entry.displayName,
      enabled: entry.enabled,
      entry,
    })),
    data.roles,
  );

  const cardIds = new Set<string>(ordered.enabled.map(({ entry }) => entry.instanceId));
  const names = new Map<string, string>(
    entries.map((entry) => [entry.instanceId, entry.displayName]),
  );
  const others = data.cooldowns.filter(
    (cooldown) => !cardIds.has(cooldown.providerInstanceId) && isLive(cooldown, now),
  );

  const onClear = async (cooldown: CooldownView) => {
    setMessage(null);
    const exit = await clear({
      providerInstanceId: cooldown.providerInstanceId,
      model: cooldown.model,
    });
    if (exit._tag !== "Success") return setMessage("Could not reach the server.");
    if (exit.value._tag === "Failed") return setMessage(exit.value.message);
    onChanged();
  };

  if (entries.length === 0) {
    return <p className="text-sm text-muted-foreground">No provider instances yet.</p>;
  }
  return (
    <div className="flex flex-col gap-3">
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
      {ordered.enabled.map(({ entry }) => (
        <InstanceCard
          key={entry.instanceId}
          entry={entry}
          environmentId={environmentId}
          providers={providers}
          sources={sources}
          data={data}
          now={now}
          canOperate={canOperate}
          onClear={(cooldown) => void onClear(cooldown)}
        />
      ))}
      {others.length === 0 ? null : (
        <section aria-label="Other cooldowns" className="flex flex-col gap-1">
          <h3 className="font-medium text-muted-foreground text-xs">Other cooldowns</h3>
          <CooldownList
            cooldowns={others}
            now={now}
            canOperate={canOperate}
            nameOf={(instanceId) => names.get(instanceId) ?? instanceId}
            onClear={(cooldown) => void onClear(cooldown)}
          />
        </section>
      )}
      {ordered.disabled.length === 0 ? null : (
        <div className="flex flex-col gap-1">
          <button
            type="button"
            aria-expanded={disabledOpen}
            className="flex items-center gap-1 text-muted-foreground text-xs"
            onClick={() => setDisabledOpen((open) => !open)}
          >
            <ChevronRightIcon
              aria-hidden
              className={cn("size-3.5 transition-transform", disabledOpen && "rotate-90")}
            />
            Disabled ({ordered.disabled.length})
          </button>
          {disabledOpen ? (
            <ul className="flex flex-col gap-1 ps-5">
              {ordered.disabled.map(({ entry }) => (
                <li key={entry.instanceId} className="flex items-center gap-2 text-xs">
                  <ProviderInstanceIcon
                    driverKind={entry.driverKind}
                    displayName={entry.displayName}
                    accentColor={entry.accentColor}
                    acpRegistryAgentId={entry.acpRegistryAgentId}
                    acpRegistryIconUrl={entry.acpRegistryIconUrl}
                    size="compact"
                  />
                  {entry.displayName}
                </li>
              ))}
            </ul>
          ) : null}
        </div>
      )}
    </div>
  );
}
