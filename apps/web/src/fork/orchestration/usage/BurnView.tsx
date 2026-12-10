/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomValue } from "@effect/atom-react";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import { ProviderDriverKind, type ScopedThreadRef } from "@t3tools/contracts";
import { NetworkIcon } from "lucide-react";
import type { ReactNode } from "react";

import { ProviderInstanceIcon } from "~/components/chat/ProviderInstanceIcon";
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import { UsageShareBar, type ShareSegment } from "~/components/usage/UsageShareBar";
import { useEnvironmentProviders } from "~/state/environments";
import { burnAtom, rootOpsAtom } from "../clientAtoms";
import { RoleGlyph, ROLE_TINT_COLOR } from "../roles/RoleGlyph";
import { ROLE_TINT_KEYS } from "../roles/catalog";
import type { RoleConfigView, TreeBurn } from "../wire";
import {
  burnTotalLine,
  formatBurnTokens,
  orderRoleBurn,
  UNKNOWN_USAGE_TOOLTIP,
  unknownNote,
} from "./burn";

const segmentColor = (index: number) =>
  ROLE_TINT_COLOR[ROLE_TINT_KEYS[index % ROLE_TINT_KEYS.length]!];

function Figures({
  tokens,
  threads,
  unknown,
  driver,
}: {
  readonly tokens: number;
  readonly threads: number;
  readonly unknown: boolean;
  readonly driver: string | null;
}) {
  return (
    <span className="flex shrink-0 items-baseline gap-2 text-xs tabular-nums">
      {unknown ? (
        <SharedTooltipTrigger
          render={<span className="text-muted-foreground" tabIndex={0} />}
          label={UNKNOWN_USAGE_TOOLTIP(driver)}
        >
          usage unknown
        </SharedTooltipTrigger>
      ) : (
        <span>{formatBurnTokens(tokens)}</span>
      )}
      <span className="text-muted-foreground">
        {threads} {threads === 1 ? "agent" : "agents"}
      </span>
    </span>
  );
}

function Row({
  lead,
  name,
  swatch,
  figures,
}: {
  readonly lead: ReactNode;
  readonly name: string;
  readonly swatch: string | null;
  readonly figures: ReactNode;
}) {
  return (
    <li data-umcode-burn-row className="flex items-center gap-2 text-sm">
      {swatch === null ? null : (
        <span
          aria-hidden
          className="size-2 shrink-0 rounded-xs"
          style={{ backgroundColor: swatch }}
        />
      )}
      {lead}
      <span data-umcode-burn-name className="min-w-0 flex-1 truncate">
        {name}
      </span>
      {figures}
    </li>
  );
}

function Section({
  title,
  segments,
  children,
}: {
  readonly title: string;
  readonly segments: ReadonlyArray<ShareSegment>;
  readonly children: ReactNode;
}) {
  return (
    <section aria-label={title} className="flex flex-col gap-2">
      <UsageShareBar label={title} segments={segments} format={formatBurnTokens} />
      <ul className="flex flex-col gap-1.5">{children}</ul>
    </section>
  );
}

function ByModel({
  burn,
  environmentId,
}: {
  readonly burn: TreeBurn;
  readonly environmentId: ScopedThreadRef["environmentId"];
}) {
  const providers = useEnvironmentProviders().get(environmentId);
  const known = burn.byModel.filter((row) => !row.unknown && row.tokens > 0);
  const segments = known.map((row, index) => ({
    label: row.model ?? "Unknown model",
    value: row.tokens,
    color: segmentColor(index),
  }));
  return (
    <Section title="By provider and model" segments={segments}>
      {burn.byModel.map((row) => {
        const instance = providers?.find(
          (provider) => provider.instanceId === row.providerInstanceId,
        );
        const driver = row.driver ?? instance?.driver ?? null;
        const knownIndex = known.indexOf(row);
        return (
          <Row
            key={`${row.providerInstanceId ?? "-"}/${row.driver ?? "-"}/${row.model ?? "-"}`}
            swatch={knownIndex < 0 ? null : segmentColor(knownIndex)}
            lead={
              driver === null ? null : (
                <ProviderInstanceIcon
                  driverKind={ProviderDriverKind.make(driver)}
                  displayName={instance?.displayName ?? driver}
                  size="compact"
                />
              )
            }
            name={row.model ?? "Unknown model"}
            figures={
              <Figures
                tokens={row.tokens}
                threads={row.threads}
                unknown={row.unknown}
                driver={driver}
              />
            }
          />
        );
      })}
    </Section>
  );
}

function ByRole({
  burn,
  roles,
}: {
  readonly burn: TreeBurn;
  readonly roles: ReadonlyArray<RoleConfigView>;
}) {
  const rows = orderRoleBurn(burn.byRole, roles);
  const known = rows.filter((row) => !row.unknown && row.tokens > 0);
  const nameOf = (slug: string | null) =>
    roles.find((role) => role.slug === slug)?.label ?? slug ?? "Unassigned";
  const segments = known.map((row, index) => ({
    label: row.kind === "root" ? "Root coordinator" : nameOf(row.roleSlug),
    value: row.tokens,
    color: segmentColor(index),
  }));
  return (
    <Section title="By role" segments={segments}>
      {rows.map((row) => {
        const knownIndex = known.indexOf(row);
        const role = roles.find((candidate) => candidate.slug === row.roleSlug) ?? null;
        return (
          <Row
            key={row.key}
            swatch={knownIndex < 0 ? null : segmentColor(knownIndex)}
            lead={
              row.kind === "root" ? (
                <NetworkIcon
                  aria-hidden
                  className="size-4 shrink-0"
                  style={{ color: "var(--umcode-orch-accent)" }}
                />
              ) : (
                <RoleGlyph role={row.kind === "role" ? role : null} />
              )
            }
            name={row.kind === "root" ? "Root coordinator" : nameOf(row.roleSlug)}
            figures={
              <Figures
                tokens={row.tokens}
                threads={row.threads}
                unknown={row.unknown}
                driver={null}
              />
            }
          />
        );
      })}
    </Section>
  );
}

export function BurnView({
  shown,
  roles,
}: {
  readonly shown: ScopedThreadRef;
  readonly roles: ReadonlyArray<RoleConfigView>;
}) {
  const viewerKey = threadKey(shown);
  const availability = useAtomValue(rootOpsAtom(viewerKey));
  const burn = useAtomValue(burnAtom(viewerKey));
  if (availability._tag === "NotFound" || availability._tag === "Unsupported") {
    return (
      <p className="text-sm text-muted-foreground">
        {availability._tag === "NotFound"
          ? "This thread is not part of an orchestration."
          : "Orchestration is not available on this server."}
      </p>
    );
  }
  if (burn === undefined) return <p className="text-sm text-muted-foreground">Loading…</p>;
  const note = unknownNote(burn);
  return (
    <div className="flex flex-col gap-4">
      <p className="text-sm" data-umcode-burn-total>
        <span className="font-medium">{burnTotalLine(burn)}</span>
        {note === null ? null : <span className="text-muted-foreground"> {note}</span>}
      </p>
      <ByModel burn={burn} environmentId={shown.environmentId} />
      <ByRole burn={burn} roles={roles} />
    </div>
  );
}
