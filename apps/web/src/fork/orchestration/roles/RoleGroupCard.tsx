/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { ArrowDownIcon, ArrowUpIcon } from "lucide-react";

import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import type { RoleConfigView, RoleRoute } from "../wire";
import { RolePartBody, type RoleCardProps } from "./RoleCard";
import { RoleGlyph } from "./RoleGlyph";

export interface RoleGroupCardProps extends Omit<RoleCardProps, "role" | "route"> {
  readonly owner: RoleConfigView;
  readonly parts: ReadonlyArray<RoleConfigView>;
  readonly routes: Readonly<Record<string, RoleRoute | undefined>>;
}

export function RoleGroupCard({ owner, parts, routes, ...shared }: RoleGroupCardProps) {
  const { scope, canEdit, actions } = shared;
  const ownerName = `${owner.label} orchestrator`;
  const single = parts.length === 1;
  return (
    <article
      aria-label={owner.label}
      data-umcode-group={owner.slug}
      className="flex min-w-0 flex-col gap-2 overflow-x-hidden rounded-lg border bg-background p-3"
    >
      <header className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1">
        <RoleGlyph role={owner} />
        <h3 className="min-w-0 flex-1 truncate font-medium text-sm">{owner.label}</h3>
        <Badge size="sm" variant="secondary">
          delegates · batches
        </Badge>
        {owner.kind !== "core" && scope === "global" && canEdit ? (
          <span className="inline-flex">
            <Button
              variant="ghost"
              size="icon-micro"
              aria-label={`Move ${owner.label} up`}
              onClick={() => actions.move(owner, -1)}
            >
              <ArrowUpIcon aria-hidden />
            </Button>
            <Button
              variant="ghost"
              size="icon-micro"
              aria-label={`Move ${owner.label} down`}
              onClick={() => actions.move(owner, 1)}
            >
              <ArrowDownIcon aria-hidden />
            </Button>
          </span>
        ) : null}
      </header>
      <section
        aria-label={ownerName}
        data-umcode-role={owner.slug}
        className="flex min-w-0 flex-col gap-2 border-t pt-2"
      >
        <h4 className="text-muted-foreground text-xs">Orchestrator</h4>
        <RolePartBody
          {...shared}
          role={owner}
          route={routes[owner.slug]}
          name={ownerName}
          delegationFixed
        />
      </section>
      {parts.map((part) => {
        const partName = `${owner.label} ${single ? "worker" : part.label}`;
        return (
          <section
            key={part.slug}
            aria-label={partName}
            data-umcode-role={part.slug}
            className="flex min-w-0 flex-col gap-2 border-t pt-2"
          >
            <h4 className="text-muted-foreground text-xs">{single ? "Worker" : part.label}</h4>
            <RolePartBody
              {...shared}
              role={part}
              route={routes[part.slug]}
              name={partName}
              delegationFixed
            />
          </section>
        );
      })}
    </article>
  );
}
