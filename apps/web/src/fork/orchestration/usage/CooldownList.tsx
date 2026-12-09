/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import type { CooldownView } from "../wire";
import { COOLDOWN_REASON_LABEL, formatRemaining } from "./limits";

export function CooldownChip({
  cooldown,
  now,
  canOperate,
  onClear,
}: {
  readonly cooldown: CooldownView;
  readonly now: number;
  readonly canOperate: boolean;
  readonly onClear: (cooldown: CooldownView) => void;
}) {
  const subject = cooldown.model === "*" ? "Cooling down" : `${cooldown.model} cooling down`;
  const automatic = cooldown.reason !== "owner";
  return (
    <span className="inline-flex items-center gap-1" data-umcode-cooldown={cooldown.model}>
      <SharedTooltipTrigger
        render={<Badge size="sm" variant={automatic ? "warning" : "secondary"} tabIndex={0} />}
        label={
          <span className="flex max-w-64 flex-col gap-0.5 text-xs">
            <span>{COOLDOWN_REASON_LABEL[cooldown.reason]}</span>
            {cooldown.detail === null ? null : <span>{cooldown.detail}</span>}
          </span>
        }
      >
        {subject} · {formatRemaining(cooldown.until, now)}
      </SharedTooltipTrigger>
      <Button
        size="xs"
        variant="ghost"
        disabled={!canOperate}
        aria-label={`Clear cooldown ${cooldown.model === "*" ? "" : `for ${cooldown.model} `}on ${cooldown.providerInstanceId}`}
        onClick={() => onClear(cooldown)}
      >
        Clear
      </Button>
    </span>
  );
}

export function CooldownList({
  cooldowns,
  now,
  canOperate,
  nameOf,
  onClear,
}: {
  readonly cooldowns: ReadonlyArray<CooldownView>;
  readonly now: number;
  readonly canOperate: boolean;
  readonly nameOf: (providerInstanceId: string) => string;
  readonly onClear: (cooldown: CooldownView) => void;
}) {
  return (
    <ul className="flex flex-col divide-y divide-border/60" data-umcode-cooldown-list="">
      {cooldowns.map((cooldown) => {
        const provider = nameOf(cooldown.providerInstanceId);
        const model = cooldown.model === "*" ? "All models" : cooldown.model;
        return (
          <li
            key={`${cooldown.providerInstanceId}\u0000${cooldown.model}`}
            className="flex items-center justify-between gap-3 py-2"
            data-umcode-cooldown-row={`${cooldown.providerInstanceId}:${cooldown.model}`}
          >
            <div className="flex min-w-0 flex-col gap-0.5">
              <span className="truncate text-sm font-medium">
                {provider} · {model}
              </span>
              <span className="text-muted-foreground text-xs">
                {COOLDOWN_REASON_LABEL[cooldown.reason]}
                {cooldown.detail === null ? null : ` · ${cooldown.detail}`}
              </span>
            </div>
            <div className="flex shrink-0 items-center gap-2">
              <Badge size="sm" variant={cooldown.reason === "owner" ? "secondary" : "warning"}>
                {formatRemaining(cooldown.until, now)}
              </Badge>
              <Button
                size="xs"
                variant="ghost"
                disabled={!canOperate}
                aria-label={`Clear cooldown for ${model} on ${provider}`}
                onClick={() => onClear(cooldown)}
              >
                Clear
              </Button>
            </div>
          </li>
        );
      })}
    </ul>
  );
}
