/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import type { EnvironmentId, ProviderInstanceId, ServerProvider } from "@t3tools/contracts";
import {
  ArrowDownIcon,
  ArrowUpIcon,
  ChevronRightIcon,
  EllipsisIcon,
  GripVerticalIcon,
  LockIcon,
  ScrollTextIcon,
  SlidersHorizontalIcon,
} from "lucide-react";
import { type KeyboardEvent, type PointerEvent, useRef, useState } from "react";

import { EffortGlyph, resolveEffortGlyph } from "~/components/chat/EffortGlyph";
import { ProviderInstanceIcon } from "~/components/chat/ProviderInstanceIcon";
import type { ModelEsque } from "~/components/chat/providerIconUtils";
import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { Input } from "~/components/ui/input";
import {
  Menu,
  MenuItem,
  MenuPopup,
  MenuRadioGroup,
  MenuRadioItem,
  MenuRadioItemIndicator,
  MenuSeparator,
  MenuTrigger,
} from "~/components/ui/menu";
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import { Switch } from "~/components/ui/switch";
import { cn } from "~/lib/utils";
import type { ProviderInstanceEntry } from "~/providerInstances";
import { blockingCooldowns } from "../usage/limits";
import type {
  CooldownDuration,
  CooldownView,
  RoleChainEntry,
  RoleConfigView,
  RoleOption,
  RoleRoute,
} from "../wire";
import { AddFallback } from "./AddFallback";
import {
  GuidelinesPanel,
  type GuidelinesSaveInput,
  type GuidelinesSaveOutcome,
} from "./GuidelinesPanel";
import { RoleGlyph } from "./RoleGlyph";
import {
  applyRoleEdit,
  type ChainScope,
  CHIP_VARIANT,
  chainView,
  defaultEffortOf,
  effortOf,
  entryState,
  guidelinesBadge,
  inheritsLabel,
  parseConcurrency,
  POOL_PATTERN,
  reasoningDescriptor,
  type RoleEdit,
  type RoleLimits,
  routeSummary,
  rowLabel,
  setEntryEffort,
} from "./rolesLogic";

export interface RoleCardActions {
  readonly edit: (role: RoleConfigView, edit: RoleEdit) => Promise<boolean>;
  readonly remove: (role: RoleConfigView) => Promise<boolean>;
  readonly move: (role: RoleConfigView, direction: -1 | 1) => void;
  readonly cooldown: (entry: RoleChainEntry, duration: CooldownDuration) => void;
  readonly clearCooldown: (rows: ReadonlyArray<CooldownView>) => void;
  readonly saveGuidelines: (input: GuidelinesSaveInput) => Promise<GuidelinesSaveOutcome>;
}

export interface RoleCardProps {
  readonly role: RoleConfigView;
  readonly roles: ReadonlyArray<RoleConfigView>;
  readonly scope: ChainScope;
  readonly route: RoleRoute | undefined;
  readonly cooldowns: ReadonlyArray<CooldownView>;
  readonly now: number;
  readonly environmentId: EnvironmentId;
  readonly threadId: string;
  readonly sharedStamp: string;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly entries: ReadonlyArray<ProviderInstanceEntry>;
  readonly modelOptions: ReadonlyMap<ProviderInstanceId, ReadonlyArray<ModelEsque>>;
  readonly canEdit: boolean;
  readonly canCool: boolean;
  readonly actions: RoleCardActions;
}

export interface RolePartBodyProps extends RoleCardProps {
  readonly name: string;
  readonly delegationFixed?: boolean;
}

function stableKeys(chain: ReadonlyArray<RoleChainEntry>) {
  const seen = new Map<string, number>();
  return chain.map((entry) => {
    const base = `${entry.providerInstanceId}/${entry.model}/${JSON.stringify(entry.options ?? [])}`;
    const count = seen.get(base) ?? 0;
    seen.set(base, count + 1);
    return `${base}#${count}`;
  });
}

const DEFAULT_EFFORT = "default";
const DEFAULT_RADIO = "__umcode-default__";

function EffortLevel({
  descriptor,
  value,
  label,
}: {
  readonly descriptor: Parameters<typeof resolveEffortGlyph>[0];
  readonly value: string;
  readonly label: string;
}) {
  const glyph = resolveEffortGlyph(descriptor, value);
  return (
    <>
      {glyph === null || glyph.special !== null ? null : (
        <EffortGlyph count={glyph.count} filled={glyph.filled} size="xs" />
      )}
      {label}
    </>
  );
}

function EffortChip({
  entry,
  index,
  descriptor,
  modelName,
  onSelect,
}: {
  readonly entry: RoleChainEntry;
  readonly index: number;
  readonly descriptor: NonNullable<ReturnType<typeof reasoningDescriptor>>;
  readonly modelName: string;
  readonly onSelect: ((options: ReadonlyArray<RoleOption> | undefined) => void) | null;
}) {
  const effort = effortOf(entry, descriptor);
  const defaultEffort = defaultEffortOf(descriptor);
  const defaultText = defaultEffort === null ? "Default" : `Default · ${defaultEffort.label}`;
  const content =
    effort !== null ? (
      <EffortLevel descriptor={descriptor} value={effort.value} label={effort.label} />
    ) : defaultEffort === null ? (
      defaultText
    ) : (
      <EffortLevel descriptor={descriptor} value={defaultEffort.value} label={defaultText} />
    );
  const marker = effort?.value ?? DEFAULT_EFFORT;
  if (onSelect === null) {
    return (
      <span
        data-umcode-effort={marker}
        className="inline-flex h-5 shrink-0 items-center gap-1.5 rounded-sm border px-1.5 text-2xs text-foreground/80"
      >
        {content}
      </span>
    );
  }
  return (
    <Menu>
      <MenuTrigger
        data-umcode-effort={marker}
        aria-label={`Reasoning effort for ${rowLabel(index)} ${modelName}`}
        render={<Button variant="outline" size="micro" />}
      >
        {content}
      </MenuTrigger>
      <MenuPopup align="end">
        <MenuRadioGroup
          value={effort === null ? DEFAULT_RADIO : effort.value}
          onValueChange={(next) =>
            onSelect(
              setEntryEffort(entry.options, descriptor, next === DEFAULT_RADIO ? null : next),
            )
          }
        >
          <MenuRadioItem value={DEFAULT_RADIO}>
            <span className="flex items-center justify-between gap-3">
              {defaultEffort === null ? "Default" : `Default (${defaultEffort.label})`}
              <MenuRadioItemIndicator />
            </span>
          </MenuRadioItem>
          {descriptor.options.map((option) => (
            <MenuRadioItem key={option.id} value={option.id}>
              <span className="flex items-center justify-between gap-3">
                <span className="flex items-center gap-1.5">
                  <EffortLevel descriptor={descriptor} value={option.id} label={option.label} />
                </span>
                <MenuRadioItemIndicator />
              </span>
            </MenuRadioItem>
          ))}
        </MenuRadioGroup>
      </MenuPopup>
    </Menu>
  );
}

function EntryIdentity({
  entry,
  index,
  provider,
  instance,
  onSelectOptions,
}: {
  readonly entry: RoleChainEntry;
  readonly index: number;
  readonly provider: ServerProvider | undefined;
  readonly instance: ProviderInstanceEntry | undefined;
  readonly onSelectOptions: ((options: ReadonlyArray<RoleOption> | undefined) => void) | null;
}) {
  const descriptor = reasoningDescriptor(provider, entry.model);
  const lowered = entry.model.toLowerCase();
  const modelName =
    (
      provider?.models.find((model) => model.slug === entry.model) ??
      provider?.models.find((model) =>
        model.aliases?.some((alias) => alias.toLowerCase() === lowered),
      )
    )?.name ?? entry.model;
  return (
    <>
      {instance === undefined ? null : (
        <ProviderInstanceIcon
          driverKind={instance.driverKind}
          displayName={instance.displayName}
          accentColor={instance.accentColor}
          acpRegistryAgentId={instance.acpRegistryAgentId}
          acpRegistryIconUrl={instance.acpRegistryIconUrl}
          size="compact"
        />
      )}
      <span className="min-w-0 flex-1 truncate text-sm">
        <span className="text-muted-foreground">
          {instance?.displayName ?? entry.providerInstanceId}
        </span>{" "}
        {modelName}
      </span>
      {descriptor === null ? null : (
        <EffortChip
          entry={entry}
          index={index}
          descriptor={descriptor}
          modelName={modelName}
          onSelect={onSelectOptions}
        />
      )}
    </>
  );
}

function RowMenu({
  entry,
  index,
  blocking,
  canEdit,
  canCool,
  onToggle,
  onRemove,
  actions,
}: {
  readonly entry: RoleChainEntry;
  readonly index: number;
  readonly blocking: ReadonlyArray<CooldownView>;
  readonly canEdit: boolean;
  readonly canCool: boolean;
  readonly onToggle: () => void;
  readonly onRemove: () => void;
  readonly actions: RoleCardActions;
}) {
  if (!canEdit && !canCool) return null;
  return (
    <Menu>
      <MenuTrigger
        render={
          <Button
            variant="ghost"
            size="icon-micro"
            aria-label={`Actions for ${rowLabel(index)} ${entry.model}`}
          />
        }
      >
        <EllipsisIcon aria-hidden />
      </MenuTrigger>
      <MenuPopup align="end">
        {canEdit ? (
          <>
            <MenuItem onClick={onToggle}>{entry.disabled === true ? "Enable" : "Disable"}</MenuItem>
            <MenuItem onClick={onRemove}>Remove</MenuItem>
          </>
        ) : null}
        {canEdit && canCool ? <MenuSeparator /> : null}
        {canCool ? (
          <>
            <MenuItem onClick={() => actions.cooldown(entry, "15m")}>Cool down 15m</MenuItem>
            <MenuItem onClick={() => actions.cooldown(entry, "1h")}>Cool down 1h</MenuItem>
            <MenuItem onClick={() => actions.cooldown(entry, "until_reset")}>
              Cool down until reset
            </MenuItem>
            {blocking.length === 0 ? null : (
              <MenuItem onClick={() => actions.clearCooldown(blocking)}>
                {blocking.some((cooldown) => cooldown.model === "*")
                  ? "Clear cooldown (all models)"
                  : "Clear cooldown"}
              </MenuItem>
            )}
          </>
        ) : null}
      </MenuPopup>
    </Menu>
  );
}

function LimitFields({
  role,
  name,
  delegationFixed,
  disabled,
  onSave,
}: {
  readonly role: RoleConfigView;
  readonly name: string;
  readonly delegationFixed: boolean;
  readonly disabled: boolean;
  readonly onSave: (limits: RoleLimits) => Promise<boolean>;
}) {
  const [cap, setCap] = useState(role.maxConcurrent === null ? "" : String(role.maxConcurrent));
  const [pool, setPool] = useState(role.poolName ?? "");
  const parsedCap = parseConcurrency(cap);
  const poolValid = pool === "" || POOL_PATTERN.test(pool);
  const commit = () => {
    if (!parsedCap.ok || !poolValid) return;
    const nextPool = pool === "" ? null : pool;
    const capChanged = parsedCap.value !== role.maxConcurrent;
    const poolChanged = nextPool !== role.poolName;
    if (!capChanged && !poolChanged) return;
    void onSave({
      ...(capChanged ? { maxConcurrent: parsedCap.value } : {}),
      ...(poolChanged ? { poolName: nextPool } : {}),
    });
  };
  return (
    <div className="flex min-w-0 flex-wrap items-end gap-2 text-xs">
      <label className="flex min-w-0 flex-col gap-0.5">
        Max concurrent
        <Input
          size="compact"
          type="number"
          min={1}
          max={64}
          placeholder="Unlimited"
          className="w-24 max-w-full min-w-0"
          disabled={disabled}
          aria-invalid={!parsedCap.ok}
          value={cap}
          onChange={(event) => setCap(event.target.value)}
          onBlur={commit}
        />
      </label>
      <label className="flex min-w-0 flex-col gap-0.5">
        Pool name
        <Input
          size="compact"
          className="w-28 max-w-full min-w-0"
          placeholder="None"
          maxLength={32}
          disabled={disabled}
          aria-invalid={!poolValid}
          value={pool}
          onChange={(event) => setPool(event.target.value)}
          onBlur={commit}
        />
      </label>
      {delegationFixed ? null : (
        <div className="grid min-w-0 basis-full grid-cols-[repeat(auto-fit,minmax(min(100%,14rem),1fr))] items-start gap-x-4 gap-y-2 pt-1">
          <label className="flex min-w-0 flex-col gap-0.5">
            <span className="flex items-center gap-2">
              <Switch
                size="sm"
                checked={role.canDelegate ?? false}
                disabled={disabled || role.canDelegate === undefined}
                aria-label={`Can delegate, ${name}`}
                onCheckedChange={(canDelegate) => void onSave({ canDelegate })}
              />
              Can delegate
            </span>
            <span className="text-muted-foreground">
              {role.canDelegate === undefined
                ? "This server is too old to set this. Update it to change who can delegate."
                : "Roles that can delegate may start their own subagents; others do the work themselves."}
            </span>
          </label>
          <label className="flex min-w-0 flex-col gap-0.5">
            <span className="flex items-center gap-2">
              <Switch
                size="sm"
                checked={role.batchCompletions ?? false}
                disabled={
                  disabled || role.batchCompletions === undefined || !(role.canDelegate ?? false)
                }
                aria-label={`Batch child completions, ${name}`}
                onCheckedChange={(batchCompletions) => void onSave({ batchCompletions })}
              />
              Batch child completions
            </span>
            <span className="text-muted-foreground">
              {role.batchCompletions === undefined
                ? "This server is too old to set this. Update it to configure batched completions."
                : "Holds child completions until all children launched in a turn finish, then wakes once."}
            </span>
          </label>
        </div>
      )}
    </div>
  );
}

export function RolePartBody(props: RolePartBodyProps) {
  const { role, roles, scope, route, cooldowns, now, providers, entries, actions } = props;
  const { name, delegationFixed = false } = props;
  const view = chainView(role, scope);
  const baseRevision = scope === "global" ? role.revision : role.rootRevision;
  const [pending, setPending] = useState<{
    readonly base: number;
    readonly chain: ReadonlyArray<RoleChainEntry>;
  } | null>(null);
  const [drag, setDrag] = useState<{ readonly from: number; readonly over: number } | null>(null);
  const [limitsOpen, setLimitsOpen] = useState<boolean | null>(null);
  const [guidelinesOpen, setGuidelinesOpen] = useState(false);
  const listRef = useRef<HTMLOListElement>(null);

  const editable =
    view.editable === null
      ? null
      : pending !== null && pending.base === baseRevision
        ? pending.chain
        : view.editable;
  const rows = editable ?? view.shown;
  const keys = stableKeys(rows);
  const inheritedKeys = stableKeys(view.inherited.map(({ entry }) => entry));
  const canEditChain = props.canEdit && editable !== null;
  const nameOf = (instanceId: string) =>
    entries.find((entry) => entry.instanceId === instanceId)?.displayName ?? instanceId;
  const summary = routeSummary(route, nameOf);

  const commit = async (edit: RoleEdit) => {
    const write = applyRoleEdit(role, scope, edit);
    if (write === null || write.request.chain === null) return;
    setPending({ base: baseRevision, chain: write.request.chain });
    const ok = await actions.edit(role, edit);
    if (!ok) setPending(null);
  };
  const move = (from: number, to: number) => {
    const entry = rows[from];
    if (entry !== undefined)
      void commit({ kind: "moveEntry", entry, index: from, delta: to - from });
  };
  const onHandleKey = (event: KeyboardEvent<HTMLButtonElement>, index: number) => {
    if (!event.altKey || (event.key !== "ArrowUp" && event.key !== "ArrowDown")) return;
    event.preventDefault();
    move(index, index + (event.key === "ArrowUp" ? -1 : 1));
  };
  const overIndex = (clientY: number) => {
    const items = [...(listRef.current?.querySelectorAll<HTMLElement>("[data-chain-row]") ?? [])];
    let best = 0;
    let distance = Number.POSITIVE_INFINITY;
    items.forEach((item, position) => {
      const rect = item.getBoundingClientRect();
      const gap =
        clientY < rect.top ? rect.top - clientY : clientY > rect.bottom ? clientY - rect.bottom : 0;
      if (gap < distance) {
        distance = gap;
        best = position;
      }
    });
    return best;
  };
  const onPointerDown = (event: PointerEvent<HTMLElement>, index: number) => {
    if (!canEditChain) return;
    event.currentTarget.setPointerCapture(event.pointerId);
    setDrag({ from: index, over: index });
  };
  const onPointerMove = (event: PointerEvent<HTMLElement>) => {
    if (drag === null) return;
    const over = overIndex(event.clientY);
    if (over !== drag.over) setDrag({ from: drag.from, over });
  };
  const onPointerUp = () => {
    if (drag === null) return;
    const { from, over } = drag;
    setDrag(null);
    move(from, over);
  };

  const hasLimit = role.maxConcurrent !== null || role.poolName !== null;
  const hasModels = rows.length > 0 || view.inherited.length > 0;
  const canShowLimits = scope === "global" && (props.canEdit || hasLimit);
  const showLimits = limitsOpen ?? hasLimit;
  const guidelines = role.guidelines;
  const guidelinesCount = guidelines === undefined ? null : guidelinesBadge(guidelines);
  return (
    <>
      {summary === null ? null : (
        <p
          data-umcode-route={summary.ok ? "ok" : "none"}
          className={cn(
            "min-w-0 break-words text-xs",
            summary.ok ? "text-muted-foreground" : "text-destructive-foreground",
          )}
        >
          {summary.text}
        </p>
      )}
      {scope === "root" ? (
        <label className="flex items-center gap-2 text-xs">
          <Switch
            size="sm"
            checked={role.overridden}
            disabled={!props.canEdit}
            aria-label={`Override for this root, ${name}`}
            onCheckedChange={(on) => void actions.edit(role, { kind: "setOverride", on })}
          />
          Override for this root
        </label>
      ) : null}
      {!hasModels && summary === null ? (
        <p className="text-muted-foreground text-xs">No models yet.</p>
      ) : null}
      {hasModels ? (
        <ol ref={listRef} className="flex min-w-0 flex-col gap-1">
          {rows.map((entry, index) => {
            const provider = providers.find(
              (candidate) => candidate.instanceId === entry.providerInstanceId,
            );
            const instance = entries.find(
              (candidate) => candidate.instanceId === entry.providerInstanceId,
            );
            const missing =
              providers.length > 0 &&
              (provider === undefined ||
                !provider.models.some((model) => model.slug === entry.model));
            const state = entryState({ entry, route, cooldowns, now, missing });
            const blocking = blockingCooldowns(
              cooldowns,
              entry.providerInstanceId,
              entry.model,
              now,
            );
            return (
              <li
                key={keys[index]}
                data-chain-row={index}
                className={cn(
                  "flex min-w-0 items-center gap-1.5 rounded-md border px-1.5 py-1",
                  drag?.over === index && drag.from !== index && "border-primary",
                  entry.disabled === true && "opacity-60",
                )}
              >
                {canEditChain ? (
                  <button
                    type="button"
                    aria-label={`Reorder ${rowLabel(index)}`}
                    className="inline-flex size-5 shrink-0 cursor-grab touch-none items-center justify-center rounded-sm text-muted-foreground hover:bg-accent/50"
                    onPointerDown={(event) => onPointerDown(event, index)}
                    onPointerMove={onPointerMove}
                    onPointerUp={onPointerUp}
                    onPointerCancel={() => setDrag(null)}
                    onKeyDown={(event) => onHandleKey(event, index)}
                  >
                    <GripVerticalIcon aria-hidden className="size-3.5" />
                  </button>
                ) : (
                  <LockIcon aria-hidden className="size-3 shrink-0 text-muted-foreground" />
                )}
                <span className="w-16 shrink-0 text-2xs text-muted-foreground">
                  {rowLabel(index)}
                </span>
                <EntryIdentity
                  entry={entry}
                  index={index}
                  provider={provider}
                  instance={instance}
                  onSelectOptions={
                    canEditChain
                      ? (options) => void commit({ kind: "setEntryOptions", entry, index, options })
                      : null
                  }
                />
                <SharedTooltipTrigger
                  render={<Badge size="sm" variant={CHIP_VARIANT[state.tone]} tabIndex={0} />}
                  label={state.detail ?? state.text}
                >
                  {state.text}
                </SharedTooltipTrigger>
                <RowMenu
                  entry={entry}
                  index={index}
                  blocking={blocking}
                  canEdit={canEditChain}
                  canCool={props.canCool}
                  onToggle={() => void commit({ kind: "toggleEntry", entry, index })}
                  onRemove={() => void commit({ kind: "removeEntry", entry, index })}
                  actions={actions}
                />
              </li>
            );
          })}
          {view.inherited.map(({ entry, from }, index) => {
            const inheritedKey = inheritedKeys[index];
            const provider = providers.find(
              (candidate) => candidate.instanceId === entry.providerInstanceId,
            );
            const instance = entries.find(
              (candidate) => candidate.instanceId === entry.providerInstanceId,
            );
            return (
              <li
                key={`inherited:${from}:${inheritedKey}`}
                data-chain-inherited={from}
                className="flex min-w-0 items-center gap-1.5 rounded-md border border-dashed px-1.5 py-1 opacity-70"
              >
                <LockIcon aria-hidden className="size-3 shrink-0 text-muted-foreground" />
                <span className="w-16 shrink-0 text-2xs text-muted-foreground">
                  {rowLabel(rows.length + index)}
                </span>
                <EntryIdentity
                  entry={entry}
                  index={rows.length + index}
                  provider={provider}
                  instance={instance}
                  onSelectOptions={null}
                />
                <Badge size="sm" variant="outline">
                  from {roles.find((candidate) => candidate.slug === from)?.label ?? from}
                </Badge>
              </li>
            );
          })}
        </ol>
      ) : null}
      <div className="flex min-w-0 flex-wrap items-center gap-2">
        {canEditChain ? (
          <AddFallback
            environmentId={props.environmentId}
            providers={providers}
            entries={entries}
            modelOptions={props.modelOptions}
            label={name}
            hasModels={hasModels}
            onAdd={(entry) => void commit({ kind: "addEntry", entry })}
          />
        ) : null}
        {canShowLimits ? (
          <Button
            size="compact"
            variant="ghost-muted"
            aria-expanded={showLimits}
            aria-label={`Limits for ${name}`}
            onClick={() => setLimitsOpen(!showLimits)}
          >
            <SlidersHorizontalIcon aria-hidden />
            Limits
            <ChevronRightIcon
              aria-hidden
              className={cn("size-3 transition-transform", showLimits && "rotate-90")}
            />
          </Button>
        ) : null}
        {guidelines === undefined ? null : (
          <Button
            size="compact"
            variant="ghost-muted"
            className="min-w-0"
            aria-expanded={guidelinesOpen}
            aria-label={`Guidelines for ${name}`}
            onClick={() => setGuidelinesOpen((open) => !open)}
          >
            <ScrollTextIcon aria-hidden />
            Guidelines
            {guidelinesCount === null ? null : (
              <span className="min-w-0 truncate font-normal text-muted-foreground">
                · {guidelinesCount}
              </span>
            )}
            <ChevronRightIcon
              aria-hidden
              className={cn("size-3 shrink-0 transition-transform", guidelinesOpen && "rotate-90")}
            />
          </Button>
        )}
      </div>
      {canShowLimits && showLimits ? (
        <LimitFields
          key={role.revision}
          role={role}
          name={name}
          delegationFixed={delegationFixed}
          disabled={!props.canEdit}
          onSave={(limits) => actions.edit(role, { kind: "setLimits", limits })}
        />
      ) : null}
      {guidelines !== undefined && guidelinesOpen ? (
        <GuidelinesPanel
          key={scope}
          slug={role.slug}
          label={name}
          threadId={props.threadId}
          scope={scope}
          canEdit={props.canEdit}
          stamp={`${guidelines.bytes}|${guidelines.sources.join(",")}|${guidelines.revision}|${props.sharedStamp}`}
          roles={roles}
          onSave={actions.saveGuidelines}
        />
      ) : null}
    </>
  );
}
export function RoleCard(props: RoleCardProps) {
  const { role, roles, scope, actions } = props;
  const [confirmDelete, setConfirmDelete] = useState(false);
  const inherits = inheritsLabel(role, roles);
  return (
    <article
      aria-label={role.label}
      data-umcode-role={role.slug}
      className="flex min-w-0 flex-col gap-2 overflow-x-hidden rounded-lg border bg-background p-3"
    >
      <header className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1">
        <RoleGlyph role={role} />
        <h3 className="min-w-0 flex-1 truncate font-medium text-sm">{role.label}</h3>
        {inherits === null ? null : (
          <Badge size="sm" variant="outline">
            {inherits}
          </Badge>
        )}
        {role.maxConcurrent === null ? null : (
          <Badge size="sm" variant="secondary">
            max {role.maxConcurrent}
          </Badge>
        )}
        {role.poolName === null ? null : (
          <Badge size="sm" variant="secondary">
            pool: {role.poolName}
          </Badge>
        )}
        {role.canDelegate ? (
          <Badge size="sm" variant="secondary">
            delegates
          </Badge>
        ) : null}
        {role.kind !== "core" && scope === "global" && props.canEdit ? (
          <span className="inline-flex">
            <Button
              variant="ghost"
              size="icon-micro"
              aria-label={`Move ${role.label} up`}
              onClick={() => actions.move(role, -1)}
            >
              <ArrowUpIcon aria-hidden />
            </Button>
            <Button
              variant="ghost"
              size="icon-micro"
              aria-label={`Move ${role.label} down`}
              onClick={() => actions.move(role, 1)}
            >
              <ArrowDownIcon aria-hidden />
            </Button>
          </span>
        ) : null}
      </header>
      <RolePartBody {...props} name={role.label} delegationFixed={role.ownedBy != null} />
      {role.kind === "custom" && scope === "global" && props.canEdit ? (
        confirmDelete ? (
          <div className="flex items-center gap-2 text-xs">
            Delete {role.label}?
            <Button size="compact" variant="destructive" onClick={() => void actions.remove(role)}>
              Confirm delete
            </Button>
            <Button size="compact" variant="ghost" onClick={() => setConfirmDelete(false)}>
              Cancel
            </Button>
          </div>
        ) : (
          <Button
            size="compact"
            variant="ghost-destructive"
            className="self-start"
            onClick={() => setConfirmDelete(true)}
          >
            Delete role
          </Button>
        )
      ) : null}
    </article>
  );
}
