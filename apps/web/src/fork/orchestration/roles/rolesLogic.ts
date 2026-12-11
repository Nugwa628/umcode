/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { isReasoningSelect } from "@t3tools/client-runtime/model-traits";
import type { ProviderOptionDescriptor, ServerProvider } from "@t3tools/contracts";

import { cooldownFor, formatRemaining } from "../usage/limits";
import type {
  CooldownView,
  GuidelineSection,
  GuidelinesSummary,
  GuidelineStatus,
  RoleChainEntry,
  RoleConfigView,
  RoleOption,
  RoleRoute,
  RoleSaveRequest,
  RoleSkip,
  RootOverrideRequest,
  RootRoles,
  SkipReason,
} from "../wire";

const SLUG_PATTERN = /^[a-z][a-z0-9-]{1,39}$/;

export function validateSlug(slug: string, existing: ReadonlyArray<string>): string | null {
  if (slug === "") return null;
  if (!SLUG_PATTERN.test(slug)) {
    return "Use 2–40 characters: start with a letter, then lowercase letters, digits or hyphens.";
  }
  return existing.includes(slug) ? "That slug is already used." : null;
}

const CONCURRENCY_MIN = 1;
const CONCURRENCY_MAX = 64;

/** Empty means unlimited; anything else must be a whole number in range. */
export function parseConcurrency(text: string): { ok: true; value: number | null } | { ok: false } {
  const trimmed = text.trim();
  if (trimmed === "") return { ok: true, value: null };
  const value = Number(trimmed);
  return Number.isInteger(value) && value >= CONCURRENCY_MIN && value <= CONCURRENCY_MAX
    ? { ok: true, value }
    : { ok: false };
}

export const POOL_PATTERN = /^[a-z0-9_-]{1,32}$/;

export function moveEntry<A>(chain: ReadonlyArray<A>, from: number, to: number): ReadonlyArray<A> {
  if (from === to || from < 0 || to < 0 || from >= chain.length || to >= chain.length) return chain;
  const next = [...chain];
  const [moved] = next.splice(from, 1);
  next.splice(to, 0, moved!);
  return next;
}

const removeEntry = <A>(chain: ReadonlyArray<A>, index: number): ReadonlyArray<A> =>
  chain.filter((_, position) => position !== index);

export function toggleDisabled(
  chain: ReadonlyArray<RoleChainEntry>,
  index: number,
): ReadonlyArray<RoleChainEntry> {
  return chain.map((entry, position) => {
    if (position !== index) return entry;
    const { disabled: _disabled, ...rest } = entry;
    return entry.disabled === true ? rest : { ...rest, disabled: true as const };
  });
}

/** Null when the entry already has these options, so a redundant save is skipped. */
function setOptions(
  chain: ReadonlyArray<RoleChainEntry>,
  index: number,
  options: ReadonlyArray<RoleOption> | undefined,
): ReadonlyArray<RoleChainEntry> | null {
  const current = chain[index]!;
  const next = options === undefined || options.length === 0 ? undefined : options;
  if (JSON.stringify(current.options ?? []) === JSON.stringify(next ?? [])) return null;
  const { options: _options, ...rest } = current;
  const updated = next === undefined ? rest : { ...rest, options: next };
  return chain.map((candidate, position) => (position === index ? updated : candidate));
}

export const rowLabel = (index: number) => (index === 0 ? "Primary" : `Fallback ${index}`);

export type ChainScope = "global" | "root";

export const showUseDefault = (
  scope: ChainScope,
  defaultText: string | null | undefined,
  value: string,
): boolean => scope === "global" && defaultText != null && value !== defaultText;

export interface ChainView {
  /** The chain the user can edit in this scope, or null when the scope shows it read-only. */
  readonly editable: ReadonlyArray<RoleChainEntry> | null;
  readonly inherited: ReadonlyArray<{ readonly entry: RoleChainEntry; readonly from: string }>;
  readonly shown: ReadonlyArray<RoleChainEntry>;
}

/** Global edits the role's own chain; a root edits only an override it has switched on. */
export function chainView(role: RoleConfigView, scope: ChainScope): ChainView {
  const editable =
    scope === "global" ? role.chain : role.overridden ? (role.rootChain ?? role.chain) : null;
  const inherited = role.effectiveChain.flatMap((row) =>
    row.inherited ? [{ entry: row.entry, from: row.from }] : [],
  );
  const shown =
    scope === "root" && !role.overridden
      ? role.effectiveChain.map((row) => row.entry)
      : (editable ?? []);
  return { editable, inherited: scope === "root" && !role.overridden ? [] : inherited, shown };
}

/** Only the limits the user changed; an omitted key keeps whatever the server holds. */
export interface RoleLimits {
  readonly maxConcurrent?: number | null;
  readonly poolName?: string | null;
  readonly canDelegate?: boolean;
  readonly batchCompletions?: boolean;
}

/** One user edit, kept as an operation so a stale save can re-apply it to fresher state. */
export type RoleEdit =
  | { readonly kind: "addEntry"; readonly entry: RoleChainEntry }
  | { readonly kind: "removeEntry"; readonly entry: RoleChainEntry; readonly index: number }
  | { readonly kind: "toggleEntry"; readonly entry: RoleChainEntry; readonly index: number }
  | {
      readonly kind: "moveEntry";
      readonly entry: RoleChainEntry;
      readonly index: number;
      readonly delta: number;
    }
  | {
      readonly kind: "setEntryOptions";
      readonly entry: RoleChainEntry;
      readonly index: number;
      readonly options: ReadonlyArray<RoleOption> | undefined;
    }
  | { readonly kind: "setLimits"; readonly limits: RoleLimits }
  | { readonly kind: "setOverride"; readonly on: boolean };

/** What an edit sends: the revision it is based on and the body for that scope's route. */
export type RoleWrite =
  | {
      readonly scope: "global";
      readonly revision: number;
      readonly request: Omit<RoleSaveRequest, "expectedRevision">;
    }
  | {
      readonly scope: "root";
      readonly revision: number;
      readonly request: Omit<RootOverrideRequest, "expectedRevision">;
    };

const sameEntry = (a: RoleChainEntry, b: RoleChainEntry) =>
  a.providerInstanceId === b.providerInstanceId &&
  a.model === b.model &&
  (a.disabled ?? false) === (b.disabled ?? false) &&
  JSON.stringify(a.options ?? []) === JSON.stringify(b.options ?? []);

/** The entry's position: where the user saw it, else its only twin; -1 when gone or ambiguous. */
function locateEntry(chain: ReadonlyArray<RoleChainEntry>, entry: RoleChainEntry, index: number) {
  const seen = chain[index];
  if (seen !== undefined && sameEntry(seen, entry)) return index;
  const twins = chain.flatMap((candidate, position) =>
    sameEntry(candidate, entry) ? [position] : [],
  );
  return twins.length === 1 ? twins[0]! : -1;
}

function editChain(
  chain: ReadonlyArray<RoleChainEntry>,
  edit: Extract<RoleEdit, { entry: RoleChainEntry }>,
  rebased: boolean,
): ReadonlyArray<RoleChainEntry> | null {
  if (edit.kind === "addEntry") {
    return rebased && chain.some((candidate) => sameEntry(candidate, edit.entry))
      ? null
      : [...chain, edit.entry];
  }
  const index = locateEntry(chain, edit.entry, edit.index);
  if (index < 0) return null;
  if (edit.kind === "removeEntry") return removeEntry(chain, index);
  if (edit.kind === "toggleEntry") return toggleDisabled(chain, index);
  if (edit.kind === "setEntryOptions") return setOptions(chain, index, edit.options);
  const next = moveEntry(chain, index, index + edit.delta);
  return next === chain ? null : next;
}

/** Applies an edit to a role as shown; `rebased` is stricter, for a role read after a stale save. Null when it does not apply. */
export function applyRoleEdit(
  role: RoleConfigView,
  scope: ChainScope,
  edit: RoleEdit,
  rebased = false,
): RoleWrite | null {
  if (edit.kind === "setLimits") {
    return scope === "global"
      ? { scope, revision: role.revision, request: { chain: role.chain, ...edit.limits } }
      : null;
  }
  if (edit.kind === "setOverride") {
    if (scope !== "root" || (rebased && edit.on && role.overridden)) return null;
    return {
      scope,
      revision: role.rootRevision,
      request: { chain: edit.on ? role.chain : null },
    };
  }
  const chain = chainView(role, scope).editable;
  const next = chain === null ? null : editChain(chain, edit, rebased);
  if (next === null) return null;
  return scope === "global"
    ? { scope, revision: role.revision, request: { chain: next } }
    : { scope, revision: role.rootRevision, request: { chain: next } };
}

const matchesSkip = (skip: RoleSkip, entry: RoleChainEntry) =>
  skip.entry.providerInstanceId === entry.providerInstanceId && skip.entry.model === entry.model;

const hhmm = (iso: string) => {
  const date = new Date(iso);
  return Number.isNaN(date.getTime())
    ? ""
    : date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
};

const SKIP_REASON_TEXT: Record<SkipReason, string> = {
  disabled_entry: "disabled",
  instance_missing: "missing",
  not_orchestration_capable: "not available for orchestration",
  instance_disabled: "disabled",
  project_disabled: "disabled for this project",
  not_ready: "not ready",
  model_missing: "missing",
  options_invalid: "options no longer valid",
  usage_exhausted: "limit reached",
  cooldown: "cooling down",
  excluded_by_caller: "excluded by the requester",
  start_refused: "refused to start",
};

export type ChipTone = "ok" | "warn" | "bad" | "muted";

export const CHIP_VARIANT = {
  ok: "success",
  warn: "warning",
  bad: "error",
  muted: "outline",
} as const satisfies Record<ChipTone, string>;

export interface EntryState {
  readonly text: string;
  readonly tone: ChipTone;
  readonly detail?: string;
}

/** What a chain row shows: the live cooldown first, then the route's own skip reason, else ready. */
export function entryState(input: {
  readonly entry: RoleChainEntry;
  readonly route: RoleRoute | undefined;
  readonly cooldowns: ReadonlyArray<CooldownView>;
  readonly now: number;
  readonly missing?: boolean;
}): EntryState {
  const { entry, route, cooldowns, now } = input;
  if (entry.disabled === true) return { text: "disabled", tone: "muted" };
  const cooling = cooldownFor(cooldowns, entry.providerInstanceId, entry.model, now);
  if (cooling !== undefined) {
    return {
      text: `cooling down · ${formatRemaining(cooling.until, now)}`,
      tone: "warn",
      detail: cooling.detail ?? cooling.reason,
    };
  }
  const skip = route?.skipped.find((candidate) => matchesSkip(candidate, entry));
  if (skip === undefined) {
    return input.missing === true
      ? { text: "missing", tone: "bad" }
      : { text: "ready", tone: "ok" };
  }
  const base = SKIP_REASON_TEXT[skip.reason];
  const until = skip.until === undefined ? "" : hhmm(skip.until);
  const text = until === "" ? base : `${base} · resets ${until}`;
  const tone: ChipTone =
    skip.reason === "usage_exhausted" || skip.reason === "cooldown" ? "warn" : "bad";
  return { text, tone, ...(skip.detail === undefined ? {} : { detail: skip.detail }) };
}

export interface RouteSummary {
  readonly ok: boolean;
  readonly text: string;
}

export function routeSummary(
  route: RoleRoute | undefined,
  nameOf: (instanceId: string) => string,
): RouteSummary | null {
  if (route === undefined) return null;
  if (route.target === null) {
    if (route.via === "unconfigured" && route.skipped.length === 0) {
      return { ok: true, text: "Inherits orchestrator model" };
    }
    const reasons = route.skipped.map(
      (skip) =>
        `${nameOf(skip.entry.providerInstanceId)} ${skip.entry.model}: ${SKIP_REASON_TEXT[skip.reason]}`,
    );
    return {
      ok: false,
      text: reasons.length === 0 ? "No usable target" : `No usable target · ${reasons.join("; ")}`,
    };
  }
  const { target } = route;
  const effort = target.effort === undefined || target.effort === null ? "" : ` · ${target.effort}`;
  return { ok: true, text: `→ ${nameOf(target.providerInstanceId)} ${target.model}${effort}` };
}

type SelectDescriptor = Extract<ProviderOptionDescriptor, { type: "select" }>;

export function reasoningDescriptor(
  provider: ServerProvider | undefined,
  model: string,
): SelectDescriptor | null {
  const lowered = model.toLowerCase();
  const found =
    provider?.models.find((candidate) => candidate.slug === model) ??
    provider?.models.find((candidate) =>
      candidate.aliases?.some((alias) => alias.toLowerCase() === lowered),
    );
  const descriptors = found?.capabilities?.optionDescriptors;
  return (
    descriptors?.find(
      (descriptor): descriptor is SelectDescriptor =>
        descriptor.type === "select" && descriptor.role === "reasoning",
    ) ??
    descriptors?.find(isReasoningSelect) ??
    null
  );
}

export function effortOf(
  entry: RoleChainEntry,
  descriptor: SelectDescriptor | null,
): { readonly value: string; readonly label: string } | null {
  if (descriptor === null) return null;
  const chosen = entry.options?.find((option) => option.id === descriptor.id)?.value;
  if (typeof chosen !== "string") return null;
  const label = descriptor.options.find((option) => option.id === chosen)?.label ?? chosen;
  return { value: chosen, label };
}

/** The level the model uses when the entry sets none, or null when the descriptor names no default. */
export function defaultEffortOf(
  descriptor: SelectDescriptor | null,
): { readonly value: string; readonly label: string } | null {
  if (descriptor === null) return null;
  const current = descriptor.options.find((option) => option.id === descriptor.currentValue);
  const found = current ?? descriptor.options.find((option) => option.isDefault);
  return found === undefined ? null : { value: found.id, label: found.label };
}

/** Replaces only the reasoning option, keeping any other option the entry carries. */
export function setEntryEffort(
  options: ReadonlyArray<RoleOption> | undefined,
  descriptor: SelectDescriptor,
  value: string | null,
): ReadonlyArray<RoleOption> | undefined {
  const next = [
    ...(options ?? []).filter((option) => option.id !== descriptor.id),
    ...(value === null ? [] : [{ id: descriptor.id, value }]),
  ];
  return next.length === 0 ? undefined : next;
}

export const withEffort = (
  descriptor: SelectDescriptor,
  value: string | null,
): ReadonlyArray<RoleOption> | undefined =>
  value === null ? undefined : [{ id: descriptor.id, value }];

export const newEntry = (
  providerInstanceId: string,
  model: string,
  options: ReadonlyArray<RoleOption> | undefined,
): RoleChainEntry => ({
  providerInstanceId,
  model,
  ...(options === undefined || options.length === 0 ? {} : { options }),
});

/** Owned parts render inside their owner; a part whose owner is missing or itself owned stays standalone so it is never hidden. */
export function splitRoles(roles: ReadonlyArray<RoleConfigView>) {
  const topLevel = new Set(roles.filter((role) => role.ownedBy == null).map((role) => role.slug));
  const isPart = (role: RoleConfigView) => role.ownedBy != null && topLevel.has(role.ownedBy);
  const partsOf = new Map<string, ReadonlyArray<RoleConfigView>>();
  for (const part of roles.toSorted((a, b) => a.sortKey - b.sortKey)) {
    if (part.ownedBy == null || !topLevel.has(part.ownedBy)) continue;
    partsOf.set(part.ownedBy, [...(partsOf.get(part.ownedBy) ?? []), part]);
  }
  const standalone = roles.filter((role) => !isPart(role));
  const core = standalone.filter((role) => role.kind === "core");
  const other = standalone
    .filter((role) => role.kind !== "core")
    .toSorted((a, b) => a.sortKey - b.sortKey);
  return { core, other, partsOf };
}

export function inheritsLabel(
  role: RoleConfigView,
  roles: ReadonlyArray<RoleConfigView>,
): string | null {
  if (role.inheritsFrom === null) return null;
  const base = roles.find((candidate) => candidate.slug === role.inheritsFrom);
  return `inherits ${base?.label ?? role.inheritsFrom}`;
}

/** The hover-card line: where the role resolved, and what was passed over on the way. */
export function routeDetail(
  route: RoleRoute | null | undefined,
  nameOf: (instanceId: string) => string,
): string | null {
  if (route === null || route === undefined) return null;
  if (route.via === "unconfigured") return "Not configured";
  const via = route.via === route.roleSlug ? "" : `via ${route.via} `;
  const target =
    route.target === null
      ? "no usable target"
      : `→ ${nameOf(route.target.providerInstanceId)} ${route.target.model}${
          route.target.effort === undefined || route.target.effort === null
            ? ""
            : ` (${route.target.effort})`
        }`;
  const skipped = route.skipped.map((skip) => {
    const until = skip.until === undefined ? "" : ` until ${hhmm(skip.until)}`;
    return `skipped ${nameOf(skip.entry.providerInstanceId)} ${skip.entry.model}: ${SKIP_REASON_TEXT[skip.reason]}${until}`;
  });
  return [`${via}${target}`.trim(), ...skipped].join("; ");
}

export const GUIDELINE_ROW_MAX_BYTES = 4096;

export const approxTokens = (bytes: number) => Math.ceil(bytes / 4);

const ENCODER = new TextEncoder();

const utf8Bytes = (text: string) => ENCODER.encode(text).length;

/** The collapsed header's count, or null when nothing is attached. */
export function guidelinesBadge(summary: GuidelinesSummary): string | null {
  if (summary.bytes === 0) return null;
  const count = summary.sources.length;
  return `${count} ${count === 1 ? "source" : "sources"} · ~${approxTokens(summary.bytes)} tok`;
}

export type GuidelineDraft =
  | { readonly ok: true; readonly bytes: number }
  | { readonly ok: false; readonly bytes: number; readonly reason: string };

/** Mirrors the server's write check, so Save is refused before a round trip. */
export function checkGuidelineDraft(text: string): GuidelineDraft {
  const bytes = utf8Bytes(text.trimEnd());
  if (text.includes("\u0000"))
    return { ok: false, bytes, reason: "Guidelines cannot contain NUL." };
  if (bytes > GUIDELINE_ROW_MAX_BYTES) {
    return { ok: false, bytes, reason: `At most ${GUIDELINE_ROW_MAX_BYTES} bytes.` };
  }
  return { ok: true, bytes };
}

export interface SectionStatusView {
  readonly label: string;
  readonly tone: ChipTone;
  /** The one-line reason a section did not make it in, or null when it did or is simply absent. */
  readonly reason: string | null;
}

const SECTION_STATUS: Record<GuidelineStatus, SectionStatusView> = {
  ok: { label: "loaded", tone: "ok", reason: null },
  missing: { label: "missing", tone: "muted", reason: null },
  too_large: { label: "skipped", tone: "warn", reason: "File is over 8 KiB." },
  symlink: { label: "skipped", tone: "warn", reason: "Symlinks are never read." },
  outside_root: { label: "skipped", tone: "warn", reason: "Resolves outside the checkout." },
  unreadable: { label: "skipped", tone: "warn", reason: "The file could not be read." },
  not_utf8: { label: "skipped", tone: "warn", reason: "Not valid UTF-8 text." },
  remote: { label: "skipped", tone: "muted", reason: "Remote checkouts are not read." },
  no_checkout: { label: "skipped", tone: "muted", reason: "No checkout to read from." },
  duplicate: { label: "duplicate", tone: "muted", reason: "Same text as an earlier section." },
  dropped: { label: "over budget", tone: "warn", reason: "Left out to fit the budget." },
  truncated: { label: "over budget", tone: "warn", reason: "Cut to fit the budget." },
};

export const sectionStatus = (status: GuidelineStatus): SectionStatusView => SECTION_STATUS[status];

/** The role a section applies to: its label, or "all roles" for the shared row. */
export function sectionTarget(
  section: GuidelineSection,
  roles: ReadonlyArray<RoleConfigView>,
): string {
  if (section.applies === "*") return "all roles";
  return roles.find((role) => role.slug === section.applies)?.label ?? section.applies;
}

/** An all-absent preview reads as the empty state rather than a list of missing rows. */
export const hasNothingToShow = (sections: ReadonlyArray<GuidelineSection>) =>
  sections.every((section) => section.status === "missing");

export type SharedGuidelines = NonNullable<RootRoles["shared"]>;

/** Changes whenever any shared layer does, so an open panel reads its preview again. */
export const sharedStamp = (shared: SharedGuidelines) =>
  `${shared.global.bytes}.${shared.global.revision}|${shared.root.bytes}.${shared.root.revision}|${shared.repo?.bytes ?? 0}.${shared.repo?.fingerprint ?? ""}`;

/** The All roles header: what each layer of the shared row holds, or null when all are empty. */
export function sharedBadge(shared: SharedGuidelines): string | null {
  const parts = [
    shared.repo === undefined || shared.repo.bytes === 0
      ? null
      : `repo ~${approxTokens(shared.repo.bytes)} tok`,
    shared.global.bytes === 0 ? null : `global ~${approxTokens(shared.global.bytes)} tok`,
    shared.root.bytes === 0 ? null : `root ~${approxTokens(shared.root.bytes)} tok`,
  ].filter((part) => part !== null);
  return parts.length === 0 ? null : parts.join(" · ");
}
