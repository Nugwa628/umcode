import { ProviderInstanceId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import * as Bus from "../bus.ts";
import { OrchStore, type RoleRow, type RoleWrite } from "../store.ts";
import {
  BASE_ROLE_SLUGS,
  type EffectiveChainEntry,
  ROLE_CHAIN_LIMIT,
  ROLE_OPTION_LIMIT,
  RoleChainEntry,
  type RoleConfigView,
  type RoleGuidelinesSaveRequest,
  type RoleSaveRequest,
  UPSTREAM_ROLES,
} from "../wire.ts";
import { ROLE_CATALOG, ROLE_GLYPH_KEYS, ROLE_TINT_KEYS, type RoleView } from "./catalog.ts";
import { ownedParts } from "./parts.ts";
import {
  checkGuidelineText,
  EMPTY_SUMMARY,
  guidelineSummaries,
  ROLE_SLUG_PATTERN,
  type GuidelineSummaries,
} from "./guidelines.ts";

export { ROLE_SLUG_PATTERN };
const POOL_PATTERN = /^[a-z0-9_-]{1,32}$/;
const MODEL_LIMIT = 200;

export class RoleInvalid extends Schema.TaggedError<RoleInvalid>()("RoleInvalid", {
  field: Schema.String,
  message: Schema.String,
}) {}

export class RoleNotFound extends Schema.TaggedError<RoleNotFound>()("RoleNotFound", {
  slug: Schema.String,
}) {}

const decodeChain = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Array(RoleChainEntry)));
const isInstanceId = Schema.is(ProviderInstanceId);

const chainText = (chain: ReadonlyArray<RoleChainEntry>): string => JSON.stringify(chain);

const parseChain = (json: string): ReadonlyArray<RoleChainEntry> => {
  const decoded = decodeChain(json);
  return decoded._tag === "Some" ? decoded.value : [];
};

const seedRows: ReadonlyArray<RoleRow> = ROLE_CATALOG.map((role, index) => ({
  slug: role.slug,
  label: role.label,
  kind: role.kind,
  glyph: role.glyph,
  tint: role.tint,
  inheritsFrom: role.base,
  upstreamRole: role.upstreamRole,
  chainJson: "[]",
  maxConcurrent: null,
  poolName: null,
  canDelegate: role.canDelegate,
  batchCompletions: role.batchCompletions,
  ownedBy: role.ownedBy,
  sortKey: index,
  revision: 1,
  updatedAt: "",
}));

// The latest role rows, so sync readers (tree, notes, modes) see custom roles without a query.
let snapshot: ReadonlyArray<RoleRow> = seedRows;

export const rolesSnapshot = (): ReadonlyArray<RoleRow> => snapshot;

export const roleRow = (slug: string | null): RoleRow | undefined =>
  slug === null ? undefined : snapshot.find((role) => role.slug === slug);

const isGlyph = (value: string): value is RoleView["glyph"] =>
  (ROLE_GLYPH_KEYS as ReadonlyArray<string>).includes(value);
const isTint = (value: string): value is RoleView["tint"] =>
  (ROLE_TINT_KEYS as ReadonlyArray<string>).includes(value);

export const roleViewOf = (row: RoleRow): RoleView => ({
  slug: row.slug,
  label: row.label,
  kind: row.kind,
  glyph: isGlyph(row.glyph) ? row.glyph : "bot",
  tint: isTint(row.tint) ? row.tint : "slate",
});

/** The live role identity for a slug; a deleted custom role shows no role. */
export const liveRoleView = (slug: string | null): RoleView | null => {
  const row = roleRow(slug);
  return row === undefined ? null : roleViewOf(row);
};

export const resetRolesSnapshotForTests = (): void => {
  snapshot = seedRows;
};

const invalid = (field: string, message: string) => new RoleInvalid({ field, message });

/** The §3.13 chain rules; a missing instance or model is accepted and reported by routing. */
const validateChain = Effect.fn("OrchRoles.validateChain")(function* (
  chain: ReadonlyArray<RoleChainEntry>,
  field = "chain",
): Effect.fn.Return<ReadonlyArray<RoleChainEntry>, RoleInvalid> {
  if (chain.length > ROLE_CHAIN_LIMIT) {
    return yield* invalid(field, `A chain holds at most ${ROLE_CHAIN_LIMIT} entries.`);
  }
  const seen = new Set<string>();
  for (const [index, entry] of chain.entries()) {
    const at = `${field}[${index}]`;
    if (!isInstanceId(entry.providerInstanceId)) {
      return yield* invalid(`${at}.providerInstanceId`, "This is not a provider instance id.");
    }
    const model = entry.model.trim();
    if (model.length === 0 || model.length > MODEL_LIMIT) {
      return yield* invalid(`${at}.model`, `A model is 1 to ${MODEL_LIMIT} characters.`);
    }
    const key = `${entry.providerInstanceId}\u0000${model}`;
    if (seen.has(key)) return yield* invalid(at, "This entry repeats an earlier one.");
    seen.add(key);
    if ((entry.options?.length ?? 0) > ROLE_OPTION_LIMIT) {
      return yield* invalid(`${at}.options`, `An entry has at most ${ROLE_OPTION_LIMIT} options.`);
    }
    const ids = new Set(entry.options?.map((option) => option.id));
    if (ids.size !== (entry.options?.length ?? 0)) {
      return yield* invalid(`${at}.options`, "An option id repeats.");
    }
  }
  return chain.map((entry) => ({ ...entry, model: entry.model.trim() }));
});

const chainOf = (
  row: RoleRow,
  overrides: ReadonlyMap<string, ReadonlyArray<RoleChainEntry>>,
): ReadonlyArray<RoleChainEntry> => overrides.get(row.slug) ?? parseChain(row.chainJson);

/** The role's own chain (root override first), then its base's, without repeated targets. */
const effectiveChainOf = (
  roles: ReadonlyArray<RoleRow>,
  overrides: ReadonlyMap<string, ReadonlyArray<RoleChainEntry>>,
  slug: string,
): ReadonlyArray<EffectiveChainEntry> => {
  const row = roles.find((role) => role.slug === slug);
  if (row === undefined) return [];
  const base =
    row.inheritsFrom === null ? undefined : roles.find((role) => role.slug === row.inheritsFrom);
  const seen = new Set<string>();
  const out: Array<EffectiveChainEntry> = [];
  for (const [from, chain] of [
    [row.slug, chainOf(row, overrides)],
    ...(base === undefined ? [] : [[base.slug, chainOf(base, overrides)] as const]),
  ] as const) {
    for (const entry of chain) {
      const key = `${entry.providerInstanceId}\u0000${entry.model}`;
      if (seen.has(key)) continue;
      seen.add(key);
      out.push({ entry, from, inherited: from !== row.slug });
    }
  }
  return out;
};

export interface RootOverrides {
  readonly chains: ReadonlyMap<string, ReadonlyArray<RoleChainEntry>>;
  readonly revisions: ReadonlyMap<string, number>;
}

const NO_OVERRIDES: RootOverrides = { chains: new Map(), revisions: new Map() };

const roleConfigViews = (
  roles: ReadonlyArray<RoleRow>,
  overrides: RootOverrides,
): ReadonlyArray<RoleConfigView> =>
  roles.map((row) => {
    const rootChain = overrides.chains.get(row.slug) ?? null;
    return {
      ...roleViewOf(row),
      inheritsFrom: BASE_ROLE_SLUGS.find((slug) => slug === row.inheritsFrom) ?? null,
      upstreamRole: UPSTREAM_ROLES.find((role) => role === row.upstreamRole) ?? "general",
      chain: parseChain(row.chainJson),
      effectiveChain: effectiveChainOf(roles, overrides.chains, row.slug),
      overridden: rootChain !== null,
      rootChain,
      rootRevision: overrides.revisions.get(row.slug) ?? 0,
      maxConcurrent: row.maxConcurrent,
      poolName: row.poolName,
      canDelegate: row.canDelegate,
      batchCompletions: row.batchCompletions,
      ownedBy: row.ownedBy,
      sortKey: row.sortKey,
      revision: row.revision,
      guidelines: EMPTY_SUMMARY,
    };
  });

export const withGuidelines = (
  views: ReadonlyArray<RoleConfigView>,
  summaries: GuidelineSummaries,
): ReadonlyArray<RoleConfigView> =>
  views.map((view) => ({ ...view, guidelines: summaries.bySlug.get(view.slug) ?? EMPTY_SUMMARY }));

export const publishRoles = (rootThreadId?: string): void => {
  Bus.publish(rootThreadId === undefined ? { type: "roles" } : { type: "roles", rootThreadId });
};

export const loadRoles = Effect.fn("OrchRoles.load")(function* () {
  const store = yield* OrchStore;
  const rows = yield* store.listRoles();
  snapshot = rows;
  return rows;
});

const loadOverrides = Effect.fn("OrchRoles.loadOverrides")(function* (rootThreadId: string | null) {
  if (rootThreadId === null) return NO_OVERRIDES;
  const store = yield* OrchStore;
  const rows = yield* store.listRootRoles(rootThreadId);
  return {
    chains: new Map(
      rows.flatMap((row) =>
        row.chainJson === null ? [] : [[row.slug, parseChain(row.chainJson)] as const],
      ),
    ),
    revisions: new Map(rows.map((row) => [row.slug, row.revision] as const)),
  } satisfies RootOverrides;
});

export const rootRoleViews = Effect.fn("OrchRoles.views")(function* (rootThreadId: string | null) {
  const roles = yield* loadRoles();
  return roleConfigViews(roles, yield* loadOverrides(rootThreadId));
});

export const effectiveChain = Effect.fn("OrchRoles.effectiveChain")(function* (
  rootThreadId: string | null,
  slug: string,
) {
  const roles = yield* loadRoles();
  return effectiveChainOf(roles, (yield* loadOverrides(rootThreadId)).chains, slug);
});

const pickLabel = (label: string | undefined, current: string | undefined) => {
  const value = (label ?? current ?? "").trim();
  return value.length >= 1 && value.length <= 40 ? value : undefined;
};

const roleWrite = Effect.fn("OrchRoles.roleWrite")(function* (
  slug: string,
  body: RoleSaveRequest,
  roles: ReadonlyArray<RoleRow>,
  chain: ReadonlyArray<RoleChainEntry>,
): Effect.fn.Return<RoleWrite, RoleInvalid> {
  const current = roles.find((role) => role.slug === slug);
  const label = pickLabel(body.label, current?.label);
  if (label === undefined) return yield* invalid("label", "A label is 1 to 40 characters.");
  const kind = current?.kind ?? "custom";
  if (kind !== "custom" && current !== undefined) {
    const renamed: ReadonlyArray<[string, boolean]> = [
      ["label", label !== current.label],
      ["glyph", body.glyph !== undefined && body.glyph !== current.glyph],
      ["tint", body.tint !== undefined && body.tint !== current.tint],
    ];
    const field = renamed.find(([, changed]) => changed)?.[0];
    if (field !== undefined) {
      return yield* invalid(field, "Core and preset roles keep their identity.");
    }
  }
  let inheritsFrom = current?.inheritsFrom ?? null;
  if (body.inheritsFrom !== undefined && body.inheritsFrom !== inheritsFrom) {
    if (kind === "core") {
      return yield* invalid("inheritsFrom", "A core role inherits from nothing.");
    }
    inheritsFrom = body.inheritsFrom;
  }
  const base = ROLE_CATALOG.find((role) => role.slug === inheritsFrom);
  let upstreamRole = current?.upstreamRole ?? base?.upstreamRole ?? "general";
  if (body.upstreamRole !== undefined && body.upstreamRole !== upstreamRole) {
    if (kind !== "custom") {
      return yield* invalid("upstreamRole", "Only a custom role can change its upstream role.");
    }
    upstreamRole = body.upstreamRole;
  }
  const maxConcurrent =
    body.maxConcurrent === undefined ? (current?.maxConcurrent ?? null) : body.maxConcurrent;
  if (maxConcurrent !== null && (maxConcurrent < 1 || maxConcurrent > 64)) {
    return yield* invalid("maxConcurrent", "A concurrency cap is 1 to 64, or none.");
  }
  const poolName = body.poolName === undefined ? (current?.poolName ?? null) : body.poolName;
  if (poolName !== null && !POOL_PATTERN.test(poolName)) {
    return yield* invalid("poolName", "A pool name is 1 to 32 of a-z, 0-9, _ and -.");
  }
  const canDelegate = body.canDelegate ?? current?.canDelegate ?? false;
  const batchCompletions = body.batchCompletions ?? current?.batchCompletions ?? false;
  if (current !== undefined && ownedParts(roles, current.slug).length > 0) {
    if (!canDelegate) {
      return yield* invalid("canDelegate", "A role with worker parts must be able to delegate.");
    }
    if (!batchCompletions) {
      return yield* invalid(
        "batchCompletions",
        "A role with worker parts must batch its workers' completions.",
      );
    }
  }
  if (current?.ownedBy != null && canDelegate) {
    return yield* invalid("canDelegate", "A worker part cannot delegate.");
  }
  return {
    slug,
    label,
    kind,
    glyph: body.glyph ?? current?.glyph ?? "bot",
    tint: body.tint ?? current?.tint ?? "slate",
    inheritsFrom,
    upstreamRole,
    chainJson: chainText(chain),
    maxConcurrent,
    poolName,
    canDelegate,
    batchCompletions,
  } satisfies RoleWrite;
});

/** Creates a custom role at revision 0 or updates any role at its current revision. */
export const saveRole = Effect.fn("OrchRoles.save")(function* (
  slug: string,
  body: RoleSaveRequest,
) {
  if (!ROLE_SLUG_PATTERN.test(slug)) {
    return yield* invalid(
      "slug",
      "A role slug is 2 to 40 of a-z, 0-9 and -, starting with a letter.",
    );
  }
  const store = yield* OrchStore;
  const roles = yield* loadRoles();
  const current = roles.find((role) => role.slug === slug);
  if (current === undefined && ROLE_CATALOG.some((role) => role.slug === slug)) {
    return yield* invalid("slug", "Core and preset roles cannot be created.");
  }
  const chain = yield* validateChain(body.chain);
  const write = yield* roleWrite(slug, body, roles, chain);
  yield* store.putRole(write, body.expectedRevision);
  const saved = yield* loadRoles();
  const summaries = yield* guidelineSummaries({
    root: null,
    cwd: null,
    roles: saved.map((row) => ({ slug: row.slug, base: row.inheritsFrom })),
  });
  const views = withGuidelines(roleConfigViews(saved, NO_OVERRIDES), summaries);
  publishRoles();
  return views.find((view) => view.slug === slug)!;
});

export const deleteRole = Effect.fn("OrchRoles.delete")(function* (slug: string) {
  const store = yield* OrchStore;
  const current = (yield* loadRoles()).find((role) => role.slug === slug);
  if (current === undefined) return yield* new RoleNotFound({ slug });
  if (current.kind !== "custom") {
    return yield* invalid("slug", "Core and preset roles cannot be deleted.");
  }
  const deleted = yield* store.deleteRole(slug);
  yield* loadRoles();
  if (deleted) publishRoles();
  return deleted;
});

export const reorderRoles = Effect.fn("OrchRoles.reorder")(function* (
  slugs: ReadonlyArray<string>,
) {
  const store = yield* OrchStore;
  const known = new Set((yield* loadRoles()).map((role) => role.slug));
  const unknown = slugs.find((slug) => !known.has(slug));
  if (unknown !== undefined) return yield* invalid("slugs", `Unknown role ${unknown}.`);
  if (new Set(slugs).size !== slugs.length) return yield* invalid("slugs", "A slug repeats.");
  yield* store.reorderRoles(slugs);
  yield* loadRoles();
  publishRoles();
});

/** Saves one role's (or every role's, `*`) guideline text at global scope or for one root; empty text clears it. */
export const saveRoleGuideline = Effect.fn("OrchRoles.saveGuideline")(function* (
  rootThreadId: string | null,
  slug: string,
  body: RoleGuidelinesSaveRequest,
) {
  const store = yield* OrchStore;
  const checked = checkGuidelineText(body.text);
  if (!checked.ok) return yield* invalid("text", checked.message);
  const saved = yield* store
    .putRoleGuideline(rootThreadId, slug, checked.text, body.expectedRevision)
    .pipe(
      Effect.catchTags({
        OrchRoleMissing: (missing) => Effect.fail(new RoleNotFound({ slug: missing.slug })),
      }),
    );
  publishRoles(rootThreadId ?? undefined);
  return {
    revision: saved?.revision ?? 0,
    bytes: saved === null ? 0 : new TextEncoder().encode(saved.text).length,
  };
});

export const setRootOverride = Effect.fn("OrchRoles.override")(function* (
  rootThreadId: string,
  slug: string,
  chain: ReadonlyArray<RoleChainEntry> | null,
  expectedRevision: number,
) {
  const store = yield* OrchStore;
  if (!(yield* loadRoles()).some((role) => role.slug === slug)) {
    return yield* new RoleNotFound({ slug });
  }
  const checked = chain === null ? null : yield* validateChain(chain);
  const saved = yield* store.putRootRole(
    rootThreadId,
    slug,
    checked === null ? null : chainText(checked),
    expectedRevision,
  );
  publishRoles(rootThreadId);
  return { overridden: saved?.chainJson != null, revision: saved?.revision ?? 0 };
});
