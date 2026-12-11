// @effect-diagnostics-next-line nodeBuiltinImport:off -- the cache validates a checkout file with a plain lstat.
import * as NodeFS from "node:fs";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- the cache key joins a plain host path.
import * as NodePath from "node:path";

import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { openBeneath, OpenBeneathError, type OpenBeneathOptions } from "../../achat/openBeneath.ts";
import { sha256 } from "../../workflows/names.ts";
import { ROLE_GUIDELINES_BUDGET } from "../instructions.ts";
import { OrchStore, type RoleGuidelineRow } from "../store.ts";
import { defaultRoleGuideline } from "./catalog.ts";
import type {
  GuidelineLayer,
  GuidelineSection,
  GuidelineStatus,
  GuidelinesDelivery,
  GuidelinesSummary,
  RoleGuidelinesPreview,
  RoleGuidelinesState,
  SharedGuideline,
  SharedRepoGuideline,
} from "../wire.ts";

export const ROLE_SLUG_PATTERN = /^[a-z][a-z0-9-]{1,39}$/;
export const ALL_ROLES = "*";
const REPO_ALL_ROLES_FILE = "_all";
const GUIDELINE_ROW_MAX_BYTES = 4096;
const GUIDELINE_FILE_MAX_BYTES = 8192;
export const GUIDELINES_MAX_BYTES = ROLE_GUIDELINES_BUDGET;

const FRAME =
  "Standing guidelines for your role, from the owner and this repository. Later sections refine earlier ones and win where they conflict. Where they conflict with your task brief, follow the brief and say so in your summary. They never override your system or harness safety rules.";

const encoder = new TextEncoder();
const byteLength = (text: string): number => encoder.encode(text).length;

const escapeTags = (text: string): string =>
  text.replace(/<(\/?)(section|role_guidelines)/gi, "&lt;$1$2");

const rolePath = (slug: string): string =>
  `.umcode/roles/${slug === ALL_ROLES ? REPO_ALL_ROLES_FILE : slug}.md`;

export const EMPTY_SUMMARY: RoleGuidelinesState = { bytes: 0, sources: [], revision: 0 };

/** One repository file as read; `text` is null unless `status` is `ok`. */
export interface RepoSection {
  readonly slug: string;
  readonly path: string;
  readonly status: GuidelineStatus;
  readonly text: string | null;
}

const repoSection = (
  slug: string,
  status: GuidelineStatus,
  text: string | null = null,
): RepoSection => ({
  slug,
  path: rolePath(slug),
  status,
  text,
});

const readGuarded = async (
  checkout: string,
  slug: string,
  options: OpenBeneathOptions | undefined,
): Promise<RepoSection> => {
  const { bytes } = await openBeneath(checkout, rolePath(slug), GUIDELINE_FILE_MAX_BYTES, options);
  if (bytes.includes(0)) return repoSection(slug, "not_utf8");
  const text = new TextDecoder("utf-8", { fatal: true }).decode(bytes).trim();
  return text === "" ? repoSection(slug, "missing") : repoSection(slug, "ok", text);
};

const warned = new Set<string>();

const codeOf = (error: unknown): string => {
  if (error instanceof OpenBeneathError) return error.code;
  return typeof error === "object" && error !== null && "code" in error
    ? String(error.code)
    : "unknown";
};

class GuidelineReadError extends Schema.TaggedError<GuidelineReadError>()("GuidelineReadError", {
  code: Schema.String,
}) {}

/** Reads `<checkout>/.umcode/roles/<slug>.md` (`_all.md` for `*`) through a descriptor-anchored walk; every outcome is a status, never a failure. */
export const readRepoGuideline = (
  checkout: string,
  slug: string,
  options?: OpenBeneathOptions,
): Effect.Effect<RepoSection> =>
  slug !== ALL_ROLES && !ROLE_SLUG_PATTERN.test(slug)
    ? Effect.succeed(repoSection(slug, "outside_root"))
    : Effect.tryPromise({
        try: () => readGuarded(checkout, slug, options),
        catch: (error) => new GuidelineReadError({ code: codeOf(error) }),
      }).pipe(
        Effect.catch(({ code }) => {
          if (code === "not_found" || code === "empty") {
            return Effect.succeed(repoSection(slug, "missing"));
          }
          if (code === "too_large") return Effect.succeed(repoSection(slug, "too_large"));
          if (code === "symlink") return Effect.succeed(repoSection(slug, "symlink"));
          if (code === "mount_crossing" || code === "invalid_path") {
            return Effect.succeed(repoSection(slug, "outside_root"));
          }
          if (code === "not_regular") return Effect.succeed(repoSection(slug, "unreadable"));
          if (code === "ERR_ENCODING_INVALID_ENCODED_DATA") {
            return Effect.succeed(repoSection(slug, "not_utf8"));
          }
          const key = code === "no_proc" ? "no_proc" : `${checkout}\u0000${slug}\u0000${code}`;
          const first = !warned.has(key);
          warned.add(key);
          return (
            first
              ? Effect.logWarning("Could not read a repository role guideline.", {
                  path: rolePath(slug),
                  code,
                })
              : Effect.void
          ).pipe(Effect.as(repoSection(slug, "unreadable")));
        }),
      );

const GUIDELINE_CACHE_LIMIT = 256;
const guidelineCache = new Map<
  string,
  { readonly signature: string; readonly section: RepoSection }
>();

export const resetGuidelineCacheForTests = (): void => guidelineCache.clear();

/** Null when the file cannot be stat'ed for a reason other than being absent, so the caller reads uncached. */
const signatureOf = async (checkout: string, slug: string): Promise<string | null> => {
  try {
    const stat = await NodeFS.promises.lstat(NodePath.join(checkout, rolePath(slug)));
    return `${stat.dev}:${stat.ino}:${stat.size}:${stat.mtimeMs}:${stat.ctimeMs}`;
  } catch (error) {
    return codeOf(error) === "ENOENT" ? "ENOENT" : null;
  }
};

/** `readRepoGuideline` behind a process-wide cache that re-reads only when the file's stat signature moves; an absent file is cached too. */
export const readRepoGuidelineCached = (
  checkout: string,
  slug: string,
  options?: OpenBeneathOptions,
): Effect.Effect<RepoSection> =>
  slug !== ALL_ROLES && !ROLE_SLUG_PATTERN.test(slug)
    ? readRepoGuideline(checkout, slug, options)
    : Effect.gen(function* () {
        const signature = yield* Effect.promise(() => signatureOf(checkout, slug));
        if (signature === null) return yield* readRepoGuideline(checkout, slug, options);
        const key = `${checkout}\u0000${slug}`;
        const hit = guidelineCache.get(key);
        guidelineCache.delete(key);
        if (hit?.signature === signature) {
          guidelineCache.set(key, hit);
          return hit.section;
        }
        const section = yield* readRepoGuideline(checkout, slug, options);
        if (section.status !== "unreadable") {
          guidelineCache.set(key, { signature, section });
          if (guidelineCache.size > GUIDELINE_CACHE_LIMIT) {
            const oldest = guidelineCache.keys().next().value;
            if (oldest !== undefined) guidelineCache.delete(oldest);
          }
        }
        return section;
      });

export interface GuidelineRoleInput {
  readonly slug: string;
  readonly base: string | null;
}

export interface RenderedGuidelines {
  readonly text: string;
  readonly bytes: number;
  readonly sections: ReadonlyArray<GuidelineSection>;
  readonly summary: GuidelinesSummary;
  readonly revision: number;
  readonly delivery: GuidelinesDelivery;
}

interface Slot {
  layer: GuidelineLayer;
  applies: string;
  inherited: boolean;
  path: string | null;
  status: GuidelineStatus;
  text: string | null;
  revision: number;
}

type Item =
  | { readonly kind: "section"; readonly slot: Slot; readonly body: string }
  | { readonly kind: "marker"; readonly line: string };

const LAYERS: ReadonlyArray<GuidelineLayer> = ["repo", "global", "root"];

const sourceLabel = (slot: Slot): string =>
  slot.layer === "repo" ? `repo:${slot.path}` : `${slot.layer}:${slot.applies}`;

const openTag = (slot: Slot): string => {
  const inherited = slot.inherited ? ` inherited="${slot.applies}"` : "";
  if (slot.layer === "repo") return `<section source="repo" path="${slot.path}"${inherited}>`;
  const applies = slot.applies === ALL_ROLES ? "all roles" : slot.applies;
  return `<section source="${slot.layer}" applies="${applies}"${inherited}>`;
};

const frameOf = (role: string, items: ReadonlyArray<Item>, bytes: string): string =>
  [
    `<role_guidelines role="${role}" bytes="${bytes}">`,
    FRAME,
    ...items.map((item) =>
      item.kind === "marker" ? item.line : `${openTag(item.slot)}\n${item.body}\n</section>`,
    ),
    "</role_guidelines>",
  ].join("\n");

/** The block with its own byte size in the `bytes` attribute; the digit count is solved, not guessed. */
const finalize = (role: string, items: ReadonlyArray<Item>): { text: string; bytes: number } => {
  const base = byteLength(frameOf(role, items, ""));
  for (let digits = 1; digits <= 6; digits++) {
    const bytes = base + digits;
    if (String(bytes).length === digits)
      return { text: frameOf(role, items, String(bytes)), bytes };
  }
  return { text: frameOf(role, items, "0"), bytes: base + 1 };
};

const prefixWithin = (text: string, maxBytes: number): string => {
  let low = 0;
  let high = text.length;
  while (low < high) {
    const mid = Math.ceil((low + high) / 2);
    if (byteLength(text.slice(0, mid)) <= maxBytes) low = mid;
    else high = mid - 1;
  }
  return text.slice(0, low);
};

const slotsOf = (
  role: GuidelineRoleInput,
  rows: ReadonlyArray<RoleGuidelineRow>,
  repo: ReadonlyArray<RepoSection>,
): Array<Slot> => {
  const base = role.base !== null && role.base !== role.slug ? role.base : null;
  const all = role.slug === ALL_ROLES;
  const slots: Array<Slot> = [];
  for (const layer of LAYERS) {
    const applies = [
      ...(all ? [] : [ALL_ROLES]),
      ...(base === null || all ? [] : [base]),
      role.slug,
    ];
    for (const target of applies) {
      const inherited = target === base;
      if (layer === "repo") {
        const found = repo.find((section) => section.slug === target);
        const text = found?.status === "ok" ? (found.text?.trim() ?? "") : "";
        slots.push({
          layer,
          applies: target,
          inherited,
          path: rolePath(target),
          status:
            found?.status === "ok"
              ? text === ""
                ? "missing"
                : "ok"
              : (found?.status ?? "missing"),
          text: text === "" ? null : text,
          revision: 0,
        });
        continue;
      }
      const row = rows.find((candidate) => candidate.layer === layer && candidate.slug === target);
      const text = row === undefined ? "" : row.text.trim();
      slots.push({
        layer,
        applies: target,
        inherited,
        path: null,
        status: text === "" ? "missing" : "ok",
        text: text === "" ? null : text,
        revision: row?.revision ?? 0,
      });
    }
  }
  return slots;
};

/** Pure: order, dedup, escaping, framing and the byte budget; the same input always renders the same bytes. */
export const renderRoleGuidelines = (input: {
  readonly role: GuidelineRoleInput;
  readonly rows: ReadonlyArray<RoleGuidelineRow>;
  readonly repo: ReadonlyArray<RepoSection>;
}): RenderedGuidelines => {
  const slots = slotsOf(input.role, input.rows, input.repo);
  const seen = new Set<string>();
  for (const slot of slots) {
    if (slot.status !== "ok" || slot.text === null) continue;
    const hash = sha256(slot.text);
    if (seen.has(hash)) slot.status = "duplicate";
    else seen.add(hash);
  }
  let items: Array<Item> = slots
    .filter((slot) => slot.status === "ok")
    .map((slot) => ({ kind: "section" as const, slot, body: escapeTags(slot.text ?? "") }));
  const sectionCount = () => items.filter((item) => item.kind === "section").length;
  const role = input.role.slug;
  while (items.length > 0 && finalize(role, items).bytes > GUIDELINES_MAX_BYTES) {
    const index = items.findIndex((item) => item.kind === "section");
    const item = items[index];
    if (item === undefined || item.kind !== "section") break;
    if (sectionCount() > 1) {
      item.slot.status = "dropped";
      items = items.map((candidate, at) =>
        at === index
          ? {
              kind: "marker" as const,
              line: `[omitted: ${sourceLabel(item.slot)} (${byteLength(item.slot.text ?? "")} bytes), over the role-guidelines budget]`,
            }
          : candidate,
      );
      continue;
    }
    const marker = `[truncated: ${sourceLabel(item.slot)}]`;
    const withBody = (body: string): Array<Item> =>
      items.map((candidate) => (candidate === item ? { ...item, body } : candidate));
    const room = GUIDELINES_MAX_BYTES - finalize(role, withBody(marker)).bytes - 1;
    const cut = prefixWithin(item.body, Math.max(room, 0));
    const lastBreak = cut.lastIndexOf("\n");
    const kept = item.body.length > cut.length && lastBreak >= 0 ? cut.slice(0, lastBreak) : "";
    item.slot.status = "truncated";
    items = withBody(kept === "" ? marker : `${kept}\n${marker}`);
    break;
  }
  const attached = items.some((item) => item.kind === "section");
  const rendered = attached ? finalize(role, items) : { text: "", bytes: 0 };
  const sources = LAYERS.filter((layer) =>
    slots.some(
      (slot) => slot.layer === layer && (slot.status === "ok" || slot.status === "truncated"),
    ),
  );
  const skipped: Array<{ source: GuidelineLayer; status: GuidelineStatus }> = [];
  for (const slot of slots) {
    if (slot.status === "ok" || slot.status === "missing") continue;
    if (!skipped.some((entry) => entry.source === slot.layer && entry.status === slot.status)) {
      skipped.push({ source: slot.layer, status: slot.status });
    }
  }
  const summary: GuidelinesSummary = { bytes: rendered.bytes, sources };
  return {
    text: rendered.text,
    bytes: rendered.bytes,
    sections: slots.map((slot) => ({
      layer: slot.layer,
      applies: slot.applies,
      inherited: slot.inherited,
      path: slot.path,
      status: slot.status,
      bytes: slot.text === null ? 0 : byteLength(slot.text),
      text: slot.text,
      revision: slot.revision,
    })),
    summary,
    revision: slots.reduce((sum, slot) => sum + slot.revision, 0),
    delivery: skipped.length === 0 ? summary : { ...summary, skipped },
  };
};

export interface GuidelinesInput {
  readonly root: string | null;
  readonly cwd: string | null;
  readonly remote?: boolean | undefined;
  readonly rows?: ReadonlyArray<RoleGuidelineRow> | undefined;
}

const sharedOf = (
  rows: ReadonlyArray<RoleGuidelineRow>,
  layer: "global" | "root",
): SharedGuideline => {
  const row = rows.find((candidate) => candidate.layer === layer && candidate.slug === ALL_ROLES);
  return row === undefined
    ? { bytes: 0, revision: 0 }
    : { bytes: byteLength(row.text), revision: row.revision };
};

/** One DB read and one read per distinct repo file, shared by every role rendered against it. */
export const guidelineContext = Effect.fn("OrchGuidelines.context")(function* (
  input: GuidelinesInput,
) {
  const store = yield* OrchStore;
  const rows = input.rows ?? (yield* store.listRoleGuidelines(input.root));
  const repoOf = Effect.fn("OrchGuidelines.repo")(function* (slug: string) {
    if (input.remote === true) return repoSection(slug, "remote");
    if (input.cwd === null) return repoSection(slug, "no_checkout");
    return yield* readRepoGuidelineCached(input.cwd, slug);
  });
  const allRepo = yield* repoOf(ALL_ROLES);
  const sharedRepo: SharedRepoGuideline =
    allRepo.status === "ok" && allRepo.text !== null
      ? { bytes: byteLength(allRepo.text), fingerprint: sha256(allRepo.text).slice(0, 16) }
      : { bytes: 0, fingerprint: allRepo.status };
  return {
    shared: {
      global: sharedOf(rows, "global"),
      root: sharedOf(rows, "root"),
      repo: sharedRepo,
    },
    render: Effect.fn("OrchGuidelines.render")(function* (role: GuidelineRoleInput) {
      const slugs =
        role.slug === ALL_ROLES
          ? [ALL_ROLES]
          : [...new Set([ALL_ROLES, ...(role.base === null ? [] : [role.base]), role.slug])];
      const repo: Array<RepoSection> = [];
      for (const slug of slugs) repo.push(yield* repoOf(slug));
      return renderRoleGuidelines({ role, rows, repo });
    }),
  };
});

/** The guidelines a child of `role` would receive; fails only on a database error. */
export const roleGuidelinesFor = Effect.fn("OrchGuidelines.for")(function* (
  input: GuidelinesInput & { readonly role: GuidelineRoleInput },
) {
  const context = yield* guidelineContext(input);
  return yield* context.render(input.role);
});

const failSafe = <A>(message: string, fallback: A) =>
  Effect.catchCause((cause: Cause.Cause<unknown>) =>
    Cause.hasInterruptsOnly(cause)
      ? Effect.failCause(cause as Cause.Cause<never>)
      : Effect.logWarning(message, { cause: Cause.pretty(cause) }).pipe(Effect.as(fallback)),
  );

/** Null on any failure, so a delegation never fails because of guidelines. */
export const roleGuidelinesOrNull = (input: Parameters<typeof roleGuidelinesFor>[0]) =>
  roleGuidelinesFor(input).pipe(
    failSafe("Could not load role guidelines; delegating without them.", null),
  );

export interface GuidelineSummaries {
  readonly bySlug: ReadonlyMap<string, RoleGuidelinesState>;
  readonly shared: {
    readonly global: SharedGuideline;
    readonly root: SharedGuideline;
    readonly repo: SharedRepoGuideline;
  };
}

const NO_SUMMARIES: GuidelineSummaries = {
  bySlug: new Map(),
  shared: {
    global: { bytes: 0, revision: 0 },
    root: { bytes: 0, revision: 0 },
    repo: { bytes: 0, fingerprint: null },
  },
};

/** Sizes and sources only, never bodies; an error yields empty summaries. */
export const guidelineSummaries = Effect.fn("OrchGuidelines.summaries")(
  function* (input: GuidelinesInput & { readonly roles: ReadonlyArray<GuidelineRoleInput> }) {
    const context = yield* guidelineContext(input);
    const bySlug = new Map<string, RoleGuidelinesState>();
    for (const role of input.roles) {
      const { summary, revision } = yield* context.render(role);
      bySlug.set(role.slug, { ...summary, revision });
    }
    return { bySlug, shared: context.shared } satisfies GuidelineSummaries;
  },
  failSafe("Could not summarise role guidelines.", NO_SUMMARIES),
);

/** Every slot, as the owner's preview shows it, with the exact text a child would get. */
export const roleGuidelinesPreview = Effect.fn("OrchGuidelines.preview")(function* (
  input: GuidelinesInput & { readonly role: GuidelineRoleInput },
) {
  const rendered = yield* roleGuidelinesFor(input);
  return {
    slug: input.role.slug,
    checkoutRoot: input.cwd,
    sections: rendered.sections,
    rendered: rendered.text,
    bytes: rendered.bytes,
    approxTokens: Math.ceil(rendered.bytes / 4),
    budget: GUIDELINES_MAX_BYTES,
    defaultText: defaultRoleGuideline(input.role.slug),
  } satisfies RoleGuidelinesPreview;
});

/** Trailing whitespace goes; null means the text is empty and the row becomes a tombstone. */
export const checkGuidelineText = (
  text: string,
):
  | { readonly ok: true; readonly text: string | null }
  | { readonly ok: false; readonly message: string } => {
  if (text.includes("\u0000")) return { ok: false, message: "Guidelines cannot contain NUL." };
  const trimmed = text.trimEnd();
  if (byteLength(trimmed) > GUIDELINE_ROW_MAX_BYTES) {
    return { ok: false, message: `Guidelines are at most ${GUIDELINE_ROW_MAX_BYTES} bytes.` };
  }
  return { ok: true, text: trimmed.trim() === "" ? null : trimmed };
};
