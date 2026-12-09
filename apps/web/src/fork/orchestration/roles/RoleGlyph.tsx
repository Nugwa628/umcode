/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import {
  BookOpen,
  Bot,
  BrainCircuit,
  Bug,
  Database,
  FileSearch,
  FlaskConical,
  Hammer,
  type LucideIcon,
  type LucideProps,
  Palette,
  PencilRuler,
  Rocket,
  ScanEye,
  ShieldCheck,
  Telescope,
  Terminal,
  UsersRound,
  Wrench,
} from "lucide-react";
import { forwardRef } from "react";

import { cn } from "~/lib/utils";
import type { RoleGlyphKey, RoleTintKey, RoleView } from "./catalog";

export const ROLE_GLYPH_ICON = {
  hammer: Hammer,
  "pencil-ruler": PencilRuler,
  "scan-eye": ScanEye,
  "brain-circuit": BrainCircuit,
  "file-search": FileSearch,
  telescope: Telescope,
  "flask-conical": FlaskConical,
  "users-round": UsersRound,
  bot: Bot,
  wrench: Wrench,
  "shield-check": ShieldCheck,
  "book-open": BookOpen,
  bug: Bug,
  rocket: Rocket,
  palette: Palette,
  database: Database,
  terminal: Terminal,
} as const satisfies Record<RoleGlyphKey, LucideIcon>;

export const ROLE_TINT_COLOR = {
  blue: "var(--umcode-role-blue)",
  violet: "var(--umcode-role-violet)",
  amber: "var(--umcode-role-amber)",
  indigo: "var(--umcode-role-indigo)",
  orange: "var(--umcode-role-orange)",
  cyan: "var(--umcode-role-cyan)",
  emerald: "var(--umcode-role-emerald)",
  slate: "var(--umcode-role-slate)",
  rose: "var(--umcode-role-rose)",
  lime: "var(--umcode-role-lime)",
} as const satisfies Record<RoleTintKey, string>;

type GlyphRole = Pick<RoleView, "slug" | "label" | "glyph" | "tint">;

const cache = new Map<string, LucideIcon>();

/** A stable icon component for the role, tinted from the static map; a missing role is the neutral bot. */
export function roleIconFor(role: GlyphRole | null): LucideIcon {
  const key = role === null ? "none" : `${role.slug}:${role.glyph}:${role.tint}`;
  const cached = cache.get(key);
  if (cached !== undefined) return cached;
  const Icon = role === null ? ROLE_GLYPH_ICON.bot : ROLE_GLYPH_ICON[role.glyph];
  const wrapped = forwardRef<SVGSVGElement, LucideProps>((props, ref) => (
    <Icon
      role="img"
      aria-label={role?.label ?? "Agent"}
      data-role={role?.slug ?? "unassigned"}
      {...props}
      ref={ref}
      style={{ ...props.style, ...(role === null ? {} : { color: ROLE_TINT_COLOR[role.tint] }) }}
    />
  ));
  wrapped.displayName = `RoleIcon(${key})`;
  cache.set(key, wrapped);
  return wrapped;
}

const STATUS_DOT: Record<string, string> = {
  starting: "bg-info",
  working: "bg-info",
  waiting: "bg-warning",
  input: "bg-purple-500",
  completed: "bg-success",
  failed: "bg-destructive",
};

export const statusDotClass = (status: string) => STATUS_DOT[status] ?? "bg-muted-foreground/45";

/** The role's glyph with a status dot on its corner; the glyph, not a provider logo, is the identity. */
export function RoleGlyph({
  role,
  status,
  className,
}: {
  readonly role: GlyphRole | null;
  readonly status?: string;
  readonly className?: string;
}) {
  const Icon = role === null ? ROLE_GLYPH_ICON.bot : ROLE_GLYPH_ICON[role.glyph];
  return (
    <span
      className="relative inline-flex size-4 shrink-0 items-center justify-center"
      aria-label={`${role?.label ?? "Agent"}${status === undefined ? "" : `, ${status}`}`}
      role="img"
      data-role={role?.slug ?? "unassigned"}
    >
      <Icon
        aria-hidden
        className={cn("size-4 shrink-0", role === null && "text-muted-foreground", className)}
        style={role === null ? undefined : { color: ROLE_TINT_COLOR[role.tint] }}
      />
      {status === undefined ? null : (
        <span
          className={cn(
            "absolute -right-1 -bottom-1 size-2 rounded-full border-2 border-card",
            statusDotClass(status),
          )}
          aria-hidden="true"
        />
      )}
    </span>
  );
}
