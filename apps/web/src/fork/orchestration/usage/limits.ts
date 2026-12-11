import type { CooldownView, RoleConfigView } from "../wire";

export interface InstanceRef {
  readonly instanceId: string;
  readonly displayName: string;
  readonly enabled: boolean;
}

export interface OrderedInstances<A extends InstanceRef> {
  readonly enabled: ReadonlyArray<A>;
  readonly disabled: ReadonlyArray<A>;
}

const byName = (a: InstanceRef, b: InstanceRef) =>
  a.displayName.localeCompare(b.displayName) || a.instanceId.localeCompare(b.instanceId);

/** Enabled instances in core chain order first, then the rest by name; disabled ones apart. */
export function orderInstances<A extends InstanceRef>(
  instances: ReadonlyArray<A>,
  roles: ReadonlyArray<RoleConfigView>,
): OrderedInstances<A> {
  const enabled = instances.filter((instance) => instance.enabled);
  const rank = new Map<string, number>();
  for (const role of roles) {
    if (role.kind !== "core") continue;
    for (const { entry } of role.effectiveChain) {
      if (!rank.has(entry.providerInstanceId)) rank.set(entry.providerInstanceId, rank.size);
    }
  }
  const ranked = enabled
    .filter((instance) => rank.has(instance.instanceId))
    .toSorted((a, b) => rank.get(a.instanceId)! - rank.get(b.instanceId)!);
  const rest = enabled.filter((instance) => !rank.has(instance.instanceId)).toSorted(byName);
  return {
    enabled: [...ranked, ...rest],
    disabled: instances.filter((instance) => !instance.enabled).toSorted(byName),
  };
}

export interface UsedBy {
  readonly roleSlug: string;
  readonly label: string;
  readonly position: string;
}

const chainPositionLabel = (index: number) => (index === 0 ? "primary" : `fallback ${index}`);

/** The roles whose effective chain sends work to the instance, in role order. */
export function usedByInstance(
  instanceId: string,
  roles: ReadonlyArray<RoleConfigView>,
): ReadonlyArray<UsedBy> {
  return roles.flatMap((role) => {
    const index = role.effectiveChain.findIndex(
      ({ entry }) => entry.providerInstanceId === instanceId && entry.disabled !== true,
    );
    return index < 0
      ? []
      : [{ roleSlug: role.slug, label: role.label, position: chainPositionLabel(index) }];
  });
}

export const usedByText = (usedBy: ReadonlyArray<UsedBy>) =>
  usedBy.map((entry) => `${entry.label} (${entry.position})`).join(", ");

const minutesLeft = (until: string, now: number) =>
  Math.max(1, Math.floor((Date.parse(until) - now) / 60_000));

/** `38m`, `2h 5m`; one minute is the floor so a live cooldown never reads 0. */
export function formatRemaining(until: string, now: number): string {
  const minutes = minutesLeft(until, now);
  if (minutes < 60) return `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  const rest = minutes % 60;
  return rest === 0 ? `${hours}h` : `${hours}h ${rest}m`;
}

export const isLive = (cooldown: CooldownView, now: number) => Date.parse(cooldown.until) > now;

/** Live cooldowns of one instance; `*` model entries cool the whole instance. */
export const cooldownsOf = (
  cooldowns: ReadonlyArray<CooldownView>,
  instanceId: string,
  now: number,
) =>
  cooldowns.filter(
    (cooldown) => cooldown.providerInstanceId === instanceId && isLive(cooldown, now),
  );

/** Live cooldowns that stop `model` on the instance, longest first. */
export const blockingCooldowns = (
  cooldowns: ReadonlyArray<CooldownView>,
  instanceId: string,
  model: string,
  now: number,
): ReadonlyArray<CooldownView> =>
  cooldownsOf(cooldowns, instanceId, now)
    .filter((cooldown) => cooldown.model === model || cooldown.model === "*")
    .toSorted((a, b) => Date.parse(b.until) - Date.parse(a.until));

export function cooldownFor(
  cooldowns: ReadonlyArray<CooldownView>,
  instanceId: string,
  model: string,
  now: number,
): CooldownView | undefined {
  return blockingCooldowns(cooldowns, instanceId, model, now)[0];
}

export const COOLDOWN_REASON_LABEL: Record<CooldownView["reason"], string> = {
  usage_limit: "Usage limit reached",
  rate_limit: "Rate limited",
  capacity: "Provider at capacity",
  owner: "Cooled down by you",
};
