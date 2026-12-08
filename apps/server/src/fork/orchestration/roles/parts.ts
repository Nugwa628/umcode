export interface RolePartLike {
  readonly slug: string;
  readonly ownedBy: string | null;
}

/** The worker parts a role owns; a role with any is an owner (fan-out). */
export const ownedParts = <T extends RolePartLike>(
  roles: ReadonlyArray<T>,
  slug: string,
): ReadonlyArray<T> => roles.filter((role) => role.ownedBy === slug);

/** Free roles are visible to everyone; a worker part only to its owner. */
export const visibleTo =
  (callerRoleSlug: string | null) =>
  <T extends RolePartLike>(row: T): boolean =>
    row.ownedBy === null || row.ownedBy === callerRoleSlug;

export const partLaunchRefusal = (input: {
  readonly callerRoleSlug: string | null;
  readonly target: RolePartLike;
  readonly roles: ReadonlyArray<RolePartLike>;
  readonly childDepth: number;
  readonly maxDepth: number;
}): string | null => {
  const { callerRoleSlug, target, childDepth, maxDepth } = input;
  if (target.ownedBy !== null && callerRoleSlug !== target.ownedBy) {
    return `\`${target.slug}\` is the worker part of \`${target.ownedBy}\`; only a ${target.ownedBy} launches it. Delegate \`${target.ownedBy}\` with the recipe, the files (or a search that finds them) and the check; it runs the workers and wakes you once.`;
  }
  const workers = ownedParts(input.roles, target.slug);
  if (workers.length === 0) return null;
  if (callerRoleSlug === target.slug) {
    return `You are a fan-out; launch lanes as \`${workers[0]!.slug}\`, not another fan-out.`;
  }
  if (childDepth >= maxDepth) {
    return `\`${target.slug}\` must launch its workers, but a child here is at depth ${childDepth} of ${maxDepth} and cannot delegate. Hand the wave to your parent.`;
  }
  return null;
};
