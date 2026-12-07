import type { ProviderOptionDescriptor, ServerProvider } from "@t3tools/contracts";

import type { RoleOption } from "../wire.ts";

// Same ids as REASONING_EFFORT_OPTION_IDS plus "thinking" in @t3tools/client-runtime; the server does not depend on that package.
const REASONING_OPTION_IDS: ReadonlyArray<string> = [
  "reasoningEffort",
  "effort",
  "reasoning",
  "variant",
  "reasoning_effort",
  "thinking_level",
  "thought_level",
  "thinking",
];

type SelectDescriptor = Extract<ProviderOptionDescriptor, { type: "select" }>;

/** The model's reasoning select: one its agent marked `role: "reasoning"`, else a known effort id. */
export const reasoningSelectDescriptor = (
  descriptors: ReadonlyArray<ProviderOptionDescriptor> | undefined,
): SelectDescriptor | undefined => {
  const selects = descriptors?.filter(
    (descriptor): descriptor is SelectDescriptor => descriptor.type === "select",
  );
  return (
    selects?.find((descriptor) => descriptor.role === "reasoning") ??
    selects?.find((descriptor) => REASONING_OPTION_IDS.includes(descriptor.id))
  );
};

/** The raw effort a chain entry's options carry, by known reasoning id first and then by name. */
export const effortOptionValue = (
  options: ReadonlyArray<RoleOption> | undefined,
): string | null => {
  const found =
    REASONING_OPTION_IDS.map((id) => options?.find((option) => option.id === id)).find(
      (option) => option !== undefined,
    ) ?? options?.find((option) => /effort|reasoning|thinking|thought/i.test(option.id));
  return found === undefined ? null : String(found.value);
};

// Mirrors the module-private `advertisedModel` and `antigravitySuffixedModel` in OrchestratorMcpService.ts; mcp.test.ts pins routing to upstream's own launch.
export const advertisedModel = (provider: ServerProvider, model: string) =>
  provider.models.find((candidate) => candidate.slug === model) ??
  provider.models.find((candidate) =>
    candidate.aliases?.some((alias) => alias.toLowerCase() === model.toLowerCase()),
  );

export const antigravitySuffixedModel = (provider: ServerProvider, model: string) => {
  if (provider.driver !== "antigravity" || advertisedModel(provider, model)) return undefined;
  const separator = model.lastIndexOf("-");
  if (separator === -1) return undefined;
  const family = model.slice(0, separator);
  const value = model.slice(separator + 1);
  const thinking = reasoningSelectDescriptor(
    provider.models.find((candidate) => candidate.slug === family)?.capabilities?.optionDescriptors,
  );
  if (thinking?.options.some((choice) => choice.id === value)) {
    return { model: family, thinking: { id: thinking.id, value } };
  }
  return undefined;
};

/** The slug a cooldown, a usage window and a route record match on. */
export const canonicalModel = (provider: ServerProvider, model: string): string =>
  antigravitySuffixedModel(provider, model)?.model ??
  advertisedModel(provider, model)?.slug ??
  model;

/** Failed targets and cooldowns match a candidate by catalog slug, however either was spelled. */
export const sameModel = (provider: ServerProvider, recorded: string, canonical: string): boolean =>
  recorded === canonical || canonicalModel(provider, recorded) === canonical;
