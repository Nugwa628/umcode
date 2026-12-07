import { describe, expect, it } from "@effect/vitest";
import type { ProviderOptionDescriptor } from "@t3tools/contracts";

import { fakeProvider } from "../testkit.ts";
import {
  antigravitySuffixedModel,
  effortOptionValue,
  reasoningSelectDescriptor,
} from "./modelMatch.ts";

const select = (id: string, extra: object = {}) =>
  ({
    id,
    label: id,
    type: "select",
    options: [
      { id: "low", label: "Low" },
      { id: "high", label: "High" },
    ],
    ...extra,
  }) as ProviderOptionDescriptor;

describe("reasoningSelectDescriptor", () => {
  it.each([
    "effort",
    "reasoningEffort",
    "variant",
    "thought_level",
    "thinking",
    "reasoning_effort",
  ])("finds a %s select without a reasoning role", (id) => {
    expect(
      reasoningSelectDescriptor([select("agent_mode", { role: "mode" }), select(id)])?.id,
    ).toBe(id);
  });

  it("prefers the agent-marked select, and skips booleans and unrelated selects", () => {
    expect(
      reasoningSelectDescriptor([select("effort"), select("custom", { role: "reasoning" })])?.id,
    ).toBe("custom");
    expect(
      reasoningSelectDescriptor([
        { id: "effort", label: "Effort", type: "boolean" } as ProviderOptionDescriptor,
        select("model"),
      ]),
    ).toBeUndefined();
    expect(reasoningSelectDescriptor(undefined)).toBeUndefined();
  });
});

describe("effortOptionValue", () => {
  it.each(["effort", "reasoningEffort", "variant", "thought_level", "thinking_level"])(
    "reads the level from a %s option",
    (id) => {
      expect(
        effortOptionValue([
          { id: "fast", value: true },
          { id, value: "max" },
        ]),
      ).toBe("max");
    },
  );

  it("prefers a known id over a name match, falls back to the name and stringifies numbers", () => {
    expect(
      effortOptionValue([
        { id: "extra_effort", value: "low" },
        { id: "effort", value: "high" },
      ]),
    ).toBe("high");
    expect(effortOptionValue([{ id: "my_thinking_budget", value: 8192 }])).toBe("8192");
    expect(effortOptionValue([{ id: "fast", value: true }])).toBeNull();
    expect(effortOptionValue(undefined)).toBeNull();
  });
});

describe("antigravitySuffixedModel", () => {
  it("splits a suffixed id by the model's thought_level select, marked or not", () => {
    for (const descriptor of [select("thought_level"), select("thinking", { role: "reasoning" })]) {
      const provider = fakeProvider({
        instanceId: "antigravity",
        driver: "antigravity",
        models: [{ slug: "gemini-3-pro", capabilities: { optionDescriptors: [descriptor] } }],
      });
      expect(antigravitySuffixedModel(provider, "gemini-3-pro-high")).toEqual({
        model: "gemini-3-pro",
        thinking: { id: descriptor.id, value: "high" },
      });
      expect(antigravitySuffixedModel(provider, "gemini-3-pro-medium")).toBeUndefined();
    }
  });
});
