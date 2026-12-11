import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { PlanToolkit } from "../fork/orchestration/planTool.ts";
import { advertisedJsonSchema } from "./advertisedJsonSchema.ts";
import * as McpToolExposure from "./McpToolExposure.ts";

const { MAX_PROXY_SCHEMA_BYTES } = McpToolExposure;
const TRUNCATED = " (description truncated; inputSchema complete)";

const bytes = (value: unknown) => Buffer.byteLength(JSON.stringify(value), "utf8");

const planTool = PlanToolkit.tools.t3_orch_plan;
const planSearchable: McpToolExposure.SearchableTool = {
  name: planTool.name,
  description: planTool.description ?? "",
  inputSchema: advertisedJsonSchema(planTool),
};

const delegateTool: McpToolExposure.SearchableTool = {
  name: "t3_orch_delegate",
  description: "Delegate a task to a child thread.",
  inputSchema: { type: "object", properties: { task: { type: "string" } }, required: ["task"] },
};

const fixture = (name: string, descriptionBytes: number, schemaBytes: number) => ({
  name,
  description: `${name} ${"d".repeat(descriptionBytes)}`,
  inputSchema: {
    type: "object",
    properties: { pad: { type: "string", description: "s".repeat(schemaBytes) } },
  },
});

const search = (
  tools: ReadonlyArray<McpToolExposure.SearchableTool>,
  query: string,
  mode: "deferred-proxy" | "deferred" = "deferred-proxy",
) =>
  McpToolExposure.make(
    () => tools,
    () => Effect.void,
  ).search("session", query, { mode });

const oversized: McpToolExposure.SearchableTool = {
  name: "oversized_tool",
  description: `oversized_tool ${"d".repeat(MAX_PROXY_SCHEMA_BYTES)}`,
  inputSchema: { type: "object", properties: { task: { type: "string" } } },
};

it.effect("the real t3_orch_plan registration fits the proxy budget uncut", () =>
  Effect.sync(() => {
    expect(bytes({ tools: [planSearchable] })).toBeLessThanOrEqual(MAX_PROXY_SCHEMA_BYTES);
    expect(Buffer.byteLength(planSearchable.description, "utf8")).toBeLessThanOrEqual(2_000);
  }),
);

it.effect("tool_search for t3_orch_plan returns the complete schema and uncut description", () =>
  Effect.gen(function* () {
    const [result, ...rest] = yield* search([planSearchable, delegateTool], "t3_orch_plan");

    expect(rest).toEqual([]);
    expect(result?.name).toBe("t3_orch_plan");
    expect(result?.inputSchema).toEqual(advertisedJsonSchema(planTool));
    expect(result?.description).toBe(planSearchable.description);
    expect(result?.description.endsWith(TRUNCATED)).toBe(false);
    expect(bytes({ tools: [result] })).toBeLessThanOrEqual(MAX_PROXY_SCHEMA_BYTES);
  }),
);

it.effect("an exact match with an oversized description is truncated but keeps its schema", () =>
  Effect.gen(function* () {
    const [result, ...rest] = yield* search([oversized, delegateTool], "oversized_tool");

    expect(rest).toEqual([]);
    expect(result?.name).toBe("oversized_tool");
    expect(result?.inputSchema).toEqual(oversized.inputSchema);
    expect(result?.description.endsWith(TRUNCATED)).toBe(true);
    expect(oversized.description.startsWith(result!.description.replace(TRUNCATED, ""))).toBe(true);
    expect(bytes({ tools: [result] })).toBeLessThanOrEqual(MAX_PROXY_SCHEMA_BYTES);
  }),
);

it.effect("an exact match that fits is emitted uncut", () =>
  Effect.gen(function* () {
    const results = yield* search([planSearchable, delegateTool], "t3_orch_delegate");

    expect(results[0]).toEqual(delegateTool);
  }),
);

it.effect("a multi-term query gives the exact match its full schema and lists it first", () =>
  Effect.gen(function* () {
    const related = fixture("t3_orch_plan_notes", 20, 20);
    const smallPlan = fixture("t3_orch_plan", 20, 20);
    const results = yield* search(
      [related, smallPlan, delegateTool],
      "plan t3_orch_plan t3_orch_delegate",
    );

    expect(
      results
        .map((tool) => tool.name)
        .slice(0, 2)
        .toSorted(),
    ).toEqual(["t3_orch_delegate", "t3_orch_plan"]);
    expect(results.find((tool) => tool.name === "t3_orch_plan")?.inputSchema).toEqual(
      smallPlan.inputSchema,
    );
    expect(results.find((tool) => tool.name === "t3_orch_delegate")?.inputSchema).toEqual(
      delegateTool.inputSchema,
    );
    expect(results.at(-1)?.name).toBe("t3_orch_plan_notes");
  }),
);

it.effect("a multi-term query over real tools never exceeds the proxy budget", () =>
  Effect.gen(function* () {
    const results = yield* search([planSearchable, delegateTool], "t3_orch_plan t3_orch_delegate");

    expect(bytes({ tools: results })).toBeLessThanOrEqual(MAX_PROXY_SCHEMA_BYTES);
    expect(results.map((tool) => tool.name)).toContain("t3_orch_plan");
    expect(results.length).toBeLessThanOrEqual(2);
  }),
);

it.effect("a multi-term query degrades later exact matches to compact entries within budget", () =>
  Effect.gen(function* () {
    const first = fixture("alpha_tool", 50, 5_000);
    const second = fixture("beta_tool", 50, 5_000);
    const results = yield* search([first, second], "alpha_tool beta_tool");

    expect(results.map((tool) => tool.name).toSorted()).toEqual(["alpha_tool", "beta_tool"]);
    expect(bytes({ tools: results })).toBeLessThanOrEqual(MAX_PROXY_SCHEMA_BYTES);
    expect(results.filter((tool) => tool.inputSchema !== undefined)).toHaveLength(1);
    expect(results.every((tool) => !tool.description.includes("description truncated"))).toBe(true);
  }),
);

it.effect("non-exact matches follow exact ones while they fit", () =>
  Effect.gen(function* () {
    const related = fixture("t3_orch_plan_notes", 20, 20);
    const results = yield* search([related, delegateTool], "t3_orch_delegate t3_orch");

    expect(results.map((tool) => tool.name)).toEqual(["t3_orch_delegate", "t3_orch_plan_notes"]);
    expect(results[1]?.inputSchema).toEqual(related.inputSchema);
  }),
);

it.effect("an exact match sorts ahead of better-scoring partial matches", () =>
  Effect.gen(function* () {
    const noisy = {
      ...fixture("alpha_beta_gamma", 10, 10),
      description: "alpha beta gamma alpha beta",
    };
    const exact = fixture("gamma", 10, 10);
    const results = yield* search([noisy, exact], "alpha beta gamma");

    expect(results[0]?.name).toBe("gamma");
    expect(results[0]?.inputSchema).toEqual(exact.inputSchema);
  }),
);

it.effect("an exact match keeps its schema even when the schema alone exceeds the budget", () =>
  Effect.gen(function* () {
    const huge = fixture("huge_tool", 100, MAX_PROXY_SCHEMA_BYTES + 500);
    const [result, ...rest] = yield* search([huge], "huge_tool");

    expect(rest).toEqual([]);
    expect(result?.inputSchema).toEqual(huge.inputSchema);
    expect(result?.description).toBe(TRUNCATED.trimStart());
  }),
);

it.effect("a non-exact search still respects the proxy byte budget", () =>
  Effect.gen(function* () {
    const tools = Array.from({ length: 6 }, (_, index) => fixture(`widget_${index}`, 100, 2_000));
    const results = yield* search(tools, "widget");

    expect(results.length).toBeGreaterThan(0);
    expect(bytes({ tools: results })).toBeLessThanOrEqual(MAX_PROXY_SCHEMA_BYTES);
    expect(results.some((tool) => tool.inputSchema !== undefined)).toBe(true);
    expect(results.some((tool) => tool.inputSchema === undefined)).toBe(true);
    expect(results.every((tool) => !tool.description.includes("description truncated"))).toBe(true);
  }),
);

it.effect("dynamic mode lists names and descriptions only", () =>
  Effect.gen(function* () {
    const results = yield* search([planSearchable], "t3_orch_plan", "deferred");

    expect(results).toEqual([{ name: "t3_orch_plan", description: planSearchable.description }]);
  }),
);
