import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";

import { render } from "../../../../test/render";
import type { RoleConfigView, RootRoles } from "../wire";
import { RolesView } from "./RolesView";

const ENVIRONMENT = "environment-group" as EnvironmentId;
const checkedAt = "2026-12-04T09:00:00.000Z";

const state = vi.hoisted(() => ({ providers: [] as ReadonlyArray<object> }));

vi.mock("~/state/environments", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/environments")>()),
  useEnvironmentProviders: () => new Map([["environment-group", state.providers]]),
}));

vi.mock("~/hooks/useNowMinute", () => ({ useNowMinute: () => "2026-12-04T12:00" }));

vi.mock("~/state/session", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/session")>()),
  useEnvironmentScope: () => true,
}));

const provider = (instanceId: string, driver: string, displayName: string) => ({
  instanceId,
  driver,
  displayName,
  enabled: true,
  installed: true,
  version: null,
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt,
  models: [
    {
      slug: "gpt-6.2-sol",
      name: "GPT 6.2 Sol",
      isCustom: false,
      capabilities: {
        optionDescriptors: [
          {
            id: "effort",
            label: "Effort",
            type: "select",
            role: "reasoning",
            options: [
              { id: "low", label: "Low" },
              { id: "high", label: "High" },
            ],
            currentValue: "low",
          },
        ],
      },
    },
  ],
  slashCommands: [],
  skills: [],
});

const entry = (providerInstanceId: string) => ({ providerInstanceId, model: "gpt-6.2-sol" });

const role = (slug: string, label: string, over: Partial<RoleConfigView> = {}): RoleConfigView => {
  const chain = over.chain ?? [];
  return {
    slug,
    label,
    kind: "core",
    glyph: "hammer",
    tint: "blue",
    inheritsFrom: null,
    upstreamRole: "implementation",
    chain,
    effectiveChain: chain.map((row) => ({ entry: row, from: slug, inherited: false })),
    overridden: false,
    rootChain: null,
    rootRevision: 3,
    maxConcurrent: null,
    poolName: null,
    canDelegate: false,
    batchCompletions: false,
    sortKey: 0,
    revision: 7,
    guidelines: { bytes: 0, sources: [], revision: 0 },
    ...over,
  };
};

const IMPLEMENTER = role("implementer", "Implementer", { chain: [entry("claude")] });
const FANOUT = role("fanout-orchestrator", "Fan-out", {
  kind: "preset",
  glyph: "rocket",
  tint: "rose",
  canDelegate: true,
  batchCompletions: true,
  ownedBy: null,
  sortKey: 1,
  chain: [entry("claude")],
});
const WORKER = role("mechanical-implementer", "Fan-out Worker", {
  kind: "preset",
  glyph: "wrench",
  tint: "rose",
  ownedBy: "fanout-orchestrator",
  sortKey: 2,
  chain: [entry("codex")],
});

const data = (roles: ReadonlyArray<RoleConfigView>): RootRoles => ({
  roles,
  routes: {},
  cooldowns: [],
  shared: { global: { bytes: 0, revision: 0 }, root: { bytes: 0, revision: 0 } },
});

let sequence = 0;

const open = async (
  roles: ReadonlyArray<RoleConfigView> = [IMPLEMENTER, FANOUT, WORKER],
  ready = "Fan-out",
) => {
  state.providers = [
    provider("claude", "claudeAgent", "Claude"),
    provider("codex", "codex", "Codex"),
  ];
  const ref = scopeThreadRef(ENVIRONMENT, `root-group-${sequence++}` as ThreadId);
  const screen = await render(
    <RolesView environmentId={ENVIRONMENT} root={ref} data={data(roles)} onChanged={() => {}} />,
  );
  await userEvent.click(page.getByRole("button", { name: /^Specialized & custom roles/ }));
  await expect.element(page.getByRole("article", { name: ready, exact: true })).toBeVisible();
  return screen;
};

const section = (name: string) => page.getByRole("region", { name, exact: true });

describe("RoleGroupCard", () => {
  it("renders one Fan-out card with an orchestrator and a worker section", async () => {
    await using _screen = await open();
    const card = page.getByRole("article", { name: "Fan-out", exact: true });
    await expect.element(card.getByRole("region", { name: "Fan-out orchestrator" })).toBeVisible();
    await expect.element(card.getByRole("region", { name: "Fan-out worker" })).toBeVisible();
    await expect.element(card.getByRole("heading", { name: "Orchestrator" })).toBeVisible();
    await expect.element(card.getByRole("heading", { name: "Worker" })).toBeVisible();
    await expect.element(card.getByText("delegates · batches")).toBeVisible();
    await expect.element(card.getByRole("button", { name: "Move Fan-out up" })).toBeVisible();
  });

  it("gives each part its own chain, fallback, limits, guidelines and effort controls", async () => {
    await using _screen = await open();
    const orchestrator = section("Fan-out orchestrator");
    const worker = section("Fan-out worker");
    await expect.element(orchestrator.getByText("Claude")).toBeVisible();
    await expect.element(worker.getByText("Codex")).toBeVisible();
    await expect.element(orchestrator.getByText("Codex")).not.toBeInTheDocument();
    await expect.element(worker.getByText("Claude")).not.toBeInTheDocument();
    for (const [part, name] of [
      [orchestrator, "Fan-out orchestrator"],
      [worker, "Fan-out worker"],
    ] as const) {
      await expect
        .element(part.getByRole("button", { name: `Add fallback to ${name}` }))
        .toBeVisible();
      await expect.element(part.getByRole("button", { name: `Limits for ${name}` })).toBeVisible();
      await expect
        .element(part.getByRole("button", { name: `Guidelines for ${name}` }))
        .toBeVisible();
      await expect
        .element(part.getByRole("button", { name: /^Reasoning effort for Primary/ }))
        .toBeVisible();
    }
    await userEvent.click(page.getByRole("button", { name: "Limits for Fan-out worker" }));
    await expect.element(worker.getByLabelText("Max concurrent")).toBeVisible();
    await expect.element(orchestrator.getByLabelText("Max concurrent")).not.toBeInTheDocument();
  });

  it("hides the delegate and batch switches but keeps concurrency and pool limits", async () => {
    await using _screen = await open();
    for (const name of ["Fan-out orchestrator", "Fan-out worker"]) {
      await userEvent.click(page.getByRole("button", { name: `Limits for ${name}` }));
      const part = section(name);
      await expect.element(part.getByLabelText("Max concurrent")).toBeVisible();
      await expect.element(part.getByLabelText("Pool name")).toBeVisible();
      await expect
        .element(part.getByRole("switch", { name: /^Can delegate/ }))
        .not.toBeInTheDocument();
      await expect
        .element(part.getByRole("switch", { name: /^Batch child completions/ }))
        .not.toBeInTheDocument();
    }
  });

  it("keeps the delegate switch on a regular role card", async () => {
    await using _screen = await open();
    await userEvent.click(page.getByRole("button", { name: "Limits for Implementer" }));
    await expect
      .element(page.getByRole("switch", { name: "Can delegate, Implementer" }))
      .toBeVisible();
  });

  it("renders no standalone Fan-out Worker card in the roles view", async () => {
    await using _screen = await open();
    const labels = [...document.querySelectorAll("article")].map((node) =>
      node.getAttribute("aria-label"),
    );
    expect(labels).toEqual(["All roles", "Implementer", "Fan-out"]);
    expect(document.querySelectorAll("[data-umcode-group]")).toHaveLength(1);
    await expect
      .element(page.getByRole("button", { name: /^Specialized & custom roles \(1\)$/ }))
      .toBeVisible();
  });

  it("falls back to a standalone card when the owner is missing", async () => {
    await using _screen = await open([IMPLEMENTER, WORKER], "Fan-out Worker");
    const labels = [...document.querySelectorAll("article")].map((node) =>
      node.getAttribute("aria-label"),
    );
    expect(labels).toEqual(["All roles", "Implementer", "Fan-out Worker"]);
    await page.getByRole("button", { name: "Limits for Fan-out Worker" }).click();
    const card = page.getByRole("article", { name: "Fan-out Worker" });
    await expect.element(card.getByRole("spinbutton", { name: "Max concurrent" })).toBeVisible();
    await expect.element(card.getByRole("textbox", { name: "Pool name" })).toBeVisible();
    expect(card.element().querySelectorAll('[role="switch"]')).toHaveLength(0);
  });
});
