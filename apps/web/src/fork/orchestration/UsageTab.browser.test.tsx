import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";

import { act, render } from "../../../test/render";
import { UsageTab } from "./UsageTab";

const ENVIRONMENT = "environment-usage" as EnvironmentId;
const API = "/api/fork/orchestration";

const state = vi.hoisted(() => ({
  scopes: new Set<string>(["settings:write", "orchestration:operate"]),
  providers: [] as ReadonlyArray<object>,
}));

vi.mock("~/state/environments", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/environments")>()),
  usePrimaryEnvironmentId: () => "environment-usage",
  usePrimaryEnvironment: () => ({ serverConfig: { usageLimitSources: [] } }),
  useEnvironmentProviders: () => new Map([["environment-usage", state.providers]]),
}));

vi.mock("~/hooks/useNowMinute", () => ({ useNowMinute: () => "2026-12-04T12:00" }));

vi.mock("~/state/session", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/session")>()),
  useEnvironmentScope: (_environmentId: string | null, scope: string) => state.scopes.has(scope),
}));

const checkedAt = "2026-12-04T09:00:00.000Z";

const effortDescriptor = {
  id: "effort",
  label: "Effort",
  type: "select",
  role: "reasoning",
  options: [
    { id: "low", label: "Low" },
    { id: "medium", label: "Medium" },
    { id: "high", label: "High" },
  ],
  currentValue: "medium",
};

const DRIVER: Record<string, string> = {
  zeta: "opencode",
  alpha: "pi",
  codex: "codex",
  claude: "claudeAgent",
  cursor: "cursor",
  grok: "grok",
  pi: "kiro",
};

const provider = (instanceId: string, displayName: string, over: object = {}) => ({
  instanceId,
  driver: DRIVER[instanceId] ?? instanceId,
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
      capabilities: { optionDescriptors: [effortDescriptor] },
    },
    { slug: "plain-model", name: "Plain Model", isCustom: false, capabilities: null },
  ],
  slashCommands: [],
  skills: [],
  ...over,
});

const PROVIDERS = [
  provider("zeta", "Zeta agent"),
  provider("codex", "Codex"),
  provider("alpha", "Alpha agent"),
  provider("claude", "Claude", {
    usageLimits: {
      checkedAt,
      windows: [
        {
          id: "five_hour",
          kind: "session",
          label: "Session",
          usedPercent: 40,
          windowDurationMins: 300,
          resetsAt: "2099-01-01T00:00:00.000Z",
        },
      ],
    },
  }),
  provider("cursor", "Cursor"),
  provider("grok", "Grok", { enabled: false, status: "disabled" }),
  provider("pi", "Pi", { enabled: false, status: "disabled" }),
];

const entry = (providerInstanceId: string, model = "gpt-6.2-sol", over: object = {}) => ({
  providerInstanceId,
  model,
  ...over,
});

const effective = (chain: ReadonlyArray<object>, from: string, inherited = false) =>
  chain.map((row) => ({ entry: row, from, inherited }));

const role = (slug: string, label: string, over: Record<string, unknown> = {}) => {
  const chain = (over.chain as ReadonlyArray<object> | undefined) ?? [];
  return {
    slug,
    label,
    kind: "core",
    glyph: "hammer",
    tint: "blue",
    inheritsFrom: null,
    upstreamRole: "implementation",
    chain,
    effectiveChain: effective(chain, slug),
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

const IMPLEMENTER = role("implementer", "Implementer", {
  chain: [entry("claude"), entry("codex")],
});
const SPECCER = role("speccer", "Speccer", { glyph: "pencil-ruler", tint: "violet" });
const REVIEWER = role("reviewer", "Reviewer", {
  glyph: "scan-eye",
  tint: "amber",
  chain: [entry("cursor")],
});
const SPEC_REVIEWER = role("spec-reviewer", "Spec Reviewer", {
  kind: "preset",
  glyph: "file-search",
  tint: "orange",
  inheritsFrom: "reviewer",
  upstreamRole: "review",
  sortKey: 1,
  effectiveChain: effective([entry("cursor")], "reviewer", true),
});
const TESTER = role("tester", "Tester", {
  kind: "preset",
  glyph: "flask-conical",
  tint: "emerald",
  sortKey: 2,
  maxConcurrent: 2,
  poolName: "gpu",
});

const NOW = Date.parse("2026-12-04T12:00:00.000Z");

const slot = (layer: string, applies: string, over: Record<string, unknown> = {}) => ({
  layer,
  applies,
  inherited: false,
  path: null,
  status: "missing",
  bytes: 0,
  text: null,
  revision: 0,
  ...over,
});

const previewOf = (slug: string, sections: ReadonlyArray<object>, over: object = {}) => ({
  slug,
  checkoutRoot: "/work/repo",
  sections,
  rendered: "",
  bytes: 0,
  approxTokens: 0,
  budget: 12288,
  ...over,
});

const emptyPreview = (slug: string) =>
  slug === "_all"
    ? previewOf("*", [slot("global", "*"), slot("root", "*")])
    : previewOf(slug, [
        slot("repo", slug, { path: `.umcode/roles/${slug}.md` }),
        slot("global", "*"),
        slot("global", slug),
        slot("root", "*"),
        slot("root", slug),
      ]);

const cooldown = (providerInstanceId: string, model: string, reason: string, minutes: number) => ({
  providerInstanceId,
  model,
  reason,
  sourceThreadId: null,
  detail: reason === "owner" ? null : "5-hour window used up",
  startedAt: checkedAt,
  until: new Date(NOW + minutes * 60_000).toISOString(),
});

type CooldownRow = ReturnType<typeof cooldown>;

interface Call {
  readonly method: string;
  readonly path: string;
  readonly body: Record<string, unknown> | null;
}

interface Stub {
  roles: ReadonlyArray<object>;
  routes: Record<string, object>;
  cooldowns: ReadonlyArray<object>;
  burn: object | undefined;
  shared: {
    global: { bytes: number; revision: number };
    root: { bytes: number; revision: number };
  };
  previews: Record<string, object>;
  reads: Array<string>;
  calls: Array<Call>;
  responses: Array<{ status: number; body: unknown; gate?: Promise<void> }>;
  eventStreams: Array<ReadableStreamDefaultController<Uint8Array>>;
  legacy?: boolean;
}

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
const sse = () =>
  new Response(
    new ReadableStream<Uint8Array>({
      start(started) {
        started.enqueue(new TextEncoder().encode(`data: ${JSON.stringify({ type: "ready" })}\n\n`));
      },
    }),
    { headers: { "content-type": "text/event-stream" } },
  );

const opsEvents = (stub: Stub) =>
  new Response(
    new ReadableStream<Uint8Array>({
      start(started) {
        stub.eventStreams.push(started);
        started.enqueue(new TextEncoder().encode(`data: ${JSON.stringify({ type: "ready" })}\n\n`));
      },
    }),
    { headers: { "content-type": "text/event-stream" } },
  );

const emitRolesChanged = (stub: Stub) => {
  const frame = new TextEncoder().encode(
    `data: ${JSON.stringify({ type: "changed", sections: ["roles"] })}\n\n`,
  );
  for (const stream of stub.eventStreams) {
    try {
      stream.enqueue(frame);
    } catch {
      // A stream closed by an unmounted view has nothing to read.
    }
  }
};

let current: Stub | undefined;
let installed = false;
const originalFetch = globalThis.fetch;
let sequence = 0;

const mode = (id: string) => ({
  threadId: id,
  enabled: true,
  revision: 5,
  source: "owner",
  maxDepth: 3,
  maxActive: 24,
  quietAfterMs: 540_000,
  scriptsForLeads: true,
  unassignedCanDelegate: false,
});

function install(over: Partial<Stub> = {}): Stub & Disposable {
  const stub: Stub = {
    roles: [IMPLEMENTER, SPECCER, REVIEWER, SPEC_REVIEWER, TESTER],
    routes: {},
    cooldowns: [],
    burn: undefined,
    shared: { global: { bytes: 0, revision: 0 }, root: { bytes: 0, revision: 0 } },
    previews: {},
    reads: [],
    calls: [],
    responses: [],
    eventStreams: [],
    ...over,
  };
  localStorage.clear();
  state.scopes = new Set(["settings:write", "orchestration:operate"]);
  state.providers = PROVIDERS;
  current = stub;
  if (!installed) {
    installed = true;
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const active = current;
      if (active === undefined) return originalFetch(input, init);
      const request = new Request(input, init);
      const url = new URL(request.url);
      if (url.pathname === "/api/fork/fronts/events") return sse();
      if (!url.pathname.startsWith(API)) return new Response("not found", { status: 404 });
      const path = url.pathname.slice(API.length);
      if (/\/ops\/events$/.test(path)) return opsEvents(active);
      if (path === "/modes/events") return sse();
      if (path === "/modes") {
        return json(200, { version: 1, roots: [], members: [], roles: [], truncated: false });
      }
      const ops = /^\/threads\/([^/]+)\/ops$/.exec(path);
      if (ops !== null && request.method === "GET") {
        return json(200, {
          version: 1,
          mode: mode(decodeURIComponent(ops[1]!)),
          summary: { active: 0, activeScripts: 0 },
          tree: [],
          roles: active.legacy
            ? {
                roles: active.roles.map(({ guidelines: _guidelines, ...rest }: any) => rest),
                routes: active.routes,
                cooldowns: active.cooldowns,
              }
            : {
                roles: active.roles,
                routes: active.routes,
                cooldowns: active.cooldowns,
                shared: active.shared,
              },
          ...(active.burn === undefined ? {} : { burn: active.burn }),
        });
      }
      const guideline = /^\/(?:threads\/[^/]+\/)?roles\/([^/]+)\/guidelines$/.exec(path);
      if (guideline !== null && request.method === "GET") {
        active.reads.push(`${path}${url.search}`);
        const slug = guideline[1]!;
        return json(200, {
          version: 1,
          preview: active.previews[slug] ?? emptyPreview(slug),
        });
      }
      const text = request.method === "GET" ? "" : await request.text();
      active.calls.push({
        method: request.method,
        path,
        body: text === "" ? null : (JSON.parse(text) as Record<string, unknown>),
      });
      const queued = active.responses.shift();
      if (queued !== undefined) {
        await queued.gate;
        return json(queued.status, queued.body);
      }
      if (guideline !== null && request.method === "PUT") {
        const saved = String(active.calls.at(-1)?.body?.text ?? "");
        return json(200, { version: 1, revision: saved === "" ? 0 : 9, bytes: saved.length });
      }
      if (request.method === "DELETE" && path.startsWith("/cooldowns/")) {
        const [instanceId, model] = path
          .slice("/cooldowns/".length)
          .split("/")
          .map(decodeURIComponent);
        const kept = active.cooldowns.filter((row) => {
          const { providerInstanceId, model: rowModel } = row as CooldownRow;
          return providerInstanceId !== instanceId || rowModel !== model;
        });
        const removed = active.cooldowns.length - kept.length;
        active.cooldowns = kept;
        return json(200, { version: 1, deleted: removed > 0 });
      }
      if (path.startsWith("/roles/order")) return json(200, { version: 1, ok: true });
      if (request.method === "DELETE") return json(200, { version: 1, deleted: true });
      if (path.startsWith("/cooldowns")) {
        return json(200, { version: 1, cooldown: cooldown("codex", "*", "owner", 15) });
      }
      const override = /^\/threads\/[^/]+\/roles\/([^/]+)$/.exec(path);
      if (override !== null) {
        const chain = (active.calls.at(-1)?.body?.chain ?? null) as ReadonlyArray<object> | null;
        active.roles = active.roles.map((candidate) =>
          (candidate as { slug: string }).slug !== override[1]
            ? candidate
            : {
                ...candidate,
                overridden: chain !== null,
                rootChain: chain,
                rootRevision: 4,
              },
        );
        return json(200, { version: 1, overridden: chain !== null, revision: 4 });
      }
      if (path.includes("/roles/")) return json(200, { version: 1, role: IMPLEMENTER });
      return new Response("not found", { status: 404 });
    }) as typeof fetch;
  }
  return Object.assign(stub, {
    [Symbol.dispose]: () => {
      current = undefined;
    },
  });
}

const mount = async () => {
  const id = `root-usage-${sequence++}`;
  const ref = scopeThreadRef(ENVIRONMENT, id as ThreadId);
  return await render(<UsageTab shown={ref} root={ref} />);
};

const clickButton = async (name: string | RegExp, exact = typeof name === "string") => {
  const button = page.getByRole("button", { name, exact });
  await expect.element(button).toBeVisible();
  await act(() => (button.element() as HTMLElement).click());
};

const sections = () =>
  [...document.querySelectorAll("section[data-umcode-limits-card]")].map((node) =>
    node.getAttribute("aria-label"),
  );

const lastCall = (stub: Stub) => stub.calls.at(-1);

describe("limits view", () => {
  it("orders cards by core chain priority and labels each card's section", async () => {
    using stub = install();
    await using _mounted = await mount();
    await expect.poll(sections).toEqual(["Claude", "Codex", "Cursor", "Alpha agent", "Zeta agent"]);
    expect(stub.calls).toEqual([]);
    const claude = document.querySelector<HTMLElement>(
      "section[data-umcode-limits-card][aria-label='Claude']",
    )!;
    expect(claude.textContent).toContain("Used by: Implementer (primary)");
    const codex = document.querySelector<HTMLElement>(
      "section[data-umcode-limits-card][aria-label='Codex']",
    )!;
    expect(codex.textContent).toContain("Used by: Implementer (fallback 1)");
    const cursor = document.querySelector<HTMLElement>(
      "section[data-umcode-limits-card][aria-label='Cursor']",
    )!;
    expect(cursor.textContent).toContain("Used by: Reviewer (primary), Spec Reviewer (primary)");
    const alpha = document.querySelector<HTMLElement>(
      "section[data-umcode-limits-card][aria-label='Alpha agent']",
    )!;
    expect(alpha.textContent).not.toContain("Used by");
    expect(alpha.textContent).toContain("No limits reported");
    expect(claude.textContent).not.toContain("No limits reported");
    expect(claude.textContent).toContain("Ready");
  });

  it("collapses disabled instances into one expandable line", async () => {
    using _stub = install();
    await using _mounted = await mount();
    await expect.element(page.getByRole("button", { name: "Disabled (2)" })).toBeVisible();
    expect(sections()).not.toContain("Grok");
    await clickButton("Disabled (2)");
    await expect.poll(() => document.body.textContent).toContain("Grok");
    expect(document.body.textContent).toContain("Pi");
  });

  it("shows a cooldown chip per tripped model and clears it through an encoded DELETE", async () => {
    using stub = install({
      cooldowns: [
        cooldown("codex", "*", "usage_limit", 38),
        cooldown("cursor", "gpt/6.2 sol", "owner", 90),
      ],
    });
    await using _mounted = await mount();
    const codex = () =>
      document.querySelector<HTMLElement>("section[data-umcode-limits-card][aria-label='Codex']");
    await expect.poll(() => codex()?.textContent ?? "").toContain("Cooling down · 38m");
    const cursor = document.querySelector<HTMLElement>(
      "section[data-umcode-limits-card][aria-label='Cursor']",
    )!;
    expect(cursor.textContent).toContain("gpt/6.2 sol cooling down · 1h 30m");
    await clickButton(/^Clear cooldown for gpt\/6\.2 sol on cursor$/);
    await expect.poll(() => lastCall(stub)?.path).toBe("/cooldowns/cursor/gpt%2F6.2%20sol");
    expect(lastCall(stub)?.method).toBe("DELETE");
    await clickButton(/^Clear cooldown on codex$/);
    await expect.poll(() => lastCall(stub)?.path).toBe("/cooldowns/codex/*");
  });

  it("lists cooldowns of providers without a card and clears them", async () => {
    using stub = install({
      cooldowns: [
        cooldown("ghost", "*", "usage_limit", 25),
        cooldown("grok", "gpt-6.2-sol", "owner", 10),
        cooldown("codex", "*", "rate_limit", 20),
      ],
    });
    await using _mounted = await mount();
    const other = () =>
      document.querySelector<HTMLElement>("section[aria-label='Other cooldowns']");
    await expect.poll(() => other()?.textContent ?? "").toContain("ghost · All models");
    expect(other()?.textContent).toContain("Grok · gpt-6.2-sol");
    expect(other()?.textContent).not.toContain("Codex");
    await clickButton("Clear cooldown for All models on ghost");
    await expect
      .poll(() => lastCall(stub))
      .toMatchObject({
        method: "DELETE",
        path: "/cooldowns/ghost/*",
      });
    await expect.poll(() => other()?.textContent ?? "").not.toContain("ghost");
    expect(other()?.textContent).toContain("Grok");
  });

  it("renders no Other cooldowns section when every cooldown has a card", async () => {
    using _stub = install({ cooldowns: [cooldown("codex", "*", "rate_limit", 20)] });
    await using _mounted = await mount();
    await expect
      .element(page.getByRole("button", { name: /^Clear cooldown on codex$/ }))
      .toBeVisible();
    expect(document.querySelector("section[aria-label='Other cooldowns']")).toBeNull();
  });

  it("disables Clear without operate access", async () => {
    using _stub = install({ cooldowns: [cooldown("codex", "*", "rate_limit", 20)] });
    state.scopes = new Set();
    await using _mounted = await mount();
    await expect
      .element(page.getByRole("button", { name: /^Clear cooldown on codex$/ }))
      .toBeVisible();
    await expect
      .element(page.getByRole("button", { name: /^Clear cooldown on codex$/ }))
      .toBeDisabled();
  });
});

describe("usage view switch", () => {
  it("remembers the chosen view", async () => {
    using _stub = install();
    {
      await using _first = await mount();
      await expect
        .element(page.getByRole("button", { name: "Limits", pressed: true }))
        .toBeVisible();
      await clickButton("Roles");
      expect(JSON.parse(localStorage.getItem("umcode:orch:usage-view") ?? "null")).toBe("roles");
    }
    await using _second = await mount();
    await expect.element(page.getByRole("button", { name: "Roles", pressed: true })).toBeVisible();
  });
});

const BURN = {
  version: 1,
  computedAt: "2026-12-04T10:00:00.000Z",
  total: { tokens: 1_240_000, unknownThreads: 2, threads: 18 },
  byModel: [
    {
      providerInstanceId: "claude",
      driver: "claude",
      model: "opus-5",
      tokens: 800_000,
      threads: 6,
      unknown: false,
    },
    {
      providerInstanceId: "codex",
      driver: "codex",
      model: "gpt-6.2-sol",
      tokens: 440_000,
      threads: 10,
      unknown: false,
    },
    {
      providerInstanceId: "cursor",
      driver: "cursor",
      model: "composer",
      tokens: 0,
      threads: 2,
      unknown: true,
    },
  ],
  byRole: [
    { roleSlug: null, isRoot: false, tokens: 10_000, threads: 1, unknown: false },
    { roleSlug: "reviewer", isRoot: false, tokens: 300_000, threads: 4, unknown: false },
    { roleSlug: null, isRoot: true, tokens: 90_000, threads: 1, unknown: false },
    { roleSlug: "implementer", isRoot: false, tokens: 840_000, threads: 12, unknown: false },
  ],
  scripts: { tokens: 200_000, unknown: false, threads: 3 },
};

describe("burn view", () => {
  const openBurn = async () => {
    const screen = await mount();
    await clickButton("Burn");
    return screen;
  };

  it("summarises totals and says how many agents report no usage", async () => {
    using _stub = install({ burn: BURN });
    await using _mounted = await openBurn();
    const total = () => document.querySelector("[data-umcode-burn-total]")?.textContent ?? "";
    await expect.poll(total).toContain("1.24M tokens · 18 agents · 3 scripts");
    expect(total()).toContain("(2 agents report no usage)");
  });

  it("lists model rows with unknown usage explained by a tooltip", async () => {
    using _stub = install({ burn: BURN });
    await using _mounted = await openBurn();
    const byModel = () =>
      document.querySelector<HTMLElement>("section[aria-label='By provider and model']");
    await expect.poll(() => byModel()?.textContent ?? "").toContain("opus-5");
    const rows = [...byModel()!.querySelectorAll("[data-umcode-burn-row]")];
    expect(rows.map((row) => row.textContent)).toEqual([
      expect.stringContaining("opus-5"),
      expect.stringContaining("gpt-6.2-sol"),
      expect.stringContaining("composer"),
    ]);
    expect(rows[0]!.textContent).toContain("800k");
    expect(rows[0]!.textContent).toContain("6 agents");
    expect(rows[2]!.textContent).toContain("usage unknown");
    const unknown = page.getByText("usage unknown");
    await userEvent.hover(unknown.element());
    await expect
      .element(page.getByText("cursor does not report token counts for these turns"))
      .toBeVisible();
  });

  it("puts the root coordinator first, roles in catalog order and Unassigned last", async () => {
    using _stub = install({ burn: BURN });
    await using _mounted = await openBurn();
    const byRole = () => document.querySelector<HTMLElement>("section[aria-label='By role']");
    await expect.poll(() => byRole()?.textContent ?? "").toContain("Root coordinator");
    const names = [...byRole()!.querySelectorAll("[data-umcode-burn-row]")].map(
      (row) => row.querySelector("[data-umcode-burn-name]")?.textContent,
    );
    expect(names).toEqual(["Root coordinator", "Implementer", "Reviewer", "Unassigned"]);
  });
});

describe("roles view", () => {
  const openRoles = async (over: Partial<Stub> = {}) => {
    const stub = install(over);
    const screen = await mount();
    await clickButton("Roles");
    await expect.element(page.getByRole("article", { name: "Implementer" })).toBeVisible();
    return { stub, screen };
  };

  const card = (name: string) => page.getByRole("article", { name });

  it("shows core roles expanded and specialized roles collapsed with a count", async () => {
    const { stub, screen } = await openRoles({
      routes: {
        implementer: {
          roleSlug: "implementer",
          via: "implementer",
          entryIndex: 0,
          target: { providerInstanceId: "claude", model: "gpt-6.2-sol", effort: "high" },
          skipped: [],
        },
        reviewer: {
          roleSlug: "reviewer",
          via: "reviewer",
          entryIndex: -1,
          target: null,
          skipped: [
            {
              entry: { providerInstanceId: "cursor", model: "gpt-6.2-sol" },
              from: "reviewer",
              reason: "usage_exhausted",
              until: "2099-01-01T14:20:00.000Z",
            },
          ],
        },
      },
    });
    using _s = stub;
    await using _m = screen;
    await expect.element(card("Speccer")).toBeVisible();
    await expect.element(card("Reviewer")).toBeVisible();
    expect(document.querySelector("[data-umcode-role='tester']")).toBeNull();
    const toggle = page.getByRole("button", { name: /^Specialized & custom roles \(2\)$/ });
    await expect.element(toggle).toHaveAttribute("aria-expanded", "false");
    await act(() => (toggle.element() as HTMLElement).click());
    await expect.element(card("Tester")).toBeVisible();
    const tester = document.querySelector<HTMLElement>("[data-umcode-role='tester']")!;
    expect(tester.textContent).toContain("max 2");
    expect(tester.textContent).toContain("pool: gpu");
    const specReviewer = document.querySelector<HTMLElement>("[data-umcode-role='spec-reviewer']")!;
    expect(specReviewer.textContent).toContain("inherits Reviewer");
    expect(specReviewer.querySelector("[data-chain-inherited='reviewer']")).not.toBeNull();
    const implementer = document.querySelector<HTMLElement>("[data-umcode-role='implementer']")!;
    expect(implementer.querySelector("[data-umcode-route]")?.textContent).toBe(
      "→ Claude gpt-6.2-sol · high",
    );
    const reviewer = document.querySelector<HTMLElement>("[data-umcode-role='reviewer']")!;
    expect(reviewer.querySelector("[data-umcode-route='none']")?.textContent).toContain(
      "No usable target",
    );
    expect(reviewer.textContent).toContain("limit reached · resets");
  });

  it("reads an empty role as inheriting and collapses its limits behind a disclosure", async () => {
    const { stub, screen } = await openRoles({
      routes: {
        speccer: {
          roleSlug: "speccer",
          via: "unconfigured",
          entryIndex: -1,
          target: null,
          skipped: [],
        },
      },
    });
    using _s = stub;
    await using _m = screen;
    const speccer = document.querySelector<HTMLElement>("[data-umcode-role='speccer']")!;
    await expect
      .poll(() => speccer.querySelector("[data-umcode-route='ok']")?.textContent)
      .toBe("Inherits orchestrator model");
    expect(speccer.textContent).not.toContain("No models yet.");
    expect(speccer.querySelector("[data-umcode-route='none']")).toBeNull();
    await expect.element(page.getByRole("button", { name: "Add model to Speccer" })).toBeVisible();
    expect(speccer.textContent).not.toContain("Max concurrent");
    await clickButton("Limits for Speccer");
    await expect.element(card("Speccer").getByLabelText("Max concurrent")).toBeVisible();
    await expect.element(card("Speccer").getByLabelText("Pool name")).toBeVisible();
    await expect
      .element(page.getByRole("button", { name: "Add fallback to Reviewer" }))
      .toBeVisible();
  });

  it("reorders a chain with Alt+Arrow on the handle and saves with the role revision", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    const handle = page.getByRole("article", { name: "Implementer" }).getByRole("button", {
      name: "Reorder Primary",
    });
    await expect.element(handle).toBeVisible();
    await act(() => (handle.element() as HTMLElement).focus());
    await userEvent.keyboard("{Alt>}{ArrowDown}{/Alt}");
    await expect.poll(() => lastCall(stub)?.path).toBe("/roles/implementer");
    expect(lastCall(stub)).toMatchObject({
      method: "PUT",
      body: {
        chain: [
          { providerInstanceId: "codex", model: "gpt-6.2-sol" },
          { providerInstanceId: "claude" },
        ],
        expectedRevision: 7,
      },
    });
    const rows = () =>
      [...document.querySelectorAll("[data-umcode-role='implementer'] [data-chain-row]")].map(
        (row) => row.textContent?.includes("Codex"),
      );
    await expect.poll(rows).toEqual([true, false]);
    await expect.element(page.getByRole("button", { name: "Reorder Fallback 1" })).toBeVisible();
  });

  it("cools a chain entry down and clears it from the row menu", async () => {
    const { stub, screen } = await openRoles({
      cooldowns: [cooldown("claude", "gpt-6.2-sol", "usage_limit", 12)],
    });
    using _s = stub;
    await using _m = screen;
    const implementer = document.querySelector<HTMLElement>("[data-umcode-role='implementer']")!;
    await expect.poll(() => implementer.textContent).toContain("cooling down · 12m");
    await clickButton("Actions for Fallback 1 gpt-6.2-sol");
    await act(() =>
      (page.getByRole("menuitem", { name: "Cool down 1h" }).element() as HTMLElement).click(),
    );
    await expect.poll(() => lastCall(stub)?.path).toBe("/cooldowns");
    expect(lastCall(stub)?.body).toEqual({
      providerInstanceId: "codex",
      model: "gpt-6.2-sol",
      for: "1h",
    });
    const primary = card("Implementer").getByRole("button", {
      name: "Actions for Primary gpt-6.2-sol",
    });
    await act(() => (primary.element() as HTMLElement).click());
    await act(() =>
      (
        page.getByRole("menuitem", { name: "Clear cooldown", exact: true }).element() as HTMLElement
      ).click(),
    );
    await expect
      .poll(() => lastCall(stub))
      .toMatchObject({
        method: "DELETE",
        path: "/cooldowns/claude/gpt-6.2-sol",
      });
    await expect.poll(() => implementer.textContent).not.toContain("cooling down");
  });

  it("clears a provider-wide cooldown from a fallback row with the literal * key", async () => {
    const { stub, screen } = await openRoles({
      cooldowns: [cooldown("codex", "*", "usage_limit", 12)],
    });
    using _s = stub;
    await using _m = screen;
    const implementer = document.querySelector<HTMLElement>("[data-umcode-role='implementer']")!;
    await expect.poll(() => implementer.textContent).toContain("cooling down · 12m");
    await clickButton("Actions for Fallback 1 gpt-6.2-sol");
    await act(() =>
      (
        page.getByRole("menuitem", { name: "Clear cooldown (all models)" }).element() as HTMLElement
      ).click(),
    );
    await expect
      .poll(() => lastCall(stub))
      .toMatchObject({
        method: "DELETE",
        path: "/cooldowns/codex/*",
      });
    await expect.poll(() => implementer.textContent).not.toContain("cooling down");
  });

  it("shows the longest blocking cooldown and clears every blocking row in one click", async () => {
    const { stub, screen } = await openRoles({
      cooldowns: [
        cooldown("codex", "gpt-6.2-sol", "owner", 40),
        cooldown("codex", "*", "usage_limit", 12),
      ],
    });
    using _s = stub;
    await using _m = screen;
    const implementer = document.querySelector<HTMLElement>("[data-umcode-role='implementer']")!;
    await expect.poll(() => implementer.textContent).toContain("cooling down · 40m");
    await clickButton("Actions for Fallback 1 gpt-6.2-sol");
    await act(() =>
      (
        page.getByRole("menuitem", { name: "Clear cooldown (all models)" }).element() as HTMLElement
      ).click(),
    );
    await expect.poll(() => stub.calls.filter((call) => call.method === "DELETE").length).toBe(2);
    expect(stub.calls.map((call) => call.path)).toEqual([
      "/cooldowns/codex/gpt-6.2-sol",
      "/cooldowns/codex/*",
    ]);
    await expect.poll(() => implementer.textContent).not.toContain("cooling down");
  });

  const overlaps = (a: DOMRect, b: DOMRect) =>
    a.left < b.right && b.left < a.right && a.top < b.bottom && b.top < a.bottom;

  const addFallback = async (actionLabel: string, roleLabel: string, providerName: string) => {
    await userEvent.click(page.getByRole("button", { name: `${actionLabel} to ${roleLabel}` }));
    const picker = page.getByRole("dialog");
    await expect.element(picker).toBeVisible();
    await userEvent.click(picker.getByRole("button", { name: providerName }));
    const option = picker.getByRole("option", { name: /^GPT 6\.2 Sol/ });
    await expect.element(option).toBeVisible();
    await userEvent.click(option);
    const effort = picker.getByRole("radiogroup", { name: "Reasoning effort" });
    await expect.element(effort).toBeVisible();
    await userEvent.click(effort.getByRole("radio", { name: "High" }));
    const add = picker.getByRole("button", { name: "Add", exact: true });
    const dialogRect = picker.element().getBoundingClientRect();
    const addRect = add.element().getBoundingClientRect();
    const content = picker.element().querySelector("[data-model-picker-content]")!;
    expect(overlaps(addRect, content.getBoundingClientRect())).toBe(false);
    expect(addRect.bottom).toBeLessThanOrEqual(dialogRect.bottom);
    expect(addRect.right).toBeLessThanOrEqual(dialogRect.right);
    await userEvent.click(add);
  };

  it("adds a fallback from the model picker with a reasoning effort", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    await addFallback("Add fallback", "Reviewer", "Codex");
    await expect.poll(() => lastCall(stub)?.path).toBe("/roles/reviewer");
    const body = lastCall(stub)?.body as {
      chain: Array<Record<string, unknown>>;
      expectedRevision: number;
    };
    expect(body.expectedRevision).toBe(7);
    expect(body.chain).toHaveLength(2);
    expect(body.chain[1]).toMatchObject({
      model: "gpt-6.2-sol",
      options: [{ id: "effort", value: "high" }],
    });
  });

  const openUnmarkedEffort = async (
    instanceId: string,
    slug: string,
    id: string,
    configured: string,
  ) => {
    const stub = install({
      roles: [
        role("implementer", "Implementer", {
          chain: [entry(instanceId, slug, { options: [{ id, value: configured }] })],
        }),
        REVIEWER,
      ],
    });
    const descriptor = {
      id,
      label: "Effort",
      type: "select",
      options: [
        { id: "low", label: "Low" },
        { id: "high", label: "High" },
        { id: "max", label: "Max" },
        { id: "ultrathink", label: "Ultrathink" },
      ],
      currentValue: "high",
    };
    state.providers = PROVIDERS.map((candidate) =>
      candidate.instanceId === instanceId
        ? {
            ...candidate,
            models: [
              {
                slug,
                name: slug,
                isCustom: false,
                capabilities: { optionDescriptors: [descriptor] },
              },
            ],
          }
        : candidate,
    );
    const screen = await mount();
    await clickButton("Roles");
    await expect.element(page.getByRole("article", { name: "Implementer" })).toBeVisible();
    return { stub, screen };
  };

  it.each([
    ["claude", "claude-opus-4", "effort", "max", "Max"],
    ["codex", "gpt-6.2-sol", "reasoningEffort", "ultrathink", "Ultrathink"],
    ["zeta", "opencode-model", "variant", "high", "High"],
  ])(
    "shows the effort chip of a %s model whose %s descriptor has no reasoning role",
    async (instanceId, slug, id, value, label) => {
      const { stub, screen } = await openUnmarkedEffort(instanceId, slug, id, value);
      using _s = stub;
      await using _m = screen;
      const chip = document.querySelector<HTMLElement>(
        `[data-umcode-role='implementer'] [data-umcode-effort='${value}']`,
      );
      expect(chip?.textContent).toContain(label);
    },
  );

  it.each(["reasoningEffort", "effort"])(
    "saves the effort picked for a model whose %s descriptor has no reasoning role",
    async (id) => {
      const { stub, screen } = await openUnmarkedEffort("codex", "gpt-6.2-sol", id, "max");
      using _s = stub;
      await using _m = screen;
      await userEvent.click(page.getByRole("button", { name: "Add fallback to Reviewer" }));
      const picker = page.getByRole("dialog");
      await userEvent.click(picker.getByRole("button", { name: "Codex" }));
      await userEvent.click(picker.getByRole("option", { name: /^gpt-6\.2-sol/ }));
      const effort = picker.getByRole("radiogroup", { name: "Reasoning effort" });
      await expect.element(effort).toBeVisible();
      await userEvent.click(effort.getByRole("radio", { name: "Ultrathink" }));
      await userEvent.click(picker.getByRole("button", { name: "Add", exact: true }));
      await expect.poll(() => lastCall(stub)?.path).toBe("/roles/reviewer");
      const body = lastCall(stub)?.body as { chain: Array<Record<string, unknown>> };
      expect(body.chain[1]).toMatchObject({
        providerInstanceId: "codex",
        model: "gpt-6.2-sol",
        options: [{ id, value: "ultrathink" }],
      });
    },
  );

  describe("inline reasoning effort", () => {
    const OPUS = "claude-opus-4";
    const opusEntry = (over: object = {}) => entry("claude", OPUS, over);
    const openOpus = async (implementerOptions?: ReadonlyArray<object>) => {
      const chain = [
        opusEntry(implementerOptions === undefined ? {} : { options: implementerOptions }),
      ];
      const stub = install({
        roles: [
          role("implementer", "Implementer", { chain }),
          role("reviewer", "Reviewer", { glyph: "scan-eye", tint: "amber", chain: [opusEntry()] }),
          role("spec-reviewer", "Spec Reviewer", {
            kind: "preset",
            glyph: "file-search",
            tint: "orange",
            inheritsFrom: "reviewer",
            upstreamRole: "review",
            sortKey: 1,
            effectiveChain: effective([opusEntry()], "reviewer", true),
          }),
        ],
      });
      state.providers = PROVIDERS.map((candidate) =>
        candidate.instanceId === "claude"
          ? {
              ...candidate,
              models: [
                {
                  slug: OPUS,
                  name: "Claude Opus 4",
                  isCustom: false,
                  capabilities: {
                    optionDescriptors: [
                      {
                        id: "effort",
                        label: "Effort",
                        type: "select",
                        options: [
                          { id: "low", label: "Low" },
                          { id: "medium", label: "Medium" },
                          { id: "high", label: "High" },
                          { id: "xhigh", label: "Extra High" },
                        ],
                        currentValue: "high",
                      },
                    ],
                  },
                },
              ],
            }
          : candidate,
      );
      const screen = await mount();
      await clickButton("Roles");
      await expect.element(page.getByRole("article", { name: "Implementer" })).toBeVisible();
      return { stub, screen };
    };
    const implementerChip = () =>
      document.querySelector<HTMLElement>("[data-umcode-role='implementer'] [data-umcode-effort]");
    const chooseEffort = async (level: string | RegExp) => {
      const trigger = page
        .getByRole("article", { name: "Implementer" })
        .getByRole("button", { name: "Reasoning effort for Primary Claude Opus 4" });
      await expect.element(trigger).toBeVisible();
      await act(() => (trigger.element() as HTMLElement).click());
      const item = page.getByRole("menuitemradio", { name: level });
      await expect.element(item).toBeVisible();
      await act(() => (item.element() as HTMLElement).click());
    };

    it("shows the model's default level on a Default entry", async () => {
      const { stub, screen } = await openOpus();
      using _s = stub;
      await using _m = screen;
      expect(implementerChip()?.getAttribute("data-umcode-effort")).toBe("default");
      expect(implementerChip()?.textContent).toBe("Default · High");
      expect(implementerChip()?.querySelector("[data-composer-effort-glyph]")).not.toBeNull();
    });

    it("saves the level picked from the chip's menu", async () => {
      const { stub, screen } = await openOpus();
      using _s = stub;
      await using _m = screen;
      await chooseEffort("Extra High");
      await expect.poll(() => lastCall(stub)?.path).toBe("/roles/implementer");
      expect(lastCall(stub)?.body).toMatchObject({
        chain: [opusEntry({ options: [{ id: "effort", value: "xhigh" }] })],
        expectedRevision: 7,
      });
    });

    it("clears the options when Default is picked again", async () => {
      const { stub, screen } = await openOpus([{ id: "effort", value: "xhigh" }]);
      using _s = stub;
      await using _m = screen;
      expect(implementerChip()?.getAttribute("data-umcode-effort")).toBe("xhigh");
      await chooseEffort("Default (High)");
      await expect.poll(() => lastCall(stub)?.path).toBe("/roles/implementer");
      const body = lastCall(stub)?.body as { chain: Array<Record<string, unknown>> };
      expect(body.chain).toEqual([opusEntry()]);
      expect(body.chain[0]).not.toHaveProperty("options");
    });

    it("shows the effort of an inherited row without a menu", async () => {
      const { stub, screen } = await openOpus();
      using _s = stub;
      await using _m = screen;
      await act(() =>
        (
          page.getByRole("button", { name: /^Specialized & custom roles/ }).element() as HTMLElement
        ).click(),
      );
      const inherited = document.querySelector<HTMLElement>(
        "[data-umcode-role='spec-reviewer'] [data-chain-inherited='reviewer']",
      )!;
      const chip = inherited.querySelector<HTMLElement>("[data-umcode-effort]");
      expect(chip?.textContent).toBe("Default · High");
      expect(chip?.querySelector("[data-composer-effort-glyph]")).not.toBeNull();
      expect(chip?.tagName).toBe("SPAN");
      expect(inherited.querySelector("button")).toBeNull();
    });
  });

  it("moves and selects the reasoning effort with the arrow keys as one tab stop", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    await userEvent.click(page.getByRole("button", { name: "Add fallback to Reviewer" }));
    const picker = page.getByRole("dialog");
    await userEvent.click(picker.getByRole("button", { name: "Codex" }));
    await userEvent.click(picker.getByRole("option", { name: /^GPT 6\.2 Sol/ }));
    const effort = picker.getByRole("radiogroup", { name: "Reasoning effort" });
    await expect.element(effort).toBeVisible();
    const radios = effort.getByRole("radio").elements() as Array<HTMLElement>;
    expect(radios.filter((radio) => radio.tabIndex === 0)).toHaveLength(1);
    await expect.element(effort.getByRole("radio", { name: "Default" })).toBeChecked();
    (effort.getByRole("radio", { name: "Default" }).element() as HTMLElement).focus();
    await userEvent.keyboard("{ArrowRight}");
    await expect.element(effort.getByRole("radio", { name: "Default" })).not.toBeChecked();
    expect(radios.filter((radio) => radio.getAttribute("aria-checked") === "true")).toHaveLength(1);
    await userEvent.keyboard("{ArrowLeft}");
    await expect.element(effort.getByRole("radio", { name: "Default" })).toBeChecked();
  });

  it("adds the first model to an unconfigured role", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    await addFallback("Add model", "Speccer", "Codex");
    await expect.poll(() => lastCall(stub)?.path).toBe("/roles/speccer");
    expect(lastCall(stub)?.body).toMatchObject({
      chain: [
        {
          providerInstanceId: "codex",
          model: "gpt-6.2-sol",
          options: [{ id: "effort", value: "high" }],
        },
      ],
      expectedRevision: 7,
    });
  });

  it("adds a model to an overridden role in This root", async () => {
    const overridden = role("speccer", "Speccer", {
      glyph: "pencil-ruler",
      tint: "violet",
      overridden: true,
      rootChain: [],
    });
    const { stub, screen } = await openRoles({ roles: [IMPLEMENTER, overridden, REVIEWER] });
    using _s = stub;
    await using _m = screen;
    await userEvent.click(page.getByRole("button", { name: "This root", exact: true }));
    await addFallback("Add model", "Speccer", "Codex");
    await expect
      .poll(() => lastCall(stub)?.path)
      .toMatch(/^\/threads\/root-usage-\d+\/roles\/speccer$/);
    expect(lastCall(stub)?.body).toMatchObject({
      chain: [{ providerInstanceId: "codex", model: "gpt-6.2-sol" }],
      expectedRevision: 3,
    });
  });

  it("copies the global chain into a root override and removes it again", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    await clickButton("This root");
    const toggle = page.getByRole("switch", { name: "Override for this root, Reviewer" });
    await expect.element(toggle).toHaveAttribute("aria-checked", "false");
    await act(() => (toggle.element() as HTMLElement).click());
    await expect
      .poll(() => lastCall(stub)?.path)
      .toMatch(/^\/threads\/root-usage-\d+\/roles\/reviewer$/);
    expect(lastCall(stub)?.body).toEqual({ chain: [entry("cursor")], expectedRevision: 3 });
    await expect.element(toggle).toHaveAttribute("aria-checked", "true");
    await act(() => (toggle.element() as HTMLElement).click());
    await expect.poll(() => stub.calls.length).toBe(2);
    expect(lastCall(stub)?.body).toEqual({ chain: null, expectedRevision: 4 });
  });

  it("edits only an overridden chain in This root", async () => {
    const overridden = role("reviewer", "Reviewer", {
      glyph: "scan-eye",
      tint: "amber",
      chain: [entry("cursor")],
      overridden: true,
      rootChain: [entry("codex"), entry("claude")],
      effectiveChain: effective([entry("codex"), entry("claude")], "reviewer"),
    });
    const { stub, screen } = await openRoles({ roles: [IMPLEMENTER, SPECCER, overridden] });
    using _s = stub;
    await using _m = screen;
    await clickButton("This root");
    const reviewer = page.getByRole("article", { name: "Reviewer" });
    await expect.element(reviewer.getByRole("button", { name: "Reorder Primary" })).toBeVisible();
    const implementer = page.getByRole("article", { name: "Implementer" });
    expect(implementer.getByRole("button", { name: "Reorder Primary" }).elements()).toHaveLength(0);
  });

  it("creates a custom role from the closed glyph and tint sets", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    await clickButton(/^Specialized & custom roles/);
    await clickButton("Add role");
    const form = page.getByRole("form", { name: "Add role" });
    await expect.element(form).toBeVisible();
    expect(
      form.getByRole("radiogroup", { name: "Glyph" }).getByRole("radio").elements(),
    ).toHaveLength(17);
    expect(
      form.getByRole("radiogroup", { name: "Tint" }).getByRole("radio").elements(),
    ).toHaveLength(10);
    const create = page.getByRole("button", { name: "Create role" });
    await expect.element(create).toBeDisabled();
    await userEvent.fill(form.getByLabelText("Slug"), "Bad Slug");
    await expect.element(page.getByText(/Use 2–40 characters/)).toBeVisible();
    await expect.element(create).toBeDisabled();
    await userEvent.fill(form.getByLabelText("Slug"), "tester");
    await expect.element(page.getByText("That slug is already used.")).toBeVisible();
    await userEvent.fill(form.getByLabelText("Slug"), "docs-writer");
    await userEvent.fill(form.getByLabelText("Label"), "Docs Writer");
    await act(() => (page.getByRole("radio", { name: "rocket" }).element() as HTMLElement).click());
    await act(() => (page.getByRole("radio", { name: "rose" }).element() as HTMLElement).click());
    await act(() =>
      (page.getByRole("radio", { name: "Reviewer" }).element() as HTMLElement).click(),
    );
    await userEvent.fill(form.getByLabelText("Max concurrent"), "3");
    await userEvent.fill(form.getByLabelText("Pool name"), "gpu");
    await act(() =>
      (form.getByRole("switch", { name: "Can delegate" }).element() as HTMLElement).click(),
    );
    await expect.element(create).toBeEnabled();
    await act(() => (create.element() as HTMLElement).click());
    await expect.poll(() => lastCall(stub)?.path).toBe("/roles/docs-writer");
    expect(lastCall(stub)).toMatchObject({
      method: "PUT",
      body: {
        label: "Docs Writer",
        glyph: "rocket",
        tint: "rose",
        inheritsFrom: "reviewer",
        upstreamRole: "review",
        chain: [],
        maxConcurrent: 3,
        poolName: "gpu",
        canDelegate: true,
        expectedRevision: 0,
      },
    });
  });

  it("disables the new-role delegation switch and omits it when the server lacks the setting", async () => {
    const withoutDelegate = ({ canDelegate: _canDelegate, ...rest }: any) => rest;
    const { stub, screen } = await openRoles({
      roles: [IMPLEMENTER, SPECCER, REVIEWER, SPEC_REVIEWER, TESTER].map(withoutDelegate),
    });
    using _s = stub;
    await using _m = screen;
    await clickButton(/^Specialized & custom roles/);
    await clickButton("Add role");
    const form = page.getByRole("form", { name: "Add role" });
    const toggle = form.getByRole("switch", { name: "Can delegate" });
    await expect.element(toggle).toBeDisabled();
    await expect.element(form.getByText(/This server is too old to set this/)).toBeVisible();
    await userEvent.fill(form.getByLabelText("Slug"), "docs-writer");
    await userEvent.fill(form.getByLabelText("Label"), "Docs Writer");
    await act(() =>
      (page.getByRole("button", { name: "Create role" }).element() as HTMLElement).click(),
    );
    await expect.poll(() => lastCall(stub)?.path).toBe("/roles/docs-writer");
    expect(lastCall(stub)?.body).not.toHaveProperty("canDelegate");
  });

  it("saves the concurrency cap and pool name on blur", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    const reviewer = page.getByRole("article", { name: "Reviewer" });
    await clickButton("Limits for Reviewer");
    await userEvent.fill(reviewer.getByLabelText("Max concurrent"), "4");
    await userEvent.tab();
    await expect.poll(() => lastCall(stub)?.path).toBe("/roles/reviewer");
    expect(lastCall(stub)?.body).toMatchObject({
      chain: [entry("cursor")],
      maxConcurrent: 4,
      expectedRevision: 7,
    });
    expect(lastCall(stub)?.body).not.toHaveProperty("poolName");
    expect(lastCall(stub)?.body).not.toHaveProperty("canDelegate");
  });

  it("saves only canDelegate when the toggle changes", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    await clickButton("Limits for Reviewer");
    const toggle = page.getByRole("switch", { name: "Can delegate, Reviewer" });
    await act(() => (toggle.element() as HTMLElement).click());
    await expect.poll(() => lastCall(stub)?.path).toBe("/roles/reviewer");
    expect(lastCall(stub)?.body).toMatchObject({
      chain: [entry("cursor")],
      canDelegate: true,
      expectedRevision: 7,
    });
    expect(lastCall(stub)?.body).not.toHaveProperty("maxConcurrent");
    expect(lastCall(stub)?.body).not.toHaveProperty("poolName");
  });

  it("disables the delegation switch when the server omits canDelegate", async () => {
    const withoutDelegate = ({ canDelegate: _canDelegate, ...rest }: any) => rest;
    const { stub, screen } = await openRoles({
      roles: [IMPLEMENTER, SPECCER, REVIEWER, SPEC_REVIEWER, TESTER].map(withoutDelegate),
    });
    using _s = stub;
    await using _m = screen;
    await clickButton("Limits for Reviewer");
    const toggle = page.getByRole("switch", { name: "Can delegate, Reviewer" });
    await expect.element(toggle).toBeDisabled();
    await expect
      .element(page.getByText(/This server is too old to set this/).first())
      .toBeVisible();
    const before = stub.calls.length;
    await act(() => (toggle.element() as HTMLElement).click());
    expect(stub.calls.filter((call) => call.method === "PUT")).toHaveLength(0);
    expect(stub.calls).toHaveLength(before);
  });

  it("saves only batchCompletions when toggled on a delegating role", async () => {
    const delegatingReviewer = role("reviewer", "Reviewer", {
      glyph: "scan-eye",
      tint: "amber",
      chain: [entry("cursor")],
      canDelegate: true,
      batchCompletions: false,
    });
    const { stub, screen } = await openRoles({
      roles: [IMPLEMENTER, SPECCER, delegatingReviewer, SPEC_REVIEWER, TESTER],
    });
    using _s = stub;
    await using _m = screen;
    await clickButton("Limits for Reviewer");
    const toggle = page.getByRole("switch", { name: "Batch child completions, Reviewer" });
    await act(() => (toggle.element() as HTMLElement).click());
    await expect.poll(() => lastCall(stub)?.path).toBe("/roles/reviewer");
    expect(lastCall(stub)?.body).toMatchObject({
      chain: [entry("cursor")],
      batchCompletions: true,
      expectedRevision: 7,
    });
    expect(lastCall(stub)?.body).not.toHaveProperty("maxConcurrent");
    expect(lastCall(stub)?.body).not.toHaveProperty("poolName");
    expect(lastCall(stub)?.body).not.toHaveProperty("canDelegate");
  });

  it("disables batchCompletions when canDelegate is false", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    await clickButton("Limits for Reviewer");
    const toggle = page.getByRole("switch", { name: "Batch child completions, Reviewer" });
    await expect.element(toggle).toBeDisabled();
    const before = stub.calls.length;
    await act(() => (toggle.element() as HTMLElement).click());
    expect(stub.calls.filter((call) => call.method === "PUT")).toHaveLength(0);
    expect(stub.calls).toHaveLength(before);
  });

  it("disables batchCompletions when the server omits batchCompletions", async () => {
    const { batchCompletions: _batch, ...legacyDelegatingReviewer } = role("reviewer", "Reviewer", {
      glyph: "scan-eye",
      tint: "amber",
      chain: [entry("cursor")],
      canDelegate: true,
    });
    const { stub, screen } = await openRoles({
      roles: [IMPLEMENTER, SPECCER, legacyDelegatingReviewer, SPEC_REVIEWER, TESTER],
    });
    using _s = stub;
    await using _m = screen;
    await clickButton("Limits for Reviewer");
    const toggle = page.getByRole("switch", { name: "Batch child completions, Reviewer" });
    await expect.element(toggle).toBeDisabled();
    const before = stub.calls.length;
    await act(() => (toggle.element() as HTMLElement).click());
    expect(stub.calls.filter((call) => call.method === "PUT")).toHaveLength(0);
    expect(stub.calls).toHaveLength(before);
  });

  const STALE = { status: 409, body: { error: "stale", message: "Stale.", currentRevision: 9 } };
  const CHANGED = "Changed elsewhere; reloaded.";

  const changedElsewhere = (stub: Stub, replacement: { slug: string }) => {
    stub.roles = stub.roles.map((candidate) =>
      (candidate as { slug: string }).slug === replacement.slug ? replacement : candidate,
    );
  };

  const reviewerWith = (over: Record<string, unknown>) =>
    role("reviewer", "Reviewer", { glyph: "scan-eye", tint: "amber", ...over });

  it("retries a stale reorder once on the fresh revision and says it reloaded", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    changedElsewhere(
      stub,
      role("implementer", "Implementer", { chain: [entry("claude"), entry("codex")], revision: 9 }),
    );
    stub.responses.push(STALE);
    const handle = page.getByRole("article", { name: "Implementer" }).getByRole("button", {
      name: "Reorder Primary",
    });
    await act(() => (handle.element() as HTMLElement).focus());
    await userEvent.keyboard("{Alt>}{ArrowDown}{/Alt}");
    await expect.poll(() => stub.calls.length).toBe(2);
    expect(stub.calls.map((call) => call.body?.expectedRevision)).toEqual([7, 9]);
    await expect.element(page.getByText(CHANGED)).toBeVisible();
  });

  it("keeps another editor's chain when a stale limits save is retried", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    changedElsewhere(
      stub,
      reviewerWith({ chain: [entry("cursor"), entry("claude")], revision: 9 }),
    );
    stub.responses.push(STALE);
    const reviewer = page.getByRole("article", { name: "Reviewer" });
    await clickButton("Limits for Reviewer");
    await userEvent.fill(reviewer.getByLabelText("Max concurrent"), "4");
    await userEvent.tab();
    await expect.poll(() => stub.calls.length).toBe(2);
    expect(stub.calls[0]?.body).toMatchObject({ chain: [entry("cursor")], expectedRevision: 7 });
    expect(stub.calls[1]?.body).toEqual({
      chain: [entry("cursor"), entry("claude")],
      maxConcurrent: 4,
      expectedRevision: 9,
    });
    await expect.element(page.getByText(CHANGED)).toBeVisible();
  });

  it("keeps another editor's pool name when a stale cap edit is retried", async () => {
    const mine = reviewerWith({ chain: [entry("cursor")], maxConcurrent: 3, poolName: "pool-a" });
    const { stub, screen } = await openRoles({ roles: [IMPLEMENTER, SPECCER, mine] });
    using _s = stub;
    await using _m = screen;
    changedElsewhere(
      stub,
      reviewerWith({ chain: [entry("cursor")], maxConcurrent: 3, poolName: "pool-b", revision: 9 }),
    );
    stub.responses.push(STALE);
    const reviewer = page.getByRole("article", { name: "Reviewer" });
    await userEvent.fill(reviewer.getByLabelText("Max concurrent"), "4");
    await userEvent.tab();
    await expect.poll(() => stub.calls.length).toBe(2);
    expect(stub.calls[0]?.body).not.toHaveProperty("poolName");
    expect(stub.calls[1]?.body).toEqual({
      chain: [entry("cursor")],
      maxConcurrent: 4,
      expectedRevision: 9,
    });
    await expect.element(page.getByText(CHANGED)).toBeVisible();
  });

  it("keeps another editor's cap when a stale pool name edit is retried", async () => {
    const mine = reviewerWith({ chain: [entry("cursor")], maxConcurrent: 3, poolName: "pool-a" });
    const { stub, screen } = await openRoles({ roles: [IMPLEMENTER, SPECCER, mine] });
    using _s = stub;
    await using _m = screen;
    changedElsewhere(
      stub,
      reviewerWith({ chain: [entry("cursor")], maxConcurrent: 5, poolName: "pool-a", revision: 9 }),
    );
    stub.responses.push(STALE);
    const reviewer = page.getByRole("article", { name: "Reviewer" });
    await userEvent.fill(reviewer.getByLabelText("Pool name"), "pool-c");
    await userEvent.tab();
    await expect.poll(() => stub.calls.length).toBe(2);
    expect(stub.calls[0]?.body).not.toHaveProperty("maxConcurrent");
    expect(stub.calls[1]?.body).toEqual({
      chain: [entry("cursor")],
      poolName: "pool-c",
      expectedRevision: 9,
    });
    await expect.element(page.getByText(CHANGED)).toBeVisible();
  });

  it("keeps both fallbacks when another editor added one to the global chain", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    changedElsewhere(
      stub,
      reviewerWith({ chain: [entry("cursor"), entry("claude")], revision: 9 }),
    );
    stub.responses.push(STALE);
    await addFallback("Add fallback", "Reviewer", "Codex");
    await expect.poll(() => stub.calls.length).toBe(2);
    expect(stub.calls[1]?.path).toBe("/roles/reviewer");
    expect(stub.calls[1]?.body).toEqual({
      chain: [
        entry("cursor"),
        entry("claude"),
        entry("codex", "gpt-6.2-sol", { options: [{ id: "effort", value: "high" }] }),
      ],
      expectedRevision: 9,
    });
    await expect.element(page.getByText(CHANGED)).toBeVisible();
  });

  it("keeps both fallbacks when another editor added one to this root's override", async () => {
    const mine = reviewerWith({
      chain: [entry("cursor")],
      overridden: true,
      rootChain: [entry("codex")],
      effectiveChain: effective([entry("codex")], "reviewer"),
    });
    const { stub, screen } = await openRoles({ roles: [IMPLEMENTER, SPECCER, mine] });
    using _s = stub;
    await using _m = screen;
    changedElsewhere(
      stub,
      reviewerWith({
        chain: [entry("cursor")],
        overridden: true,
        rootChain: [entry("codex"), entry("claude")],
        rootRevision: 6,
        effectiveChain: effective([entry("codex"), entry("claude")], "reviewer"),
      }),
    );
    stub.responses.push(STALE);
    await clickButton("This root");
    await addFallback("Add fallback", "Reviewer", "Codex");
    await expect.poll(() => stub.calls.length).toBe(2);
    expect(stub.calls[1]?.path).toMatch(/^\/threads\/root-usage-\d+\/roles\/reviewer$/);
    expect(stub.calls[1]?.body).toEqual({
      chain: [
        entry("codex"),
        entry("claude"),
        entry("codex", "gpt-6.2-sol", { options: [{ id: "effort", value: "high" }] }),
      ],
      expectedRevision: 6,
    });
    await expect.element(page.getByText(CHANGED)).toBeVisible();
  });

  it.each([
    ["Disable", "removed"],
    ["Remove", "changed"],
  ])(
    "does not send a second save when %s meets an entry another editor %s",
    async (action, how) => {
      const { stub, screen } = await openRoles();
      using _s = stub;
      await using _m = screen;
      const fresh =
        how === "removed"
          ? [entry("claude")]
          : [entry("claude"), entry("codex", "gpt-6.2-sol", { disabled: true })];
      changedElsewhere(stub, role("implementer", "Implementer", { chain: fresh, revision: 9 }));
      stub.responses.push(STALE);
      await clickButton("Actions for Fallback 1 gpt-6.2-sol");
      await act(() =>
        (page.getByRole("menuitem", { name: action }).element() as HTMLElement).click(),
      );
      await expect.element(page.getByText(CHANGED)).toBeVisible();
      expect(stub.calls).toHaveLength(1);
      expect(stub.calls[0]?.body).toMatchObject({ expectedRevision: 7 });
    },
  );

  it("does not overwrite a custom role another editor just created", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    stub.responses.push(STALE);
    await clickButton(/^Specialized & custom roles/);
    await clickButton("Add role");
    const form = page.getByRole("form", { name: "Add role" });
    await userEvent.fill(form.getByLabelText("Slug"), "docs-writer");
    await userEvent.fill(form.getByLabelText("Label"), "Docs Writer");
    await act(() =>
      (page.getByRole("button", { name: "Create role" }).element() as HTMLElement).click(),
    );
    await expect.element(page.getByText(CHANGED)).toBeVisible();
    expect(stub.calls).toHaveLength(1);
    expect(stub.calls[0]).toMatchObject({
      path: "/roles/docs-writer",
      body: { expectedRevision: 0 },
    });
  });

  it("shows the banner and keeps the old chain when the retry is stale too", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    const stale = { status: 409, body: { error: "stale", message: "Stale.", currentRevision: 9 } };
    stub.responses.push(stale, stale);
    const handle = page.getByRole("article", { name: "Implementer" }).getByRole("button", {
      name: "Reorder Primary",
    });
    await act(() => (handle.element() as HTMLElement).focus());
    await userEvent.keyboard("{Alt>}{ArrowDown}{/Alt}");
    await expect.element(page.getByText("Changed elsewhere; reloaded.")).toBeVisible();
    const rows = () =>
      [...document.querySelectorAll("[data-umcode-role='implementer'] [data-chain-row]")].map(
        (row) => row.textContent?.includes("Claude"),
      );
    await expect.poll(rows).toEqual([true, false]);
  });

  it("is read-only with a lock note and no edit controls without settings access", async () => {
    const stub = install();
    state.scopes = new Set(["orchestration:operate"]);
    await using _m = await mount();
    using _s = stub;
    await clickButton("Roles");
    await expect
      .element(page.getByRole("note"))
      .toHaveTextContent("Read-only: editing global defaults needs settings access.");
    expect(page.getByRole("button", { name: /^Reorder / }).elements()).toHaveLength(0);
    expect(page.getByRole("button", { name: /^Add fallback/ }).elements()).toHaveLength(0);
    await clickButton(/^Specialized & custom roles/);
    expect(page.getByRole("button", { name: "Add role" }).elements()).toHaveLength(0);
    await clickButton("This root");
    await expect
      .element(page.getByRole("switch", { name: "Override for this root, Reviewer" }))
      .toBeVisible();
    expect(page.getByRole("note").elements()).toHaveLength(0);
  });
});

describe("role guidelines", () => {
  const openRoles = async (over: Partial<Stub> = {}) => {
    const stub = install(over);
    const screen = await mount();
    await clickButton("Roles");
    await expect.element(page.getByRole("article", { name: "All roles" })).toBeVisible();
    return { stub, screen };
  };

  const CHANGED = "Changed elsewhere; reloaded.";
  const field = (name: string) => page.getByRole("textbox", { name });
  const save = () => page.getByRole("button", { name: "Save", exact: true });
  const clear = () => page.getByRole("button", { name: "Clear", exact: true });
  const textOf = (slug: string) =>
    document.querySelector(`[data-umcode-role='${slug}']`)?.textContent ?? "";
  const puts = (stub: Stub) => stub.calls.filter((call) => call.method === "PUT");

  it("renders a server without guidelines support cleanly, with no guidelines controls", async () => {
    const stub = install({ legacy: true });
    using _s = stub;
    await using _m = await mount();
    await clickButton("Roles");
    await expect.element(page.getByRole("article", { name: "Reviewer" })).toBeVisible();
    expect(document.querySelector("[data-umcode-role='all']")).toBeNull();
    expect(page.getByRole("button", { name: /^Guidelines for/ }).elements()).toHaveLength(0);
    expect(page.getByText("Roles are not available on this server.").elements()).toHaveLength(0);
    expect(stub.reads).toEqual([]);
  });

  it("puts the All roles row first and fetches nothing until it opens", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    const articles = [...document.querySelectorAll("article[data-umcode-role]")];
    expect(articles[0]?.getAttribute("data-umcode-role")).toBe("all");
    expect(articles[0]?.textContent).toContain("Applies to every delegated agent");
    expect(articles[0]?.textContent).toContain("None");
    expect(stub.reads).toEqual([]);
    await clickButton("Guidelines for All roles");
    await expect.poll(() => stub.reads).toHaveLength(1);
    expect(stub.reads[0]).toMatch(/^\/roles\/_all\/guidelines\?threadId=root-usage-\d+$/);
    await expect
      .element(
        page.getByText("No guidelines. Add text above to attach it to every delegated agent."),
      )
      .toBeVisible();
  });

  it("saves All roles text globally, then edits and clears this root's row", async () => {
    const { stub, screen } = await openRoles({
      shared: { global: { bytes: 80, revision: 2 }, root: { bytes: 13, revision: 4 } },
    });
    using _s = stub;
    await using _m = screen;
    stub.previews._all = previewOf(
      "*",
      [
        slot("global", "*", { status: "ok", bytes: 11, text: "Never push.", revision: 2 }),
        slot("root", "*", { status: "ok", bytes: 13, text: "Session only.", revision: 4 }),
      ],
      { bytes: 200, approxTokens: 50, rendered: "<role_guidelines>" },
    );
    await expect.poll(() => textOf("all")).toContain("global ~20 tok · root ~4 tok");
    await clickButton("Guidelines for All roles");
    const global = field("All roles guidelines, global defaults");
    await expect.element(global).toHaveValue("Never push.");
    await expect.element(page.getByText("11 / 4,096 B")).toBeVisible();
    await expect.element(save()).toBeDisabled();
    await userEvent.fill(global, "Never push or force-push.");
    await expect.element(page.getByText("25 / 4,096 B")).toBeVisible();
    await act(() => (save().element() as HTMLElement).click());
    await expect.poll(() => puts(stub)).toHaveLength(1);
    expect(puts(stub)[0]).toEqual({
      method: "PUT",
      path: "/roles/_all/guidelines",
      body: { text: "Never push or force-push.", expectedRevision: 2 },
    });
    await expect.poll(() => stub.reads.length).toBeGreaterThan(1);

    await clickButton("This root");
    const root = field("All roles guidelines, this root");
    await expect.element(root).toHaveValue("Session only.");
    await userEvent.fill(root, "Session only, edited.");
    await act(() => (save().element() as HTMLElement).click());
    await expect.poll(() => puts(stub)).toHaveLength(2);
    expect(puts(stub)[1]?.path).toMatch(/^\/threads\/root-usage-\d+\/roles\/_all\/guidelines$/);
    expect(puts(stub)[1]?.body).toEqual({ text: "Session only, edited.", expectedRevision: 4 });
    await expect.element(root).toHaveValue("Session only.");
    await act(() => (clear().element() as HTMLElement).click());
    await expect.poll(() => puts(stub)).toHaveLength(3);
    expect(puts(stub)[2]?.body).toEqual({ text: "", expectedRevision: 4 });
  });

  const GUIDED = role("spec-reviewer", "Spec Reviewer", {
    kind: "preset",
    glyph: "file-search",
    tint: "orange",
    inheritsFrom: "reviewer",
    upstreamRole: "review",
    sortKey: 1,
    effectiveChain: effective([entry("cursor")], "reviewer", true),
    guidelines: { bytes: 561, sources: ["repo", "global"], revision: 3 },
  });

  const GUIDED_PREVIEW = previewOf(
    "spec-reviewer",
    [
      slot("repo", "reviewer", {
        inherited: true,
        path: ".umcode/roles/reviewer.md",
        status: "ok",
        bytes: 120,
        text: "Review carefully.",
      }),
      slot("repo", "spec-reviewer", {
        path: ".umcode/roles/spec-reviewer.md",
        status: "too_large",
      }),
      slot("global", "*", { status: "ok", bytes: 40, text: "Never push.", revision: 2 }),
      slot("global", "reviewer"),
      slot("global", "spec-reviewer", {
        status: "ok",
        bytes: 15,
        text: "Cite file:line.",
        revision: 5,
      }),
      slot("root", "*"),
      slot("root", "reviewer"),
      slot("root", "spec-reviewer"),
    ],
    { bytes: 561, approxTokens: 141, rendered: '<role_guidelines role="spec-reviewer">' },
  );

  const openGuided = async () => {
    const opened = await openRoles({
      roles: [IMPLEMENTER, SPECCER, REVIEWER, GUIDED, TESTER],
      previews: { "spec-reviewer": GUIDED_PREVIEW },
    });
    await clickButton(/^Specialized & custom roles/);
    await expect.element(page.getByRole("article", { name: "Spec Reviewer" })).toBeVisible();
    return opened;
  };

  it("loads a role's preview on demand and saves with the row's revision", async () => {
    const { stub, screen } = await openGuided();
    using _s = stub;
    await using _m = screen;
    const card = document.querySelector<HTMLElement>("[data-umcode-role='spec-reviewer']")!;
    expect(card.textContent).toContain("2 sources · ~141 tok");
    expect(stub.reads).toEqual([]);
    await clickButton("Guidelines for Spec Reviewer");
    await expect.poll(() => stub.reads).toHaveLength(1);
    expect(stub.reads[0]).toMatch(/^\/roles\/spec-reviewer\/guidelines\?threadId=root-usage-\d+$/);
    await expect.poll(() => textOf("spec-reviewer")).toContain(".umcode/roles/reviewer.md");
    const shown = textOf("spec-reviewer");
    expect(shown).toContain(".umcode/roles/spec-reviewer.md");
    expect(shown).toContain("File is over 8 KiB.");
    expect(shown).toContain("120 B · ~30 tok");
    expect(shown).toContain("≈ 141 tokens · 561 / 12,288 bytes");
    expect(card.querySelectorAll("[data-guideline-layer]")).toHaveLength(8);
    expect(card.querySelector("[data-guideline-status='too_large']")?.textContent).toContain(
      "skipped",
    );
    expect(card.querySelector("[data-guideline-layer='repo']")?.textContent).toContain(
      "from Reviewer",
    );
    expect(document.querySelector("[data-umcode-guidelines-empty]")).toBeNull();
    expect(card.querySelector("details pre")?.textContent).toContain("<role_guidelines");
    const text = field("Spec Reviewer guidelines, global defaults");
    await expect.element(text).toHaveValue("Cite file:line.");
    await userEvent.fill(text, "Cite file:line and quote it.");
    await act(() => (save().element() as HTMLElement).click());
    await expect.poll(() => puts(stub)).toHaveLength(1);
    expect(puts(stub)[0]).toEqual({
      method: "PUT",
      path: "/roles/spec-reviewer/guidelines",
      body: { text: "Cite file:line and quote it.", expectedRevision: 5 },
    });
    await expect.poll(() => stub.reads.length).toBeGreaterThan(1);
    await expect.element(text).toHaveValue("Cite file:line.");
  });

  it("says it reloaded and drops the draft when the save is stale", async () => {
    const { stub, screen } = await openGuided();
    using _s = stub;
    await using _m = screen;
    await clickButton("Guidelines for Spec Reviewer");
    const text = field("Spec Reviewer guidelines, global defaults");
    await expect.element(text).toHaveValue("Cite file:line.");
    stub.responses.push({
      status: 409,
      body: { error: "stale", message: "Stale.", currentRevision: 6 },
    });
    await userEvent.fill(text, "Mine.");
    const reads = stub.reads.length;
    await act(() => (save().element() as HTMLElement).click());
    await expect.element(page.getByText(CHANGED)).toBeVisible();
    await expect.element(text).toHaveValue("Cite file:line.");
    await expect.poll(() => stub.reads.length).toBeGreaterThan(reads);
    expect(puts(stub)).toHaveLength(1);
  });

  const edited = (revision: number, text: string) => ({
    ...GUIDED,
    guidelines: { bytes: 561, sources: ["repo", "global"], revision },
    text,
  });

  it("keeps a draft's own base revision across a background reload, so Save is refused as stale", async () => {
    const { stub, screen } = await openGuided();
    using _s = stub;
    await using _m = screen;
    await clickButton("Guidelines for Spec Reviewer");
    const text = field("Spec Reviewer guidelines, global defaults");
    await expect.element(text).toHaveValue("Cite file:line.");
    await userEvent.fill(text, "Mine.");
    const reads = stub.reads.length;
    stub.previews["spec-reviewer"] = previewOf("spec-reviewer", [
      slot("global", "spec-reviewer", { status: "ok", bytes: 7, text: "Theirs.", revision: 6 }),
    ]);
    stub.roles = [IMPLEMENTER, SPECCER, REVIEWER, edited(6, "Theirs."), TESTER];
    emitRolesChanged(stub);
    await expect.poll(() => stub.reads.length).toBeGreaterThan(reads);
    await expect.element(text).toHaveValue("Mine.");
    stub.responses.push({
      status: 409,
      body: { error: "stale", message: "Stale.", currentRevision: 6 },
    });
    await act(() => (save().element() as HTMLElement).click());
    await expect.poll(() => puts(stub)).toHaveLength(1);
    expect(puts(stub)[0]?.body).toEqual({ text: "Mine.", expectedRevision: 5 });
    await expect.element(page.getByText(CHANGED)).toBeVisible();
    await expect.element(text).toHaveValue("Theirs.");
  });

  it("settles overlapping saves on different roles each with its own result", async () => {
    const { stub, screen } = await openGuided();
    using _s = stub;
    await using _m = screen;
    stub.previews._all = previewOf("*", [
      slot("global", "*", { status: "ok", bytes: 11, text: "Never push.", revision: 2 }),
      slot("root", "*"),
    ]);
    await clickButton("Guidelines for All roles");
    await clickButton("Guidelines for Spec Reviewer");
    const everyone = field("All roles guidelines, global defaults");
    const reviewer = field("Spec Reviewer guidelines, global defaults");
    await expect.element(everyone).toHaveValue("Never push.");
    await expect.element(reviewer).toHaveValue("Cite file:line.");
    const gate = Promise.withResolvers<void>();
    stub.responses.push(
      { status: 200, body: { version: 1, revision: 3, bytes: 7 }, gate: gate.promise },
      { status: 409, body: { error: "stale", message: "Stale.", currentRevision: 6 } },
    );
    await userEvent.fill(everyone, "Edited.");
    await userEvent.fill(reviewer, "Mine.");
    const saves = page.getByRole("button", { name: "Save", exact: true }).all();
    await act(() => (saves[0]!.element() as HTMLElement).click());
    await act(() => (saves[1]!.element() as HTMLElement).click());
    await expect.poll(() => puts(stub)).toHaveLength(2);
    await expect.element(page.getByText(CHANGED)).toBeVisible();
    await expect.element(reviewer).toHaveValue("Cite file:line.");
    await expect.element(everyone).toHaveValue("Edited.");
    gate.resolve();
    await expect.element(everyone).toHaveValue("Never push.");
  });

  it("refreshes an open preview when an edit leaves the byte count unchanged", async () => {
    const { stub, screen } = await openGuided();
    using _s = stub;
    await using _m = screen;
    await clickButton("Guidelines for Spec Reviewer");
    const text = field("Spec Reviewer guidelines, global defaults");
    await expect.element(text).toHaveValue("Cite file:line.");
    const reads = stub.reads.length;
    stub.previews["spec-reviewer"] = previewOf("spec-reviewer", [
      slot("global", "spec-reviewer", {
        status: "ok",
        bytes: 15,
        text: "Cite FILE:LINE.",
        revision: 6,
      }),
    ]);
    stub.roles = [IMPLEMENTER, SPECCER, REVIEWER, edited(4, "Cite FILE:LINE."), TESTER];
    emitRolesChanged(stub);
    await expect.poll(() => stub.reads.length).toBeGreaterThan(reads);
    await expect.element(text).toHaveValue("Cite FILE:LINE.");
  });

  it("keeps the draft and shows the server's message when the save is refused", async () => {
    const { stub, screen } = await openGuided();
    using _s = stub;
    await using _m = screen;
    await clickButton("Guidelines for Spec Reviewer");
    const text = field("Spec Reviewer guidelines, global defaults");
    await expect.element(text).toHaveValue("Cite file:line.");
    stub.responses.push({
      status: 422,
      body: { error: "bad_request", message: "Guidelines cannot contain NUL." },
    });
    await userEvent.fill(text, "Mine.");
    await act(() => (save().element() as HTMLElement).click());
    await expect.element(page.getByText("Guidelines cannot contain NUL.")).toBeVisible();
    await expect.element(text).toHaveValue("Mine.");
  });

  it("refuses text over 4,096 bytes before sending", async () => {
    const { stub, screen } = await openRoles();
    using _s = stub;
    await using _m = screen;
    await clickButton("Guidelines for All roles");
    const text = field("All roles guidelines, global defaults");
    await userEvent.fill(text, "a".repeat(4097));
    await expect.element(page.getByText("4,097 / 4,096 B")).toBeVisible();
    await expect.element(page.getByText("At most 4096 bytes.")).toBeVisible();
    await expect.element(save()).toBeDisabled();
    expect(puts(stub)).toHaveLength(0);
  });

  describe("use default", () => {
    const DEFAULT = "- Cite file:line.\n- Report findings.";
    const useDefault = () => page.getByRole("button", { name: "Use default", exact: true });
    const openWithDefault = async (defaultText?: string) => {
      const opened = await openGuided();
      if (defaultText !== undefined) {
        opened.stub.previews["spec-reviewer"] = { ...GUIDED_PREVIEW, defaultText };
      }
      await clickButton("Guidelines for Spec Reviewer");
      const text = field("Spec Reviewer guidelines, global defaults");
      await expect.element(text).toHaveValue("Cite file:line.");
      return { ...opened, text };
    };

    it("fills the draft without saving, then Save sends the captured revision", async () => {
      const { stub, screen, text } = await openWithDefault(DEFAULT);
      using _s = stub;
      await using _m = screen;
      await userEvent.click(useDefault());
      await expect.element(text).toHaveValue(DEFAULT);
      expect(puts(stub)).toHaveLength(0);
      await expect.element(useDefault()).not.toBeInTheDocument();
      await expect.element(save()).toBeEnabled();
      await userEvent.click(save());
      await expect.poll(() => puts(stub)).toHaveLength(1);
      expect(puts(stub)[0]).toEqual({
        method: "PUT",
        path: "/roles/spec-reviewer/guidelines",
        body: { text: DEFAULT, expectedRevision: 5 },
      });
    });

    it("does not rebase a dirty default draft when the preview refreshes", async () => {
      const { stub, screen, text } = await openWithDefault(DEFAULT);
      using _s = stub;
      await using _m = screen;
      await userEvent.click(useDefault());
      await expect.element(text).toHaveValue(DEFAULT);
      const reads = stub.reads.length;
      stub.previews["spec-reviewer"] = previewOf(
        "spec-reviewer",
        [slot("global", "spec-reviewer", { status: "ok", bytes: 7, text: "Theirs.", revision: 6 })],
        { defaultText: DEFAULT },
      );
      stub.roles = [IMPLEMENTER, SPECCER, REVIEWER, edited(6, "Theirs."), TESTER];
      emitRolesChanged(stub);
      await expect.poll(() => stub.reads.length).toBeGreaterThan(reads);
      await expect.element(text).toHaveValue(DEFAULT);
      expect(puts(stub)).toHaveLength(0);
      stub.responses.push({
        status: 409,
        body: { error: "stale", message: "Stale.", currentRevision: 6 },
      });
      await userEvent.click(save());
      await expect.poll(() => puts(stub)).toHaveLength(1);
      expect(puts(stub)[0]?.body).toEqual({ text: DEFAULT, expectedRevision: 5 });
      await expect.element(page.getByText(CHANGED)).toBeVisible();
      await expect.element(text).toHaveValue("Theirs.");
    });

    it("hides the button for a server that sends no defaultText", async () => {
      const { stub, screen } = await openWithDefault();
      using _s = stub;
      await using _m = screen;
      expect(useDefault().elements()).toHaveLength(0);
    });

    it("hides the button at root scope", async () => {
      const { stub, screen } = await openWithDefault(DEFAULT);
      using _s = stub;
      await using _m = screen;
      await expect.element(useDefault()).toBeVisible();
      await clickButton("This root");
      await expect.element(field("Spec Reviewer guidelines, this root")).toBeEnabled();
      expect(useDefault().elements()).toHaveLength(0);
    });

    it("disables the button without write scope", async () => {
      const stub = install({
        roles: [IMPLEMENTER, SPECCER, REVIEWER, GUIDED, TESTER],
        previews: { "spec-reviewer": { ...GUIDED_PREVIEW, defaultText: DEFAULT } },
      });
      state.scopes = new Set(["orchestration:operate"]);
      using _s = stub;
      await using _m = await mount();
      await clickButton("Roles");
      await clickButton(/^Specialized & custom roles/);
      await clickButton("Guidelines for Spec Reviewer");
      await expect.element(useDefault()).toBeDisabled();
    });
  });

  it("is read-only without the scope of the selected layer", async () => {
    const stub = install({
      previews: {
        _all: previewOf("*", [
          slot("global", "*", { status: "ok", bytes: 11, text: "Never push.", revision: 2 }),
          slot("root", "*"),
        ]),
      },
    });
    state.scopes = new Set(["orchestration:operate"]);
    await using _m = await mount();
    using _s = stub;
    await clickButton("Roles");
    await clickButton("Guidelines for All roles");
    const text = field("All roles guidelines, global defaults");
    await expect.element(text).toHaveValue("Never push.");
    await expect.element(text).toBeDisabled();
    await expect.element(save()).toBeDisabled();
    await expect.element(clear()).toBeDisabled();
    await clickButton("This root");
    await expect.element(field("All roles guidelines, this root")).toBeEnabled();
  });
});
