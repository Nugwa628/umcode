import { useAtomValue } from "@effect/atom-react";
import type { EnvironmentId } from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";

import { UsageLimitsSection } from "../../../components/usage/UsageLimits";
import { act, render } from "../../../../test/render";
import { cooldownsAtom } from "../clientAtoms";
import { UsageCooldowns } from "./UsageCooldowns";

const PRIMARY = "environment-primary" as EnvironmentId;
const OTHER = "environment-other" as EnvironmentId;
const API = "/api/fork/orchestration";
const NOW = Date.parse("2026-12-04T12:00:00.000Z");
const DETAIL = "You have reached your Antigravity quota for this period.";

const state = vi.hoisted(() => ({
  scopes: new Set<string>(["orchestration:operate"]),
  providers: [] as ReadonlyArray<object>,
}));

vi.mock("~/state/environments", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/environments")>()),
  usePrimaryEnvironmentId: () => "environment-primary",
  useEnvironmentProviders: () => new Map([["environment-primary", state.providers]]),
}));

vi.mock("~/hooks/useNowMinute", () => ({ useNowMinute: () => "2026-12-04T12:00" }));

vi.mock("~/state/session", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/session")>()),
  useEnvironmentScope: (_environmentId: string | null, scope: string) => state.scopes.has(scope),
}));

const antigravity = {
  instanceId: "antigravity",
  driver: "antigravity",
  displayName: "Antigravity",
  enabled: true,
  installed: true,
  version: null,
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: "2026-12-04T09:00:00.000Z",
  models: [],
  slashCommands: [],
  skills: [],
};

const quotaCooldown = {
  providerInstanceId: "antigravity",
  model: "*",
  reason: "usage_limit",
  sourceThreadId: null,
  detail: DETAIL,
  startedAt: "2026-12-04T10:00:00.000Z",
  until: new Date(NOW + 20 * 60 * 60_000).toISOString(),
};

interface Call {
  readonly method: string;
  readonly path: string;
}

interface Stub {
  cooldowns: ReadonlyArray<object>;
  deleted: boolean;
  calls: Array<Call>;
}

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

let current: Stub | undefined;
let installed = false;
let modesStream: ReadableStreamDefaultController<Uint8Array> | undefined;
const originalFetch = globalThis.fetch;
const encoder = new TextEncoder();

function install(over: Partial<Stub> = {}): Stub & Disposable {
  const stub: Stub = { cooldowns: [], deleted: true, calls: [], ...over };
  state.scopes = new Set(["orchestration:operate"]);
  state.providers = [antigravity];
  current = stub;
  if (!installed) {
    installed = true;
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const active = current;
      if (active === undefined) return originalFetch(input, init);
      const request = new Request(input, init);
      const url = new URL(request.url);
      if (!url.pathname.startsWith(API)) return new Response("not found", { status: 404 });
      const path = url.pathname.slice(API.length);
      if (path === "/modes/events") {
        return new Response(
          new ReadableStream<Uint8Array>({
            start(started) {
              modesStream = started;
              started.enqueue(encoder.encode(`data: ${JSON.stringify({ type: "ready" })}\n\n`));
            },
          }),
          { headers: { "content-type": "text/event-stream" } },
        );
      }
      if (path === "/modes") {
        return json(200, {
          version: 1,
          roots: [],
          members: [],
          roles: [],
          truncated: false,
          cooldowns: active.cooldowns,
        });
      }
      if (request.method === "DELETE" && path.startsWith("/cooldowns/")) {
        active.calls.push({ method: request.method, path });
        return json(200, { version: 1, deleted: active.deleted });
      }
      return new Response("not found", { status: 404 });
    }) as typeof fetch;
  }
  return Object.assign(stub, {
    [Symbol.dispose]: () => {
      current = undefined;
    },
  });
}

/** The modes atom is keepAlive, so a later test sees the earlier snapshot until a `roles` event refetches. */
const refetchModes = async () => {
  await expect.poll(() => modesStream).toBeDefined();
  modesStream!.enqueue(encoder.encode(`data: ${JSON.stringify({ type: "roles" })}\n\n`));
};

/** Opens the modes stream on its own, so a section without the wiring fails on its assertion. */
function KeepModesOpen() {
  useAtomValue(cooldownsAtom);
  return null;
}

const row = () => document.querySelector<HTMLElement>("[data-umcode-cooldown-row]");

const clear = () =>
  page.getByRole("button", { name: "Clear cooldown for All models on Antigravity" });

describe("usage cooldowns", () => {
  it("shows an all-models cooldown with its detail and remaining time", async () => {
    using _stub = install({ cooldowns: [quotaCooldown] });
    await using _screen = await render(<UsageCooldowns selectedEnvironmentIds={null} />);
    await refetchModes();
    await expect.element(page.getByRole("heading", { name: "Cooldowns" })).toBeVisible();
    await expect.poll(() => row()?.textContent ?? "").toContain("Antigravity · All models");
    expect(row()?.textContent).toContain(DETAIL);
    expect(row()?.textContent).toContain("20h");
  });

  it("clears with a literal * model, then drops the panel once the refetch has no cooldowns", async () => {
    using stub = install({ cooldowns: [quotaCooldown] });
    await using _screen = await render(<UsageCooldowns selectedEnvironmentIds={null} />);
    await refetchModes();
    await expect.element(clear()).toBeVisible();
    await act(() => (clear().element() as HTMLElement).click());
    await expect
      .poll(() => stub.calls)
      .toEqual([{ method: "DELETE", path: "/cooldowns/antigravity/*" }]);
    stub.cooldowns = [];
    await refetchModes();
    await expect.poll(() => row()).toBeNull();
    expect(document.body.textContent).not.toContain("Cooldowns");
  });

  it("says so when the cooldown was already gone", async () => {
    using _stub = install({ cooldowns: [quotaCooldown], deleted: false });
    await using _screen = await render(<UsageCooldowns selectedEnvironmentIds={null} />);
    await refetchModes();
    await expect.element(clear()).toBeVisible();
    await act(() => (clear().element() as HTMLElement).click());
    await expect.element(page.getByText("Already cleared.")).toBeVisible();
  });

  it("is hidden when the primary environment is not selected", async () => {
    using _stub = install({ cooldowns: [quotaCooldown] });
    await using screen = await render(<UsageCooldowns selectedEnvironmentIds={new Set([OTHER])} />);
    await refetchModes();
    await expect.poll(() => row()).toBeNull();
    expect(screen.container.textContent).toBe("");
    await screen.rerender(<UsageCooldowns selectedEnvironmentIds={new Set([PRIMARY])} />);
    await expect.poll(() => row()?.textContent ?? "").toContain("Antigravity · All models");
  });

  it("disables Clear without operate access", async () => {
    using _stub = install({ cooldowns: [quotaCooldown] });
    state.scopes = new Set();
    await using _screen = await render(<UsageCooldowns selectedEnvironmentIds={null} />);
    await refetchModes();
    await expect.element(clear()).toBeDisabled();
    await expect
      .element(page.getByText("Read-only: clearing cooldowns needs operate access."))
      .toBeVisible();
  });

  it("appears in the Usage limits section", async () => {
    using _stub = install({ cooldowns: [quotaCooldown] });
    await using _screen = await render(
      <>
        <KeepModesOpen />
        <UsageLimitsSection selectedEnvironmentIds={null} hiddenProviders={new Set()} now={NOW} />
      </>,
    );
    await refetchModes();
    await expect.poll(() => row()?.textContent ?? "").toContain("Antigravity · All models");
    expect(row()?.textContent).toContain(DETAIL);
  });
});
