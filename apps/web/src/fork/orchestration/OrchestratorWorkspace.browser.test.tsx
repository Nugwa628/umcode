import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { useState } from "react";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";

import { act, fakeTimers, render } from "../../../test/render";
import { SharedTooltipProvider } from "~/components/ui/shared-tooltip";
import { SidebarProvider } from "~/components/ui/sidebar";
import { ToastProvider } from "~/components/ui/toast";
import type { DraftId } from "~/composerDraftStore";
import { threadFamilies } from "~/state/threads";
import { makeThreadFixture } from "~/test-fixtures";
import type { ThreadRouteTarget } from "~/threadRoutes";
import { requestDiffHandoff } from "./deckState";
import { OrchestratorWorkspace } from "./OrchestratorWorkspace";
import { emptyPlanView, type PlanView } from "./planWire";
import { ForkThreadChrome } from "./ThreadChrome";

const ENVIRONMENT = "environment-workspace" as EnvironmentId;
const API = "/api/fork/orchestration";

const state = vi.hoisted(() => ({
  primary: "environment-workspace" as string | null,
  operate: true,
  configure: false,
  hiddenKeys: new Set<string>() as ReadonlySet<string>,
  hiding: false,
  deletedIds: new Set<string>() as ReadonlySet<string>,
  presentIds: new Set<string>() as ReadonlySet<string>,
  interrupts: [] as Array<unknown>,
  paneRenders: [] as Array<string>,
}));

// A pane card whose body re-runs re-creates at least one of these elements, so their renders mark which panes re-rendered.
vi.mock("./EmbeddedPaneChat", async (importOriginal) => {
  const original = await importOriginal<typeof import("./EmbeddedPaneChat")>();
  return {
    ...original,
    EmbeddedPaneChat: (props: Parameters<typeof original.EmbeddedPaneChat>[0]) => {
      state.paneRenders.push(props.threadRef.threadId);
      return <original.EmbeddedPaneChat {...props} />;
    },
  };
});

vi.mock("./QuestionMarks", async (importOriginal) => {
  const original = await importOriginal<typeof import("./QuestionMarks")>();
  return {
    ...original,
    WaitingOnParentMark: (props: Parameters<typeof original.WaitingOnParentMark>[0]) => {
      state.paneRenders.push(props.node.threadId);
      return original.WaitingOnParentMark(props);
    },
    QuestionsFromChildrenChip: (
      props: Parameters<typeof original.QuestionsFromChildrenChip>[0],
    ) => {
      state.paneRenders.push(props.node.threadId);
      return original.QuestionsFromChildrenChip(props);
    },
  };
});

vi.mock("~/state/use-atom-command", async (importOriginal) => {
  const original = await importOriginal<typeof import("~/state/use-atom-command")>();
  const { threadEnvironment } = await import("~/state/threads");
  return {
    ...original,
    useAtomCommand: ((command: Parameters<typeof original.useAtomCommand>[0]) =>
      command === (threadEnvironment.interruptTurn as unknown)
        ? async (input: unknown) => {
            state.interrupts.push(input);
            return { _tag: "Success" };
          }
        : original.useAtomCommand(command)) as typeof original.useAtomCommand,
  };
});

vi.mock("~/state/entities", async (importOriginal) => {
  const original = await importOriginal<typeof import("~/state/entities")>();
  return {
    ...original,
    useHiddenThreadKeys: () => state.hiddenKeys,
    useAnyEnvironmentHiding: () => state.hiding,
    useQuietThreadShell: (...args: Parameters<typeof original.useQuietThreadShell>) => {
      const shell = original.useQuietThreadShell(...args);
      const threadId = args[0]?.threadId;
      if (threadId !== undefined && state.deletedIds.has(threadId)) {
        return { deletedAt: "2026-01-01T00:00:00.000Z" } as never;
      }
      if (threadId !== undefined && state.presentIds.has(threadId)) {
        return makeThreadFixture({
          environmentId: ENVIRONMENT,
          id: threadId as ThreadId,
          title: threadId,
        }) as never;
      }
      return shell;
    },
  };
});

vi.mock("~/state/environments", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/environments")>()),
  usePrimaryEnvironmentId: () => state.primary,
}));

vi.mock("~/state/session", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/session")>()),
  useEnvironmentScope: (_environmentId: string | null, scope: string) =>
    scope === "relay:configure" ? state.configure : state.operate,
}));

vi.mock("~/components/workflows/useWorkflowEnvironmentIds", () => ({
  useWorkflowEnvironmentIds: () => [],
}));

const ref = (threadId: string) => scopeThreadRef(ENVIRONMENT, threadId as ThreadId);
const target = (threadId: string): ThreadRouteTarget => ({
  kind: "server",
  threadRef: ref(threadId),
});

const IMPLEMENTER = {
  slug: "implementer",
  label: "Implementer",
  kind: "core",
  glyph: "hammer",
  tint: "blue",
};

const REVIEWER = {
  slug: "reviewer",
  label: "Reviewer",
  kind: "core",
  glyph: "scan-eye",
  tint: "amber",
};

const treeNode = (threadId: string, parent: string | null, depth: number, over: object = {}) => ({
  threadId,
  taskId: null,
  parentThreadId: parent,
  depth,
  kind: depth === 0 ? "root" : "subagent",
  title: threadId,
  link: `/e/${threadId}`,
  status: "working",
  providerInstanceId: "codex",
  model: "gpt-5",
  effort: null,
  tokens: { total: 1200, unknown: false },
  role: null,
  failedOver: false,
  todo: null,
  flags: [],
  activeBackground: 0,
  pendingQuestion: false,
  startedAt: `2026-01-01T00:00:0${depth}.000Z`,
  endedAt: null,
  ...over,
});

const modeFor = (threadId: string) => ({
  threadId,
  enabled: true,
  revision: 3,
  source: "owner",
  maxDepth: 3,
  maxActive: 24,
  quietAfterMs: 540_000,
  scriptsForLeads: true,
  unassignedCanDelegate: false,
  requireReviewedPlan: false,
});

const withoutReviewGate = ({
  requireReviewedPlan: _requireReviewed,
  ...rest
}: ReturnType<typeof modeFor>) => rest;

const withoutDelegation = ({
  unassignedCanDelegate: _unassigned,
  ...rest
}: ReturnType<typeof modeFor>) => rest;

interface Stub {
  modes: {
    roots: Array<{
      threadId: string;
      maxDepth: number;
      maxActive: number;
      revision: number;
      summary: { active: number; activeScripts: number };
    }>;
    members: Array<{ threadId: string; rootThreadId: string; roleSlug: string | null }>;
    roles: Array<typeof IMPLEMENTER | typeof REVIEWER>;
    truncated: boolean;
  };
  tree: ReadonlyArray<object>;
  todos: Array<object>;
  questions: Array<object>;
  questionDetails: Map<string, object>;
  detailGets: Array<string>;
  puts: Array<Record<string, unknown>>;
  cancels: Array<string>;
  cancelReply: { status: number; body: object };
  cancelHold: Promise<void> | undefined;
  resumes: Array<{ threadId: string; body: unknown }>;
  resumeReply: { status: number; body: object };
  stopAlls: Array<unknown>;
  stopAllReply: { status: number; body: object };
  summary: { active: number; activeScripts: number };
  opsHold: Promise<void> | undefined;
  legacyMode: boolean;
  legacyReviewGate: boolean;
  promotion: { state: string; updatedAt: string } | undefined;
  plan: PlanView | undefined;
  pushModes: (event: object) => void;
  pushPlanChanged: () => void;
  pushTreeChanged: () => void;
}

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

// The primary HTTP runtime keeps the fetch it first saw, so one delegating stub serves every test.
let current: Stub | undefined;
const originalFetch = globalThis.fetch;
let installed = false;
let wrapper: typeof fetch = originalFetch;
const encoder = new TextEncoder();
let modesController: ReadableStreamDefaultController<Uint8Array> | undefined;
let opsControllers: Array<ReadableStreamDefaultController<Uint8Array>> = [];
let sequence = 0;

function pushChanged(section: "plan" | "tree") {
  const frame = encoder.encode(
    `data: ${JSON.stringify({ type: "changed", sections: [section] })}\n\n`,
  );
  for (const controller of opsControllers) {
    try {
      controller.enqueue(frame);
    } catch {
      // Closed controller from an unmounted subscription.
    }
  }
}

function installStub(rootId: string): Stub & Disposable {
  const stub: Stub = {
    modes: {
      roots: [
        {
          threadId: rootId,
          maxDepth: 3,
          maxActive: 24,
          revision: 3,
          summary: { active: 1, activeScripts: 0 },
        },
      ],
      members: [],
      roles: [IMPLEMENTER, REVIEWER],
      truncated: false,
    },
    tree: [
      treeNode(rootId, null, 0, { title: "Workspace Root", status: "working" }),
      treeNode(`${rootId}-lead-1`, rootId, 1, {
        title: "Lead One",
        status: "working",
        taskId: "task-lead-1",
        role: { slug: "implementer", label: "Implementer", glyph: "hammer", tint: "blue" },
        startedAt: "2026-01-01T00:05:00.000Z",
      }),
      treeNode(`${rootId}-worker-1`, `${rootId}-lead-1`, 2, {
        title: "Worker One",
        status: "completed",
        startedAt: "2026-01-01T00:04:00.000Z",
        endedAt: "2026-01-01T00:04:30.000Z",
      }),
      treeNode(`${rootId}-lead-2`, rootId, 1, {
        title: "Lead Two",
        status: "completed",
        role: { slug: "reviewer", label: "Reviewer", glyph: "scan-eye", tint: "amber" },
        startedAt: "2026-01-01T00:03:00.000Z",
        endedAt: "2026-01-01T00:03:30.000Z",
      }),
    ],
    todos: [],
    questions: [],
    questionDetails: new Map(),
    detailGets: [],
    puts: [],
    cancels: [],
    cancelReply: { status: 200, body: { version: 1, ok: true } },
    cancelHold: undefined,
    resumes: [],
    resumeReply: { status: 200, body: { version: 1, ok: true } },
    stopAlls: [],
    stopAllReply: {
      status: 200,
      body: {
        version: 1,
        ok: true,
        replay: false,
        scriptsCancelled: 0,
        scriptsLeft: 0,
        linkedStopping: 0,
        overflow: false,
      },
    },
    summary: { active: 1, activeScripts: 0 },
    opsHold: undefined,
    legacyMode: false,
    legacyReviewGate: false,
    promotion: undefined,
    plan: undefined,
    pushModes: (event) =>
      modesController?.enqueue(encoder.encode(`data: ${JSON.stringify(event)}\n\n`)),
    pushPlanChanged: () => pushChanged("plan"),
    pushTreeChanged: () => pushChanged("tree"),
  };
  opsControllers = [];
  current = stub;
  state.primary = ENVIRONMENT;
  state.operate = true;
  state.configure = false;
  state.hiddenKeys = new Set();
  state.hiding = false;
  state.deletedIds = new Set();
  const disposable = Object.assign(stub, {
    [Symbol.dispose]: () => {
      globalThis.fetch = originalFetch;
      current = undefined;
    },
  });
  if (installed) {
    globalThis.fetch = wrapper;
    return disposable;
  }
  installed = true;
  wrapper = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const active = current;
    if (active === undefined) return originalFetch(input, init);
    const request = new Request(input, init);
    const url = new URL(request.url);
    if (url.pathname === `${API}/modes` && request.method === "GET") {
      return json(200, { version: 1, ...active.modes });
    }
    if (url.pathname === `${API}/modes/events`) {
      const body = new ReadableStream<Uint8Array>({
        start(controller) {
          modesController = controller;
          controller.enqueue(encoder.encode(`data: ${JSON.stringify({ type: "ready" })}\n\n`));
        },
      });
      return new Response(body, { headers: { "content-type": "text/event-stream" } });
    }
    const opsMatch = new RegExp(`^${API}/threads/([^/]+)/ops$`).exec(url.pathname);
    if (opsMatch !== null && request.method === "GET") {
      await active.opsHold;
      const threadId = decodeURIComponent(opsMatch[1]!);
      return json(200, {
        version: 1,
        mode: active.legacyMode
          ? withoutDelegation(modeFor(threadId))
          : active.legacyReviewGate
            ? withoutReviewGate(modeFor(threadId))
            : modeFor(threadId),
        ...(active.promotion === undefined ? {} : { promotion: active.promotion }),
        summary: active.summary,
        tree: active.tree,
        roles: {
          roles: [],
          routes: {},
          cooldowns: [],
          shared: { global: { bytes: 0, revision: 0 }, root: { bytes: 0, revision: 0 } },
        },
        todos: active.todos,
        undelivered: [],
        holds: { total: 0, running: [], waiting: [] },
        flags: [],
        achat: null,
        questions: active.questions,
        ...(active.plan === undefined ? {} : { plan: active.plan }),
      });
    }
    const questionMatch = new RegExp(`^${API}/threads/([^/]+)/questions/([^/]+)$`).exec(
      url.pathname,
    );
    if (questionMatch !== null && request.method === "GET") {
      const questionId = decodeURIComponent(questionMatch[2]!);
      active.detailGets.push(questionId);
      const question = active.questionDetails.get(questionId);
      return question === undefined
        ? json(404, { error: "not_found", message: "That question does not exist." })
        : json(200, { version: 1, question });
    }
    const cancelMatch = new RegExp(`^${API}/threads/([^/]+)/agents/([^/]+)/cancel$`).exec(
      url.pathname,
    );
    if (cancelMatch !== null && request.method === "POST") {
      active.cancels.push(decodeURIComponent(cancelMatch[2]!));
      await active.cancelHold;
      return json(active.cancelReply.status, active.cancelReply.body);
    }
    const resumeMatch = new RegExp(`^${API}/threads/([^/]+)/members/([^/]+)/resume$`).exec(
      url.pathname,
    );
    if (resumeMatch !== null && request.method === "POST") {
      active.resumes.push({
        threadId: decodeURIComponent(resumeMatch[2]!),
        body: await request.json(),
      });
      return json(active.resumeReply.status, active.resumeReply.body);
    }
    if (
      new RegExp(`^${API}/threads/([^/]+)/stop-all$`).test(url.pathname) &&
      request.method === "POST"
    ) {
      active.stopAlls.push(await request.json());
      return json(active.stopAllReply.status, active.stopAllReply.body);
    }
    const modeMatch = new RegExp(`^${API}/threads/([^/]+)/mode$`).exec(url.pathname);
    if (modeMatch !== null && request.method === "PUT") {
      const body = (await request.json()) as Record<string, unknown>;
      active.puts.push(body);
      return json(200, {
        version: 1,
        mode: { ...modeFor(decodeURIComponent(modeMatch[1]!)), ...body, revision: 4 },
      });
    }
    if (new RegExp(`^${API}/threads/[^/]+/ops/events$`).test(url.pathname)) {
      const body = new ReadableStream<Uint8Array>({
        start(controller) {
          opsControllers.push(controller);
          controller.enqueue(encoder.encode(`data: ${JSON.stringify({ type: "ready" })}\n\n`));
        },
      });
      return new Response(body, { headers: { "content-type": "text/event-stream" } });
    }
    return new Response("not found", { status: 404 });
  }) as typeof fetch;
  globalThis.fetch = wrapper;
  return disposable;
}

const nextRootId = () => `thread-ws-${++sequence}`;

const clickElement = async (el: Element | null) => {
  expect(el).not.toBeNull();
  await act(() => (el as HTMLElement).click());
};

const workspace = (rootId: string, initialFocusThreadId: string | null = null) => (
  <SharedTooltipProvider>
    <ToastProvider>
      <SidebarProvider>
        <OrchestratorWorkspace
          key={rootId}
          shown={ref(rootId)}
          root={ref(rootId)}
          initialFocusThreadId={initialFocusThreadId}
          background={false}
        />
      </SidebarProvider>
    </ToastProvider>
  </SharedTooltipProvider>
);

describe("OrchestratorWorkspace", () => {
  it("renders the 2-zone landscape layout without a crew rail, landing on the Tree at 1440x900", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await expect
      .poll(() =>
        document
          .querySelector('[data-umcode-orch-workspace="root"]')
          ?.getAttribute("data-umcode-deck-orientation"),
      )
      .toBe("horizontal");
    await expect.element(page.getByRole("region", { name: "Coordinator" })).toBeVisible();
    await expect
      .element(page.getByRole("region", { name: "Operations and live agents" }))
      .toBeVisible();
    expect(document.querySelector('aside[aria-label="Crew hierarchy and roles"]')).toBeNull();
    expect(
      page.getByRole("button", { name: "Toggle crew and roles rail" }).elements(),
    ).toHaveLength(0);
    expect(
      [...document.querySelectorAll('[role="tab"]')].map((tab) => tab.textContent?.trim()),
    ).toEqual([expect.stringMatching(/^Tree/), "Plan", "Todos", "Scripts", "Roles & Limits"]);
    await expect
      .element(page.getByRole("tab", { name: /^Tree/ }))
      .toHaveAttribute("aria-selected", "true");

    await expect.poll(() => document.querySelector("[data-umcode-agent-tree]")).not.toBeNull();
    expect(document.querySelector("[data-umcode-agent-pane]")).toBeNull();
    const nodes = () =>
      [...document.querySelectorAll("[data-umcode-tree-node]")].map((el) =>
        el.getAttribute("data-umcode-tree-node"),
      );
    expect(nodes().toSorted()).toEqual([rootId, `${rootId}-lead-1`].toSorted());
    expect([...document.querySelectorAll("[data-umcode-tree-edge]")]).toHaveLength(1);
    expect(document.querySelector(`[data-umcode-tree-node="${rootId}"]`)?.textContent).toContain(
      "Coordinator",
    );
    expect(
      document.querySelector(`[data-umcode-tree-node="${rootId}-lead-1"]`)?.textContent,
    ).toContain("Working");
  });

  it("auto-flips to vertical orientation on portrait 900x1400 viewport", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(900, 1400);
    await using _screen = await render(workspace(rootId));

    await expect
      .poll(() =>
        document
          .querySelector('[data-umcode-orch-workspace="root"]')
          ?.getAttribute("data-umcode-deck-orientation"),
      )
      .toBe("vertical");
    expect(document.querySelector('aside[aria-label="Crew hierarchy and roles"]')).toBeNull();
    await expect.element(page.getByRole("region", { name: "Coordinator" })).toBeVisible();
    await expect
      .element(page.getByRole("region", { name: "Operations and live agents" }))
      .toBeVisible();
  });

  it("renders Coord / Ops switcher on mobile 390x844 viewport", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(390, 844);
    await using _screen = await render(workspace(rootId));

    const coordBtn = page.getByRole("button", { name: "Coord", exact: true });
    const opsBtn = page.getByRole("button", { name: "Ops", exact: true });
    await expect.element(coordBtn).toBeVisible();
    await expect.element(opsBtn).toBeVisible();

    await expect.element(page.getByRole("region", { name: "Coordinator" })).toBeVisible();
    expect(document.querySelector('section[aria-label="Operations and live agents"]')).toBeNull();

    await clickElement(opsBtn.element());
    await expect
      .element(page.getByRole("region", { name: "Operations and live agents" }))
      .toBeVisible();
    expect(document.querySelector('[data-umcode-pane="coordinator"]')).toBeNull();

    await clickElement(coordBtn.element());
    await expect.element(page.getByRole("region", { name: "Coordinator" })).toBeVisible();
    expect(document.querySelector('section[aria-label="Operations and live agents"]')).toBeNull();
  });

  it("hides completed agents behind +N done pills, reveals them via All, search or Show history", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    const card = (id: string) =>
      document.querySelector(`[data-umcode-tree-node="${rootId}-${id}"]`);
    await expect.poll(() => card("lead-1")).not.toBeNull();
    expect(card("lead-2")).toBeNull();
    expect(card("worker-1")).toBeNull();
    const pills = [...document.querySelectorAll("[data-umcode-tree-history]")].map((el) => [
      el.getAttribute("data-umcode-tree-history"),
      el.textContent,
    ]);
    expect(pills).toEqual([
      [rootId, "+1 done"],
      [`${rootId}-lead-1`, "+1 done"],
    ]);
    expect(page.getByRole("button", { name: "All (3)" }).elements()).toHaveLength(1);
    await expect
      .element(page.getByRole("button", { name: "Active 1" }))
      .toHaveAttribute("aria-pressed", "true");

    const search = page.getByPlaceholder("Search all 3 agents…");
    await search.fill("Reviewer");
    await expect.poll(() => card("lead-2")).not.toBeNull();
    expect(card("lead-1")).toBeNull();
    await userEvent.click(page.getByRole("button", { name: "Clear search" }));
    await expect.poll(() => card("lead-2")).toBeNull();
    await search.fill("worker one");
    await expect.poll(() => card("worker-1")).not.toBeNull();
    expect(card("lead-1")).not.toBeNull();
    expect(card("lead-2")).toBeNull();
    await userEvent.click(page.getByRole("button", { name: "Clear search" }));
    await expect.poll(() => card("worker-1")).toBeNull();

    await userEvent.click(
      page.getByRole("button", { name: "Show 1 completed agents under this node" }).first(),
    );
    await expect.poll(() => card("lead-2")).not.toBeNull();
    expect(card("worker-1")).toBeNull();
    await userEvent.click(
      page.getByRole("button", { name: "Hide completed agents under this node" }),
    );
    await expect.poll(() => card("lead-2")).toBeNull();

    await userEvent.click(page.getByRole("button", { name: "All (3)" }));
    await expect.poll(() => card("worker-1")).not.toBeNull();
    expect(document.querySelector("[data-umcode-tree-history]")).toBeNull();

    await userEvent.click(page.getByRole("button", { name: "Active 1" }));
    await expect.poll(() => card("worker-1")).toBeNull();
  });

  it("keeps recently ended agents in Active for 1 minute, expires them automatically, and keeps expired stopped agents resumable in All", async () => {
    const rootId = nextRootId();
    const now = Date.parse("2026-12-05T12:00:00.000Z");
    using _timers = fakeTimers();
    vi.setSystemTime(new Date(now));
    using stub = installStub(rootId);
    const id = (name: string) => `${rootId}-${name}`;
    const ago = (ms: number) => new Date(now - ms).toISOString();
    stub.tree = [
      treeNode(rootId, null, 0, { title: "Workspace Root" }),
      treeNode(id("live"), rootId, 1, { title: "live", startedAt: ago(120_000) }),
      treeNode(id("recent-done"), rootId, 1, {
        title: "recent-done",
        status: "completed",
        startedAt: ago(30_000),
        endedAt: ago(10_000),
      }),
      treeNode(id("recent-stopped"), rootId, 1, {
        title: "recent-stopped",
        status: "cancelled",
        startedAt: ago(30_000),
        endedAt: ago(10_000),
      }),
      treeNode(id("expiring-done"), rootId, 1, {
        title: "expiring-done",
        status: "completed",
        startedAt: ago(90_000),
        endedAt: ago(50_000),
      }),
      treeNode(id("old-done"), rootId, 1, {
        title: "old-done",
        status: "completed",
        startedAt: ago(300_000),
        endedAt: ago(120_000),
      }),
      treeNode(id("old-stopped"), rootId, 1, {
        title: "old-stopped",
        status: "interrupted",
        startedAt: ago(300_000),
        endedAt: ago(120_000),
      }),
    ];
    const planCreatedAt = ago(600_000);
    stub.plan = {
      ...emptyPlanView(),
      plan: {
        planId: "plan_done",
        rootThreadId: rootId,
        title: "plan_done",
        state: "active",
        policy: { rules: [], builtins: [] },
        policyRevision: 1,
        revision: 1,
        createdBy: "root",
        createdAt: planCreatedAt,
        updatedAt: planCreatedAt,
      },
      nodes: [
        {
          nodeId: "lane-a",
          title: "Lane A",
          kind: "lane",
          status: "done",
          allowEmpty: false,
          ownedFiles: [],
          produces: [],
          consumes: [],
          launchAttemptId: null,
          launchCount: 1,
          threadId: id("old-done"),
          taskId: null,
          threadEnded: true,
          worktreeBound: false,
          baseCommitSha: null,
          baseSource: null,
          verifiedHeadSha: null,
          stamp: null,
          artifactPath: null,
          notes: null,
          notesTruncated: false,
          sortKey: 1,
          revision: 1,
          createdAt: planCreatedAt,
          updatedAt: planCreatedAt,
          startedAt: null,
          finishedAt: null,
        },
      ],
    };
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    const card = (name: string) => document.querySelector(`[data-umcode-tree-node="${id(name)}"]`);
    const pill = () =>
      document.querySelector(`[data-umcode-tree-history="${rootId}"]`)?.textContent ?? null;
    const advance = async (ms: number) => {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(ms);
      });
    };

    await advance(0);
    expect(card("live")).not.toBeNull();
    expect(card("recent-done")).not.toBeNull();
    expect(card("recent-stopped")).not.toBeNull();
    expect(card("expiring-done")).not.toBeNull();
    expect(card("old-done")).toBeNull();
    expect(card("old-stopped")).toBeNull();
    expect(pill()).toBe("+2 done");
    expect(card("recent-done")?.getAttribute("data-status")).toBe("completed");
    expect(card("recent-done")?.querySelector("[data-umcode-tree-status]")?.textContent).toBe(
      "Done",
    );
    expect(card("recent-done")?.className).toContain("border-success");
    expect(page.getByRole("button", { name: "Resume recent-stopped" }).elements()).toHaveLength(1);
    expect(
      page.getByRole("button", { name: "Active 2" }).element().getAttribute("aria-pressed"),
    ).toBe("true");

    await advance(9_999);
    expect(card("expiring-done")).not.toBeNull();

    await advance(1);
    expect(card("expiring-done")).toBeNull();
    expect(card("recent-done")).not.toBeNull();
    expect(card("recent-stopped")).not.toBeNull();
    expect(pill()).toBe("+3 done");

    await advance(40_000);
    expect(card("recent-done")).toBeNull();
    expect(card("recent-stopped")).toBeNull();
    expect(pill()).toBe("+5 done");
    expect(page.getByRole("button", { name: "Active 1" }).elements()).toHaveLength(1);

    vi.useRealTimers();
    await userEvent.click(page.getByRole("button", { name: "All (6)" }));
    await expect.poll(() => card("old-stopped")).not.toBeNull();
    expect(card("old-done")).not.toBeNull();
    await expect.element(page.getByRole("button", { name: "Resume old-stopped" })).toBeVisible();
  });

  it("arms the 1-minute expiry timer when a live agent transitions to ended after mount", async () => {
    const rootId = nextRootId();
    const now = Date.parse("2026-12-05T12:00:00.000Z");
    using _timers = fakeTimers();
    vi.setSystemTime(new Date(now));
    using stub = installStub(rootId);
    const id = (name: string) => `${rootId}-${name}`;
    stub.tree = [
      treeNode(rootId, null, 0, { title: "Workspace Root" }),
      treeNode(id("worker"), rootId, 1, {
        title: "worker",
        status: "working",
        startedAt: new Date(now).toISOString(),
      }),
    ];
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    const card = (name: string) => document.querySelector(`[data-umcode-tree-node="${id(name)}"]`);
    const advance = async (ms: number) => {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(ms);
      });
    };

    await advance(0);
    expect(card("worker")?.getAttribute("data-status")).toBe("working");

    await advance(300_000);
    stub.tree = [
      treeNode(rootId, null, 0, { title: "Workspace Root" }),
      treeNode(id("worker"), rootId, 1, {
        title: "worker",
        status: "completed",
        startedAt: new Date(now).toISOString(),
        endedAt: new Date(now + 300_000).toISOString(),
      }),
    ];
    stub.pushTreeChanged();
    await advance(0);
    expect(card("worker")?.getAttribute("data-status")).toBe("completed");

    await advance(59_999);
    expect(card("worker")).not.toBeNull();

    await advance(1);
    expect(card("worker")).toBeNull();
    expect(
      document.querySelector(`[data-umcode-tree-history="${rootId}"]`)?.textContent ?? null,
    ).toBe("+1 done");
  });

  it("searches under a collapsed ancestor without losing the saved collapse", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    const card = (id: string) =>
      document.querySelector(`[data-umcode-tree-node="${rootId}-${id}"]`);
    await userEvent.click(page.getByRole("button", { name: "All (3)" }));
    await expect.poll(() => card("worker-1")).not.toBeNull();
    await userEvent.click(page.getByRole("button", { name: "Collapse Lead One" }));
    await expect.poll(() => card("worker-1")).toBeNull();

    await page.getByPlaceholder("Search all 3 agents…").fill("worker");
    await expect.poll(() => card("worker-1")).not.toBeNull();
    await userEvent.click(page.getByRole("button", { name: "Clear search" }));
    await expect.poll(() => card("worker-1")).toBeNull();
    await expect.element(page.getByRole("button", { name: "Expand Lead One" })).toBeVisible();
  });

  it("collapses and expands a parent and zooms and fits the canvas", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    stub.tree = stub.tree.map((entry) =>
      (entry as { threadId: string }).threadId === `${rootId}-worker-1`
        ? { ...entry, status: "working" }
        : entry,
    );
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    const card = (id: string) =>
      document.querySelector(`[data-umcode-tree-node="${rootId}-${id}"]`);
    await expect.poll(() => card("worker-1")).not.toBeNull();
    await userEvent.click(page.getByRole("button", { name: "Collapse Lead One" }));
    await expect.poll(() => card("worker-1")).toBeNull();
    expect(card("lead-1")).not.toBeNull();
    await userEvent.click(page.getByRole("button", { name: "Expand Lead One" }));
    await expect.poll(() => card("worker-1")).not.toBeNull();

    const readout = page.getByRole("button", { name: "Reset zoom to 100%" });
    await userEvent.click(page.getByRole("button", { name: "Zoom out" }));
    await expect.poll(() => readout.element().textContent).not.toBe("100%");
    await userEvent.click(readout);
    await expect.poll(() => readout.element().textContent).toBe("100%");
    await userEvent.click(page.getByRole("button", { name: "Zoom in" }));
    await expect.poll(() => readout.element().textContent).toBe("120%");
    await userEvent.click(page.getByRole("button", { name: "Fit to view" }));
    await expect
      .poll(() => Number.parseInt(readout.element().textContent ?? "0", 10))
      .toBeLessThanOrEqual(100);
  });

  it("pans without opening an agent when dragging a tree card and isolates Ctrl+wheel zoom", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    stub.tree = stub.tree.map((entry) =>
      (entry as { threadId: string }).threadId === `${rootId}-worker-1`
        ? { ...entry, status: "working" }
        : entry,
    );
    localStorage.clear();
    await page.viewport(900, 700);
    await using _screen = await render(workspace(rootId));

    const nodeCard = () =>
      document.querySelector<HTMLElement>(`[data-umcode-tree-node="${rootId}-lead-1"]`);
    await expect.poll(nodeCard).not.toBeNull();

    const viewport = document.querySelector<HTMLElement>("[data-node-graph-viewport]")!;
    const canvas = document.querySelector<HTMLElement>("[data-node-graph]")!;
    const readout = page.getByRole("button", { name: "Reset zoom to 100%" });

    // Zoom to max (200%) so the tree definitely overflows horizontally.
    const zoomIn = page.getByRole("button", { name: "Zoom in" });
    while (!(zoomIn.element() as HTMLButtonElement).disabled) {
      await userEvent.click(zoomIn);
    }
    await expect.poll(() => viewport.scrollWidth > viewport.clientWidth).toBe(true);
    viewport.scrollLeft = 80;
    const beforeScrollLeft = viewport.scrollLeft;

    const card = nodeCard()!;
    const rect = card.getBoundingClientRect();
    const startX = Math.round(rect.left + 20);
    const startY = Math.round(rect.top + 20);
    card.dispatchEvent(
      new PointerEvent("pointerdown", {
        bubbles: true,
        cancelable: true,
        button: 0,
        pointerId: 11,
        pointerType: "mouse",
        clientX: startX,
        clientY: startY,
      }),
    );
    window.dispatchEvent(
      new PointerEvent("pointermove", {
        bubbles: true,
        cancelable: true,
        button: 0,
        pointerId: 11,
        pointerType: "mouse",
        clientX: startX - 24,
        clientY: startY,
      }),
    );
    window.dispatchEvent(
      new PointerEvent("pointerup", {
        bubbles: true,
        cancelable: true,
        button: 0,
        pointerId: 11,
        pointerType: "mouse",
        clientX: startX - 24,
        clientY: startY,
      }),
    );
    card.dispatchEvent(new MouseEvent("click", { bubbles: true, cancelable: true, detail: 1 }));

    expect(viewport.scrollLeft).toBeGreaterThan(beforeScrollLeft);
    expect(document.querySelector(`[data-umcode-agent-pane="${rootId}-lead-1"]`)).toBeNull();
    expect(window.getSelection()?.toString() ?? "").toBe("");

    // Reset to 100%, then verify Ctrl+wheel zooms only the canvas and does not bubble outside.
    await userEvent.click(readout);
    await expect.poll(() => readout.element().textContent).toBe("100%");

    let outerWheelCount = 0;
    const outer = canvas.parentElement!;
    const onOuterWheel = () => {
      outerWheelCount += 1;
    };
    outer.addEventListener("wheel", onOuterWheel);
    try {
      const wheelEvent = new WheelEvent("wheel", {
        bubbles: true,
        cancelable: true,
        ctrlKey: true,
        deltaY: -100,
        clientX: startX,
        clientY: startY,
      });
      viewport.dispatchEvent(wheelEvent);
      expect(wheelEvent.defaultPrevented).toBe(true);
      expect(outerWheelCount).toBe(0);
      await expect
        .poll(() => Number.parseInt(readout.element().textContent ?? "0", 10))
        .toBeGreaterThan(100);
    } finally {
      outer.removeEventListener("wheel", onOuterWheel);
    }
  });

  it("opens an agent's chat with Back to Tree, splits panes and returns to the Tree", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    const pane = (id: string) =>
      document.querySelector(`[data-umcode-agent-pane="${rootId}-${id}"]`);
    await expect
      .poll(() => document.querySelector(`[data-umcode-tree-node="${rootId}-lead-1"]`))
      .not.toBeNull();
    expect(page.getByRole("button", { name: /^Open panes/ }).elements()).toHaveLength(0);

    await userEvent.click(page.getByRole("button", { name: "Lead One", exact: true }));
    await expect.poll(() => pane("lead-1")).not.toBeNull();
    expect(document.querySelector("[data-umcode-agent-tree]")).toBeNull();
    await expect.element(page.getByRole("button", { name: "Back to Tree" })).toBeVisible();

    await userEvent.click(page.getByRole("button", { name: "Back to Tree" }));
    await expect.poll(() => document.querySelector("[data-umcode-agent-tree]")).not.toBeNull();
    expect(pane("lead-1")).toBeNull();

    await userEvent.click(page.getByRole("button", { name: "All (3)" }));
    await userEvent.click(page.getByRole("button", { name: "Add Lead Two to multi-pane split" }));
    await expect.poll(() => pane("lead-2")).not.toBeNull();
    expect(pane("lead-1")).not.toBeNull();

    await userEvent.click(page.getByRole("button", { name: "Back to Tree" }));
    await expect.element(page.getByRole("button", { name: "Open panes (1)" })).toBeVisible();
    await userEvent.click(page.getByRole("button", { name: "Open panes (1)" }));
    await expect.poll(() => pane("lead-2")).not.toBeNull();

    await userEvent.click(page.getByRole("button", { name: "Close Lead One pane" }));
    await userEvent.click(page.getByRole("button", { name: "Close Lead Two pane" }));
    await expect.poll(() => document.querySelector("[data-umcode-agent-tree]")).not.toBeNull();
    expect(document.querySelector("[data-umcode-agent-pane]")).toBeNull();
    expect(page.getByRole("button", { name: /^Open panes/ }).elements()).toHaveLength(0);
  });

  it("explains a bloat flag badge in a keyboard-reachable tooltip and still opens the card", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    stub.tree = [
      treeNode(rootId, null, 0, { title: "Workspace Root", status: "idle" }),
      treeNode(`${rootId}-lead-1`, rootId, 1, {
        title: "Lead One",
        flags: [{ kind: "worker_bloat", tokens: 412_000, items: 183 }],
      }),
    ];
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    const badge = () =>
      document.querySelector<HTMLElement>(
        `[data-umcode-tree-node="${rootId}-lead-1"] [data-umcode-tree-flags]`,
      );
    await expect.poll(badge).not.toBeNull();
    expect(badge()?.textContent).toBe("1 flag");
    const wrapper = badge()!.parentElement!;
    expect(wrapper.tabIndex).toBe(0);
    expect(wrapper.getAttribute("aria-label")).toBe("Bloated · 412k tokens · 183 items");

    for (let presses = 0; presses < 40 && document.activeElement !== wrapper; presses += 1) {
      await userEvent.tab();
    }
    expect(document.activeElement).toBe(wrapper);
    await expect
      .poll(() => document.querySelector('[data-slot="tooltip-popup"]')?.textContent)
      .toContain("Bloated · 412k tokens · 183 items");

    await userEvent.click(badge()!);
    await expect
      .poll(() => document.querySelector(`[data-umcode-agent-pane="${rootId}-lead-1"]`))
      .not.toBeNull();
  });

  it("renders node todo progress without clipping at mobile and desktop viewports and opens the thread on click", async () => {
    for (const [width, height] of [
      [390, 844],
      [1440, 900],
    ] as const) {
      const rootId = nextRootId();
      const leadId = `${rootId}-lead-1`;
      using stub = installStub(rootId);
      stub.tree = [
        treeNode(rootId, null, 0, { title: "Workspace Root", status: "working" }),
        treeNode(leadId, rootId, 1, {
          title: "Lead One",
          status: "working",
          taskId: "task-lead-1",
          role: { slug: "implementer", label: "Implementer", glyph: "hammer", tint: "blue" },
          todo: { id: "todo-1", title: "Wire tree progress bar", status: "in_progress" },
          flags: [
            { kind: "worker_bloat", tokens: 412_000, items: 183 },
            { kind: "quiet", sinceMs: 600_000 },
          ],
          activeBackground: 2,
          progress: {
            done: 3,
            total: 8,
            ownDone: 1,
            ownTotal: 2,
            childrenDone: 2,
            childrenTotal: 6,
          },
        }),
      ];
      localStorage.clear();
      await page.viewport(width, height);
      await using _screen = await render(workspace(rootId));

      if (width < 640) {
        await clickElement(page.getByRole("button", { name: "Ops", exact: true }).element());
      }

      const leadCard = () =>
        document.querySelector<HTMLElement>(`[data-umcode-tree-node="${leadId}"]`);
      await expect.poll(leadCard).not.toBeNull();

      const rootCard = document.querySelector<HTMLElement>(`[data-umcode-tree-node="${rootId}"]`);
      expect(rootCard).not.toBeNull();
      expect(rootCard!.querySelector("[data-umcode-tree-progress]")).toBeNull();

      const progressRow = leadCard()!.querySelector<HTMLElement>("[data-umcode-tree-progress]");
      expect(progressRow).not.toBeNull();
      expect(progressRow!.textContent).toBe("3/8");

      const bar = progressRow!.querySelector<HTMLElement>('[role="progressbar"]');
      expect(bar).not.toBeNull();
      expect(bar!.getAttribute("aria-valuemin")).toBe("0");
      expect(bar!.getAttribute("aria-valuemax")).toBe("8");
      expect(bar!.getAttribute("aria-valuenow")).toBe("3");
      expect(bar!.getAttribute("aria-label")).toBe("Todo progress: 3 of 8");

      const articles = [
        ...document.querySelectorAll<HTMLElement>("article[data-umcode-tree-node]"),
      ];
      expect(articles.length).toBeGreaterThanOrEqual(2);
      for (const article of articles) {
        expect(article.scrollHeight).toBeLessThanOrEqual(article.clientHeight);
      }

      const bodies = [...document.querySelectorAll<HTMLElement>("[data-umcode-tree-node-body]")];
      expect(bodies.length).toBeGreaterThanOrEqual(2);
      for (const body of bodies) {
        expect(body.scrollHeight).toBeLessThanOrEqual(body.clientHeight);
      }

      await userEvent.click(progressRow!);
      await expect
        .poll(() => document.querySelector(`[data-umcode-agent-pane="${leadId}"]`))
        .not.toBeNull();
    }
  });

  it("shows still-running background work on a Done card and its pane until it ends", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    const lead = `${rootId}-lead-1`;
    const withBackground = (count: number) => [
      treeNode(rootId, null, 0, {
        title: "Workspace Root",
        status: "idle",
        activeBackground: count,
      }),
      treeNode(lead, rootId, 1, {
        title: "Lead One",
        status: "completed",
        taskId: "task-lead-1",
        activeBackground: count,
      }),
    ];
    stub.tree = withBackground(2);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    const badge = (threadId: string) =>
      document.querySelector(`[data-umcode-tree-node="${threadId}"] [data-umcode-tree-background]`);
    await expect.poll(() => badge(lead)).not.toBeNull();
    expect(badge(lead)?.textContent).toBe("2 bg");
    expect(badge(rootId)?.textContent).toBe("2 bg");
    expect(
      document.querySelector(`[data-umcode-tree-node="${lead}"] [data-umcode-tree-status]`)
        ?.textContent,
    ).toBe("Done");
    expect(page.getByRole("button", { name: "Stop Lead One" }).elements()).toHaveLength(0);

    await userEvent.click(page.getByRole("button", { name: "Lead One", exact: true }));
    const pane = () => document.querySelector<HTMLElement>(`[data-umcode-agent-pane="${lead}"]`);
    const paneBadge = () =>
      pane()?.querySelector<HTMLElement>("[data-umcode-pane-background]") ?? null;
    const paneBadgeShown = () => (paneBadge()?.getBoundingClientRect().width ?? 0) > 0;
    await expect.poll(paneBadge).not.toBeNull();
    expect(pane()!.getBoundingClientRect().width).toBeGreaterThanOrEqual(260);
    expect(paneBadge()?.textContent).toBe("2 bg");
    await expect.poll(paneBadgeShown).toBe(true);
    pane()!.style.width = "240px";
    await expect.poll(paneBadgeShown).toBe(false);
    pane()!.style.width = "";
    await expect.poll(paneBadgeShown).toBe(true);
    await userEvent.click(page.getByRole("button", { name: "Back to Tree" }));
    await expect.poll(() => badge(lead)).not.toBeNull();

    stub.tree = withBackground(0);
    stub.pushTreeChanged();
    await expect.poll(() => badge(lead)).toBeNull();
    expect(badge(rootId)).toBeNull();
  });

  it("stops an agent through the cancel route and keeps Stop usable after a failure", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    const stopButton = () => page.getByRole("button", { name: "Stop Lead One" });
    await expect.element(stopButton()).toBeEnabled();
    await userEvent.click(stopButton());
    await expect.poll(() => stub.cancels).toEqual(["task-lead-1"]);
    await expect.element(stopButton()).toBeEnabled();

    stub.cancelReply = {
      status: 409,
      body: { error: "conflict", message: "That agent already finished." },
    };
    await userEvent.click(stopButton());
    await expect.poll(() => stub.cancels).toEqual(["task-lead-1", "task-lead-1"]);
    await expect.element(stopButton()).toBeEnabled();
  });

  it("lets overlapping Stops on different agents both complete without an error", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    stub.tree = stub.tree.map((entry) =>
      (entry as { threadId: string }).threadId === `${rootId}-lead-2`
        ? { ...entry, status: "working", endedAt: null, taskId: "task-lead-2" }
        : entry,
    );
    let release = () => {};
    stub.cancelHold = new Promise<void>((resolve) => {
      release = resolve;
    });
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await userEvent.click(page.getByRole("button", { name: "Stop Lead One" }));
    await userEvent.click(page.getByRole("button", { name: "Stop Lead Two" }));
    await expect.poll(() => stub.cancels.toSorted()).toEqual(["task-lead-1", "task-lead-2"]);
    expect(page.getByRole("button", { name: "Stop Lead One" }).element()).toBeDisabled();
    release();
    await expect.element(page.getByRole("button", { name: "Stop Lead One" })).toBeEnabled();
    await expect.element(page.getByRole("button", { name: "Stop Lead Two" })).toBeEnabled();
    expect(document.body.textContent).not.toContain("Could not stop");
  });

  it("disables Stop without the operate scope", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    state.operate = false;
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await expect.element(page.getByRole("button", { name: "Stop Lead One" })).toBeDisabled();
    expect(stub.cancels).toEqual([]);
  });

  it("opens diff and terminal drawers from the Inspector and restores the Coordinator from the root card", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    expect(page.getByRole("button", { name: "Diff for Lead One" }).elements()).toHaveLength(0);
    expect(page.getByRole("button", { name: "Terminal for Lead One" }).elements()).toHaveLength(0);

    await userEvent.click(page.getByRole("button", { name: /^Lead One/ }).first());
    await userEvent.click(page.getByRole("button", { name: "Diff for Lead One" }));
    await expect.element(page.getByText("Workspace Diff")).toBeVisible();
    await userEvent.keyboard("{Escape}");
    await expect.element(page.getByRole("dialog")).not.toBeInTheDocument();
    await userEvent.click(page.getByRole("button", { name: "Terminal for Lead One" }));
    await expect
      .element(page.getByRole("dialog").getByText("Terminal", { exact: true }).first())
      .toBeVisible();
    await userEvent.keyboard("{Escape}");
    await expect.element(page.getByRole("dialog")).not.toBeInTheDocument();

    await userEvent.click(page.getByRole("button", { name: "Back to Tree" }));
    await userEvent.click(page.getByRole("button", { name: "Expand operations stage" }));
    expect(document.querySelector('[data-umcode-pane="coordinator"]')).toBeNull();
    await userEvent.click(page.getByRole("button", { name: /^Coordinator · / }));
    await expect.element(page.getByRole("region", { name: "Coordinator" })).toBeVisible();
    await expect
      .poll(() => document.activeElement?.getAttribute("data-umcode-pane"))
      .toBe("coordinator");
  });

  it("stops only the coordinator turn from the Root card, never through the cancel route", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    state.interrupts = [];
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await userEvent.click(page.getByRole("button", { name: "Stop Workspace Root" }));
    await expect
      .poll(() => state.interrupts)
      .toEqual([
        { environmentId: expect.anything(), input: { threadId: rootId, keepDelegatedTasks: true } },
      ]);
    expect(stub.cancels).toEqual([]);
  });

  it("shows exactly one of Stop or Resume on every live or stopped card", async () => {
    const rootId = nextRootId();
    const now = Date.parse("2026-12-05T12:00:00.000Z");
    vi.setSystemTime(new Date(now));
    using _clock = { [Symbol.dispose]: () => vi.useRealTimers() };
    using stub = installStub(rootId);
    stub.tree = [
      treeNode(rootId, null, 0, { title: "Workspace Root", status: "idle", activeBackground: 2 }),
      treeNode(`${rootId}-lead-1`, rootId, 1, {
        title: "Lead One",
        status: "working",
        taskId: "task-lead-1",
      }),
      treeNode(`${rootId}-lead-2`, rootId, 1, {
        title: "Lead Two",
        status: "interrupted",
        taskId: "task-lead-2",
        activeBackground: 1,
      }),
      treeNode(`${rootId}-lead-3`, rootId, 1, {
        title: "Lead Three",
        status: "cancelled",
        taskId: "task-lead-3",
        endedAt: new Date(now - 5_000).toISOString(),
      }),
    ];
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await expect.element(page.getByRole("button", { name: "Stop Workspace Root" })).toBeVisible();
    expect(page.getByRole("button", { name: "Resume Workspace Root" }).elements()).toHaveLength(0);
    await expect.element(page.getByRole("button", { name: "Stop Lead One" })).toBeVisible();
    await expect.element(page.getByRole("button", { name: "Resume Lead Two" })).toBeVisible();
    await expect.element(page.getByRole("button", { name: "Resume Lead Three" })).toBeVisible();
    expect(page.getByRole("button", { name: "Stop Lead Two" }).elements()).toHaveLength(0);
    expect(
      document.querySelector(`[data-umcode-tree-node="${rootId}-lead-3"] [data-umcode-tree-status]`)
        ?.textContent,
    ).toBe("Stopped");
  });

  it("shows a stopped root's Resume and posts the member resume route", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    stub.tree = [treeNode(rootId, null, 0, { title: "Workspace Root", status: "interrupted" })];
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await userEvent.click(page.getByRole("button", { name: "Resume Workspace Root" }));
    await expect.poll(() => stub.resumes.map((entry) => entry.threadId)).toEqual([rootId]);
    expect(stub.resumes[0]?.body).toEqual({ clientRequestId: expect.any(String) });
  });

  it("resumes a stopped child, toasts a 409 message and keeps Resume usable", async () => {
    const rootId = nextRootId();
    const now = Date.parse("2026-12-05T12:00:00.000Z");
    vi.setSystemTime(new Date(now));
    using _clock = { [Symbol.dispose]: () => vi.useRealTimers() };
    using stub = installStub(rootId);
    stub.tree = stub.tree.map((entry) =>
      (entry as { threadId: string }).threadId === `${rootId}-lead-1`
        ? { ...entry, status: "interrupted", endedAt: new Date(now - 5_000).toISOString() }
        : entry,
    );
    stub.resumeReply = {
      status: 409,
      body: {
        error: "conflict",
        reason: "not_resumable",
        message: "This agent can't resume where it stopped. Open it and send a message.",
      },
    };
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    const resumeButton = () => page.getByRole("button", { name: "Resume Lead One" });
    await expect.element(resumeButton()).toBeVisible();
    await userEvent.click(resumeButton());
    await expect
      .poll(() => stub.resumes.map((entry) => entry.threadId))
      .toEqual([`${rootId}-lead-1`]);
    await expect
      .element(
        page.getByText("This agent can't resume where it stopped. Open it and send a message."),
      )
      .toBeVisible();
    await expect.element(resumeButton()).toBeEnabled();
  });

  it("explains a 409 already_running on a stopped child that lists background work", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    stub.tree = stub.tree.map((entry) =>
      (entry as { threadId: string }).threadId === `${rootId}-lead-1`
        ? { ...entry, status: "interrupted", activeBackground: 1 }
        : entry,
    );
    stub.resumeReply = {
      status: 409,
      body: {
        error: "conflict",
        reason: "already_running",
        message: "This agent is already running.",
      },
    };
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await userEvent.click(page.getByRole("button", { name: "Resume Lead One" }));
    await expect.element(page.getByText(/is still finishing background work/)).toBeVisible();
  });

  describe("Stop all", () => {
    const stopAllButton = () => page.getByRole("button", { name: "Stop all" });
    const idleTree = (rootId: string, over: object = {}) => [
      treeNode(rootId, null, 0, { title: "Workspace Root", status: "idle", ...over }),
      treeNode(`${rootId}-lead-1`, rootId, 1, {
        title: "Lead One",
        status: "completed",
        endedAt: "2026-01-01T00:05:30.000Z",
      }),
    ];

    it("shows for a background-only root", async () => {
      const rootId = nextRootId();
      using stub = installStub(rootId);
      stub.tree = idleTree(rootId, { activeBackground: 1 });
      stub.summary = { active: 0, activeScripts: 0 };
      localStorage.clear();
      await page.viewport(1440, 900);
      await using _screen = await render(workspace(rootId));
      await expect.element(stopAllButton()).toBeVisible();
    });

    it("shows when only a script is active", async () => {
      const rootId = nextRootId();
      using stub = installStub(rootId);
      stub.tree = idleTree(rootId);
      stub.summary = { active: 0, activeScripts: 1 };
      localStorage.clear();
      await page.viewport(1440, 900);
      await using _screen = await render(workspace(rootId));
      await expect.element(stopAllButton()).toBeVisible();
    });

    it("shows for an idle root with an active child, also with the stage expanded", async () => {
      const rootId = nextRootId();
      using stub = installStub(rootId);
      stub.tree = [
        treeNode(rootId, null, 0, { title: "Workspace Root", status: "idle" }),
        treeNode(`${rootId}-lead-1`, rootId, 1, { title: "Lead One", status: "working" }),
      ];
      stub.summary = { active: 0, activeScripts: 0 };
      localStorage.clear();
      await page.viewport(1440, 900);
      await using _screen = await render(workspace(rootId));
      await expect.element(stopAllButton()).toBeVisible();
      await userEvent.click(page.getByRole("button", { name: "Expand operations stage" }));
      await expect.element(stopAllButton()).toBeVisible();
    });

    it("stays hidden while ops loads and when everything is idle", async () => {
      const rootId = nextRootId();
      using stub = installStub(rootId);
      let release = () => {};
      stub.opsHold = new Promise<void>((resolve) => {
        release = resolve;
      });
      localStorage.clear();
      await page.viewport(1440, 900);
      await using _screen = await render(workspace(rootId));
      expect(stopAllButton().elements()).toHaveLength(0);
      stub.tree = idleTree(rootId);
      stub.summary = { active: 0, activeScripts: 0 };
      release();
      await expect.poll(() => document.querySelector("[data-umcode-agent-tree]")).not.toBeNull();
      expect(stopAllButton().elements()).toHaveLength(0);
    });

    it("posts the stop-all route and toasts what is left", async () => {
      const rootId = nextRootId();
      using stub = installStub(rootId);
      stub.stopAllReply = {
        status: 200,
        body: {
          version: 1,
          ok: true,
          replay: false,
          scriptsCancelled: 1,
          scriptsLeft: 0,
          linkedStopping: 2,
          overflow: false,
        },
      };
      localStorage.clear();
      await page.viewport(1440, 900);
      await using _screen = await render(workspace(rootId));
      await userEvent.click(stopAllButton());
      await expect.poll(() => stub.stopAlls).toEqual([{ clientRequestId: expect.any(String) }]);
      await expect
        .element(page.getByText("2 linked agent(s) stop when their machine is reachable."))
        .toBeVisible();
    });
  });

  it("shows a compact all-caught-up state with Show history when no agent is live", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    stub.tree = stub.tree.map((entry) =>
      (entry as { threadId: string }).threadId === `${rootId}-lead-1`
        ? { ...entry, status: "completed" }
        : (entry as { threadId: string }).threadId === rootId
          ? { ...entry, status: "idle" }
          : entry,
    );
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await expect.element(page.getByText("All caught up · 3 completed")).toBeVisible();
    expect(document.querySelector(`[data-umcode-tree-node="${rootId}-lead-1"]`)).toBeNull();
    await userEvent.click(page.getByRole("button", { name: "Show history (3)" }));
    await expect
      .poll(() => document.querySelector(`[data-umcode-tree-node="${rootId}-lead-1"]`))
      .not.toBeNull();
    expect(document.querySelector("[data-umcode-tree-empty]")).toBeNull();
  });

  it("shows a quiet Stopping agents badge only while the promotion is stopping", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    stub.promotion = { state: "stopping", updatedAt: "2026-12-06T10:00:00.000Z" };
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await expect.element(page.getByText("Stopping agents…")).toBeVisible();
    expect(
      document.querySelector('[data-umcode-orch-promotion="stopping"]')?.getAttribute("role"),
    ).toBe("status");
  });

  it("shows no promotion badge for a settled promotion or a server without one", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    {
      await using _screen = await render(workspace(rootId));
      await expect.poll(() => document.querySelector("[data-umcode-agent-tree]")).not.toBeNull();
      expect(document.querySelector("[data-umcode-orch-promotion]")).toBeNull();
    }
    stub.promotion = { state: "notified", updatedAt: "2026-12-06T10:00:00.000Z" };
    await using _again = await render(workspace(rootId));
    await expect.poll(() => document.querySelector("[data-umcode-agent-tree]")).not.toBeNull();
    expect(document.querySelector("[data-umcode-orch-promotion]")).toBeNull();
  });

  it("shows No delegated agents yet beside the Coordinator when the tree has no members", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    stub.tree = stub.tree.slice(0, 1);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await expect.element(page.getByText("No delegated agents yet")).toBeVisible();
    expect(document.querySelector(`[data-umcode-tree-node="${rootId}"]`)).not.toBeNull();
  });

  it("switches OpsStage tabs across Tree, Plan, Todos, Scripts, and Roles & Limits and toggles expand", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    const selectTab = async (pattern: RegExp) => {
      const tab = page.getByRole("tab", { name: pattern });
      await expect.element(tab).toBeVisible();
      await clickElement(tab.element());
      await expect.poll(() => tab.element().getAttribute("aria-selected")).toBe("true");
    };

    await selectTab(/^Plan/);
    await selectTab(/^Todos/);
    await selectTab(/^Scripts/);
    await expect.element(page.getByText("No scripts have run in this thread.")).toBeVisible();

    await selectTab(/^Roles & Limits/);
    await expect.element(page.getByRole("group", { name: "Usage view" })).toBeVisible();

    await selectTab(/^Tree/);
    await expect.poll(() => document.querySelector("[data-umcode-agent-tree]")).not.toBeNull();

    await clickElement(page.getByRole("button", { name: "Expand operations stage" }).element());
    expect(document.querySelector('[data-umcode-pane="coordinator"]')).toBeNull();

    await clickElement(page.getByRole("button", { name: "Restore split workspace" }).element());
    await expect.element(page.getByRole("region", { name: "Coordinator" })).toBeVisible();
  });

  it("opens one drawer at a time with the real diff and terminal bodies and closes on Escape", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1100, 800);
    await using _screen = await render(workspace(rootId));

    await userEvent.click(page.getByRole("button", { name: "Orchestrator settings" }));
    await expect.element(page.getByText("Orchestrator Settings")).toBeVisible();
    await userEvent.keyboard("{Escape}");
    await expect.element(page.getByRole("dialog")).not.toBeInTheDocument();

    await userEvent.click(page.getByRole("button", { name: "Open coordinator diff" }));
    await expect.element(page.getByText("Workspace Diff")).toBeVisible();
    await expect.poll(() => document.querySelector("[data-umcode-workspace-diff]")).not.toBeNull();
    expect(document.body.textContent).not.toContain("Tool diffs and shell outputs");

    await userEvent.click(page.getByRole("dialog").getByRole("button", { name: "Terminal" }));
    await expect
      .element(page.getByRole("dialog").getByText("Terminal", { exact: true }).first())
      .toBeVisible();
    expect(document.querySelector("[data-umcode-workspace-diff]")).toBeNull();

    await userEvent.keyboard("{Escape}");
    await expect.element(page.getByRole("dialog")).not.toBeInTheDocument();
  });

  it("keeps ordinary standard chats mounted across standard navigation and draft promotion", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    let mounts = 0;
    function Probe() {
      const [id] = useState(() => ++mounts);
      return <div data-testid="probe">{id}</div>;
    }
    const chrome = (next: ThreadRouteTarget) => (
      <SidebarProvider>
        <ForkThreadChrome target={next} hidden={false}>
          <Probe />
        </ForkThreadChrome>
      </SidebarProvider>
    );
    await using screen = await render(chrome({ kind: "draft", draftId: "draft-1" as DraftId }));
    await expect.element(page.getByTestId("probe")).toBeVisible();
    await screen.rerender(chrome(target(`${rootId}-plain-a`)));
    await screen.rerender(chrome(target(`${rootId}-plain-b`)));
    await expect.element(page.getByTestId("probe")).toHaveTextContent("1");
    expect(mounts).toBe(1);
  });

  it("never blanks the workspace from the mobile switcher after a desktop expand", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await userEvent.click(page.getByRole("button", { name: "Expand operations stage" }));
    expect(document.querySelector('[data-umcode-pane="coordinator"]')).toBeNull();

    await page.viewport(390, 844);
    await expect.element(page.getByRole("button", { name: "Coord", exact: true })).toBeVisible();
    expect(page.getByRole("button", { name: /Expand operations stage/ }).elements()).toHaveLength(
      0,
    );
    await userEvent.click(page.getByRole("button", { name: "Coord", exact: true }));
    await expect.element(page.getByRole("region", { name: "Coordinator" })).toBeVisible();
    await userEvent.click(page.getByRole("button", { name: "Ops", exact: true }));
    await expect
      .element(page.getByRole("region", { name: "Operations and live agents" }))
      .toBeVisible();
  });

  it("resizes the splitter from the keyboard and keeps it within bounds", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    const splitter = page.getByRole("separator", { name: /Resize coordinator/ });
    await expect.element(splitter).toBeVisible();
    (splitter.element() as HTMLElement).focus();
    const before = Number(splitter.element().getAttribute("aria-valuenow"));
    await userEvent.keyboard("{ArrowLeft}");
    expect(Number(splitter.element().getAttribute("aria-valuenow"))).toBe(before + 5);
    const max = Number(splitter.element().getAttribute("aria-valuemax"));
    const min = Number(splitter.element().getAttribute("aria-valuemin"));
    await userEvent.keyboard("{End}");
    expect(Number(splitter.element().getAttribute("aria-valuenow"))).toBe(max);
    await userEvent.keyboard("{Home}");
    expect(Number(splitter.element().getAttribute("aria-valuenow"))).toBe(min);
  });

  it("keeps both panes at their minimum width at the keyboard limits of a 1000px viewport", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1000, 700);
    await using _screen = await render(workspace(rootId));

    const splitter = page.getByRole("separator", { name: /Resize coordinator/ });
    await expect.element(splitter).toBeVisible();
    (splitter.element() as HTMLElement).focus();
    const coord = () => document.querySelector('[data-umcode-pane="coordinator"]')!;
    const ops = () =>
      document.querySelector('[aria-label="Operations and live agents"]')!.parentElement!;
    const stage = () => coord().parentElement!.getBoundingClientRect();

    await userEvent.keyboard("{End}");
    expect(Number(splitter.element().getAttribute("aria-valuenow"))).toBeLessThan(64);
    expect(coord().getBoundingClientRect().width).toBeGreaterThanOrEqual(379);
    expect(ops().getBoundingClientRect().right).toBeLessThanOrEqual(stage().right + 1);

    await userEvent.keyboard("{Home}");
    expect(ops().getBoundingClientRect().width).toBeGreaterThanOrEqual(379);
    expect(coord().getBoundingClientRect().left).toBeGreaterThanOrEqual(stage().left - 1);
  });

  it("lets a member route un-maximize the coordinator so the focused member shows", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using screen = await render(workspace(rootId));

    await userEvent.click(page.getByRole("button", { name: "Maximize coordinator" }));
    expect(document.querySelector('[aria-label="Operations and live agents"]')).toBeNull();

    await screen.rerender(workspace(rootId, `${rootId}-lead-2`));
    await expect
      .element(page.getByRole("region", { name: "Operations and live agents" }))
      .toBeVisible();
    await expect
      .poll(() => document.querySelector(`[data-umcode-agent-pane="${rootId}-lead-2"]`))
      .not.toBeNull();
    await expect.element(page.getByRole("button", { name: "Maximize coordinator" })).toBeVisible();
  });

  it("keeps a pinned member the 200-node tree omits after Back to grid", async () => {
    const rootId = nextRootId();
    const outsideId = `${rootId}-outside-tree`;
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId, outsideId));

    await expect
      .poll(() => document.querySelector(`[data-umcode-agent-pane="${outsideId}"]`))
      .not.toBeNull();
    await userEvent.click(page.getByRole("button", { name: "Pin Agent" }));
    await userEvent.click(page.getByRole("button", { name: /Back to grid/ }));
    await expect
      .poll(() => document.querySelector(`[data-umcode-agent-pane="${outsideId}"]`))
      .not.toBeNull();
    expect(page.getByRole("button", { name: /Back to grid/ }).elements()).toHaveLength(0);
  });

  it("opens the diff drawer for a pending handoff once and only for its thread", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);

    requestDiffHandoff(threadKey(ref(`${rootId}-other`)));
    await using other = await render(workspace(rootId));
    await expect.element(page.getByText("Workspace Diff")).not.toBeInTheDocument();
    await other.unmount();

    requestDiffHandoff(threadKey(ref(rootId)));
    await using first = await render(workspace(rootId));
    await expect.element(page.getByText("Workspace Diff")).toBeVisible();
    await expect.poll(() => document.querySelector("[data-umcode-workspace-diff]")).not.toBeNull();
    await first.unmount();

    await using _second = await render(workspace(rootId));
    await expect.element(page.getByText("Workspace Diff")).not.toBeInTheDocument();
  });

  it("falls through to children when the thread is hidden, deleted, or blocked off-shell", async () => {
    const rootId = nextRootId();
    const memberId = `${rootId}-lead-2`;
    using stub = installStub(rootId);
    stub.modes.members = [{ threadId: memberId, rootThreadId: rootId, roleSlug: "reviewer" }];
    localStorage.clear();
    await page.viewport(1440, 900);
    const chrome = () => (
      <SidebarProvider>
        <ForkThreadChrome target={target(memberId)} hidden={false}>
          <div data-testid="member-fallback">Fallback</div>
        </ForkThreadChrome>
      </SidebarProvider>
    );

    state.hiddenKeys = new Set([threadKey(ref(memberId))]);
    await using screen = await render(chrome());
    await act(async () => stub.pushModes({ type: "changed", threadId: rootId, enabled: true }));
    await expect.element(page.getByTestId("member-fallback")).toBeVisible();

    state.hiddenKeys = new Set();
    state.deletedIds = new Set([memberId]);
    await screen.rerender(chrome());
    await expect.element(page.getByTestId("member-fallback")).toBeVisible();

    state.deletedIds = new Set();
    state.hiding = true;
    await screen.rerender(chrome());
    await expect.element(page.getByTestId("member-fallback")).toBeVisible();

    state.hiding = false;
    await screen.rerender(chrome());
    await expect
      .poll(() => screen.container.querySelector('[data-umcode-orch-workspace="root"]'))
      .not.toBeNull();
  });

  it("holds one thread family across the unlisted-member fallback and the workspace under tag hiding", async () => {
    const rootId = nextRootId();
    const memberId = `${rootId}-lead-2`;
    using stub = installStub(rootId);
    stub.modes.members = [{ threadId: memberId, rootThreadId: rootId, roleSlug: "reviewer" }];
    localStorage.clear();
    await page.viewport(1440, 900);
    const release = vi.fn();
    const mount = vi.spyOn(threadFamilies, "mount").mockReturnValue(release);
    try {
      state.hiding = true;
      const chrome = () => (
        <SidebarProvider>
          <ForkThreadChrome target={target(memberId)} hidden={false}>
            <div data-testid="member-fallback">Fallback</div>
          </ForkThreadChrome>
        </SidebarProvider>
      );
      await using screen = await render(chrome());
      await act(async () => stub.pushModes({ type: "changed", threadId: rootId, enabled: true }));
      await expect.element(page.getByTestId("member-fallback")).toBeVisible();
      expect(mount).toHaveBeenCalledTimes(1);

      state.hiding = false;
      await screen.rerender(chrome());
      await expect
        .poll(() => screen.container.querySelector('[data-umcode-orch-workspace="root"]'))
        .not.toBeNull();
      expect(mount).toHaveBeenCalledTimes(1);
      expect(release).not.toHaveBeenCalled();
    } finally {
      mount.mockRestore();
      state.hiding = false;
    }
  });

  it("keeps the root family mounted and diff handoff open across sibling navigation while tag hiding stays on", async () => {
    const rootId = nextRootId();
    const memberA = `${rootId}-lead-1`;
    const memberB = `${rootId}-lead-2`;
    using stub = installStub(rootId);
    stub.modes.members = [
      { threadId: memberA, rootThreadId: rootId, roleSlug: "implementer" },
      { threadId: memberB, rootThreadId: rootId, roleSlug: "reviewer" },
    ];
    localStorage.clear();
    await page.viewport(1440, 900);
    const release = vi.fn(() => {
      state.presentIds = new Set();
    });
    const mount = vi.spyOn(threadFamilies, "mount").mockImplementation((_reg, _env, id) => {
      if (id === rootId) state.presentIds = new Set([memberA, memberB]);
      return release;
    });
    try {
      state.hiding = true;
      state.presentIds = new Set();
      const chrome = (threadId: string) => (
        <SidebarProvider>
          <ForkThreadChrome target={target(threadId)} hidden={false}>
            <div data-testid="member-fallback">Fallback</div>
          </ForkThreadChrome>
        </SidebarProvider>
      );
      await using screen = await render(chrome(memberA));
      await act(async () => stub.pushModes({ type: "changed", threadId: rootId, enabled: true }));
      expect(mount).toHaveBeenCalledWith(expect.anything(), ENVIRONMENT, rootId);
      await screen.rerender(chrome(memberA));
      await expect
        .poll(() => screen.container.querySelector('[data-umcode-orch-workspace="root"]'))
        .not.toBeNull();

      requestDiffHandoff(threadKey(ref(memberB)));
      await screen.rerender(chrome(memberB));
      await expect.element(page.getByRole("heading", { name: "Workspace Diff" })).toBeVisible();
      expect(mount).toHaveBeenCalledTimes(1);
      expect(release).not.toHaveBeenCalled();
    } finally {
      mount.mockRestore();
      state.hiding = false;
      state.presentIds = new Set();
    }
  });

  it("sends only changed settings with the loaded revision and rejects out-of-range values", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await userEvent.click(page.getByRole("button", { name: "Orchestrator settings" }));
    const depth = page.getByLabelText(/^Max depth/);
    await expect.element(depth).toBeVisible();
    await userEvent.fill(depth, "6");
    await userEvent.click(page.getByRole("button", { name: "Save settings" }));
    await expect
      .element(page.getByText("Max depth must be a whole number from 1 to 4."))
      .toBeVisible();
    expect(stub.puts).toHaveLength(0);

    await userEvent.fill(depth, "2");
    await userEvent.click(page.getByRole("button", { name: "Save settings" }));
    await expect.element(page.getByText("Settings saved.")).toBeVisible();
    expect(stub.puts).toEqual([{ enabled: true, expectedRevision: 3, maxDepth: 2 }]);
  });

  it("sends unassignedCanDelegate only when its toggle changes", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await userEvent.click(page.getByRole("button", { name: "Orchestrator settings" }));
    const toggle = page.getByRole("switch", { name: "Role-less children can delegate" });
    await expect.element(toggle).toBeVisible();
    await expect.element(toggle).not.toBeChecked();
    await userEvent.click(toggle);
    await userEvent.click(page.getByRole("button", { name: "Save settings" }));
    await expect.element(page.getByText("Settings saved.")).toBeVisible();
    expect(stub.puts).toEqual([
      { enabled: true, expectedRevision: 3, unassignedCanDelegate: true },
    ]);
  });

  it("disables the delegation toggle and sends nothing for it when the server omits the setting", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    stub.legacyMode = true;
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await userEvent.click(page.getByRole("button", { name: "Orchestrator settings" }));
    const toggle = page.getByRole("switch", { name: "Role-less children can delegate" });
    await expect.element(toggle).toBeVisible();
    await expect.element(toggle).toBeDisabled();
    await expect.element(page.getByText(/This server is too old to set this/)).toBeVisible();
    await userEvent.fill(page.getByLabelText(/^Max depth/), "2");
    await userEvent.click(page.getByRole("button", { name: "Save settings" }));
    await expect.element(page.getByText("Settings saved.")).toBeVisible();
    expect(stub.puts).toEqual([{ enabled: true, expectedRevision: 3, maxDepth: 2 }]);
  });

  it("sends requireReviewedPlan only when its toggle changes", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await userEvent.click(page.getByRole("button", { name: "Orchestrator settings" }));
    const toggle = page.getByRole("switch", { name: "Require reviewed plan for implementers" });
    await expect.element(toggle).toBeVisible();
    await expect.element(toggle).not.toBeChecked();
    await expect
      .element(
        page.getByText(
          "Implementer, tester and role-less agents start only after a spec-reviewer or you approve the active plan.",
        ),
      )
      .toBeVisible();
    await userEvent.fill(page.getByLabelText(/^Max depth/), "2");
    await userEvent.click(page.getByRole("button", { name: "Save settings" }));
    await expect.element(page.getByText("Settings saved.")).toBeVisible();
    expect(stub.puts).toEqual([{ enabled: true, expectedRevision: 3, maxDepth: 2 }]);

    await userEvent.click(toggle);
    await userEvent.click(page.getByRole("button", { name: "Save settings" }));
    await expect.poll(() => stub.puts).toHaveLength(2);
    expect(stub.puts[1]).toEqual({
      enabled: true,
      expectedRevision: 4,
      requireReviewedPlan: true,
    });
  });

  it("disables the review toggle and sends nothing for it when the server omits the setting", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    stub.legacyReviewGate = true;
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await userEvent.click(page.getByRole("button", { name: "Orchestrator settings" }));
    const toggle = page.getByRole("switch", { name: "Require reviewed plan for implementers" });
    await expect.element(toggle).toBeVisible();
    await expect.element(toggle).toBeDisabled();
    await expect.element(page.getByText(/This server is too old to set this/)).toBeVisible();
    await userEvent.fill(page.getByLabelText(/^Max depth/), "2");
    await userEvent.click(page.getByRole("button", { name: "Save settings" }));
    await expect.element(page.getByText("Settings saved.")).toBeVisible();
    expect(stub.puts).toEqual([{ enabled: true, expectedRevision: 3, maxDepth: 2 }]);
  });

  it("opens a Todos owner in the Tree stage instead of the right panel", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    stub.todos = [
      {
        threadId: rootId,
        id: "t1",
        title: "Review the diff",
        status: "pending",
        front: null,
        doneCondition: null,
        ref: null,
        ownerThreadId: `${rootId}-lead-2`,
        originThreadId: rootId,
        checklist: [],
        journal: [],
        sortKey: 1,
        revision: 1,
        createdAt: "2026-12-04T10:00:00.000Z",
        updatedAt: "2026-12-04T10:00:00.000Z",
        closedAt: null,
        closedBy: null,
        handedUpFrom: null,
      },
    ];
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId));

    await userEvent.click(page.getByRole("tab", { name: /^Todos/ }));
    await userEvent.click(page.getByRole("button", { name: "Open owner Lead Two" }));
    await expect
      .element(page.getByRole("tab", { name: /^Tree/ }))
      .toHaveAttribute("aria-selected", "true");
    await expect
      .poll(() => document.querySelector(`[data-umcode-agent-pane="${rootId}-lead-2"]`))
      .not.toBeNull();
  });

  it("opens a focused member the 200-node tree omits and starts on Ops in a narrow view", async () => {
    const rootId = nextRootId();
    using _stub = installStub(rootId);
    localStorage.clear();
    await page.viewport(390, 844);
    await using _screen = await render(workspace(rootId, `${rootId}-outside-tree`));

    await expect
      .element(page.getByRole("region", { name: "Operations and live agents" }))
      .toBeVisible();
    await expect
      .poll(() => document.querySelector(`[data-umcode-agent-pane="${rootId}-outside-tree"]`))
      .not.toBeNull();
    expect(document.body.textContent).not.toContain("No delegated agents yet");
  });

  it("passes standard threads through ForkThreadChrome untouched and focuses member threads inside parent workspace", async () => {
    const rootId = nextRootId();
    const memberId = `${rootId}-lead-2`;
    const standardId = `${rootId}-plain`;
    using stub = installStub(rootId);
    stub.modes.members = [{ threadId: memberId, rootThreadId: rootId, roleSlug: "reviewer" }];
    localStorage.clear();
    await page.viewport(1440, 900);

    await using standard = await render(
      <SidebarProvider>
        <ForkThreadChrome target={target(standardId)} hidden={false}>
          <div data-testid="standard-chat">Standard chat body</div>
        </ForkThreadChrome>
      </SidebarProvider>,
    );
    await act(async () => stub.pushModes({ type: "changed", threadId: rootId, enabled: true }));
    await expect.element(page.getByText("Standard chat body")).toBeVisible();
    expect(standard.container.querySelector('[data-umcode-orch-workspace="root"]')).toBeNull();
    await standard.unmount();

    await using member = await render(
      <SidebarProvider>
        <ForkThreadChrome target={target(memberId)} hidden={false}>
          <div data-testid="member-fallback">Fallback</div>
        </ForkThreadChrome>
      </SidebarProvider>,
    );
    await act(async () => stub.pushModes({ type: "changed", threadId: rootId, enabled: true }));
    await expect
      .poll(() => member.container.querySelector('[data-umcode-orch-workspace="root"]'))
      .not.toBeNull();
    await expect
      .poll(() => member.container.querySelector(`[data-umcode-agent-pane="${memberId}"]`))
      .not.toBeNull();
    await expect.element(page.getByRole("button", { name: /Back to grid/ })).toBeVisible();
    expect(member.container.querySelector('[data-testid="member-fallback"]')).toBeNull();
  });

  describe("agent questions", () => {
    const NOW = "2026-12-05T12:00:00.000Z";
    const ASKED_AT = "2026-12-05T11:57:00.000Z";
    const frozenClock = (): Disposable => {
      vi.setSystemTime(new Date(NOW));
      return { [Symbol.dispose]: () => vi.useRealTimers() };
    };

    const mark = (rootId: string, id: string, depth: number, over: object = {}) =>
      treeNode(`${rootId}-${id}`, depth === 1 ? rootId : `${rootId}-lead`, depth, {
        title: id,
        ...over,
      });

    const strip = () => document.querySelector("[data-umcode-action-strip]");

    it("keeps parent-bound questions and depth 2+ user input out of the owner strip and hold count", async () => {
      const rootId = nextRootId();
      using _clock = frozenClock();
      using stub = installStub(rootId);
      stub.tree = [
        treeNode(rootId, null, 0, { title: "Workspace Root" }),
        mark(rootId, "lead", 1, {
          title: "Lead",
          openQuestion: {
            questionId: "q1",
            toThreadId: rootId,
            blocking: true,
            createdAt: NOW,
          },
        }),
        mark(rootId, "deep-input", 2, {
          title: "Deep Input",
          status: "input",
          pendingQuestion: true,
          pendingRequestKind: "user_input",
        }),
      ];
      localStorage.clear();
      await page.viewport(1440, 900);
      await using _screen = await render(workspace(rootId));

      const deep = () => document.querySelector(`[data-umcode-tree-node="${rootId}-deep-input"]`);
      await expect.poll(deep).not.toBeNull();
      expect(strip()).toBeNull();
      expect(document.body.textContent).not.toMatch(/\d+ holds?\b/);
      expect(deep()?.className).not.toContain("border-warning");
    });

    it("keeps a depth 3 approval and a depth 1 user input as owner attention", async () => {
      const rootId = nextRootId();
      using _clock = frozenClock();
      using stub = installStub(rootId);
      stub.tree = [
        treeNode(rootId, null, 0, { title: "Workspace Root" }),
        mark(rootId, "lead", 1, {
          title: "Lead",
          status: "input",
          pendingQuestion: true,
          pendingRequestKind: "user_input",
        }),
        treeNode(`${rootId}-deep`, `${rootId}-lead`, 3, {
          title: "Deep Approver",
          status: "input",
          pendingQuestion: true,
          pendingRequestKind: "approval",
        }),
      ];
      localStorage.clear();
      await page.viewport(1440, 900);
      await using _screen = await render(workspace(rootId));

      await expect.poll(strip).not.toBeNull();
      await expect.element(page.getByRole("button", { name: "2 holds" })).toBeVisible();
      expect(strip()?.textContent).toContain("is waiting for your input");
    });

    it("shows the root's own pending input in the owner strip", async () => {
      const rootId = nextRootId();
      using _clock = frozenClock();
      using stub = installStub(rootId);
      stub.tree = [
        treeNode(rootId, null, 0, {
          title: "Workspace Root",
          status: "input",
          pendingQuestion: true,
          pendingRequestKind: "user_input",
        }),
        mark(rootId, "lead", 1, { title: "Lead" }),
      ];
      localStorage.clear();
      await page.viewport(1440, 900);
      await using _screen = await render(workspace(rootId));

      await expect.poll(strip).not.toBeNull();
      expect(strip()?.textContent).toContain("Workspace Root is waiting for your input");
      await expect.element(page.getByRole("button", { name: "1 hold" })).toBeVisible();

      await userEvent.click(page.getByRole("button", { name: "Expand operations stage" }));
      expect(document.querySelector('[data-umcode-pane="coordinator"]')).toBeNull();
      await userEvent.click(page.getByRole("button", { name: "Open chat" }));
      await expect.element(page.getByRole("region", { name: "Coordinator" })).toBeVisible();
    });

    it("shows a muted ? on the asker and a count chip on the target that focuses the asker", async () => {
      const rootId = nextRootId();
      using _clock = frozenClock();
      const askedAt = ASKED_AT;
      using stub = installStub(rootId);
      stub.tree = [
        treeNode(rootId, null, 0, { title: "Workspace Root" }),
        mark(rootId, "lead", 1, { title: "Lead One", questionsToAnswer: 2 }),
        mark(rootId, "late", 2, {
          title: "Late Asker",
          startedAt: "2026-01-01T00:09:00.000Z",
          openQuestion: {
            questionId: "q-late",
            toThreadId: `${rootId}-lead`,
            blocking: true,
            createdAt: NOW,
          },
        }),
        mark(rootId, "early", 2, {
          title: "Early Asker",
          startedAt: "2026-01-01T00:01:00.000Z",
          openQuestion: {
            questionId: "q-early",
            toThreadId: `${rootId}-lead`,
            blocking: true,
            createdAt: askedAt,
          },
        }),
        mark(rootId, "native", 2, {
          title: "Native Asker",
          status: "input",
          pendingQuestion: true,
          pendingRequestKind: "user_input",
        }),
      ];
      localStorage.clear();
      await page.viewport(1440, 900);
      await using _screen = await render(workspace(rootId));

      const rail = () => document.querySelector("[data-umcode-agent-tree]");
      await expect
        .poll(() => rail()?.querySelectorAll("[data-umcode-waiting-on-parent]").length)
        .toBe(3);
      const labels = [...rail()!.querySelectorAll("[data-umcode-waiting-on-parent]")].map((el) =>
        el.getAttribute("aria-label"),
      );
      expect(labels).toContain("Asked Lead One · 3m");
      expect(labels).toContain("Waiting on parent");
      const markClass = rail()?.querySelector("[data-umcode-waiting-on-parent]")?.className;
      expect(markClass).toContain("border-purple-500/70");
      expect(markClass).not.toMatch(/red|amber|warning|info|animate/);
      expect(strip()).toBeNull();

      const chip = rail()!.querySelector<HTMLElement>("[data-umcode-questions-chip]");
      expect(chip?.textContent).toBe("2 questions from children");
      await clickElement(chip);
      await expect
        .poll(() => document.querySelector(`[data-umcode-agent-pane="${rootId}-early"]`))
        .not.toBeNull();
      expect(document.querySelector(`[data-umcode-agent-pane="${rootId}-late"]`)).toBeNull();
      const earlyPane = document.querySelector(`[data-umcode-agent-pane="${rootId}-early"]`);
      expect(earlyPane?.className).toContain("border-purple-500/70");
      expect(earlyPane?.className).not.toContain("border-warning");
      await expect.element(page.getByRole("button", { name: /Back to grid/ })).toBeVisible();
    });

    it("lists open agent questions collapsed and fetches the full text only on expand", async () => {
      const rootId = nextRootId();
      using _clock = frozenClock();
      using stub = installStub(rootId);
      stub.tree = [
        treeNode(rootId, null, 0, { title: "Workspace Root" }),
        mark(rootId, "lead", 1, { title: "Lead One" }),
        mark(rootId, "kid", 2, { title: "Kid A" }),
      ];
      stub.questions = [
        {
          questionId: "q1",
          askerThreadId: `${rootId}-kid`,
          targetThreadId: `${rootId}-lead`,
          depth: 2,
          blocking: true,
          escalatedAs: null,
          createdAt: NOW,
          preview: "Which database should the cache use?",
        },
        {
          questionId: "q2",
          askerThreadId: `${rootId}-lead`,
          targetThreadId: rootId,
          depth: 1,
          blocking: false,
          escalatedAs: "esc-1",
          createdAt: NOW,
          preview: "May we drop the legacy route?",
        },
      ];
      stub.questionDetails.set("q1", {
        ...(stub.questions[0] as object),
        rootThreadId: rootId,
        status: "open",
        question: "Which database should the cache use, given Redis is down?",
        context: "Redis is unavailable in CI.",
        options: [{ label: "sqlite", detail: "local file" }, { label: "memory" }],
        escalatedFrom: null,
        answer: null,
        answeredBy: null,
        closeReason: null,
        closedAt: null,
      });
      localStorage.clear();
      await page.viewport(1440, 900);
      await using _screen = await render(workspace(rootId));

      await userEvent.click(page.getByRole("tab", { name: /^Todos/ }));
      const group = page.getByRole("button", { name: "Agent questions (2)" });
      await expect.element(group).toBeVisible();
      await expect.element(group).toHaveAttribute("aria-expanded", "false");
      expect(document.querySelector("[data-umcode-question]")).toBeNull();

      await userEvent.click(group);
      await expect.element(page.getByText("Kid A → Lead One")).toBeVisible();
      await expect.element(page.getByText("Which database should the cache use?")).toBeVisible();
      await expect.element(page.getByText("escalated")).toBeVisible();
      expect(stub.detailGets).toEqual([]);

      await userEvent.click(page.getByRole("button", { name: /Kid A → Lead One/ }));
      await expect
        .element(page.getByText("Which database should the cache use, given Redis is down?"))
        .toBeVisible();
      await expect.element(page.getByText("Redis is unavailable in CI.")).toBeVisible();
      await expect.element(page.getByText("sqlite")).toBeVisible();
      expect(stub.detailGets).toEqual(["q1"]);
    });

    it("shows no Agent questions group without open questions", async () => {
      const rootId = nextRootId();
      using _clock = frozenClock();
      using _stub = installStub(rootId);
      localStorage.clear();
      await page.viewport(1440, 900);
      await using _screen = await render(workspace(rootId));

      await userEvent.click(page.getByRole("tab", { name: /^Todos/ }));
      await expect
        .element(page.getByRole("tab", { name: /^Todos/ }))
        .toHaveAttribute("aria-selected", "true");
      expect(document.body.textContent).not.toContain("Agent questions");
    });
  });
});

// React swaps a host element's props on each commit that re-renders it, so a kept handler means the pane card did not re-run.
const closeButtonClick = (title: string): unknown => {
  const node = document.querySelector(`button[aria-label="Close ${title} pane"]`);
  if (node === null) return null;
  const key = Object.keys(node).find((name) => name.startsWith("__reactProps$"));
  if (key === undefined) return null;
  return (node as unknown as Record<string, { readonly onClick?: unknown }>)[key]?.onClick ?? null;
};

describe("OrchestratorWorkspace render isolation", () => {
  it("keeps an open pane card from re-rendering when the tree changes elsewhere", async () => {
    const rootId = nextRootId();
    using stub = installStub(rootId);
    const workingLead = (id: string, title: string, startedAt: string) =>
      treeNode(`${rootId}-${id}`, rootId, 1, {
        title,
        status: "working",
        taskId: `task-${id}`,
        startedAt,
      });
    stub.tree = [...stub.tree, workingLead("lead-3", "Lead Three", "2026-01-01T00:06:00.000Z")];
    localStorage.clear();
    await page.viewport(1440, 900);
    await using _screen = await render(workspace(rootId, `${rootId}-lead-1`));

    const treeBadge = () =>
      document.querySelector("[data-umcode-tab-badge=tree]")?.textContent ?? null;
    await expect
      .poll(() => document.querySelector(`[data-umcode-agent-pane="${rootId}-lead-1"]`))
      .not.toBeNull();
    await expect.poll(treeBadge).toBe("2");
    expect(state.paneRenders.filter((threadId) => threadId.endsWith("-lead-1"))).not.toEqual([]);
    const closeClick = closeButtonClick("Lead One");
    expect(closeClick).toBeTypeOf("function");

    state.paneRenders.length = 0;
    stub.tree = [...stub.tree, workingLead("lead-4", "Lead Four", "2026-01-01T00:07:00.000Z")];
    stub.pushTreeChanged();
    await expect.poll(treeBadge).toBe("3");

    expect(state.paneRenders.filter((threadId) => threadId.endsWith("-lead-1"))).toEqual([]);
    expect(closeButtonClick("Lead One")).toBe(closeClick);
  });
});
