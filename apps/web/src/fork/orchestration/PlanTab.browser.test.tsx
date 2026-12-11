import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";

import { act, render } from "../../../test/render";
import { getClientSettings } from "~/hooks/useSettings";
import { rightPanelHostRef, useRightPanelStore } from "~/rightPanelStore";
import { PlanTab } from "./PlanTab";
import { serveFakeOps } from "./opsFakeStream";
import {
  emptyPlanView,
  type DecisionView,
  type FindingView,
  type PlanNodeView,
  type PlanReviewView,
  type PlanView,
} from "./planWire";

const ENVIRONMENT = "environment-plan" as EnvironmentId;
const API = "/api/fork/orchestration";
const HIDE_DONE_KEY = "umcode:orch:plan-hide-done";
const ref = (threadId: string) => scopeThreadRef(ENVIRONMENT, threadId as ThreadId);

const state = vi.hoisted(() => ({ operate: true, confirm: async (_message: string) => true }));

vi.mock("~/localApi", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/localApi")>()),
  readLocalApi: () => ({ dialogs: { confirm: (message: string) => state.confirm(message) } }),
}));

vi.mock("~/state/session", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/session")>()),
  useEnvironmentScope: () => state.operate,
}));

const node = (nodeId: string, over: Partial<PlanNodeView> = {}): PlanNodeView => ({
  nodeId,
  title: `Node ${nodeId}`,
  kind: "lane",
  status: "pending",
  allowEmpty: false,
  ownedFiles: [],
  produces: [],
  consumes: [],
  launchAttemptId: null,
  launchCount: 0,
  threadId: null,
  taskId: null,
  threadEnded: false,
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
  createdAt: "2026-12-04T10:00:00.000Z",
  updatedAt: "2026-12-04T10:00:00.000Z",
  startedAt: null,
  finishedAt: null,
  ...over,
});

const finding = (findingId: string, over: Partial<FindingView> = {}): FindingView => ({
  findingId,
  source: "review",
  severity: "P1",
  summary: `Finding ${findingId}`,
  nodeId: null,
  status: "open",
  deferredBy: null,
  note: null,
  noteTruncated: false,
  createdBy: "root",
  closedBy: null,
  revision: 1,
  createdAt: "2026-12-04T10:00:00.000Z",
  updatedAt: "2026-12-04T10:00:00.000Z",
  ...over,
});

const decision = (decisionId: string, over: Partial<DecisionView> = {}): DecisionView => ({
  decisionId,
  nodeId: `dec-${decisionId.toLowerCase()}`,
  question: `Question for ${decisionId}?`,
  options: [
    { id: "opt-a", label: "Option A" },
    { id: "opt-b", label: "Option B" },
  ],
  linkedFindingIds: [],
  deferredFindingIds: [],
  prerequisites: [],
  status: "pending",
  answer: null,
  answerTruncated: false,
  optionId: null,
  resolvedBy: null,
  resolvedAt: null,
  createdBy: "root",
  revision: 1,
  createdAt: "2026-12-04T10:00:00.000Z",
  updatedAt: "2026-12-04T10:00:00.000Z",
  ...over,
});

const activePlan = (over: Partial<PlanView> = {}, planId = "plan_1", revision = 1): PlanView => ({
  ...emptyPlanView(),
  plan: {
    planId,
    rootThreadId: "root",
    title: "Implementation Plan",
    state: "active",
    policy: { rules: [], builtins: [] },
    policyRevision: 1,
    revision,
    createdBy: "root",
    createdAt: "2026-12-04T10:00:00.000Z",
    updatedAt: "2026-12-04T10:00:00.000Z",
  },
  ...over,
});

interface Posted {
  readonly path: string;
  readonly body: Record<string, unknown> | null;
}

interface Stub {
  planResponse: { status: number; body: unknown };
  planHandler?: (path: string) => { status: number; body: unknown };
  mutationResponse: { status: number; body: unknown };
  postHandler?: (posted: Posted) => Promise<{ status: number; body: unknown }>;
  planFetches: number;
  stream: ReturnType<typeof serveFakeOps>;
  subscriptionsFor: (threadId: string) => number;
  posts: Array<Posted>;
  publishPlanChanged: () => Promise<void>;
}

const originalFetch = globalThis.fetch;
let installed = false;
let wrapper: typeof fetch = originalFetch;
let current: Stub | undefined;
// A store kept alive from an earlier test resubscribes its old thread; only this test's threads count as reads.
const minted = new Set<string>();

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

function installStub(planView: PlanView = activePlan()): Stub & Disposable {
  const stub: Stub = {
    planResponse: { status: 200, body: { version: 1, plan: planView } },
    mutationResponse: { status: 200, body: null },
    planFetches: 0,
    stream: serveFakeOps({
      sections: (root) => {
        const reply =
          stub.planHandler === undefined
            ? stub.planResponse
            : stub.planHandler(`/threads/${root}/ops`);
        return reply.body as { plan: PlanView };
      },
      onSnapshot: (root, interests) => {
        if (minted.has(root) && interests.has("plan")) stub.planFetches += 1;
      },
    }),
    subscriptionsFor: (threadId) =>
      stub.stream.inputs.filter((input) => input.roots.some((root) => root.threadId === threadId))
        .length,
    posts: [],
    publishPlanChanged: async () => {
      stub.stream.refresh();
      await act(async () => undefined);
    },
  };
  localStorage.clear();
  localStorage.setItem(HIDE_DONE_KEY, "false");
  state.operate = true;
  state.confirm = async () => true;
  useRightPanelStore.setState({ byThreadKey: {}, threadPanelVisibilityByThreadKey: {} });
  current = stub;
  const disposable = Object.assign(stub, {
    [Symbol.dispose]: () => {
      globalThis.fetch = originalFetch;
      current = undefined;
      stub.stream[Symbol.dispose]();
      minted.clear();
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
    if (!url.pathname.startsWith(API)) return new Response("not found", { status: 404 });
    const path = url.pathname.slice(API.length);

    if (request.method === "POST" && /^\/threads\/[^/]+\/plans\//.test(path)) {
      const text = await request.text();
      const posted: Posted = {
        path,
        body: text === "" ? null : (JSON.parse(text) as Record<string, unknown>),
      };
      active.posts.push(posted);
      const reply =
        active.postHandler === undefined
          ? active.mutationResponse
          : await active.postHandler(posted);
      return json(reply.status, reply.body);
    }

    return new Response("not found", { status: 404 });
  }) as typeof fetch;
  globalThis.fetch = wrapper;
  return disposable;
}

let seq = 0;
const nextThread = (prefix: string) => {
  const threadId = `${prefix}-${++seq}`;
  minted.add(threadId);
  return threadId;
};

const mountPlan = async (threadId: string) => {
  const rootRef = ref(threadId);
  await page.viewport(1200, 900);
  return render(<PlanTab shown={rootRef} panelRef={rootRef} root={rootRef} />);
};

const press = async (name: string | RegExp) => {
  const button = page.getByRole("button", { name, exact: typeof name === "string" });
  await expect.element(button).toBeVisible();
  await act(() => (button.element() as HTMLElement).click());
};

const typeInto = async (element: HTMLInputElement | HTMLTextAreaElement, value: string) => {
  const proto =
    element instanceof HTMLTextAreaElement
      ? HTMLTextAreaElement.prototype
      : HTMLInputElement.prototype;
  const set = Object.getOwnPropertyDescriptor(proto, "value")!.set!;
  await act(async () => {
    set.call(element, value);
    element.dispatchEvent(new Event("input", { bubbles: true }));
  });
};

describe("PlanTab states and lazy fetch", () => {
  it("renders Unsupported on an unsupported server in a single subscription without retrying", async () => {
    using stub = installStub();
    stub.stream.unsupported = true;
    const threadId = nextThread("old-server");
    await using _screen = await mountPlan(threadId);
    await expect.element(page.getByText("Plan DAG requires a newer server build.")).toBeVisible();
    expect(stub.planFetches).toBe(0);
    expect(stub.subscriptionsFor(threadId)).toBe(1);
  });

  it("renders empty state explaining t3_orch_plan when plan is null", async () => {
    using stub = installStub(emptyPlanView());
    const threadId = nextThread("empty-plan");
    await using _screen = await mountPlan(threadId);
    await expect.element(page.getByText("No active plan yet.")).toBeVisible();
    await expect.element(page.getByText(/t3_orch_plan/)).toBeVisible();
    expect(stub.planFetches).toBe(1);
  });

  it("does not fetch until mounted and keeps fetches bounded across re-renders and live SSE refreshes", async () => {
    using stub = installStub(activePlan());
    const threadId = nextThread("lazy-plan");
    const rootRef = ref(threadId);
    await page.viewport(1200, 900);
    await using screen = await render(<div data-placeholder>Other tab</div>);
    expect(stub.planFetches).toBe(0);

    await screen.rerender(<PlanTab shown={rootRef} panelRef={rootRef} root={rootRef} />);
    await expect.element(page.getByText("Implementation Plan")).toBeVisible();
    expect(stub.planFetches).toBe(1);

    await screen.rerender(<div data-placeholder>Other tab</div>);
    await screen.rerender(<PlanTab shown={rootRef} panelRef={rootRef} root={rootRef} />);
    await expect.element(page.getByText("Implementation Plan")).toBeVisible();
    expect(stub.planFetches).toBe(1);

    await stub.publishPlanChanged();
    await expect.poll(() => stub.planFetches).toBe(2);
  });
});

describe("PlanTab pending and resolved decisions", () => {
  it("keeps option vs custom answer distinct, supports defer checkbox, and renders missing finding chips", async () => {
    const plan = activePlan({
      findings: [finding("F1", { severity: "P0", summary: "Fix auth leak" })],
      decisions: [
        decision("D1", {
          question: "How should we proceed?",
          linkedFindingIds: ["F1", "F99"],
        }),
      ],
    });
    using stub = installStub(plan);
    const threadId = nextThread("dec-distinct");
    await using _screen = await mountPlan(threadId);

    await expect.element(page.getByText("How should we proceed?")).toBeVisible();
    expect(
      document
        .querySelector('[data-umcode-linked-finding="F99"]')
        ?.getAttribute("data-umcode-missing-finding"),
    ).toBe("true");
    await expect.element(page.getByText("F99 (unavailable)")).toBeVisible();

    const customInput = page
      .getByLabelText("Custom answer for D1")
      .element() as HTMLTextAreaElement;
    await typeInto(customInput, "Ship custom approach");
    await press("Option A");
    expect(customInput.value).toBe("");

    const noteInput = page.getByLabelText("Option note for D1").element() as HTMLInputElement;
    await typeInto(noteInput, "With canary rollout");
    const deferBox = page.getByRole("checkbox");
    await act(() => (deferBox.element() as HTMLElement).click());

    stub.mutationResponse = {
      status: 200,
      body: {
        version: 1,
        planRevision: 2,
        decision: {
          ...plan.decisions[0]!,
          status: "resolved",
          optionId: "opt-a",
          answer: "Option A",
          deferredFindingIds: ["F1", "F99"],
          resolvedBy: "owner",
          resolvedAt: "2026-12-04T10:10:00.000Z",
          revision: 2,
        },
        newlyReady: [],
        notified: [],
      },
    };
    await press("Resolve");
    await expect.poll(() => stub.posts).toHaveLength(1);
    expect(stub.posts[0]).toEqual({
      path: `/threads/${threadId}/plans/plan_1/decisions/D1/resolve`,
      body: {
        expectedRevision: 1,
        answer: { kind: "option", optionId: "opt-a", note: "With canary rollout" },
        deferLinkedFindings: true,
      },
    });
  });

  it("isolates answer drafts across planId replacement and revision bumps", async () => {
    const plan1 = activePlan(
      {
        decisions: [decision("D1", { question: "Plan 1 question", revision: 1 })],
      },
      "plan_first",
      1,
    );
    using stub = installStub(plan1);
    const threadId = nextThread("draft-isolation");
    await using _screen = await mountPlan(threadId);

    const firstInput = page.getByLabelText("Custom answer for D1").element() as HTMLTextAreaElement;
    await typeInto(firstInput, "Draft from plan 1");
    expect(firstInput.value).toBe("Draft from plan 1");

    const plan2 = activePlan(
      {
        decisions: [decision("D1", { question: "Plan 2 question", revision: 1 })],
      },
      "plan_second",
      1,
    );
    stub.planResponse = { status: 200, body: { version: 1, plan: plan2 } };
    await stub.publishPlanChanged();
    await expect.element(page.getByText("Plan 2 question")).toBeVisible();
    const secondInput = page
      .getByLabelText("Custom answer for D1")
      .element() as HTMLTextAreaElement;
    expect(secondInput.value).toBe("");

    await typeInto(secondInput, "Draft before reopen");
    expect(secondInput.value).toBe("Draft before reopen");
    const reopened = activePlan(
      {
        decisions: [decision("D1", { question: "Plan 2 question", revision: 2 })],
      },
      "plan_second",
      2,
    );
    stub.planResponse = { status: 200, body: { version: 1, plan: reopened } };
    await stub.publishPlanChanged();
    await expect
      .poll(
        () => (page.getByLabelText("Custom answer for D1").element() as HTMLTextAreaElement).value,
      )
      .toBe("");
  });

  it("allows Resolve with incomplete prerequisites, shows option labels and calm prereq note, handles 400/422/404 errors, and displays Reopen 409 conflict affected nodes", async () => {
    const plan = activePlan({
      decisions: [
        decision("D1", {
          question: "Tag release?",
          options: [
            { id: "yes", label: "Tag v0.1.3" },
            { id: "no", label: "Hold" },
          ],
          prerequisites: [{ nodeId: "seam-1", status: "running" }],
        }),
        decision("D2", {
          question: "Ready decision",
          options: [],
        }),
        decision("D3", {
          question: "Resolved decision",
          status: "resolved",
          answer: "Approved",
          resolvedBy: "owner",
          resolvedAt: "2026-12-04T10:15:00.000Z",
          revision: 3,
        }),
      ],
    });
    using stub = installStub(plan);
    const threadId = nextThread("dec-errors");
    await using _screen = await mountPlan(threadId);

    await expect
      .element(
        page.getByText(
          "seam-1 still in progress. Resolving delivers your answer now; downstream nodes wait until prerequisites finish.",
        ),
      )
      .toBeVisible();
    const d1Card = document.querySelector('[data-umcode-plan-decision="D1"]')!;
    const d1Resolve = [...d1Card.querySelectorAll("button")].find(
      (btn) => btn.textContent?.trim() === "Resolve",
    )!;
    expect(d1Resolve.disabled).toBe(true);

    await act(() => d1Card.querySelector<HTMLButtonElement>("button")!.click());
    await expect.element(page.getByText("Option: Tag v0.1.3")).toBeVisible();
    expect(d1Resolve.disabled).toBe(false);

    stub.mutationResponse = {
      status: 200,
      body: {
        version: 1,
        planRevision: 2,
        decision: {
          ...plan.decisions[0]!,
          status: "resolved",
          optionId: "yes",
          answer: "Tag v0.1.3 (yes)",
          resolvedBy: "owner",
          resolvedAt: "2026-12-04T10:20:00.000Z",
          revision: 2,
        },
        newlyReady: [],
        notified: [threadId],
      },
    };
    await act(() => d1Resolve.click());
    await expect.poll(() => stub.posts).toHaveLength(1);
    expect(stub.posts[0]).toEqual({
      path: `/threads/${threadId}/plans/plan_1/decisions/D1/resolve`,
      body: {
        expectedRevision: 1,
        answer: { kind: "option", optionId: "yes" },
        deferLinkedFindings: false,
      },
    });

    const d2Input = page.getByLabelText("Custom answer for D2").element() as HTMLTextAreaElement;
    await typeInto(d2Input, "Custom answer");
    const d2Card = document.querySelector('[data-umcode-plan-decision="D2"]')!;
    const d2Resolve = [...d2Card.querySelectorAll("button")].find(
      (btn) => btn.textContent?.trim() === "Resolve",
    )!;

    stub.mutationResponse = {
      status: 422,
      body: { error: "bad_request", message: "Answer rejected by validator." },
    };
    await act(() => d2Resolve.click());
    await expect.element(page.getByText("Answer rejected by validator.")).toBeVisible();

    stub.mutationResponse = {
      status: 400,
      body: { error: "bad_request", message: "Malformed request payload." },
    };
    await act(() => d2Resolve.click());
    await expect.element(page.getByText("Malformed request payload.")).toBeVisible();

    stub.mutationResponse = {
      status: 404,
      body: { error: "not_found", message: "Missing." },
    };
    await act(() => d2Resolve.click());
    await expect.element(page.getByText("This decision no longer exists.")).toBeVisible();
    stub.planResponse = {
      status: 200,
      body: {
        version: 1,
        plan: activePlan({ decisions: plan.decisions.filter((d) => d.decisionId !== "D2") }),
      },
    };
    await stub.publishPlanChanged();
    await expect.poll(() => document.querySelector('[data-umcode-plan-decision="D2"]')).toBeNull();
    await expect.element(page.getByText("Resolved decision")).toBeVisible();

    stub.mutationResponse = {
      status: 409,
      body: {
        error: "conflict",
        message: "Cannot reopen: downstream progressed.",
        reason: "downstream_progressed",
        affected: ["lane-a", "build-1"],
      },
    };
    await press("Reopen D3");
    await expect.element(page.getByText(/Cannot reopen: downstream progressed/)).toBeVisible();
    const affectedText = document.querySelector("[data-umcode-reopen-affected]")?.textContent ?? "";
    expect(affectedText).toContain("lane-a");
    expect(affectedText).toContain("build-1");
  });

  it("gates mutations when canOperate is false and supports Archive plan with conflict feedback", async () => {
    const plan = activePlan({
      decisions: [
        decision("D1"),
        decision("D2", {
          status: "resolved",
          answer: "Yes",
          resolvedBy: "owner",
          resolvedAt: "2026-12-04T10:15:00.000Z",
          revision: 2,
        }),
      ],
    });
    using stub = installStub(plan);
    state.operate = false;
    const threadId = nextThread("read-only-plan");
    await using screen = await mountPlan(threadId);
    await expect.element(page.getByText(/^Read-only:/)).toBeVisible();
    expect(page.getByRole("button", { name: "Resolve" }).elements()).toHaveLength(0);
    expect(page.getByRole("button", { name: /Reopen/ }).elements()).toHaveLength(0);
    expect(page.getByRole("button", { name: /Archive plan/ }).elements()).toHaveLength(0);

    state.operate = true;
    const rootRef = ref(threadId);
    await screen.rerender(<PlanTab shown={rootRef} panelRef={rootRef} root={rootRef} />);
    await expect.element(page.getByRole("button", { name: /Archive plan/ })).toBeVisible();
    stub.mutationResponse = {
      status: 409,
      body: {
        error: "conflict",
        message: "Nodes are still running.",
        reason: "running",
        affected: ["lane-run"],
      },
    };
    await press(/Archive plan/);
    await expect.element(page.getByText(/Nodes are still running.*lane-run/)).toBeVisible();
  });

  it("renders Follow-up badge and preserved decision context on pending and resolved cards", async () => {
    const pendingContext = "Tradeoff A: lower latency\nTradeoff B: simpler recovery";
    const resolvedContext = "Original constraint:\nMust stay backwards compatible";
    const plan = activePlan({
      decisions: [
        decision("D2", {
          question: "Refine caching policy?",
          context: pendingContext,
          supersedesDecisionId: "D1",
        }),
        decision("D3", {
          question: "Shipped storage format?",
          status: "resolved",
          answer: "JSONL",
          optionId: "jsonl",
          context: resolvedContext,
          supersedesDecisionId: "D1",
          resolvedBy: "owner",
          resolvedAt: "2026-12-04T10:20:00.000Z",
          revision: 2,
        }),
      ],
    });
    using _stub = installStub(plan);
    await using _screen = await mountPlan(nextThread("followup-context"));

    const pendingCard = document.querySelector('[data-umcode-plan-decision="D2"]')!;
    expect(pendingCard.querySelector('[data-umcode-decision-followup="D1"]')?.textContent).toBe(
      "Follow-up to D1",
    );
    const pendingContextEl = pendingCard.querySelector<HTMLElement>(
      '[data-umcode-decision-context="D2"]',
    )!;
    expect(pendingContextEl.textContent).toBe(pendingContext);
    expect(getComputedStyle(pendingContextEl).whiteSpace).toBe("pre-wrap");

    const resolvedCard = document.querySelector('[data-umcode-plan-decision="D3"]')!;
    expect(resolvedCard.querySelector('[data-umcode-decision-followup="D1"]')?.textContent).toBe(
      "Follow-up to D1",
    );
    const resolvedDetails = resolvedCard.querySelector<HTMLDetailsElement>(
      'details[data-umcode-decision-context="D3"]',
    )!;
    expect(resolvedDetails.open).toBe(false);
    const summary = resolvedDetails.querySelector("summary")!;
    expect(summary.textContent?.trim()).toBe("Context");
    await userEvent.click(summary);
    expect(resolvedDetails.open).toBe(true);
    expect(resolvedDetails.textContent).toContain(resolvedContext);
  });

  it("wraps 120-char option labels cleanly without overflow and lets the user select them", async () => {
    const longSpaced =
      "Use incremental schema migration with shadow reads and dual-write validation before cutting over production traffic now.";
    const longUnbroken = "a".repeat(120);
    expect(longSpaced.length).toBe(120);
    expect(longUnbroken.length).toBe(120);

    const plan = activePlan({
      decisions: [
        decision("D1", {
          question: "Choose migration plan?",
          options: [
            { id: "spaced", label: longSpaced },
            { id: "unbroken", label: longUnbroken },
          ],
        }),
      ],
    });
    using _stub = installStub(plan);
    const rootRef = ref(nextThread("long-options"));
    await page.viewport(800, 700);
    const host = document.createElement("div");
    host.style.width = "360px";
    document.body.append(host);
    try {
      await using _screen = await render(
        <PlanTab shown={rootRef} panelRef={rootRef} root={rootRef} />,
        { container: host },
      );

      await expect.element(page.getByText("Choose migration plan?")).toBeVisible();
      const card = host.querySelector<HTMLElement>('[data-umcode-plan-decision="D1"]')!;
      const cardRect = card.getBoundingClientRect();
      const optionButtons = [...card.querySelectorAll<HTMLButtonElement>('[role="group"] button')];
      expect(optionButtons).toHaveLength(2);
      for (const button of optionButtons) {
        const rect = button.getBoundingClientRect();
        expect(rect.right).toBeLessThanOrEqual(cardRect.right + 1);
      }

      await userEvent.click(optionButtons[0]!);
      expect(optionButtons[0]!.getAttribute("aria-pressed")).toBe("true");
      await expect.element(page.getByText(`Option: ${longSpaced}`)).toBeVisible();
    } finally {
      host.remove();
    }
  });

  it("batches 2+ ready answers into one resolve-batch call, locks single Resolve while in flight, and clears drafts on success", async () => {
    const plan = activePlan({
      findings: [finding("F1", { severity: "P1", summary: "Tighten rate limit" })],
      decisions: [
        decision("D1", {
          question: "First decision?",
          linkedFindingIds: ["F1"],
          revision: 2,
          options: [
            { id: "opt-a", label: "Use option A" },
            { id: "opt-b", label: "Use option B" },
          ],
        }),
        decision("D2", {
          question: "Second decision?",
          revision: 5,
          options: [],
        }),
        decision("D3", {
          question: "Third unanswered decision?",
          revision: 1,
          options: [{ id: "opt-c", label: "Use option C" }],
        }),
      ],
    });
    using stub = installStub(plan);
    const threadId = nextThread("batch-resolve");
    await using _screen = await mountPlan(threadId);

    await expect.element(page.getByText("First decision?")).toBeVisible();
    expect(document.querySelector("[data-umcode-plan-decisions-submit-batch]")).toBeNull();

    // Fill only 1 decision: batch button must stay hidden.
    await userEvent.click(page.getByRole("button", { name: "Use option A", exact: true }));
    const noteInput = page.getByLabelText("Option note for D1").element() as HTMLInputElement;
    await typeInto(noteInput, "With gradual rollout");
    const deferBox = page.getByRole("checkbox");
    await userEvent.click(deferBox);
    expect(document.querySelector("[data-umcode-plan-decisions-submit-batch]")).toBeNull();

    // Fill 2nd decision: batch button appears with exact count.
    const d2Input = page.getByLabelText("Custom answer for D2").element() as HTMLTextAreaElement;
    await typeInto(d2Input, "Keep existing API");
    const batchButton = page.getByRole("button", { name: "Submit 2 answers" });
    await expect.element(batchButton).toBeVisible();

    // Hold batch response open to verify single-card Resolve buttons lock while submitting.
    let finishBatch!: (reply: { status: number; body: unknown }) => void;
    stub.postHandler = () =>
      new Promise((resolve) => {
        finishBatch = resolve;
      });
    await userEvent.click(batchButton);

    await expect.element(page.getByRole("button", { name: "Submitting..." })).toBeVisible();
    const d1Card = document.querySelector('[data-umcode-plan-decision="D1"]')!;
    const d1Resolve = [...d1Card.querySelectorAll("button")].find(
      (btn) => btn.textContent?.trim() === "Resolve",
    )!;
    expect(d1Resolve.disabled).toBe(true);

    const updatedPlan = activePlan(
      {
        findings: plan.findings,
        decisions: [
          {
            ...plan.decisions[0]!,
            status: "resolved",
            optionId: "opt-a",
            answer: "Use option A",
            deferredFindingIds: ["F1"],
            resolvedBy: "owner",
            resolvedAt: "2026-12-04T10:30:00.000Z",
            revision: 3,
          },
          {
            ...plan.decisions[1]!,
            status: "resolved",
            answer: "Keep existing API",
            resolvedBy: "owner",
            resolvedAt: "2026-12-04T10:30:00.000Z",
            revision: 6,
          },
          plan.decisions[2]!,
        ],
      },
      "plan_1",
      2,
    );
    stub.planResponse = { status: 200, body: { version: 1, plan: updatedPlan } };
    await act(async () => {
      finishBatch({
        status: 200,
        body: {
          version: 1,
          planRevision: 2,
          resolvedDecisionIds: ["D1", "D2"],
          deferredFindingIds: ["F1"],
          newlyReady: [],
          notified: [],
          view: updatedPlan,
        },
      });
    });

    await expect.poll(() => stub.posts).toHaveLength(1);
    expect(stub.posts[0]).toEqual({
      path: `/threads/${threadId}/plans/plan_1/decisions/resolve-batch`,
      body: {
        items: [
          {
            decisionId: "D1",
            expectedRevision: 2,
            answer: { kind: "option", optionId: "opt-a", note: "With gradual rollout" },
            deferLinkedFindings: true,
          },
          {
            decisionId: "D2",
            expectedRevision: 5,
            answer: { kind: "custom", text: "Keep existing API" },
            deferLinkedFindings: false,
          },
        ],
      },
    });
    await stub.publishPlanChanged();
    await expect
      .poll(() =>
        document.querySelector(
          '[data-umcode-plan-decision="D1"][data-umcode-decision-status="resolved"]',
        ),
      )
      .not.toBeNull();
    expect(
      document.querySelector(
        '[data-umcode-plan-decision="D2"][data-umcode-decision-status="resolved"]',
      ),
    ).not.toBeNull();
    expect(document.querySelector("[data-umcode-plan-decisions-submit-batch]")).toBeNull();
  });

  it("keeps single-card Resolve working and clears only that decision draft", async () => {
    const plan = activePlan({
      decisions: [
        decision("D1", { question: "Single first?", options: [] }),
        decision("D2", { question: "Keep second?", options: [] }),
      ],
    });
    using stub = installStub(plan);
    const threadId = nextThread("single-resolve-preserves-other");
    await using _screen = await mountPlan(threadId);

    const d1Input = page.getByLabelText("Custom answer for D1").element() as HTMLTextAreaElement;
    const d2Input = page.getByLabelText("Custom answer for D2").element() as HTMLTextAreaElement;
    await typeInto(d1Input, "Answer one");
    await typeInto(d2Input, "Answer two");
    await expect.element(page.getByRole("button", { name: "Submit 2 answers" })).toBeVisible();

    stub.mutationResponse = {
      status: 200,
      body: {
        version: 1,
        planRevision: 2,
        decision: {
          ...plan.decisions[0]!,
          status: "resolved",
          answer: "Answer one",
          resolvedBy: "owner",
          resolvedAt: "2026-12-04T10:30:00.000Z",
          revision: 2,
        },
        newlyReady: [],
        notified: [],
      },
    };
    const d1Card = document.querySelector('[data-umcode-plan-decision="D1"]')!;
    const d1Resolve = [...d1Card.querySelectorAll("button")].find(
      (btn) => btn.textContent?.trim() === "Resolve",
    )!;
    await userEvent.click(d1Resolve);

    await expect.poll(() => stub.posts).toHaveLength(1);
    expect(stub.posts[0]?.path).toBe(`/threads/${threadId}/plans/plan_1/decisions/D1/resolve`);
    await expect.poll(() => d1Input.value).toBe("");
    expect(d2Input.value).toBe("Answer two");
    expect(document.querySelector("[data-umcode-plan-decisions-submit-batch]")).toBeNull();
  });

  it("displays batch submit stale, conflict, and validation feedback and reloads when needed", async () => {
    const plan = activePlan({
      decisions: [
        decision("D1", { question: "Batch err 1?", options: [] }),
        decision("D2", { question: "Batch err 2?", options: [] }),
      ],
    });
    using stub = installStub(plan);
    const threadId = nextThread("batch-errors");
    await using _screen = await mountPlan(threadId);

    const d1Input = page.getByLabelText("Custom answer for D1").element() as HTMLTextAreaElement;
    const d2Input = page.getByLabelText("Custom answer for D2").element() as HTMLTextAreaElement;
    await typeInto(d1Input, "Answer D1");
    await typeInto(d2Input, "Answer D2");

    // 409 Stale shows feedback; the newer plan arrives by push.
    stub.mutationResponse = {
      status: 409,
      body: { error: "stale", message: "Stale revision.", currentRevision: 2 },
    };
    const submitBatchButton = page.getByRole("button", { name: "Submit 2 answers", exact: true });
    await userEvent.click(submitBatchButton);
    await expect.element(page.getByText("Decisions changed elsewhere; reloaded.")).toBeVisible();
    stub.planResponse = {
      status: 200,
      body: {
        version: 1,
        plan: activePlan({
          decisions: [
            decision("D1", { question: "Batch err 1? (edited)", options: [] }),
            decision("D2", { question: "Batch err 2?", options: [] }),
          ],
        }),
      },
    };
    await stub.publishPlanChanged();
    await expect.element(page.getByText("Batch err 1? (edited)")).toBeVisible();

    // 409 Conflict shows conflict message with affected nodes; the newer plan arrives by push.
    stub.mutationResponse = {
      status: 409,
      body: {
        error: "conflict",
        message: "D1 is already resolved.",
        reason: "already_resolved",
        affected: ["lane-x"],
      },
    };
    await userEvent.click(submitBatchButton);
    await expect.element(page.getByText(/D1 is already resolved/)).toBeVisible();
    expect(
      document.querySelector("[data-umcode-plan-decisions-batch-error]")?.textContent,
    ).toContain("lane-x");
    stub.planResponse = {
      status: 200,
      body: {
        version: 1,
        plan: activePlan({
          decisions: [
            decision("D1", { question: "Batch err 1? (edited)", options: [] }),
            decision("D2", { question: "Batch err 2? (edited)", options: [] }),
          ],
        }),
      },
    };
    await stub.publishPlanChanged();
    await expect.element(page.getByText("Batch err 2? (edited)")).toBeVisible();

    // 422 Invalid shows validation message and preserves drafts.
    stub.mutationResponse = {
      status: 422,
      body: { error: "bad_request", message: "Answer exceeds maximum length." },
    };
    await userEvent.click(submitBatchButton);
    await expect.element(page.getByText("Answer exceeds maximum length.")).toBeVisible();
    expect(d1Input.value).toBe("Answer D1");
    expect(d2Input.value).toBe("Answer D2");
  });

  it("scopes batch busy state and errors to planId across plan switches", async () => {
    const planA = activePlan(
      {
        decisions: [
          decision("D1", { question: "Plan A first?", options: [] }),
          decision("D2", { question: "Plan A second?", options: [] }),
        ],
      },
      "plan_a",
      1,
    );
    let planB = activePlan(
      {
        decisions: [
          decision("D1", { question: "Plan B first?", options: [] }),
          decision("D2", { question: "Plan B second?", options: [] }),
        ],
      },
      "plan_b",
      1,
    );
    const threadA = nextThread("batch-scope-a");
    const threadB = nextThread("batch-scope-b");
    const refA = ref(threadA);
    const refB = ref(threadB);
    using stub = installStub(planA);
    stub.planHandler = (path) => ({
      status: 200,
      body: { version: 1, plan: path.includes(threadB) ? planB : planA },
    });

    const pendingReplies = new Map<string, (reply: { status: number; body: unknown }) => void>();
    stub.postHandler = (posted) =>
      new Promise((resolve) => {
        pendingReplies.set(posted.path, resolve);
      });

    await using screen = await mountPlan(threadA);
    await expect.element(page.getByText("Plan A first?")).toBeVisible();
    await typeInto(
      page.getByLabelText("Custom answer for D1").element() as HTMLTextAreaElement,
      "Plan A D1",
    );
    await typeInto(
      page.getByLabelText("Custom answer for D2").element() as HTMLTextAreaElement,
      "Plan A D2",
    );
    await userEvent.click(page.getByRole("button", { name: "Submit 2 answers", exact: true }));
    await expect.element(page.getByRole("button", { name: "Submitting..." })).toBeVisible();

    await screen.rerender(<PlanTab shown={refB} panelRef={refB} root={refB} />);
    await expect.element(page.getByText("Plan B first?")).toBeVisible();
    expect(page.getByRole("button", { name: "Submitting..." }).elements()).toHaveLength(0);

    const planBD1Input = page
      .getByLabelText("Custom answer for D1")
      .element() as HTMLTextAreaElement;
    const planBD2Input = page
      .getByLabelText("Custom answer for D2")
      .element() as HTMLTextAreaElement;
    expect(planBD1Input.disabled).toBe(false);
    await typeInto(planBD1Input, "Plan B D1");
    await typeInto(planBD2Input, "Plan B D2");

    const planBBatchButton = page.getByRole("button", { name: "Submit 2 answers", exact: true });
    await expect.element(planBBatchButton).toBeVisible();
    expect((planBBatchButton.element() as HTMLButtonElement).disabled).toBe(false);
    const planBD1Card = document.querySelector('[data-umcode-plan-decision="D1"]')!;
    const planBD1Resolve = [...planBD1Card.querySelectorAll("button")].find(
      (btn) => btn.textContent?.trim() === "Resolve",
    )!;
    expect(planBD1Resolve.disabled).toBe(false);

    await userEvent.click(planBBatchButton);
    await expect.element(page.getByRole("button", { name: "Submitting..." })).toBeVisible();

    const planAPostPath = `/threads/${threadA}/plans/plan_a/decisions/resolve-batch`;
    const planBPostPath = `/threads/${threadB}/plans/plan_b/decisions/resolve-batch`;
    await expect.poll(() => pendingReplies.has(planAPostPath)).toBe(true);
    await expect.poll(() => pendingReplies.has(planBPostPath)).toBe(true);

    await act(async () => {
      pendingReplies.get(planAPostPath)!({
        status: 422,
        body: { error: "bad_request", message: "Plan A batch failed." },
      });
    });
    await expect.element(page.getByRole("button", { name: "Submitting..." })).toBeVisible();
    expect(document.querySelector("[data-umcode-plan-decisions-batch-error]")).toBeNull();

    planB = activePlan(
      {
        decisions: planB.decisions.map((item, idx) => ({
          ...item,
          status: "resolved",
          answer: idx === 0 ? "Plan B D1" : "Plan B D2",
          resolvedBy: "owner",
          resolvedAt: "2026-12-04T10:30:00.000Z",
          revision: 2,
        })),
      },
      "plan_b",
      2,
    );
    await act(async () => {
      pendingReplies.get(planBPostPath)!({
        status: 200,
        body: {
          version: 1,
          planRevision: 2,
          resolvedDecisionIds: ["D1", "D2"],
          deferredFindingIds: [],
          newlyReady: [],
          notified: [],
          view: planB,
        },
      });
    });
    await expect
      .poll(() => document.querySelector("[data-umcode-plan-decisions-submit-batch]"))
      .toBeNull();
    expect(document.querySelector("[data-umcode-plan-decisions-batch-error]")).toBeNull();

    await screen.rerender(<PlanTab shown={refA} panelRef={refA} root={refA} />);
    await expect.element(page.getByText("Plan A batch failed.")).toBeVisible();
    const planARetryButton = page.getByRole("button", { name: "Submit 2 answers", exact: true });
    await expect.element(planARetryButton).toBeVisible();
    expect((planARetryButton.element() as HTMLButtonElement).disabled).toBe(false);
  });

  it("scopes single-decision busy state to planId and revision across plan switches and revision bumps", async () => {
    let planA = activePlan(
      {
        decisions: [
          decision("D1", { question: "Single A1?", options: [], revision: 1 }),
          decision("D2", { question: "Single A2?", options: [], revision: 1 }),
        ],
      },
      "plan_a",
      1,
    );
    const planB = activePlan(
      {
        decisions: [
          decision("D1", { question: "Single B1?", options: [], revision: 1 }),
          decision("D2", { question: "Single B2?", options: [], revision: 1 }),
        ],
      },
      "plan_b",
      1,
    );
    const threadA = nextThread("single-scope-a");
    const threadB = nextThread("single-scope-b");
    const refA = ref(threadA);
    const refB = ref(threadB);
    using stub = installStub(planA);
    stub.planHandler = (path) => ({
      status: 200,
      body: { version: 1, plan: path.includes(threadB) ? planB : planA },
    });

    const singleReplies: Array<(reply: { status: number; body: unknown }) => void> = [];
    stub.postHandler = () =>
      new Promise((resolve) => {
        singleReplies.push(resolve);
      });

    await using screen = await mountPlan(threadA);
    await expect.element(page.getByText("Single A1?")).toBeVisible();
    await typeInto(
      page.getByLabelText("Custom answer for D1").element() as HTMLTextAreaElement,
      "Rev 1 answer",
    );
    await typeInto(
      page.getByLabelText("Custom answer for D2").element() as HTMLTextAreaElement,
      "Plan A D2",
    );

    const resolveButtonFor = (decisionId: string) => {
      const card = document.querySelector(`[data-umcode-plan-decision="${decisionId}"]`)!;
      return [...card.querySelectorAll("button")].find(
        (btn) => btn.textContent?.trim() === "Resolve",
      )!;
    };

    await userEvent.click(resolveButtonFor("D1"));
    await expect.poll(() => singleReplies).toHaveLength(1);
    expect(resolveButtonFor("D1").disabled).toBe(true);
    expect(
      (
        page
          .getByRole("button", { name: "Submit 2 answers", exact: true })
          .element() as HTMLButtonElement
      ).disabled,
    ).toBe(true);

    await screen.rerender(<PlanTab shown={refB} panelRef={refB} root={refB} />);
    await expect.element(page.getByText("Single B1?")).toBeVisible();
    await typeInto(
      page.getByLabelText("Custom answer for D1").element() as HTMLTextAreaElement,
      "Plan B D1",
    );
    await typeInto(
      page.getByLabelText("Custom answer for D2").element() as HTMLTextAreaElement,
      "Plan B D2",
    );
    expect(resolveButtonFor("D1").disabled).toBe(false);
    expect(
      (
        page
          .getByRole("button", { name: "Submit 2 answers", exact: true })
          .element() as HTMLButtonElement
      ).disabled,
    ).toBe(false);

    await screen.rerender(<PlanTab shown={refA} panelRef={refA} root={refA} />);
    await expect.element(page.getByText("Single A1?")).toBeVisible();
    expect(resolveButtonFor("D1").disabled).toBe(true);
    expect(
      (
        page
          .getByRole("button", { name: "Submit 2 answers", exact: true })
          .element() as HTMLButtonElement
      ).disabled,
    ).toBe(true);

    planA = activePlan(
      {
        decisions: [
          decision("D1", { question: "Single A1?", options: [], revision: 2 }),
          decision("D2", { question: "Single A2?", options: [], revision: 1 }),
        ],
      },
      "plan_a",
      2,
    );
    await stub.publishPlanChanged();
    await expect
      .poll(
        () => (page.getByLabelText("Custom answer for D1").element() as HTMLTextAreaElement).value,
      )
      .toBe("");
    await typeInto(
      page.getByLabelText("Custom answer for D1").element() as HTMLTextAreaElement,
      "Rev 2 answer",
    );
    expect(resolveButtonFor("D1").disabled).toBe(false);

    await userEvent.click(resolveButtonFor("D1"));
    await expect.poll(() => singleReplies).toHaveLength(2);
    expect(resolveButtonFor("D1").disabled).toBe(true);

    await act(async () => {
      singleReplies[0]!({
        status: 409,
        body: { error: "stale", message: "Stale rev 1.", currentRevision: 2 },
      });
    });
    await stub.publishPlanChanged();
    expect(resolveButtonFor("D1").disabled).toBe(true);
    expect(
      (
        page
          .getByRole("button", { name: "Submit 2 answers", exact: true })
          .element() as HTMLButtonElement
      ).disabled,
    ).toBe(true);

    planA = activePlan(
      {
        decisions: [
          decision("D1", {
            question: "Single A1?",
            options: [],
            status: "resolved",
            answer: "Rev 2 answer",
            resolvedBy: "owner",
            resolvedAt: "2026-12-04T10:30:00.000Z",
            revision: 3,
          }),
          decision("D2", { question: "Single A2?", options: [], revision: 1 }),
        ],
      },
      "plan_a",
      3,
    );
    await act(async () => {
      singleReplies[1]!({
        status: 200,
        body: {
          version: 1,
          planRevision: 3,
          decision: planA.decisions[0]!,
          newlyReady: [],
          notified: [],
        },
      });
    });
    await stub.publishPlanChanged();
    await expect
      .poll(() =>
        document.querySelector(
          '[data-umcode-plan-decision="D1"][data-umcode-decision-status="resolved"]',
        ),
      )
      .not.toBeNull();
  });
});

describe("PlanTab Gate-1, findings, Tree/DAG, drawer and child threads", () => {
  it("resolves collision pattern pairs, toggles Tree/DAG with cycles, opens drawer and child thread", async () => {
    const plan = activePlan({
      nodes: [
        node("seam-1", {
          title: "Shared Seam",
          kind: "seam",
          status: "done",
          ownedFiles: ["src/a.ts", "src/shared/**"],
          produces: ["AuthContract"],
          threadId: "child-seam",
          threadEnded: true,
          worktreeBound: true,
          baseCommitSha: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
          baseSource: "manual",
          verifiedHeadSha: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
          stamp: {
            stampId: 7,
            launchAttemptId: "la_1",
            baseCommitSha: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            verifiedHeadSha: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            diffHash: "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
            policyRevision: 2,
            changedCount: 3,
            verifiedBy: "root",
            verifiedAt: "2026-12-04T10:30:00.000Z",
          },
          sortKey: 1,
        }),
        node("lane-1", {
          title: "Worker Lane",
          kind: "lane",
          status: "running",
          ownedFiles: ["src/shared/auth.ts"],
          consumes: ["AuthContract"],
          launchAttemptId: "la_2",
          worktreeBound: true,
          baseSource: "unknown",
          sortKey: 2,
        }),
        node("lane-2", {
          title: "Preparing Lane",
          kind: "lane",
          status: "running",
          ownedFiles: ["src/prep/**"],
          launchAttemptId: "la_3",
          worktreeBound: false,
          baseSource: null,
          sortKey: 3,
        }),
      ],
      edges: [
        { nodeId: "lane-1", dependsOn: "seam-1" },
        { nodeId: "seam-1", dependsOn: "lane-1" },
        { nodeId: "lane-2", dependsOn: "lane-1" },
      ],
      findings: [
        finding("F1", { nodeId: "seam-1", severity: "P0", status: "open", summary: "Open issue" }),
        finding("F2", {
          nodeId: "lane-1",
          severity: "P1",
          status: "assigned",
          summary: "Assigned issue",
        }),
        finding("F3", {
          status: "verified_closed",
          summary: "Fixed",
          closedBy: "root",
          note: "ok",
        }),
        finding("F4", { status: "owner_deferred", summary: "Later", deferredBy: "D1" }),
      ],
      gate: {
        valid: false,
        totalErrors: 1,
        totalWarnings: 0,
        errors: [
          {
            code: "file_collision",
            key: "file_collision:lane-1:seam-1",
            nodeIds: ["seam-1", "lane-1"],
            patterns: [[1, 0]],
            detail: "Concurrent file ownership overlap",
          },
        ],
        warnings: [],
        truncated: true,
      },
      counts: {
        running: 2,
        ready: 0,
        blocked: 0,
        pending: 0,
        done: 1,
        failed: 0,
        pendingDecisions: 0,
        decisionsAwaitingPrerequisites: 0,
        openFindings: { total: 2, p0: 1, unassigned: 0 },
        complete: false,
      },
    });
    using _stub = installStub(plan);
    const threadId = nextThread("tree-dag");
    await using screen = await mountPlan(threadId);
    await press("Tree");

    await expect.element(page.getByText("Gate-1: 1 error")).toBeVisible();
    await expect.element(page.getByText("Truncated")).toBeVisible();
    await expect.element(page.getByText("src/shared/** ↔ src/shared/auth.ts")).toBeVisible();

    const findingsBar = document.querySelector("[data-umcode-plan-findings]")?.textContent ?? "";
    expect(findingsBar).toContain("Open 1");
    expect(findingsBar).toContain("Assigned 1");
    expect(findingsBar).toContain("Closed 1");
    expect(findingsBar).toContain("Deferred 1");
    expect(findingsBar).toContain("1 P0");

    await expect.element(page.getByText("Cycle detected in plan dependencies.")).toBeVisible();
    await expect.element(page.getByText("Worker Lane")).toBeVisible();
    await press("Collapse Shared Seam");
    expect(page.getByText("Worker Lane").elements()).toHaveLength(0);
    await press("Expand Shared Seam");
    await expect.element(page.getByText("Worker Lane")).toBeVisible();

    const clickNodeRow = async (nodeId: string) => {
      const btn = document.querySelector<HTMLButtonElement>(
        `[data-umcode-plan-tree-row="${nodeId}"] button[aria-pressed]`,
      )!;
      await act(() => btn.click());
    };

    await clickNodeRow("seam-1");
    const drawer = document.querySelector('[data-umcode-plan-drawer="seam-1"]')!;
    expect(drawer.textContent).toContain("AuthContract");
    expect(drawer.textContent).toContain("base aaaaaaaaaaaa (manual)");
    expect(drawer.textContent).toContain("Verified stamp #7");
    expect(drawer.textContent).toContain("cccccccccccc");
    expect(drawer.textContent).toContain("Open issue");
    expect(drawer.textContent).toContain("src/shared/** ↔ src/shared/auth.ts");

    await clickNodeRow("lane-1");
    expect(document.querySelector("[data-umcode-drawer-base]")?.textContent).toBe(
      "Base unknown: supply an explicit baseRef",
    );

    const orangeBadgeFor = (root: Element) =>
      [...root.querySelectorAll<HTMLElement>('[data-slot="badge"]')].find(
        (badge) => badge.textContent === "running",
      );
    const treeRunning = orangeBadgeFor(
      document.querySelector('[data-umcode-plan-tree-row="lane-1"]')!,
    );
    const drawerRunning = orangeBadgeFor(
      document.querySelector('[data-umcode-plan-drawer="lane-1"]')!,
    );
    for (const badge of [treeRunning, drawerRunning]) {
      expect(badge?.style.getPropertyValue("--label")).toBe("var(--color-orange-500)");
    }

    await clickNodeRow("lane-2");
    expect(document.querySelector("[data-umcode-drawer-base]")?.textContent).toBe(
      "Base pending: worktree still being prepared",
    );

    const threadBtn = document.querySelector<HTMLButtonElement>(
      '[data-umcode-plan-tree-row="seam-1"] [data-umcode-node-thread="child-seam"]',
    )!;
    await act(() => threadBtn.click());
    const rootRef = ref(threadId);
    const panelKey = scopedThreadKey(rightPanelHostRef(rootRef));
    if (getClientSettings().sideThreadOpenTarget === "panel") {
      await expect
        .poll(
          () =>
            (useRightPanelStore.getState().byThreadKey[panelKey]?.surfaces ?? []).filter(
              (surface) => surface.kind === "thread",
            ).length,
        )
        .toBe(1);
    } else {
      await expect.poll(() => screen.router?.state.location.pathname).toContain("child-seam");
    }

    await press("DAG");
    await expect.element(page.getByRole("img", { name: "Plan dependency graph" })).toBeVisible();
    await expect.element(page.getByText("Cycle detected; back-edges shown dashed.")).toBeVisible();
    expect(document.querySelectorAll('[data-umcode-plan-edge="back"]').length).toBeGreaterThan(0);
    const graphChildren = [
      ...document.querySelector('svg[aria-label="Plan dependency graph"]')!.children,
    ];
    const lastEdge = graphChildren.findLastIndex((el) => el.hasAttribute("data-umcode-plan-edge"));
    const firstCard = graphChildren.findIndex((el) => el.hasAttribute("data-umcode-plan-dag-node"));
    expect(lastEdge).toBeGreaterThan(-1);
    expect(lastEdge).toBeLessThan(firstCard);
    const cards = document.querySelectorAll("[data-umcode-plan-dag-node]");
    for (const card of cards) {
      const backing = card.querySelector("[data-umcode-plan-node-backing]");
      expect(backing).not.toBeNull();
      expect(getComputedStyle(backing!).fillOpacity).toBe("1");
      expect(getComputedStyle(backing!).fill).toMatch(/^(?:rgb\(|oklch\((?![^)]*\/))/);
    }
    expect(localStorage.getItem("umcode:orch:plan-view")).toContain("dag");
  });

  it("renders real ~705-char Unicode delegated threadId and navigates with the exact verbatim threadId", async () => {
    const planId = `plan_${"a".repeat(35)}`;
    const nodeId = "n".repeat(48);
    const attemptId = `la_${"b".repeat(37)}`;
    const longCmd = `command:mcp:${encodeURIComponent("thread:019a0000-eb4d-75a5-5784-4d1f9cb59b408")}:delegate-task:${encodeURIComponent("あ".repeat(40))}`;
    const longThreadId = `thread:delegated-task:${encodeURIComponent(longCmd)}`;
    const compactTaskId = "task:0123456789abcdef";
    expect(longThreadId.length).toBe(705);

    const plan = activePlan(
      {
        nodes: [
          node(nodeId, {
            title: "Long Delegated Lane",
            kind: "lane",
            status: "running",
            launchAttemptId: attemptId,
            launchCount: 1,
            threadId: longThreadId,
            taskId: compactTaskId,
            worktreeBound: true,
          }),
        ],
      },
      planId,
    );
    using _stub = installStub(plan);
    const threadId = nextThread("long-thread-id");
    await using screen = await mountPlan(threadId);
    await press("Tree");

    await expect.element(page.getByText("Long Delegated Lane")).toBeVisible();
    const rowBtn = document.querySelector<HTMLButtonElement>(
      `[data-umcode-plan-tree-row="${nodeId}"] button[aria-pressed]`,
    )!;
    await act(() => rowBtn.click());
    const drawer = document.querySelector(`[data-umcode-plan-drawer="${nodeId}"]`)!;
    expect(drawer.textContent).toContain(longThreadId);

    const threadBtn = document.querySelector<HTMLButtonElement>(
      `[data-umcode-plan-tree-row="${nodeId}"] [data-umcode-node-thread="${CSS.escape(longThreadId)}"]`,
    )!;
    expect(threadBtn.getAttribute("data-umcode-node-thread")).toBe(longThreadId);
    await act(() => threadBtn.click());

    const rootRef = ref(threadId);
    const panelKey = scopedThreadKey(rightPanelHostRef(rootRef));
    if (getClientSettings().sideThreadOpenTarget === "panel") {
      await expect
        .poll(() =>
          (useRightPanelStore.getState().byThreadKey[panelKey]?.surfaces ?? [])
            .filter((surface) => surface.kind === "thread")
            .map((surface) => surface.threadId),
        )
        .toEqual([longThreadId]);
    } else {
      await expect
        .poll(() => decodeURIComponent(screen.router?.state.location.pathname ?? ""))
        .toContain(longThreadId);
    }
  });

  it("hides worktree base preparation status for fileless review nodes while keeping it for file-owning lanes", async () => {
    const plan = activePlan({
      nodes: [
        node("review-run", {
          title: "Running Review",
          kind: "review",
          status: "running",
          ownedFiles: [],
          launchAttemptId: "la_rev1",
          worktreeBound: false,
          baseSource: null,
          sortKey: 1,
        }),
        node("review-done", {
          title: "Done Review",
          kind: "review",
          status: "done",
          ownedFiles: [],
          launchAttemptId: "la_rev2",
          worktreeBound: false,
          baseSource: null,
          sortKey: 2,
        }),
        node("lane-prep", {
          title: "File-Owning Lane",
          kind: "lane",
          status: "running",
          ownedFiles: ["src/feature/**"],
          launchAttemptId: "la_lane1",
          worktreeBound: false,
          baseSource: null,
          sortKey: 3,
        }),
      ],
    });
    using _stub = installStub(plan);
    const threadId = nextThread("fileless-review-base");
    await using _screen = await mountPlan(threadId);
    await press("Tree");

    const clickRow = async (nodeId: string) => {
      const btn = document.querySelector<HTMLButtonElement>(
        `[data-umcode-plan-tree-row="${nodeId}"] button[aria-pressed]`,
      )!;
      await act(() => btn.click());
    };

    await clickRow("review-run");
    const runDrawer = document.querySelector('[data-umcode-plan-drawer="review-run"]')!;
    expect(runDrawer.querySelector("[data-umcode-drawer-base]")).toBeNull();
    expect(runDrawer.textContent).not.toContain("Base pending");
    expect(runDrawer.textContent).not.toContain("worktree still being prepared");

    await clickRow("review-done");
    const doneDrawer = document.querySelector('[data-umcode-plan-drawer="review-done"]')!;
    expect(doneDrawer.querySelector("[data-umcode-drawer-base]")).toBeNull();
    expect(doneDrawer.textContent).not.toContain("Base pending");
    expect(doneDrawer.textContent).not.toContain("worktree still being prepared");

    await clickRow("lane-prep");
    const laneDrawer = document.querySelector('[data-umcode-plan-drawer="lane-prep"]')!;
    expect(laneDrawer.querySelector("[data-umcode-drawer-base]")?.textContent).toBe(
      "Base pending: worktree still being prepared",
    );
  });
});

const HEX = (c: string) => c.repeat(40);

const sharedPlanHeader = (view: PlanView): PlanView => ({
  ...view,
  plan: {
    ...view.plan!,
    workspace: { mode: "shared", path: "/projects/sunrise/.worktrees/sunrise/engine" },
    ambientFiles: ["Cargo.lock", "**/*.snap"],
  },
});

const clickDagNode = async (nodeId: string) => {
  const target = document.querySelector(`[data-umcode-plan-dag-node="${nodeId}"]`)!;
  await act(async () => {
    target.dispatchEvent(new MouseEvent("click", { bubbles: true }));
  });
};

const dagStatus = (nodeId: string) =>
  document.querySelector(`[data-umcode-plan-dag-node="${nodeId}"] [data-umcode-plan-node-status]`)
    ?.textContent;

describe("PlanTab DAG default and v10 plan surfaces", () => {
  it("opens in the DAG view by default, tints ready nodes, and still switches to Tree", async () => {
    const plan = activePlan({
      nodes: [
        node("a", { status: "done", doneVia: "report", sortKey: 1 }),
        node("b", { status: "pending", sortKey: 2 }),
        node("c", { status: "pending", sortKey: 3 }),
      ],
      edges: [
        { nodeId: "b", dependsOn: "a" },
        { nodeId: "c", dependsOn: "b" },
      ],
    });
    using _stub = installStub(plan);
    await using _screen = await mountPlan(nextThread("dag-default"));

    await expect.element(page.getByRole("img", { name: "Plan dependency graph" })).toBeVisible();
    expect(document.querySelector('[role="tree"]')).toBeNull();
    expect(page.getByRole("button", { name: "DAG" }).element().getAttribute("aria-pressed")).toBe(
      "true",
    );
    const accent = (nodeId: string) =>
      document
        .querySelector(`[data-umcode-plan-dag-node="${nodeId}"] [data-umcode-plan-node-accent]`)
        ?.getAttribute("data-umcode-plan-node-accent");
    expect(accent("a")).toBe("done");
    expect(accent("b")).toBe("ready");
    expect(accent("c")).toBe("pending");
    expect(dagStatus("b")).toBe("ready");
    expect(dagStatus("c")).toBe("pending");

    await press("Tree");
    await expect.element(page.getByRole("tree", { name: "Plan nodes" })).toBeVisible();
    expect(document.querySelector('[data-umcode-plan-tree-row="b"]')?.textContent).toContain(
      "ready",
    );
    expect(localStorage.getItem("umcode:orch:plan-view")).toContain("tree");
  });

  it("does not tint a pending-review node as ready while its approved sibling is", async () => {
    using _stub = installStub(
      activePlan({
        nodes: [
          node("a", { status: "pending", sortKey: 1 }),
          node("c", { status: "pending", reviewPending: true, sortKey: 2 }),
        ],
      }),
    );
    await using _screen = await mountPlan(nextThread("dag-review-pending-ready"));

    const accent = (nodeId: string) =>
      document
        .querySelector(`[data-umcode-plan-dag-node="${nodeId}"] [data-umcode-plan-node-accent]`)
        ?.getAttribute("data-umcode-plan-node-accent");
    expect(accent("a")).toBe("ready");
    expect(dagStatus("a")).toBe("ready");
    expect(accent("c")).toBe("pending");
    expect(dagStatus("c")).toBe("pending");
  });

  it("paints pending decision nodes and cards bright purple in the DAG, Tree, and decision list", async () => {
    const plan = activePlan({
      nodes: [
        node("d", { kind: "decision", status: "pending", sortKey: 1 }),
        node("w", { status: "blocked", sortKey: 2 }),
      ],
      decisions: [decision("D1", { nodeId: "d" })],
    });
    using _stub = installStub(plan);
    await using _screen = await mountPlan(nextThread("dag-decision-purple"));

    await expect.element(page.getByRole("img", { name: "Plan dependency graph" })).toBeVisible();
    const dagPart = (nodeId: string, part: string) =>
      document
        .querySelector(`[data-umcode-plan-dag-node="${nodeId}"] [${part}]`)
        ?.getAttribute("class");
    expect(dagPart("d", "data-umcode-plan-node-accent")).toContain("fill-purple-500");
    expect(dagPart("d", "data-umcode-plan-node-status")).toContain("fill-purple-700");
    expect(dagPart("w", "data-umcode-plan-node-accent")).toContain("fill-warning");

    expect(
      document
        .querySelector('[data-umcode-plan-decision="D1"]')
        ?.className.split(" ")
        .includes("border-l-purple-500"),
    ).toBe(true);
    expect(
      document
        .querySelector('[data-umcode-plan-decision="D1"] [data-slot="badge"]')
        ?.getAttribute("style"),
    ).toContain("--color-purple-500");

    await press("Tree");
    await expect.element(page.getByRole("tree", { name: "Plan nodes" })).toBeVisible();
    const purpleBadge = (rowKey: string) =>
      document.querySelector(
        `[data-umcode-plan-tree-row="${rowKey}"] [data-slot="badge"][style*="--color-purple-500"]`,
      );
    expect(purpleBadge("d")).not.toBeNull();
    expect(purpleBadge("w")).toBeNull();
  });

  it("opens the Plan DAG fullscreen and renders selected node details inside the fullscreen aside", async () => {
    const plan = activePlan({
      nodes: [
        node("a", { title: "Foundation", status: "done", doneVia: "report", sortKey: 1 }),
        node("b", { title: "Ship UI", status: "pending", ownedFiles: ["apps/web/**"], sortKey: 2 }),
      ],
      edges: [{ nodeId: "b", dependsOn: "a" }],
    });
    using _stub = installStub(plan);
    await using _screen = await mountPlan(nextThread("dag-fullscreen-aside"));

    await expect.element(page.getByRole("img", { name: "Plan dependency graph" })).toBeVisible();
    await userEvent.click(page.getByRole("button", { name: "Fullscreen" }));

    let dialog: HTMLElement | null = null;
    await expect
      .poll(() => {
        dialog = document.body.querySelector<HTMLElement>(
          '[role="dialog"][aria-label="Plan dependency graph canvas fullscreen"]',
        );
        return dialog;
      })
      .not.toBeNull();

    const dagNodeB = dialog!.querySelector<HTMLElement>('[data-umcode-plan-dag-node="b"]')!;
    await userEvent.click(dagNodeB);

    await expect
      .poll(() =>
        dialog!.querySelector('[data-node-graph-fullscreen-aside] [data-umcode-plan-drawer="b"]'),
      )
      .not.toBeNull();
    expect(dialog!.querySelector("[data-node-graph-fullscreen-aside]")?.textContent).toContain(
      "apps/web/**",
    );

    await userEvent.keyboard("{Escape}");
    await expect
      .poll(() =>
        document.body.querySelector(
          '[role="dialog"][aria-label="Plan dependency graph canvas fullscreen"]',
        ),
      )
      .toBeNull();
  });

  it("isolates Ctrl+wheel zoom, pans when dragging a DAG node, and preserves node clicks and keyboard activation", async () => {
    const plan = activePlan({
      nodes: [
        node("a", { status: "done", doneVia: "report", sortKey: 1 }),
        node("b", { status: "pending", sortKey: 2 }),
        node("c", { status: "pending", sortKey: 3 }),
        node("d", { status: "pending", sortKey: 4 }),
      ],
      edges: [
        { nodeId: "b", dependsOn: "a" },
        { nodeId: "c", dependsOn: "b" },
        { nodeId: "d", dependsOn: "c" },
      ],
    });
    using _stub = installStub(plan);
    await page.viewport(900, 700);
    await using _screen = await mountPlan(nextThread("dag-canvas-usability"));

    await expect.element(page.getByRole("img", { name: "Plan dependency graph" })).toBeVisible();
    const viewport = document.querySelector<HTMLElement>("[data-node-graph-viewport]")!;
    const canvas = document.querySelector<HTMLElement>("[data-node-graph]")!;
    const readout = page.getByRole("button", { name: "Reset zoom to 100%" });

    // Plain wheel is not prevented (native scroll / page scroll chaining stays intact).
    const plainWheel = new WheelEvent("wheel", {
      bubbles: true,
      cancelable: true,
      deltaY: 40,
    });
    viewport.dispatchEvent(plainWheel);
    expect(plainWheel.defaultPrevented).toBe(false);

    // Ctrl+wheel zooms only the DAG canvas and does not bubble out.
    let outerWheelCount = 0;
    const outer = canvas.parentElement!;
    const onOuterWheel = () => {
      outerWheelCount += 1;
    };
    outer.addEventListener("wheel", onOuterWheel);
    try {
      await userEvent.click(readout);
      await expect.poll(() => readout.element().textContent).toBe("100%");
      const vpRect = viewport.getBoundingClientRect();
      const ctrlWheel = new WheelEvent("wheel", {
        bubbles: true,
        cancelable: true,
        ctrlKey: true,
        deltaY: -100,
        clientX: vpRect.left + 80,
        clientY: vpRect.top + 80,
      });
      viewport.dispatchEvent(ctrlWheel);
      expect(ctrlWheel.defaultPrevented).toBe(true);
      expect(outerWheelCount).toBe(0);
      await expect
        .poll(() => Number.parseInt(readout.element().textContent ?? "0", 10))
        .toBeGreaterThan(100);
    } finally {
      outer.removeEventListener("wheel", onOuterWheel);
    }

    // Zoom to max (200%) so horizontal pan is guaranteed, then drag starting on node "b".
    const zoomIn = page.getByRole("button", { name: "Zoom in" });
    while (!(zoomIn.element() as HTMLButtonElement).disabled) {
      await userEvent.click(zoomIn);
    }
    await expect.poll(() => viewport.scrollWidth > viewport.clientWidth).toBe(true);
    viewport.scrollLeft = 60;
    const beforeScrollLeft = viewport.scrollLeft;

    const nodeB = document.querySelector<SVGGElement>('[data-umcode-plan-dag-node="b"]')!;
    const nodeRect = nodeB.getBoundingClientRect();
    const startX = Math.round(nodeRect.left + 20);
    const startY = Math.round(nodeRect.top + 20);

    await act(async () => {
      nodeB.dispatchEvent(
        new PointerEvent("pointerdown", {
          bubbles: true,
          cancelable: true,
          button: 0,
          pointerId: 21,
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
          pointerId: 21,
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
          pointerId: 21,
          pointerType: "mouse",
          clientX: startX - 24,
          clientY: startY,
        }),
      );
      nodeB.dispatchEvent(new MouseEvent("click", { bubbles: true, cancelable: true, detail: 1 }));
    });

    expect(viewport.scrollLeft).toBeGreaterThan(beforeScrollLeft);
    expect(document.querySelector('[data-umcode-plan-drawer="b"]')).toBeNull();

    // Keyboard activation (Enter) on the focused SVG node still opens its drawer immediately.
    await act(async () => {
      nodeB.focus();
      nodeB.dispatchEvent(
        new KeyboardEvent("keydown", { key: "Enter", bubbles: true, cancelable: true }),
      );
    });
    expect(document.querySelector('[data-umcode-plan-drawer="b"]')).not.toBeNull();

    // A normal click on another node also opens its drawer cleanly.
    await clickDagNode("c");
    expect(document.querySelector('[data-umcode-plan-drawer="c"]')).not.toBeNull();
  });

  it("holds DAG orientation steady across the 480px hysteresis band", async () => {
    const plan = activePlan({
      nodes: [
        node("a", { status: "done", doneVia: "report", sortKey: 1 }),
        node("b", { status: "pending", sortKey: 2 }),
      ],
      edges: [{ nodeId: "b", dependsOn: "a" }],
    });
    using _stub = installStub(plan);
    const rootRef = ref(nextThread("dag-hysteresis"));
    await page.viewport(800, 700);
    const host = document.createElement("div");
    host.style.width = "600px";
    document.body.append(host);
    try {
      await using _screen = await render(
        <PlanTab shown={rootRef} panelRef={rootRef} root={rootRef} />,
        { container: host },
      );

      const svg = () =>
        host.querySelector<SVGSVGElement>('svg[aria-label="Plan dependency graph"]');
      const measuredContainer = () =>
        svg()!.closest<HTMLElement>("[data-node-graph]")!.parentElement!;

      await expect.poll(() => svg()?.getAttribute("data-orientation")).toBe("horizontal");

      const resizeAndAwaitObserver = async (
        targetHostWidth: number,
        predicate: (measuredWidth: number) => boolean,
      ) => {
        const container = measuredContainer();
        await new Promise<void>((resolve) => {
          const observer = new ResizeObserver(() => {
            if (predicate(container.getBoundingClientRect().width)) {
              observer.disconnect();
              resolve();
            }
          });
          observer.observe(container);
          host.style.width = `${targetHostWidth}px`;
        });
        await act(async () => undefined);
      };

      const chrome = 600 - measuredContainer().getBoundingClientRect().width;

      // Narrow the observed DAG container explicitly inside [456, 479] (the hysteresis band).
      await resizeAndAwaitObserver(Math.round(468 + chrome), (w) => w >= 456 && w < 480);
      const bandWidthFromHorizontal = measuredContainer().getBoundingClientRect().width;
      expect(bandWidthFromHorizontal).toBeGreaterThanOrEqual(456);
      expect(bandWidthFromHorizontal).toBeLessThan(480);
      expect(svg()?.getAttribute("data-orientation")).toBe("horizontal");

      // Narrow below 456px to cross the lower hysteresis edge into vertical orientation.
      await resizeAndAwaitObserver(Math.round(440 + chrome), (w) => w < 456);
      await expect.poll(() => svg()?.getAttribute("data-orientation")).toBe("vertical");

      // Widen back into [456, 479] from vertical: stays vertical until >= 480px.
      await resizeAndAwaitObserver(Math.round(468 + chrome), (w) => w >= 456 && w < 480);
      const bandWidthFromVertical = measuredContainer().getBoundingClientRect().width;
      expect(bandWidthFromVertical).toBeGreaterThanOrEqual(456);
      expect(bandWidthFromVertical).toBeLessThan(480);
      expect(svg()?.getAttribute("data-orientation")).toBe("vertical");

      // Widen to >= 480px: switches back to horizontal.
      await resizeAndAwaitObserver(Math.round(496 + chrome), (w) => w >= 480);
      await expect.poll(() => svg()?.getAttribute("data-orientation")).toBe("horizontal");
    } finally {
      host.remove();
    }
  });

  it("renders an old-server view without v10 fields exactly as before", async () => {
    const plan = activePlan({
      nodes: [
        node("seam", {
          status: "done",
          ownedFiles: ["src/a.ts"],
          baseCommitSha: HEX("a"),
          baseSource: "manual",
          verifiedHeadSha: HEX("b"),
          stamp: {
            stampId: 3,
            launchAttemptId: "la_1",
            baseCommitSha: HEX("a"),
            verifiedHeadSha: HEX("b"),
            diffHash: "c".repeat(64),
            policyRevision: 1,
            changedCount: 1,
            verifiedBy: "root",
            verifiedAt: "2026-12-04T10:30:00.000Z",
          },
        }),
      ],
    });
    using _stub = installStub(plan);
    await using _screen = await mountPlan(nextThread("old-server"));

    expect(dagStatus("seam")).toBe("done");
    expect(document.querySelector("[data-umcode-plan-workspace]")).toBeNull();
    expect(document.querySelector("[data-umcode-plan-node-chip=slot]")).toBeNull();

    await clickDagNode("seam");
    const drawer = document.querySelector('[data-umcode-plan-drawer="seam"]')!;
    expect(drawer.querySelector("[data-umcode-drawer-attested]")).toBeNull();
    expect(drawer.querySelector("[data-umcode-drawer-ambient]")).toBeNull();
    expect(drawer.querySelector("[data-umcode-drawer-stamp]")?.textContent).toContain(
      `head ${"b".repeat(12)} · base ${"a".repeat(12)} (manual)`,
    );
    expect(drawer.textContent).toContain(`base ${"a".repeat(12)} (manual)`);
    expect(drawer.textContent).not.toContain("base tree");
  });

  it("shows the shared workspace chip, ambient patterns, completion badges and slot cues", async () => {
    const treeStamp = {
      stampId: 9,
      launchAttemptId: "la_t",
      baseCommitSha: HEX("a"),
      verifiedHeadSha: HEX("1"),
      diffHash: "d".repeat(64),
      policyRevision: 2,
      changedCount: 4,
      verifiedBy: "root",
      verifiedAt: "2026-12-04T10:30:00.000Z",
      evidenceKind: "tree" as const,
      baseTree: HEX("2"),
      verifiedCommitSha: HEX("3"),
    };
    const plan = sharedPlanHeader(
      activePlan({
        nodes: [
          node("verified", {
            title: "Verified Lane",
            status: "done",
            doneVia: "verify",
            ownedFiles: ["crates/a/**"],
            baseCommitSha: HEX("a"),
            baseSource: "prepared",
            verifiedHeadSha: HEX("1"),
            stamp: treeStamp,
            sortKey: 1,
          }),
          node("adopted", {
            title: "Adopted Lane",
            status: "done",
            doneVia: "direct",
            ownedFiles: ["crates/b/**"],
            attestedSha: HEX("4"),
            sortKey: 2,
          }),
          node("direct", {
            title: "Direct Build",
            kind: "build",
            status: "done",
            doneVia: "direct",
            sortKey: 3,
          }),
          node("report", {
            title: "Reported Build",
            kind: "build",
            status: "done",
            doneVia: "report",
            sortKey: 4,
          }),
          node("rev-1", {
            title: "Review One",
            kind: "review",
            status: "done",
            doneVia: "report",
            reviewSlot: "rev-a",
            threadId: "reviewer-1",
            threadEnded: true,
            sortKey: 5,
          }),
          node("rev-2", {
            title: "Review Two",
            kind: "review",
            status: "running",
            reviewSlot: "rev-a",
            threadId: "reviewer-1",
            threadEnded: false,
            sortKey: 6,
          }),
          node("prep", {
            title: "Prepared Lane",
            status: "running",
            ownedFiles: ["crates/c/**"],
            launchAttemptId: "la_p",
            baseCommitSha: HEX("5"),
            baseSource: "prepared",
            sortKey: 7,
          }),
        ],
        edges: [{ nodeId: "rev-2", dependsOn: "rev-1" }],
      }),
    );
    using _stub = installStub(plan);
    await using _screen = await mountPlan(nextThread("shared-surfaces"));

    const chip = document.querySelector<HTMLElement>("[data-umcode-plan-workspace]")!;
    expect(chip.textContent).toBe("Shared workspace · engine");
    expect(chip.getAttribute("title")).toBe("/projects/sunrise/.worktrees/sunrise/engine");

    expect(dagStatus("verified")).toBe("verified");
    expect(dagStatus("adopted")).toBe("adopted");
    expect(dagStatus("direct")).toBe("done");
    expect(dagStatus("report")).toBe("done");
    expect(
      document.querySelector(
        '[data-umcode-plan-dag-node="rev-2"] [data-umcode-plan-node-chip=slot]',
      )?.textContent,
    ).toBe("slot rev-a");

    await clickDagNode("verified");
    let drawer = document.querySelector('[data-umcode-plan-drawer="verified"]')!;
    expect(drawer.querySelector("[data-umcode-drawer-stamp]")?.textContent).toContain(
      `tree ${"1".repeat(12)} · commit ${"3".repeat(12)}`,
    );
    expect(drawer.querySelector("[data-umcode-drawer-stamp]")?.textContent).not.toContain("head ");
    expect(drawer.querySelector("[data-umcode-drawer-stamp]")?.textContent).toContain(
      `base tree ${"2".repeat(12)}`,
    );
    expect(drawer.querySelector("[data-umcode-drawer-base]")?.textContent).toBe(
      `base ${"a".repeat(12)} (prepared) · base tree ${"2".repeat(12)}`,
    );
    const ambient = drawer.querySelector("[data-umcode-drawer-ambient]")!;
    expect(ambient.textContent).toContain("Ambient files (2)");
    expect(ambient.textContent).toContain("Cargo.lock");
    expect(ambient.textContent).toContain("**/*.snap");

    await clickDagNode("adopted");
    drawer = document.querySelector('[data-umcode-plan-drawer="adopted"]')!;
    expect(drawer.querySelector("[data-umcode-drawer-stamp]")).toBeNull();
    expect(drawer.querySelector("[data-umcode-drawer-attested]")?.textContent).toContain(`Adopted`);
    expect(drawer.querySelector("[data-umcode-drawer-attested]")?.textContent).toContain(
      `attested ${"4".repeat(12)}`,
    );

    await clickDagNode("prep");
    drawer = document.querySelector('[data-umcode-plan-drawer="prep"]')!;
    expect(drawer.querySelector("[data-umcode-drawer-base]")?.textContent).toBe(
      `base ${"5".repeat(12)} (prepared) · base tree`,
    );

    await clickDagNode("rev-1");
    drawer = document.querySelector('[data-umcode-plan-drawer="rev-1"]')!;
    expect(drawer.querySelector("[data-umcode-drawer-slot]")?.textContent).toBe("slot rev-a");
    expect(drawer.textContent).toContain("Ended");
    await clickDagNode("rev-2");
    drawer = document.querySelector('[data-umcode-plan-drawer="rev-2"]')!;
    expect(drawer.textContent).not.toContain("Ended");

    await press("Tree");
    expect(
      document.querySelector('[data-umcode-plan-tree-row="rev-2"] [data-umcode-node-slot]')
        ?.textContent,
    ).toBe("slot rev-a");
    expect(document.querySelector('[data-umcode-plan-tree-row="adopted"]')?.textContent).toContain(
      "adopted",
    );
    expect(document.querySelector('[data-umcode-plan-tree-row="verified"]')?.textContent).toContain(
      "verified",
    );
  });

  it("shows the exclusive resource chip, tooltip and badges and keeps a held node unready", async () => {
    const plan = activePlan({
      nodes: [
        node("holder", {
          title: "Holder",
          status: "running",
          exclusiveResource: "gpu",
          sortKey: 1,
        }),
        node("held", { title: "Held", status: "pending", exclusiveResource: "gpu", sortKey: 2 }),
        node("free", { title: "Free", status: "pending", sortKey: 3 }),
      ],
      edges: [],
    });
    using _stub = installStub(plan);
    await using _screen = await mountPlan(nextThread("exclusive-resource"));

    expect(
      document.querySelector(
        '[data-umcode-plan-dag-node="held"] [data-umcode-plan-node-chip=resource]',
      )?.textContent,
    ).toBe("res gpu");
    expect(
      document.querySelector('[data-umcode-plan-dag-node="held"] title')?.textContent,
    ).toContain("resource gpu");
    expect(dagStatus("held")).toBe("pending");
    expect(dagStatus("free")).toBe("ready");
    expect(
      document
        .querySelector('[data-umcode-plan-dag-node="held"]')
        ?.getAttribute("data-umcode-plan-dag-ready"),
    ).toBeNull();

    await clickDagNode("held");
    const drawer = document.querySelector('[data-umcode-plan-drawer="held"]')!;
    expect(drawer.querySelector("[data-umcode-drawer-resource]")?.textContent).toBe("resource gpu");

    await press("Tree");
    expect(
      document.querySelector('[data-umcode-plan-tree-row="held"] [data-umcode-node-resource]')
        ?.textContent,
    ).toBe("resource gpu");
  });
});

const reviewOf = (over: Partial<PlanReviewView> = {}): PlanReviewView => ({
  state: "unreviewed",
  structuralRevision: 3,
  reviewRevision: null,
  reviewGeneration: 2,
  reviewerThreadId: null,
  reason: null,
  note: null,
  reviewedAt: null,
  ...over,
});

const reviewedPlan = (review: PlanReviewView | undefined): PlanView => {
  const base = activePlan();
  return { ...base, plan: { ...base.plan!, ...(review === undefined ? {} : { review }) } };
};

const REVIEW_SELECTOR = "[data-umcode-plan-review]";

const mountReview = async (threadId: string, onOpenThread?: (threadId: string) => void) => {
  const rootRef = ref(threadId);
  await page.viewport(1200, 900);
  return render(
    <PlanTab
      shown={rootRef}
      panelRef={rootRef}
      root={rootRef}
      {...(onOpenThread === undefined ? {} : { onOpenThread })}
    />,
  );
};

describe("PlanTab review bar", () => {
  it("renders the five review badges with the structural revision", async () => {
    const cases: ReadonlyArray<readonly [PlanReviewView, string]> = [
      [reviewOf({ state: "unreviewed", reason: "rejected", note: "Fix it" }), "Changes requested"],
      [reviewOf({ state: "unreviewed" }), "Unreviewed"],
      [reviewOf({ state: "in_review", reviewerThreadId: "thread:r" }), "In review"],
      [reviewOf({ state: "approved", reviewRevision: 3 }), "Approved by spec-reviewer"],
      [reviewOf({ state: "owner_approved", reviewRevision: 3 }), "Approved by owner"],
    ];
    for (const [review, label] of cases) {
      using _stub = installStub(reviewedPlan(review));
      await using _screen = await mountReview(nextThread("review-badge"));
      await expect.element(page.getByText(label, { exact: true })).toBeVisible();
      expect(document.querySelector(REVIEW_SELECTOR)?.textContent).toContain("rev 3");
    }
  });

  it("opens the reviewer thread and labels it Reviewer or Last reviewer", async () => {
    const opened: Array<string> = [];
    {
      using _stub = installStub(
        reviewedPlan(reviewOf({ state: "in_review", reviewerThreadId: "thread:spec-1" })),
      );
      await using _screen = await mountReview(nextThread("review-link"), (id) => opened.push(id));
      await expect.element(page.getByText("Reviewer", { exact: true })).toBeVisible();
      await press(/Open reviewer thread/);
      expect(opened).toEqual(["thread:spec-1"]);
    }
    using _stub = installStub(
      reviewedPlan(reviewOf({ state: "approved", reviewerThreadId: "thread:spec-1" })),
    );
    await using _screen = await mountReview(nextThread("review-link"), (id) => opened.push(id));
    await expect.element(page.getByText("Last reviewer", { exact: true })).toBeVisible();
  });

  it("prefixes the note by reason and shows long notes behind Show more", async () => {
    const notes: ReadonlyArray<readonly [PlanReviewView, string]> = [
      [
        reviewOf({ reason: "rejected", note: "Node a owns no files." }),
        "Spec-reviewer findings: Node a owns no files.",
      ],
      [
        reviewOf({ reason: "changed", note: "Plan changed at structural revision 4." }),
        "Changed after review. Plan changed at structural revision 4.",
      ],
      [reviewOf({ reason: "revoked" }), "Approval revoked."],
    ];
    for (const [review, text] of notes) {
      using _stub = installStub(reviewedPlan(review));
      await using _screen = await mountReview(nextThread("review-note"));
      await expect.element(page.getByText(text, { exact: true })).toBeVisible();
    }
    using _stub = installStub(
      reviewedPlan(reviewOf({ reason: "rejected", note: `${"long finding ".repeat(60)}` })),
    );
    await using _screen = await mountReview(nextThread("review-note-long"));
    await press("Show more");
    await expect.element(page.getByRole("button", { name: "Show less" })).toBeVisible();
  });

  it("confirms, posts the pinned approve, and refreshes the plan", async () => {
    using stub = installStub(reviewedPlan(reviewOf({ state: "in_review" })));
    const confirms: Array<string> = [];
    state.confirm = async (message) => {
      confirms.push(message);
      return true;
    };
    stub.mutationResponse = {
      status: 200,
      body: {
        version: 1,
        planId: "plan_1",
        planRevision: 2,
        review: reviewOf({ state: "owner_approved", reviewRevision: 3, reviewGeneration: 3 }),
      },
    };
    const threadId = nextThread("review-approve");
    await using _screen = await mountReview(threadId);
    await press("Approve / Skip review");
    await expect
      .poll(() => stub.posts)
      .toEqual([
        {
          path: `/threads/${threadId}/plans/plan_1/review`,
          body: { action: "approve", expectedStructuralRevision: 3, expectedReviewGeneration: 2 },
        },
      ]);
    expect(confirms).toEqual([
      "Launch work nodes without a spec-reviewer approval? This covers structural revision 3 only.",
    ]);
    stub.planResponse = {
      status: 200,
      body: {
        version: 1,
        plan: reviewedPlan(
          reviewOf({ state: "owner_approved", reviewRevision: 3, reviewGeneration: 3 }),
        ),
      },
    };
    await stub.publishPlanChanged();
    await expect.element(page.getByText("Approved by owner", { exact: true })).toBeVisible();
  });

  it("does not post when the confirmation is declined", async () => {
    using stub = installStub(reviewedPlan(reviewOf()));
    state.confirm = async () => false;
    await using _screen = await mountReview(nextThread("review-decline"));
    await press("Approve / Skip review");
    await act(async () => undefined);
    expect(stub.posts).toEqual([]);
  });

  it("posts the pinned revoke for an approved plan without asking", async () => {
    using stub = installStub(
      reviewedPlan(reviewOf({ state: "approved", reviewRevision: 3, reviewGeneration: 4 })),
    );
    let asked = false;
    state.confirm = async () => {
      asked = true;
      return true;
    };
    stub.mutationResponse = {
      status: 200,
      body: {
        version: 1,
        planId: "plan_1",
        planRevision: 2,
        review: reviewOf({ reason: "revoked", reviewGeneration: 5 }),
      },
    };
    const threadId = nextThread("review-revoke");
    await using _screen = await mountReview(threadId);
    expect(page.getByRole("button", { name: "Approve / Skip review" }).elements()).toHaveLength(0);
    await press("Revoke approval");
    await expect
      .poll(() => stub.posts)
      .toEqual([
        {
          path: `/threads/${threadId}/plans/plan_1/review`,
          body: { action: "revoke", expectedStructuralRevision: 3, expectedReviewGeneration: 4 },
        },
      ]);
    expect(asked).toBe(false);
    stub.planResponse = {
      status: 200,
      body: {
        version: 1,
        plan: reviewedPlan(reviewOf({ reason: "revoked", reviewGeneration: 5 })),
      },
    };
    await stub.publishPlanChanged();
    await expect.element(page.getByText("Approval revoked.", { exact: true })).toBeVisible();
    await expect.element(page.getByText("Unreviewed", { exact: true })).toBeVisible();
  });

  const deltaPlan = (
    review: PlanReviewView,
    pendingReview: number | undefined,
    nodes: PlanView["nodes"],
  ): PlanView => {
    const base = reviewedPlan(review);
    return {
      ...base,
      nodes,
      counts: { ...base.counts, ...(pendingReview === undefined ? {} : { pendingReview }) },
    };
  };
  const survivingNodes = [
    node("a", { status: "pending", sortKey: 1 }),
    node("c", { status: "pending", reviewPending: true, sortKey: 2 }),
  ];

  it.each([
    ["changed", reviewOf({ state: "unreviewed", reason: "changed", reviewRevision: 2 })],
    ["in review", reviewOf({ state: "in_review", reviewerThreadId: "thread:spec-1" })],
    ["rejected", reviewOf({ state: "unreviewed", reason: "rejected", note: "Fix it" })],
  ] as const)(
    "offers Approve and Revoke while the delta is %s and approved lanes survive",
    async (name, review) => {
      using stub = installStub(deltaPlan({ ...review, reviewGeneration: 4 }, 1, survivingNodes));
      stub.mutationResponse = {
        status: 200,
        body: {
          version: 1,
          planId: "plan_1",
          planRevision: 2,
          review: reviewOf({ reason: "revoked", reviewGeneration: 5 }),
        },
      };
      const threadId = nextThread(`review-revoke-surviving-${name.replace(" ", "-")}`);
      await using _screen = await mountReview(threadId);
      await expect
        .element(page.getByRole("button", { name: "Approve / Skip review" }))
        .toBeVisible();
      await press("Revoke approval");
      await expect
        .poll(() => stub.posts)
        .toEqual([
          {
            path: `/threads/${threadId}/plans/plan_1/review`,
            body: { action: "revoke", expectedStructuralRevision: 3, expectedReviewGeneration: 4 },
          },
        ]);
    },
  );

  it("hides Revoke on never-approved plans and when every active lane awaits review", async () => {
    const neverApproved = [
      node("a", { status: "pending", reviewPending: true, sortKey: 1 }),
      node("c", { status: "pending", reviewPending: true, sortKey: 2 }),
    ];
    const cases: ReadonlyArray<readonly [string, PlanReviewView]> = [
      ["unreviewed", reviewOf({ state: "unreviewed" })],
      ["changed", reviewOf({ state: "unreviewed", reason: "changed", reviewRevision: 2 })],
      ["in-review", reviewOf({ state: "in_review", reviewerThreadId: "thread:spec-1" })],
      ["rejected", reviewOf({ state: "unreviewed", reason: "rejected", note: "Fix it" })],
    ];
    for (const [name, review] of cases) {
      using _stub = installStub(deltaPlan(review, 2, neverApproved));
      await using _screen = await mountReview(nextThread(`review-no-revoke-${name}`));
      await expect
        .element(page.getByRole("button", { name: "Approve / Skip review" }))
        .toBeVisible();
      expect(page.getByRole("button", { name: "Revoke approval" }).elements()).toHaveLength(0);
    }
  });

  it("hides Revoke on older-server payloads without delta-review counts", async () => {
    const cases: ReadonlyArray<readonly [string, PlanReviewView]> = [
      ["unreviewed", reviewOf({ state: "unreviewed" })],
      ["changed", reviewOf({ state: "unreviewed", reason: "changed", reviewRevision: 2 })],
      ["in-review", reviewOf({ state: "in_review", reviewerThreadId: "thread:spec-1" })],
    ];
    for (const [name, review] of cases) {
      using _stub = installStub(
        deltaPlan(review, undefined, [node("a", { status: "pending", sortKey: 1 })]),
      );
      await using _screen = await mountReview(nextThread(`review-no-revoke-legacy-${name}`));
      await expect.element(page.getByText("rev 3", { exact: true })).toBeVisible();
      expect(page.getByRole("button", { name: "Revoke approval" }).elements()).toHaveLength(0);
    }
  });

  it("shows the stale message and refreshes", async () => {
    using stub = installStub(reviewedPlan(reviewOf()));
    stub.mutationResponse = {
      status: 409,
      body: { error: "stale", message: "Plan review changed.", currentRevision: 4 },
    };
    await using _screen = await mountReview(nextThread("review-stale"));
    await press("Approve / Skip review");
    await expect
      .element(page.getByText("Plan changed; showing the latest review state."))
      .toBeVisible();
    stub.planResponse = {
      status: 200,
      body: {
        version: 1,
        plan: reviewedPlan(reviewOf({ state: "approved", reviewRevision: 3, reviewGeneration: 4 })),
      },
    };
    await stub.publishPlanChanged();
    await expect
      .element(page.getByText("Approved by spec-reviewer", { exact: true }))
      .toBeVisible();
  });

  it("hides the controls without operate access and the whole bar on older servers", async () => {
    {
      using _stub = installStub(reviewedPlan(reviewOf()));
      state.operate = false;
      await using _screen = await mountReview(nextThread("review-readonly"));
      await expect.element(page.getByText("Unreviewed", { exact: true })).toBeVisible();
      expect(page.getByRole("button", { name: /Approve|Revoke/ }).elements()).toHaveLength(0);
    }
    using _stub = installStub(reviewedPlan(undefined));
    await using _screen = await mountReview(nextThread("review-absent"));
    await expect.element(page.getByText("Implementation Plan")).toBeVisible();
    expect(document.querySelector(REVIEW_SELECTOR)).toBeNull();
  });

  it("shows the delta-review count and omits it when approved, zero or undefined", async () => {
    const counted = (review: PlanReviewView, pendingReview?: number): PlanView => {
      const base = reviewedPlan(review);
      return {
        ...base,
        counts: { ...base.counts, ...(pendingReview === undefined ? {} : { pendingReview }) },
      };
    };
    const cases: ReadonlyArray<readonly [PlanView, string | null]> = [
      [counted(reviewOf({ state: "unreviewed" }), 3), "3 nodes pending review"],
      [counted(reviewOf({ state: "unreviewed" }), 1), "1 node pending review"],
      [counted(reviewOf({ state: "approved", reviewRevision: 3 }), 0), null],
      [counted(reviewOf({ state: "approved", reviewRevision: 3 })), null],
    ];
    for (const [view, label] of cases) {
      using _stub = installStub(view);
      await using _screen = await mountReview(nextThread("review-delta"));
      await expect.element(page.getByText("rev 3", { exact: true })).toBeVisible();
      const text = document.querySelector("[data-umcode-plan-pending-review]")?.textContent ?? null;
      expect(text).toBe(label);
    }
  });
});

describe("PlanTab hide done, hotfix, milestone and review chips", () => {
  const HIDE_PLAN = () =>
    activePlan({
      nodes: [
        node("d1", { status: "done", sortKey: 1 }),
        node("d2", { status: "done", sortKey: 2 }),
        node("ms", { kind: "milestone", status: "done", compactedCount: 7, sortKey: 3 }),
        node("run", { status: "running", sortKey: 4 }),
      ],
      edges: [{ nodeId: "run", dependsOn: "d1" }],
    });
  const dagNodeIds = () =>
    [...document.querySelectorAll("[data-umcode-plan-dag-node]")].map((el) =>
      el.getAttribute("data-umcode-plan-dag-node"),
    );

  it("hides live done nodes by default, keeps the milestone, and expands from the rollup chip", async () => {
    using _stub = installStub(HIDE_PLAN());
    localStorage.removeItem(HIDE_DONE_KEY);
    await using _screen = await mountPlan(nextThread("hide-done"));

    await expect.element(page.getByText("✓ 2 done")).toBeVisible();
    expect(dagNodeIds().toSorted()).toEqual(["ms", "run"]);
    expect(
      document.querySelector(
        '[data-umcode-plan-dag-node="ms"] [data-umcode-plan-node-chip=compacted]',
      )?.textContent,
    ).toBe("✓ 7");

    await press("Show 2 done nodes");
    expect(dagNodeIds().toSorted()).toEqual(["d1", "d2", "ms", "run"]);
    expect(document.querySelector("[data-umcode-plan-done-rollup]")).toBeNull();
    expect(localStorage.getItem(HIDE_DONE_KEY)).toBe("false");

    await press("Hide done");
    expect(dagNodeIds().toSorted()).toEqual(["ms", "run"]);
    expect(localStorage.getItem(HIDE_DONE_KEY)).toBe("true");
  });

  it("applies hide done to the Tree view and reads the stored preference", async () => {
    using _stub = installStub(HIDE_PLAN());
    localStorage.setItem(HIDE_DONE_KEY, "true");
    await using _screen = await mountPlan(nextThread("hide-done-tree"));
    await press("Tree");
    await expect.element(page.getByRole("tree", { name: "Plan nodes" })).toBeVisible();
    const rows = () =>
      [...document.querySelectorAll("[data-umcode-plan-tree-row]")].map((el) =>
        el.getAttribute("data-umcode-plan-tree-row"),
      );
    expect(rows().toSorted()).toEqual(["ms", "run"]);
    expect(
      document.querySelector('[data-umcode-plan-tree-row="ms"] [data-umcode-node-compacted]')
        ?.textContent,
    ).toContain("✓ 7");
    await press("Hide done");
    expect(rows().toSorted()).toEqual(["d1", "d2", "ms", "run"]);
  });

  it("shows a one-click summary when every node is done and hidden", async () => {
    using _stub = installStub(
      activePlan({
        nodes: [node("d1", { status: "done" }), node("d2", { status: "done", sortKey: 2 })],
      }),
    );
    localStorage.removeItem(HIDE_DONE_KEY);
    await using _screen = await mountPlan(nextThread("all-done"));
    await expect.element(page.getByText("All 2 nodes are done and hidden.")).toBeVisible();
    expect(dagNodeIds()).toEqual([]);
    await press("Show 2 done nodes");
    expect(dagNodeIds().toSorted()).toEqual(["d1", "d2"]);
  });

  it("renders hotfix and milestone cards, the review chip and the drawer details", async () => {
    using _stub = installStub(
      activePlan({
        nodes: [
          node("hf", { kind: "hotfix", status: "pending", reviewPending: true, sortKey: 1 }),
          node("ms", { kind: "milestone", status: "done", compactedCount: 4, sortKey: 2 }),
        ],
      }),
    );
    localStorage.removeItem(HIDE_DONE_KEY);
    await using _screen = await mountPlan(nextThread("kinds"));

    const card = (id: string) => document.querySelector(`[data-umcode-plan-dag-node="${id}"]`)!;
    expect(card("hf").textContent).toContain("hotfix · hf");
    expect(card("hf").querySelector("[data-umcode-plan-node-chip=review]")?.textContent).toBe(
      "review",
    );
    expect(card("ms").textContent).toContain("milestone · ms");
    expect(card("ms").querySelector("[data-umcode-plan-node-chip=compacted]")?.textContent).toBe(
      "✓ 4",
    );

    await clickDagNode("hf");
    expect(
      document.querySelector('[data-umcode-plan-drawer="hf"] [data-umcode-drawer-review-pending]')
        ?.textContent,
    ).toBe("Pending review");
    await clickDagNode("ms");
    expect(
      document.querySelector('[data-umcode-plan-drawer="ms"] [data-umcode-drawer-compacted]')
        ?.textContent,
    ).toContain("4 completed nodes compacted");
  });

  it("renders older-server views without the new optional fields", async () => {
    using _stub = installStub(
      activePlan({
        nodes: [
          node("ms", { kind: "milestone", status: "done", sortKey: 1 }),
          node("hf", { kind: "hotfix", status: "running", sortKey: 2 }),
        ],
      }),
    );
    localStorage.removeItem(HIDE_DONE_KEY);
    await using _screen = await mountPlan(nextThread("old-optional"));
    expect(dagNodeIds().toSorted()).toEqual(["hf", "ms"]);
    expect(document.querySelector("[data-umcode-plan-node-chip=compacted]")).toBeNull();
    expect(document.querySelector("[data-umcode-plan-node-chip=review]")).toBeNull();
    expect(document.querySelector("[data-umcode-plan-done-rollup]")).toBeNull();
    expect(document.querySelector("[data-umcode-plan-pending-review]")).toBeNull();
  });
});
