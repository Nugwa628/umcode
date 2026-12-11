import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  type EnvironmentId,
  MessageId,
  RunId,
  type ThreadId,
  TurnItemId,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { useState } from "react";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";

import { act, render } from "../../../test/render";
import { SharedTooltipProvider } from "~/components/ui/shared-tooltip";
import { makeThreadProjectionFixture } from "~/test-fixtures";
import { selectDeckPanes } from "./deckState";
import { EmbeddedPaneChat } from "./EmbeddedPaneChat";
import { OpsStage } from "./OpsStage";
import type { TreeNode } from "./wire";

const ENVIRONMENT = "environment-pane-preview" as EnvironmentId;
const ROOT = "thread-root";
const MEMBERS = ["agent-a", "agent-b", "agent-c", "agent-d"];

const store = vi.hoisted(() => ({
  projections: new Map<string, unknown>(),
  listeners: new Set<() => void>(),
}));

vi.mock("~/components/ChatView", () => ({
  default: (props: { readonly threadId: string }) => (
    <div data-test-chatview={props.threadId}>
      <textarea aria-label={`Message ${props.threadId}`} />
    </div>
  ),
}));

vi.mock("~/state/entities", async (importOriginal) => {
  const [original, { useSyncExternalStore }, { makeThreadFixture: shellFixture }] =
    await Promise.all([
      importOriginal<typeof import("~/state/entities")>(),
      import("react"),
      import("~/test-fixtures"),
    ]);
  return {
    ...original,
    useQuietThreadShell: (
      ref: { readonly environmentId: string; readonly threadId: string } | null,
    ) =>
      ref === null
        ? null
        : (shellFixture({
            environmentId: ref.environmentId as EnvironmentId,
            id: ref.threadId as ThreadId,
            title: ref.threadId,
          }) as never),
    useThreadProjection: (ref: { readonly threadId: string } | null) =>
      useSyncExternalStore(
        (listener) => {
          store.listeners.add(listener);
          return () => store.listeners.delete(listener);
        },
        () => (ref === null ? null : (store.projections.get(ref.threadId) ?? null)),
      ) as never,
  };
});

const AT = DateTime.makeUnsafe("2026-10-23T10:00:00.000Z");

const ref = (threadId: string) => scopeThreadRef(ENVIRONMENT, threadId as ThreadId);

function projectionOf(
  threadId: string,
  turns: number,
  lastReply = `Answer ${turns - 1} from ${threadId}`,
): OrchestrationV2ThreadProjection {
  const base = makeThreadProjectionFixture();
  const id = threadId as ThreadId;
  const runId = RunId.make(`${threadId}-run`);
  const item = (suffix: string, ordinal: number) => ({
    id: TurnItemId.make(`${threadId}-${suffix}`),
    threadId: id,
    runId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal,
    status: "completed" as const,
    title: null,
    startedAt: AT,
    completedAt: AT,
    updatedAt: AT,
  });
  const turnItems: Array<OrchestrationV2TurnItem> = [];
  for (let turn = 0; turn < turns; turn++) {
    turnItems.push(
      {
        ...item(`user-${turn}`, turn * 2),
        type: "user_message",
        createdBy: "user",
        creationSource: "web",
        messageId: MessageId.make(`${threadId}-user-${turn}`),
        inputIntent: "turn_start",
        text: `Question ${turn} for ${threadId}`,
        attachments: [],
      },
      {
        ...item(`reply-${turn}`, turn * 2 + 1),
        type: "assistant_message",
        messageId: MessageId.make(`${threadId}-reply-${turn}`),
        text: turn === turns - 1 ? lastReply : `Answer ${turn} from ${threadId}`,
        streaming: false,
      },
    );
  }
  return {
    ...base,
    thread: { ...base.thread, id, title: threadId },
    runs: [
      {
        id: runId,
        threadId: id,
        ordinal: 1,
        providerInstanceId: base.thread.providerInstanceId,
        modelSelection: base.thread.modelSelection,
        providerThreadId: null,
        userMessageId: MessageId.make(`${threadId}-user-0`),
        rootNodeId: null,
        activeAttemptId: null,
        status: "completed",
        requestedAt: AT,
        startedAt: AT,
        completedAt: AT,
        checkpointId: null,
        contextHandoffId: null,
      },
    ],
    turnItems,
    visibleTurnItems: turnItems.map((turnItem, position) => ({
      position,
      visibility: "local" as const,
      sourceThreadId: id,
      sourceItemId: turnItem.id,
      item: turnItem,
    })),
  };
}

function seed(turns: number) {
  store.projections.clear();
  for (const id of [ROOT, ...MEMBERS]) publish(id, projectionOf(id, turns));
}

const publish = (threadId: string, projection: OrchestrationV2ThreadProjection) => {
  store.projections.set(threadId, { environmentId: ENVIRONMENT, projection });
  for (const listener of store.listeners) listener();
};

const treeNode = (threadId: string, depth: number): TreeNode =>
  ({
    threadId,
    taskId: null,
    parentThreadId: depth === 0 ? null : ROOT,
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
    pendingRequestKind: null,
    openQuestion: null,
    questionsToAnswer: 0,
    startedAt: `2026-01-01T00:00:0${depth}.000Z`,
    endedAt: null,
  }) as unknown as TreeNode;

const noop = () => {};

function Deck({ members = MEMBERS }: { readonly members?: ReadonlyArray<string> }) {
  const [focused, setFocused] = useState<string | null>(null);
  const tree = [treeNode(ROOT, 0), ...members.map((id) => treeNode(id, 1))];
  const selection = selectDeckPanes(
    tree,
    ROOT,
    { pinnedIds: [...members], dismissedIds: [] },
    focused,
  );
  return (
    <SharedTooltipProvider>
      <div style={{ display: "flex", flexDirection: "column", height: 800, width: 1300 }}>
        <div style={{ height: 120, display: "flex", flexDirection: "column" }}>
          <EmbeddedPaneChat
            threadRef={ref(ROOT)}
            hostRef={ref(ROOT)}
            background={false}
            onOpenToolDiff={noop}
            onRunShellCommand={noop}
          />
        </div>
        <OpsStage
          shown={ref(ROOT)}
          root={ref(ROOT)}
          tree={tree}
          selection={selection}
          activeTab="tree"
          tabCounts={{ tree: members.length, plan: 0, todos: 0, scripts: 0, usage: 0 }}
          pinnedSet={new Set(members)}
          focusedPaneId={focused}
          chatOpen
          opsExpanded={false}
          canExpand={false}
          portrait={false}
          widePortrait={false}
          live={undefined as never}
          scripts={undefined as never}
          onSelectTab={noop}
          onToggleExpand={noop}
          onOpenThread={setFocused}
          onOpenCoordinator={noop}
          onTogglePin={noop}
          onFocusPane={setFocused}
          onFocusAsker={noop}
          onDismissPane={noop}
          onAddSplit={noop}
          onBackToTree={noop}
          onOpenPanes={noop}
          onOpenToolDiff={noop}
          onRunShellCommand={noop}
          onOpenUtilityDrawer={noop}
        />
      </div>
    </SharedTooltipProvider>
  );
}

const paneChatViews = () =>
  document.querySelectorAll("[data-umcode-agent-pane] [data-test-chatview]").length;
const paneComposers = () => document.querySelectorAll("[data-umcode-agent-pane] textarea").length;
const previews = () => document.querySelectorAll("[data-umcode-pane-preview]").length;

describe("PanePreview in the deck", () => {
  it("mounts no pane ChatView until a pane is focused, then one, then none again", async () => {
    seed(2);
    await page.viewport(1400, 900);
    await using _screen = await render(<Deck />);

    await expect.element(page.getByText("Answer 1 from agent-a")).toBeVisible();
    expect(document.querySelectorAll("[data-umcode-agent-pane]")).toHaveLength(4);
    expect(previews()).toBe(4);
    expect(paneChatViews()).toBe(0);
    expect(paneComposers()).toBe(0);
    expect(document.querySelectorAll("[data-test-chatview]")).toHaveLength(1);
    expect(document.querySelector(`[data-test-chatview="${ROOT}"]`)).not.toBeNull();

    await userEvent.click(page.getByRole("button", { name: "Focus agent-b" }));
    await expect.element(page.getByRole("textbox", { name: "Message agent-b" })).toBeVisible();
    expect(document.querySelectorAll("[data-umcode-agent-pane]")).toHaveLength(1);
    expect(paneChatViews()).toBe(1);
    expect(previews()).toBe(0);
    expect(document.querySelectorAll("[data-test-chatview]")).toHaveLength(2);

    await userEvent.click(page.getByRole("button", { name: "Restore grid from agent-b" }));
    await expect.element(page.getByText("Answer 1 from agent-d")).toBeVisible();
    expect(document.querySelectorAll("[data-umcode-agent-pane]")).toHaveLength(4);
    expect(paneChatViews()).toBe(0);
    expect(previews()).toBe(4);
    expect(document.querySelectorAll("[data-test-chatview]")).toHaveLength(1);
  });

  it("returns to the previews from Back to grid", async () => {
    seed(2);
    await page.viewport(1400, 900);
    await using _screen = await render(<Deck />);

    await userEvent.click(page.getByRole("button", { name: "Focus agent-c" }));
    await expect.element(page.getByRole("textbox", { name: "Message agent-c" })).toBeVisible();
    await userEvent.click(page.getByRole("button", { name: "Back to grid (4)" }));
    await expect.element(page.getByText("Answer 1 from agent-c")).toBeVisible();
    expect(paneChatViews()).toBe(0);
    expect(previews()).toBe(4);
  });

  it("shows each thread's timeline with no composer in the preview", async () => {
    seed(2);
    await page.viewport(1400, 900);
    await using _screen = await render(<Deck />);

    for (const id of MEMBERS) {
      await expect.element(page.getByText(`Question 0 for ${id}`)).toBeVisible();
      await expect.element(page.getByText(`Answer 1 from ${id}`)).toBeVisible();
    }
    expect(page.getByRole("textbox", { name: /^Message agent-/ }).elements()).toHaveLength(0);
  });

  it("swaps in a focusable composer after a keyboard focus", async () => {
    seed(2);
    await page.viewport(1400, 900);
    await using _screen = await render(<Deck />);
    await expect.element(page.getByText("Answer 1 from agent-a")).toBeVisible();

    const focusButton = page
      .getByRole("button", { name: "Focus agent-a" })
      .element() as HTMLElement;
    await act(() => focusButton.focus());
    expect(document.activeElement).toBe(focusButton);
    await userEvent.keyboard("{Enter}");

    const composer = page.getByRole("textbox", { name: "Message agent-a" });
    await expect.element(composer).toBeVisible();
    const textarea = composer.element() as HTMLElement;
    await act(() => textarea.focus());
    expect(document.activeElement).toBe(textarea);
    expect(paneChatViews()).toBe(1);
  });

  it("keeps streaming new turn items into an unfocused preview", async () => {
    seed(2);
    await page.viewport(1400, 900);
    await using _screen = await render(<Deck />);
    await expect.element(page.getByText("Answer 1 from agent-a")).toBeVisible();

    await act(() => publish("agent-a", projectionOf("agent-a", 2, "Fresh streamed answer")));
    await expect.element(page.getByText("Fresh streamed answer")).toBeVisible();
    expect(paneChatViews()).toBe(0);
  });

  it("opens a long thread scrolled to its latest turn", async () => {
    seed(40);
    await page.viewport(1400, 900);
    await using _screen = await render(<Deck />);

    await expect.element(page.getByText("Answer 39 from agent-a")).toBeInViewport();
    const first = page.getByText("Question 0 for agent-a").elements()[0];
    const preview = document.querySelector('[data-umcode-pane-preview="agent-a"]');
    if (first !== undefined && preview !== null) {
      expect(first.getBoundingClientRect().bottom).toBeLessThanOrEqual(
        preview.getBoundingClientRect().top,
      );
    }
  });

  it("gives a lone pane the full chat and no grid to restore, then previews once a second opens", async () => {
    seed(2);
    await page.viewport(1400, 900);
    await using screen = await render(<Deck members={["agent-a"]} />);

    await expect.element(page.getByRole("textbox", { name: "Message agent-a" })).toBeVisible();
    expect(paneChatViews()).toBe(1);
    expect(previews()).toBe(0);
    expect(
      page.getByRole("button", { name: /^(Focus|Restore grid from) / }).elements(),
    ).toHaveLength(0);

    await screen.rerender(<Deck members={["agent-a", "agent-b"]} />);
    await expect.element(page.getByText("Answer 1 from agent-b")).toBeVisible();
    expect(document.querySelectorAll("[data-umcode-agent-pane]")).toHaveLength(2);
    expect(paneChatViews()).toBe(0);
    expect(previews()).toBe(2);
    expect(page.getByRole("textbox", { name: /^Message agent-/ }).elements()).toHaveLength(0);
  });
});
