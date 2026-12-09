import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";

import { render } from "../../../test/render";
import { SharedTooltipProvider } from "~/components/ui/shared-tooltip";
import { AgentTreeTab } from "./AgentTreeTab";
import type { TodoItem, TreeNode } from "./wire";

const ENVIRONMENT = "environment-agent-tree-todos" as EnvironmentId;
const ROOT = "root-tree-todos" as ThreadId;
const LEAD_A = "lead-alpha" as ThreadId;
const LEAD_B = "lead-beta" as ThreadId;
const WORKER_DONE = "worker-done" as ThreadId;

const renders = vi.hoisted(() => ({ tab: 0, cards: [] as Array<string> }));

vi.mock("~/state/session", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/session")>()),
  // AgentTreeTab is the only caller in this file, so each call is one invocation of its body.
  useEnvironmentScope: () => {
    renders.tab += 1;
    return true;
  },
}));

// A card whose body re-runs re-creates at least one of these elements, so their renders mark which cards re-rendered.
vi.mock("./QuestionMarks", async (importOriginal) => {
  const original = await importOriginal<typeof import("./QuestionMarks")>();
  return {
    ...original,
    WaitingOnParentMark: (props: Parameters<typeof original.WaitingOnParentMark>[0]) => {
      renders.cards.push(props.node.threadId);
      return original.WaitingOnParentMark(props);
    },
    QuestionsFromChildrenChip: (
      props: Parameters<typeof original.QuestionsFromChildrenChip>[0],
    ) => {
      renders.cards.push(props.node.threadId);
      return original.QuestionsFromChildrenChip(props);
    },
  };
});

vi.mock("./AgentTreeTodosPanel", async (importOriginal) => {
  const original = await importOriginal<typeof import("./AgentTreeTodosPanel")>();
  return {
    ...original,
    AgentNodeTodosPopover: (props: Parameters<typeof original.AgentNodeTodosPopover>[0]) => {
      renders.cards.push(props.node.threadId);
      return <original.AgentNodeTodosPopover {...props} />;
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
        ? async () => ({ _tag: "Success" })
        : original.useAtomCommand(command)) as typeof original.useAtomCommand,
  };
});

const makeNode = (
  threadId: ThreadId,
  parentThreadId: ThreadId | null,
  depth: number,
  over: Partial<TreeNode> = {},
): TreeNode => ({
  threadId,
  taskId: depth === 0 ? null : `task-${threadId}`,
  parentThreadId,
  depth,
  kind: depth === 0 ? "root" : "subagent",
  title: threadId,
  link: `/e/${threadId}`,
  status: "working",
  providerInstanceId: "codex",
  model: "gpt-5",
  effort: null,
  tokens: { total: 1400, unknown: false },
  role:
    depth === 0
      ? null
      : { slug: "implementer", label: "Implementer", glyph: "hammer", tint: "blue" },
  failedOver: false,
  todo: null,
  flags: [],
  activeBackground: 0,
  pendingQuestion: false,
  startedAt: `2026-12-07T10:00:0${depth}.000Z`,
  endedAt: null,
  ...over,
});

const makeTodo = (id: string, threadId: ThreadId, over: Partial<TodoItem> = {}): TodoItem => ({
  threadId,
  id,
  title: `Todo ${id}`,
  status: "pending",
  front: null,
  doneCondition: null,
  ref: null,
  ownerThreadId: null,
  originThreadId: threadId,
  checklist: [],
  journal: [],
  sortKey: 1,
  revision: 1,
  createdAt: "2026-12-07T10:00:00.000Z",
  updatedAt: "2026-12-07T10:05:00.000Z",
  closedAt: null,
  closedBy: null,
  handedUpFrom: null,
  ...over,
});

const TREE: ReadonlyArray<TreeNode> = [
  makeNode(ROOT, null, 0, {
    title: "Release Coordinator",
    status: "working",
    todo: { id: "ship-release", title: "Coordinate release cut", status: "in_progress" },
  }),
  makeNode(LEAD_A, ROOT, 1, {
    title: "Frontend Lead",
    status: "working",
    todo: { id: "ui-pass", title: "Wire Agent Tree Todo view", status: "in_progress" },
  }),
  makeNode(LEAD_B, ROOT, 1, {
    title: "Backend Lead",
    status: "waiting",
    role: { slug: "reviewer", label: "Reviewer", glyph: "scan-eye", tint: "amber" },
  }),
  makeNode(WORKER_DONE, LEAD_A, 2, {
    title: "Schema Worker",
    status: "working",
  }),
];

const TODOS: ReadonlyArray<TodoItem> = [
  makeTodo("ship-release", ROOT, {
    title: "Coordinate release cut",
    status: "in_progress",
    doneCondition: "All checks green and tag pushed",
    ref: "PR #42",
    ownerThreadId: LEAD_A,
    checklist: [
      { id: "c1", text: "Freeze main branch", done: true },
      { id: "c2", text: "Verify smoke suite", done: false },
    ],
  }),
  makeTodo("ui-pass", LEAD_A, {
    title: "Wire Agent Tree Todo view",
    status: "in_progress",
    checklist: [
      { id: "a1", text: "Add node pill", done: true },
      { id: "a2", text: "Add fullscreen aside", done: false },
    ],
  }),
  makeTodo("ui-closed", LEAD_A, {
    title: "Audit card height",
    status: "done",
    closedAt: "2026-12-07T10:10:00.000Z",
    closedBy: "agent",
  }),
  makeTodo("db-approval", LEAD_B, {
    title: "Approve migration window",
    status: "pending",
    front: {
      state: "needs_owner",
      why: "Requires production maintenance slot",
      unparkCondition: "Owner confirms deploy window",
    },
  }),
  makeTodo("schema-done", WORKER_DONE, {
    title: "Validate wire schema",
    status: "done",
    closedAt: "2026-12-07T10:08:00.000Z",
    closedBy: "agent",
  }),
];

async function renderTree(overrides?: {
  readonly tree?: ReadonlyArray<TreeNode>;
  readonly onOpenAgent?: (threadId: string) => void;
  readonly onOpenCoordinator?: () => void;
  readonly onOpenTodosTab?: () => void;
}) {
  const onOpenAgent = overrides?.onOpenAgent ?? vi.fn();
  const onOpenCoordinator = overrides?.onOpenCoordinator ?? vi.fn();
  const onOpenTodosTab = overrides?.onOpenTodosTab ?? vi.fn();

  const screen = await render(
    <SharedTooltipProvider>
      <div className="flex h-[700px] w-[1100px] flex-col">
        <AgentTreeTab
          root={scopeThreadRef(ENVIRONMENT, ROOT)}
          tree={overrides?.tree ?? TREE}
          todos={TODOS}
          openPaneCount={0}
          onOpenAgent={onOpenAgent}
          onOpenCoordinator={onOpenCoordinator}
          onAddSplit={vi.fn()}
          onOpenPanes={vi.fn()}
          onOpenScripts={vi.fn()}
          onOpenTodosTab={onOpenTodosTab}
          onFocusAsker={vi.fn()}
          onRefreshOps={vi.fn()}
        />
      </div>
    </SharedTooltipProvider>,
  );

  return { screen, onOpenAgent, onOpenCoordinator, onOpenTodosTab };
}

describe("AgentTreeTab awaiting-question styling", () => {
  it("paints awaiting-question nodes bright purple and keeps flag-only nodes amber", async () => {
    const asker = "asker-open-question" as ThreadId;
    const flagged = "flagged-only" as ThreadId;
    const { screen } = await renderTree({
      tree: [
        makeNode(ROOT, null, 0, { title: "Coordinator" }),
        makeNode(LEAD_A, ROOT, 1, {
          title: "Input Lead",
          status: "input",
          pendingQuestion: true,
          pendingRequestKind: "user_input",
        }),
        makeNode(asker, LEAD_A, 2, {
          title: "Open Asker",
          status: "waiting",
          openQuestion: {
            questionId: "q1",
            toThreadId: LEAD_A,
            blocking: true,
            createdAt: "2026-12-07T10:05:00.000Z",
          },
        }),
        makeNode(flagged, ROOT, 1, {
          title: "Flagged Only",
          status: "working",
          flags: [{ kind: "silent_exit" }],
        }),
      ],
    });
    await using _ = screen;

    const card = (threadId: ThreadId) =>
      screen.container.querySelector<HTMLElement>(`[data-umcode-tree-node="${threadId}"]`)!;
    const badge = (threadId: ThreadId) =>
      card(threadId).querySelector<HTMLElement>("[data-umcode-tree-status]")!;
    const accentBar = (threadId: ThreadId) =>
      card(threadId).querySelector<HTMLElement>(":scope > div")!;

    for (const threadId of [LEAD_A, asker]) {
      expect(card(threadId).className).toContain("border-purple-500/70");
      expect(card(threadId).className).not.toContain("border-warning");
      expect(badge(threadId).getAttribute("style")).toContain("--color-purple-500");
      expect(accentBar(threadId).getAttribute("style")).toContain("--color-purple-500");
    }
    expect(card(flagged).className).toContain("border-warning/60");
    expect(card(flagged).className).not.toContain("border-purple-500");
    expect(accentBar(flagged).getAttribute("style")).not.toContain("--color-purple-500");
  });
});

describe("AgentTreeTab Todo View", () => {
  it("toggles the tree-wide Todo panel grouped by agent with checklists, front badges, and closed filter", async () => {
    const { screen, onOpenAgent } = await renderTree();
    await using _ = screen;

    const toggle = screen.container.querySelector<HTMLButtonElement>(
      "[data-umcode-tree-todos-toggle]",
    );
    expect(toggle).not.toBeNull();
    expect(toggle?.getAttribute("aria-pressed")).toBe("false");
    expect(toggle?.textContent).toContain("Todos");
    expect(toggle?.textContent).toContain("3");

    await userEvent.click(toggle!);

    expect(toggle?.getAttribute("aria-pressed")).toBe("true");
    const panel = screen.container.querySelector("[data-umcode-tree-todos-panel]");
    expect(panel).not.toBeNull();
    expect(panel?.getAttribute("data-umcode-tree-todos-scope")).toBe("all");

    const groups = Array.from(
      panel!.querySelectorAll<HTMLElement>("[data-umcode-tree-todos-group]"),
    ).map((el) => el.getAttribute("data-umcode-tree-todos-group"));
    expect(groups).toEqual([ROOT, LEAD_B, LEAD_A]);

    expect(panel?.textContent).toContain("Coordinate release cut");
    expect(panel?.textContent).toContain("All checks green and tag pushed");
    expect(panel?.textContent).toContain("PR #42");
    expect(panel?.textContent).toContain("1/2");
    expect(panel?.textContent).toContain("Freeze main branch");
    expect(panel?.textContent).toContain("Verify smoke suite");
    expect(panel?.textContent).toContain("Owner: Frontend Lead");

    expect(panel?.textContent).toContain("Approve migration window");
    expect(panel?.textContent).toContain("Needs owner");
    expect(panel?.textContent).toContain("Requires production maintenance slot");
    expect(panel?.textContent).toContain("Unpark when: Owner confirms deploy window");

    expect(panel?.textContent).not.toContain("Audit card height");
    expect(panel?.textContent).not.toContain("Validate wire schema");

    const showClosed = panel!.querySelector<HTMLButtonElement>(
      "[data-umcode-tree-todos-show-closed]",
    );
    expect(showClosed).not.toBeNull();
    await userEvent.click(showClosed!);

    expect(panel?.textContent).toContain("Audit card height");
    expect(panel?.textContent).toContain("Validate wire schema");

    await userEvent.click(page.getByRole("button", { name: "Open chat for Frontend Lead" }));
    expect(onOpenAgent).toHaveBeenCalledWith(LEAD_A);

    await userEvent.click(toggle!);
    expect(screen.container.querySelector("[data-umcode-tree-todos-panel]")).toBeNull();
    expect(toggle?.getAttribute("aria-pressed")).toBe("false");
  });

  it("places a todo icon button to the left of each node's stop button and pops up that agent's current tasks", async () => {
    const { screen, onOpenAgent, onOpenCoordinator } = await renderTree();
    await using _ = screen;

    const leadCard = screen.container.querySelector<HTMLElement>(
      `[data-umcode-tree-node="${LEAD_A}"]`,
    );
    expect(leadCard).not.toBeNull();
    const leadTodoBtn = leadCard!.querySelector<HTMLButtonElement>(
      `[data-umcode-tree-todos-chip="${LEAD_A}"]`,
    );
    const leadStopBtn = leadCard!.querySelector<HTMLButtonElement>(
      'button[aria-label="Stop Frontend Lead"]',
    );
    expect(leadTodoBtn).not.toBeNull();
    expect(leadStopBtn).not.toBeNull();
    expect(leadTodoBtn!.compareDocumentPosition(leadStopBtn!)).toBe(
      Node.DOCUMENT_POSITION_FOLLOWING,
    );

    const rootTodoBtn = screen.container.querySelector<HTMLButtonElement>(
      `[data-umcode-tree-todos-chip="${ROOT}"]`,
    );
    expect(rootTodoBtn).not.toBeNull();

    await userEvent.click(leadTodoBtn!);

    expect(onOpenAgent).not.toHaveBeenCalled();
    expect(onOpenCoordinator).not.toHaveBeenCalled();

    const popover = document.querySelector<HTMLElement>(
      `[data-umcode-tree-todos-popover="${LEAD_A}"]`,
    );
    expect(popover).not.toBeNull();
    expect(popover?.textContent).toContain("Frontend Lead");
    expect(popover?.textContent).toContain("Current tasks (1)");
    expect(popover?.textContent).toContain("Wire Agent Tree Todo view");
    expect(popover?.textContent).toContain("Add node pill");
    expect(popover?.textContent).toContain("Completed (1)");
    expect(popover?.textContent).toContain("Audit card height");
    expect(popover?.textContent).not.toContain("Approve migration window");

    const openSidePanelBtn = popover!.querySelector<HTMLButtonElement>(
      'button[aria-label="Open Frontend Lead todos in side panel"]',
    );
    expect(openSidePanelBtn).not.toBeNull();
    await userEvent.click(openSidePanelBtn!);

    const panel = screen.container.querySelector("[data-umcode-tree-todos-panel]");
    expect(panel).not.toBeNull();
    expect(panel?.getAttribute("data-umcode-tree-todos-scope")).toBe(LEAD_A);
    expect(panel?.textContent).toContain("Frontend Lead");
    expect(panel?.textContent).toContain("Wire Agent Tree Todo view");
    expect(panel?.textContent).toContain("Audit card height");

    await userEvent.click(page.getByRole("button", { name: "Open agent" }));
    expect(onOpenAgent).toHaveBeenCalledWith(LEAD_A);

    const allAgents = panel!.querySelector<HTMLButtonElement>(
      "[data-umcode-tree-todos-all-agents]",
    );
    expect(allAgents).not.toBeNull();
    await userEvent.click(allAgents!);

    const updatedPanel = screen.container.querySelector("[data-umcode-tree-todos-panel]");
    expect(updatedPanel?.getAttribute("data-umcode-tree-todos-scope")).toBe("all");
    expect(updatedPanel?.textContent).toContain("Approve migration window");
  });

  it("renders the Todo panel inside fullscreenAside and closes cleanly", async () => {
    const { screen } = await renderTree();
    await using _ = screen;

    const toggle = screen.container.querySelector<HTMLButtonElement>(
      "[data-umcode-tree-todos-toggle]",
    );
    await userEvent.click(toggle!);

    await userEvent.click(page.getByRole("button", { name: "Fullscreen" }));

    const fullscreenAside = document.querySelector("[data-node-graph-fullscreen-aside]");
    expect(fullscreenAside).not.toBeNull();
    expect(fullscreenAside?.textContent).toContain("All agent todos");
    expect(fullscreenAside?.textContent).toContain("Coordinate release cut");
    expect(fullscreenAside?.textContent).toContain("Approve migration window");

    const closeTodos = fullscreenAside!.querySelector<HTMLButtonElement>(
      'button[aria-label="Close todos panel"]',
    );
    expect(closeTodos).not.toBeNull();
    await userEvent.click(closeTodos!);

    expect(document.querySelector("[data-node-graph-fullscreen-aside]")).toBeNull();
    expect(document.querySelector("[data-node-graph-fullscreen-header]")).not.toBeNull();

    await userEvent.click(page.getByRole("button", { name: "Close fullscreen" }));
    expect(document.querySelector("[data-node-graph-fullscreen-header]")).toBeNull();
  });

  it("closes an open node todo popover on first Escape and fullscreen on second Escape without leaking", async () => {
    const { screen, onOpenAgent, onOpenCoordinator } = await renderTree();
    await using _ = screen;

    const parentEscape = vi.fn();
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") parentEscape();
    };
    window.addEventListener("keydown", onKeyDown);

    try {
      await userEvent.click(page.getByRole("button", { name: "Fullscreen" }));
      expect(document.querySelector("[data-node-graph-fullscreen-header]")).not.toBeNull();

      const todoBtn = document.querySelector<HTMLButtonElement>(
        `[data-umcode-tree-todos-chip="${LEAD_A}"]`,
      );
      expect(todoBtn).not.toBeNull();
      await userEvent.click(todoBtn!);

      const popover = document.querySelector<HTMLElement>(
        `[data-umcode-tree-todos-popover="${LEAD_A}"]`,
      );
      expect(popover).not.toBeNull();
      expect(popover?.getAttribute("aria-label")).toBe("Todos for Frontend Lead");

      const heading = popover!.querySelector<HTMLElement>("h4");
      expect(heading).not.toBeNull();
      await userEvent.click(heading!);
      expect(onOpenAgent).not.toHaveBeenCalled();
      expect(onOpenCoordinator).not.toHaveBeenCalled();

      await userEvent.keyboard("{Escape}");
      await expect
        .poll(() => document.querySelector(`[data-umcode-tree-todos-popover="${LEAD_A}"]`))
        .toBeNull();
      expect(document.querySelector("[data-node-graph-fullscreen-header]")).not.toBeNull();
      expect(parentEscape).not.toHaveBeenCalled();

      await userEvent.keyboard("{Escape}");
      await expect
        .poll(() => document.querySelector("[data-node-graph-fullscreen-header]"))
        .toBeNull();
      expect(parentEscape).not.toHaveBeenCalled();
    } finally {
      window.removeEventListener("keydown", onKeyDown);
    }
  });
});

describe("AgentTreeTab render isolation", () => {
  const NODE_COUNT = 200;
  const ids = Array.from({ length: NODE_COUNT - 1 }, (_, index) => `worker-${index}` as ThreadId);
  const bigTree: ReadonlyArray<TreeNode> = [
    makeNode(ROOT, null, 0, { title: "Coordinator" }),
    ...ids.map((id) => makeNode(id, ROOT, 1)),
  ];
  const props = {
    root: scopeThreadRef(ENVIRONMENT, ROOT),
    todos: TODOS,
    openPaneCount: 0,
    onOpenAgent: vi.fn(),
    onOpenCoordinator: vi.fn(),
    onAddSplit: vi.fn(),
    onOpenPanes: vi.fn(),
    onOpenScripts: vi.fn(),
    onOpenTodosTab: vi.fn(),
    onFocusAsker: vi.fn(),
    onRefreshOps: vi.fn(),
  };
  const view = (tree: ReadonlyArray<TreeNode>) => (
    <SharedTooltipProvider>
      <div className="flex h-[700px] w-[1100px] flex-col">
        <AgentTreeTab {...props} tree={tree} />
      </div>
    </SharedTooltipProvider>
  );

  it("renders one card and one tab body when one of 200 nodes changes", async () => {
    renders.tab = 0;
    renders.cards.length = 0;
    const screen = await render(view(bigTree));
    await using _ = screen;
    expect(new Set(renders.cards).size).toBe(NODE_COUNT);
    expect(renders.tab).toBe(1);

    const changed = ids[120] as ThreadId;
    const nextTree = bigTree.map((node) =>
      node.threadId === changed ? { ...node, tokens: { total: 9_000, unknown: false } } : node,
    );
    renders.tab = 0;
    renders.cards.length = 0;
    await screen.rerender(view(nextTree));

    expect([...new Set(renders.cards)]).toEqual([changed]);
    expect(renders.tab).toBe(1);
  });

  it("renders no card when the tree is a new array of the same nodes", async () => {
    const screen = await render(view(bigTree));
    await using _ = screen;
    renders.tab = 0;
    renders.cards.length = 0;
    await screen.rerender(view([...bigTree]));

    expect(renders.cards).toEqual([]);
    expect(renders.tab).toBe(1);
  });
});
