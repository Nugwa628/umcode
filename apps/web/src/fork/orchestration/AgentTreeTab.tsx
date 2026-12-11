/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomValue } from "@effect/atom-react";
import { toServerClock } from "@t3tools/client-runtime/clock";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import {
  AuthOrchestrationOperateScope,
  type EnvironmentId,
  type ScopedThreadRef,
} from "@t3tools/contracts";
import {
  ChevronDownIcon,
  ChevronRightIcon,
  LayoutGridIcon,
  ListTodoIcon,
  NetworkIcon,
  PinIcon,
  PlayIcon,
  SearchIcon,
  SquareIcon,
  XIcon,
} from "lucide-react";
import { memo, useState } from "react";

import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { Input } from "~/components/ui/input";
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import { toastManager } from "~/components/ui/toast";
import { useDeadlinePassed } from "~/hooks/useDeadline";
import { useNowMinute } from "~/hooks/useNowMinute";
import { useAtomCommand } from "~/state/use-atom-command";
import { threadEnvironment } from "~/state/threads";
import { cn, randomUUID } from "~/lib/utils";
import { useEnvironmentScope } from "~/state/session";
import { AGENT_NODE_WIDTH, layoutAgentTree } from "./agentTreeLayout";
import {
  AgentNodeTodosPopover,
  AgentTreeTodosPanel,
  summarizeTodosByThread,
  type ThreadTodoSummary,
} from "./AgentTreeTodosPanel";
import { cancelAgentNow, opsTodosAtom, opsTreeAtom, resumeMemberNow } from "./clientAtoms";
import {
  formatRelativeTime,
  isActiveTreeNode,
  isStoppedTreeNode,
  isWorkingTreeNode,
  needsAttentionTreeNode,
} from "./deckState";
import { flagLabelAt } from "./holds";
import { NodeGraphCanvas } from "./NodeGraphCanvas";
import { NodeProgress } from "./NodeProgress";
import { QuestionsFromChildrenChip, WaitingOnParentMark } from "./QuestionMarks";
import { QUESTION_ACCENT, QUESTION_BORDER_CLASS, QUESTION_LABEL_STYLE } from "./questionTone";
import { isAwaitingQuestion, oldestAskerOf } from "./questionsLogic";
import { ROLE_TINT_COLOR, RoleGlyph } from "./roles/RoleGlyph";
import {
  type AgentTreeFilter,
  buildForest,
  formatTokens,
  nextRecentlyEndedExpiryMs,
  viewAgentTree,
} from "./tree";
import type { TodoItem, TreeNode } from "./wire";

const FILTERS: ReadonlyArray<{ readonly id: AgentTreeFilter; readonly label: string }> = [
  { id: "active", label: "Active" },
  { id: "failed", label: "Failed" },
  { id: "all", label: "All" },
];

const STATUS_TEXT: Record<TreeNode["status"], string> = {
  starting: "Starting",
  working: "Working",
  waiting: "Waiting",
  input: "Needs input",
  idle: "Idle",
  completed: "Done",
  failed: "Failed",
  cancelled: "Stopped",
  interrupted: "Stopped",
};

const STATUS_VARIANT: Record<
  TreeNode["status"],
  "info" | "warning" | "success" | "error" | "secondary" | "outline"
> = {
  starting: "info",
  working: "info",
  waiting: "warning",
  input: "warning",
  idle: "secondary",
  completed: "success",
  failed: "error",
  cancelled: "warning",
  interrupted: "warning",
};

const EMPTY_NOTE_WIDTH = 264;
const EMPTY_NOTE_GAP = 32;

const NO_TREE: ReadonlyArray<TreeNode> = [];
const NO_TODOS: ReadonlyArray<TodoItem> = [];

const readClientNow = () => Date.now();
// The compiler caches this per tree, so the reading refreshes with each snapshot rather than once per mount.
const readClientNowFor = (_tree: ReadonlyArray<TreeNode>) => Date.now();

const todoIndexes = new WeakMap<ReadonlyArray<TodoItem>, ReturnType<typeof buildTodoIndex>>();

// Cached per todos array: the tree refetches far more often than todos change, and cards compare the per-thread slices by identity.
function indexTodos(todos: ReadonlyArray<TodoItem>) {
  const cached = todoIndexes.get(todos);
  if (cached !== undefined) return cached;
  const built = buildTodoIndex(todos);
  todoIndexes.set(todos, built);
  return built;
}

function buildTodoIndex(todos: ReadonlyArray<TodoItem>) {
  const byThread = new Map<string, Array<TodoItem>>();
  for (const todo of todos) {
    const bucket = byThread.get(todo.threadId);
    if (bucket === undefined) byThread.set(todo.threadId, [todo]);
    else bucket.push(todo);
  }
  const summaryByThread = summarizeTodosByThread(todos);
  let totalOpen = 0;
  let anyNeedsOwner = false;
  for (const summary of summaryByThread.values()) {
    totalOpen += summary.openCount;
    if (summary.hasNeedsOwner) anyNeedsOwner = true;
  }
  return { byThread, summaryByThread, totalOpen, anyNeedsOwner };
}

const titlesOf = (tree: ReadonlyArray<TreeNode>) =>
  new Map(tree.map((node) => [node.threadId as string, node.title]));

const sameTitles = (a: ReadonlyMap<string, string>, b: ReadonlyMap<string, string>) => {
  if (a.size !== b.size) return false;
  for (const [id, title] of a) if (b.get(id) !== title) return false;
  return true;
};

/** Keeps the lookup's identity until a title is added, removed or renamed, so cards that read it stay put. */
function useStableTitles(tree: ReadonlyArray<TreeNode>): ReadonlyMap<string, string> {
  const [titles, setTitles] = useState(() => titlesOf(tree));
  const next = titlesOf(tree);
  if (!sameTitles(titles, next)) setTitles(next);
  return titles;
}

export function AgentTreeTab({
  root,
  openPaneCount,
  onOpenAgent,
  onOpenCoordinator,
  onAddSplit,
  onOpenPanes,
  onOpenScripts,
  onOpenTodosTab,
  onFocusAsker,
}: {
  readonly root: ScopedThreadRef;
  readonly openPaneCount: number;
  readonly onOpenAgent: (threadId: string) => void;
  readonly onOpenCoordinator: () => void;
  readonly onAddSplit: (threadId: string) => void;
  readonly onOpenPanes: () => void;
  readonly onOpenScripts: () => void;
  readonly onOpenTodosTab?: () => void;
  readonly onFocusAsker: (threadId: string) => void;
}) {
  const viewerKey = threadKey(root);
  const tree = useAtomValue(opsTreeAtom(viewerKey)) ?? NO_TREE;
  const todos = useAtomValue(opsTodosAtom(viewerKey)) ?? NO_TODOS;
  const interruptTurn = useAtomCommand(threadEnvironment.interruptTurn);
  const canOperate = useEnvironmentScope(root.environmentId, AuthOrchestrationOperateScope);
  const [filter, setFilter] = useState<AgentTreeFilter>("active");
  const [query, setQuery] = useState("");
  const [collapsed, setCollapsed] = useState<ReadonlySet<string>>(() => new Set());
  const [expanded, setExpanded] = useState<ReadonlySet<string>>(() => new Set());
  const [stopping, setStopping] = useState<ReadonlySet<string>>(() => new Set());
  const [resuming, setResuming] = useState<ReadonlySet<string>>(() => new Set());
  const [todosPanel, setTodosPanel] = useState<
    { readonly open: false } | { readonly open: true; readonly threadId: string | null }
  >({ open: false });
  const [showClosedTodos, setShowClosedTodos] = useState(false);
  const [prevRootId, setPrevRootId] = useState(root.threadId);
  if (prevRootId !== root.threadId) {
    setPrevRootId(root.threadId);
    if (todosPanel.open) setTodosPanel({ open: false });
    if (showClosedTodos) setShowClosedTodos(false);
  }

  const toggle = (set: ReadonlySet<string>, key: string) => {
    const next = new Set(set);
    if (!next.delete(key)) next.add(key);
    return next;
  };

  const searching = query.trim().length > 0;
  const [readAtMs, setReadAtMs] = useState(readClientNow);
  const titles = useStableTitles(tree);
  const offsetMs = toServerClock(root.environmentId, 0);
  const serverNowMs = Math.max(readAtMs, readClientNowFor(tree)) + offsetMs;
  const nextServerExpiry =
    filter === "active" && !searching ? nextRecentlyEndedExpiryMs(tree, serverNowMs) : null;
  const nextDeadline = nextServerExpiry === null ? null : nextServerExpiry - offsetMs;
  // A passed deadline re-reads the clock, which moves the next deadline on; tree changes re-read it through readClientNowFor.
  if (useDeadlinePassed(nextDeadline)) setReadAtMs(readClientNow);
  const view = viewAgentTree(buildForest(tree), root.threadId, {
    filter,
    query,
    expanded,
    nowMs: serverNowMs,
  });
  const layout = layoutAgentTree(view.root, searching ? new Set() : collapsed);
  const liveRoot = view.root;
  const lonelyRoot = liveRoot !== null && liveRoot.children.length === 0;
  const showNote = lonelyRoot;
  const placedByKey = new Map(layout.nodes.map((placed) => [placed.key, placed]));
  const rootPlaced = placedByKey.get(root.threadId);
  const noteGap = showNote ? EMPTY_NOTE_WIDTH + EMPTY_NOTE_GAP : 0;
  const contentWidth = layout.width + noteGap;
  const titleOf = (threadId: string) => titles.get(threadId) ?? "Agent";
  const {
    byThread: todosByThread,
    summaryByThread: todoSummaryByThread,
    totalOpen: totalOpenTodos,
    anyNeedsOwner: anyNeedsOwnerTodo,
  } = indexTodos(todos);
  const openNodeOrCoordinator = (threadId: string) =>
    threadId === root.threadId ? onOpenCoordinator() : onOpenAgent(threadId);
  const todosDrawer = todosPanel.open ? (
    <AgentTreeTodosPanel
      rootThreadId={root.threadId}
      tree={tree}
      todos={todos}
      selectedThreadId={todosPanel.threadId}
      showClosed={showClosedTodos}
      titleOf={titleOf}
      onSelectThread={(threadId) => setTodosPanel({ open: true, threadId })}
      onToggleShowClosed={() => setShowClosedTodos((current) => !current)}
      onOpenAgent={openNodeOrCoordinator}
      onOpenTodosTab={onOpenTodosTab}
      onClose={() => setTodosPanel({ open: false })}
    />
  ) : null;

  const withBusy = async (
    setBusy: (update: (current: ReadonlySet<string>) => ReadonlySet<string>) => void,
    key: string,
    run: () => Promise<void>,
  ) => {
    setBusy((current) => new Set(current).add(key));
    await run().finally(() =>
      setBusy((current) => {
        const next = new Set(current);
        next.delete(key);
        return next;
      }),
    );
  };

  const stop = (node: TreeNode) =>
    withBusy(setStopping, node.threadId, async () => {
      if (node.threadId === root.threadId) {
        const result = await interruptTurn({
          environmentId: root.environmentId,
          input: { threadId: root.threadId, keepDelegatedTasks: true },
        });
        if (result._tag === "Failure") {
          toastManager.add({ type: "error", title: `Could not stop ${node.title}` });
        }
        return;
      }
      const taskId = node.taskId;
      if (taskId === null) return;
      const result = await cancelAgentNow({ threadId: root.threadId, taskId });
      if (result._tag === "Done") return;
      toastManager.add({
        type: "error",
        title: `Could not stop ${node.title}`,
        description: result._tag === "Failed" ? result.message : "It already finished.",
      });
    });

  const resume = (node: TreeNode) =>
    withBusy(setResuming, node.threadId, async () => {
      const result = await resumeMemberNow({
        rootThreadId: root.threadId,
        threadId: node.threadId,
        clientRequestId: randomUUID(),
      });
      if (result._tag === "Done") return;
      toastManager.add({
        type: "error",
        title: `Could not resume ${node.title}`,
        description:
          result._tag === "Stale" &&
          result.reason === "already_running" &&
          node.activeBackground > 0
            ? `${node.title} is still finishing background work. Try again when it ends, or stop it from its chat.`
            : (result.message ?? "It can't be resumed right now."),
      });
    });

  const stopNode = (node: TreeNode) => void stop(node);
  const resumeNode = (node: TreeNode) => void resume(node);
  const toggleCollapse = (key: string) => setCollapsed((current) => toggle(current, key));
  const toggleHistory = (key: string) => setExpanded((current) => toggle(current, key));
  const openTodosFor = (threadId: string) => setTodosPanel({ open: true, threadId });

  const pillCount = (id: AgentTreeFilter) =>
    id === "active"
      ? view.totals.active + view.totals.stopped
      : id === "failed"
        ? view.totals.failed
        : view.totals.all;

  return (
    <div data-umcode-agent-tree className="flex min-h-0 flex-1 flex-col overflow-hidden">
      <div className="flex shrink-0 flex-wrap items-center gap-1.5 border-b border-border/60 px-2.5 py-1.5">
        <div
          role="group"
          aria-label="Filter agents"
          className="flex items-center gap-0.5 rounded-md border border-border/70 p-0.5"
        >
          {FILTERS.map((option) => {
            const count = pillCount(option.id);
            return (
              <button
                key={option.id}
                type="button"
                aria-pressed={filter === option.id}
                className={cn(
                  "rounded px-2 py-0.5 text-2xs font-medium transition-colors",
                  filter === option.id
                    ? "bg-secondary text-foreground"
                    : "text-muted-foreground hover:text-foreground",
                )}
                onClick={() => setFilter(option.id)}
              >
                {option.id === "all"
                  ? `All (${count})`
                  : count > 0
                    ? `${option.label} ${count}`
                    : option.label}
              </button>
            );
          })}
        </div>

        <div className="flex min-w-32 flex-1 items-center gap-1.5 rounded-md border border-border/70 bg-secondary/20 px-2">
          <SearchIcon aria-hidden className="size-3.5 shrink-0 text-muted-foreground" />
          <Input
            size="sm"
            unstyled
            aria-label="Search agents"
            placeholder={`Search all ${view.totals.all} agents…`}
            value={query}
            onChange={(event) => setQuery(event.target.value)}
          />
          {searching ? (
            <button
              type="button"
              aria-label="Clear search"
              className="inline-flex size-4 shrink-0 items-center justify-center rounded text-muted-foreground hover:text-foreground"
              onClick={() => setQuery("")}
            >
              <XIcon className="size-3" />
            </button>
          ) : null}
        </div>

        <Button
          size="xs"
          variant={todosPanel.open ? "secondary" : "outline"}
          aria-pressed={todosPanel.open}
          data-umcode-tree-todos-toggle=""
          onClick={() =>
            setTodosPanel((current) =>
              current.open ? { open: false } : { open: true, threadId: null },
            )
          }
        >
          <ListTodoIcon className="size-3.5" />
          <span>Todos</span>
          {totalOpenTodos > 0 ? (
            <span
              data-umcode-tree-todos-count=""
              className={cn(
                "rounded-full px-1.5 py-0.5 font-mono text-3xs leading-none tabular-nums",
                anyNeedsOwnerTodo
                  ? "bg-warning/20 text-warning-foreground"
                  : todosPanel.open
                    ? "bg-background/70 text-foreground"
                    : "bg-secondary text-muted-foreground",
              )}
            >
              {totalOpenTodos}
            </span>
          ) : null}
        </Button>

        {openPaneCount > 0 ? (
          <Button size="xs" variant="outline" onClick={onOpenPanes}>
            <LayoutGridIcon className="size-3.5" />
            Open panes ({openPaneCount})
          </Button>
        ) : null}
      </div>

      {view.root === null ? (
        <div className="min-h-0 flex-1 bg-muted/20">
          <p role="status" className="p-6 text-center text-xs text-muted-foreground">
            Loading the agent tree…
          </p>
        </div>
      ) : (
        <div className="flex min-h-0 flex-1 overflow-hidden">
          <NodeGraphCanvas
            label="Agent tree canvas"
            resetKey={root.threadId}
            content={{ width: contentWidth, height: layout.height }}
            fullscreenAside={
              todosDrawer === null ? undefined : (
                <div className="h-full w-80 max-w-[40vw]">{todosDrawer}</div>
              )
            }
          >
            <svg
              aria-hidden
              width={layout.width}
              height={layout.height}
              viewBox={`0 0 ${layout.width} ${layout.height}`}
              className="pointer-events-none absolute top-0 left-0 max-w-none overflow-visible"
            >
              {layout.edges.map((edge) => {
                const child = placedByKey.get(edge.to)?.view;
                const live = child?.kind === "thread" && isActiveTreeNode(child.node);
                const done = child?.kind === "thread" && child.node.status === "completed";
                return (
                  <path
                    key={edge.id}
                    d={edge.path}
                    fill="none"
                    strokeWidth={live ? 2 : 1.5}
                    strokeLinecap="round"
                    stroke={
                      live ? "var(--umcode-orch-accent)" : done ? "var(--success)" : "var(--border)"
                    }
                    data-umcode-tree-edge={edge.id}
                  />
                );
              })}
            </svg>

            {layout.nodes.map((placed) => {
              const item = placed.view;
              if (item.kind === "script") {
                const workers = item.children.filter((child) => child.kind === "thread");
                return (
                  <ScriptNodeCard
                    key={placed.key}
                    viewKey={item.key}
                    scriptRunId={item.scriptRunId}
                    x={placed.x}
                    y={placed.y}
                    height={placed.height}
                    collapsed={placed.collapsed}
                    childCount={item.children.length}
                    workerCount={workers.length}
                    liveCount={
                      workers.filter(
                        (child) => child.kind === "thread" && isActiveTreeNode(child.node),
                      ).length
                    }
                    hidden={item.hidden}
                    historyOpen={expanded.has(item.key)}
                    filter={filter}
                    searching={searching}
                    onToggleCollapse={toggleCollapse}
                    onToggleHistory={toggleHistory}
                    onOpenScripts={onOpenScripts}
                  />
                );
              }
              const { node } = item;
              return (
                <AgentNodeCard
                  key={placed.key}
                  node={node}
                  environmentId={root.environmentId}
                  x={placed.x}
                  y={placed.y}
                  height={placed.height}
                  collapsed={placed.collapsed}
                  childCount={item.children.length}
                  hidden={item.hidden}
                  historyOpen={expanded.has(item.key)}
                  isRoot={node.threadId === root.threadId}
                  asker={
                    (node.questionsToAnswer ?? 0) > 0
                      ? oldestAskerOf(tree, node.threadId)
                      : undefined
                  }
                  todos={todosByThread.get(node.threadId) ?? NO_TODOS}
                  todoSummary={todoSummaryByThread.get(node.threadId)}
                  titleOf={titleOf}
                  filter={filter}
                  searching={searching}
                  canOperate={canOperate}
                  stopBusy={stopping.has(node.threadId)}
                  resumeBusy={resuming.has(node.threadId)}
                  onOpen={openNodeOrCoordinator}
                  onOpenTodos={openTodosFor}
                  onToggleCollapse={toggleCollapse}
                  onToggleHistory={toggleHistory}
                  onStop={stopNode}
                  onResume={resumeNode}
                  onAddSplit={onAddSplit}
                  onFocusAsker={onFocusAsker}
                />
              );
            })}

            {showNote && liveRoot !== null ? (
              <EmptyNote
                left={(rootPlaced?.x ?? 0) + AGENT_NODE_WIDTH + EMPTY_NOTE_GAP}
                top={(rootPlaced?.y ?? 0) + (rootPlaced?.height ?? 0) / 2}
                total={view.totals.all}
                searching={searching}
                query={query.trim()}
                filter={filter}
                onShowHistory={() => {
                  setQuery("");
                  setFilter("all");
                }}
                onClearSearch={() => setQuery("")}
              />
            ) : null}
          </NodeGraphCanvas>

          {todosDrawer === null ? null : (
            <aside
              data-umcode-tree-todos-inline=""
              className="flex min-h-0 w-80 max-w-[45%] shrink-0 flex-col border-l border-border/70 bg-background"
            >
              {todosDrawer}
            </aside>
          )}
        </div>
      )}
    </div>
  );
}

function EmptyNote({
  left,
  top,
  total,
  searching,
  query,
  filter,
  onShowHistory,
  onClearSearch,
}: {
  readonly left: number;
  readonly top: number;
  readonly total: number;
  readonly searching: boolean;
  readonly query: string;
  readonly filter: AgentTreeFilter;
  readonly onShowHistory: () => void;
  readonly onClearSearch: () => void;
}) {
  return (
    <div
      role="status"
      data-umcode-tree-empty
      data-node-graph-node=""
      className="absolute flex -translate-y-1/2 flex-col items-start gap-1.5 rounded-lg border border-dashed border-border bg-background/70 px-3 py-2.5 text-xs"
      style={{ left, top, width: EMPTY_NOTE_WIDTH }}
    >
      {total === 0 ? (
        <>
          <p className="font-medium text-foreground">No delegated agents yet</p>
          <p className="text-muted-foreground">
            Ask the Coordinator to delegate work or create a Plan. Agents appear here as they start.
          </p>
        </>
      ) : searching ? (
        <>
          <p className="font-medium text-foreground">No agents match “{query}”</p>
          <Button size="xs" variant="outline" onClick={onClearSearch}>
            Clear search
          </Button>
        </>
      ) : (
        <>
          <p className="font-medium text-foreground">
            {filter === "failed" ? "No failed agents" : `All caught up · ${total} completed`}
          </p>
          <Button size="xs" variant="outline" onClick={onShowHistory}>
            Show history ({total})
          </Button>
        </>
      )}
    </div>
  );
}

function CollapseChevron({
  viewKey,
  label,
  collapsed,
  childCount,
  onToggle,
}: {
  readonly viewKey: string;
  readonly label: string;
  readonly collapsed: boolean;
  readonly childCount: number;
  readonly onToggle: (key: string) => void;
}) {
  if (childCount === 0) return null;
  return (
    <button
      type="button"
      aria-label={`${collapsed ? "Expand" : "Collapse"} ${label}`}
      aria-expanded={!collapsed}
      className="inline-flex h-5 shrink-0 items-center gap-0.5 rounded px-0.5 text-muted-foreground hover:text-foreground"
      onClick={() => onToggle(viewKey)}
    >
      {collapsed ? (
        <ChevronRightIcon className="size-3.5" />
      ) : (
        <ChevronDownIcon className="size-3.5" />
      )}
      {collapsed ? <span className="font-mono text-3xs">{childCount}</span> : null}
    </button>
  );
}

const showsHistoryPill = (
  hidden: number,
  open: boolean,
  filter: AgentTreeFilter,
  searching: boolean,
) => !searching && filter !== "all" && (hidden > 0 || open);

function HistoryPill({
  viewKey,
  hidden,
  open,
  filter,
  searching,
  onToggle,
}: {
  readonly viewKey: string;
  readonly hidden: number;
  readonly open: boolean;
  readonly filter: AgentTreeFilter;
  readonly searching: boolean;
  readonly onToggle: (key: string) => void;
}) {
  if (!showsHistoryPill(hidden, open, filter, searching)) return null;
  const label = open ? "hide done" : `+${hidden} ${filter === "active" ? "done" : "hidden"}`;
  return (
    <button
      type="button"
      data-umcode-tree-history={viewKey}
      aria-label={
        open
          ? "Hide completed agents under this node"
          : `Show ${hidden} ${filter === "active" ? "completed" : "hidden"} agents under this node`
      }
      className="shrink-0 rounded-full bg-secondary px-1.5 py-0.5 text-3xs leading-none text-muted-foreground transition-colors hover:bg-accent hover:text-foreground"
      onClick={() => onToggle(viewKey)}
    >
      {label}
    </button>
  );
}

const ScriptNodeCard = memo(function ScriptNodeCard({
  viewKey,
  scriptRunId,
  x,
  y,
  height,
  collapsed,
  childCount,
  workerCount,
  liveCount,
  hidden,
  historyOpen,
  filter,
  searching,
  onToggleCollapse,
  onToggleHistory,
  onOpenScripts,
}: {
  readonly viewKey: string;
  readonly scriptRunId: string;
  readonly x: number;
  readonly y: number;
  readonly height: number;
  readonly collapsed: boolean;
  readonly childCount: number;
  readonly workerCount: number;
  readonly liveCount: number;
  readonly hidden: number;
  readonly historyOpen: boolean;
  readonly filter: AgentTreeFilter;
  readonly searching: boolean;
  readonly onToggleCollapse: (key: string) => void;
  readonly onToggleHistory: (key: string) => void;
  readonly onOpenScripts: () => void;
}) {
  return (
    <article
      data-umcode-tree-node={viewKey}
      data-umcode-tree-script={scriptRunId}
      data-node-graph-node=""
      className="absolute flex cursor-pointer flex-col justify-center gap-1 rounded-lg border border-dashed border-border bg-card/80 px-2 py-1.5 hover:border-solid hover:bg-card"
      style={{ left: x, top: y, width: AGENT_NODE_WIDTH, height }}
      onClick={(event) => {
        if ((event.target as Element).closest("button") === null) onOpenScripts();
      }}
    >
      <div className="flex items-center gap-1.5">
        <CollapseChevron
          viewKey={viewKey}
          label="script workers"
          collapsed={collapsed}
          childCount={childCount}
          onToggle={onToggleCollapse}
        />
        <PlayIcon aria-hidden className="size-3.5 shrink-0 text-muted-foreground" />
        <button
          type="button"
          className="min-w-0 flex-1 truncate text-left font-mono text-xs"
          onClick={onOpenScripts}
        >
          script {scriptRunId.slice(0, 8)}
        </button>
        <span className="shrink-0 font-mono text-3xs text-muted-foreground tabular-nums">
          {liveCount > 0 ? `${liveCount} live` : `${workerCount} workers`}
        </span>
      </div>
      {showsHistoryPill(hidden, historyOpen, filter, searching) ? (
        <div className="flex items-center">
          <HistoryPill
            viewKey={viewKey}
            hidden={hidden}
            open={historyOpen}
            filter={filter}
            searching={searching}
            onToggle={onToggleHistory}
          />
        </div>
      ) : null}
    </article>
  );
});

// Only this leaf ticks: a flag's quiet age is relative to the clock, while the node itself stays identity-stable.
function NodeFlags({
  flags,
  environmentId,
}: {
  readonly flags: TreeNode["flags"];
  readonly environmentId: EnvironmentId;
}) {
  const nowMinute = useNowMinute();
  const nowMs = toServerClock(environmentId, Date.parse(`${nowMinute}:00Z`));
  const summary = flags.map((flag) => flagLabelAt(flag, nowMs)).join(" · ");
  return (
    <SharedTooltipTrigger
      render={
        <span
          tabIndex={0}
          aria-label={summary}
          className="inline-flex shrink-0 rounded-md outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
        />
      }
      side="bottom"
      label={summary}
    >
      <Badge size="sm" variant="warning" data-umcode-tree-flags>
        {flags.length} {flags.length === 1 ? "flag" : "flags"}
      </Badge>
    </SharedTooltipTrigger>
  );
}

const AgentNodeCard = memo(function AgentNodeCard({
  node,
  environmentId,
  x,
  y,
  height,
  collapsed,
  childCount,
  hidden,
  historyOpen,
  isRoot,
  asker,
  todos,
  todoSummary,
  titleOf,
  filter,
  searching,
  canOperate,
  stopBusy,
  resumeBusy,
  onOpen,
  onOpenTodos,
  onToggleCollapse,
  onToggleHistory,
  onStop,
  onResume,
  onAddSplit,
  onFocusAsker,
}: {
  readonly node: TreeNode;
  readonly environmentId: EnvironmentId;
  readonly x: number;
  readonly y: number;
  readonly height: number;
  readonly collapsed: boolean;
  readonly childCount: number;
  readonly hidden: number;
  readonly historyOpen: boolean;
  readonly isRoot: boolean;
  readonly asker: TreeNode | undefined;
  readonly todos: ReadonlyArray<TodoItem>;
  readonly todoSummary: ThreadTodoSummary | undefined;
  readonly titleOf: (threadId: string) => string;
  readonly filter: AgentTreeFilter;
  readonly searching: boolean;
  readonly canOperate: boolean;
  readonly stopBusy: boolean;
  readonly resumeBusy: boolean;
  readonly onOpen: (threadId: string) => void;
  readonly onOpenTodos: (threadId: string) => void;
  readonly onToggleCollapse: (key: string) => void;
  readonly onToggleHistory: (key: string) => void;
  readonly onStop: (node: TreeNode) => void;
  readonly onResume: (node: TreeNode) => void;
  readonly onAddSplit: (threadId: string) => void;
  readonly onFocusAsker: (threadId: string) => void;
}) {
  const awaitingQuestion = isAwaitingQuestion(node);
  const accent = awaitingQuestion
    ? QUESTION_ACCENT
    : isRoot
      ? "var(--umcode-orch-accent)"
      : node.status === "completed"
        ? "var(--success)"
        : node.role === null
          ? "var(--border)"
          : ROLE_TINT_COLOR[node.role.tint];
  const active = isActiveTreeNode(node);
  const working = isWorkingTreeNode(node);
  const rel = formatRelativeTime(working ? node.startedAt : (node.endedAt ?? node.startedAt));
  const stoppable =
    node.kind !== "script_worker" && (isRoot ? active : working && node.taskId !== null);
  const backgroundLabel = `${node.activeBackground} background ${node.activeBackground === 1 ? "task" : "tasks"} still running`;
  const resumable = node.kind !== "script_worker" && !stoppable && isStoppedTreeNode(node);
  // The chip only reads the nodes that ask this one, so it takes the asker rather than the whole tree.
  const askers = asker === undefined ? NO_TREE : [asker];

  return (
    <article
      data-umcode-tree-node={node.threadId}
      data-umcode-tree-root={isRoot ? "" : undefined}
      data-node-graph-node=""
      data-status={node.status}
      className={cn(
        "absolute flex cursor-pointer flex-col overflow-hidden rounded-lg border bg-card text-card-foreground shadow-xs/5 transition-colors hover:bg-accent/30",
        active ? "border-border" : "border-border/60",
        node.status === "completed" && "border-success/50",
        awaitingQuestion
          ? QUESTION_BORDER_CLASS
          : needsAttentionTreeNode(node) && "border-warning/60",
      )}
      style={{ left: x, top: y, width: AGENT_NODE_WIDTH, height }}
      onClick={(event) => {
        if ((event.target as Element).closest("button") === null) onOpen(node.threadId);
      }}
    >
      <div className="h-0.5 w-full shrink-0" style={{ background: accent }} />
      <div
        data-umcode-tree-node-body
        className="flex min-h-0 flex-1 flex-col justify-between gap-1 px-2 py-1.5"
      >
        <div className="flex items-center gap-1.5">
          <CollapseChevron
            viewKey={node.threadId}
            label={node.title}
            collapsed={collapsed}
            childCount={childCount}
            onToggle={onToggleCollapse}
          />
          {isRoot ? (
            <NetworkIcon aria-hidden className="size-4 shrink-0" style={{ color: accent }} />
          ) : (
            <RoleGlyph role={node.role} />
          )}
          <SharedTooltipTrigger
            render={
              <button
                type="button"
                className="min-w-0 flex-1 truncate text-left text-xs font-medium"
                onClick={() => onOpen(node.threadId)}
              />
            }
            side="top"
            label={node.title}
          >
            {isRoot ? `Coordinator · ${node.title}` : node.title}
          </SharedTooltipTrigger>
          <Badge
            size="sm"
            variant={awaitingQuestion ? "label" : STATUS_VARIANT[node.status]}
            style={awaitingQuestion ? QUESTION_LABEL_STYLE : undefined}
            data-umcode-tree-status
          >
            {STATUS_TEXT[node.status]}
          </Badge>
        </div>

        <div className="flex items-center gap-1.5 font-mono text-3xs text-muted-foreground tabular-nums">
          <span className="min-w-0 truncate">{node.model ?? "agent"}</span>
          <span>· {formatTokens(node.tokens)}</span>
          {rel === null ? null : (
            <span className="ml-auto shrink-0">
              {working ? rel : rel === "now" ? "just now" : `${rel} ago`}
            </span>
          )}
        </div>

        {node.todo === null ? null : (
          <SharedTooltipTrigger
            render={<p className="truncate text-2xs text-muted-foreground" />}
            side="bottom"
            label={node.todo.title}
          >
            ▸ {node.todo.title}
          </SharedTooltipTrigger>
        )}

        <NodeProgress progress={node.progress} />

        <div className="flex min-h-5 items-center gap-1.5">
          <div className="flex min-w-0 flex-1 items-center gap-1.5 overflow-hidden">
            <WaitingOnParentMark node={node} titleOf={titleOf} />
            <QuestionsFromChildrenChip node={node} tree={askers} onFocusAsker={onFocusAsker} />
            {node.flags.length > 0 ? (
              <NodeFlags flags={node.flags} environmentId={environmentId} />
            ) : null}
            {node.activeBackground > 0 ? (
              <SharedTooltipTrigger
                render={
                  <span
                    tabIndex={0}
                    aria-label={backgroundLabel}
                    className="inline-flex shrink-0 rounded-md outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
                  />
                }
                side="bottom"
                label={backgroundLabel}
              >
                <Badge size="sm" variant="info" data-umcode-tree-background>
                  {node.activeBackground} bg
                </Badge>
              </SharedTooltipTrigger>
            ) : null}
            <HistoryPill
              viewKey={node.threadId}
              hidden={hidden}
              open={historyOpen}
              filter={filter}
              searching={searching}
              onToggle={onToggleHistory}
            />
          </div>
          <div className="ml-auto flex shrink-0 items-center">
            <AgentNodeTodosPopover
              node={node}
              isRoot={isRoot}
              todos={todos}
              summary={todoSummary}
              titleOf={titleOf}
              onOpenAgent={onOpen}
              onOpenInDrawer={onOpenTodos}
            />
            {stoppable ? (
              <SharedTooltipTrigger
                render={
                  <Button
                    size="icon-xs"
                    variant="ghost-destructive"
                    aria-label={`Stop ${node.title}`}
                    disabled={!canOperate || stopBusy}
                    onClick={() => onStop(node)}
                  />
                }
                side="bottom"
                label={
                  stopBusy
                    ? "Stopping…"
                    : isRoot
                      ? "Stop coordinator turn (agents keep running)"
                      : "Stop agent and its subtree"
                }
              >
                <SquareIcon className="size-3.5" />
              </SharedTooltipTrigger>
            ) : null}
            {resumable ? (
              <SharedTooltipTrigger
                render={
                  <Button
                    size="icon-xs"
                    variant="ghost"
                    aria-label={`Resume ${node.title}`}
                    disabled={!canOperate || resumeBusy}
                    onClick={() => onResume(node)}
                  />
                }
                side="bottom"
                label={
                  resumeBusy
                    ? "Resuming…"
                    : node.activeBackground > 0
                      ? "Resume (background work still listed)"
                      : "Resume"
                }
              >
                <PlayIcon className="size-3.5" />
              </SharedTooltipTrigger>
            ) : null}
            {isRoot ? null : (
              <SharedTooltipTrigger
                render={
                  <Button
                    size="icon-xs"
                    variant="ghost"
                    aria-label={`Add ${node.title} to multi-pane split`}
                    onClick={() => onAddSplit(node.threadId)}
                  />
                }
                side="bottom"
                label="Add to split"
              >
                <PinIcon className="size-3.5" />
              </SharedTooltipTrigger>
            )}
          </div>
        </div>
      </div>
    </article>
  );
});
