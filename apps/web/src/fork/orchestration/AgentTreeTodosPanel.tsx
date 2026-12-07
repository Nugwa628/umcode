/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import {
  CircleCheckIcon,
  CircleDotIcon,
  CircleIcon,
  CircleSlashIcon,
  ExternalLinkIcon,
  ListTodoIcon,
  NetworkIcon,
  SquareCheckIcon,
  SquareIcon,
  XIcon,
} from "lucide-react";
import { useState } from "react";

import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { Popover, PopoverPopup, PopoverTrigger } from "~/components/ui/popover";
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import { cn } from "~/lib/utils";
import { checklistProgress, todosForThread } from "./holds";
import { RoleGlyph } from "./roles/RoleGlyph";
import type { TodoItem, TreeNode } from "./wire";

export interface ThreadTodoSummary {
  readonly openCount: number;
  readonly closedCount: number;
  readonly totalCount: number;
  readonly hasNeedsOwner: boolean;
}

const isOpenTodo = (todo: TodoItem) => todo.status === "pending" || todo.status === "in_progress";

export function summarizeTodosByThread(
  todos: ReadonlyArray<TodoItem>,
): ReadonlyMap<string, ThreadTodoSummary> {
  const counts = new Map<
    string,
    { openCount: number; closedCount: number; hasNeedsOwner: boolean }
  >();
  for (const todo of todos) {
    const entry = counts.get(todo.threadId) ?? {
      openCount: 0,
      closedCount: 0,
      hasNeedsOwner: false,
    };
    if (isOpenTodo(todo)) {
      entry.openCount += 1;
      if (todo.front?.state === "needs_owner") entry.hasNeedsOwner = true;
    } else {
      entry.closedCount += 1;
    }
    counts.set(todo.threadId, entry);
  }
  const result = new Map<string, ThreadTodoSummary>();
  for (const [threadId, entry] of counts) {
    result.set(threadId, {
      ...entry,
      totalCount: entry.openCount + entry.closedCount,
    });
  }
  return result;
}

const NODE_STATUS_TEXT: Record<TreeNode["status"], string> = {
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

const NODE_STATUS_VARIANT: Record<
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

const TODO_STATUS_META: Record<
  TodoItem["status"],
  {
    readonly label: string;
    readonly variant: "info" | "secondary" | "success" | "outline";
    readonly Icon: typeof CircleIcon;
  }
> = {
  in_progress: { label: "In progress", variant: "info", Icon: CircleDotIcon },
  pending: { label: "Pending", variant: "secondary", Icon: CircleIcon },
  done: { label: "Done", variant: "success", Icon: CircleCheckIcon },
  dropped: { label: "Dropped", variant: "outline", Icon: CircleSlashIcon },
};

interface AgentTodoGroup {
  readonly threadId: string;
  readonly node: TreeNode | null;
  readonly isRoot: boolean;
  readonly open: ReadonlyArray<TodoItem>;
  readonly closed: ReadonlyArray<TodoItem>;
  readonly hasNeedsOwner: boolean;
}

function buildAgentTodoGroups(
  tree: ReadonlyArray<TreeNode>,
  todos: ReadonlyArray<TodoItem>,
  rootThreadId: string,
): ReadonlyArray<AgentTodoGroup> {
  const nodeById = new Map<string, TreeNode>(tree.map((node) => [node.threadId, node]));
  const threadOrder = new Map<string, number>();
  tree.forEach((node, index) => threadOrder.set(node.threadId, index));

  const threadIds = new Set<string>();
  for (const todo of todos) threadIds.add(todo.threadId);

  const groups: Array<AgentTodoGroup> = [];
  for (const threadId of threadIds) {
    const bucket = todosForThread(todos, threadId);
    groups.push({
      threadId,
      node: nodeById.get(threadId) ?? null,
      isRoot: threadId === rootThreadId,
      open: bucket.open,
      closed: bucket.closed,
      hasNeedsOwner: bucket.open.some((todo) => todo.front?.state === "needs_owner"),
    });
  }

  return groups.toSorted((a, b) => {
    if (a.isRoot !== b.isRoot) return a.isRoot ? -1 : 1;
    if (a.hasNeedsOwner !== b.hasNeedsOwner) return a.hasNeedsOwner ? -1 : 1;
    const aHasOpen = a.open.length > 0;
    const bHasOpen = b.open.length > 0;
    if (aHasOpen !== bHasOpen) return aHasOpen ? -1 : 1;
    if (a.open.length !== b.open.length) return b.open.length - a.open.length;
    const aOrder = threadOrder.get(a.threadId) ?? Number.MAX_SAFE_INTEGER;
    const bOrder = threadOrder.get(b.threadId) ?? Number.MAX_SAFE_INTEGER;
    if (aOrder !== bOrder) return aOrder - bOrder;
    return a.threadId.localeCompare(b.threadId);
  });
}

function TodoCard({
  todo,
  titleOf,
  onOpenAgent,
}: {
  readonly todo: TodoItem;
  readonly titleOf: (threadId: string) => string;
  readonly onOpenAgent: (threadId: string) => void;
}) {
  const status = TODO_STATUS_META[todo.status];
  const StatusIcon = status.Icon;
  const closed = todo.status === "done" || todo.status === "dropped";
  const progress = checklistProgress(todo);
  const front = todo.front;

  return (
    <li
      data-umcode-tree-todo-item={todo.id}
      data-umcode-tree-todo-thread={todo.threadId}
      className={cn(
        "flex flex-col gap-1.5 rounded-md border border-border/70 bg-card/60 p-2 text-xs",
        front?.state === "needs_owner" && "border-l-2 border-l-warning",
        front?.state === "parked" && "border-l-2 border-l-muted-foreground",
      )}
    >
      <div className="flex items-start gap-1.5">
        <StatusIcon
          aria-hidden
          className={cn(
            "mt-0.5 size-3.5 shrink-0",
            closed ? "text-muted-foreground" : "text-foreground",
          )}
        />
        <span
          className={cn(
            "min-w-0 flex-1 font-medium text-foreground",
            todo.status === "done" && "text-muted-foreground line-through",
            todo.status === "dropped" && "text-muted-foreground",
          )}
        >
          {todo.title}
        </span>
      </div>

      <div className="flex flex-wrap items-center gap-1">
        <Badge size="sm" variant={status.variant}>
          {status.label}
        </Badge>
        {front === null ? null : (
          <Badge
            size="sm"
            variant={front.state === "needs_owner" ? "warning" : "outline"}
            data-umcode-tree-todo-front={front.state}
          >
            {front.state === "needs_owner" ? "Needs owner" : "Parked"}
          </Badge>
        )}
        {todo.ownerThreadId === null ? null : (
          <button
            type="button"
            className="max-w-40 truncate rounded-full border border-border/70 px-1.5 py-0.5 text-3xs text-muted-foreground hover:bg-accent/50 hover:text-foreground"
            aria-label={`Open owner ${titleOf(todo.ownerThreadId)}`}
            onClick={() => onOpenAgent(todo.ownerThreadId!)}
          >
            Owner: {titleOf(todo.ownerThreadId)}
          </button>
        )}
      </div>

      {front === null ? null : (
        <div className="flex flex-col gap-0.5 rounded bg-muted/40 px-2 py-1 text-2xs text-muted-foreground">
          <span>{front.why}</span>
          <span>Unpark when: {front.unparkCondition}</span>
        </div>
      )}

      {todo.doneCondition === null ? null : (
        <p className="text-2xs text-muted-foreground">Done when: {todo.doneCondition}</p>
      )}

      {todo.ref === null ? null : (
        <p className="break-all font-mono text-3xs text-muted-foreground">{todo.ref}</p>
      )}

      {todo.checklist.length > 0 ? (
        <div className="flex flex-col gap-1 pt-0.5">
          <div className="flex items-center justify-between text-3xs text-muted-foreground">
            <span>Checklist</span>
            <span className="font-mono tabular-nums">{progress}</span>
          </div>
          <ul aria-label="Checklist" className="flex flex-col gap-0.5">
            {todo.checklist.map((item) => (
              <li key={item.id} className="flex items-start gap-1.5 text-2xs">
                {item.done ? (
                  <SquareCheckIcon
                    role="img"
                    aria-label="Done"
                    className="mt-0.5 size-3 shrink-0 text-success-foreground"
                  />
                ) : (
                  <SquareIcon
                    role="img"
                    aria-label="Open"
                    className="mt-0.5 size-3 shrink-0 text-muted-foreground"
                  />
                )}
                <span className={cn(item.done && "text-muted-foreground line-through")}>
                  {item.text}
                </span>
              </li>
            ))}
          </ul>
        </div>
      ) : null}
    </li>
  );
}

function AgentNodeTodosPopoverBody({
  node,
  isRoot,
  todos,
  openCount,
  hasNeedsOwner,
  titleOf,
  onClose,
  onOpenAgent,
  onOpenInDrawer,
}: {
  readonly node: TreeNode;
  readonly isRoot: boolean;
  readonly todos: ReadonlyArray<TodoItem>;
  readonly openCount: number;
  readonly hasNeedsOwner: boolean;
  readonly titleOf: (threadId: string) => string;
  readonly onClose: () => void;
  readonly onOpenAgent: (threadId: string) => void;
  readonly onOpenInDrawer: (threadId: string) => void;
}) {
  const bucket = todosForThread(todos, node.threadId);
  return (
    <div className="flex max-h-96 flex-col">
      <header className="flex shrink-0 items-center gap-1.5 border-b border-border/70 px-3 py-2">
        {isRoot ? (
          <NetworkIcon
            aria-hidden
            className="size-3.5 shrink-0"
            style={{ color: "var(--umcode-orch-accent)" }}
          />
        ) : (
          <RoleGlyph role={node.role} />
        )}
        <span className="min-w-0 flex-1 truncate text-xs font-medium text-foreground">
          {isRoot ? `Coordinator · ${node.title}` : node.title}
        </span>
        <Badge size="sm" variant={hasNeedsOwner ? "warning" : "secondary"}>
          {openCount} open
        </Badge>
        <Button
          size="xs"
          variant="ghost"
          aria-label={`Open ${node.title} todos in side panel`}
          onClick={() => {
            onClose();
            onOpenInDrawer(node.threadId);
          }}
        >
          Side panel
        </Button>
      </header>

      <div className="flex min-h-0 flex-1 flex-col gap-3 overflow-y-auto p-3">
        {bucket.open.length === 0 && bucket.closed.length === 0 ? (
          <p className="py-3 text-center text-xs text-muted-foreground">
            No current tasks for this agent.
          </p>
        ) : (
          <>
            {bucket.open.length > 0 ? (
              <div className="flex flex-col gap-1.5">
                <h4 className="text-2xs font-medium text-muted-foreground">
                  Current tasks ({bucket.open.length})
                </h4>
                <ul className="flex flex-col gap-1.5">
                  {bucket.open.map((todo) => (
                    <TodoCard
                      key={`${todo.threadId}/${todo.id}`}
                      todo={todo}
                      titleOf={titleOf}
                      onOpenAgent={(threadId) => {
                        onClose();
                        onOpenAgent(threadId);
                      }}
                    />
                  ))}
                </ul>
              </div>
            ) : null}

            {bucket.closed.length > 0 ? (
              <div className="flex flex-col gap-1.5">
                <h4 className="text-2xs font-medium text-muted-foreground">
                  Completed ({bucket.closed.length})
                </h4>
                <ul className="flex flex-col gap-1.5">
                  {bucket.closed.map((todo) => (
                    <TodoCard
                      key={`${todo.threadId}/${todo.id}`}
                      todo={todo}
                      titleOf={titleOf}
                      onOpenAgent={(threadId) => {
                        onClose();
                        onOpenAgent(threadId);
                      }}
                    />
                  ))}
                </ul>
              </div>
            ) : null}
          </>
        )}
      </div>
    </div>
  );
}

export function AgentNodeTodosPopover({
  node,
  isRoot,
  todos,
  summary,
  titleOf,
  onOpenAgent,
  onOpenInDrawer,
}: {
  readonly node: TreeNode;
  readonly isRoot: boolean;
  readonly todos: ReadonlyArray<TodoItem>;
  readonly summary: ThreadTodoSummary | undefined;
  readonly titleOf: (threadId: string) => string;
  readonly onOpenAgent: (threadId: string) => void;
  readonly onOpenInDrawer: (threadId: string) => void;
}) {
  const [open, setOpen] = useState(false);
  const openCount = summary?.openCount ?? 0;
  const closedCount = summary?.closedCount ?? 0;
  const hasNeedsOwner = summary?.hasNeedsOwner ?? false;
  const tooltipLabel =
    openCount > 0
      ? `Todos (${openCount} open)`
      : closedCount > 0
        ? `Todos (${closedCount} closed)`
        : "Todos";

  return (
    <Popover open={open} onOpenChange={setOpen}>
      <SharedTooltipTrigger
        disabled={open}
        render={
          <PopoverTrigger
            render={
              <Button
                size="icon-xs"
                variant={hasNeedsOwner ? "ghost-warning" : "ghost"}
                aria-label={`Todos for ${node.title}`}
                data-umcode-tree-todos-chip={node.threadId}
                onClick={(event) => event.stopPropagation()}
              />
            }
          />
        }
        side="bottom"
        label={tooltipLabel}
      >
        <span className="relative inline-flex items-center justify-center">
          <ListTodoIcon className="size-3.5" />
          {openCount > 0 ? (
            <span
              aria-hidden
              className={cn(
                "absolute -top-0.5 -right-0.5 size-1.5 rounded-full",
                hasNeedsOwner ? "bg-warning" : "bg-info",
              )}
            />
          ) : null}
        </span>
      </SharedTooltipTrigger>

      <PopoverPopup
        width="md"
        padding="none"
        side="bottom"
        align="end"
        aria-label={`Todos for ${node.title}`}
        data-umcode-tree-todos-popover={node.threadId}
        data-node-graph-no-pan=""
        onClick={(event) => event.stopPropagation()}
      >
        <AgentNodeTodosPopoverBody
          node={node}
          isRoot={isRoot}
          todos={todos}
          openCount={openCount}
          hasNeedsOwner={hasNeedsOwner}
          titleOf={titleOf}
          onClose={() => setOpen(false)}
          onOpenAgent={onOpenAgent}
          onOpenInDrawer={onOpenInDrawer}
        />
      </PopoverPopup>
    </Popover>
  );
}

export function AgentTreeTodosPanel({
  rootThreadId,
  tree,
  todos,
  selectedThreadId,
  showClosed,
  titleOf,
  onSelectThread,
  onToggleShowClosed,
  onOpenAgent,
  onOpenTodosTab,
  onClose,
}: {
  readonly rootThreadId: string;
  readonly tree: ReadonlyArray<TreeNode>;
  readonly todos: ReadonlyArray<TodoItem>;
  readonly selectedThreadId: string | null;
  readonly showClosed: boolean;
  readonly titleOf: (threadId: string) => string;
  readonly onSelectThread: (threadId: string | null) => void;
  readonly onToggleShowClosed: () => void;
  readonly onOpenAgent: (threadId: string) => void;
  readonly onOpenTodosTab?: (() => void) | undefined;
  readonly onClose: () => void;
}) {
  const openTotal = todos.filter(isOpenTodo).length;
  const closedTotal = todos.length - openTotal;
  const nodeById = new Map<string, TreeNode>(tree.map((node) => [node.threadId, node]));

  if (selectedThreadId !== null) {
    const node = nodeById.get(selectedThreadId) ?? null;
    const isRoot = selectedThreadId === rootThreadId;
    const label = node === null ? titleOf(selectedThreadId) : node.title;
    const bucket = todosForThread(todos, selectedThreadId);

    return (
      <section
        aria-label="Agent todos"
        data-umcode-tree-todos-panel
        data-umcode-tree-todos-scope={selectedThreadId}
        className="flex h-full min-h-0 flex-col bg-background"
      >
        <header className="flex shrink-0 flex-col gap-2 border-b border-border/70 px-3 py-2">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <button
              type="button"
              data-umcode-tree-todos-all-agents
              className="inline-flex items-center gap-1 rounded-full border border-border/70 bg-secondary/60 px-2 py-0.5 text-2xs font-medium text-foreground transition-colors hover:bg-secondary"
              onClick={() => onSelectThread(null)}
            >
              All agents
            </button>
            <div className="flex items-center gap-1">
              <Button size="xs" variant="outline" onClick={() => onOpenAgent(selectedThreadId)}>
                <ExternalLinkIcon className="size-3" />
                Open agent
              </Button>
              <Button
                size="icon-xs"
                variant="ghost"
                aria-label="Close todos panel"
                onClick={onClose}
              >
                <XIcon className="size-3.5" />
              </Button>
            </div>
          </div>

          <div className="flex items-center gap-1.5">
            {isRoot ? (
              <NetworkIcon
                aria-hidden
                className="size-4 shrink-0"
                style={{ color: "var(--umcode-orch-accent)" }}
              />
            ) : (
              <RoleGlyph role={node?.role ?? null} />
            )}
            <h3 className="min-w-0 flex-1 truncate text-xs font-medium text-foreground">
              {isRoot ? `Coordinator · ${label}` : label}
            </h3>
            {node === null ? null : (
              <Badge size="sm" variant={NODE_STATUS_VARIANT[node.status]}>
                {NODE_STATUS_TEXT[node.status]}
              </Badge>
            )}
          </div>
        </header>

        <div className="flex min-h-0 flex-1 flex-col gap-3 overflow-y-auto p-3">
          {bucket.open.length === 0 && bucket.closed.length === 0 ? (
            <p className="py-4 text-center text-xs text-muted-foreground">
              No todos recorded for this agent.
            </p>
          ) : (
            <>
              {bucket.open.length > 0 ? (
                <div className="flex flex-col gap-1.5">
                  <h4 className="text-2xs font-medium text-muted-foreground">
                    Open ({bucket.open.length})
                  </h4>
                  <ul className="flex flex-col gap-1.5">
                    {bucket.open.map((todo) => (
                      <TodoCard
                        key={`${todo.threadId}/${todo.id}`}
                        todo={todo}
                        titleOf={titleOf}
                        onOpenAgent={onOpenAgent}
                      />
                    ))}
                  </ul>
                </div>
              ) : null}

              {bucket.closed.length > 0 ? (
                <div className="flex flex-col gap-1.5">
                  <h4 className="text-2xs font-medium text-muted-foreground">
                    Closed ({bucket.closed.length})
                  </h4>
                  <ul className="flex flex-col gap-1.5">
                    {bucket.closed.map((todo) => (
                      <TodoCard
                        key={`${todo.threadId}/${todo.id}`}
                        todo={todo}
                        titleOf={titleOf}
                        onOpenAgent={onOpenAgent}
                      />
                    ))}
                  </ul>
                </div>
              ) : null}
            </>
          )}
        </div>
      </section>
    );
  }

  const groups = buildAgentTodoGroups(tree, todos, rootThreadId);
  const visibleGroups = groups
    .map((group) => ({
      ...group,
      items: showClosed ? [...group.open, ...group.closed] : group.open,
    }))
    .filter((group) => group.items.length > 0);

  return (
    <section
      aria-label="Tree todos"
      data-umcode-tree-todos-panel
      data-umcode-tree-todos-scope="all"
      className="flex h-full min-h-0 flex-col bg-background"
    >
      <header className="flex shrink-0 flex-col gap-2 border-b border-border/70 px-3 py-2">
        <div className="flex items-center justify-between gap-2">
          <div className="flex min-w-0 items-center gap-1.5">
            <ListTodoIcon aria-hidden className="size-3.5 shrink-0 text-muted-foreground" />
            <h3 className="truncate text-xs font-medium text-foreground">All agent todos</h3>
            <Badge size="sm" variant="secondary">
              {openTotal} open
            </Badge>
          </div>
          <Button size="icon-xs" variant="ghost" aria-label="Close todos panel" onClick={onClose}>
            <XIcon className="size-3.5" />
          </Button>
        </div>

        <div className="flex items-center justify-between gap-2">
          <button
            type="button"
            aria-pressed={showClosed}
            data-umcode-tree-todos-show-closed
            className={cn(
              "inline-flex items-center rounded-md border px-2 py-0.5 text-2xs font-medium transition-colors",
              showClosed
                ? "border-border bg-secondary text-foreground"
                : "border-border/70 text-muted-foreground hover:bg-secondary/40 hover:text-foreground",
            )}
            onClick={onToggleShowClosed}
          >
            {closedTotal > 0 ? `Show closed (${closedTotal})` : "Show closed"}
          </button>

          {onOpenTodosTab === undefined ? null : (
            <button
              type="button"
              className="text-2xs text-muted-foreground hover:text-foreground hover:underline"
              onClick={onOpenTodosTab}
            >
              Todos tab
            </button>
          )}
        </div>
      </header>

      <div className="flex min-h-0 flex-1 flex-col gap-3 overflow-y-auto p-3">
        {visibleGroups.length === 0 ? (
          <div className="flex flex-col items-center gap-2 py-6 text-center">
            <p className="text-xs text-muted-foreground">
              {todos.length === 0
                ? "No todos across this orchestration yet."
                : "No open todos across this orchestration."}
            </p>
            {!showClosed && closedTotal > 0 ? (
              <Button size="xs" variant="outline" onClick={onToggleShowClosed}>
                Show {closedTotal} closed
              </Button>
            ) : null}
          </div>
        ) : (
          visibleGroups.map((group) => {
            const label = group.node === null ? titleOf(group.threadId) : group.node.title;
            return (
              <div
                key={group.threadId}
                data-umcode-tree-todos-group={group.threadId}
                className="flex flex-col gap-1.5"
              >
                <div className="flex items-center gap-1.5">
                  {group.isRoot ? (
                    <NetworkIcon
                      aria-hidden
                      className="size-3.5 shrink-0"
                      style={{ color: "var(--umcode-orch-accent)" }}
                    />
                  ) : (
                    <RoleGlyph role={group.node?.role ?? null} />
                  )}
                  <button
                    type="button"
                    className="min-w-0 flex-1 truncate text-left text-xs font-medium text-foreground hover:underline"
                    aria-label={`Filter todos to ${label}`}
                    onClick={() => onSelectThread(group.threadId)}
                  >
                    {group.isRoot ? `Coordinator · ${label}` : label}
                  </button>
                  {group.node === null ? null : (
                    <Badge size="sm" variant={NODE_STATUS_VARIANT[group.node.status]}>
                      {NODE_STATUS_TEXT[group.node.status]}
                    </Badge>
                  )}
                  <Button
                    size="xs"
                    variant="ghost"
                    aria-label={`Open chat for ${label}`}
                    onClick={() => onOpenAgent(group.threadId)}
                  >
                    Open chat
                  </Button>
                </div>

                <ul className="flex flex-col gap-1.5">
                  {group.items.map((todo) => (
                    <TodoCard
                      key={`${todo.threadId}/${todo.id}`}
                      todo={todo}
                      titleOf={titleOf}
                      onOpenAgent={onOpenAgent}
                    />
                  ))}
                </ul>
              </div>
            );
          })
        )}
      </div>
    </section>
  );
}
