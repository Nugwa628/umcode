/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import type { ScopedThreadRef, ThreadId } from "@t3tools/contracts";
import {
  ArrowLeftIcon,
  DiffIcon,
  GaugeIcon,
  ListTodoIcon,
  type LucideIcon,
  Maximize2Icon,
  Minimize2Icon,
  NetworkIcon,
  PinIcon,
  TerminalIcon,
  WaypointsIcon,
  WorkflowIcon,
  XIcon,
} from "lucide-react";
import { memo } from "react";

import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import type { ToolCallDiffTarget } from "~/diffPanelStore";
import { cn } from "~/lib/utils";
import { FrontsList } from "../fronts/FrontsDrawer";
import { ScriptRunsList, type useScriptRunsSummary } from "../workflows/ScriptRunsPanel";
import { AgentTreeTab } from "./AgentTreeTab";
import { opsFlagsAtom, opsHoldsAtom, opsTodosAtom, opsUndeliveredAtom } from "./clientAtoms";
import {
  chatPanesOf,
  type DeckSelection,
  needsAttentionTreeNode,
  type OpsPaneTab,
} from "./deckState";
import { EmbeddedPaneChat } from "./EmbeddedPaneChat";
import { PlanTab } from "./PlanTab";
import { QuestionsFromChildrenChip, WaitingOnParentMark } from "./QuestionMarks";
import { QUESTION_ACCENT, QUESTION_BORDER_CLASS } from "./questionTone";
import { isAwaitingQuestion, oldestAskerOf } from "./questionsLogic";
import { ROLE_TINT_COLOR, RoleGlyph, statusDotClass } from "./roles/RoleGlyph";
import { SideChatFronts } from "./SideChatFronts";
import { TodosHoldsTab } from "./TodosHoldsTab";
import { formatTokens } from "./tree";
import { UsageTab } from "./UsageTab";
import type { FlagView, TreeNode, UndeliveredUnpark } from "./wire";

const OPS_TABS: ReadonlyArray<{
  readonly id: OpsPaneTab;
  readonly label: string;
  readonly Icon: LucideIcon;
}> = [
  { id: "tree", label: "Tree", Icon: NetworkIcon },
  { id: "plan", label: "Plan", Icon: WaypointsIcon },
  { id: "todos", label: "Todos", Icon: ListTodoIcon },
  { id: "scripts", label: "Scripts", Icon: WorkflowIcon },
  { id: "usage", label: "Roles & Limits", Icon: GaugeIcon },
];

const NO_TREE: ReadonlyArray<TreeNode> = [];
const NO_FLAGS: ReadonlyArray<FlagView> = [];
const NO_UNDELIVERED: ReadonlyArray<UndeliveredUnpark> = [];

const STATUS_TEXT: Record<TreeNode["status"], string> = {
  starting: "Starting",
  working: "Working",
  waiting: "Waiting",
  input: "Needs input",
  idle: "Idle",
  completed: "Done",
  failed: "Failed",
  cancelled: "Stopped",
  interrupted: "Interrupted",
};

export function OpsStage({
  shown,
  root,
  tree,
  selection,
  activeTab,
  tabCounts,
  pinnedSet,
  focusedPaneId,
  chatOpen,
  opsExpanded,
  canExpand,
  portrait,
  widePortrait,
  live,
  scripts,
  onSelectTab,
  onToggleExpand,
  onOpenThread,
  onOpenCoordinator,
  onTogglePin,
  onFocusPane,
  onFocusAsker,
  onDismissPane,
  onAddSplit,
  onBackToTree,
  onOpenPanes,
  onOpenToolDiff,
  onRunShellCommand,
  onOpenUtilityDrawer,
}: {
  readonly shown: ScopedThreadRef;
  readonly root: ScopedThreadRef;
  readonly tree: ReadonlyArray<TreeNode>;
  readonly selection: DeckSelection;
  readonly activeTab: OpsPaneTab;
  readonly tabCounts: Record<OpsPaneTab, number>;
  readonly pinnedSet: ReadonlySet<string>;
  readonly focusedPaneId: string | null;
  readonly chatOpen: boolean;
  readonly opsExpanded: boolean;
  readonly canExpand: boolean;
  readonly portrait: boolean;
  readonly widePortrait: boolean;
  readonly live: Parameters<typeof FrontsList>[0]["live"];
  readonly scripts: ReturnType<typeof useScriptRunsSummary>;
  readonly onSelectTab: (tab: OpsPaneTab) => void;
  readonly onToggleExpand: () => void;
  readonly onOpenThread: (threadId: string) => void;
  readonly onOpenCoordinator: () => void;
  readonly onTogglePin: (threadId: string) => void;
  readonly onFocusPane: (threadId: string | null) => void;
  readonly onFocusAsker: (threadId: string) => void;
  readonly onDismissPane: (threadId: string) => void;
  readonly onAddSplit: (threadId: string) => void;
  readonly onBackToTree: () => void;
  readonly onOpenPanes: () => void;
  readonly onOpenToolDiff: (target: ToolCallDiffTarget, threadRef: ScopedThreadRef) => void;
  readonly onRunShellCommand: (command: string, threadRef: ScopedThreadRef) => void;
  readonly onOpenUtilityDrawer: (threadRef: ScopedThreadRef, kind: "diff" | "shell") => void;
}) {
  const panes = chatPanesOf(selection);
  const visiblePanes =
    focusedPaneId !== null ? panes.filter((pane) => pane.threadId === focusedPaneId) : panes;
  const showChat = chatOpen && visiblePanes.length > 0;
  const openPaneCount = panes.filter((pane) => pinnedSet.has(pane.threadId)).length;

  return (
    <section
      aria-label="Operations and live agents"
      className="flex min-h-0 min-w-0 flex-1 flex-col bg-background"
    >
      <div className="flex h-10 shrink-0 items-center justify-between gap-2 border-b border-border/70 px-2.5">
        <div
          role="tablist"
          aria-label="Operations stage"
          className="flex min-w-0 items-center gap-1 overflow-x-auto"
        >
          {OPS_TABS.map(({ id, label, Icon }) => {
            const selected = activeTab === id;
            const count = tabCounts[id];
            const warn = (id === "plan" || id === "usage") && count > 0;
            return (
              <button
                key={id}
                type="button"
                role="tab"
                aria-selected={selected}
                aria-label={count > 0 ? `${label} ${count}` : label}
                className={cn(
                  "inline-flex h-7 shrink-0 items-center gap-1.5 rounded-md border px-2 text-xs font-medium transition-colors duration-150",
                  selected
                    ? "border-border bg-secondary text-foreground"
                    : "border-transparent text-muted-foreground hover:bg-secondary/40 hover:text-foreground",
                )}
                onClick={() => onSelectTab(id)}
              >
                <Icon aria-hidden className="size-3.5 shrink-0" />
                <span>{label}</span>
                {count > 0 ? (
                  <span
                    data-umcode-tab-badge={id}
                    className={cn(
                      "rounded-full px-1.5 py-0.5 font-mono text-3xs leading-none tabular-nums",
                      warn
                        ? "bg-warning/20 text-warning"
                        : selected
                          ? "bg-background/70 text-foreground"
                          : "bg-secondary text-muted-foreground",
                    )}
                  >
                    {count}
                  </span>
                ) : null}
              </button>
            );
          })}
        </div>

        {canExpand ? (
          <SharedTooltipTrigger
            render={
              <Button
                size="icon-xs"
                variant="ghost"
                aria-label={opsExpanded ? "Restore split workspace" : "Expand operations stage"}
                onClick={onToggleExpand}
              />
            }
            side="bottom"
            label={opsExpanded ? "Restore split" : "Expand stage"}
          >
            {opsExpanded ? (
              <Minimize2Icon className="size-3.5" />
            ) : (
              <Maximize2Icon className="size-3.5" />
            )}
          </SharedTooltipTrigger>
        ) : null}
      </div>

      {activeTab === "tree" ? (
        showChat ? (
          <div className="flex min-h-0 flex-1 flex-col overflow-hidden">
            <div className="flex h-8 shrink-0 items-center gap-1.5 overflow-x-auto border-b border-border/60 px-2.5 text-2xs text-muted-foreground">
              <button
                type="button"
                className="inline-flex shrink-0 items-center gap-1 rounded-md border border-border bg-secondary px-2 py-0.5 font-medium text-foreground hover:bg-accent"
                onClick={onBackToTree}
              >
                <ArrowLeftIcon aria-hidden className="size-3" />
                Back to Tree
              </button>
              {focusedPaneId !== null && panes.length > 1 ? (
                <button
                  type="button"
                  className="shrink-0 rounded-md border border-border px-2 py-0.5 font-medium text-foreground hover:bg-secondary"
                  onClick={() => onFocusPane(null)}
                >
                  Back to grid ({panes.length})
                </button>
              ) : null}
              {selection.overflowActive.map((extra) => (
                <button
                  key={extra.threadId}
                  type="button"
                  className="inline-flex shrink-0 items-center gap-1.5 rounded-md border border-dashed border-border px-2 py-0.5 text-foreground hover:border-solid hover:bg-secondary"
                  onClick={() => onAddSplit(extra.threadId)}
                >
                  <span className={cn("size-1.5 rounded-full", statusDotClass(extra.status))} />+
                  {extra.role?.label ?? extra.title}
                </button>
              ))}
            </div>

            <div
              className={cn(
                "grid min-h-0 flex-1 gap-2 p-2",
                portrait ? "overflow-y-auto" : "overflow-hidden",
                visiblePanes.length <= 1 || (portrait && !widePortrait)
                  ? "grid-cols-1"
                  : "grid-cols-2",
                portrait ? "auto-rows-[minmax(280px,1fr)]" : "auto-rows-[minmax(0,1fr)]",
              )}
            >
              {visiblePanes.map((pane) => {
                const askedId = pane.openQuestion?.toThreadId;
                return (
                  <AgentPaneCard
                    key={pane.threadId}
                    pane={pane}
                    askedTitle={
                      askedId === undefined
                        ? undefined
                        : (tree.find((node) => node.threadId === askedId)?.title ?? "Agent")
                    }
                    asker={
                      (pane.questionsToAnswer ?? 0) > 0
                        ? oldestAskerOf(tree, pane.threadId)
                        : undefined
                    }
                    root={root}
                    pinned={pinnedSet.has(pane.threadId)}
                    focused={focusedPaneId === pane.threadId}
                    sole={panes.length === 1}
                    onTogglePin={onTogglePin}
                    onFocusPane={onFocusPane}
                    onFocusAsker={onFocusAsker}
                    onDismiss={onDismissPane}
                    onOpenToolDiff={onOpenToolDiff}
                    onRunShellCommand={onRunShellCommand}
                    onOpenUtilityDrawer={onOpenUtilityDrawer}
                  />
                );
              })}
            </div>
          </div>
        ) : (
          <AgentTreeTab
            root={root}
            openPaneCount={openPaneCount}
            onOpenAgent={onOpenThread}
            onOpenCoordinator={onOpenCoordinator}
            onAddSplit={onAddSplit}
            onOpenPanes={onOpenPanes}
            onOpenScripts={() => onSelectTab("scripts")}
            onOpenTodosTab={() => onSelectTab("todos")}
            onFocusAsker={onFocusAsker}
          />
        )
      ) : activeTab === "plan" ? (
        <div className="min-h-0 flex-1 overflow-y-auto p-4">
          <PlanTab shown={shown} panelRef={root} root={root} onOpenThread={onOpenThread} />
        </div>
      ) : activeTab === "todos" ? (
        <div className="min-h-0 flex-1 overflow-y-auto p-4">
          <div className="flex flex-col gap-5">
            <TodosTabBody
              root={root}
              live={live}
              tree={tree}
              onOpenScripts={() => onSelectTab("scripts")}
              onOpenPlan={() => onSelectTab("plan")}
              onOpenThread={onOpenThread}
            />
            <SideChatFronts root={root} />
          </div>
        </div>
      ) : activeTab === "scripts" ? (
        <div className="min-h-0 flex-1 overflow-y-auto p-4">
          <ScriptRunsList threadRef={root} scripts={scripts} />
        </div>
      ) : (
        <div className="min-h-0 flex-1 overflow-y-auto p-4">
          <UsageTab shown={root} root={root} />
        </div>
      )}
    </section>
  );
}

function TodosTabBody({
  root,
  live,
  tree,
  onOpenScripts,
  onOpenPlan,
  onOpenThread,
}: {
  readonly root: ScopedThreadRef;
  readonly live: Parameters<typeof FrontsList>[0]["live"];
  readonly tree: ReadonlyArray<TreeNode>;
  readonly onOpenScripts: () => void;
  readonly onOpenPlan: () => void;
  readonly onOpenThread: (threadId: string) => void;
}) {
  const viewerKey = threadKey(root);
  const todos = useAtomValue(opsTodosAtom(viewerKey));
  const undelivered = useAtomValue(opsUndeliveredAtom(viewerKey));
  const holds = useAtomValue(opsHoldsAtom(viewerKey));
  const flags = useAtomValue(opsFlagsAtom(viewerKey));
  if (todos === undefined) return <FrontsList threadRef={root} live={live} />;
  return (
    <TodosHoldsTab
      shown={root}
      panelRef={root}
      todos={todos}
      undelivered={undelivered ?? NO_UNDELIVERED}
      holds={holds}
      flags={flags ?? NO_FLAGS}
      threadTitles={new Map(tree.map((node) => [node.threadId, node.title]))}
      onOpenScripts={onOpenScripts}
      onOpenPlan={onOpenPlan}
      onOpenThread={onOpenThread}
    />
  );
}

const AgentPaneCard = memo(function AgentPaneCard({
  pane,
  askedTitle,
  asker,
  root,
  pinned,
  focused,
  sole,
  onTogglePin,
  onFocusPane,
  onFocusAsker,
  onDismiss,
  onOpenToolDiff,
  onRunShellCommand,
  onOpenUtilityDrawer,
}: {
  readonly pane: TreeNode;
  readonly askedTitle: string | undefined;
  readonly asker: TreeNode | undefined;
  readonly root: ScopedThreadRef;
  readonly pinned: boolean;
  readonly focused: boolean;
  /** The only pane in the deck: it holds the attention already, so it gets the full chat and has no grid to restore. */
  readonly sole: boolean;
  readonly onTogglePin: (threadId: string) => void;
  readonly onFocusPane: (threadId: string | null) => void;
  readonly onFocusAsker: (threadId: string) => void;
  readonly onDismiss: (threadId: string) => void;
  readonly onOpenToolDiff: (target: ToolCallDiffTarget, threadRef: ScopedThreadRef) => void;
  readonly onRunShellCommand: (command: string, threadRef: ScopedThreadRef) => void;
  readonly onOpenUtilityDrawer: (threadRef: ScopedThreadRef, kind: "diff" | "shell") => void;
}) {
  const paneRef = scopeThreadRef(root.environmentId, pane.threadId as ThreadId);
  const awaitingQuestion = isAwaitingQuestion(pane);
  const accent = awaitingQuestion
    ? QUESTION_ACCENT
    : pane.role === null
      ? "var(--border)"
      : ROLE_TINT_COLOR[pane.role.tint];
  const attention = needsAttentionTreeNode(pane);
  const backgroundLabel = `${pane.activeBackground} background ${pane.activeBackground === 1 ? "task" : "tasks"} still running`;
  // The mark only names the thread the pane asked, so the parent resolves that one title.
  const titleOf = () => askedTitle ?? "Agent";
  // The chip only reads the nodes that ask this pane, so it takes the asker rather than the whole tree.
  const askers = asker === undefined ? NO_TREE : [asker];

  return (
    <article
      data-umcode-agent-pane={pane.threadId}
      className={cn(
        "@container flex min-h-0 min-w-0 flex-col overflow-hidden rounded-lg border border-border/70 bg-background",
        awaitingQuestion ? QUESTION_BORDER_CLASS : attention && "border-warning/60",
      )}
    >
      <div className="h-0.5 w-full shrink-0" style={{ background: accent }} />
      <header className="flex h-8 shrink-0 items-center gap-1.5 border-b border-border/60 px-2.5">
        <RoleGlyph role={pane.role} status={pane.status} />
        <span className="min-w-0 flex-1 truncate font-medium text-xs">{pane.title}</span>
        <WaitingOnParentMark node={pane} titleOf={titleOf} />
        <span className="hidden shrink-0 @[280px]:inline">
          <QuestionsFromChildrenChip node={pane} tree={askers} onFocusAsker={onFocusAsker} />
        </span>
        {pane.activeBackground > 0 ? (
          <span className="hidden shrink-0 @[260px]:inline">
            <SharedTooltipTrigger
              render={<span tabIndex={0} aria-label={backgroundLabel} className="inline-flex" />}
              side="bottom"
              label={backgroundLabel}
            >
              <Badge size="sm" variant="info" data-umcode-pane-background>
                {pane.activeBackground} bg
              </Badge>
            </SharedTooltipTrigger>
          </span>
        ) : null}
        {pane.role === null ? null : (
          <span className="hidden shrink-0 @[320px]:inline">
            <Badge size="sm" variant="outline">
              {pane.role.label}
            </Badge>
          </span>
        )}
        <span className="hidden shrink-0 font-mono text-2xs text-muted-foreground tabular-nums @[240px]:inline">
          {pane.tokens.total > 0 ? formatTokens(pane.tokens) : STATUS_TEXT[pane.status]}
        </span>
        <SharedTooltipTrigger
          render={
            <Button
              size="icon-xs"
              variant="ghost"
              aria-label={`Diff for ${pane.title}`}
              onClick={() => onOpenUtilityDrawer(paneRef, "diff")}
            />
          }
          side="bottom"
          label="Diff"
        >
          <DiffIcon className="size-3.5" />
        </SharedTooltipTrigger>
        <SharedTooltipTrigger
          render={
            <Button
              size="icon-xs"
              variant="ghost"
              aria-label={`Terminal for ${pane.title}`}
              onClick={() => onOpenUtilityDrawer(paneRef, "shell")}
            />
          }
          side="bottom"
          label="Terminal"
        >
          <TerminalIcon className="size-3.5" />
        </SharedTooltipTrigger>
        <SharedTooltipTrigger
          render={
            <Button
              size="icon-xs"
              variant={pinned ? "secondary" : "ghost"}
              aria-label={pinned ? `Unpin ${pane.title}` : `Pin ${pane.title}`}
              onClick={() => onTogglePin(pane.threadId)}
            />
          }
          side="bottom"
          label={pinned ? "Unpin" : "Pin in split"}
        >
          <PinIcon className="size-3.5" />
        </SharedTooltipTrigger>
        {sole ? null : (
          <SharedTooltipTrigger
            render={
              <Button
                size="icon-xs"
                variant="ghost"
                aria-label={focused ? `Restore grid from ${pane.title}` : `Focus ${pane.title}`}
                onClick={() => onFocusPane(focused ? null : pane.threadId)}
              />
            }
            side="bottom"
            label={focused ? "Restore grid" : "Focus pane"}
          >
            {focused ? (
              <Minimize2Icon className="size-3.5" />
            ) : (
              <Maximize2Icon className="size-3.5" />
            )}
          </SharedTooltipTrigger>
        )}
        <SharedTooltipTrigger
          render={
            <Button
              size="icon-xs"
              variant="ghost"
              aria-label={`Close ${pane.title} pane`}
              onClick={() => onDismiss(pane.threadId)}
            />
          }
          side="bottom"
          label="Close pane"
        >
          <XIcon className="size-3.5" />
        </SharedTooltipTrigger>
      </header>
      <EmbeddedPaneChat
        threadRef={paneRef}
        hostRef={root}
        background={false}
        preview={!focused && !sole}
        onOpenToolDiff={onOpenToolDiff}
        onRunShellCommand={onRunShellCommand}
      />
    </article>
  );
});
