/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomSet, useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import {
  AuthOrchestrationOperateScope,
  type EnvironmentId,
  type ScopedThreadRef,
  type ThreadId,
} from "@t3tools/contracts";
import { useNavigate } from "@tanstack/react-router";
import * as Exit from "effect/Exit";
import {
  ChevronRightIcon,
  CircleCheckIcon,
  CircleDashedIcon,
  CircleDotIcon,
  CircleIcon,
  CircleSlashIcon,
  SquareCheckIcon,
  SquareIcon,
} from "lucide-react";
import { Fragment, useState } from "react";

import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { Checkbox } from "~/components/ui/checkbox";
import { useSideThreadTrigger } from "~/hooks/useSideThreadTrigger";
import { openSideThread } from "~/lib/sideChatPane";
import { useOpenPrLink } from "~/lib/openPullRequestLink";
import { cn } from "~/lib/utils";
import { useEnvironmentScope } from "~/state/session";
import { buildThreadRouteParams } from "~/threadRoutes";
import type { Mutated } from "./client";
import { flagDismissAtom, questionsAtom, todoActionAtom } from "./clientAtoms";
import {
  checklistProgress,
  dismissibleFlag,
  findFlag,
  holdBadgeLabel,
  holdSections,
  holdTarget,
  recentJournal,
  resolveJournalThreadLink,
  splitThreadLinkSegments,
  todosForThread,
} from "./holds";
import { AgentQuestions } from "./AgentQuestions";
import type {
  FlagView,
  HoldItem,
  HoldsView,
  QuestionView,
  TodoActionRequest,
  TodoItem,
  UndeliveredUnpark,
} from "./wire";

const NO_QUESTIONS: ReadonlyArray<QuestionView> = [];

const STALE_MESSAGE = "Changed elsewhere; reloaded.";

const STATUS_GLYPH = {
  pending: { Icon: CircleIcon, label: "Pending" },
  in_progress: { Icon: CircleDotIcon, label: "In progress" },
  done: { Icon: CircleCheckIcon, label: "Done" },
  dropped: { Icon: CircleSlashIcon, label: "Dropped" },
} as const;

const FRONT_STYLE = {
  parked: { border: "border-l-amber-500", badge: "Parked", tone: "warning" },
  needs_owner: { border: "border-l-violet-500", badge: "Needs you", tone: "violet" },
} as const;

const VIOLET_BADGE = "border-violet-500/40 bg-violet-500/10 text-violet-700 dark:text-violet-300";

function useOpenThread(
  shown: ScopedThreadRef,
  panelRef: ScopedThreadRef,
  onOpenThread: ((threadId: string) => void) | undefined,
) {
  const trigger = useSideThreadTrigger();
  const navigate = useNavigate();
  return (threadId: ThreadId, linkEnvironmentId?: EnvironmentId) => {
    const environmentId = linkEnvironmentId ?? shown.environmentId;
    return onOpenThread !== undefined && environmentId === shown.environmentId
      ? { onClick: () => onOpenThread(threadId) }
      : trigger((intent) =>
          openSideThread({
            threadRef: scopeThreadRef(environmentId, threadId),
            panelRef,
            intent,
            navigate: (target) =>
              void navigate({
                to: "/$environmentId/$threadId",
                params: buildThreadRouteParams(target),
              }),
          }),
        );
  };
}

type OpenThread = ReturnType<typeof useOpenThread>;

function JournalText({
  text,
  shown,
  threadTitles,
  openThread,
}: {
  readonly text: string;
  readonly shown: ScopedThreadRef;
  readonly threadTitles: ReadonlyMap<string, string>;
  readonly openThread: OpenThread;
}) {
  let position = 0;
  return splitThreadLinkSegments(text).map((segment) => {
    const key = position++;
    if (segment.kind === "text") return <Fragment key={key}>{segment.text}</Fragment>;
    const resolved = resolveJournalThreadLink(
      segment.link,
      segment.label,
      shown.environmentId,
      threadTitles,
    );
    return (
      <button
        key={key}
        type="button"
        className="inline-block max-w-40 truncate rounded-full border px-1.5 align-bottom text-xs text-foreground hover:bg-accent/50"
        aria-label={`Open thread ${resolved.label}`}
        {...openThread(resolved.threadRef.threadId, resolved.threadRef.environmentId)}
      >
        {resolved.label}
      </button>
    );
  });
}

interface Actions {
  readonly busy: boolean;
  readonly canOperate: boolean;
  readonly run: (todo: TodoItem, request: Omit<TodoActionRequest, "expectedRevision">) => void;
  readonly dismiss: (flag: { kind: FlagView["kind"]; episode: string; threadId: string }) => void;
  readonly retry: (note: UndeliveredUnpark) => void;
}

function Disclosure({
  expanded,
  onToggle,
  label,
  children,
}: {
  readonly expanded: boolean;
  readonly onToggle: () => void;
  readonly label: string;
  readonly children?: React.ReactNode;
}) {
  return (
    <button
      type="button"
      aria-expanded={expanded}
      aria-label={label}
      className="inline-flex items-center gap-0.5 text-xs text-muted-foreground hover:text-foreground"
      onClick={onToggle}
    >
      <ChevronRightIcon
        aria-hidden
        className={cn("size-3 transition-transform", expanded && "rotate-90")}
      />
      {children}
    </button>
  );
}

function TodoRow({
  todo,
  flags,
  shown,
  threadTitles,
  titleOf,
  openThread,
  actions,
}: {
  readonly todo: TodoItem;
  readonly flags: ReadonlyArray<FlagView>;
  readonly shown: ScopedThreadRef;
  readonly threadTitles: ReadonlyMap<string, string>;
  readonly titleOf: (threadId: string) => string;
  readonly openThread: OpenThread;
  readonly actions: Actions;
}) {
  const [checklistOpen, setChecklistOpen] = useState(false);
  const [journalOpen, setJournalOpen] = useState(false);
  const [notify, setNotify] = useState(true);
  const { Icon, label: statusLabel } = STATUS_GLYPH[todo.status];
  const closed = todo.status === "done" || todo.status === "dropped";
  const front = todo.front;
  const frontStyle = front === null ? null : FRONT_STYLE[front.state];
  const progress = checklistProgress(todo);
  const journal = recentJournal(todo);
  const last = journal.at(-1);
  const recheck = todo.needsRecheck === true;
  const recheckFlag = recheck
    ? findFlag(flags, { threadId: todo.threadId, kind: "needs_recheck", todoId: todo.id })
    : undefined;
  const { busy, canOperate, run } = actions;
  return (
    <li
      data-umcode-todo={todo.id}
      {...(front === null ? {} : { "data-umcode-front": front.state })}
      className={cn(
        "flex flex-col gap-1 rounded-md border p-2 text-sm",
        frontStyle !== null && cn("border-l-4", frontStyle.border),
      )}
    >
      <div className="flex items-start gap-1.5">
        <Icon
          role="img"
          aria-label={statusLabel}
          className={cn("mt-0.5 size-3.5 shrink-0", closed && "text-muted-foreground")}
        />
        <span
          className={cn(
            "min-w-0 flex-1 font-medium",
            todo.status === "done" && "line-through",
            todo.status === "dropped" && "text-muted-foreground",
          )}
        >
          {todo.title}
        </span>
        {frontStyle === null ? null : (
          <Badge
            size="sm"
            variant={frontStyle.tone === "warning" ? "warning" : "outline"}
            {...(frontStyle.tone === "violet" ? { className: VIOLET_BADGE } : {})}
          >
            {frontStyle.badge}
          </Badge>
        )}
        {recheck ? (
          <Badge size="sm" variant="warning">
            Needs recheck
          </Badge>
        ) : null}
      </div>
      {front === null ? null : (
        <>
          <span className="text-muted-foreground">{front.why}</span>
          <span className="text-muted-foreground">Unpark when: {front.unparkCondition}</span>
        </>
      )}
      {todo.doneCondition === null ? null : (
        <span className="text-muted-foreground">Done when: {todo.doneCondition}</span>
      )}
      {todo.ref === null ? null : (
        <span className="break-all text-muted-foreground">{todo.ref}</span>
      )}
      <div className="flex flex-wrap items-center gap-2">
        {progress === null ? null : (
          <Disclosure
            expanded={checklistOpen}
            onToggle={() => setChecklistOpen(!checklistOpen)}
            label={`Checklist ${progress}`}
          >
            {progress}
          </Disclosure>
        )}
        {todo.ownerThreadId === null ? null : (
          <button
            type="button"
            className="max-w-40 truncate rounded-full border px-2 text-xs hover:bg-accent/50"
            aria-label={`Open owner ${titleOf(todo.ownerThreadId)}`}
            {...openThread(todo.ownerThreadId)}
          >
            {titleOf(todo.ownerThreadId)}
          </button>
        )}
      </div>
      {checklistOpen ? (
        <ul aria-label="Checklist" className="flex flex-col gap-0.5">
          {todo.checklist.map((item) => (
            <li key={item.id} className="flex items-start gap-1.5 text-xs">
              {item.done ? (
                <SquareCheckIcon role="img" aria-label="Done" className="mt-0.5 size-3" />
              ) : (
                <SquareIcon role="img" aria-label="Open" className="mt-0.5 size-3" />
              )}
              <span className={cn(item.done && "text-muted-foreground line-through")}>
                {item.text}
              </span>
            </li>
          ))}
        </ul>
      ) : null}
      {last === undefined ? null : (
        <div className="flex items-start gap-1 text-xs text-muted-foreground">
          {journal.length > 1 ? (
            <Disclosure
              expanded={journalOpen}
              onToggle={() => setJournalOpen(!journalOpen)}
              label="Journal"
            />
          ) : null}
          {journalOpen ? (
            <ul aria-label="Journal" className="flex min-w-0 flex-1 flex-col gap-0.5">
              {journal.map((entry) => (
                <li key={`${entry.at}:${entry.text}`} className="break-words">
                  {entry.by} ·{" "}
                  <JournalText
                    text={entry.text}
                    shown={shown}
                    threadTitles={threadTitles}
                    openThread={openThread}
                  />
                </li>
              ))}
            </ul>
          ) : (
            <span data-umcode-journal-last className="min-w-0 flex-1 break-words">
              <JournalText
                text={last.text}
                shown={shown}
                threadTitles={threadTitles}
                openThread={openThread}
              />
            </span>
          )}
        </div>
      )}
      {canOperate ? (
        <div className="flex flex-wrap items-center gap-2">
          {closed ? (
            <Button
              size="xs"
              variant="outline"
              disabled={busy}
              onClick={() => run(todo, { action: "reopen" })}
            >
              Reopen
            </Button>
          ) : front === null ? (
            <>
              <Button size="xs" disabled={busy} onClick={() => run(todo, { action: "done" })}>
                Done
              </Button>
              <Button
                size="xs"
                variant="outline"
                disabled={busy}
                onClick={() => run(todo, { action: "retire" })}
              >
                Retire
              </Button>
            </>
          ) : (
            <>
              <Button
                size="xs"
                disabled={busy}
                onClick={() => run(todo, { action: "unpark", notify })}
              >
                Unpark
              </Button>
              <label className="flex items-center gap-1.5 text-xs">
                <Checkbox checked={notify} onCheckedChange={(next) => setNotify(next === true)} />
                Tell the agent
              </label>
              <Button
                size="xs"
                variant="outline"
                disabled={busy}
                onClick={() => run(todo, { action: "retire" })}
              >
                Retire
              </Button>
            </>
          )}
          {recheckFlag === undefined ? null : (
            <Button
              size="xs"
              variant="ghost"
              disabled={busy}
              onClick={() =>
                actions.dismiss({
                  kind: recheckFlag.kind,
                  episode: recheckFlag.episode,
                  threadId: recheckFlag.threadId,
                })
              }
            >
              Dismiss recheck
            </Button>
          )}
        </div>
      ) : null}
    </li>
  );
}

function TodoList({
  todos,
  flags,
  shown,
  threadTitles,
  titleOf,
  openThread,
  actions,
}: {
  readonly todos: ReadonlyArray<TodoItem>;
  readonly flags: ReadonlyArray<FlagView>;
  readonly shown: ScopedThreadRef;
  readonly threadTitles: ReadonlyMap<string, string>;
  readonly titleOf: (threadId: string) => string;
  readonly openThread: OpenThread;
  readonly actions: Actions;
}) {
  const [closedOpen, setClosedOpen] = useState(false);
  const { open, closed } = todosForThread(todos, shown.threadId);
  const row = (todo: TodoItem) => (
    <TodoRow
      key={todo.id}
      todo={todo}
      flags={flags}
      shown={shown}
      threadTitles={threadTitles}
      titleOf={titleOf}
      openThread={openThread}
      actions={actions}
    />
  );
  if (open.length === 0 && closed.length === 0) return null;
  return (
    <section className="flex flex-col gap-2" aria-label="Todos">
      <h3 className="font-medium text-sm">Todos</h3>
      {open.length === 0 ? null : <ul className="flex flex-col gap-2">{open.map(row)}</ul>}
      {closed.length === 0 ? null : (
        <div className="flex flex-col gap-2">
          <Disclosure
            expanded={closedOpen}
            onToggle={() => setClosedOpen(!closedOpen)}
            label={`Closed ${closed.length}`}
          >
            Closed ({closed.length})
          </Disclosure>
          {closedOpen ? <ul className="flex flex-col gap-2">{closed.map(row)}</ul> : null}
        </div>
      )}
    </section>
  );
}

function UndeliveredSection({
  notes,
  actions,
}: {
  readonly notes: ReadonlyArray<UndeliveredUnpark>;
  readonly actions: Actions;
}) {
  if (notes.length === 0) return null;
  return (
    <section className="flex flex-col gap-2" aria-label="Not yet told the agent">
      <h3 className="font-medium text-sm">Not yet told the agent</h3>
      <ul className="flex flex-col gap-2">
        {notes.map((note) => (
          <li
            key={note.todoId}
            data-umcode-undelivered={note.todoId}
            className="flex items-center gap-2 rounded-md border p-2 text-sm"
          >
            <div className="flex min-w-0 flex-1 flex-col gap-0.5">
              <span className="truncate font-medium">{note.title}</span>
              {note.error === null ? null : (
                <span className="text-xs text-muted-foreground">{note.error}</span>
              )}
              {note.attempts > 0 ? (
                <span className="text-xs text-muted-foreground">
                  {note.attempts === 1 ? "1 attempt" : `${note.attempts} attempts`}
                </span>
              ) : null}
            </div>
            {actions.canOperate ? (
              <Button
                size="xs"
                variant="outline"
                disabled={actions.busy}
                aria-label={`Retry ${note.title}`}
                onClick={() => actions.retry(note)}
              >
                Retry
              </Button>
            ) : null}
          </li>
        ))}
      </ul>
    </section>
  );
}

function HoldRow({
  item,
  shown,
  openThread,
  onOpenScripts,
  onOpenPlan,
  actions,
}: {
  readonly item: HoldItem;
  readonly shown: ScopedThreadRef;
  readonly openThread: OpenThread;
  readonly onOpenScripts: () => void;
  readonly onOpenPlan: (() => void) | undefined;
  readonly actions: Actions;
}) {
  const openPrLink = useOpenPrLink(shown);
  const target = holdTarget(item);
  const flag = dismissibleFlag(item);
  const badgeLabel = holdBadgeLabel(item);
  const text = (
    <>
      <span className="min-w-0 truncate font-medium">{item.title}</span>
      {item.detail === null ? null : (
        <span className="min-w-0 shrink truncate text-xs text-muted-foreground">{item.detail}</span>
      )}
    </>
  );
  const className = "flex min-w-0 flex-1 items-baseline gap-1.5 text-left";
  return (
    <li
      data-umcode-hold={item.kind}
      className="flex items-center gap-2 rounded-md border px-2 py-1 text-sm"
    >
      {target._tag === "link" ? (
        <a
          className={cn(className, "underline")}
          href={target.url}
          onClick={(event) => openPrLink(event, target.url)}
        >
          {text}
        </a>
      ) : target._tag === "scripts" ? (
        <button type="button" className={className} onClick={onOpenScripts}>
          {text}
        </button>
      ) : target._tag === "plan" && onOpenPlan !== undefined ? (
        <button type="button" className={className} onClick={onOpenPlan}>
          {text}
        </button>
      ) : target._tag === "thread" ? (
        <button type="button" className={className} {...openThread(target.threadId)}>
          {text}
        </button>
      ) : (
        <span className={className}>{text}</span>
      )}
      {badgeLabel === null ? null : (
        <Badge size="sm" variant="warning">
          {badgeLabel}
        </Badge>
      )}
      {item.needsRecheck === true ? (
        <Badge size="sm" variant="warning">
          Needs recheck
        </Badge>
      ) : null}
      {target._tag === "plan" && onOpenPlan !== undefined ? (
        <Button size="xs" variant="outline" onClick={onOpenPlan}>
          Open Plan
        </Button>
      ) : null}
      {flag === null || !actions.canOperate ? null : (
        <Button
          size="xs"
          variant="outline"
          disabled={actions.busy}
          aria-label={`Dismiss ${item.title}`}
          onClick={() =>
            actions.dismiss({
              ...flag,
              threadId: item.threadId ?? shown.threadId,
            })
          }
        >
          Dismiss
        </Button>
      )}
    </li>
  );
}

function HoldsSections({
  holds,
  shown,
  openThread,
  onOpenScripts,
  onOpenPlan,
  actions,
}: {
  readonly holds: HoldsView;
  readonly shown: ScopedThreadRef;
  readonly openThread: OpenThread;
  readonly onOpenScripts: () => void;
  readonly onOpenPlan: (() => void) | undefined;
  readonly actions: Actions;
}) {
  const sections = holdSections(holds).filter((section) => section.items.length > 0);
  if (sections.length === 0) return null;
  return (
    <section className="flex flex-col gap-3" aria-label="Holds">
      <h3 className="font-medium text-sm">Holds</h3>
      {sections.map((section) => (
        <section key={section.id} className="flex flex-col gap-1.5" aria-label={section.title}>
          <h4 className="flex items-center gap-1 text-xs font-medium text-muted-foreground">
            {section.id === "running" ? (
              <CircleDotIcon aria-hidden className="size-3" />
            ) : (
              <CircleDashedIcon aria-hidden className="size-3" />
            )}
            {section.title}
          </h4>
          <ul className="flex flex-col gap-1.5">
            {section.items.map((item) => (
              <HoldRow
                key={item.id}
                item={item}
                shown={shown}
                openThread={openThread}
                onOpenScripts={onOpenScripts}
                onOpenPlan={onOpenPlan}
                actions={actions}
              />
            ))}
          </ul>
        </section>
      ))}
    </section>
  );
}

/** The shown thread's todos and the root's holds; owner actions are revision-checked and never replayed when stale. */
export function TodosHoldsTab({
  shown,
  panelRef,
  todos,
  undelivered,
  holds,
  flags,
  threadTitles,
  onOpenScripts,
  onOpenPlan,
  onOpenThread,
}: {
  readonly shown: ScopedThreadRef;
  readonly panelRef: ScopedThreadRef;
  readonly todos: ReadonlyArray<TodoItem>;
  readonly undelivered: ReadonlyArray<UndeliveredUnpark>;
  readonly holds: HoldsView | undefined;
  readonly flags: ReadonlyArray<FlagView>;
  readonly threadTitles: ReadonlyMap<string, string>;
  readonly onOpenScripts: () => void;
  readonly onOpenPlan?: () => void;
  readonly onOpenThread?: (threadId: string) => void;
}) {
  const canOperate = useEnvironmentScope(shown.environmentId, AuthOrchestrationOperateScope);
  const act = useAtomSet(todoActionAtom, { mode: "promiseExit" });
  const dismiss = useAtomSet(flagDismissAtom, { mode: "promiseExit" });
  const openThread = useOpenThread(shown, panelRef, onOpenThread);
  const fetchedQuestions = useAtomValue(questionsAtom(threadKey(shown)));
  const questions = fetchedQuestions?._tag === "Ok" ? fetchedQuestions.data : NO_QUESTIONS;
  const [message, setMessage] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const settle = async <A,>(
    request: Promise<Exit.Exit<Mutated<A>, never>>,
    onDone?: (value: A) => void,
  ) => {
    setBusy(true);
    setMessage(null);
    const exit = await request;
    setBusy(false);
    if (Exit.isFailure(exit)) return setMessage("Could not reach the server.");
    const result = exit.value;
    if (result._tag === "Stale") return setMessage(STALE_MESSAGE);
    if (result._tag === "Failed") return setMessage(result.message);
    onDone?.(result.value);
  };

  const actions: Actions = {
    busy,
    canOperate,
    run: (todo, request) =>
      void settle(
        act({
          threadId: todo.threadId,
          todoId: todo.id,
          request: { ...request, expectedRevision: todo.revision },
        }),
        ({ notify }) => {
          if (notify?.state === "pending")
            setMessage(notify.error ?? "The agent was not told yet.");
        },
      ),
    dismiss: (flag) => void settle(dismiss(flag)),
    retry: (note) =>
      void settle(
        act({
          threadId: note.threadId,
          todoId: note.todoId,
          request: { action: "unpark", expectedRevision: note.fromRevision, notify: true },
        }),
        ({ notify }) => {
          if (notify?.state === "pending")
            setMessage(notify.error ?? "The agent was not told yet.");
        },
      ),
  };

  const titleOf = (threadId: string) => threadTitles.get(threadId) ?? "Agent";
  const notes = undelivered.filter((note) => note.threadId === shown.threadId);
  const hasTodos = todos.some((todo) => todo.threadId === shown.threadId);
  const empty = !hasTodos && notes.length === 0 && (holds === undefined || holds.total === 0);
  return (
    <div className="flex min-h-0 flex-col gap-4">
      {message === null ? null : (
        <p role="status" className="text-sm">
          {message}
        </p>
      )}
      {!canOperate ? (
        <p className="text-xs text-muted-foreground">
          Read-only: acting on todos and flags needs orchestration operate access.
        </p>
      ) : null}
      {empty ? (
        <p className="text-sm text-muted-foreground">Nothing is parked or waiting on you.</p>
      ) : null}
      <UndeliveredSection notes={notes} actions={actions} />
      <TodoList
        todos={todos}
        flags={flags}
        shown={shown}
        threadTitles={threadTitles}
        titleOf={titleOf}
        openThread={openThread}
        actions={actions}
      />
      {holds === undefined ? null : (
        <HoldsSections
          holds={holds}
          shown={shown}
          openThread={openThread}
          onOpenScripts={onOpenScripts}
          onOpenPlan={onOpenPlan}
          actions={actions}
        />
      )}
      <AgentQuestions questions={questions} rootThreadId={shown.threadId} titleOf={titleOf} />
    </div>
  );
}
